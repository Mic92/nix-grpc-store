#include "builder.hh"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "logfmt.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"

namespace nixgrpc {

using nix::remote::WorkerMsg;

Builder::Builder(Config config, Metrics & metrics)
    : config(std::move(config))
    , metrics(metrics)
{
    for (auto const why : {Unavailable::stopping, Unavailable::lowDisk, Unavailable::localDaemonDown}) {
        metrics.unavailable(name(why), false);
    }
}

void Builder::onExpect(const nix::remote::Expect & exp)
{
    if (exp.drv_path().empty()) {
        return;
    }
    auto const arrived = [&](State & sta) -> void {
        sta.newestExpect = std::max(sta.newestExpect, exp.assign_id());
        expectArrived.notify_all();
    };
    if (draining()) {
        arrived(*state.lock());
        giveBack({{exp.drv_path(), exp.assign_id()}}, nix::remote::Done::DRAINING);
        return;
    }
    auto lck = state.lock();
    arrived(*lck);
    auto & ent = lck->expected[exp.drv_path()];
    if (ent.claimed) {
        return; // re-announced across a scheduler restart, keep the live one
    }
    ent.assignId = exp.assign_id();
    ent.since = config.now();
    metrics.event("expect");
}

auto Builder::claim(const std::string & drvPath, uint64_t assignId) -> bool
{
    auto const deadline = Clock::now() + expectLag;
    auto lck = state.lock();
    for (bool waited = false;; waited = true) {
        if (auto const found = lck->expected.find(drvPath); found != lck->expected.end()) {
            found->second.claimed = true;
            if (waited) {
                metrics.event("expect_late");
            }
            return true;
        }
        // The scheduler numbers its assignments in the order it sends them,
        // so only a newer one than the last we read can still arrive.
        if (assignId <= lck->newestExpect || lck.wait_until(expectArrived, deadline) == std::cv_status::timeout) {
            return false;
        }
    }
}

auto Builder::holding() const -> size_t
{
    return state.lock()->expected.size();
}

void Builder::giveBack(const std::vector<std::pair<std::string, uint64_t>> & drvs, nix::remote::Done::Reason reason)
{
    for (const auto & [drv, assignId] : drvs) {
        metrics.event("give_back");
        sendDone(drv, assignId, nix::remote::Done::GIVEN_BACK, {}, reason);
    }
}

void Builder::onRevoke(const nix::remote::Revoke & rev)
{
    uint64_t assignId = 0;
    {
        auto lck = state.lock();
        auto const found = lck->expected.find(rev.drv_path());
        if (found == lck->expected.end()) {
            return;
        }
        if (found->second.running) {
            // The build RPC notices, kills the build and reports Done itself.
            found->second.shared->revoked = true;
            logLine(LogLevel::info, {{"event", "revoked_running"}, {"drv", rev.drv_path()}});
            return;
        }
        assignId = found->second.assignId;
        lck->expected.erase(found);
    }
    sendDone(rev.drv_path(), assignId, nix::remote::Done::CANCELLED, {});
}

auto Builder::admit(const std::string & drvPath) -> std::optional<Admission>
{
    auto lck = state.lock();
    auto const found = lck->expected.find(drvPath);
    if (found == lck->expected.end()) {
        return std::nullopt;
    }
    auto & ent = found->second;
    Admission adm{.shared = ent.shared, .assignId = ent.assignId, .attach = ent.running};
    ent.claimed = true;
    ent.running = true;
    return adm;
}

void Builder::finished(
    const std::string & drvPath,
    nix::remote::Done::Outcome outcome,
    const std::vector<std::pair<std::string, uint64_t>> & outputs,
    std::string resultWire,
    nix::remote::Done::Reason reason)
{
    uint64_t assignId = 0;
    std::shared_ptr<Expected::Shared> shared;
    {
        auto lck = state.lock();
        auto const found = lck->expected.find(drvPath);
        if (found != lck->expected.end()) {
            assignId = found->second.assignId;
            shared = found->second.shared;
            lck->expected.erase(found);
        }
    }
    if (shared) {
        const std::scoped_lock lock(shared->mutex);
        shared->finished = true;
        shared->resultWire = std::move(resultWire);
        shared->cv.notify_all();
    }
    sendDone(drvPath, assignId, outcome, outputs, reason);
}

void Builder::sendDone(
    const std::string & drvPath,
    uint64_t assignId,
    nix::remote::Done::Outcome outcome,
    const std::vector<std::pair<std::string, uint64_t>> & outputs,
    nix::remote::Done::Reason reason)
{
    WorkerMsg msg;
    auto * done = msg.mutable_done();
    done->set_drv_path(drvPath);
    done->set_assign_id(assignId);
    done->set_outcome(outcome);
    done->set_reason(reason);
    for (const auto & [path, size] : outputs) {
        auto * out = done->add_outputs();
        out->set_path(path);
        out->set_nar_size(size);
    }
    if (!send(msg)) {
        // Session down: the next Hello omits this drv, which frees the slot.
        metrics.event("done_unsent");
    }
}

auto Builder::hello() -> WorkerMsg
{
    WorkerMsg msg;
    auto * hel = msg.mutable_hello();
    hel->set_addr(config.advertise);
    for (const auto & system : config.systems) {
        hel->add_systems(system);
    }
    for (const auto & feat : config.features) {
        hel->add_features(feat);
    }
    hel->set_max_jobs(config.maxJobs);
    auto lck = state.lock();
    lck->newestExpect = 0; // a new session, maybe of a new scheduler, counts anew
    // A slot nobody claimed is dropped, not reported: the scheduler would
    // take it for a build and revoke the one its client started elsewhere.
    std::erase_if(lck->expected, [](const auto & item) -> bool { return !item.second.claimed; });
    for (const auto & [drv, ent] : lck->expected) {
        auto * run = hel->add_running();
        run->set_drv_path(drv);
        run->set_assign_id(ent.assignId);
    }
    return msg;
}

auto Builder::greet() -> bool
{
    std::scoped_lock const lock(unavailableMutex);
    if (!send(hello())) {
        return false;
    }
    greeted_ = true;
    if (draining()) {
        WorkerMsg msg;
        msg.mutable_load()->set_draining(true);
        return send(msg);
    }
    return true;
}

void Builder::onAvailability(std::function<void(bool)> changed)
{
    std::scoped_lock const lock(unavailableMutex);
    availability_ = std::move(changed);
    if (availability_) {
        availability_(!draining());
    }
}

void Builder::setUnavailable(Unavailable why, bool holds)
{
    std::scoped_lock const lock(unavailableMutex);
    auto const bit = std::to_underlying(why);
    bool const was = draining();
    if (holds) {
        unavailable_ |= bit;
    } else {
        unavailable_ &= static_cast<uint8_t>(~bit);
    }
    metrics.unavailable(name(why), holds);
    bool const draining = this->draining();
    if (was != draining && availability_) {
        availability_(!draining);
    }
    if (was == draining || !greeted_) {
        return;
    }
    WorkerMsg msg;
    msg.mutable_load()->set_draining(draining);
    send(msg);
    if (draining) {
        giveBack(takeUnclaimed([](const Expected &) -> bool { return true; }), nix::remote::Done::DRAINING);
    }
}

auto Builder::takeUnclaimed(const std::function<bool(const Expected &)> & pred)
    -> std::vector<std::pair<std::string, uint64_t>>
{
    std::vector<std::pair<std::string, uint64_t>> taken;
    auto lck = state.lock();
    for (auto iter = lck->expected.begin(); iter != lck->expected.end();) {
        if (!iter->second.claimed && pred(iter->second)) {
            taken.emplace_back(iter->first, iter->second.assignId);
            iter = lck->expected.erase(iter);
        } else {
            ++iter;
        }
    }
    return taken;
}

void Builder::setSend(SendFn send)
{
    std::scoped_lock const lock(unavailableMutex);
    greeted_ = false;
    *sendFn.lock() = std::move(send);
}

auto Builder::send(const WorkerMsg & msg) const -> bool
{
    const SendFn cur = *sendFn.lock(); // copy: do not hold the lock across stream I/O
    return cur && cur(msg);
}

void Builder::checkBuiltWith(NewAsker asker, Spawn spawnWith)
{
    newAsker = std::move(asker);
    spawn = std::move(spawnWith);
}

void Builder::detached(std::function<void()> task)
{
    std::thread(std::move(task)).detach();
}

// A placement nobody claimed for expectTimeout is given back, unless this
// node's store has its outputs, all of them: then its build ran on this
// node outside this process, as one of a predecessor's for a client that
// never calls here. Finished as BUILT, it is not placed again, and it frees
// its slot. A call that late finds no placement either way (docs/farm.md,
// Upgrade a single node). The store is asked off this thread, one batch at
// a time, and waited for as long as the call was: a placement it has not
// answered for by then is given back, and an ask still out is ended.
auto Builder::dueForStore(const Expected & ent, Clock::time_point now) -> bool
{
    return !ent.claimed && now - ent.since > expectTimeout;
}

void Builder::askBuiltHere(Clock::time_point now)
{
    std::vector<std::pair<std::string, uint64_t>> toAsk;
    {
        std::scoped_lock const lock(asks->mutex);
        if (!asks->inFlight) {
            auto lck = state.lock();
            for (const auto & [drv, ent] : lck->expected) {
                if (dueForStore(ent, now) && !asks->answers.contains(ent.assignId)) {
                    toAsk.emplace_back(drv, ent.assignId);
                }
            }
            asks->inFlight = !toAsk.empty();
            asks->ended = false;
        }
    }
    if (toAsk.empty()) {
        return;
    }
    auto asker = newAsker();
    {
        std::scoped_lock const lock(asks->mutex);
        asks->end = std::move(asker.end);
    }
    spawn([ask = std::move(asker.ask), shared = asks, toAsk = std::move(toAsk)] mutable -> void {
        // A failed ask ends its batch, so a batch holds one connection at
        // most (the one `end` shuts down); what it did not answer is asked
        // in the next batch.
        for (const auto & [drv, assignId] : toAsk) {
            try {
                if (std::scoped_lock const lock(shared->mutex); shared->ended) {
                    break;
                }
                auto outputs = ask(drv);
                std::scoped_lock const lock(shared->mutex);
                shared->answers.insert_or_assign(assignId, std::move(outputs));
            } catch (const std::exception & err) {
                logLine(LogLevel::info, {{"event", "built_here_failed"}, {"drv", drv}, {"error", err.what()}});
                break;
            }
        }
        // Over: `end` and the store go under the lock endAsk calls it under.
        std::scoped_lock const lock(shared->mutex);
        shared->inFlight = false;
        shared->end = nullptr;
        ask = nullptr;
    });
}

void Builder::settleBuiltHere(Clock::time_point now)
{
    struct Settled
    {
        decltype(State::expected)::node_type held;
        std::optional<Outputs> outputs;
    };
    std::vector<Settled> settled;
    bool overdue = false;
    {
        std::scoped_lock const lock(asks->mutex);
        auto lck = state.lock();
        std::vector<std::string> settling;
        for (const auto & [drv, ent] : lck->expected) {
            if (dueForStore(ent, now)) {
                settling.push_back(drv);
            }
        }
        for (const auto & drv : settling) {
            auto & ent = lck->expected.at(drv);
            if (auto const answer = asks->answers.find(ent.assignId); answer != asks->answers.end()) {
                auto outputs = std::move(answer->second);
                settled.push_back({.held = lck->expected.extract(drv), .outputs = std::move(outputs)});
            } else if (now - ent.since > expectTimeout + expectTimeout) {
                settled.push_back({.held = lck->expected.extract(drv), .outputs = std::nullopt});
                overdue = true;
            }
        }
        // The rest are for placements claimed or placed anew meanwhile.
        asks->answers.clear();
    }
    if (overdue) {
        endAsk();
    }
    for (auto & [held, outputs] : settled) {
        auto const & drv = held.key();
        auto const assignId = held.mapped().assignId;
        try {
            if (outputs) {
                sendDone(drv, assignId, nix::remote::Done::BUILT, *outputs);
            } else {
                sendDone(drv, assignId, nix::remote::Done::GIVEN_BACK, {}, nix::remote::Done::UNREACHABLE);
            }
            metrics.event(outputs ? "expect_built_here" : "give_back");
        } catch (const std::exception & err) {
            // Not sent: held as before, for the next round, unless placed anew.
            logLine(LogLevel::info, {{"event", "built_here_failed"}, {"drv", drv}, {"error", err.what()}});
            state.lock()->expected.insert(std::move(held));
        }
    }
}

// The ask still out is past its bound: it returns, and its batch asks no
// more. Its thread ends with it. `end` runs under the lock the ask's thread
// clears it under, so it never runs on a batch that is over. It takes the
// store's own lock only, never this one.
void Builder::endAsk()
{
    std::scoped_lock const lock(asks->mutex);
    if (!asks->inFlight || asks->ended) {
        return;
    }
    asks->ended = true;
    if (asks->end) {
        asks->end();
    }
}

void Builder::tick()
{
    const auto now = config.now();
    // While draining, also what an Expect racing setUnavailable() left behind.
    bool const draining = this->draining();
    giveBack(
        takeUnclaimed([&](const Expected & ent) -> bool {
            return draining || (!newAsker && now - ent.since > expectTimeout);
        }),
        draining ? nix::remote::Done::DRAINING : nix::remote::Done::UNREACHABLE);
    if (newAsker) {
        askBuiltHere(now);
        settleBuiltHere(now);
    }
}

} // namespace nixgrpc
