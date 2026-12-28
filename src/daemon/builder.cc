#include "builder.hh"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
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
    // A claimed one runs here already: placed here again (a client bounced
    // off it), or re-announced across a scheduler restart. Its Done names
    // the placement the scheduler holds now, the latest.
    ent.assignId = exp.assign_id();
    // Its client asked this scheduler, which revokes it if the client leaves.
    ent.claimedThere = false;
    if (ent.claimed) {
        return;
    }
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
            found->second.claimedThere = false;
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
    bool elsewhere = false;
    {
        auto lck = state.lock();
        auto const found = lck->expected.find(rev.drv_path());
        if (found == lck->expected.end()) {
            return;
        }
        auto & ent = found->second;
        if (ent.running) {
            // The build RPC notices, kills the build and reports Done itself;
            // for a build in an older generation, that generation does.
            ent.shared->revoked = true;
            logLine(LogLevel::info, {{"event", "revoked_running"}, {"drv", rev.drv_path()}});
            if (ent.runsIn == 0) {
                return;
            }
            lck->told.push_back({.runsIn = ent.runsIn, .what = Tell::revoke, .drvPath = rev.drv_path()});
            elsewhere = true;
        } else {
            assignId = ent.assignId;
            lck->expected.erase(found);
        }
    }
    if (elsewhere) {
        tellOut();
        return;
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
    ent.claimedThere = false;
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
    sendDone(drvPath, assignId, outcome, outputs, reason, shared.get());
}

namespace {
// Ends the wait of whoever attached to `shared`, with what `ended` says, or
// with no result: a call then retries, as for a build that did not finish.
void endShared(Expected::Shared & shared, const Builder::Ended * ended)
{
    const std::scoped_lock lock(shared.mutex);
    if (ended != nullptr) {
        shared.settings = ended->settings;
        shared.resultWire = ended->resultWire;
    }
    shared.finished = true;
    shared.cv.notify_all();
}
} // namespace

// NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
auto Builder::handOff(pid_t self, const std::function<bool(const std::vector<Moved> &)> & report, HandOffFn sink)
    -> bool
{
    std::scoped_lock const ordered(unavailableMutex);
    std::vector<std::shared_ptr<Expected::Shared>> left;
    {
        // Held until the successor's verdict: a build that ends, a claim, an
        // admit, a call's attach or detach, a health change and whoever
        // delivers the scheduler's commands here (usually a client's Schedule
        // call) wait for it, until the successor checks the builds, exits, or
        // its reload ends, and then while systemd reads MAINPID=.
        auto lck = state.lock();
        // Unclaimed ones were given back when the successor started. Those
        // that move and do not run here, the successor owns once it took
        // them: a call here that waits for an older generation's build
        // retries, and reaches the successor, where it counts anew.
        auto const leaves = [](const Expected & ent) -> bool {
            return ent.claimed && (!ent.running || ent.runsIn != 0);
        };
        std::vector<Moved> moved;
        std::vector<Told> detached;
        for (auto const & [drvPath, ent] : lck->expected) {
            if (!ent.claimed) {
                continue;
            }
            bool const here = ent.running && ent.runsIn == 0;
            moved.push_back({.runsIn = here ? self : ent.runsIn, .assignId = ent.assignId, .drvPath = drvPath});
            if (leaves(ent) && ent.running) {
                left.push_back(ent.shared);
            }
            if (leaves(ent) && ent.waiters != 0) {
                detached.push_back({.runsIn = ent.runsIn, .what = Tell::detach, .drvPath = drvPath});
            }
        }
        lck->told.reserve(lck->told.size() + detached.size());
        // Before any Done of a build it names, and before anything changes
        // here: a build that ends now reports after this, to `sink`.
        if (!report(moved)) {
            return false;
        }
        // The successor may be the main process now: nothing from here on
        // allocates or fails.
        std::erase_if(lck->expected, [&](const auto & item) -> bool { return leaves(item.second); });
        std::ranges::move(detached, std::back_inserter(lck->told));
        *handedTo.lock() = std::move(sink);
    }
    greeted_ = false;
    *sendFn.lock() = nullptr;
    // First: a call here waiting for a build that left retries, whatever
    // tellOut() does.
    for (auto const & shared : left) {
        endShared(*shared, nullptr);
    }
    try {
        tellOut();
    } catch (std::exception & err) {
        // Lost as a record that cannot be sent (takeover_record_unsent).
        logLine(LogLevel::info, {{"event", "takeover_record_unsent"}, {"error", err.what()}});
    }
    return true;
}

void Builder::adopt(const std::vector<Moved> & moved, TellFn tell)
{
    auto lck = state.lock();
    lck->tellElsewhere = std::make_shared<const TellFn>(std::move(tell));
    for (const auto & mov : moved) {
        auto & ent = lck->expected[mov.drvPath];
        ent.assignId = mov.assignId;
        ent.since = config.now();
        ent.claimed = true;
        ent.running = mov.runsIn != 0;
        ent.runsIn = mov.runsIn;
        // Its client's next call comes here, or the lease goes back as one
        // nobody claimed (tick()).
        ent.claimedThere = mov.runsIn == 0;
    }
}

void Builder::startTelling()
{
    state.lock()->telling = true;
    tellOut();
}

void Builder::waiting(const std::string & drvPath, const std::shared_ptr<Expected::Shared> & shared, bool waits)
{
    {
        auto lck = state.lock();
        auto const found = lck->expected.find(drvPath);
        // Not that build any more: it ended, or moved on with a takeover.
        if (found == lck->expected.end() || found->second.shared != shared || found->second.runsIn == 0) {
            return;
        }
        auto & ent = found->second;
        if (waits) {
            ++ent.waiters;
        } else if (ent.waiters != 0) {
            --ent.waiters;
        } else {
            return;
        }
        if (ent.waiters != (waits ? 1U : 0U)) {
            return;
        }
        lck->told.push_back({.runsIn = ent.runsIn, .what = waits ? Tell::attach : Tell::detach, .drvPath = drvPath});
    }
    tellOut();
}

void Builder::tellOut()
{
    // Queued under the state lock, sent outside it: whoever sends first
    // sends everything queued so far, so they leave in the order told.
    std::scoped_lock const ordered(tellOrder);
    std::vector<Told> told;
    std::shared_ptr<const TellFn> tell;
    {
        auto lck = state.lock();
        // Kept until startTelling().
        if (!lck->telling || !lck->tellElsewhere) {
            return;
        }
        told.swap(lck->told);
        tell = lck->tellElsewhere;
    }
    for (auto const & one : told) {
        (*tell)(one.runsIn, one.what, one.drvPath);
    }
}

void Builder::waitedFor(const std::string & drvPath, bool waits)
{
    auto lck = state.lock();
    auto const found = lck->expected.find(drvPath);
    if (found == lck->expected.end() || found->second.runsIn != 0 || !found->second.running) {
        return;
    }
    auto & attached = found->second.shared->attached;
    if (waits) {
        ++attached;
    } else if (attached != 0) {
        --attached;
    }
}

// NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
void Builder::endedElsewhere(pid_t runsIn, const Ended & ended)
{
    uint64_t assignId = 0;
    std::shared_ptr<Expected::Shared> shared;
    {
        auto lck = state.lock();
        auto const found = lck->expected.find(ended.done.drv_path());
        if (found == lck->expected.end() || found->second.runsIn != runsIn) {
            return;
        }
        // The scheduler's placement now, which an Expect here may have renewed.
        assignId = found->second.assignId;
        shared = found->second.shared;
        lck->expected.erase(found);
    }
    endShared(*shared, &ended);
    std::vector<std::pair<std::string, uint64_t>> outputs;
    for (const auto & out : ended.done.outputs()) {
        outputs.emplace_back(out.path(), out.nar_size());
    }
    sendDone(
        ended.done.drv_path(), assignId, ended.done.outcome(), outputs, ended.done.reason(), shared.get());
}

// NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
void Builder::goneElsewhere(pid_t runsIn)
{
    std::vector<std::pair<std::string, uint64_t>> lost;
    std::vector<std::shared_ptr<Expected::Shared>> left;
    {
        auto lck = state.lock();
        for (auto iter = lck->expected.begin(); iter != lck->expected.end();) {
            if (iter->second.runsIn != runsIn) {
                ++iter;
                continue;
            }
            lost.emplace_back(iter->first, iter->second.assignId);
            left.push_back(iter->second.shared);
            iter = lck->expected.erase(iter);
        }
    }
    for (auto const & shared : left) {
        endShared(*shared, nullptr);
    }
    // Not the drv's failure: the scheduler places it again.
    giveBack(lost, nix::remote::Done::DRAINING);
}

void Builder::sendDone(
    const std::string & drvPath,
    uint64_t assignId,
    nix::remote::Done::Outcome outcome,
    const std::vector<std::pair<std::string, uint64_t>> & outputs,
    nix::remote::Done::Reason reason,
    const Expected::Shared * shared)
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
    if (auto const handed = *handedTo.lock()) {
        Ended ended{.done = msg.done(), .settings = {}, .resultWire = {}};
        if (shared != nullptr) {
            // Written before the build was marked finished.
            ended.settings = shared->settings;
            ended.resultWire = shared->resultWire;
        }
        handed(ended);
        return;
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
        // One claimed before a takeover waits for its client (tick()).
        giveBack(
            takeUnclaimed([](const Expected & ent) -> bool { return !ent.claimedThere; }),
            nix::remote::Done::DRAINING);
    }
}

auto Builder::takeUnclaimed(const std::function<bool(const Expected &)> & pred)
    -> std::vector<std::pair<std::string, uint64_t>>
{
    std::vector<std::pair<std::string, uint64_t>> taken;
    auto lck = state.lock();
    for (auto iter = lck->expected.begin(); iter != lck->expected.end();) {
        if ((!iter->second.claimed || iter->second.claimedThere) && pred(iter->second)) {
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

void Builder::tick()
{
    const auto now = config.now();
    // While draining, also what an Expect racing setUnavailable() left behind.
    bool const draining = this->draining();
    // One claimed before a takeover is waited for, as any claimed one, until
    // its client has had the time an unclaimed one gets.
    giveBack(
        takeUnclaimed([&](const Expected & ent) -> bool {
            return (draining && !ent.claimedThere) || now - ent.since > expectTimeout;
        }),
        draining ? nix::remote::Done::DRAINING : nix::remote::Done::UNREACHABLE);
}

} // namespace nixgrpc
