#include "dispatcher.hh"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <exception>
#include <functional>
#include <memory>
#include <initializer_list>
#include <optional>
#include <ratio>
#include <span>
#include <string>
#include <set>
#include <string_view>
#include <utility>
#include <vector>

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>
#include <nix/util/error.hh>
#include <nix/util/strings.hh>
#include <nix/util/types.hh>

#include "logfmt.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"
#include "scheduler.hh"

namespace nixgrpc {

using nix::remote::SchedCmd;
using nix::remote::SchedMsg;

namespace {
constexpr size_t maxSystemLen = 64;
// A lease id is a client's own name for its chain (a UUID, say).
constexpr size_t maxLeaseIdLen = 128;
// Whoever knows a lease id can end that lease: the journal shows its start.
constexpr size_t leaseIdLogged = 8;
constexpr double statsEveryMs = 1000;
constexpr double msPerSecond = 1000;
// A client whose stream broke reconnects within its backoff and Wants its
// assigned drvs again. Until then their builds keep running.
} // namespace

Dispatcher::Dispatcher(Config config_, Metrics & metrics)
    : config(std::move(config_))
    , metrics(metrics)
    , assignedCtr(metrics.eventCounter("assigned"))
    , cachedCtr(metrics.eventCounter("cached"))
    , lookupQueuedSeconds(metrics.lookupStage("queued"))
    , lookupCacheSeconds(metrics.lookupStage("cache"))
    , lookupAsked(metrics.lookupSize("asked"))
    , lookupPresent(metrics.lookupSize("present"))
{
    if (config.present) {
        for (unsigned i = 0; i < config.lookupThreads; i++) {
            lookupThreads.emplace_back([this] -> void { lookupLoop(); });
        }
    }
    if (!config.nowMs) {
        statsThread = std::thread([this] -> void { statsLoop(); });
    }
}

Dispatcher::~Dispatcher()
{
    {
        const absl::MutexLock lock(lookupMutex);
        lookupStop = true;
    }
    for (auto & thr : lookupThreads) {
        thr.join();
    }
    {
        const absl::MutexLock lock(mutex);
        statsStop = true;
    }
    if (statsThread.joinable()) {
        statsThread.join();
    }
}

void Dispatcher::statsLoop()
{
    for (;;) {
        // A Lock per round, so what it defers runs.
        const Lock lock(*this);
        mutex.AwaitWithTimeout(absl::Condition(&statsStop), absl::Milliseconds(statsEveryMs));
        if (statsStop) {
            return;
        }
        tickLocked();
    }
}

void Dispatcher::tick()
{
    const Lock lock(*this);
    tickLocked();
}

void Dispatcher::tickLocked()
{
    std::vector<std::pair<sched::WorkerId, std::string>> revokes;
    if (core.expire(nowMs(), revokes)) {
        dispatchLocked();
        placeabilityChangedLocked();
    }
    for (const auto & [wid, drvPath] : revokes) {
        // A scheduler handing over sent its clients to the new one, and one
        // that follows its build still waits on the call it made here: such a
        // build runs on until that call is gone.
        revokeOn(wid, drvPath, lettingGo);
    }
    if (core.wake(nowMs())) {
        membershipChangedLocked();
        dispatchLocked();
        metrics.schedRested(core.resting());
    }
    if (statsPending) {
        exportStats(true);
    }
    expireLingersLocked();
}

void Dispatcher::lookupLoop()
{
    for (;;) {
        LookupJob job;
        {
            const absl::MutexLock lock(lookupMutex);
            auto const ready = [this] ABSL_EXCLUSIVE_LOCKS_REQUIRED(lookupMutex) -> bool {
                return lookupStop || !lookupQueue.empty();
            };
            lookupMutex.Await(absl::Condition(&ready));
            if (lookupQueue.empty()) {
                return;
            }
            job = std::move(lookupQueue.front());
            lookupQueue.pop_front();
        }
        // Inline, the reactor closes the stream on a throw. Here only this client fails.
        try {
            auto const startMs = nowMs();
            lookupQueuedSeconds.Observe((startMs - job.sinceMs) / msPerSecond);
            auto cached = lookup(job.pending->msgs);
            lookupCacheSeconds.Observe((nowMs() - startMs) / msPerSecond);
            looked(*job.client, *job.pending, std::move(cached));
        } catch (std::exception & err) {
            logLine(LogLevel::info, {{"event", "client_failed"}, {"client", std::to_string(job.client->id)}, {"error", err.what()}});
                    const Lock lock(*this);
            if (!job.client->gone) {
                job.client->abort();
            }
        }
    }
}

Dispatcher::Lock::Lock(Dispatcher & disp)
    : disp(disp)
{
    disp.mutex.lock();
}

Dispatcher::Lock::~Lock()
{
    std::vector<std::function<void()>> run;
    run.swap(disp.deferred);
    std::string logged;
    logged.swap(disp.logged);
    disp.mutex.unlock();
    if (!logged.empty()) {
        static_cast<void>(std::fputs(logged.c_str(), stderr));
    }
    for (auto const & func : run) {
        // A destructor must not throw. Deferred work is stream I/O kick-off,
        // a failure there ends that stream and is not ours to report.
        try {
            func();
        } catch (...) { // NOLINT(bugprone-empty-catch): nothing to tell, the stream ends on its own
        }
    }
}

void Dispatcher::afterUnlock(std::function<void()> func)
{
    deferred.push_back(std::move(func));
}

auto Dispatcher::loopbackWorker(std::function<void(const nix::remote::SchedCmd &)> deliver) -> std::shared_ptr<Worker>
{
    // Commands are queued under the dispatcher mutex, which fixes their
    // order, and delivered outside it, since what the worker answers takes it
    // again. Several threads may come to deliver; one at a time does.
    struct Inbox
    {
        std::function<void(const nix::remote::SchedCmd &)> deliver;
        absl::Mutex mutex;
        std::deque<nix::remote::SchedCmd> queue ABSL_GUARDED_BY(mutex);
        bool delivering ABSL_GUARDED_BY(mutex) = false;

        void drain()
        {
            {
                const absl::MutexLock lock(mutex);
                if (delivering) {
                    return;
                }
                delivering = true;
            }
            for (;;) {
                nix::remote::SchedCmd cmd;
                {
                    const absl::MutexLock lock(mutex);
                    if (queue.empty()) {
                        delivering = false;
                        return;
                    }
                    cmd = std::move(queue.front());
                    queue.pop_front();
                }
                try {
                    deliver(cmd);
                } catch (...) {
                    const absl::MutexLock lock(mutex);
                    delivering = false;
                    throw;
                }
            }
        }
    };
    auto const inbox = std::make_shared<Inbox>(std::move(deliver));
    return std::make_shared<Worker>(Worker{
        .send = [this, inbox](const nix::remote::SchedCmd & cmd) ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) -> bool {
            {
                const absl::MutexLock lock(inbox->mutex);
                inbox->queue.push_back(cmd);
            }
            afterUnlock([inbox] -> void { inbox->drain(); });
            return true;
        },
        .abort = {},
        .id = {}});
}

auto Dispatcher::membership() const -> std::shared_ptr<const Membership>
{
    const absl::MutexLock lock(publishedMutex);
    return published;
}

auto Dispatcher::membersFor(const Membership & members, const std::string & system) -> std::vector<Member>
{
    if (auto const own = members.find(system); own != members.end()) {
        return own->second;
    }
    std::vector<Member> everyone;
    std::set<std::string_view> seen;
    for (const auto & [other, list] : members) {
        for (const auto & member : list) {
            if (seen.insert(member.addr).second) {
                everyone.push_back(member);
            }
        }
    }
    return everyone;
}

auto Dispatcher::watchMembership(std::function<void()> wake) -> uint64_t
{
    const Lock lock(*this);
    auto const watcher = nextWatcher++;
    watchers.emplace(watcher, std::move(wake));
    return watcher;
}

void Dispatcher::unwatchMembership(uint64_t watcher)
{
    const Lock lock(*this);
    watchers.erase(watcher);
}

void Dispatcher::membershipChangedLocked()
{
    auto next = std::make_shared<Membership>();
    for (size_t wid = 0; wid < core.workerCount(); wid++) {
        const auto & wkr = core.worker(static_cast<sched::WorkerId>(wid));
        // A name without a port is a builder behind a tunnel. The balancer
        // finds it by that name and has nothing to dial.
        if (!wkr.up || !wkr.addr.contains(':')) {
            continue;
        }
        for (const auto & system : wkr.systems) {
            (*next)[system].push_back({.addr = wkr.addr, .draining = !wkr.takesWork()});
        }
    }
    {
        const absl::MutexLock lock(publishedMutex);
        published = std::move(next);
    }
    wakeWatchersLocked();
}

void Dispatcher::wakeWatchersLocked()
{
    for (const auto & [watcher, wake] : watchers) {
        afterUnlock(wake);
    }
}

auto Dispatcher::nowMs() const -> double
{
    if (config.nowMs) {
        return config.nowMs();
    }
    return std::chrono::duration<double, std::milli>(Clock::now() - epoch).count();
}

void Dispatcher::log(LogLevel level, std::span<const LogField> fields)
{
    appendLogLine(logged, level, fields);
}

void Dispatcher::log(LogLevel level, std::initializer_list<LogField> fields)
{
    log(level, std::span<const LogField>(fields.begin(), fields.size()));
}

void Dispatcher::debugLog(std::initializer_list<LogField> fields)
{
    if (config.logLevel == LogLevel::debug) {
        log(LogLevel::debug, fields);
    }
}

// "builtin" (fetchurl) runs anywhere. Count it as the scheduler's own system.
auto Dispatcher::systemFor(std::string_view system) const -> std::string_view
{
    if (system.empty() || system == "builtin") {
        return config.defaultSystem;
    }
    return system;
}

// Only the shared cache counts; a worker-local output is answered by that
// worker's BuildDerivation as AlreadyValid.
auto Dispatcher::wantsLookup(const nix::remote::Want & want) -> bool
{
    return want.build_mode() == 0 && !want.out_keys().empty() && !want.drv_path().empty();
}

auto Dispatcher::lookup(const nix::remote::ClientMsgs & msgs) const -> std::vector<bool>
{
    std::vector<bool> cached(static_cast<size_t>(msgs.msgs_size()), false);
    std::vector<std::string> keys;
    for (const auto & msg : msgs.msgs()) {
        if (msg.has_want() && wantsLookup(msg.want())) {
            keys.insert(keys.end(), msg.want().out_keys().begin(), msg.want().out_keys().end());
        }
    }
    if (!config.present || keys.empty()) {
        return cached;
    }
    try {
        auto have = config.present(keys);
        lookupAsked.Observe(static_cast<double>(keys.size()));
        lookupPresent.Observe(static_cast<double>(have.size()));
        for (int i = 0; i < msgs.msgs_size(); i++) {
            const auto & msg = msgs.msgs(i);
            cached.at(static_cast<size_t>(i)) =
                msg.has_want() && wantsLookup(msg.want())
                && std::ranges::all_of(
                    msg.want().out_keys(), [&](const std::string & key) -> bool { return have.contains(key); });
        }
    } catch (std::exception & err) {
        logLine(LogLevel::info, {{"event", "present_failed"}, {"error", err.what()}});
    }
    return cached;
}

void Dispatcher::dispatchLocked()
{
    // A dropped worker's derivations are queued again, so go round once more.
    // Each round with a drop has one worker fewer.
    while (dispatchOnceLocked()) {
    }
    exportStats(false);
}

auto Dispatcher::dispatchOnceLocked() -> bool
{
    bool dropped = false;
    std::vector<sched::Assign> out;
    core.dispatch(out);
    for (auto const & asg : out) {
        const auto & ent = core.entry(asg.drv);
        if (!ent) {
            continue;
        }
        const auto & wkr = core.worker(asg.worker);
        SchedCmd cmd;
        cmd.mutable_expect()->set_drv_path(ent->drvPath);
        cmd.mutable_expect()->set_assign_id(asg.assignId);
        auto const wit = workers.find(asg.worker);
        if (wit == workers.end() || !wit->second->send(cmd)) {
            // Worker stream died under us.
            dropped = true;
            // It never heard of this one, so there is nothing to hold.
            core.giveBack(
                {.worker = asg.worker, .drvPath = ent->drvPath, .assignId = asg.assignId}, sched::GaveBack::worker);
            core.workerGone(asg.worker, nowMs());
            membershipChangedLocked();
            untrackLocked(asg.worker);
            metrics.event("expect_undeliverable");
            placeabilityChangedLocked();
            continue;
        }
        sendToFollowers(asg.drv, assignedMsg(asg.drv));
        assignedCtr.Increment();
        auto & waited = queueWaitBySystem.try_emplace(ent->system).first->second;
        if (waited == nullptr) {
            waited = &metrics.queueWait(ent->system);
        }
        waited->Observe((nowMs() - ent->enqMs) / msPerSecond);
        log(
            LogLevel::info,
            {{"event", "assigned"},
             {"drv", ent->drvPath},
             {"assign_id", std::to_string(asg.assignId)},
             {"addr", wkr.addr},
             {"clients", std::to_string(asg.clients.size())}});
    }
    return dropped;
}

void Dispatcher::exportStats(bool force)
{
    auto now = nowMs();
    if (!force && statsAtMs && now - *statsAtMs < statsEveryMs) {
        statsPending = true;
        return;
    }
    statsPending = false;
    statsAtMs = now;
    auto previous = std::exchange(statGauges, {});
    size_t queued = 0;
    for (const auto & [key, sst] : core.stats()) {
        queued += sst.queued;
        auto & live = statGauges[key];
        live = {
            metrics.schedSystem(key.system, key.features, "queued", sst.queued),
            metrics.schedSystem(key.system, key.features, "unplaceable", sst.unplaceable),
            metrics.schedSystem(key.system, key.features, "running", sst.running),
            metrics.schedSystem(key.system, key.features, "workers", sst.workers),
            metrics.schedSystem(key.system, key.features, "slots", sst.slots),
            metrics.schedSystem(key.system, key.features, "free", sst.free),
            metrics.schedSystem(key.system, key.features, "lingering", sst.lingering),
        };
        previous.erase(key);
    }
    metrics.schedQueued(queued);
    // A feature set nobody asks for or offers any more: drop the series
    // instead of leaving a stale value.
    for (auto & [key, gauges] : previous) {
        for (auto * gauge : gauges) {
            metrics.schedSystemRemove(gauge);
        }
    }
}

// The entry moved to a reconnecting worker that was already building it.
// Stop the copy we started and send its clients after the original.
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters)
void Dispatcher::supersede(sched::DrvId drv, sched::WorkerId loser)
{
    const auto & ent = core.entry(drv);
    if (!ent) {
        return;
    }
    sendToFollowers(drv, assignedMsg(drv));
    if (loser == sched::noWorker) {
        return; // was queued: only the followers need telling
    }
    revokeOn(loser, ent->drvPath);
    metrics.event("superseded");
    log(
        LogLevel::info,
        {{"event", "superseded"},
         {"drv", ent->drvPath},
         {"keep", core.worker(ent->worker).addr},
         {"revoke", core.worker(loser).addr}});
}

void Dispatcher::revokeOn(sched::WorkerId wid, const std::string & drvPath, bool onceUncalled)
{
    if (auto const wit = workers.find(wid); wit != workers.end()) {
        SchedCmd cmd;
        cmd.mutable_revoke()->set_drv_path(drvPath);
        cmd.mutable_revoke()->set_once_uncalled(onceUncalled);
        wit->second->send(cmd);
    }
}

void Dispatcher::expireLingersLocked()
{
    std::vector<std::pair<sched::DrvId, sched::WorkerId>> revokes;
    auto const forgotten = core.expireLingers(nowMs(), revokes);
    for (const auto & drvPath : forgotten) {
        logLine(LogLevel::info, {{"event", "linger_expired"}, {"drv", drvPath}, {"state", "queued"}});
    }
    for (auto [drv, wid] : revokes) {
        const auto & ent = core.entry(drv);
        if (!ent) {
            continue;
        }
        logLine(LogLevel::info, {{"event", "linger_expired"}, {"drv", ent->drvPath}, {"state", "assigned"}});
        // As for a hold (tickLocked).
        revokeOn(wid, ent->drvPath, lettingGo);
    }
    // Nothing else need happen for a while: without this the gauges kept
    // a forgotten build `lingering` until some other event exported them.
    if (!forgotten.empty() || !revokes.empty()) {
        exportStats(true);
    }
}

auto Dispatcher::assignedMsg(sched::DrvId drv) const -> SchedMsg
{
    SchedMsg msg;
    const auto & ent = core.entry(drv);
    if (!ent || ent->worker == sched::noWorker) {
        return msg;
    }
    const auto & wkr = core.worker(ent->worker);
    auto * asg = msg.mutable_assigned();
    asg->set_drv_path(ent->drvPath);
    asg->set_worker_addr(wkr.addr);
    asg->set_assign_id(ent->assignId);
    // The balancer routes on it: the drv's own system may be one only some of the worker's peers offer.
    asg->set_worker_system(wkr.systems.empty() ? std::string() : wkr.systems.front());
    return msg;
}

auto Dispatcher::unplaceableMsg(const sched::Entry & ent) const -> SchedMsg
{
    auto const join = [](const auto & feats) -> std::string {
        return nix::concatStringsSep(",", nix::Strings(feats.begin(), feats.end()));
    };
    SchedMsg msg;
    msg.mutable_unplaceable()->set_drv_path(ent.drvPath);
    msg.mutable_unplaceable()->set_reason(
        "no connected, non-draining worker for system '" + ent.system + "' offers features {" + join(ent.features)
        + "}, the workers offer {" + join(core.offeredFeatures(ent.system)) + "}");
    return msg;
}

void Dispatcher::sendToFollowers(sched::DrvId drv, const SchedMsg & msg)
{
    const auto & ent = core.entry(drv);
    if (!ent) {
        return;
    }
    for (auto const cid : ent->followers) {
        if (auto const cit = clients.find(cid); cit != clients.end()) {
            cit->second(msg);
        }
    }
}

// After an event that changes which workers are usable: tell the followers
// of queued entries whose answer flipped.
void Dispatcher::placeabilityChangedLocked()
{
    std::vector<sched::DrvId> changed;
    core.placeabilityChanges(changed);
    for (auto const drv : changed) {
        const auto & ent = core.entry(drv);
        if (!ent) {
            continue;
        }
        SchedMsg msg;
        if (ent->unplaceable) {
            msg = unplaceableMsg(*ent);
        } else {
            msg.mutable_placeable()->set_drv_path(ent->drvPath);
        }
        sendToFollowers(drv, msg);
    }
}

// ------------------------------------------------------------------ clients

auto Dispatcher::connectClient(ClientSend send, std::function<void()> abort, std::string_view owner) -> ClientPtr
{
    metrics.schedClients(1);
    auto client = std::make_shared<Client>();
    client->id = nextClient++;
    client->send = std::move(send);
    client->abort = std::move(abort);
    // Known from the start, so restarting() reaches clients that only got Cached so far.
    const Lock lock(*this);
    clients.emplace(client->id, client->send);
    if (!owner.empty()) {
        core.clientOwner(client->id, owner);
    }
    return client;
}

void Dispatcher::serving()
{
    const Lock lock(*this);
    lettingGo = false;
    metrics.schedLeader(true);
}

void Dispatcher::restarting()
{
    const Lock lock(*this);
    lettingGo = true;
    metrics.schedLeader(false);
    wakeWatchersLocked();
    SchedMsg msg;
    msg.mutable_restarting();
    SchedCmd cmd;
    cmd.mutable_restarting();
    for (auto & [cid, send] : clients) {
        send(msg);
    }
    for (auto & [wid, wkr] : workers) {
        wkr->send(cmd);
    }
}

void Dispatcher::clientMsgs(const ClientPtr & client, const nix::remote::ClientMsgs & msgs)
{
    const bool needs =
        config.present && std::ranges::any_of(msgs.msgs(), [](const nix::remote::ClientMsg & msg) -> bool {
            return msg.has_want() && wantsLookup(msg.want());
        });
    const bool aside = needs && !lookupThreads.empty(); // a lookup thread looks it up
    Pending * pending = nullptr;
    {
        const absl::MutexLock lock(client->order);
        if (!aside && client->pending.empty()) {
            // Nothing of this client is before it: applied from where it is, without a copy.
            applyClientMsgs(*client, msgs, lookup(msgs));
            return;
        }
        client->pending.push_back({.msgs = msgs, .cached = {}, .ready = false});
        pending = &client->pending.back(); // stays where it is while others come and go
    }
    if (aside) {
        const absl::MutexLock lock(lookupMutex);
        lookupQueue.push_back({.client = client, .pending = pending, .sinceMs = nowMs()});
        return;
    }
    looked(*client, *pending, lookup(msgs));
}

void Dispatcher::looked(Client & client, Pending & pending, std::vector<bool> cached)
{
    const absl::MutexLock lock(client.order);
    pending.cached = std::move(cached);
    pending.ready = true;
    while (!client.pending.empty() && client.pending.front().ready) {
        auto const first = std::move(client.pending.front());
        client.pending.pop_front();
        applyClientMsgs(client, first.msgs, first.cached);
    }
}

void Dispatcher::applyClientMsgs(
    Client & client, const nix::remote::ClientMsgs & msgs, const std::vector<bool> & cached)
{
    // The lock is released between chunks so a large batch does not stall everyone else.
    static constexpr int chunk = 256;
    for (int start = 0; start < msgs.msgs_size(); start += chunk) {
        const Lock lock(*this);
        if (client.gone) {
            return;
        }
        for (int i = start; i < std::min(start + chunk, msgs.msgs_size()); i++) {
            const auto & msg = msgs.msgs(i);
            if (msg.has_want()) {
                onWant(client, msg.want(), cached.at(static_cast<size_t>(i)));
            } else if (msg.has_cancel()) {
                onCancel(client, msg.cancel());
            } else if (msg.has_release()) {
                onRelease(client, msg.release());
            }
        }
    }
}

// Under the lock.
void Dispatcher::onWant(Client & client, const nix::remote::Want & want, bool cached)
{
    if (want.drv_path().empty()) {
        return;
    }
    debugLog(
        {{"event", "want"},
         {"client", std::to_string(client.id)},
         {"drv", want.drv_path()},
         {"cached", cached ? "1" : "0"}});
    SchedMsg reply;
    if (lettingGo) {
        // Yielded while this batch waited for its lookup: go to the new leader.
        reply.mutable_restarting();
        client.send(reply);
        return;
    }
    if (cached) {
        reply.mutable_cached()->set_drv_path(want.drv_path());
        client.send(reply);
        cachedCtr.Increment();
        return;
    }
    if (want.system().size() > maxSystemLen) {
        reply.mutable_unplaceable()->set_drv_path(want.drv_path());
        reply.mutable_unplaceable()->set_reason("bad system '" + want.system() + "'");
        client.send(reply);
        return;
    }
    auto const system = systemFor(want.system());
    if (!core.admitsSystem(std::string(system))) {
        reply.mutable_unplaceable()->set_drv_path(want.drv_path());
        reply.mutable_unplaceable()->set_reason("too many systems no worker offers, not keeping '" + std::string(system) + "'");
        client.send(reply);
        return;
    }
    if (auto const wid = core.refuse(client.id, want.drv_path(), want.refused())) {
        revokeOn(*wid, want.drv_path());
        metrics.event("refused");
    }
    auto res = core.want(
        client.id,
        {.drvPath = want.drv_path(),
         .inputs = {want.inputs().begin(), want.inputs().end()}, // string_views into `want`
         .system = system,
         .features = {want.required_features().begin(), want.required_features().end()},
         .cpHintMs = static_cast<double>(want.cp_hint_ms()),
         .lingerMs = want.lease_id().size() > maxLeaseIdLen
                         ? 0
                         : std::min(static_cast<double>(want.linger_s()) * msPerSecond, config.maxLingerMs),
         .leaseId = want.lease_id()},
        nowMs());
    if (res.idleMs) {
        logLine(
            LogLevel::info,
            {{"event", "linger_followed"},
             {"drv", want.drv_path()},
             {"idle_s", std::to_string(static_cast<int64_t>(*res.idleMs / msPerSecond))}});
    }
    if (res.assigned) {
        client.send(assignedMsg(res.drv));
        // It may have been kept until now (`lingering`).
        exportStats(false);
        return;
    }
    dispatchLocked();
    const auto & ent = core.entry(res.drv);
    if (ent && ent->worker == sched::noWorker && !core.placeable(res.drv)) {
        // Keep the Want: right after a (re)start no worker has said Hello yet.
        // placeabilityChangedLocked() tells the followers once one has.
        core.markUnplaceable(res.drv, true);
        client.send(unplaceableMsg(*ent));
        exportStats(false);
    }
}

// Under the lock.
void Dispatcher::onCancel(Client & client, const nix::remote::Cancel & cancel)
{
    if (auto wid = core.cancel(client.id, cancel.drv_path(), nowMs())) {
        revokeOn(*wid, cancel.drv_path());
    }
}

// Under the lock.
void Dispatcher::onRelease(Client & client, const nix::remote::Release & release)
{
    auto const & lease = release.lease_id();
    std::vector<std::pair<sched::DrvId, sched::WorkerId>> revokes;
    size_t held = 0;
    if (!lease.empty() && lease.size() <= maxLeaseIdLen) {
        auto const now = nowMs();
        // As long as any Want could have asked to keep a build for it.
        held = core.release(lease, now, now + config.maxLingerMs, revokes);
    }
    for (auto [drv, wid] : revokes) {
        // A scheduler handing over revokes a build once no call waits for it
        // (as at an expiry, tickLocked).
        if (const auto & ent = core.entry(drv); ent) {
            revokeOn(wid, ent->drvPath, lettingGo);
        }
    }
    logLine(
        LogLevel::info,
        {{"event", "released"},
         {"lease", lease.substr(0, leaseIdLogged)},
         {"builds", std::to_string(held)},
         {"revoked", std::to_string(revokes.size())}});
    SchedMsg reply;
    reply.mutable_released()->set_lease_id(lease);
    reply.mutable_released()->set_builds(static_cast<uint32_t>(held));
    client.send(reply);
    exportStats(false);
}

namespace {
// The line for a build kept, queued or assigned, for its leases' clients.
void logLingering(const auto & ent, double now)
{
    std::string ids;
    for (const auto & lse : ent.leases) {
        ids += (ids.empty() ? "" : ",") + (lse.id.empty() ? std::string("-") : lse.id.substr(0, leaseIdLogged));
    }
    logLine(
        LogLevel::info,
        {{"event", "lingering"},
         {"drv", ent.drvPath},
         {"state", ent.worker == sched::noWorker ? "queued" : "assigned"},
         {"leases", ids},
         {"linger_s", std::to_string(static_cast<int64_t>((ent.keptUntilMs - now) / msPerSecond))}});
}
} // namespace

void Dispatcher::clientGone(const ClientPtr & clientPtr)
{
    auto & client = *clientPtr;
    const absl::MutexLock order(client.order);
    const Lock lock(*this);
    // Its Cancels that still wait behind a lookup count: the builds they
    // name are revoked now. Left to the hold below, they would run on for
    // a client that said it does not want them.
    for (const auto & pending : client.pending) {
        for (const auto & msg : pending.msgs.msgs()) {
            if (msg.has_cancel()) {
                onCancel(client, msg.cancel());
            }
        }
    }
    client.gone = true;
    clients.erase(client.id);
    auto const now = nowMs();
    std::vector<std::pair<sched::DrvId, sched::WorkerId>> revokes;
    std::vector<sched::DrvId> kept;
    core.clientGone(client.id, now, revokes, kept);
    for (auto [drv, wid] : revokes) {
        // A scheduler handing over sent its clients to the new one: one that
        // follows its build there still waits on the call it made here, so
        // the build is revoked once no call waits for it (as at an expiry,
        // tickLocked).
        if (const auto & ent = core.entry(drv); ent) {
            revokeOn(wid, ent->drvPath, lettingGo);
        }
    }
    // Kept, queued or assigned, for a client that will be back: until its
    // lease is over or released.
    for (auto const drv : kept) {
        if (const auto & ent = core.entry(drv); ent && !ent->leases.empty()) {
            logLingering(*ent, now);
        }
    }
    metrics.schedClients(-1);
    exportStats(false);
}

// ------------------------------------------------------------------ workers

void Dispatcher::workerMsgs(Worker & worker, const nix::remote::WorkerMsgs & msgs)
{
    if (msgs.msgs().empty()) {
        return;
    }
    const Lock lock(*this);
    if (!worker.id && !msgs.msgs(0).has_hello()) {
        throw nix::Error("WorkerSession: first message must be Hello");
    }
    for (const auto & msg : msgs.msgs()) {
        workerMsgLocked(worker, msg);
    }
    dispatchLocked();
    metrics.schedWorkers(core.workersUp());
    metrics.schedRested(core.resting());
    exportStats(false);
}

void Dispatcher::onHello(Worker & worker, const nix::remote::Hello & hel)
{
    std::vector<std::pair<std::string_view, uint64_t>> running;
    running.reserve(static_cast<size_t>(hel.running_size()));
    for (const auto & run : hel.running()) {
        running.emplace_back(run.drv_path(), run.assign_id());
    }
    if (hel.systems().empty()) {
        throw nix::Error("worker %s offers no system", hel.addr());
    }
    std::vector<std::string> systems;
    for (const auto & name : hel.systems()) {
        if (name.size() > maxSystemLen) {
            throw nix::Error("WorkerSession: bad system '%s'", name);
        }
        systems.emplace_back(systemFor(name));
    }
    auto const wid = core.workerId(hel.addr());
    if (auto const old = workers.find(wid); old != workers.end() && old->second != &worker) {
        untrackLocked(wid);
    }
    std::vector<sched::Core::Superseded> superseded;
    worker.id = core.hello(
        {.addr = hel.addr(),
         .systems = std::move(systems),
         .features = {hel.features().begin(), hel.features().end()},
         .maxJobs = hel.max_jobs(),
         .running = std::move(running)},
        superseded, nowMs());
    workers[*worker.id] = &worker;
    membershipChangedLocked();
    for (auto const sup : superseded) {
        supersede(sup.drv, sup.loser);
    }
    placeabilityChangedLocked();
    log(
        LogLevel::info,
        {{"event", "worker_hello"},
         {"addr", hel.addr()},
         {"systems", nix::concatStringsSep(",", core.worker(*worker.id).systems)},
         {"max_jobs", std::to_string(hel.max_jobs())},
         {"running", std::to_string(hel.running_size())}});
}

// `workers` and Worker::id name each other, so they change together. A
// session left without an id must not take a newer one down when it closes,
// and is ended so its worker reconnects.
void Dispatcher::untrackLocked(sched::WorkerId wid)
{
    auto const iter = workers.find(wid);
    if (iter == workers.end()) {
        return;
    }
    iter->second->id.reset();
    if (iter->second->abort) {
        afterUnlock(iter->second->abort);
    }
    workers.erase(iter);
}

void Dispatcher::onDone(sched::WorkerId wid, const nix::remote::Done & done)
{
    sched::Core::Lease const lease{.worker = wid, .drvPath = done.drv_path(), .assignId = done.assign_id()};
    // Unknown outcomes share one entry: the name of each is empty.
    auto const known = nix::remote::Done::Outcome_IsValid(done.outcome()) ? static_cast<int>(done.outcome()) : -1;
    auto & counted = doneByOutcome.try_emplace(known).first->second;
    if (counted == nullptr) {
        counted = &metrics.eventCounter("done_" + nix::remote::Done::Outcome_Name(done.outcome()));
    }
    counted->Increment();
    // A worker logs only the builds it finished, and not on this host: this
    // line is the one place that has every outcome next to its worker.
    std::vector<LogField> fields{
        {"event", "done"},
        {"drv", done.drv_path()},
        {"assign_id", std::to_string(done.assign_id())},
        {"addr", core.worker(wid).addr},
        {"outcome", nix::remote::Done::Outcome_Name(done.outcome())}};
    if (done.reason() != nix::remote::Done::REASON_UNSPECIFIED) {
        fields.emplace_back("reason", nix::remote::Done::Reason_Name(done.reason()));
    }
    log(LogLevel::info, fields);
    if (done.outcome() == nix::remote::Done::GIVEN_BACK || done.outcome() == nix::remote::Done::NO_SHOW) {
        // The client uploads a missing input to this worker, which can then run the drv.
        bool const blameless =
            done.reason() == nix::remote::Done::DRAINING || done.reason() == nix::remote::Done::INPUT_UNAVAILABLE;
        bool const held = core.giveBack(lease, blameless ? sched::GaveBack::worker : sched::GaveBack::drv);
        if (held && done.reason() == nix::remote::Done::TRANSIENT_FAILURE) {
            if (auto const rest = core.failed(wid, nowMs())) {
                log(
                    LogLevel::info,
                    {{"event", "rested"},
                     {"addr", core.worker(wid).addr},
                     {"reason", "failing"},
                     {"seconds", std::to_string(static_cast<uint64_t>(*rest / msPerSecond))}});
                membershipChangedLocked();
            }
        }
        metrics.event("given_back_" + nix::remote::Done::Reason_Name(done.reason()));
        placeabilityChangedLocked(); // its followers may have no worker left
        return;
    }
    std::vector<std::pair<std::string_view, uint64_t>> outputs;
    if (done.outcome() == nix::remote::Done::BUILT) {
        for (const auto & out : done.outputs()) {
            outputs.emplace_back(out.path(), out.nar_size());
        }
    }
    core.done(lease, outputs);
}

void Dispatcher::workerMsgLocked(Worker & worker, const nix::remote::WorkerMsg & msg)
{
    if (msg.has_hello()) {
        onHello(worker, msg.hello());
    } else if (!worker.id) {
        throw nix::Error("WorkerSession: first message must be Hello");
    } else if (msg.has_done()) {
        onDone(*worker.id, msg.done());
    } else if (msg.has_load()) {
        core.setDraining(*worker.id, msg.load().draining());
        membershipChangedLocked();
        placeabilityChangedLocked();
    }
}

void Dispatcher::workerGone(Worker & worker)
{
    const Lock lock(*this);
    if (!worker.id) {
        return;
    }
    log(LogLevel::info, {{"event", "worker_gone"}, {"addr", core.worker(*worker.id).addr}});
    core.workerGone(*worker.id, nowMs());
    workers.erase(*worker.id);
    membershipChangedLocked();
    dispatchLocked();
    placeabilityChangedLocked();
    metrics.schedWorkers(core.workersUp());
    metrics.schedRested(core.resting());
    exportStats(false);
    worker.id.reset();
}

} // namespace nixgrpc
