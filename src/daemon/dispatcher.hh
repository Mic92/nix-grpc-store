#pragma once
// The scheduler as seen by its transports: one mutex around sched::Core,
// connected clients and workers as send callbacks. No gRPC here so the
// benchmark and the in-process worker drive the same code as the RPCs.
//
// Locking is annotated for clang -Wthread-safety: public entry points must be
// called without `mutex`, *Locked helpers with it. Send closures run under it
// and may only enqueue (see afterUnlock).

#include <map>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <thread>
#include <unordered_set>
#include <flat_map>
#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>
#include <prometheus/counter.h>
#include <prometheus/gauge.h>

#include "logfmt.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"
#include "scheduler.hh"

namespace nixgrpc {

class Dispatcher
{
public:
    using ClientSend = std::function<bool(const nix::remote::SchedMsg &)>;
    using WorkerSend = std::function<bool(const nix::remote::SchedCmd &)>;
    // Subset of `outKeys` the shared cache has. May block (HTTP).
    using PresentFn = std::function<std::unordered_set<std::string>(const std::vector<std::string> & outKeys)>;

    struct Config
    {
        std::string defaultSystem; // for Want/Hello with empty or "builtin" system
        PresentFn present;         // unset: nothing is ever Cached
        // present() runs on this many side threads so gRPC threads never block
        // on niks3; throughput is threads / RTT. 0: on the caller's thread.
        static constexpr unsigned defaultLookupThreads = 32;
        unsigned lookupThreads = defaultLookupThreads;
        LogLevel logLevel = LogLevel::info;
        // Unset: the steady clock, and the dispatcher calls tick() itself
        // every second. Set: the caller owns time and calls tick().
        std::function<double()> nowMs;
        // The longest a client may have a build kept once it leaves
        // (Want.linger_s): the daemon's --max-linger. 0 keeps nothing.
        double maxLingerMs = 0;
    };

    Dispatcher(Config config, Metrics & metrics);
    ~Dispatcher();
    Dispatcher(const Dispatcher &) = delete;
    auto operator=(const Dispatcher &) -> Dispatcher & = delete;
    Dispatcher(Dispatcher &&) = delete;
    auto operator=(Dispatcher &&) -> Dispatcher & = delete;

    // A stream message from its arrival until it is applied.
    struct Pending
    {
        nix::remote::ClientMsgs msgs;
        std::vector<bool> cached;
        bool ready = false; // its lookup returned: `cached` is set
    };

    // One per Schedule stream.
    struct Client
    {
        sched::ClientId id = 0;
        ClientSend send;
        std::function<void()> abort; // ends the stream; for errors off its thread
        bool gone = false;  // under Dispatcher::mutex
        // Its messages in the order they came. Their lookups return in any
        // order; each is applied once every one before it has been. `order`
        // is held while a message is applied, so also across the calls
        // deferred with afterUnlock: none may call clientMsgs for this client.
        absl::Mutex order;
        std::deque<Pending> pending ABSL_GUARDED_BY(order);
    };

    using ClientPtr = std::shared_ptr<Client>;

    // Clients of one `owner` share its place in the queue.
    auto connectClient(ClientSend send, std::function<void()> abort, std::string_view owner = {}) -> ClientPtr;
    // May hand the batch to the lookup pool; `client` is kept alive until applied.
    // One client's batches are applied in the order of these calls.
    void clientMsgs(const ClientPtr & client, const nix::remote::ClientMsgs & msgs);
    void clientGone(const ClientPtr & client);

    // One per WorkerSession stream (or the in-process builder).
    struct Worker
    {
        WorkerSend send;
        std::function<void()> abort; // ends the stream once the dispatcher dropped the session
        std::optional<sched::WorkerId> id; // under Dispatcher::mutex; set while `workers` has it
    };

    // A worker in this process. `deliver` gets each command.
    auto loopbackWorker(std::function<void(const nix::remote::SchedCmd &)> deliver) -> std::shared_ptr<Worker>;

    // Throws on protocol violations; the caller closes the stream.
    void workerMsgs(Worker & worker, const nix::remote::WorkerMsgs & msgs);
    void workerGone(Worker & worker);

    // For send closures, which run under the mutex: queue `fn` (e.g. the
    // transport's write kick) to run right after it is released.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void afterUnlock(std::function<void()> func);

    // Names the mutex for annotations on send closures. Never lock through it.
    ABSL_LOCK_RETURNED(mutex) auto sendLock() const -> const absl::Mutex &
    {
        return mutex;
    }

    // What is due by now: revokes builds whose last client stayed away.
    void tick();

    // Tell every connected peer the streams are about to close on purpose.
    void restarting();
    void serving();

    struct Member
    {
        std::string addr;
        bool draining = false;
    };
    // The builders the balancer dials, by system.
    using Membership = std::flat_map<std::string, std::vector<Member>>;
    [[nodiscard]] auto membership() const -> std::shared_ptr<const Membership>;
    // The builders the balancer may use for `system`. Normally the ones
    // that build for it. If there are none, all builders: queries and
    // uploads work on any of them, and no build is assigned for that system.
    [[nodiscard]] static auto membersFor(const Membership & members, const std::string & system) -> std::vector<Member>;

    // `wake` runs without the mutex, after every change.
    auto watchMembership(std::function<void()> wake) -> uint64_t;
    void unwatchMembership(uint64_t watcher);

private:
    // Scoped lock that runs the afterUnlock queue on release.
    class ABSL_SCOPED_LOCKABLE Lock
    {
    public:
        explicit Lock(Dispatcher & disp) ABSL_EXCLUSIVE_LOCK_FUNCTION(disp.mutex);
        ~Lock() ABSL_UNLOCK_FUNCTION();
        Lock(const Lock &) = delete;
        auto operator=(const Lock &) -> Lock & = delete;
        Lock(Lock &&) = delete;
        auto operator=(Lock &&) -> Lock & = delete;

    private:
        Dispatcher & disp;
    };

    using Clock = std::chrono::steady_clock;
    Config config;
    Metrics & metrics;
    // Looked up once: a lookup by label takes the registry's lock.
    prometheus::Counter & assignedCtr;
    prometheus::Counter & cachedCtr;
    prometheus::Histogram & lookupQueuedSeconds;
    prometheus::Histogram & lookupCacheSeconds;
    prometheus::Histogram & lookupAsked;
    prometheus::Histogram & lookupPresent;
    const Clock::time_point epoch = Clock::now();
    absl::Mutex mutex;
    std::unordered_map<std::string, prometheus::Histogram *> queueWaitBySystem ABSL_GUARDED_BY(mutex);
    std::unordered_map<int, prometheus::Counter *> doneByOutcome ABSL_GUARDED_BY(mutex);
    std::vector<std::function<void()>> deferred ABSL_GUARDED_BY(mutex);
    sched::Core core ABSL_GUARDED_BY(mutex);
    std::unordered_map<sched::ClientId, ClientSend> clients ABSL_GUARDED_BY(mutex);
    // The live session of each worker. A stale one, replaced by a re-Hello, is not here.
    std::unordered_map<sched::WorkerId, Worker *> workers ABSL_GUARDED_BY(mutex);
    bool lettingGo ABSL_GUARDED_BY(mutex) = false;
    std::optional<double> statsAtMs ABSL_GUARDED_BY(mutex);
    std::map<sched::Core::StatsKey, std::vector<prometheus::Gauge *>> statGauges ABSL_GUARDED_BY(mutex);
    std::atomic<sched::ClientId> nextClient{1};
    std::map<uint64_t, std::function<void()>> watchers ABSL_GUARDED_BY(mutex);
    mutable absl::Mutex publishedMutex ABSL_ACQUIRED_AFTER(mutex);
    std::shared_ptr<const Membership> published ABSL_GUARDED_BY(publishedMutex) = std::make_shared<const Membership>();
    uint64_t nextWatcher ABSL_GUARDED_BY(mutex) = 1;

    // Side pool for present() so gRPC threads never block on niks3.
    struct LookupJob
    {
        ClientPtr client;
        Pending * pending = nullptr; // in client->pending
        double sinceMs = 0;
    };

    absl::Mutex lookupMutex ABSL_ACQUIRED_AFTER(mutex);
    std::deque<LookupJob> lookupQueue ABSL_GUARDED_BY(lookupMutex);
    bool lookupStop ABSL_GUARDED_BY(lookupMutex) = false;
    std::vector<std::thread> lookupThreads;
    // exportStats skips a call within a second of the last one. The skipped
    // update would wait for the next event, minutes away while every build
    // runs, so this thread sends it.
    bool statsPending ABSL_GUARDED_BY(mutex) = false;
    bool statsStop ABSL_GUARDED_BY(mutex) = false;
    std::thread statsThread;

    [[nodiscard]] auto nowMs() const -> double;
    // Log lines of the current critical section. Lock writes them once the
    // mutex is released, so a slow stderr does not hold up scheduling.
    std::string logged ABSL_GUARDED_BY(mutex);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void log(LogLevel level, std::span<const LogField> fields);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void log(LogLevel level, std::initializer_list<LogField> fields);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void debugLog(std::initializer_list<LogField> fields);
    [[nodiscard]] auto systemFor(std::string_view system) const -> std::string_view;
    [[nodiscard]] static auto wantsLookup(const nix::remote::Want & want) -> bool;
    // One present() call for all Wants in `msgs`; which of them are cached.
    [[nodiscard]] auto lookup(const nix::remote::ClientMsgs & msgs) const -> std::vector<bool>;
    void applyClientMsgs(Client & client, const nix::remote::ClientMsgs & msgs, const std::vector<bool> & cached)
        ABSL_EXCLUSIVE_LOCKS_REQUIRED(client.order);
    // `pending`'s lookup returned: applies what is now first in line.
    void looked(Client & client, Pending & pending, std::vector<bool> cached);
    void lookupLoop();
    void statsLoop();
    // Run dispatch and deliver Expect (first) and Assigned.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void dispatchLocked();
    // True if it dropped a worker, whose derivations are then queued again.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) auto dispatchOnceLocked() -> bool;
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void membershipChangedLocked();
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void wakeWatchersLocked();
    // Per-system gauges. O(entries), so at most once a second unless forced.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void exportStats(bool force);
    // `onceUncalled`: the builder ends it only once no call waits for it.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void revokeOn(
        sched::WorkerId wid, const std::string & drvPath, bool onceUncalled = false);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void tickLocked();
    // Revoke or forget the builds kept for a client whose linger or hold is over.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void expireLingersLocked();
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void placeabilityChangedLocked();
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void sendToFollowers(sched::DrvId drv, const nix::remote::SchedMsg & msg);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) auto assignedMsg(sched::DrvId drv) const -> nix::remote::SchedMsg;
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) auto unplaceableMsg(const sched::Entry & ent) const -> nix::remote::SchedMsg;
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void supersede(sched::DrvId drv, sched::WorkerId loser);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void onDone(sched::WorkerId wid, const nix::remote::Done & done);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void untrackLocked(sched::WorkerId wid);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void onHello(Worker & worker, const nix::remote::Hello & hel);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void workerMsgLocked(Worker & worker, const nix::remote::WorkerMsg & msg);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void onWant(Client & client, const nix::remote::Want & want, bool cached);
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void onCancel(Client & client, const nix::remote::Cancel & cancel);
    // Ends a lease (Release) and answers Released.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) void onRelease(Client & client, const nix::remote::Release & release);
};

} // namespace nixgrpc
