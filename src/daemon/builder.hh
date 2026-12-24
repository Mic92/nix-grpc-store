#pragma once
// The worker's side of the scheduler protocol: the Expect table that gates
// BuildDerivation and the messages it sends back. No gRPC here, so tests
// drive the same code as the session does.

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <nix/util/sync.hh>

#include "log-spill.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"
#include "scheduler.hh"

namespace nixgrpc {

using Clock = std::chrono::steady_clock;

// One assignment the builder accepted from its scheduler.
struct Expected
{
    uint64_t assignId = 0;
    Clock::time_point since;
    // A client reached us for it. The worker then holds the lease until Done,
    // a give-back or a Revoke: the scheduler revokes it if its client leaves.
    bool claimed = false;
    bool running = false;

    // Second BuildDerivation for the same drv attaches here.
    struct Shared
    {
        std::mutex mutex;
        std::condition_variable cv;
        std::atomic<bool> revoked{false}; // scheduler moved the drv to a worker further along
        std::atomic<unsigned> attached{0};  // callers waiting in attach(); the build outlives its first caller for them
        bool finished = false;
        std::string resultWire; // BuildDerivationDone serialised
        // The build mode and limits it ran with, and whether it built. Written before `finished`.
        std::array<uint64_t, 3> settings{};
        bool built = false;
        LogSpill spill; // the owner's build log, replayed to whoever attaches

        // Owner only. Waking under the lock keeps an attacher that just
        // checked `written()` from sleeping through this record.
        void logged(SpillKind kind, std::string_view text)
        {
            spill.append(kind, text);
            const std::scoped_lock lock(mutex);
            cv.notify_all();
        }
    };

    std::shared_ptr<Shared> shared = std::make_shared<Shared>();
};

// Builder side: Expect table + outgoing session.
class Builder
{
public:
    // Delivers messages to the scheduler, which takes them in one go: it
    // places nothing between them. False if no session is up.
    using SendFn = std::function<bool(const nix::remote::WorkerMsgs &)>;

    // What the worker tells the scheduler about itself.
    struct Config
    {
        std::string advertise;
        std::vector<std::string> systems; // first is the native one
        std::vector<std::string> features;
        uint32_t maxJobs = 0;
        std::function<Clock::time_point()> now = Clock::now;
    };

    Builder(Config config, Metrics & metrics);

    // From the scheduler.
    void onExpect(const nix::remote::Expect & exp);
    void onRevoke(const nix::remote::Revoke & rev);

    // BuildDerivation entry: nullopt => FAILED_PRECONDITION. `attach` set if
    // the drv already runs. Caller then waits on it instead of building.
    struct Admission
    {
        std::shared_ptr<Expected::Shared> shared;
        uint64_t assignId = 0;
        bool attach = false;
    };

    // Any BuildDerivation for the drv, also one answered NOT_FOUND.
    // False if the worker does not expect the drv. `assignId` names the
    // caller's assignment, 0 if it does not say. Waits a short while for an
    // assignment that is still on its way.
    auto claim(const std::string & drvPath, uint64_t assignId = 0) -> bool;
    auto admit(const std::string & drvPath) -> std::optional<Admission>;
    void finished(
        const std::string & drvPath,
        nix::remote::Done::Outcome outcome,
        const std::vector<std::pair<std::string, uint64_t>> & outputs,
        std::string resultWire,
        nix::remote::Done::Reason reason = nix::remote::Done::REASON_UNSPECIFIED);
    [[nodiscard]] auto holding() const -> size_t;

    // Sends the Hello, with the drain, on every (re)connect. False if the
    // session is gone.
    auto greet() -> bool;
    // Why this worker takes no new builds. It takes none while any holds.
    enum class Unavailable : uint8_t {
        stopping = 1U << 0U,
        lowDisk = 1U << 1U,
        localDaemonDown = 1U << 2U,
    };
    void setUnavailable(Unavailable why, bool holds);
    // `changed` hears whether the worker takes builds, now and on every change.
    void onAvailability(std::function<void(bool)> changed);
    // Every publish to the cache reports how it went. The scheduler hears
    // when that changes, see Load.publish_failing.
    void published(bool works);
    // The `reason` label of nix_grpc_unavailable.
    [[nodiscard]] static constexpr auto name(Unavailable why) -> std::string_view
    {
        switch (why) {
        case Unavailable::stopping:
            return "stopping";
        case Unavailable::lowDisk:
            return "low_disk";
        case Unavailable::localDaemonDown:
            return "local_daemon";
        }
        return "";
    }

    [[nodiscard]] auto draining() const -> bool
    {
        return unavailable_ != 0;
    }

    // The machines its nix-daemon hands builds on to (Hello.machines), none
    // at first. A change is also sent to the scheduler, in a Load.
    void setMachines(std::vector<sched::Machine> machines);

    // Give back unclaimed Expects nobody came for. Called from the serve loop.
    void tick();

    // Swapped by the session thread on every (re)connect.
    void setSend(SendFn send);
    auto send(const nix::remote::WorkerMsg & msg) const -> bool;
    auto send(const nix::remote::WorkerMsgs & msgs) const -> bool;

private:
    // Reports the builds a client came for and forgets the Expects nobody
    // claimed. Only greet() sends it, so it never goes without the drain.
    auto hello() -> nix::remote::WorkerMsg;
    // The builder's whole state, as every Load states it. Under
    // unavailableMutex.
    [[nodiscard]] auto load() const -> nix::remote::WorkerMsg;

    Config config;
    Metrics & metrics;

    struct State
    {
        std::unordered_map<std::string, Expected> expected;
        uint64_t newestExpect = 0; // highest assign_id read in this session
    };

    mutable nix::Sync<State> state;
    mutable nix::Sync<SendFn> sendFn;
    std::atomic<uint8_t> unavailable_{0};
    std::vector<sched::Machine> machines_; // under unavailableMutex
    // Orders the Load messages of concurrent changes, and keeps them behind
    // the Hello of their session.
    std::mutex unavailableMutex;
    std::function<void(bool)> availability_;
    bool greeted_ = false;
    std::atomic<bool> publishFailing_{false};
    static constexpr std::chrono::seconds expectTimeout{60};
    // How long a call waits for an Expect the scheduler has sent but this
    // worker has not read yet.
    static constexpr std::chrono::seconds expectLag{5};
    std::condition_variable expectArrived;

    void sendDone(
        const std::string & drvPath,
        uint64_t assignId,
        nix::remote::Done::Outcome outcome,
        const std::vector<std::pair<std::string, uint64_t>> & outputs,
        nix::remote::Done::Reason reason = nix::remote::Done::REASON_UNSPECIFIED);
    void giveBack(const std::vector<std::pair<std::string, uint64_t>> & drvs, nix::remote::Done::Reason reason);
    auto takeUnclaimed(const std::function<bool(const Expected &)> & pred) -> std::vector<std::pair<std::string, uint64_t>>;
};

} // namespace nixgrpc
