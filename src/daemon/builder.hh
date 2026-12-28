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

#include <sys/types.h>

#include <nix/util/sync.hh>

#include "log-spill.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"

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
    // Not 0: it runs in that older generation of this node, which reports
    // its end (takeover.hh). Calls for it here wait for that.
    pid_t runsIn = 0;
    // Calls here waiting for it while it runs in `runsIn`, which counts them
    // as attached.
    unsigned waiters = 0;
    // Claimed at the generation before, by a client that has not reached us
    // or our scheduler since: reported as claimed, given back as unclaimed.
    bool claimedThere = false;

    // Second BuildDerivation for the same drv attaches here.
    struct Shared
    {
        std::mutex mutex;
        std::condition_variable cv;
        std::atomic<bool> revoked{false}; // scheduler moved the drv to a worker further along
        std::atomic<unsigned> attached{0};  // callers waiting in attach(); the build outlives its first caller for them
        bool finished = false;
        std::string resultWire; // BuildDerivationDone serialised
        // Written before `finished`.
        std::array<uint64_t, 3> settings{};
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
    // Delivers a message to the scheduler. False if no session is up.
    using SendFn = std::function<bool(const nix::remote::WorkerMsg &)>;

    // A build's end as one generation of a node reports it to the next
    // (takeover.hh): its Done, and what a caller waiting for it gets.
    struct Ended
    {
        nix::remote::Done done;
        std::array<uint64_t, 3> settings{};
        std::string resultWire;
    };
    using HandOffFn = std::function<void(const Ended &)>;
    // A claimed build that changes generation: it runs in `runsIn`, or, if 0,
    // it is claimed but runs nowhere yet.
    struct Moved
    {
        pid_t runsIn = 0;
        uint64_t assignId = 0;
        std::string drvPath;
    };
    // What the generation that runs an adopted build learns from here: the
    // scheduler revoked it, or the first call here waits for it, or the last
    // one stopped waiting.
    enum class Tell : uint8_t { revoke, attach, detach };
    using TellFn = std::function<void(pid_t runsIn, Tell what, const std::string & drvPath)>;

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

    // Sent on every (re)connect. Reports the builds a client came for and
    // forgets the Expects nobody claimed.
    auto hello() -> nix::remote::WorkerMsg;
    // False if the session is gone.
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

    // Give back unclaimed Expects nobody came for. Called from the serve loop.
    void tick();

    // A successor takes the node over. Under the lock that orders every
    // Done: reports to `report` what it would take on (the builds running in
    // this process as `self`, those running in older ones, and the claimed
    // ones). If `report` says it took them, this process forgets all but its
    // own and sends every Done to `sink` instead of the scheduler; else
    // nothing changes. Returns what `report` said.
    auto handOff(pid_t self, const std::function<bool(const std::vector<Moved> &)> & report, HandOffFn sink)
        -> bool;
    // The successor's side, before its first Hello: what handOff() reported.
    // What it tells the older generations waits until startTelling(), once
    // it is the main process: until then the predecessor reads nothing but
    // its verdict's answer.
    void adopt(const std::vector<Moved> & moved, TellFn tell);
    void startTelling();
    // A call here starts or stops waiting for `shared`, the build of
    // `drvPath`: if that runs in an older generation, the first and the last
    // tell it so.
    void waiting(const std::string & drvPath, const std::shared_ptr<Expected::Shared> & shared, bool waits);
    // The successor says whether a call there waits for a build that runs
    // here: as an attached caller, it keeps the build alive.
    void waitedFor(const std::string & drvPath, bool waits);
    // An older generation ended one of the builds adopted from it.
    void endedElsewhere(pid_t runsIn, const Ended & ended);
    // That generation exited: what still ran there is given back.
    void goneElsewhere(pid_t runsIn);

    // Swapped by the session thread on every (re)connect.
    void setSend(SendFn send);
    auto send(const nix::remote::WorkerMsg & msg) const -> bool;

private:
    Config config;
    Metrics & metrics;

    // A record for an older generation (TellFn).
    struct Told
    {
        pid_t runsIn = 0;
        Tell what = Tell::revoke;
        std::string drvPath;
    };

    struct State
    {
        std::unordered_map<std::string, Expected> expected;
        uint64_t newestExpect = 0; // highest assign_id read in this session
        // Shared, so that tellOut() copies it without allocating. Set by
        // adopt(), used once startTelling() has run; that never ends.
        std::shared_ptr<const TellFn> tellElsewhere;
        bool telling = false;
        // Told under the lock, sent by tellOut().
        std::vector<Told> told;
    };
    // Held while sending what is told: in the order told.
    std::mutex tellOrder;
    void tellOut();

    mutable nix::Sync<State> state;
    mutable nix::Sync<SendFn> sendFn;
    // Set by handOff(): where every Done goes from then on.
    nix::Sync<HandOffFn> handedTo;
    std::atomic<uint8_t> unavailable_{0};
    // Orders the Load messages of concurrent setUnavailable() calls, and
    // keeps them behind the Hello of their session.
    std::mutex unavailableMutex;
    std::function<void(bool)> availability_;
    bool greeted_ = false;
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
        nix::remote::Done::Reason reason = nix::remote::Done::REASON_UNSPECIFIED,
        const Expected::Shared * shared = nullptr);
    void giveBack(const std::vector<std::pair<std::string, uint64_t>> & drvs, nix::remote::Done::Reason reason);
    auto takeUnclaimed(const std::function<bool(const Expected &)> & pred) -> std::vector<std::pair<std::string, uint64_t>>;
};

} // namespace nixgrpc
