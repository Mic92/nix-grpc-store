// A worker can have more than one reason to take no builds. It tells the
// scheduler it takes builds again only when the last one is gone, and its
// metric shows which ones hold.

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <print>
#include <thread>
#include <vector>

#include "builder.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"

namespace {

using nixgrpc::Builder;

// A scheduler ends a session whose first message is not Hello.
auto greetsFirst() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    std::vector<bool> hellos;
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        hellos.push_back(msg.has_hello());
        return true;
    });
    builder.setUnavailable(Builder::Unavailable::lowDisk, true);
    builder.greet();
    return hellos == std::vector<bool>{true, false};
}

constexpr std::chrono::seconds hung{20};
constexpr std::chrono::seconds atOnce{2}; // well below the wait for a late assignment
constexpr std::chrono::milliseconds headStart{100};

auto expectOf(uint64_t assignId) -> nix::remote::Expect
{
    nix::remote::Expect exp;
    exp.set_drv_path("a.drv");
    exp.set_assign_id(assignId);
    return exp;
}

// A Revoke of a.drv: from a scheduler handing over if `onceUncalled`,
// otherwise outright.
auto revokeOf(bool onceUncalled) -> nix::remote::Revoke
{
    nix::remote::Revoke rev;
    rev.set_drv_path("a.drv");
    rev.set_once_uncalled(onceUncalled);
    return rev;
}

// The scheduler tells the worker and the client at the same time, on two
// streams. The client's call may be the first to arrive.
auto earlyCallWaits() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    auto call = std::async(std::launch::async, [&] -> bool { return builder.claim("a.drv", 2); });
    std::this_thread::sleep_for(headStart);
    builder.onExpect(expectOf(2));
    return call.wait_for(hung) == std::future_status::ready && call.get();
}

// The worker read a later assignment already, so this one is not on its way.
auto staleCallIsRefusedAtOnce() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(2));
    auto call = std::async(std::launch::async, [&] -> bool { return builder.claim("b.drv", 1); });
    return call.wait_for(atOnce) == std::future_status::ready && !call.get();
}

// A broken call does not end its build, whoever made it: only the
// scheduler does, by a Revoke.
auto aBrokenCallEndsNoBuild() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(1));
    auto const first = builder.admit("a.drv");
    if (!first) {
        return false;
    }
    auto const second = builder.admit("a.drv");
    return second && second->attach && !first->shared->uncalled(true);
}

// A scheduler handing over revokes a build once no call waits for it
// (Revoke.once_uncalled): a kept build then ends when its caller is gone, and
// not while it waits.
auto aRevokeOnceUncalledMarksAKeptBuild() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(1));
    auto const first = builder.admit("a.drv");
    if (!first || first->shared->uncalled(true)) {
        return false;
    }
    builder.onRevoke(revokeOf(true));
    auto const & shared = *first->shared;
    return !shared.revoked && shared.revokeOnceUncalled && !shared.uncalled(false) && shared.uncalled(true);
}

// A call that attaches waits for the build from the moment it is admitted,
// before it gets to wait: a build revoked once uncalled whose owner's caller
// is gone must not end in between. Once the attached call is over, it ends.
auto anAttachedCallKeepsARevokedBuildFromItsAdmission() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(1));
    auto const owner = builder.admit("a.drv");
    if (!owner) {
        return false;
    }
    builder.onRevoke(revokeOf(true));
    auto attacher = builder.admit("a.drv");
    if (!attacher || !attacher->attach || owner->shared->uncalled(true)) {
        return false;
    }
    attacher.reset();
    return owner->shared->uncalled(true);
}

// The owner's cancel poll that ends such a build uncalled marks it so.
auto anEndUncalledIsMarked() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(1));
    auto const first = builder.admit("a.drv");
    if (!first) {
        return false;
    }
    builder.onRevoke(revokeOf(true));
    auto & shared = *first->shared;
    return !shared.endsUncalled(false) && !shared.endedUncalled && shared.endsUncalled(true) && shared.endedUncalled;
}

// A running build revoked once uncalled, outright, or both, ends cancelled;
// one revoke ended it, counted once however it came, and a build no revoke
// ended counts none. Only an outright one tells its caller it was superseded.
auto revokedEndsCountOnce() -> bool
{
    for (bool const onceUncalled : {false, true}) {
        for (bool const outright : {false, true}) {
            nixgrpc::Metrics metrics{""};
            Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
            builder.onExpect(expectOf(1));
            auto const owner = builder.admit("a.drv");
            if (!owner) {
                return false;
            }
            if (onceUncalled) {
                builder.onRevoke(revokeOf(true));
            }
            static_cast<void>(owner->shared->endsUncalled(true));
            if (outright) {
                builder.onRevoke(revokeOf(false));
            }
            builder.finished("a.drv", nix::remote::Done::CANCELLED, {}, {});
            bool const superseded = builder.endedCancelled(*owner->shared, "a.drv");
            double const want = onceUncalled || outright ? 1 : 0;
            if (metrics.eventCounter("revoked").Value() != want || superseded != outright) {
                return false;
            }
        }
    }
    return true;
}

auto run() -> int
{
    if (!aRevokeOnceUncalledMarksAKeptBuild()) {
        std::println("FAIL a revoke once uncalled does not mark a kept build to end once uncalled");
        return EXIT_FAILURE;
    }
    if (!anAttachedCallKeepsARevokedBuildFromItsAdmission()) {
        std::println("FAIL an attached call does not keep a build revoked once uncalled from its admission");
        return EXIT_FAILURE;
    }
    if (!anEndUncalledIsMarked()) {
        std::println("FAIL a build ended uncalled after a revoke once uncalled is not marked so");
        return EXIT_FAILURE;
    }
    if (!revokedEndsCountOnce()) {
        std::println("FAIL a revoked build is not counted once as revoked");
        return EXIT_FAILURE;
    }
    if (!aBrokenCallEndsNoBuild()) {
        std::println("FAIL a broken call ends the build of a caller that does not cancel at the scheduler");
        return EXIT_FAILURE;
    }
    if (!earlyCallWaits()) {
        std::println("FAIL a call that arrives before its assignment is not served once the assignment arrives");
        return EXIT_FAILURE;
    }
    if (!staleCallIsRefusedAtOnce()) {
        std::println("FAIL a call for an assignment that is over waits for it");
        return EXIT_FAILURE;
    }
    if (!greetsFirst()) {
        std::println("FAIL a worker that takes no builds from the start says so before its Hello");
        return EXIT_FAILURE;
    }
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    std::vector<bool> told;
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        if (msg.has_load()) {
            told.push_back(msg.load().draining());
        }
        return true;
    });
    builder.greet();

    builder.setUnavailable(Builder::Unavailable::lowDisk, true);
    builder.setUnavailable(Builder::Unavailable::stopping, true);
    builder.setUnavailable(Builder::Unavailable::lowDisk, false);
    if (told != std::vector<bool>{true}) {
        std::println("FAIL a stopping worker takes builds again once its disk has room");
        return EXIT_FAILURE;
    }
    if (metrics.unavailableNow("low_disk") != 0 || metrics.unavailableNow("stopping") != 1
        || metrics.unavailableNow("local_daemon") != 0) {
        std::println("FAIL the metric does not show stopping as the only reason");
        return EXIT_FAILURE;
    }
    builder.setUnavailable(Builder::Unavailable::stopping, false);
    if (told != std::vector<bool>{true, false}) {
        std::println("FAIL a worker with no reason left does not take builds again");
        return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}

} // namespace

auto main() -> int
{
    try {
        return run();
    } catch (...) {
        return EXIT_FAILURE;
    }
}
