// A worker can have more than one reason to take no builds. It tells the
// scheduler it takes builds again only when the last one is gone, and its
// metric shows which ones hold.

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <print>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "builder.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"

namespace {

using nix::remote::Done;
using nixgrpc::Builder;
using nixgrpc::Clock;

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

auto expectOf(uint64_t assignId, const std::string & drv = "a.drv") -> nix::remote::Expect
{
    nix::remote::Expect exp;
    exp.set_drv_path(drv);
    exp.set_assign_id(assignId);
    return exp;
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

// One tick of the clock past the builder's wait for a call.
constexpr auto unclaimedTooLong = Builder::unclaimedFor() + Clock::duration{1};

using Outputs = Builder::Outputs;

// Asks the store at once, on the tick's own thread.
auto const runNow = [](const std::function<void()> & task) -> void { task(); };

// Asks with `ask`, on a connection with nothing to end.
auto askWith(const Builder::BuiltHere & ask) -> Builder::NewAsker
{
    return [ask] -> Builder::Asker { return {.ask = ask, .end = [] -> void {}}; };
}

// A builder on a clock the test moves, and the Dones it sends.
struct Quiet
{
    nixgrpc::Metrics metrics{""};
    Clock::time_point now = Clock::now();
    Builder builder{
        {.advertise = "w:0",
         .systems = {"x86_64-linux"},
         .features = {},
         .maxJobs = 2,
         .now = [this] -> Clock::time_point { return now; }},
        metrics};
    std::vector<Done> dones;

    Quiet()
    {
        builder.setSend([this](const nix::remote::WorkerMsg & msg) -> bool {
            if (msg.has_done()) {
                dones.push_back(msg.done());
            }
            return true;
        });
        builder.greet();
    }
};

// A placement nobody claims for expectTimeout, whose outputs this node's
// store has (a predecessor built them for a client that never calls here),
// is finished as BUILT with those outputs, not given back to be placed
// again. One a client claimed is its call's to finish, whatever the store
// says.
auto unclaimedBuiltHereIsFinished() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    std::vector<std::string> asked;
    constexpr uint64_t narSize = 7;
    builder.checkBuiltWith(
        askWith([&](const std::string & drv) -> std::optional<Outputs> {
            asked.push_back(drv);
            return Outputs{{"/nix/store/" + drv + "-out", narSize}};
        }),
        runNow);
    builder.onExpect(expectOf(1, "a.drv"));
    builder.onExpect(expectOf(2, "b.drv"));
    builder.claim("b.drv");
    builder.tick();
    // A client may still call: not asked yet.
    if (!quiet.dones.empty() || !asked.empty()) {
        return false;
    }
    quiet.now += unclaimedTooLong;
    builder.tick();
    return asked == std::vector<std::string>{"a.drv"} && quiet.dones.size() == 1
           && quiet.dones.at(0).drv_path() == "a.drv" && quiet.dones.at(0).assign_id() == 1
           && quiet.dones.at(0).outcome() == Done::BUILT && quiet.dones.at(0).outputs_size() == 1
           && quiet.dones.at(0).outputs(0).nar_size() == narSize && builder.holding() == 1;
}

// The store is asked outside the builder's lock. A client that claims the
// drv meanwhile builds it: the probe's answer does not end its claim.
auto aClaimDuringTheProbeKeepsIt() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    builder.checkBuiltWith(
        askWith([&](const std::string & drv) -> std::optional<Outputs> {
            builder.claim(drv);
            return Outputs{{"/nix/store/" + drv + "-out", 1}};
        }),
        runNow);
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    builder.tick();
    return quiet.dones.empty() && builder.holding() == 1;
}

// The drv is placed here again while the store is asked: the answer is for
// the placement asked about, not for the newer one, even once that is due
// too; the newer one is asked about and finished in its own name. The asks
// run when the test says.
auto aPlacementDuringTheProbeIsFinishedAsItself() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    std::vector<std::function<void()>> asks;
    builder.checkBuiltWith(
        askWith([](const std::string & drv) -> std::optional<Outputs> { return Outputs{{"/nix/store/" + drv + "-out", 1}}; }),
        [&](const std::function<void()> & task) -> void { asks.push_back(task); });
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    builder.tick();
    builder.onExpect(expectOf(2, "a.drv"));
    quiet.now += unclaimedTooLong;
    asks.at(0)(); // the answer for the first placement comes in now
    builder.tick();
    if (asks.size() != 2 || !quiet.dones.empty() || builder.holding() != 1) {
        return false;
    }
    asks.at(1)();
    builder.tick();
    return quiet.dones.size() == 1 && quiet.dones.at(0).assign_id() == 2 && builder.holding() == 0;
}

// A nix-daemon that took the connection and never answers the question
// (the daemon watch's handshake passes). The serve loop pets systemd's
// watchdog and ticks the builder: a tick does not wait for the store, the
// placement is given back once unclaimed for twice the wait for a call, as
// one the store never answered for, the ask is ended then (its connection
// shut down, here: `end`), and the builder goes away at once. Every wait
// here is bounded; the store is let go at the end.
struct NeverAnswered
{
    bool costsNoPlacement = false;
    int asks = 0; // connections asked on while the store hangs, over two ticks
    bool askEnds = false;
};

auto aStoreThatNeverAnswers() -> NeverAnswered
{
    auto quiet = std::make_unique<Quiet>();
    auto & builder = quiet->builder;
    // What the store saw; shared with ask threads that may outlive this.
    struct Seen
    {
        std::mutex mutex;
        std::condition_variable changed;
        int connections = 0;
        int asks = 0;
        int returned = 0;
        bool ended = false;    // the connection was shut down
        bool released = false; // the test lets the store go
    };
    auto seen = std::make_shared<Seen>();
    auto const wait = [&](std::chrono::seconds bound, auto until) -> void {
        std::unique_lock lock(seen->mutex);
        seen->changed.wait_for(lock, bound, until);
    };
    auto const silent = [seen](const std::string &) -> std::optional<Outputs> {
        std::unique_lock lock(seen->mutex);
        seen->asks++;
        seen->changed.notify_all();
        seen->changed.wait(lock, [&] -> bool { return seen->ended || seen->released; });
        seen->returned++;
        seen->changed.notify_all();
        if (seen->ended) {
            throw std::runtime_error("the connection was shut down");
        }
        return std::nullopt;
    };
    builder.checkBuiltWith([seen, silent] -> Builder::Asker {
        {
            std::scoped_lock const lock(seen->mutex);
            seen->connections++;
        }
        return {.ask = silent, .end = [seen] -> void {
                    std::scoped_lock const lock(seen->mutex);
                    seen->ended = true;
                    seen->changed.notify_all();
                }};
    });
    builder.onExpect(expectOf(1, "a.drv"));
    quiet->now += unclaimedTooLong;
    // A step that does not return in time is not waited for again: the
    // store is let go first, and only then does its future wait.
    std::future<void> step;
    auto const returns = [&](const std::function<void()> & what) -> bool {
        step = std::async(std::launch::async, what);
        return step.wait_for(atOnce) == std::future_status::ready;
    };
    bool const asking = returns([&] -> void { builder.tick(); }) && quiet->dones.empty() && builder.holding() == 1;
    // The ask is out, blocked on the store, before the next tick.
    wait(hung, [&] -> bool { return seen->asks >= 1; });
    bool given = false;
    bool gone = false;
    if (asking) {
        quiet->now += Builder::unclaimedFor();
        given = returns([&] -> void { builder.tick(); }) && quiet->dones.size() == 1
                && quiet->dones.at(0).outcome() == Done::GIVEN_BACK && quiet->dones.at(0).reason() == Done::UNREACHABLE
                && builder.holding() == 0;
    }
    if (given) {
        // The ask was ended with the give-back: it returns, within hung.
        wait(hung, [&] -> bool { return seen->returned >= 1; });
    }
    NeverAnswered result;
    {
        std::scoped_lock const lock(seen->mutex);
        result.asks = seen->connections; // one ask out at a time: one connection
        result.askEnds = seen->returned >= 1;
    }
    if (given) {
        gone = returns([&] -> void { quiet.reset(); });
    }
    {
        std::scoped_lock const lock(seen->mutex);
        seen->released = true;
        seen->changed.notify_all();
    }
    step = {};
    wait(hung, [&] -> bool { return seen->returned == seen->asks; });
    result.costsNoPlacement = given && gone;
    return result;
}

// A placement nobody claimed for expectTimeout whose outputs the store does
// not have is given back, as the tick gives back every such placement on a
// builder that cannot ask.
auto anUnclaimedPlacementNotBuiltHereIsGivenBack() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    builder.checkBuiltWith(askWith([](const std::string &) -> std::optional<Outputs> { return std::nullopt; }), runNow);
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    builder.tick();
    return quiet.dones.size() == 1 && quiet.dones.at(0).drv_path() == "a.drv" && quiet.dones.at(0).assign_id() == 1
           && quiet.dones.at(0).outcome() == Done::GIVEN_BACK && quiet.dones.at(0).reason() == Done::UNREACHABLE
           && builder.holding() == 0;
}

// A failed ask ends its batch: the batch's connection is not asked on
// again, and no other is opened for it. The next batch asks anew, on a
// connection of its own.
auto aFailedAskEndsItsBatch() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    int connections = 0;
    int asks = 0;
    builder.checkBuiltWith(
        [&] -> Builder::Asker {
            ++connections;
            return {
                .ask = [&](const std::string & drv) -> std::optional<Outputs> {
                    if (asks++ == 0) {
                        throw std::runtime_error("the nix-daemon hung up");
                    }
                    return Outputs{{"/nix/store/" + drv + "-out", 1}};
                },
                .end = [] -> void {}};
        },
        runNow);
    auto const round = [&] -> bool {
        try {
            builder.tick();
            return true;
        } catch (...) {
            return false;
        }
    };
    builder.onExpect(expectOf(1, "a.drv"));
    builder.onExpect(expectOf(2, "b.drv"));
    quiet.now += unclaimedTooLong;
    if (!round() || connections != 1 || asks != 1) {
        return false;
    }
    return round() && connections == 2 && asks == 3 && quiet.dones.size() == 2;
}

// On the ask's thread an exception would end the process. A store that
// fails the question, or a Done that does not go out, costs a round only:
// no Done, the placements still held and asked about again next round.
auto aFailedAskOrSendKeepsThePlacement() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    int asks = 0;
    builder.checkBuiltWith(
        askWith([&](const std::string & drv) -> std::optional<Outputs> {
            if (asks++ == 0) {
                throw std::runtime_error("the nix-daemon hung up");
            }
            return Outputs{{"/nix/store/" + drv + "-out", 1}};
        }),
        runNow);
    auto const round = [&] -> bool {
        try {
            builder.tick();
            return true;
        } catch (...) {
            return false;
        }
    };
    builder.onExpect(expectOf(1, "a.drv"));
    builder.onExpect(expectOf(2, "b.drv"));
    quiet.now += unclaimedTooLong;
    if (!round() || !quiet.dones.empty() || builder.holding() != 2) {
        return false;
    }
    if (!round() || quiet.dones.size() != 2 || builder.holding() != 0) {
        return false;
    }
    bool sendFails = true;
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        if (msg.has_done()) {
            if (std::exchange(sendFails, false)) {
                throw std::runtime_error("the dispatcher threw");
            }
            quiet.dones.push_back(msg.done());
        }
        return true;
    });
    builder.onExpect(expectOf(3, "c.drv"));
    quiet.now += unclaimedTooLong;
    if (!round() || quiet.dones.size() != 2 || builder.holding() != 1) {
        return false;
    }
    return round() && quiet.dones.size() == 3 && quiet.dones.back().drv_path() == "c.drv"
           && quiet.dones.back().assign_id() == 3 && builder.holding() == 0;
}

auto run() -> int
{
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
    if (!unclaimedBuiltHereIsFinished()) {
        std::println("FAIL a placement nobody claimed whose outputs the node has is not finished as built");
        return EXIT_FAILURE;
    }
    if (!aClaimDuringTheProbeKeepsIt()) {
        std::println("FAIL a claim made while the store is asked is ended as built");
        return EXIT_FAILURE;
    }
    if (!aPlacementDuringTheProbeIsFinishedAsItself()) {
        std::println("FAIL a placement made while the store is asked is not finished in its own name");
        return EXIT_FAILURE;
    }
    if (!aFailedAskEndsItsBatch()) {
        std::println("FAIL a batch asks on, or opens another connection, after a failed ask");
        return EXIT_FAILURE;
    }
    if (!aFailedAskOrSendKeepsThePlacement()) {
        std::println("FAIL a store that fails the question or a Done that does not go out loses the placement or the round");
        return EXIT_FAILURE;
    }
    if (!anUnclaimedPlacementNotBuiltHereIsGivenBack()) {
        std::println("FAIL a placement nobody claimed whose outputs the node lacks is not given back");
        return EXIT_FAILURE;
    }
    auto const silent = aStoreThatNeverAnswers();
    if (!silent.costsNoPlacement) {
        std::println("FAIL a store that never answers holds the tick, a placement or the builder");
        return EXIT_FAILURE;
    }
    if (silent.asks != 1) {
        std::println("FAIL a store that never answers is asked {} times over two ticks, not once", silent.asks);
        return EXIT_FAILURE;
    }
    if (!silent.askEnds) {
        std::println("FAIL an ask the store never answers is not ended with the give-back");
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
