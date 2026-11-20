// The Dispatcher driven through the calls its transports make, without gRPC.

#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "builder.hh"
#include "dispatcher.hh"
#include "executor.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"
#include "scheduler.hh"

namespace {

using nixgrpc::Dispatcher;

struct Farm
{
    nixgrpc::Metrics metrics{""};
    double nowMs = 0;
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x", .present = {}, .lookupThreads = 0, .nowMs = [this] -> double { return nowMs; }},
        metrics};
    std::vector<std::string> sentTo;
    bool unplaceable = false;
    Dispatcher::ClientPtr client = disp.connectClient(
        [this](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_assigned()) {
                sentTo.push_back(msg.assigned().worker_addr());
            }
            unplaceable = unplaceable || msg.has_unplaceable();
            return true;
        },
        {});

    void hello(Dispatcher::Worker & session, const std::string & addr, uint32_t slots = 2, const std::string & system = "x")
    {
        nix::remote::WorkerMsgs msgs;
        auto * hel = msgs.add_msgs()->mutable_hello();
        hel->set_addr(addr);
        hel->add_systems(system);
        hel->set_max_jobs(slots);
        disp.workerMsgs(session, msgs);
    }

    void want(const std::string & drv, uint64_t refused = 0)
    {
        nix::remote::ClientMsgs msgs;
        auto * wnt = msgs.add_msgs()->mutable_want();
        wnt->set_drv_path(drv);
        wnt->set_system("x");
        wnt->set_refused(refused);
        disp.clientMsgs(client, msgs);
    }
};

// What a worker session was told to expect.
struct Session
{
    bool alive = true;
    bool ended = false;
    std::vector<std::string> expected;
    std::vector<std::string> revoked;
    uint64_t lastAssignId = 0;
    Dispatcher::Worker conn{
        .send = [this](const nix::remote::SchedCmd & cmd) -> bool {
            if (alive && cmd.has_revoke()) {
                revoked.push_back(cmd.revoke().drv_path());
            }
            if (alive && cmd.has_expect()) {
                expected.push_back(cmd.expect().drv_path());
                lastAssignId = cmd.expect().assign_id();
            }
            return alive;
        },
        .abort = [this] -> void { ended = true; },
        .id = {}};
};

// A session an Expect cannot be sent on is dropped and ended. Its transport
// reports the end later, after the worker has reconnected: that must not
// take the new session down.
void endOfADroppedSessionKeepsTheNewOne()
{
    Farm farm;
    Session dead;
    farm.hello(dead.conn, "w:1");
    dead.alive = false;
    farm.want("a.drv");

    Session fresh;
    farm.hello(fresh.conn, "w:1");
    assert(dead.ended);
    assert(fresh.expected == std::vector<std::string>{"a.drv"});

    farm.disp.workerGone(dead.conn);
    farm.want("b.drv");
    assert((fresh.expected == std::vector<std::string>{"a.drv", "b.drv"}));
    farm.disp.workerGone(fresh.conn);
}

// The derivation a dropped session was meant to get goes to another worker
// right away, not with the next event.
void dropPlacesItsWorkElsewhere()
{
    Farm farm;
    Session dead;
    Session other;
    constexpr uint32_t more = 4; // so the dead one is picked first
    farm.hello(dead.conn, "w:1", more);
    farm.hello(other.conn, "w:2");
    dead.alive = false;
    farm.want("a.drv");
    assert(other.expected == std::vector<std::string>{"a.drv"});
    farm.disp.workerGone(dead.conn);
    farm.disp.workerGone(other.conn);
}

// A worker in the scheduler's own process answers from inside the delivery
// of a command, here by giving an Expect back as a draining builder does.
void loopbackWorkerMayAnswerACommand()
{
    Farm farm;
    std::vector<std::string> expected;
    std::shared_ptr<Dispatcher::Worker> worker;
    worker = farm.disp.loopbackWorker([&](const nix::remote::SchedCmd & cmd) -> void {
        if (!cmd.has_expect()) {
            return;
        }
        expected.push_back(cmd.expect().drv_path());
        if (expected.size() == 1) {
            nix::remote::WorkerMsgs msgs;
            auto * done = msgs.add_msgs()->mutable_done();
            done->set_drv_path(cmd.expect().drv_path());
            done->set_assign_id(cmd.expect().assign_id());
            done->set_outcome(nix::remote::Done::GIVEN_BACK);
            farm.disp.workerMsgs(*worker, msgs);
        }
    });
    farm.hello(*worker, "w:1");
    farm.want("a.drv");
    // Given back once, then placed again on the only worker there is.
    assert((expected == std::vector<std::string>{"a.drv", "a.drv"}));
    farm.disp.workerGone(*worker);
}

// A worker that stops taking builds gives back what it was told to expect.
// That says nothing about the derivation, which may return there.
void aWorkerThatRestedGetsItsDerivationBack()
{
    Farm farm;
    Session rested;
    Session busy;
    farm.hello(rested.conn, "w:1", 1);
    farm.want("a.drv");
    farm.hello(busy.conn, "w:2", 1);
    farm.want("b.drv");
    assert(busy.expected == std::vector<std::string>{"b.drv"});

    nix::remote::WorkerMsgs msgs;
    msgs.add_msgs()->mutable_load()->set_draining(true);
    auto * done = msgs.add_msgs()->mutable_done();
    done->set_drv_path("a.drv");
    done->set_assign_id(rested.lastAssignId);
    done->set_outcome(nix::remote::Done::GIVEN_BACK);
    done->set_reason(nix::remote::Done::DRAINING);
    msgs.add_msgs()->mutable_load()->set_draining(false);
    farm.disp.workerMsgs(rested.conn, msgs);

    assert((rested.expected == std::vector<std::string>{"a.drv", "a.drv"}));
    farm.disp.workerGone(rested.conn);
    farm.disp.workerGone(busy.conn);
}

// A worker that gives back build after build for a failure of its own gets
// none for a while. Its client waits and is not told the build has no worker.
void aFailingWorkerIsRested()
{
    constexpr double rest = 30e3;
    Farm farm;
    Session sick;
    farm.hello(sick.conn, "w:1", 1);
    farm.want("a.drv");
    for (std::size_t round = 1; round <= 3; round++) {
        assert(sick.expected.size() == round);
        nix::remote::WorkerMsgs msgs;
        auto * done = msgs.add_msgs()->mutable_done();
        done->set_drv_path("a.drv");
        done->set_assign_id(sick.lastAssignId);
        done->set_outcome(nix::remote::Done::GIVEN_BACK);
        done->set_reason(nix::remote::Done::TRANSIENT_FAILURE);
        farm.disp.workerMsgs(sick.conn, msgs);
    }
    assert(sick.expected.size() == 3 && !farm.unplaceable);
    farm.nowMs = rest;
    farm.disp.tick();
    assert(sick.expected.size() == 4);
    farm.disp.workerGone(sick.conn);
}

// One worker gives a build back while the other is busy. True if the build
// goes back to the giver.
auto backOnGiverWhileOtherBusy(nix::remote::Done::Reason reason) -> bool
{
    Farm farm;
    Session giver;
    Session busy;
    farm.hello(giver.conn, "w:1", 1);
    farm.want("a.drv");
    farm.hello(busy.conn, "w:2", 1);
    farm.want("b.drv");
    assert(busy.expected == std::vector<std::string>{"b.drv"});

    nix::remote::WorkerMsgs msgs;
    auto * done = msgs.add_msgs()->mutable_done();
    done->set_drv_path("a.drv");
    done->set_assign_id(giver.lastAssignId);
    done->set_outcome(nix::remote::Done::GIVEN_BACK);
    done->set_reason(reason);
    farm.disp.workerMsgs(giver.conn, msgs);

    bool const back = giver.expected == std::vector<std::string>{"a.drv", "a.drv"};
    assert(back || giver.expected == std::vector<std::string>{"a.drv"});
    farm.disp.workerGone(giver.conn);
    farm.disp.workerGone(busy.conn);
    return back;
}

void aBuildGivenBackForAMissingInputDoesNotWaitForABusyWorker()
{
    assert(backOnGiverWhileOtherBusy(nix::remote::Done::INPUT_UNAVAILABLE));
}

void aBuildGivenBackForAFailureOfItsWorkerWaitsForTheOther()
{
    assert(!backOnGiverWhileOtherBusy(nix::remote::Done::TRANSIENT_FAILURE));
}

// A client that cannot reach the worker it was sent to is sent to another.
void aClientThatCannotReachItsWorkerIsSentElsewhere()
{
    Farm farm;
    Session unreachable;
    Session other;
    constexpr uint32_t more = 4; // so it is picked first
    farm.hello(unreachable.conn, "w:1", more);
    farm.hello(other.conn, "w:2");
    farm.want("a.drv");
    assert(farm.sentTo == std::vector<std::string>{"w:1"});

    farm.want("a.drv", unreachable.lastAssignId);
    assert((farm.sentTo == std::vector<std::string>{"w:1", "w:2"}));
    assert(unreachable.revoked == std::vector<std::string>{"a.drv"});
    assert(other.expected == std::vector<std::string>{"a.drv"});
    farm.disp.workerGone(unreachable.conn);
    farm.disp.workerGone(other.conn);
}

// The balancer asks for the builders of a system nobody builds for.
// Queries and uploads work on any builder, so it gets all of them, once each.
void aSystemWithoutBuildersGetsEveryBuilder()
{
    const Dispatcher::Membership members{
        {"arm", {{.addr = "a:1", .draining = false}, {.addr = "both:1", .draining = true}}},
        {"x86", {{.addr = "both:1", .draining = true}, {.addr = "b:1", .draining = false}}},
    };
    auto const own = Dispatcher::membersFor(members, "arm");
    assert(own.size() == 2 && own.at(0).addr == "a:1");
    auto const all = Dispatcher::membersFor(members, "riscv");
    assert(all.size() == 3);
    assert(all.at(0).addr == "a:1" && all.at(1).addr == "both:1" && all.at(2).addr == "b:1");
    assert(all.at(1).draining);
    assert(Dispatcher::membersFor({}, "riscv").empty());
}

// A builder behind a tunnel has no address the balancer could dial. Queries
// and uploads for its system go to the builders that have one.
void aSystemWithOnlyTunnelledBuildersGetsTheDialledOnes()
{
    Farm farm;
    Session dialled;
    Session tunnelled;
    farm.hello(dialled.conn, "10.0.0.1:50052");
    farm.hello(tunnelled.conn, "worker/arm-1", 2, "arm");
    auto const members = farm.disp.membership();
    auto const arm = Dispatcher::membersFor(*members, "arm");
    assert(arm.size() == 1 && arm.at(0).addr == "10.0.0.1:50052");
    farm.disp.workerGone(dialled.conn);
    farm.disp.workerGone(tunnelled.conn);
}

// The hold of a build whose client left ends in a revoke. Not once the
// scheduler has told its clients to go to its successor: their calls still
// wait at the builder, so the build runs on.
void aSchedulerThatHandedOverRevokesNothing()
{
    for (bool const handedOver : {false, true}) {
        Farm farm;
        Session only;
        farm.hello(only.conn, "w:1");
        farm.want("a.drv");
        assert(only.expected == std::vector<std::string>{"a.drv"});
        if (handedOver) {
            farm.disp.restarting();
        }
        farm.disp.clientGone(farm.client);
        farm.nowMs = nixgrpc::sched::Core::holdMs;
        farm.disp.tick();
        assert(only.revoked.empty() == handedOver);
        farm.disp.workerGone(only.conn);
    }
}

// A single node taken over, seen from the new process: its scheduler took
// over from the one that placed a.drv on the node, n:1, where the old
// process still builds it for the client. The new process's builder has
// one slot, and the client wants b.drv too.
struct Successor
{
    using Executor = nixgrpc::exec::Executor;

    bool says; // the client fills in Want.running_on; one from before the field does not
    Executor exe{Executor::Config{
        .threads = 2, .rescheduleRetries = Executor::defaultRescheduleRetries, .keepGoing = true}};
    nixgrpc::exec::JobId jobA = exe.add(2, {});
    nixgrpc::exec::JobId jobB = exe.add(1, {});
    nixgrpc::Metrics metrics{""};
    double nowMs = 0;
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x", .present = {}, .lookupThreads = 0, .nowMs = [this] -> double { return nowMs; }},
        metrics};
    nixgrpc::Clock::time_point clock = nixgrpc::Clock::now(); // the builder's
    nixgrpc::Builder node{
        {.advertise = "n:1",
         .systems = {"x"},
         .features = {},
         .maxJobs = 1,
         .now = [this] -> nixgrpc::Clock::time_point { return clock; }},
        metrics};
    std::vector<std::string> expected; // what the new process's builder was told to expect
    std::shared_ptr<Dispatcher::Worker> session = disp.loopbackWorker([this](const nix::remote::SchedCmd & cmd) -> void {
        if (cmd.has_expect()) {
            expected.push_back(cmd.expect().drv_path());
            node.onExpect(cmd.expect());
        } else if (cmd.has_revoke()) {
            node.onRevoke(cmd.revoke());
        }
    });
    Dispatcher::ClientPtr client;

    explicit Successor(bool saysWhere)
        : says(saysWhere)
    {
        exe.connected();
        exe.takeWants();
        // The old scheduler placed a.drv on n:1 and the client called it there.
        constexpr uint64_t placedByTheOldOne = 7;
        exe.onAssigned(jobA, {.addr = "n:1", .assignId = placedByTheOldOne, .system = {}});
        exe.next();
        // Its restarting() ended the stream. The client comes to the new one.
        exe.disconnected();
        node.setSend([this](const nix::remote::WorkerMsg & msg) -> bool {
            nix::remote::WorkerMsgs one;
            *one.add_msgs() = msg;
            disp.workerMsgs(*session, one);
            return true;
        });
        node.greet();
        client = disp.connectClient(
            [this](const nix::remote::SchedMsg & msg) -> bool {
                if (msg.has_assigned()) {
                    exe.onAssigned(
                        msg.assigned().drv_path() == "a.drv" ? jobA : jobB,
                        {.addr = msg.assigned().worker_addr(), .assignId = msg.assigned().assign_id(), .system = {}});
                }
                return true;
            },
            {});
        exe.connected();
    }

    Successor(const Successor &) = delete;
    Successor(Successor &&) = delete;
    auto operator=(const Successor &) -> Successor & = delete;
    auto operator=(Successor &&) -> Successor & = delete;

    ~Successor()
    {
        disp.clientGone(other);
        disp.clientGone(client);
        disp.workerGone(*session);
        node.setSend(nullptr);
    }

    // What the client has to send, as GrpcStore sends it: Cancels, then Wants.
    void flush()
    {
        nix::remote::ClientMsgs msgs;
        for (auto const jid : exe.takeCancels()) {
            msgs.add_msgs()->mutable_cancel()->set_drv_path(jid == jobA ? "a.drv" : "b.drv");
        }
        for (auto const jid : exe.takeWants()) {
            auto * want = msgs.add_msgs()->mutable_want();
            want->set_drv_path(jid == jobA ? "a.drv" : "b.drv");
            want->set_system("x");
            want->set_refused(exe.refused(jid));
            if (says) {
                want->set_running_on(exe.runningOn(jid));
            }
        }
        if (msgs.msgs_size() > 0) {
            disp.clientMsgs(client, msgs);
        }
    }

    // The new process's builder ends its build of `drv`.
    void built(const std::string & drv)
    {
        node.finished(drv, nix::remote::Done::BUILT, {}, {});
    }

    // Another client of the new scheduler, and the drvs it was sent to. It
    // Wants `drv`, saying where its build of it runs if it runs one, or
    // Cancels it.
    std::vector<std::string> told;
    Dispatcher::ClientPtr other = disp.connectClient(
        [this](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_assigned()) {
                told.push_back(msg.assigned().drv_path());
            }
            return true;
        },
        {});

    void otherWants(const std::string & drv, bool runsItAtTheOldProcess = false)
    {
        nix::remote::ClientMsgs msgs;
        auto * want = msgs.add_msgs()->mutable_want();
        want->set_drv_path(drv);
        want->set_system("x");
        want->set_running_on(runsItAtTheOldProcess ? "n:1" : "");
        disp.clientMsgs(other, msgs);
    }

    void otherCancels(const std::string & drv)
    {
        nix::remote::ClientMsgs msgs;
        msgs.add_msgs()->mutable_cancel()->set_drv_path(drv);
        disp.clientMsgs(other, msgs);
    }
};

// The client Wants a.drv again (Executor::connected) and leaves alone an
// Assigned to the address it builds on already (Executor::onAssigned), so
// nobody would claim a placement of it here. For a client that says where
// its build runs none is made: the node's slot goes to b.drv. One that
// does not say is placed as before, and its Cancel, once its build is over,
// ends that placement.
void aBuildInFlightOnThePredecessorTakesNoSlotHere()
{
    for (bool const says : {false, true}) {
        Successor suc(says);
        suc.flush();
        assert(std::holds_alternative<nixgrpc::exec::state::Running>(suc.exe.at(suc.jobA)));
        assert(suc.expected == std::vector<std::string>{says ? "b.drv" : "a.drv"});
        suc.exe.finished(suc.jobA, true);
        suc.flush();
        assert(suc.expected.back() == "b.drv" && suc.node.holding() == 1);
    }
}

// The old process loses its build of a.drv: the client's call bounces and
// it Wants a.drv again, now running nowhere. It is placed here once the
// slot is free.
void aBuildLostWithThePredecessorIsPlacedHere()
{
    Successor suc(true);
    suc.flush();
    suc.exe.bounced(suc.jobA, nixgrpc::exec::Clock::now());
    suc.flush();
    assert(suc.expected == std::vector<std::string>{"b.drv"});
    suc.built("b.drv");
    assert((suc.expected == std::vector<std::string>{"b.drv", "a.drv"}));
}

// What one client says holds for it alone. Another client's Want for
// a.drv, queued before the first one said that its build of it runs at the
// old process, keeps its turn: it is placed before b.drv, which came later.
void aBuildInFlightIsPlacedForAnotherClientInItsTurn()
{
    Successor suc(true);
    suc.otherWants("c.drv"); // takes the slot
    suc.otherWants("a.drv"); // queued behind it
    suc.nowMs = 1;           // b.drv is queued later than a.drv was
    suc.flush();
    suc.built("c.drv");
    assert((suc.expected == std::vector<std::string>{"c.drv", "a.drv"}));
    assert((suc.told == std::vector<std::string>{"c.drv", "a.drv"}));
}

// With only clients that run it elsewhere left, a.drv leaves the queue:
// the other client gave it up, and the freed slot stays free. When that
// client Wants it again it is placed at once, and stays placed for it when
// the first client's build is over.
void aBuildInFlightIsPlacedOnlyWhileAnotherClientWantsIt()
{
    Successor suc(true);
    suc.flush();
    suc.otherWants("a.drv");
    suc.otherCancels("a.drv");
    suc.built("b.drv");
    assert(suc.expected == std::vector<std::string>{"b.drv"});
    suc.otherWants("a.drv");
    assert((suc.expected == std::vector<std::string>{"b.drv", "a.drv"}));
    suc.exe.finished(suc.jobA, true);
    suc.flush();
    assert(suc.node.holding() == 1);
}

// Two clients that each run at the old process what the other waits for
// hold nothing back from each other: both drvs are placed here in turn.
void twoClientsThatRunWhatTheOtherWaitsForAreBothServed()
{
    Successor suc(true);
    suc.otherWants("b.drv", true);
    suc.flush();
    suc.otherWants("a.drv");
    assert(suc.expected == std::vector<std::string>{"b.drv"});
    suc.built("b.drv");
    assert((suc.expected == std::vector<std::string>{"b.drv", "a.drv"}));
}

// A Want that meets a placed drv ends what its client said before: the
// other client's Want places a.drv here, the old process loses the first
// client's build and that client Wants a.drv again, now running nowhere.
// The other client gives a.drv up and the node, draining, gives back the
// placement nobody called. When it takes builds again a.drv is placed.
void aWantForAPlacedBuildEndsWhatItsClientSaidBefore()
{
    Successor suc(true);
    suc.flush();
    suc.built("b.drv");
    suc.otherWants("a.drv"); // placed here for the other client
    suc.exe.bounced(suc.jobA, nixgrpc::exec::Clock::now());
    suc.flush(); // the first client's Want meets the placed drv
    suc.otherCancels("a.drv");
    suc.node.setUnavailable(nixgrpc::Builder::Unavailable::stopping, true);
    suc.node.setUnavailable(nixgrpc::Builder::Unavailable::stopping, false);
    assert((suc.expected == std::vector<std::string>{"b.drv", "a.drv", "a.drv"}));
}

// A client that does not say where its build runs: a.drv is placed here for
// nobody to claim and holds the node's one slot. The old process has built
// it into the node's store: once the placement is unclaimed for longer
// than the builder waits for a call, the builder finishes it as BUILT
// (Builder::checkBuiltWith), and the slot goes to b.drv while the client
// still waits for its build at the old process.
void aPlacementNobodyClaimsWhoseOutputsTheNodeHasFreesItsSlot()
{
    Successor suc(false);
    suc.node.checkBuiltWith(
        [] -> nixgrpc::Builder::Asker {
            return {
                .ask = [](const std::string & drv) -> std::optional<std::vector<std::pair<std::string, uint64_t>>> {
                    if (drv == "a.drv") {
                        return std::vector<std::pair<std::string, uint64_t>>{{"/nix/store/22222222222222222222222222222222-a", 1}};
                    }
                    return std::nullopt;
                },
                .end = [] -> void {}};
        },
        [](const auto & task) -> void { task(); }); // asked at once, on this thread
    suc.flush();
    assert(suc.expected == std::vector<std::string>{"a.drv"});
    suc.clock += nixgrpc::Builder::unclaimedFor();
    suc.node.tick();
    assert(suc.expected == std::vector<std::string>{"a.drv"} && suc.node.holding() == 1);
    suc.clock += nixgrpc::Clock::duration{1}; // one tick of the clock
    suc.node.tick();
    assert(std::holds_alternative<nixgrpc::exec::state::Running>(suc.exe.at(suc.jobA)));
    assert((suc.expected == std::vector<std::string>{"a.drv", "b.drv"}));
}

} // namespace

auto main() -> int
try {
    aBuildInFlightOnThePredecessorTakesNoSlotHere();
    aBuildLostWithThePredecessorIsPlacedHere();
    aBuildInFlightIsPlacedForAnotherClientInItsTurn();
    aBuildInFlightIsPlacedOnlyWhileAnotherClientWantsIt();
    twoClientsThatRunWhatTheOtherWaitsForAreBothServed();
    aWantForAPlacedBuildEndsWhatItsClientSaidBefore();
    aSchedulerThatHandedOverRevokesNothing();
    aSystemWithOnlyTunnelledBuildersGetsTheDialledOnes();
    aSystemWithoutBuildersGetsEveryBuilder();
    aClientThatCannotReachItsWorkerIsSentElsewhere();
    aWorkerThatRestedGetsItsDerivationBack();
    aFailingWorkerIsRested();
    aBuildGivenBackForAFailureOfItsWorkerWaitsForTheOther();
    aBuildGivenBackForAMissingInputDoesNotWaitForABusyWorker();
    loopbackWorkerMayAnswerACommand();
    endOfADroppedSessionKeepsTheNewOne();
    dropPlacesItsWorkElsewhere();
    aPlacementNobodyClaimsWhoseOutputsTheNodeHasFreesItsSlot();
    return 0;
} catch (std::exception &) {
    return 1;
}
