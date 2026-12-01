// The Dispatcher driven through the calls its transports make, without gRPC.

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <string>
#include <vector>

#include <google/protobuf/unknown_field_set.h>

#include "builder.hh"
#include "dispatcher.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"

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

// A builder whose last publish failed says so in its Hello and, when that
// changes, in a Load. Until one works again it gets a build only while no
// other worker has a slot, and the balancer gets it as draining.
void aBuilderThatCannotPublishIsKeptOutOfTheWay()
{
    Farm farm;
    Session broken;
    Session other;
    constexpr uint32_t more = 4; // so it would be picked first
    nixgrpc::Builder builder({.advertise = "w:1", .systems = {"x"}, .features = {}, .maxJobs = more}, farm.metrics);
    std::vector<bool> told;
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        if (msg.has_load()) {
            told.push_back(msg.load().publish_failing());
        }
        nix::remote::WorkerMsgs msgs;
        *msgs.add_msgs() = msg;
        farm.disp.workerMsgs(broken.conn, msgs);
        return true;
    });
    auto const left = [&] -> bool { return farm.disp.membership()->at("x").front().draining; };

    builder.published(false);
    builder.greet();
    farm.hello(other.conn, "w:2");
    assert(told.empty() && left());
    farm.want("a.drv");
    // A Load for the drain says that publishing still fails.
    builder.setUnavailable(nixgrpc::Builder::Unavailable::lowDisk, true);
    builder.setUnavailable(nixgrpc::Builder::Unavailable::lowDisk, false);
    assert((told == std::vector<bool>{true, true}));
    farm.want("b.drv");
    farm.want("c.drv");
    assert((farm.sentTo == std::vector<std::string>{"w:2", "w:2", "w:1"})); // w:2 was full

    // One publish that works lifts it. Its Load says the drain again.
    builder.published(false);
    builder.setUnavailable(nixgrpc::Builder::Unavailable::lowDisk, true);
    builder.published(true);
    farm.want("d.drv");
    assert((told == std::vector<bool>{true, true, true, false}) && broken.expected == std::vector<std::string>{"c.drv"});
    builder.setUnavailable(nixgrpc::Builder::Unavailable::lowDisk, false);
    assert((broken.expected == std::vector<std::string>{"c.drv", "d.drv"}) && !left());
    builder.published(false);
    assert((told == std::vector<bool>{true, true, true, false, false, true}) && left());
    farm.disp.workerGone(broken.conn);
    farm.disp.workerGone(other.conn);
}

// A Load read from the wire: publish_failing is field 2, and a builder whose
// publishes work leaves it out. The scheduler takes both.
void aLoadSaysPublishFailingInFieldTwo()
{
    Farm farm;
    Session builder;
    farm.hello(builder.conn, "w:1");
    auto const left = [&] -> bool { return farm.disp.membership()->at("x").front().draining; };
    auto const load = [&](bool failing) -> void {
        constexpr int publishFailingField = 2;
        nix::remote::Load sent;
        if (failing) {
            sent.mutable_unknown_fields()->AddVarint(publishFailingField, 1);
        }
        nix::remote::WorkerMsgs msgs;
        bool const parsed = msgs.add_msgs()->mutable_load()->ParseFromString(sent.SerializeAsString());
        assert(parsed);
        farm.disp.workerMsgs(builder.conn, msgs);
    };
    load(true);
    assert(left());
    load(false);
    assert(!left());
    farm.disp.workerGone(builder.conn);
}

// A builder that greets while it drains says in that Load too that its
// publishes fail: the scheduler takes the state from every Load.
void aBuilderThatGreetsWhileDrainingSaysItCannotPublish()
{
    Farm farm;
    Session session;
    nixgrpc::Builder builder({.advertise = "w:1", .systems = {"x"}, .features = {}, .maxJobs = 1}, farm.metrics);
    std::vector<bool> told;
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        if (msg.has_load()) {
            told.push_back(msg.load().publish_failing());
        }
        nix::remote::WorkerMsgs msgs;
        *msgs.add_msgs() = msg;
        farm.disp.workerMsgs(session.conn, msgs);
        return true;
    });
    builder.published(false);
    builder.setUnavailable(nixgrpc::Builder::Unavailable::lowDisk, true);
    builder.greet();
    assert((told == std::vector<bool>{true}));
    farm.disp.workerGone(session.conn);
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

} // namespace

auto main() -> int
try {
    aSystemWithOnlyTunnelledBuildersGetsTheDialledOnes();
    aSystemWithoutBuildersGetsEveryBuilder();
    aClientThatCannotReachItsWorkerIsSentElsewhere();
    aWorkerThatRestedGetsItsDerivationBack();
    aFailingWorkerIsRested();
    aLoadSaysPublishFailingInFieldTwo();
    aBuilderThatCannotPublishIsKeptOutOfTheWay();
    aBuilderThatGreetsWhileDrainingSaysItCannotPublish();
    aBuildGivenBackForAFailureOfItsWorkerWaitsForTheOther();
    aBuildGivenBackForAMissingInputDoesNotWaitForABusyWorker();
    loopbackWorkerMayAnswerACommand();
    endOfADroppedSessionKeepsTheNewOne();
    dropPlacesItsWorkElsewhere();
    return 0;
} catch (std::exception &) {
    return 1;
}
