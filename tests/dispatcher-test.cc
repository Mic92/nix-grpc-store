// The Dispatcher driven through the calls its transports make, without gRPC.

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <initializer_list>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <absl/base/thread_annotations.h>

#include "dispatcher.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"
#include "scheduler.hh"

namespace {

using nixgrpc::Dispatcher;

// The daemon's default --max-linger (Options::defaultMaxLinger).
constexpr double defaultCapMs = 600e3;

struct Farm
{
    nixgrpc::Metrics metrics{""};
    double nowMs = 0;
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x",
            .present = {},
            .lookupThreads = 0,
            .nowMs = [this] -> double { return nowMs; },
            .maxLingerMs = defaultCapMs},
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

    // Another client asks to have its build kept (Want.linger_s), for
    // `lease` (Want.lease_id), and its stream ends.
    void wantKeptAndLeave(const std::string & drv, uint32_t lingerS, const std::string & lease = "")
    {
        auto const other = disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
        nix::remote::ClientMsgs msgs;
        auto * wnt = msgs.add_msgs()->mutable_want();
        wnt->set_drv_path(drv);
        wnt->set_system("x");
        wnt->set_linger_s(lingerS);
        wnt->set_lease_id(lease);
        disp.clientMsgs(other, msgs);
        disp.clientGone(other);
    }

    // The nix_grpc_sched_system series of the farm's one feature set, 0 if not exported.
    [[nodiscard]] auto series(const std::string & kind) const -> double
    {
        return metrics.schedSystemNow("x", "", kind).value_or(0);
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

constexpr double holdMs = nixgrpc::sched::Core::holdMs;
// As long as an assignment is held for a client whose stream broke.
constexpr auto askedS = static_cast<uint32_t>(holdMs / 1000);

// A client asks to have its assigned build kept and leaves. The series say
// so until a client is back for the build, and again once that one left.
// The build is revoked when its hold ends, once, as without the asking, and
// the round that ends the keeping exports the series.
void aKeptAssignedBuildIsCountedAndRevokedOnce()
{
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1");
    farm.wantKeptAndLeave("a.drv", askedS);
    constexpr double backMs = 2000; // a client is back for the build
    constexpr double leftMs = 4000; // and has left again
    farm.nowMs = backMs;
    farm.disp.tick();
    assert(farm.series("lingering") == 1 && farm.series("running") == 1);
    farm.want("a.drv");
    farm.nowMs = leftMs;
    farm.disp.tick();
    assert(farm.sentTo.size() == 1 && farm.series("lingering") == 0);
    farm.disp.clientGone(farm.client);
    farm.nowMs = leftMs + holdMs - 1;
    farm.disp.tick();
    assert(worker.revoked.empty() && farm.series("lingering") == 1);
    farm.nowMs = leftMs + holdMs;
    farm.disp.tick();
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    assert(farm.series("lingering") == 0);
    farm.disp.workerGone(worker.conn);
}

// A build kept while it waits for a worker is forgotten when its time is
// over, and the round that forgets it exports the series, with nothing
// else going on.
void aKeptWaitingBuildsEndIsExported()
{
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1", 1);
    farm.want("busy.drv");
    farm.wantKeptAndLeave("q.drv", askedS);
    farm.disp.tick();
    assert(farm.series("lingering") == 1 && farm.series("queued") == 0);
    farm.nowMs = holdMs;
    farm.disp.tick();
    assert(farm.series("lingering") == 0);
    farm.disp.workerGone(worker.conn);
}

// A client is told its build is unplaceable and leaves, and the build is
// kept. A worker that can run it comes and is busy, a client is back for
// the build, and the worker goes: that client is told Unplaceable, as it
// is for a build that was not kept.
void aClientBackForAKeptBuildIsToldUnplaceable()
{
    Farm farm;
    farm.wantKeptAndLeave("u.drv", askedS);
    Session worker;
    farm.hello(worker.conn, "w:1", 1);
    farm.want("busy.drv");
    farm.want("u.drv");
    assert(farm.sentTo.size() == 1 && !farm.unplaceable);
    farm.disp.workerGone(worker.conn);
    assert(farm.unplaceable);
}

// The same build, kept, is reported as running by a worker's Hello, and a
// client wants it only after the kept time: it is sent to that worker.
// The worker goes and does not return within its hold: that client is
// told Unplaceable too.
void aClientAfterTheKeptTimeIsToldUnplaceable()
{
    constexpr uint64_t reported = 7; // the worker's id for its assignment
    Farm farm;
    farm.wantKeptAndLeave("v.drv", askedS);
    Session worker;
    nix::remote::WorkerMsgs msgs;
    auto * hel = msgs.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(1);
    auto * run = hel->add_running();
    run->set_drv_path("v.drv");
    run->set_assign_id(reported);
    farm.disp.workerMsgs(worker.conn, msgs);
    farm.nowMs = holdMs;
    farm.disp.tick();
    farm.want("v.drv");
    assert(farm.sentTo.size() == 1 && !farm.unplaceable);
    farm.disp.workerGone(worker.conn);
    farm.nowMs = 3 * holdMs;
    farm.disp.tick();
    assert(farm.unplaceable);
}

// A Release from another stream ends a lease that keeps an assigned build:
// it is answered with Released and the number of builds the lease held, and
// the build is revoked on its worker and no longer counts as lingering. A
// lease it never saw is answered with 0. A later Want with the released
// lease keeps nothing: that client's build is revoked as it leaves.
void aReleaseEndsItsLeaseAndIsAnswered()
{
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1");
    farm.wantKeptAndLeave("a.drv", askedS, "chain-1");
    farm.disp.tick();
    assert(farm.series("lingering") == 1 && worker.revoked.empty());
    std::vector<nix::remote::Released> answers;
    auto const releaser = farm.disp.connectClient(
        [&answers](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_released()) {
                answers.push_back(msg.released());
            }
            return true;
        },
        {});
    for (const auto * lease : {"unknown", "chain-1"}) {
        nix::remote::ClientMsgs msgs;
        msgs.add_msgs()->mutable_release()->set_lease_id(lease);
        farm.disp.clientMsgs(releaser, msgs);
    }
    assert(answers.size() == 2);
    assert(answers.at(0).lease_id() == "unknown" && answers.at(0).builds() == 0);
    assert(answers.at(1).lease_id() == "chain-1" && answers.at(1).builds() == 1);
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    farm.disp.tick();
    assert(farm.series("lingering") == 0);
    // Past the hold: a released id is remembered as long as any Want could
    // have asked to keep a build for it (--max-linger).
    farm.nowMs = 2 * holdMs;
    farm.disp.tick();
    farm.wantKeptAndLeave("b.drv", askedS, "chain-1");
    assert((worker.revoked == std::vector<std::string>{"a.drv", "b.drv"}));
    farm.disp.tick();
    assert(farm.series("lingering") == 0);
    farm.disp.clientGone(releaser);
    farm.disp.workerGone(worker.conn);
}

// A client asks to have its assigned build kept 300 s and leaves. The
// scheduler's default --max-linger (600 s) grants that: the build is still
// kept, not revoked, once the 60 s hold for the client is over, and is
// revoked when the 300 s are.
void aLingerOutlivesTheHoldUpToMaxLinger()
{
    constexpr uint32_t lingerS = 300;
    constexpr double lingerMs = lingerS * 1000.0;
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1");
    farm.wantKeptAndLeave("a.drv", lingerS);
    farm.nowMs = 2 * holdMs;
    farm.disp.tick();
    assert(worker.revoked.empty() && farm.series("lingering") == 1);
    farm.nowMs = lingerMs - 1;
    farm.disp.tick();
    assert(worker.revoked.empty());
    farm.nowMs = lingerMs;
    farm.disp.tick();
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    assert(farm.series("lingering") == 0);
    farm.disp.workerGone(worker.conn);
}

// A scheduler started with a lower --max-linger grants no more than that:
// a 600 s ask is kept 120 s.
void aLingerIsCappedByMaxLinger()
{
    constexpr double capMs = 2 * holdMs;
    constexpr uint32_t asked = 600;
    nixgrpc::Metrics metrics{""};
    double now = 0;
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x",
            .present = {},
            .lookupThreads = 0,
            .nowMs = [&now] -> double { return now; },
            .maxLingerMs = capMs},
        metrics};
    Session worker;
    nix::remote::WorkerMsgs hello;
    auto * hel = hello.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(1);
    disp.workerMsgs(worker.conn, hello);
    auto const client = disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
    nix::remote::ClientMsgs msgs;
    auto * wnt = msgs.add_msgs()->mutable_want();
    wnt->set_drv_path("a.drv");
    wnt->set_system("x");
    wnt->set_linger_s(asked);
    disp.clientMsgs(client, msgs);
    disp.clientGone(client);
    now = capMs - 1;
    disp.tick();
    assert(worker.revoked.empty());
    now = capMs;
    disp.tick();
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    disp.workerGone(worker.conn);
}

// A kept build's linger runs out with nothing else going on: the stats
// thread revokes it, and the Revoke must reach a worker whose send only
// queues the write for after the unlock, as WorkerSession's does
// (sched-reactor.hh: afterUnlock(writeNext)). The stats thread takes its
// Lock afresh each round, and that Lock's release runs the queue: with one
// Lock held across rounds the queued write waits for some other thread's
// unlock. Its client's stream ends while the build is assigned, so the
// build is also held for that client (Core::holdMs) and kept until the
// later of the two: the wait runs past the hold.
void anExpiryRevokeReachesAWorkerThatWritesAfterTheUnlock()
{
    constexpr double capMs = 1000;
    constexpr uint32_t lingerS = 600;
    nixgrpc::Metrics metrics{""};
    // No clock of the test's: the stats thread runs the rounds.
    Dispatcher disp{
        Dispatcher::Config{.defaultSystem = "x", .present = {}, .lookupThreads = 0, .maxLingerMs = capMs}, metrics};
    std::atomic<int> written{0};
    Dispatcher::Worker worker{
        .send = [&disp, &written](const nix::remote::SchedCmd & cmd) ABSL_EXCLUSIVE_LOCKS_REQUIRED(disp.sendLock()) -> bool {
            if (cmd.has_revoke()) {
                disp.afterUnlock([&written] -> void {
                    written++;
                    written.notify_all();
                });
            }
            return true;
        },
        .abort = {},
        .id = {}};
    nix::remote::WorkerMsgs hello;
    auto * hel = hello.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(1);
    disp.workerMsgs(worker, hello);
    auto const client = disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
    nix::remote::ClientMsgs msgs;
    auto * wnt = msgs.add_msgs()->mutable_want();
    wnt->set_drv_path("a.drv");
    wnt->set_system("x");
    wnt->set_linger_s(lingerS);
    wnt->set_lease_id("chain-1");
    disp.clientMsgs(client, msgs);
    disp.clientGone(client);
    assert(written == 0);
    // Past the hold, thirty stats rounds more is a failure, not a wait.
    constexpr auto poll = std::chrono::milliseconds(100);
    auto const deadline = std::chrono::steady_clock::now()
                          + std::chrono::milliseconds(static_cast<int64_t>(nixgrpc::sched::Core::holdMs))
                          + std::chrono::seconds(30);
    while (written == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(poll);
    }
    assert(written == 1 && "the expiry's Revoke did not reach the worker");
    disp.workerGone(worker);
}

// A chain's build kept for its lease (Want.lease_id) takes its worker's slot
// and shows as the sixth series of its feature set, `lingering`. A Release
// from another stream ends the lease: answered with Released and the number
// of builds it held, the build revoked on its worker. Revoked, the build
// holds its slot until its Done. Once its worker is gone, the feature set's
// six series read 0 or are gone, on the stats thread's next round
// (workerGone does not force an export).
void aRevokedBuildHoldsItsSlotUntilItsDone()
{
    constexpr uint32_t lingerS = 600;
    // The stats thread exports a round at a time: nothing to wait on but the series.
    constexpr auto poll = std::chrono::milliseconds(100);
    nixgrpc::Metrics metrics{""};
    // No clock of the test's: the stats thread runs the rounds.
    Dispatcher disp{
        Dispatcher::Config{.defaultSystem = "x", .present = {}, .lookupThreads = 0, .maxLingerMs = defaultCapMs},
        metrics};
    Session worker;
    nix::remote::WorkerMsgs hello;
    auto * hel = hello.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->add_features("kvm");
    hel->set_max_jobs(1);
    disp.workerMsgs(worker.conn, hello);
    auto const series = [&metrics](const char * kind) -> std::optional<double> {
        return metrics.schedSystemNow("x", "kvm", kind);
    };
    auto const link = disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
    nix::remote::ClientMsgs msgs;
    auto * wnt = msgs.add_msgs()->mutable_want();
    wnt->set_drv_path("a.drv");
    wnt->set_system("x");
    wnt->add_required_features("kvm");
    wnt->set_linger_s(lingerS);
    wnt->set_lease_id("chain-1");
    disp.clientMsgs(link, msgs);
    disp.clientGone(link);
    // Exported within a round of the stats thread (Dispatcher::exportStats,
    // one a second). Thirty rounds more than it must wait is a failure.
    constexpr auto rounds = std::chrono::seconds(30);
    auto const within = [&](const auto & done, std::chrono::milliseconds after = {}) -> bool {
        auto const deadline = std::chrono::steady_clock::now() + after + rounds;
        while (!done() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(poll);
        }
        return done();
    };
    auto const settle = [&](const char * kind, double value) -> void {
        assert(within([&] -> bool { return series(kind) == value; }) && "the stats thread did not export the series");
    };
    settle("lingering", 1);
    assert(series("lingering") == 1 && series("running") == 1 && series("slots") == 1);
    assert(worker.revoked.empty());

    std::vector<nix::remote::Released> answers;
    auto const releaser = disp.connectClient(
        [&answers](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_released()) {
                answers.push_back(msg.released());
            }
            return true;
        },
        {});
    for (const auto * lease : {"unknown", "chain-1"}) {
        nix::remote::ClientMsgs release;
        release.add_msgs()->mutable_release()->set_lease_id(lease);
        disp.clientMsgs(releaser, release);
    }
    assert(answers.size() == 2);
    assert(answers.at(0).lease_id() == "unknown" && answers.at(0).builds() == 0);
    assert(answers.at(1).lease_id() == "chain-1" && answers.at(1).builds() == 1);
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    // Revoked, it holds its slot until its Done: running, no longer lingering.
    settle("lingering", 0);
    assert(series("lingering") == 0 && series("free") == 0 && series("running") == 1);
    disp.clientGone(releaser);

    disp.workerGone(worker.conn);
    // A feature set nobody offered or asked for has no series: absent, not 0.
    assert(!metrics.schedSystemNow("x", "gpu", "free").has_value());
    auto const kinds = {"queued", "unplaceable", "running", "slots", "free", "lingering"};
    assert(
        within([&] -> bool {
            return std::ranges::all_of(kinds, [&](const char * kind) -> bool { return series(kind).value_or(0) == 0; });
        }, std::chrono::milliseconds(static_cast<int64_t>(holdMs))) // its build is held first
        && "a gone worker's series still read more than 0");
}

// A Release of a lease whose client still follows its build revokes
// nothing: the build runs on for that client. Once that client's stream
// ends, no lease keeps the build and no hold does (its chain said nobody
// comes back): it is revoked.
void aReleaseWhileItsClientFollowsRevokesAtItsLeaving()
{
    constexpr uint32_t lingerS = 600;
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1");
    auto const link = farm.disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
    nix::remote::ClientMsgs want;
    auto * wnt = want.add_msgs()->mutable_want();
    wnt->set_drv_path("a.drv");
    wnt->set_system("x");
    wnt->set_linger_s(lingerS);
    wnt->set_lease_id("chain-1");
    farm.disp.clientMsgs(link, want);
    assert(worker.expected == std::vector<std::string>{"a.drv"});
    auto const releaser = farm.disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
    nix::remote::ClientMsgs release;
    release.add_msgs()->mutable_release()->set_lease_id("chain-1");
    farm.disp.clientMsgs(releaser, release);
    assert(worker.revoked.empty());
    farm.disp.clientGone(link);
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    farm.disp.clientGone(releaser);
    farm.disp.workerGone(worker.conn);
}

} // namespace

auto main() -> int
try {
    anExpiryRevokeReachesAWorkerThatWritesAfterTheUnlock();
    aRevokedBuildHoldsItsSlotUntilItsDone();
    aReleaseWhileItsClientFollowsRevokesAtItsLeaving();
    aKeptAssignedBuildIsCountedAndRevokedOnce();
    aKeptWaitingBuildsEndIsExported();
    aClientBackForAKeptBuildIsToldUnplaceable();
    aClientAfterTheKeptTimeIsToldUnplaceable();
    aReleaseEndsItsLeaseAndIsAnswered();
    aLingerOutlivesTheHoldUpToMaxLinger();
    aLingerIsCappedByMaxLinger();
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
    return 0;
} catch (std::exception &) {
    return 1;
}
