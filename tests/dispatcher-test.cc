// The Dispatcher driven through the calls its transports make, without gRPC.

#include <algorithm>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <future>
#include <initializer_list>
#include <map>
#include <memory>
#include <mutex>
#include <ranges>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "dispatcher.hh"
#include "executor.hh"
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

    // The nix_grpc_sched_system series of the farm's one feature set.
    [[nodiscard]] auto series(const std::string & kind) const -> double
    {
        return metrics.schedSystemNow("x", "", kind);
    }
};

// What a worker session was told to expect.
struct Session
{
    bool alive = true;
    bool ended = false;
    std::vector<std::string> expected;
    std::vector<std::string> revoked;
    std::vector<bool> onceUncalled; // of each revoke
    uint64_t lastAssignId = 0;
    Dispatcher::Worker conn{
        .send = [this](const nix::remote::SchedCmd & cmd) -> bool {
            if (alive && cmd.has_revoke()) {
                revoked.push_back(cmd.revoke().drv_path());
                onceUncalled.push_back(cmd.revoke().once_uncalled());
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

// The hold of a build that only its worker's Hello names runs from the Hello.
void aBuildOnlyItsWorkerNamesIsRevokedAfterTheHold()
{
    constexpr double later = 5e3;
    Farm farm;
    Session lone;
    farm.nowMs = later;
    nix::remote::WorkerMsgs msgs;
    auto * hel = msgs.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(1);
    hel->add_running()->set_drv_path("a.drv");
    farm.disp.workerMsgs(lone.conn, msgs);
    farm.nowMs = later + nixgrpc::sched::Core::holdMs - 1;
    farm.disp.tick();
    assert(lone.revoked.empty());
    farm.nowMs = later + nixgrpc::sched::Core::holdMs;
    farm.disp.tick();
    assert(lone.revoked == std::vector<std::string>{"a.drv"});
    farm.disp.workerGone(lone.conn);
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

// The hold of a build whose client left ends in a revoke. Once the scheduler
// has told its clients to go to its successor, the revoke ends the build
// only once no call waits for it: a client that follows its build still waits
// on the call it made here.
void aSchedulerThatHandedOverRevokesOnceUncalled()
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
        assert(only.revoked == std::vector<std::string>{"a.drv"});
        assert(only.onceUncalled == std::vector<bool>{handedOver});
        farm.disp.workerGone(only.conn);
    }
}

// A message whose answer cannot be sent fails, and on a lookup thread that
// ends its client. It has left the queue by then: the client's next message
// is applied from where it is, and the failed one is not applied again.
void aMessageThatFailsLeavesTheQueue()
{
    constexpr size_t tooLong = 65; // a system this long is answered Unplaceable
    nixgrpc::Metrics metrics{""};
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x",
            .present = [](const std::vector<std::string> & /*keys*/) -> std::unordered_set<std::string> { return {}; },
            .lookupThreads = 1,
            .nowMs = [] -> double { return 0; }},
        metrics};
    int answers = 0;
    std::promise<void> ended;
    auto const client = disp.connectClient(
        [&](const nix::remote::SchedMsg & msg) -> bool {
            answers += msg.has_unplaceable() ? 1 : 0;
            if (answers == 1) {
                throw std::runtime_error("the stream is gone");
            }
            return true;
        },
        [&] -> void { ended.set_value(); });
    auto const sends = [&](bool lookedUp) -> bool {
        nix::remote::ClientMsgs msgs;
        auto * want = msgs.add_msgs()->mutable_want();
        want->set_drv_path("a.drv");
        want->set_system(std::string(tooLong, 'x'));
        if (lookedUp) {
            want->add_out_keys("a.drv");
        }
        try {
            disp.clientMsgs(client, msgs);
        } catch (std::runtime_error &) {
            return false;
        }
        return true;
    };
    assert(sends(true)); // fails on the lookup thread
    assert(ended.get_future().wait_for(std::chrono::minutes(1)) == std::future_status::ready);
    assert(sends(false));
    assert(answers == 2);
    disp.clientGone(client);
}

// A scheduler with a cache to ask looks the Wants of a stream message up on
// side threads, and the lookups return in any order. One client's messages
// are applied in the order they came all the same. A Want does not pass an
// earlier one. A Cancel, which needs no lookup, waits for the earlier Want of
// its job: applied first it would cancel nothing, and the job would then be
// placed for a client that no longer follows it.
void aClientsMessagesAreAppliedInTheirOrder()
{
    constexpr std::chrono::minutes bound{1}; // no wait below is without end
    constexpr uint32_t slots = 4;
    nixgrpc::Metrics metrics{""};
    std::mutex mtx;
    std::condition_variable cond;
    std::vector<std::string> asked; // of the cache; under mtx, as the next two
    bool answer = false;            // the cache may answer for first.drv
    std::vector<std::string> told;  // what the worker was told
    auto const has = [](const std::vector<std::string> & list, const std::string & item) -> bool {
        return std::ranges::find(list, item) != list.end();
    };
    auto const seen = [&](const std::vector<std::string> & list, const std::string & item) -> bool {
        std::unique_lock lock(mtx);
        return cond.wait_for(lock, bound, [&] -> bool { return has(list, item); });
    };
    Dispatcher::Worker worker{
        .send = [&](const nix::remote::SchedCmd & cmd) -> bool {
            const std::scoped_lock lock(mtx);
            if (cmd.has_expect()) {
                told.push_back("expect " + cmd.expect().drv_path());
            }
            if (cmd.has_revoke()) {
                told.push_back("revoke " + cmd.revoke().drv_path());
            }
            cond.notify_all();
            return true;
        },
        .abort = [] -> void {},
        .id = {}};
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x",
            .present = [&](const std::vector<std::string> & keys) -> std::unordered_set<std::string> {
                std::unique_lock lock(mtx);
                asked.insert(asked.end(), keys.begin(), keys.end());
                cond.notify_all();
                if (has(keys, "first.drv")) {
                    cond.wait_for(lock, bound, [&] -> bool { return answer; });
                }
                return {};
            },
            .lookupThreads = 2,
            .nowMs = [] -> double { return 0; }},
        metrics};
    {
        nix::remote::WorkerMsgs msgs;
        auto * hel = msgs.add_msgs()->mutable_hello();
        hel->set_addr("w:1");
        hel->add_systems("x");
        hel->set_max_jobs(slots);
        disp.workerMsgs(worker, msgs);
    }
    auto const quiet = [](const nix::remote::SchedMsg & /*msg*/) -> bool { return true; };
    auto const client = disp.connectClient(quiet, [] -> void {});
    auto const other = disp.connectClient(quiet, [] -> void {});
    // The cache key of a Want is its name.
    auto const wants = [&](const Dispatcher::ClientPtr & from, const std::string & drv) -> void {
        nix::remote::ClientMsgs msgs;
        auto * want = msgs.add_msgs()->mutable_want();
        want->set_drv_path(drv);
        want->set_system("x");
        want->add_out_keys(drv);
        disp.clientMsgs(from, msgs);
    };

    wants(client, "first.drv"); // its lookup waits for `answer`
    assert(seen(asked, "first.drv"));
    wants(client, "second.drv"); // its lookup returns at once
    // The one free lookup thread comes to this when it is done with second.drv.
    wants(other, "marker.drv");
    assert(seen(asked, "marker.drv"));
    {
        nix::remote::ClientMsgs msgs; // needs no lookup
        msgs.add_msgs()->mutable_cancel()->set_drv_path("first.drv");
        disp.clientMsgs(client, msgs);
    }
    {
        const std::scoped_lock lock(mtx);
        assert(!has(told, "expect second.drv"));
        answer = true;
    }
    cond.notify_all();
    wants(client, "last.drv");
    assert(seen(told, "expect last.drv"));
    {
        const std::scoped_lock lock(mtx);
        std::erase(told, "expect marker.drv");
        assert((told == std::vector<std::string>{"expect first.drv", "expect second.drv", "revoke first.drv", "expect last.drv"}));
    }
    disp.clientGone(client);
    disp.clientGone(other);
    disp.workerGone(worker);
}

// The client's executor and a scheduler that does not keep one client's
// messages in order, joined as the client joins them. Such a scheduler
// applies a stream message without a Want before it reads the next one, but
// two messages with Wants in either order: here the test applies the later
// first. A job that bounced while a more urgent one took its thread is
// cancelled and wanted again in the next message; that Want must not be
// applied before the Cancel, or the job is left wanted without an entry.
void aCancelIsNotPassedByALaterWant()
{
    using nixgrpc::exec::Executor;
    using nixgrpc::exec::JobId;
    Farm farm;
    std::map<std::string, uint64_t> ids; // the assignment of each Expect
    Dispatcher::Worker only{
        .send = [&](const nix::remote::SchedCmd & cmd) -> bool {
            if (cmd.has_expect()) {
                ids[cmd.expect().drv_path()] = cmd.expect().assign_id();
            }
            return true;
        },
        .abort = [] -> void {},
        .id = {}};
    farm.hello(only, "w:1");

    Executor exe({.threads = 2, .rescheduleRetries = Executor::defaultRescheduleRetries, .keepGoing = true});
    const std::vector<std::string> names{"other.drv", "slow.drv", "urgent.drv"};
    auto const other = exe.add(5, {});
    auto const slow = exe.add(1, {});
    std::vector<nix::remote::Assigned> inbox;
    auto const client = farm.disp.connectClient(
        [&](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_assigned()) {
                inbox.push_back(msg.assigned());
            }
            return true;
        },
        [] -> void {});
    auto const answers = [&] -> void {
        for (auto const & asg : std::exchange(inbox, {})) {
            for (JobId jid = 0; jid < names.size(); jid++) {
                if (names.at(jid) == asg.drv_path()) {
                    exe.onAssigned(jid, {.addr = asg.worker_addr(), .assignId = asg.assign_id(), .system = {}});
                }
            }
        }
    };
    auto const apply = [&](const nix::remote::ClientMsgs & msgs) -> void {
        farm.disp.clientMsgs(client, msgs);
        answers();
    };
    // One stream message per batch; those with Wants wait in `late`. As the
    // client, a flush takes two batches (Cancels, then Wants); none is left.
    std::vector<nix::remote::ClientMsgs> late;
    auto const flush = [&] -> void {
        for (int call = 0; call < 2; call++) {
            auto const part = exe.takeBatch();
            nix::remote::ClientMsgs msgs;
            for (auto const jid : part.cancels) {
                msgs.add_msgs()->mutable_cancel()->set_drv_path(names.at(jid));
            }
            for (auto const jid : part.wants) {
                auto * want = msgs.add_msgs()->mutable_want();
                want->set_drv_path(names.at(jid));
                want->set_system("x");
            }
            if (part.wants.empty()) {
                apply(msgs);
            } else {
                late.push_back(msgs);
            }
        }
        auto const rest = exe.takeBatch();
        assert(rest.wants.empty() && rest.cancels.empty());
    };
    auto const applyLate = [&] -> void {
        for (auto const & msgs : std::views::reverse(late)) {
            apply(msgs);
        }
        late.clear();
    };
    auto const ends = [&](const std::string & drv, nix::remote::Done::Outcome outcome) -> void {
        nix::remote::WorkerMsgs msgs;
        auto * done = msgs.add_msgs()->mutable_done();
        done->set_drv_path(drv);
        done->set_assign_id(ids.at(drv));
        done->set_outcome(outcome);
        farm.disp.workerMsgs(only, msgs);
        answers();
    };

    exe.connected();
    flush();
    applyLate(); // other and slow are placed
    assert(exe.next() && exe.next());
    farm.want("q1.drv"); // another client's builds wait for a slot
    farm.want("q2.drv");
    exe.add(3, {}); // urgent
    // slow's stream breaks: the worker ends the build, the slot goes on.
    ends("slow.drv", nix::remote::Done::CANCELLED);
    exe.bounced(slow, nixgrpc::exec::Clock::now());
    flush(); // the urgent job takes the free thread
    ends("other.drv", nix::remote::Done::BUILT);
    exe.finished(other, true);
    flush(); // a thread is free for slow again
    applyLate();
    ends("q1.drv", nix::remote::Done::BUILT);
    ends("q2.drv", nix::remote::Done::BUILT);
    for (int round = 0; round < 4; round++) {
        auto const work = exe.next();
        if (!work) {
            break;
        }
        ends(names.at(work->first), nix::remote::Done::BUILT);
        exe.finished(work->first, true);
        flush();
        applyLate();
    }
    const auto * done = std::get_if<nixgrpc::exec::state::Done>(&exe.at(slow));
    assert(done != nullptr && done->succeeded);
    farm.disp.clientGone(client);
    farm.disp.workerGone(only);
}

// A client that leaves sends its Cancels and ends its stream. A Cancel that
// still waits behind the lookup of an earlier message when the stream ends
// revokes its build then, not when the hold of a client that left ends.
void aCancelBehindALookupCountsWhenTheStreamEnds()
{
    constexpr std::chrono::minutes bound{1}; // no wait below is without end
    nixgrpc::Metrics metrics{""};
    std::mutex mtx;
    std::condition_variable cond;
    std::vector<std::string> asked; // of the cache; under mtx, as the next two
    bool answer = false;            // the cache may answer for gate.drv
    std::vector<std::string> told;  // what the worker was told
    auto const has = [](const std::vector<std::string> & list, const std::string & item) -> bool {
        return std::ranges::find(list, item) != list.end();
    };
    auto const seen = [&](const std::vector<std::string> & list, const std::string & item) -> bool {
        std::unique_lock lock(mtx);
        return cond.wait_for(lock, bound, [&] -> bool { return has(list, item); });
    };
    auto const revoked = [&] -> bool {
        const std::scoped_lock lock(mtx);
        return has(told, "revoke run.drv");
    };
    Dispatcher::Worker worker{
        .send = [&](const nix::remote::SchedCmd & cmd) -> bool {
            const std::scoped_lock lock(mtx);
            if (cmd.has_expect()) {
                told.push_back("expect " + cmd.expect().drv_path());
            }
            if (cmd.has_revoke()) {
                told.push_back("revoke " + cmd.revoke().drv_path());
            }
            cond.notify_all();
            return true;
        },
        .abort = [] -> void {},
        .id = {}};
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x",
            .present = [&](const std::vector<std::string> & keys) -> std::unordered_set<std::string> {
                std::unique_lock lock(mtx);
                asked.insert(asked.end(), keys.begin(), keys.end());
                cond.notify_all();
                if (has(keys, "gate.drv")) {
                    cond.wait_for(lock, bound, [&] -> bool { return answer; });
                }
                return {};
            },
            .lookupThreads = 1,
            .nowMs = [] -> double { return 0; }},
        metrics};
    {
        nix::remote::WorkerMsgs msgs;
        auto * hel = msgs.add_msgs()->mutable_hello();
        hel->set_addr("w:1");
        hel->add_systems("x");
        hel->set_max_jobs(2);
        disp.workerMsgs(worker, msgs);
    }
    auto const quiet = [](const nix::remote::SchedMsg & /*msg*/) -> bool { return true; };
    auto const client = disp.connectClient(quiet, [] -> void {});
    auto const other = disp.connectClient(quiet, [] -> void {});
    // The cache key of a Want is its name.
    auto const wants = [&](const Dispatcher::ClientPtr & from, const std::string & drv) -> void {
        nix::remote::ClientMsgs msgs;
        auto * want = msgs.add_msgs()->mutable_want();
        want->set_drv_path(drv);
        want->set_system("x");
        want->add_out_keys(drv);
        disp.clientMsgs(from, msgs);
    };

    wants(client, "run.drv"); // placed: the build the client will cancel
    assert(seen(told, "expect run.drv"));
    wants(client, "gate.drv"); // its lookup waits for `answer`
    assert(seen(asked, "gate.drv"));
    {
        nix::remote::ClientMsgs msgs; // needs no lookup, waits behind gate.drv
        msgs.add_msgs()->mutable_cancel()->set_drv_path("run.drv");
        disp.clientMsgs(client, msgs);
    }
    assert(!revoked());
    disp.clientGone(client); // the stream ends, as after WritesDone
    assert(revoked());
    {
        const std::scoped_lock lock(mtx);
        answer = true;
    }
    cond.notify_all();
    // The one lookup thread comes to this when it is done with gate.drv.
    wants(other, "marker.drv");
    assert(seen(told, "expect marker.drv"));
    {
        const std::scoped_lock lock(mtx);
        assert(!has(told, "expect gate.drv"));
    }
    disp.clientGone(other);
    disp.workerGone(worker);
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

// The other revokes of a build its client asked to keep: when the keeping
// ends (a linger past the hold), when a Release ends the lease that kept it,
// and when its client leaves after a Release of its lease. Once the scheduler
// has told its clients to go to its successor, each ends the build only once
// no call waits for it, as the hold's revoke does.
void aSchedulerThatHandedOverRevokesAKeptBuildOnceUncalled()
{
    for (bool const handedOver : {false, true}) {
        auto const release = [](Farm & farm, const std::string & lease) -> void {
            auto const releaser = farm.disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
            nix::remote::ClientMsgs msgs;
            msgs.add_msgs()->mutable_release()->set_lease_id(lease);
            farm.disp.clientMsgs(releaser, msgs);
            farm.disp.clientGone(releaser);
        };
        {
            Farm farm;
            Session only;
            farm.hello(only.conn, "w:1");
            farm.wantKeptAndLeave("e.drv", 2 * askedS);
            if (handedOver) {
                farm.disp.restarting();
            }
            farm.nowMs = (2 * holdMs) - 1;
            farm.disp.tick();
            assert(only.revoked.empty());
            farm.nowMs = 2 * holdMs;
            farm.disp.tick();
            assert(only.revoked == std::vector<std::string>{"e.drv"});
            assert(only.onceUncalled == std::vector<bool>{handedOver});
            farm.disp.workerGone(only.conn);
        }
        {
            Farm farm;
            Session only;
            farm.hello(only.conn, "w:1");
            farm.wantKeptAndLeave("r.drv", askedS, "lease-r");
            if (handedOver) {
                farm.disp.restarting();
            }
            release(farm, "lease-r");
            assert(only.revoked == std::vector<std::string>{"r.drv"});
            assert(only.onceUncalled == std::vector<bool>{handedOver});
            farm.disp.workerGone(only.conn);
        }
        {
            Farm farm;
            Session only;
            farm.hello(only.conn, "w:1");
            auto const link = farm.disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
            nix::remote::ClientMsgs msgs;
            auto * wnt = msgs.add_msgs()->mutable_want();
            wnt->set_drv_path("l.drv");
            wnt->set_system("x");
            wnt->set_linger_s(askedS);
            wnt->set_lease_id("lease-l");
            farm.disp.clientMsgs(link, msgs);
            // Its client still follows it: the Release revokes nothing yet.
            release(farm, "lease-l");
            assert(only.revoked.empty());
            if (handedOver) {
                farm.disp.restarting();
            }
            farm.disp.clientGone(link);
            assert(only.revoked == std::vector<std::string>{"l.drv"});
            assert(only.onceUncalled == std::vector<bool>{handedOver});
            farm.disp.workerGone(only.conn);
        }
    }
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

} // namespace

auto main() -> int
try {
    aSchedulerThatHandedOverRevokesOnceUncalled();
    aKeptAssignedBuildIsCountedAndRevokedOnce();
    aKeptWaitingBuildsEndIsExported();
    aClientBackForAKeptBuildIsToldUnplaceable();
    aClientAfterTheKeptTimeIsToldUnplaceable();
    aReleaseEndsItsLeaseAndIsAnswered();
    aSchedulerThatHandedOverRevokesAKeptBuildOnceUncalled();
    aLingerOutlivesTheHoldUpToMaxLinger();
    aLingerIsCappedByMaxLinger();
    aSystemWithOnlyTunnelledBuildersGetsTheDialledOnes();
    aSystemWithoutBuildersGetsEveryBuilder();
    aClientThatCannotReachItsWorkerIsSentElsewhere();
    aWorkerThatRestedGetsItsDerivationBack();
    aFailingWorkerIsRested();
    aBuildOnlyItsWorkerNamesIsRevokedAfterTheHold();
    aBuildGivenBackForAFailureOfItsWorkerWaitsForTheOther();
    aBuildGivenBackForAMissingInputDoesNotWaitForABusyWorker();
    loopbackWorkerMayAnswerACommand();
    endOfADroppedSessionKeepsTheNewOne();
    dropPlacesItsWorkElsewhere();
    aMessageThatFailsLeavesTheQueue();
    aClientsMessagesAreAppliedInTheirOrder();
    aCancelIsNotPassedByALaterWant();
    aCancelBehindALookupCountsWhenTheStreamEnds();
    return 0;
} catch (std::exception &) {
    return 1;
}
