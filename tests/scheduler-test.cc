// Unit tests for the placement core (no gRPC).

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <iostream>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <nix/util/error.hh>

#include "scheduler.hh"

using namespace nixgrpc::sched;

// NOLINTBEGIN(*-magic-numbers, *-avoid-unchecked-container-access, bugprone-unchecked-optional-access, readability-identifier-length): test vectors, asserted sizes.
namespace {

void testHeapAgainstMap()
{
    IndexedHeap heap;
    std::map<DrvId, double> ref;
    std::mt19937 rng(42); // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed): reproducible
    for (int step = 0; step < 20000; step++) {
        auto const id = static_cast<DrvId>(rng() % 200);
        switch (rng() % 3) {
        case 0:
        case 1: {
            auto const key = static_cast<double>(rng() % 1000);
            heap.set(id, key);
            ref[id] = key;
            break;
        }
        default:
            heap.erase(id);
            ref.erase(id);
        }
        assert(heap.size() == ref.size());
        if (!ref.empty()) {
            auto const top = *heap.top();
            double minKey = ref.begin()->second;
            for (auto & [k, v] : ref) {
                minKey = std::min(minKey, v);
            }
            assert(ref.at(top) == minKey);
        }
    }
}

void testFreeIndex()
{
    FreeIndex fi;
    for (WorkerId w = 0; w < 5; w++) {
        fi.push(w);
    }
    assert(!fi.emptiest());
    fi.set(2, 4);
    fi.set(3, 2);
    assert(fi.maxFree() == 4 && *fi.emptiest() == 2);
    fi.set(2, 1);
    assert(*fi.emptiest() == 3);
    fi.set(3, -5); // trimmed below running
    assert(fi.get(3) == -5 && *fi.emptiest() == 2);
    fi.set(2, 0);
    assert(!fi.emptiest());
    fi.set(4, 100); // clamped bucket, value kept
    assert(fi.get(4) == 100 && *fi.emptiest() == 4);
}

auto hello(Core & shard, std::string_view addr, uint32_t jobs, const std::vector<std::string_view> & running = {}, std::vector<std::string> features = {}, std::vector<Core::Superseded> * superseded = nullptr) -> WorkerId
{
    std::vector<std::pair<std::string_view, uint64_t>> runs;
    runs.reserve(running.size());
    for (auto const drv : running) {
        runs.emplace_back(drv, 7);
    }
    std::vector<Core::Superseded> ignored;
    return shard.hello({.addr = addr, .systems = {"x"}, .features = std::move(features), .maxJobs = jobs, .running = std::move(runs)}, superseded != nullptr ? *superseded : ignored);
}

// The drv's current assignment on `wid`.
auto lease(const Core & shard, WorkerId wid, std::string_view path) -> Core::Lease
{
    auto const drv = shard.findDrv(path);
    return {.worker = wid, .drvPath = path, .assignId = drv ? shard.entry(*drv)->assignId : 0};
}

void testAssignAndDedup()
{
    Core shard;
    std::vector<Assign> out;
    shard.want(1, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.want(2, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.empty()); // no workers
    auto const w0 = hello(shard, "10.0.0.1:1", 2);
    shard.dispatch(out);
    assert(out.size() == 1 && out[0].worker == w0 && out[0].clients.size() == 2);
    // third client after assignment: immediate
    auto res = shard.want(3, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    assert(res.assigned && res.assigned->first == w0 && res.assigned->second == out[0].assignId);
    shard.done(lease(shard, w0, "a.drv"), {{"/nix/store/a-out", 100}});
    assert(!shard.entry(out[0].drv));
}

void testMostFreeAndLocality()
{
    Core shard;
    std::vector<Assign> out;
    auto const w0 = hello(shard, "w0", 4);
    auto const w1 = hello(shard, "w1", 4);
    // w1 produced a big input
    shard.done(lease(shard, w1, "x.drv"), {{"/nix/store/big", 1'000'000'000}});
    shard.want(1, {.drvPath = "b.drv", .inputs = {"/nix/store/big"}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.size() == 1 && out[0].worker == w1);
    // without locality: most free (w0 has 4, w1 has 3)
    shard.want(1, {.drvPath = "c.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.size() == 2 && out[1].worker == w0);
}

void testPriority()
{
    Core shard;
    std::vector<Assign> out;
    shard.want(1, {.drvPath = "low.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.want(1, {.drvPath = "high.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 100000}, 0);
    shard.want(2, {.drvPath = "fan.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.want(3, {.drvPath = "fan.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.want(4, {.drvPath = "fan.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.want(5, {.drvPath = "fan.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.want(6, {.drvPath = "fan.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0); // 4 extra followers * 30e3 = 120e3 > 100e3
    hello(shard, "w", 1);
    shard.dispatch(out);
    assert(out.size() == 1 && shard.entry(out[0].drv)->drvPath == "fan.drv");
    shard.done(lease(shard, 0, "fan.drv"), {});
    shard.dispatch(out);
    assert(out.size() == 2 && shard.entry(out[1].drv)->drvPath == "high.drv");
}

using Revokes = std::vector<std::pair<WorkerId, std::string>>;

// A worker whose session broke may still be building. Its drv is not started
// a second time unless it stays away, returns without it, or a client says
// the worker is unreachable.
void testWorkerGoneHolds()
{
    const Core::WantInfo drv{.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0};
    Revokes revokes;
    auto const placedOnW0 = [&](Core & shard, std::vector<Assign> & out) -> WorkerId {
        auto const w0 = hello(shard, "w0", 1);
        shard.want(1, drv, 0);
        shard.want(2, drv, 0);
        shard.dispatch(out);
        hello(shard, "w1", 1);
        shard.workerGone(w0, 0);
        shard.dispatch(out);
        assert(out.size() == 1 && shard.queued() == 0);
        return w0;
    };
    {
        Core shard;
        std::vector<Assign> out;
        placedOnW0(shard, out);
        std::vector<Core::Superseded> sup;
        shard.hello({.addr = "w0", .systems = {"x"}, .features = {}, .maxJobs = 1, .running = {{"a.drv", out[0].assignId}}}, sup);
        assert(!shard.expire(Core::holdMs, revokes) && shard.queued() == 0);
    }
    {
        Core shard;
        std::vector<Assign> out;
        placedOnW0(shard, out);
        hello(shard, "w0", 1);
        assert(shard.queued() == 1);
    }
    {
        Core shard;
        std::vector<Assign> out;
        placedOnW0(shard, out);
        assert(!shard.expire(Core::holdMs - 1, revokes) && shard.queued() == 0);
        assert(shard.expire(Core::holdMs, revokes) && revokes.empty());
        shard.dispatch(out);
        assert(out.size() == 2 && out[1].worker != out[0].worker && out[1].clients.size() == 2);
    }
    {
        Core shard;
        std::vector<Assign> out;
        auto const w0 = placedOnW0(shard, out);
        assert(shard.refuse(2, "a.drv", out[0].assignId) == w0);
        assert(shard.queued() == 1);
    }
}

void testHelloReconciles()
{
    Core shard;
    std::vector<Assign> out;
    // scheduler restarted: worker says it is running a.drv
    auto const w0 = hello(shard, "w0", 2, {"a.drv"});
    auto res = shard.want(1, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    assert(res.assigned && res.assigned->first == w0);
    shard.want(1, {.drvPath = "b.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.want(1, {.drvPath = "c.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.size() == 1); // only one slot left
    shard.done(lease(shard, w0, "a.drv"), {});
    shard.dispatch(out);
    assert(out.size() == 2);
}

// Scheduler restarted while w1 built a.drv. A client re-Wants before w1 is
// back, so it goes to w0. Then w1 says Hello: w1 keeps it, w0 is superseded
// and the client is a follower of w1's build.
void testHelloSupersedes()
{
    Core shard;
    std::vector<Assign> out;
    auto const w0 = hello(shard, "w0", 1);
    shard.want(1, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.size() == 1 && out[0].worker == w0);
    std::vector<Core::Superseded> sup;
    auto const w1 = hello(shard, "w1", 1, {"a.drv"}, {}, &sup);
    assert(sup.size() == 1 && sup[0].loser == w0);
    const auto & ent = shard.entry(sup[0].drv);
    assert(ent && ent->worker == w1 && ent->assignId == 7);
    assert(ent->followers.size() == 1 && ent->followers[0] == 1);
    assert(shard.worker(w0).running.empty());
    // w0's slot is free again for something else.
    shard.want(2, {.drvPath = "b.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    out.clear();
    shard.dispatch(out);
    assert(out.size() == 1 && out[0].worker == w0);
}

void testCancelAndClientGone()
{
    Core shard;
    std::vector<Assign> out;
    shard.want(1, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.want(2, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    assert(!shard.cancel(1, "a.drv"));
    assert(shard.queued() == 1);
    assert(!shard.cancel(2, "a.drv"));
    assert(shard.queued() == 0);
    shard.want(1, {.drvPath = "b.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    auto const w0 = hello(shard, "w0", 1);
    shard.dispatch(out);
    // The build is kept for a client that left, counted from its last leave.
    shard.clientGone(1, 0);
    shard.want(1, {.drvPath = "b.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.clientGone(1, 30);
    Revokes revokes;
    shard.expire(Core::holdMs + 29, revokes);
    assert(revokes.empty());
    shard.expire(Core::holdMs + 30, revokes);
    assert(revokes.size() == 1 && revokes[0].first == w0);
    assert(!shard.cancel(9, "nope.drv"));
}

void testDraining()
{
    Core shard;
    std::vector<Assign> out;
    auto const w0 = hello(shard, "w0", 2);
    shard.setDraining(w0, true);
    auto const res = shard.want(1, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.empty());
    assert(!shard.placeable(res.drv));
    shard.setDraining(w0, false);
    assert(shard.placeable(res.drv));
    shard.dispatch(out);
    assert(out.size() == 1);
}

// Load.max_jobs: the worker's capacity changed while it stayed connected.
void testSetMaxJobs()
{
    Core shard;
    std::vector<Assign> out;
    auto const w0 = hello(shard, "w0", 1);
    for (auto const * drv : {"a.drv", "b.drv", "c.drv"}) {
        shard.want(1, {.drvPath = drv, .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    }
    shard.dispatch(out);
    assert(out.size() == 1);
    shard.setMaxJobs(w0, 3);
    shard.dispatch(out);
    assert(out.size() == 3 && shard.queued() == 0);
    // Shrunk below what runs: nothing new until the excess finishes.
    shard.setMaxJobs(w0, 1);
    shard.want(1, {.drvPath = "d.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.done(lease(shard, w0, "a.drv"), {});
    shard.done(lease(shard, w0, "b.drv"), {});
    shard.dispatch(out);
    assert(out.size() == 3);
    shard.done(lease(shard, w0, "c.drv"), {});
    shard.dispatch(out);
    assert(out.size() == 4 && out[3].worker == w0);
    // Clamped as Hello's is.
    shard.setMaxJobs(w0, 1000);
    auto sts = shard.stats();
    assert((sts[{.system = "x", .features = ""}].slots == FreeIndex::maxSlots));
}

// A worker of systems x and y whose nix-daemon hands its builds on to
// `machines`.
auto forwarder(Core & shard, std::vector<Machine> machines, uint32_t maxJobs = 10) -> WorkerId
{
    std::vector<Core::Superseded> sup;
    return shard.hello(
        {.addr = "fwd", .systems = {"x", "y"}, .features = {"bench", "gpu", "kvm"}, .maxJobs = maxJobs, .machines = std::move(machines), .running = {}},
        sup);
}

void wantAt(Core & shard, const std::string & drv, const char * system, std::vector<std::string> features, double atMs)
{
    shard.want(1, {.drvPath = drv, .inputs = {}, .system = system, .features = std::move(features), .cpHintMs = 0}, atMs);
}

// Worker::machines: builds of a class get no more of the worker's slots
// than the machines that build the class have free, even the oldest builds,
// and builds queued behind them that other machines build still get slots.
// A class no machine builds is bounded by the worker's slots alone.
void testMachinesBoundAClass()
{
    Core shard;
    std::vector<Assign> out;
    auto const fwd = forwarder(
        shard,
        {{.systems = {{"x", {}}}, .jobs = 3},
         {.systems = {{"x", {"kvm"}}}, .jobs = 2},
         {.systems = {{"y", {}}}, .jobs = 1},
         {.systems = {{"x", {"gpu"}}}, .jobs = 0}});
    double atMs = 0;
    for (auto const * drv : {"y1.drv", "y2.drv"}) {
        wantAt(shard, drv, "y", {}, atMs++);
    }
    for (auto const * drv : {"k1.drv", "k2.drv", "k3.drv"}) {
        wantAt(shard, drv, "x", {"kvm"}, atMs++);
    }
    for (auto const * drv : {"p1.drv", "p2.drv", "p3.drv", "p4.drv", "p5.drv"}) {
        wantAt(shard, drv, "x", {}, atMs++);
    }
    wantAt(shard, "g1.drv", "x", {"gpu"}, atMs++);
    wantAt(shard, "b1.drv", "x", {"bench"}, atMs++);
    shard.dispatch(out);
    std::vector<std::string> placed;
    placed.reserve(out.size());
    for (const auto & asg : out) {
        placed.push_back(shard.entry(asg.drv)->drvPath);
    }
    std::ranges::sort(placed);
    // y 1. kvm 2, on the one machine that offers it. Plain 3: that machine's
    // slots are out. gpu none: its machine takes 0. And the bench one, which
    // no machine builds.
    assert((placed == std::vector<std::string>{"b1.drv", "k1.drv", "k2.drv", "p1.drv", "p2.drv", "p3.drv", "y1.drv"}));
    // A kvm build ends: its slot goes to the next kvm build, not to the
    // older y build, whose machine is still full.
    shard.done(lease(shard, fwd, "k1.drv"), {});
    shard.dispatch(out);
    assert(out.size() == 8 && shard.entry(out.back().drv)->drvPath == "k3.drv");
    // Without machines its three free slots go to the oldest, whatever their class.
    shard.setMachines(fwd, {});
    shard.dispatch(out);
    assert(out.size() == 11 && shard.entry(out.at(8).drv)->drvPath == "y2.drv");
}

// A build already out is counted on another machine that builds it, so that
// a class only one machine builds gets that machine's slot.
void testMachinesMoveBuildsAlong()
{
    Core shard;
    std::vector<Assign> out;
    auto const fwd = forwarder(shard, {{.systems = {{"x", {"kvm"}}}, .jobs = 1}, {.systems = {{"x", {}}}, .jobs = 1}});
    wantAt(shard, "p0.drv", "x", {}, 0); // came and went: nothing of it stays counted
    shard.dispatch(out);
    shard.done(lease(shard, fwd, "p0.drv"), {});
    wantAt(shard, "p1.drv", "x", {}, 0); // counted on the kvm machine, listed first
    shard.dispatch(out);
    wantAt(shard, "k1.drv", "x", {"kvm"}, 1);
    wantAt(shard, "p2.drv", "x", {}, 2);
    shard.dispatch(out);
    assert(out.size() == 3 && shard.entry(out.back().drv)->drvPath == "k1.drv");
    // Both machines' slots are out: p2 waits. One ends: p2 takes its slot.
    shard.done(lease(shard, fwd, "p1.drv"), {});
    shard.dispatch(out);
    assert(out.size() == 4 && shard.entry(out.back().drv)->drvPath == "p2.drv");
    // The move was kept: when p2 ends, the kvm machine still has k1, and a
    // second kvm build waits.
    shard.done(lease(shard, fwd, "p2.drv"), {});
    wantAt(shard, "k2.drv", "x", {"kvm"}, 3);
    shard.dispatch(out);
    assert(out.size() == 4 && shard.queued() == 1);
}

// Machines stated anew forget what was counted on the old ones: here the
// same two in the other order, with a build out.
void testMachinesStatedAnew()
{
    Core shard;
    std::vector<Assign> out;
    auto const fwd = forwarder(shard, {{.systems = {{"x", {}}}, .jobs = 1}, {.systems = {{"y", {}}}, .jobs = 1}});
    wantAt(shard, "x1.drv", "x", {}, 0);
    shard.dispatch(out);
    shard.setMachines(fwd, {{.systems = {{"y", {}}}, .jobs = 1}, {.systems = {{"x", {}}}, .jobs = 1}});
    wantAt(shard, "y1.drv", "y", {}, 1);
    shard.dispatch(out);
    assert(out.size() == 2);
    // A Hello that states none forgets them, and the builds it leaves out.
    forwarder(shard, {});
    wantAt(shard, "x2.drv", "x", {}, 2);
    shard.dispatch(out);
    assert(out.size() == 5);
}

// A build that only machines taking no builds can run is unplaceable, as
// with a worker that has no slots. Builds no machine can run stay placeable
// and take the worker's slots alone.
void testMachinesThatTakeNoBuilds()
{
    Core shard;
    std::vector<Assign> out;
    forwarder(shard, {{.systems = {{"x", {}}}, .jobs = 0}, {.systems = {{"y", {}}}, .jobs = 0}, {.systems = {{"y", {}}}, .jobs = 1}});
    wantAt(shard, "z.drv", "x", {}, 0);
    wantAt(shard, "b1.drv", "x", {"bench"}, 1);
    wantAt(shard, "b2.drv", "x", {"bench"}, 2);
    shard.dispatch(out);
    assert(out.size() == 2 && shard.queued() == 1);
    assert(!shard.placeable(*shard.findDrv("z.drv")));
    assert(shard.placeable(*shard.findDrv("b1.drv")));
    // One machine that takes builds is enough: y2 waits for its slot.
    wantAt(shard, "y1.drv", "y", {}, 3);
    wantAt(shard, "y2.drv", "y", {}, 4);
    shard.dispatch(out);
    assert(out.size() == 3 && shard.queued() == 2 && shard.placeable(*shard.findDrv("y2.drv")));
}

// One machine of two systems with a build of each out, then stated with one
// slot: a build is out beyond the slots.
auto shrunkUnderItsBuilds(Core & shard, std::vector<Assign> & out) -> WorkerId
{
    auto const fwd = forwarder(shard, {{.systems = {{"x", {}}, {"y", {}}}, .jobs = 2}});
    wantAt(shard, "x1.drv", "x", {}, 0);
    wantAt(shard, "y1.drv", "y", {}, 1);
    shard.dispatch(out);
    assert(out.size() == 2);
    shard.setMachines(fwd, {{.systems = {{"x", {}}, {"y", {}}}, .jobs = 1}});
    return fwd;
}

// The build beyond the slots takes the first slot that frees, though a
// build of another system left it: nothing new fits until all are on slots.
void testMachinesShrinkUnderTheirBuilds()
{
    Core shard;
    std::vector<Assign> out;
    auto const fwd = shrunkUnderItsBuilds(shard, out);
    shard.done(lease(shard, fwd, "x1.drv"), {});
    wantAt(shard, "x2.drv", "x", {}, 2);
    shard.dispatch(out);
    assert(out.size() == 2 && shard.queued() == 1);
    // On its slot it is no longer beyond the slots: its end frees the slot.
    shard.done(lease(shard, fwd, "y1.drv"), {});
    shard.dispatch(out);
    assert(out.size() == 3);
}

// The build beyond the slots ends there: it takes no slot that frees later.
void testABuildBeyondTheSlotsEnds()
{
    Core shard;
    std::vector<Assign> out;
    auto const fwd = shrunkUnderItsBuilds(shard, out);
    shard.done(lease(shard, fwd, "y1.drv"), {});
    shard.done(lease(shard, fwd, "x1.drv"), {});
    wantAt(shard, "x2.drv", "x", {}, 2);
    shard.dispatch(out);
    assert(out.size() == 3);
}

// A build a Hello reports before anyone says its system is counted on the
// machines once a Want says it, and only then: not as a build of a system
// without a name, though the machine states one.
void testMachinesCountAReportedBuild()
{
    Core shard;
    std::vector<Assign> out;
    std::vector<Core::Superseded> sup;
    auto const fwd = shard.hello(
        {.addr = "fwd", .systems = {"x"}, .features = {}, .maxJobs = 4,
         .machines = {{.systems = {{"", {}}, {"x", {}}}, .jobs = 1}}, .running = {{"r.drv", 7}, {"q.drv", 8}}},
        sup);
    shard.done(lease(shard, fwd, "q.drv"), {}); // nobody wanted it: no count to take back
    wantAt(shard, "r.drv", "x", {}, 0);
    wantAt(shard, "a.drv", "x", {}, 0);
    shard.dispatch(out);
    assert(out.empty() && shard.queued() == 1);
    shard.done(lease(shard, fwd, "r.drv"), {});
    shard.dispatch(out);
    assert(out.size() == 1);
}

// A build that another worker's Hello reports as its own leaves the
// machines of the worker it was placed on.
void testMachinesLoseASupersededBuild()
{
    Core shard;
    std::vector<Assign> out;
    auto const fwd = forwarder(shard, {{.systems = {{"x", {}}}, .jobs = 1}});
    wantAt(shard, "a.drv", "x", {}, 0);
    wantAt(shard, "b.drv", "x", {}, 1);
    shard.dispatch(out);
    assert(out.size() == 1 && shard.entry(out[0].drv)->drvPath == "a.drv");
    hello(shard, "other", 0, {"a.drv"});
    shard.dispatch(out);
    assert(out.size() == 2 && out[1].worker == fwd);
}

// The worker with the inputs is passed over while its machines have no room
// for the drv, however many slots it has itself.
void testMachinesBeatLocality()
{
    Core shard;
    std::vector<Assign> out;
    auto const fwd = forwarder(shard, {{.systems = {{"x", {}}}, .jobs = 1}});
    wantAt(shard, "b.drv", "x", {}, 0);
    shard.dispatch(out);
    shard.done(lease(shard, fwd, "b.drv"), {{"b-out", 1'000'000'000'000}});
    wantAt(shard, "c.drv", "x", {}, 0);
    shard.dispatch(out);
    assert(out.size() == 2 && out[1].worker == fwd);
    auto const other = hello(shard, "other", 2);
    shard.want(1, {.drvPath = "d.drv", .inputs = {"b-out"}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.size() == 3 && out[2].worker == other);
}

// A drv given back is not placed on another worker whose machines have no
// room for it; and as that worker offers it, not back on the giver: it waits.
void testMachinesOnAGiveBack()
{
    Core shard;
    std::vector<Assign> out;
    auto const giver = hello(shard, "giver", 5, {}, {"kvm"});
    wantAt(shard, "d1.drv", "x", {}, 0);
    shard.dispatch(out);
    assert(out.size() == 1 && out[0].worker == giver);
    auto const fwd = forwarder(shard, {{.systems = {{"x", {}}}, .jobs = 1}});
    wantAt(shard, "d2.drv", "x", {}, 1);
    shard.dispatch(out);
    assert(out.size() == 2 && out[1].worker == fwd);
    shard.giveBack(lease(shard, giver, "d1.drv"), GaveBack::drv);
    shard.dispatch(out);
    assert(out.size() == 2 && shard.queued() == 1);
    // Its machines then take no builds: nobody else runs the drv, and it
    // goes back on the giver, as next to a worker without slots.
    shard.setMachines(fwd, {{.systems = {{"x", {}}}, .jobs = 0}});
    shard.dispatch(out);
    assert(out.size() == 3 && out[2].worker == giver);
    // Likewise a drv with a feature that only its machines taking no builds offer.
    shard.setMachines(fwd, {{.systems = {{"x", {}}}, .jobs = 1}, {.systems = {{"x", {"kvm"}}}, .jobs = 0}});
    wantAt(shard, "k.drv", "x", {"kvm"}, 2);
    shard.dispatch(out);
    assert(out.size() == 4 && out[3].worker == giver);
    shard.giveBack(lease(shard, giver, "k.drv"), GaveBack::drv);
    shard.dispatch(out);
    assert(out.size() == 5 && out[4].worker == giver);
}

// Workers that state no machines are placed as they were before another
// worker stated some: among equally free ones, the one freed first.
void testWorkersWithoutMachinesArePlacedAsBefore()
{
    Core shard;
    std::vector<Assign> out;
    auto const first = hello(shard, "first", 2);
    auto const second = hello(shard, "second", 2);
    forwarder(shard, {{.systems = {{"y", {}}}, .jobs = 1}}, 1);
    wantAt(shard, "a.drv", "x", {}, 0);
    shard.dispatch(out);
    wantAt(shard, "b.drv", "x", {}, 1);
    shard.dispatch(out);
    assert(out.size() == 2 && out[0].worker == first && out[1].worker == second);
    shard.done(lease(shard, second, "b.drv"), {});
    shard.done(lease(shard, first, "a.drv"), {});
    wantAt(shard, "c.drv", "x", {}, 2);
    shard.dispatch(out);
    assert(out.size() == 3 && out[2].worker == second);
}

void testFeatures()
{
    Core shard;
    std::vector<Assign> out;
    auto const plain = hello(shard, "plain", 4);
    auto const kvm = hello(shard, "kvm", 1, {}, {"kvm"});
    shard.want(1, {.drvPath = "vm.drv", .inputs = {}, .system = "x", .features = {"kvm"}, .cpHintMs = 9e9}, 0);
    shard.want(1, {.drvPath = "vm2.drv", .inputs = {}, .system = "x", .features = {"kvm"}, .cpHintMs = 9e9}, 0);
    shard.want(1, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.want(1, {.drvPath = "gpu.drv", .inputs = {}, .system = "x", .features = {"cuda"}, .cpHintMs = 0}, 0);
    auto const gpu = *shard.findDrv("gpu.drv");
    assert(!shard.placeable(gpu));
    assert((shard.offeredFeatures("x") == std::vector<std::string>{"kvm"}));
    assert(shard.offeredFeatures("y").empty());
    shard.dispatch(out);
    // vm on kvm, a on plain; vm2 waits behind a despite higher priority; gpu unplaceable
    assert(out.size() == 2);
    assert(shard.entry(out[0].drv)->drvPath == "vm.drv" && out[0].worker == kvm);
    assert(shard.entry(out[1].drv)->drvPath == "a.drv" && out[1].worker == plain);
    assert(shard.queued() == 2);
    shard.done(lease(shard, kvm, "vm.drv"), {});
    shard.dispatch(out);
    assert(out.size() == 3 && out[2].worker == kvm);
    hello(shard, "gpu", 1, {}, {"cuda", "kvm"});
    assert(shard.placeable(gpu));
    shard.dispatch(out);
    assert(out.size() == 4 && shard.entry(out[3].drv)->drvPath == "gpu.drv");
}

// A pass stops asking for a feature set once it found no worker for it.
// That must not hide work behind it, nor a sibling of an entry that failed
// only because it avoids the one free worker.
void testStuckFeatureSet()
{
    Core shard;
    std::vector<Assign> out;
    auto const plain = hello(shard, "plain", 1);
    auto const kvmA = hello(shard, "kvmA", 1, {}, {"kvm"});
    auto const kvmB = hello(shard, "kvmB", 1, {}, {"kvm"});
    auto const wantKvm = [&](std::string_view drv, double hint) -> void {
        shard.want(1, {.drvPath = drv, .inputs = {}, .system = "x", .features = {"kvm"}, .cpHintMs = hint}, 0);
    };
    wantKvm("vm1.drv", 9e9);
    wantKvm("vm2.drv", 8e9);
    shard.dispatch(out);
    assert(out.size() == 2);
    auto const holder = [&](std::string_view drv) -> WorkerId { return shard.entry(*shard.findDrv(drv))->worker; };

    // Both kvm workers busy, plain free: the plain drv behind two stuck ones is placed.
    wantKvm("vm3.drv", 7e9);
    wantKvm("vm4.drv", 6e9);
    shard.want(1, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.size() == 3 && out[2].worker == plain);
    assert(shard.queued() == 2);

    // vm1's worker gives it back, so only the giver is free: vm1 avoids it while the other kvm worker exists, vm3 behind it takes the slot.
    auto const giver = holder("vm1.drv");
    shard.giveBack(lease(shard, giver, "vm1.drv"), GaveBack::drv);
    shard.dispatch(out);
    assert(out.size() == 4);
    assert(shard.entry(out[3].drv)->drvPath == "vm3.drv" && out[3].worker == giver);
    assert(giver == kvmA || giver == kvmB);
    assert(shard.queued() == 2);

    // Order within the set survives the early end of those passes.
    shard.done(lease(shard, holder("vm2.drv"), "vm2.drv"), {});
    shard.dispatch(out);
    assert(out.size() == 5 && shard.entry(out[4].drv)->drvPath == "vm1.drv");
}

// Feature names come from the network: a comma in one must not make its
// set look like another.
void testFeatureSetsWithCommas()
{
    Core shard;
    std::vector<Assign> out;
    hello(shard, "w", 1, {}, {"a", "b"});
    shard.want(1, {.drvPath = "odd.drv", .inputs = {}, .system = "x", .features = {"a,b"}, .cpHintMs = 9e9}, 0);
    shard.want(1, {.drvPath = "ok.drv", .inputs = {}, .system = "x", .features = {"a", "b"}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.size() == 1 && shard.entry(out[0].drv)->drvPath == "ok.drv");
}

// Stats of the testSystems fixture after its first dispatch.
void checkStats(Core & shard)
{
    auto sts = shard.stats();
    auto const stat = [&](const char * sys, const char * feats = "") -> Core::Stats { return sts[{.system = sys, .features = feats}]; };
    assert(stat("aarch64").slots == 2 && stat("aarch64").free == 1 && stat("aarch64").running == 1);
    assert(stat("x86_64").slots == 1 && stat("x86_64").free == 0 && stat("i686").slots == 0);
    assert(stat("aarch64").workers == 1 && stat("x86_64").workers == 1 && stat("i686").workers == 0);
    assert(stat("x86_64").queued + stat("i686").queued == 1 && stat("x86_64").running + stat("i686").running == 1);
    assert(stat("x86_64").unplaceable + stat("i686").unplaceable == 0);
    assert(stat("riscv").queued == 1 && stat("riscv").unplaceable == 1);
    // Required features are their own series.
    shard.want(1, {.drvPath = "e.drv", .inputs = {}, .system = "aarch64", .features = {"kvm", "big"}, .cpHintMs = 0}, 0);
    sts = shard.stats();
    assert(stat("aarch64", "big,kvm").queued == 1 && stat("aarch64", "big,kvm").unplaceable == 1);
    assert(stat("aarch64").queued == 0);
    shard.cancel(1, "e.drv");
}

// Wants for systems no worker offers are kept, but only for a few systems,
// and a system is forgotten once nothing wants it.
void testUnofferedSystems()
{
    Core shard;
    for (size_t idx = 0; idx < Core::maxUnofferedSystems; idx++) {
        auto const name = "sys" + std::to_string(idx);
        assert(shard.admitsSystem(name));
        shard.want(1, {.drvPath = name + ".drv", .inputs = {}, .system = name, .features = {}, .cpHintMs = 0}, 0);
    }
    assert(!shard.admitsSystem("one-too-many"));
    assert(shard.admitsSystem("sys0"));
    shard.cancel(1, "sys0.drv");
    assert(shard.admitsSystem("one-too-many"));
    assert(!shard.stats().contains({.system = "sys0", .features = ""}));
}

// A worker reporting a drv that was still queued takes it, and its
// followers must be told.
void testHelloAdoptsQueued()
{
    Core shard;
    std::vector<Core::Superseded> sup;
    shard.want(1, {.drvPath = "q.drv", .inputs = {}, .system = "x86_64", .features = {}, .cpHintMs = 0}, 0);
    auto const wkr = shard.hello(
        {.addr = "w", .systems = {"x86_64"}, .features = {}, .maxJobs = 1, .running = {{"q.drv", 7}}}, sup);
    assert(sup.size() == 1 && sup.at(0).loser == noWorker);
    assert(shard.entry(sup.at(0).drv)->worker == wkr && shard.entry(sup.at(0).drv)->assignId == 7);
}

// Followers of a queued entry hear when a capable worker comes or goes.
void testPlaceabilityFlips()
{
    Core shard;
    std::vector<Core::Superseded> sup;
    std::vector<DrvId> changed;
    auto const res = shard.want(1, {.drvPath = "k.drv", .inputs = {}, .system = "x86_64", .features = {"kvm"}, .cpHintMs = 0}, 0);
    shard.markUnplaceable(res.drv, true);
    shard.hello({.addr = "plain", .systems = {"x86_64"}, .features = {}, .maxJobs = 1, .running = {}}, sup);
    shard.placeabilityChanges(changed);
    assert(changed.empty());
    auto const kvm = shard.hello({.addr = "kvm", .systems = {"x86_64"}, .features = {"kvm"}, .maxJobs = 1, .running = {}}, sup);
    shard.placeabilityChanges(changed);
    assert(changed.size() == 1 && !shard.entry(res.drv)->unplaceable);
    changed.clear();
    shard.workerGone(kvm, 0);
    shard.placeabilityChanges(changed);
    assert(changed.size() == 1 && shard.entry(res.drv)->unplaceable);
}

// A given-back drv goes to another worker, or back to the same one if
// nobody else can run it.
void testGiveBack()
{
    Core shard;
    std::vector<Core::Superseded> sup;
    std::vector<Assign> out;
    auto const first = shard.hello({.addr = "a", .systems = {"x86_64"}, .features = {}, .maxJobs = 1, .running = {}}, sup);
    auto const res = shard.want(1, {.drvPath = "g.drv", .inputs = {}, .system = "x86_64", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.size() == 1 && out.at(0).worker == first);
    out.clear();
    shard.giveBack(lease(shard, first, "g.drv"), GaveBack::drv);
    shard.dispatch(out);
    assert(out.size() == 1 && out.at(0).worker == first); // sole worker
    out.clear();
    auto const second = shard.hello({.addr = "b", .systems = {"x86_64"}, .features = {}, .maxJobs = 1, .running = {}}, sup);
    shard.giveBack(lease(shard, first, "g.drv"), GaveBack::drv);
    shard.dispatch(out);
    assert(out.size() == 1 && out.at(0).worker == second);
    out.clear();
    shard.want(2, {.drvPath = "h.drv", .inputs = {}, .system = "x86_64", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.size() == 1 && out.at(0).worker == first);
    out.clear();
    // Another worker can run it, just not now: it waits rather than going back.
    shard.giveBack(lease(shard, second, "g.drv"), GaveBack::drv);
    shard.dispatch(out);
    assert(out.empty() && shard.entry(res.drv)->worker == noWorker);
}

// Every worker that gave a drv back is passed over, not just the last one.
void testGiveBackRemembersEveryGiver()
{
    Core shard;
    std::vector<Assign> out;
    auto const big = hello(shard, "big", 3);
    auto const mid = hello(shard, "mid", 2);
    auto const small = hello(shard, "small", 1);
    shard.want(1, {.drvPath = "g.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    for (auto const giver : {big, mid}) {
        shard.dispatch(out);
        assert(out.size() == 1 && out.at(0).worker == giver);
        out.clear();
        shard.giveBack(lease(shard, giver, "g.drv"), GaveBack::drv);
    }
    shard.dispatch(out);
    assert(out.size() == 1 && out.at(0).worker == small);
}

// A worker that keeps failing for a reason of its own gets no work for a
// while, longer each time, until it finishes a build.
void testFailingWorkerRests()
{
    constexpr double firstRest = 30e3;
    Core shard;
    std::vector<Assign> out;
    auto const sick = hello(shard, "sick", 1);
    shard.want(1, {.drvPath = "r.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    auto const fail = [&](double now) -> bool {
        shard.dispatch(out);
        assert(out.size() == 1);
        out.clear();
        shard.giveBack(lease(shard, sick, "r.drv"), GaveBack::drv);
        return shard.failed(sick, now).has_value();
    };
    assert(!fail(0) && !fail(0) && fail(0));
    assert(!shard.failed(sick, 0)); // one more from before the rest
    shard.dispatch(out);
    assert(out.empty() && shard.placeable(*shard.findDrv("r.drv")));
    assert(!shard.wake(firstRest - 1) && shard.wake(firstRest));

    assert(fail(firstRest));
    assert(!shard.wake(2 * firstRest) && shard.wake(3 * firstRest));

    shard.dispatch(out);
    assert(out.size() == 1);
    out.clear();
    shard.done(lease(shard, sick, "r.drv"), {});
    shard.want(1, {.drvPath = "r.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    assert(!fail(0));
}

// A worker serving two systems gives its slot to the more urgent drv.
void testCrossSystemPriority()
{
    for (auto const * urgent : {"x86_64", "i686"}) {
        Core shard;
        std::vector<Core::Superseded> sup;
        std::vector<Assign> out;
        shard.hello({.addr = "w", .systems = {"x86_64", "i686"}, .features = {}, .maxJobs = 1, .running = {}}, sup);
        for (auto const * system : {"x86_64", "i686"}) {
            auto const hint = std::string_view(system) == urgent ? 1000.0 : 0.0;
            shard.want(1, {.drvPath = std::string(system) + ".drv", .inputs = {}, .system = system, .features = {}, .cpHintMs = hint}, 0);
        }
        shard.dispatch(out);
        assert(out.size() == 1 && shard.entry(out.at(0).drv)->system == urgent);
    }
}

void testSystems()
{
    Core shard;
    std::vector<Assign> out;
    std::vector<Core::Superseded> sup;
    auto const arm = shard.hello({.addr = "arm", .systems = {"aarch64"}, .features = {}, .maxJobs = 2, .running = {}}, sup);
    auto const both = shard.hello({.addr = "both", .systems = {"x86_64", "i686"}, .features = {}, .maxJobs = 1, .running = {}}, sup);
    shard.want(1, {.drvPath = "a.drv", .inputs = {}, .system = "i686", .features = {}, .cpHintMs = 0}, 0);
    shard.want(1, {.drvPath = "b.drv", .inputs = {}, .system = "aarch64", .features = {}, .cpHintMs = 0}, 0);
    shard.want(1, {.drvPath = "c.drv", .inputs = {}, .system = "x86_64", .features = {}, .cpHintMs = 0}, 0);
    shard.want(1, {.drvPath = "d.drv", .inputs = {}, .system = "riscv", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    // both has one slot: a or c, not both. b goes to arm. d has nobody.
    assert(out.size() == 2);
    int onBoth = 0;
    for (auto const & asg : out) {
        const auto & ent = shard.entry(asg.drv);
        if (ent->drvPath == "b.drv") {
            assert(asg.worker == arm);
        } else {
            assert(asg.worker == both);
            onBoth++;
        }
    }
    assert(onBoth == 1);
    assert(!shard.placeable(shard.drvId("d.drv")));
    assert(shard.queued() == 2);
    checkStats(shard);
    // Slot on `both` frees: the other x86-ish drv goes there.
    shard.done(lease(shard, both, shard.entry(out[0].worker == both ? out[0].drv : out[1].drv)->drvPath), {});
    out.clear();
    shard.dispatch(out);
    assert(out.size() == 1 && out[0].worker == both);
}

// A worker with max_jobs 0 runs nothing and offers no features. A drv given
// back by the only other worker goes back there, and is unplaceable without it.
void testNoSlotsRunsNothing()
{
    Core shard;
    std::vector<Assign> out;
    auto const w0 = hello(shard, "w0", 1, {}, {"kvm"});
    hello(shard, "w1", 0, {}, {"f"});
    assert((shard.offeredFeatures("x") == std::vector<std::string>{"kvm"}));
    auto const res = shard.want(1, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    shard.giveBack(lease(shard, w0, "a.drv"), GaveBack::drv);
    shard.dispatch(out);
    assert(out.size() == 2 && out[1].worker == w0);
    shard.workerGone(w0, 0);
    Revokes revokes;
    shard.expire(Core::holdMs, revokes);
    assert(!shard.placeable(res.drv));
    std::vector<DrvId> changed;
    shard.placeabilityChanges(changed);
    assert(changed.size() == 1 && changed[0] == res.drv && shard.entry(res.drv)->unplaceable);
}

void testStaleDoneAndUnknown()
{
    Core shard;
    auto const w0 = hello(shard, "w0", 1);
    shard.done(lease(shard, w0, "never.drv"), {});
    shard.done(lease(shard, w0, "never.drv"), {});
    shard.workerGone(w0, 0);
    shard.workerGone(w0, 0);
    hello(shard, "w0", 1);
    hello(shard, "w0", 1); // duplicate hello
    assert(shard.workersUp() == 1);
    bool threw = false;
    try {
        hello(shard, "", 1);
    } catch (nix::Error &) {
        threw = true;
    }
    assert(threw);
}

// A build holds its worker's slot until its Done, followed or not: one known
// only from the worker's Hello after a scheduler restart, or one whose last
// client cancelled it.
void testRunningFollowsTheWorker()
{
    Core shard;
    auto const w0 = hello(shard, "w0", 1, {"orphan.drv"});
    auto const stat = [&] -> Core::Stats { return shard.stats()[{.system = "x", .features = ""}]; };
    assert(stat().slots == 1 && stat().free == 0 && stat().running == 1);
    shard.done(lease(shard, w0, "orphan.drv"), {});
    assert(stat().free == 1 && stat().running == 0);
    std::vector<Assign> out;
    shard.want(1, {.drvPath = "a.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.dispatch(out);
    assert(out.size() == 1 && shard.cancel(1, "a.drv") == w0);
    assert(stat().free == 0 && stat().running == 1);
}

// A client with a long queue does not keep a later one waiting behind it.
void testLeastServedClientFirst()
{
    Core shard;
    std::vector<Assign> out;
    auto const wid = hello(shard, "w", 2);
    for (auto const * name : {"big0.drv", "big1.drv", "big2.drv", "big3.drv"}) {
        shard.want(1, {.drvPath = name, .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    }
    shard.dispatch(out);
    assert(out.size() == 2);
    shard.want(2, {.drvPath = "small.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 1000);
    shard.done(lease(shard, wid, shard.entry(out[0].drv)->drvPath), {});
    shard.dispatch(out);
    assert(out.size() == 3 && shard.entry(out[2].drv)->drvPath == "small.drv");

    // A drv two clients wait for counts for both: clients 1 and 2 have one
    // placed each, so client 3 goes first.
    shard.want(1, {.drvPath = "small.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 1000);
    shard.want(2, {.drvPath = "more.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 1000);
    shard.want(3, {.drvPath = "late.drv", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 2000);
    shard.done(lease(shard, wid, shard.entry(out[1].drv)->drvPath), {});
    shard.dispatch(out);
    assert(out.size() == 4 && shard.entry(out[3].drv)->drvPath == "late.drv");
}

// The queue against a plain model of it, over random operations.
void testWaitQueueMatchesModel()
{
    struct Queued
    {
        double key = 0;
        std::set<ClientId> clients;
    };
    std::mt19937 rng(7); // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed): reproducible
    auto const upTo = [&](uint32_t max) -> uint32_t { return std::uniform_int_distribution<uint32_t>(0, max)(rng); };
    WaitQueue queue;
    std::map<ClientId, uint32_t> served;
    std::map<OwnerId, uint32_t> ownerServed;
    auto const shareOf = [&](ClientId client) -> Share {
        auto const owner = OwnerId{client % 3};
        return {.owner = owner, .ownerServed = ownerServed[owner], .served = served[client]};
    };
    std::map<DrvId, Queued> model;
    for (int step = 0; step < 20000; step++) {
        auto const drv = upTo(40);
        auto const client = ClientId{upTo(5)};
        switch (upTo(5)) {
        case 0:
        case 1: {
            std::set<ClientId> clients{client};
            if (upTo(3) == 0) {
                clients.insert(upTo(5));
            }
            auto const key = static_cast<double>(upTo(8));
            queue.set(drv, key, "", {clients.begin(), clients.end()}, shareOf);
            model[drv] = {.key = key, .clients = clients};
            break;
        }
        case 2:
        case 3:
            queue.erase(drv, "");
            model.erase(drv);
            break;
        case 4:
            served[client] = upTo(3);
            ownerServed[client % 3] = upTo(3);
            queue.serving(client, shareOf(client));
            break;
        default:
            queue.forget(client);
            for (auto & [id, entry] : model) {
                entry.clients.erase(client);
            }
        }
        // A client stands where its first drv does. An owner goes by its
        // clients' smallest key and sends its first client.
        std::map<OwnerId, std::tuple<uint32_t, double, ClientId, DrvId>> firstOf;
        std::map<OwnerId, double> keyOf;
        for (const auto & [id, entry] : model) {
            for (auto const who : entry.clients) {
                auto const rank = std::tuple(served[who], entry.key, who, id);
                auto const [iter, fresh] = firstOf.try_emplace(who % 3, rank);
                iter->second = std::min(iter->second, rank);
                auto const smallest = keyOf.try_emplace(who % 3, entry.key).first;
                smallest->second = std::min(smallest->second, entry.key);
            }
        }
        std::optional<std::tuple<uint32_t, double, OwnerId>> first;
        for (const auto & [owner, key] : keyOf) {
            auto const mine = std::tuple(ownerServed[owner], key, owner);
            if (!first || mine < *first) {
                first = mine;
            }
        }
        assert(queue.size() == model.size());
        assert(queue.top().has_value() == first.has_value());
        if (first) {
            assert(queue.topKey() == WaitQueue::Rank(std::get<0>(*first), std::get<1>(*first)));
            assert(queue.top() == std::get<3>(firstOf.at(std::get<2>(*first))));
        }
    }
}

// Three builds of one owner get together what one build of another gets.
void testOwnersShareTheirPlace()
{
    Core shard;
    std::vector<Assign> out;
    for (ClientId client = 1; client <= 3; client++) {
        shard.clientOwner(client, "ci");
    }
    shard.clientOwner(4, "dev");
    for (ClientId client = 1; client <= 4; client++) {
        for (auto const * name : {"a", "b", "c", "d"}) {
            shard.want(client, {.drvPath = std::to_string(client) + name, .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
        }
    }
    hello(shard, "w", 4);
    shard.dispatch(out);
    assert(out.size() == 4);
    assert(std::ranges::count_if(out, [](const Assign & asg) -> bool { return asg.clients == std::vector<ClientId>{4}; }) == 2);

    // The owner's count ends with its clients.
    for (ClientId client = 1; client <= 3; client++) {
        shard.clientGone(client, 0);
    }
    shard.clientOwner(5, "ci");
    shard.want(5, {.drvPath = "5a", .inputs = {}, .system = "x", .features = {}, .cpHintMs = 0}, 0);
    shard.done(lease(shard, 0, "4a"), {});
    out.clear();
    shard.dispatch(out);
    assert(out.size() == 1 && shard.entry(out[0].drv)->drvPath == "5a");
}

} // namespace
// NOLINTEND(*-magic-numbers, *-avoid-unchecked-container-access, bugprone-unchecked-optional-access, readability-identifier-length)

auto main() -> int
try {
    testLeastServedClientFirst();
    testWaitQueueMatchesModel();
    testOwnersShareTheirPlace();
    testHeapAgainstMap();
    testFreeIndex();
    testAssignAndDedup();
    testMostFreeAndLocality();
    testPriority();
    testWorkerGoneHolds();
    testHelloReconciles();
    testHelloSupersedes();
    testCancelAndClientGone();
    testRunningFollowsTheWorker();
    testDraining();
    testSetMaxJobs();
    testMachinesBoundAClass();
    testMachinesMoveBuildsAlong();
    testMachinesStatedAnew();
    testMachinesThatTakeNoBuilds();
    testMachinesShrinkUnderTheirBuilds();
    testABuildBeyondTheSlotsEnds();
    testMachinesCountAReportedBuild();
    testMachinesLoseASupersededBuild();
    testMachinesBeatLocality();
    testMachinesOnAGiveBack();
    testWorkersWithoutMachinesArePlacedAsBefore();
    testFeatures();
    testStuckFeatureSet();
    testFeatureSetsWithCommas();
    testSystems();
    testUnofferedSystems();
    testHelloAdoptsQueued();
    testGiveBack();
    testGiveBackRemembersEveryGiver();
    testFailingWorkerRests();
    testCrossSystemPriority();
    testPlaceabilityFlips();
    testNoSlotsRunsNothing();
    testStaleDoneAndUnknown();
    return 0;
} catch (std::exception & err) {
    std::cerr << err.what() << "\n";
    return 1;
}
