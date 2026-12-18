#include <cassert>
#include <chrono>
#include <cstddef>
#include <string_view>
#include <utility>

#include <nix/store/globals.hh>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-open.hh>
#include <nix/util/ref.hh>

#include "session-roots.hh"

using nixgrpc::SessionRoots;
using Hold = SessionRoots::Hold;

namespace {

// A worker that keeps two sessions. Each hold is a second after the one
// before it.
struct Worker
{
    size_t opened = 0;
    bool gone = false; // the next connection has no nix-daemon behind it
    SessionRoots::Clock::time_point now = SessionRoots::Clock::now();
    SessionRoots roots{[this] -> nix::ref<nix::Store> { return open(); }, SessionRoots::defaultTtl, 2};

    auto open() -> nix::ref<nix::Store>
    {
        ++opened;
        // A store without a garbage collector: its temp roots are no-ops.
        return nix::openStore(std::exchange(gone, false) ? "unix:///dev/null/gone" : "dummy://");
    }

    void hold(std::string_view session, Hold why)
    {
        now += std::chrono::seconds(1);
        roots.hold(session, {nix::StorePath("00000000000000000000000000000000-x")}, why, now);
    }

    // Holding a session that is still held opens no connection.
    auto stillHolds(std::string_view session) -> bool
    {
        auto const before = opened;
        hold(session, Hold::queried);
        return opened == before;
    }
};

void aHoldWithoutPathsOpensNoSession()
{
    Worker worker;
    // A query that found nothing present.
    worker.roots.hold("session", {}, Hold::queried);
    assert(worker.roots.size() == 0);
    worker.hold("session", Hold::queried);
    assert(worker.roots.size() == 1);
}

void askersLeaveAKeeper()
{
    Worker worker;
    // A client's plan asks, then it uploads.
    worker.hold("build", Hold::queried);
    worker.hold("build", Hold::kept);
    worker.hold("ask-1", Hold::queried);
    worker.hold("ask-2", Hold::queried);
    assert(worker.stillHolds("build"));
}

void theLeastRecentlyUsedKeeperGoes()
{
    Worker worker;
    worker.hold("upload", Hold::kept);
    worker.hold("build", Hold::kept);
    worker.hold("other", Hold::kept);
    assert(worker.stillHolds("build"));
}

void aLaterQueryLeavesAKeeperOne()
{
    Worker worker;
    worker.hold("build", Hold::kept);
    worker.hold("build", Hold::queried);
    worker.hold("ask-1", Hold::queried);
    worker.hold("ask-2", Hold::queried);
    assert(worker.stillHolds("build"));
}

void aReopenedSessionIsWhatItsHoldSays()
{
    Worker worker;
    worker.gone = true;
    worker.hold("build", Hold::kept);
    worker.gone = true;
    worker.hold("ask-1", Hold::queried);
    worker.hold("ask-2", Hold::queried);
    assert(worker.stillHolds("build"));
}

} // namespace

auto main() -> int
try {
    nix::initLibStore();
    aHoldWithoutPathsOpensNoSession();
    askersLeaveAKeeper();
    theLeastRecentlyUsedKeeperGoes();
    aLaterQueryLeavesAKeeperOne();
    aReopenedSessionIsWhatItsHoldSays();
    return 0;
} catch (...) {
    return 1;
}
