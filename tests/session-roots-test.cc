// A session's paths are GC roots while it lives, also once the daemon's
// connection is gone, and stop being roots once it ended. Against a local
// store in a temporary directory, collected by Nix's own GC.

#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <string>
#include <string_view>

#include <nix/store/content-address.hh>
#include <nix/store/gc-store.hh>
#include <nix/store/globals.hh>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-cast.hh>
#include <nix/store/store-open.hh>
#include <nix/util/file-content-address.hh>
#include <nix/util/file-system.hh>
#include <nix/util/ref.hh>
#include <nix/util/serialise.hh>

#include "session-roots.hh"

namespace {

using nixgrpc::SessionRoots;
constexpr auto ttl = SessionRoots::defaultTtl;

struct Fixture
{
    std::filesystem::path dir;
    std::string uri;
    nix::ref<nix::Store> store;

    // A store per call: its temp roots end with it.
    [[nodiscard]] auto open() const -> SessionRoots::Open
    {
        return [uri = uri] -> nix::ref<nix::Store> { return nix::openStore(uri); };
    }

    [[nodiscard]] auto add(std::string_view name) const -> nix::StorePath
    {
        nix::StringSource text(name);
        return open()()->addToStoreFromDump(
            text, name, nix::FileSerialisationMethod::Flat, nix::ContentAddressMethod::Raw::Text);
    }

    void collect() const
    {
        nix::GCResults results;
        nix::require<nix::GcStore>(*store).collectGarbage(nix::GCOptions{}, results);
    }

    [[nodiscard]] auto kept(const nix::StorePath & path) const -> bool { return store->isValidPath(path); }
};

// A held path is a root while its session lives, also once the connection
// the hold used is closed (as after a restart), and not once the session
// ended: here at the next start, past the session's ttl.
void aHeldPathIsARootUntilItsSessionEnds(const Fixture & fixture)
{
    auto const held = fixture.add("held");
    auto const unheld = fixture.add("unheld");
    {
        SessionRoots roots(fixture.open(), fixture.dir);
        roots.hold("session", {held});
    }
    fixture.collect();
    assert(fixture.kept(held));
    assert(!fixture.kept(unheld));
    SessionRoots const next(
        fixture.open(), fixture.dir, ttl, SessionRoots::defaultCap, SessionRoots::Clock::now(),
        SessionRoots::WallClock::now() + ttl);
    fixture.collect();
    assert(!fixture.kept(held));
}

// Another process's start does not remove a session a live process holds,
// even past its ttl by its own clock (two daemons on one store).
void aLiveProcessKeepsItsSession(const Fixture & fixture)
{
    auto const held = fixture.add("live");
    {
        SessionRoots first(fixture.open(), fixture.dir);
        first.hold("live", {held});
    }
    // Holds it again: its link is there, so no temp root keeps it now.
    SessionRoots live(fixture.open(), fixture.dir);
    live.hold("live", {held});
    SessionRoots const other(
        fixture.open(), fixture.dir, ttl, SessionRoots::defaultCap, SessionRoots::Clock::now(),
        SessionRoots::WallClock::now() + ttl);
    fixture.collect();
    assert(fixture.kept(held));
}

auto run() -> int
{
    nix::initLibStore();
    std::filesystem::path const dir = nix::createTempDir(std::filesystem::temp_directory_path(), "session-roots-test");
    nix::AutoDelete const cleanup(dir);
    auto const uri = "local?root=" + (dir / "root").string();
    // As a deployment makes it.
    auto const sessions = dir / "root" / "nix" / "var" / "nix" / "gcroots" / "nix-grpc-daemon";
    std::filesystem::create_directories(sessions);
    Fixture const fixture{.dir = sessions, .uri = uri, .store = nix::openStore(uri)};
    aHeldPathIsARootUntilItsSessionEnds(fixture);
    aLiveProcessKeepsItsSession(fixture);
    return EXIT_SUCCESS;
}

} // namespace

auto main() -> int
{
    try {
        return run();
    } catch (const std::exception & err) {
        static_cast<void>(std::fputs(err.what(), stderr));
        return EXIT_FAILURE;
    } catch (...) {
        return EXIT_FAILURE;
    }
}
