// A session's paths are GC roots while it lives, also across a restart, and
// stop being roots once it ended. Against a local store in a temporary
// directory, collected by Nix's own GC.

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <sys/stat.h> // NOLINT(misc-include-cleaner): which header has S_IRWXU differs per platform.

#include <nix/store/content-address.hh>
#include <nix/store/gc-store.hh>
#include <nix/store/globals.hh>
#include <nix/store/path.hh>
#include <nix/store/pathlocks.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-cast.hh>
#include <nix/store/store-open.hh>
#include <nix/util/error.hh>
#include <nix/util/file-content-address.hh>
#include <nix/util/file-descriptor.hh>
#include <nix/util/file-system.hh>
#include <nix/util/hash.hh>
#include <nix/util/ref.hh>
#include <nix/util/serialise.hh>
#include <nix/util/unix-domain-socket.hh>

#include "idle.hh"
#include "session-roots.hh"

namespace {

using nixgrpc::SessionRoots;
constexpr auto ttl = SessionRoots::defaultTtl;

struct Fixture
{
    std::filesystem::path dir;
    std::string uri;
    nix::ref<nix::Store> store;

    [[nodiscard]] auto gcSocket() const -> std::filesystem::path
    {
        return dir / "root" / "nix" / "var" / "nix" / "gc-socket" / "socket";
    }

    // A store per call: the temp roots of `add` end with it.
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

void aHeldPathSurvivesTheGc(const Fixture & fixture)
{
    auto const held = fixture.add("held");
    auto const unheld = fixture.add("unheld");
    SessionRoots roots(fixture.open(), fixture.dir / "held");
    roots.hold("session", {held});
    fixture.collect();
    assert(fixture.kept(held));
    assert(!fixture.kept(unheld));
}

// Plays a GC that has already read its roots: it holds the GC lock and takes
// new roots on its socket, as nix's collectGarbage does. The store is a chroot
// one (?root=): that socket is in its own state directory, which the sandbox
// policy names too, not in NIX_STATE_DIR's.
void aRunningGcIsToldOfAHeldPath(const Fixture & fixture)
{
    auto const path = fixture.add("running");
    auto const state = fixture.dir / "root" / "nix" / "var" / "nix";
    assert(SessionRoots::gcSocketOf(fixture.uri) == state / "gc-socket" / "socket");
    auto const gcLock = nix::openLockFile(state / "gc.lock", true);
    bool const running = nix::lockFile(gcLock.get(), nix::ltWrite, false);
    assert(running);
    auto const socket = state / "gc-socket" / "socket";
    std::filesystem::create_directories(socket.parent_path());
    std::filesystem::remove(socket);
    // NOLINTNEXTLINE(misc-include-cleaner)
    auto server = nix::createUnixDomainSocket(socket, S_IRWXU);
    std::string told;
    std::thread collector([&told, listener = server.get()] -> void {
        nix::AutoCloseFD const client(::accept(listener, nullptr, nullptr));
        if (!client) {
            return;
        }
        nix::FdSource source(client.get());
        try {
            told = source.readLine();
            nix::writeFull(client.get(), "1");
        } catch (const nix::Error &) {
            return;
        }
    });
    SessionRoots roots(fixture.open(), fixture.dir / "running");
    roots.hold("session", {path});
    // Linux wakes the accept on shutdown, macOS on close.
    ::shutdown(server.get(), SHUT_RDWR);
    server.close();
    collector.join();
    std::filesystem::remove(socket);
    assert(told == fixture.store->printStorePath(path));
}

void anExpiredOrEvictedSessionsPathsAreCollected(const Fixture & fixture)
{
    auto const now = SessionRoots::Clock::now();
    auto const expired = fixture.add("expired");
    auto const evicted = fixture.add("evicted");
    auto const live = fixture.add("live");
    SessionRoots roots(fixture.open(), fixture.dir / "ended", ttl, 1, now);
    roots.hold("expired", {expired}, now);
    auto const ended = roots.expire(now + ttl);
    assert(ended == 1);
    roots.hold("evicted", {evicted}, now + ttl);
    roots.hold("live", {live}, now + ttl);
    fixture.collect();
    assert(!fixture.kept(expired));
    assert(!fixture.kept(evicted));
    assert(fixture.kept(live));
}

void aRestartKeepsLiveSessionsAndEndsExpiredOnes(const Fixture & fixture)
{
    auto const live = fixture.add("restart-live");
    auto const expired = fixture.add("restart-expired");
    auto const dir = fixture.dir / "restart";
    {
        SessionRoots first(fixture.open(), dir);
        first.hold("expired", {expired});
    }
    for (const auto & entry : std::filesystem::directory_iterator(dir)) {
        std::filesystem::last_write_time(entry.path(), SessionRoots::WallClock::now() - ttl);
    }
    {
        SessionRoots second(fixture.open(), dir);
        second.hold("live", {live});
    }
    SessionRoots third(fixture.open(), dir);
    fixture.collect();
    assert(fixture.kept(live));
    assert(!fixture.kept(expired));
    assert(third.size() == 1);
}

// A session directory whose files cannot be removed neither throws nor stops
// the others from expiring, and its roots end with it: it is moved out of the
// way first, under the lock, and its files are removed outside it. Root could
// remove them anyway.
void anUnremovableSessionDoesNotStopExpiry(const Fixture & fixture)
{
    if (::geteuid() == 0) {
        return;
    }
    auto const now = SessionRoots::Clock::now();
    auto const stuck = fixture.add("stuck");
    auto const ended = fixture.add("ended");
    auto const dir = fixture.dir / "stuck";
    SessionRoots roots(fixture.open(), dir, ttl, SessionRoots::defaultCap, now);
    roots.hold("stuck", {stuck}, now);
    roots.hold("ended", {ended}, now);
    auto const locked = dir / nix::hashString(nix::HashAlgorithm::SHA256, "stuck").to_string(nix::HashFormat::Nix32, false);
    std::filesystem::permissions(locked, std::filesystem::perms::owner_write, std::filesystem::perm_options::remove);
    bool threw = false;
    size_t count = 0;
    try {
        count = roots.expire(now + ttl);
    } catch (const std::filesystem::filesystem_error &) {
        threw = true;
    }
    assert(!threw);
    assert(count == 2);
    // Moved out of the way, so its roots ended; its files stay.
    std::vector<std::filesystem::path> left;
    for (const auto & entry : std::filesystem::directory_iterator(dir)) {
        left.push_back(entry.path());
    }
    assert(left.size() == 1 && left.front().filename().string().starts_with('.'));
    fixture.collect();
    assert(!fixture.kept(stuck));
    assert(!fixture.kept(ended));
    // The next start removes them.
    std::filesystem::permissions(left.front(), std::filesystem::perms::owner_write, std::filesystem::perm_options::add);
    SessionRoots const next(fixture.open(), dir);
    assert(std::filesystem::is_empty(dir));
}

// A daemon with a live session does not idle out: only it expires the roots.
void aLiveSessionKeepsTheDaemonUp(const Fixture & fixture)
{
    auto const now = SessionRoots::Clock::now();
    auto const none = std::chrono::seconds(0);
    nixgrpc::IdleTracker const idle;
    SessionRoots roots(fixture.open(), fixture.dir / "idle", ttl, SessionRoots::defaultCap, now);
    assert(nixgrpc::idleExit(idle, roots.size(), none));
    roots.hold("session", {fixture.add("idle")}, now);
    assert(!nixgrpc::idleExit(idle, roots.size(), none));
    roots.expire(now + ttl);
    assert(nixgrpc::idleExit(idle, roots.size(), none));
}

// A writer's query that found nothing present opens no session, which would
// keep the daemon up and take a place under the cap until it expired.
void aHoldWithoutPathsOpensNoSession(const Fixture & fixture)
{
    SessionRoots roots(fixture.open(), fixture.dir / "pathless");
    roots.hold("session", {});
    assert(roots.size() == 0);
}

// The cap holds from the start: what an earlier run left beyond it goes,
// least recently used first.
void aRestartEvictsDownToTheCap(const Fixture & fixture)
{
    constexpr int sessions = 4; // the cap, 2, plus 2
    auto const dir = fixture.dir / "cap";
    std::vector<nix::StorePath> paths;
    {
        SessionRoots first(fixture.open(), dir);
        for (int i = 0; i < sessions; ++i) {
            auto const session = "cap-" + std::to_string(i);
            paths.push_back(fixture.add(session));
            first.hold(session, {paths.back()});
            auto const name =
                nix::hashString(nix::HashAlgorithm::SHA256, session).to_string(nix::HashFormat::Nix32, false);
            std::filesystem::last_write_time(
                dir / name, SessionRoots::WallClock::now() - std::chrono::minutes(sessions - i));
        }
    }
    SessionRoots after(fixture.open(), dir, ttl, 2);
    assert(after.size() == 2);
    fixture.collect();
    assert(!fixture.kept(paths.at(0)));
    assert(!fixture.kept(paths.at(1)));
    assert(fixture.kept(paths.at(2)));
    assert(fixture.kept(paths.at(3)));
}

// Without a writable state directory the daemon still starts: a hold fails
// until the directory can be made, then holds. Root could write anyway.
void aMissingStateDirectoryFailsOnlyHolds(const Fixture & fixture)
{
    if (::geteuid() == 0) {
        return;
    }
    auto const path = fixture.add("unwritable");
    auto const parent = fixture.dir / "unwritable";
    std::filesystem::create_directory(parent);
    std::filesystem::permissions(parent, std::filesystem::perms::owner_write, std::filesystem::perm_options::remove);
    SessionRoots roots(fixture.open(), parent / "sessions");
    bool threw = false;
    try {
        roots.hold("session", {path});
    } catch (const std::filesystem::filesystem_error &) {
        threw = true;
    }
    std::filesystem::permissions(parent, std::filesystem::perms::owner_write, std::filesystem::perm_options::add);
    assert(threw);
    roots.hold("session", {path});
    fixture.collect();
    assert(fixture.kept(path));
}

// A session whose hold is under way is neither evicted nor expired: the hold
// is about to say its paths are roots. Here the hold waits for a running GC's
// answer, its link made and registered, while a new session comes in at the
// cap (1) and expiry runs past the TTL. The new session comes in over the
// cap, and the next new one evicts back down to it.
void aSessionWhoseHoldIsUnderWayStays(const Fixture & fixture)
{
    auto const path = fixture.add("under-way");
    auto const now = SessionRoots::Clock::now();
    auto const socket = fixture.gcSocket();
    std::filesystem::create_directories(socket.parent_path());
    std::filesystem::remove(socket);
    // NOLINTNEXTLINE(misc-include-cleaner)
    auto server = nix::createUnixDomainSocket(socket, S_IRWXU);
    SessionRoots roots(fixture.open(), fixture.dir / "under-way", ttl, 1, now);
    std::thread holder([&] -> void { roots.hold("under-way", {path}, now); });
    nix::AutoCloseFD const told(::accept(server.get(), nullptr, nullptr));
    assert(told);
    nix::FdSource source(told.get());
    static_cast<void>(source.readLine());
    // Every later hold is answered at once.
    std::thread collector([listener = server.get()] -> void {
        for (;;) {
            nix::AutoCloseFD const client(::accept(listener, nullptr, nullptr));
            if (!client) {
                return;
            }
            nix::FdSource lines(client.get());
            try {
                for (;;) {
                    static_cast<void>(lines.readLine());
                    nix::writeFull(client.get(), "1");
                }
            } catch (const nix::Error &) {
                continue;
            }
        }
    });
    roots.hold("other", {fixture.add("under-way-other")}, now + (ttl / 2));
    auto const over = roots.size();
    auto const ended = roots.expire(now + ttl);
    nix::writeFull(told.get(), "1");
    holder.join();
    ::shutdown(server.get(), SHUT_RDWR);
    server.close();
    collector.join();
    std::filesystem::remove(socket);
    fixture.collect();
    assert(fixture.kept(path));
    assert(over == 2 && ended == 0);
    roots.hold("next", {fixture.add("under-way-next")}, now + ttl);
    assert(roots.size() == 1);
}

// Holding what a session holds already makes no file: on a disk without
// free inodes, it still succeeds. Nix registers an indirect root by a new
// symlink renamed over the old, so a registration made again shows as a new
// inode of its gcroots/auto entry.
void aRepeatedHoldMakesNoNewFile(const Fixture & fixture)
{
    auto const path = fixture.add("repeated");
    auto const dir = fixture.dir / "repeated";
    SessionRoots roots(fixture.open(), dir);
    roots.hold("repeated", {path});
    auto const autoDir = fixture.dir / "root" / "nix" / "var" / "nix" / "gcroots" / "auto";
    auto const session = dir / nix::hashString(nix::HashAlgorithm::SHA256, "repeated").to_string(nix::HashFormat::Nix32, false);
    auto const files = [&] -> std::vector<std::pair<std::string, ino_t>> {
        std::vector<std::pair<std::string, ino_t>> found;
        for (const auto & where : {autoDir, session}) {
            for (const auto & entry : std::filesystem::directory_iterator(where)) {
                struct stat info{};
                int const status = ::lstat(entry.path().c_str(), &info);
                assert(status == 0);
                found.emplace_back(entry.path().string(), info.st_ino);
            }
        }
        std::ranges::sort(found);
        return found;
    };
    auto const before = files();
    roots.hold("repeated", {path});
    assert(files() == before);
}

// A dangling symlink where a session's directory would be does not stop
// startup: it goes, as an expired session does.
void aDanglingSessionLinkGoes(const Fixture & fixture)
{
    auto const dir = fixture.dir / "dangling";
    std::filesystem::create_directories(dir);
    auto const link = dir / "dangling";
    std::filesystem::create_symlink(dir / "nowhere", link);
    bool threw = false;
    try {
        SessionRoots const roots(fixture.open(), dir);
    } catch (const std::filesystem::filesystem_error &) {
        threw = true;
    }
    assert(!threw);
    assert(!std::filesystem::is_symlink(link));
}

// A first hold that fails before its session has a directory (here a file is
// in the way) opens no session.
void aFailedFirstHoldOpensNoSession(const Fixture & fixture)
{
    auto const dir = fixture.dir / "failed-first";
    SessionRoots roots(fixture.open(), dir);
    auto const name = nix::hashString(nix::HashAlgorithm::SHA256, "session").to_string(nix::HashFormat::Nix32, false);
    std::ofstream{dir / name}.put('x');
    bool threw = false;
    try {
        roots.hold("session", {fixture.add("failed-first")});
    } catch (const std::exception &) {
        threw = true;
    }
    assert(threw);
    assert(roots.size() == 0);
}

// An ended session's directory is moved to a name of this pid; one an earlier
// run with the same pid left there is passed over, and the session still ends.
void aMovedAwayNameInUseIsPassedOver(const Fixture & fixture)
{
    auto const now = SessionRoots::Clock::now();
    auto const path = fixture.add("reused-pid");
    auto const dir = fixture.dir / "reused-pid";
    SessionRoots roots(fixture.open(), dir, ttl, SessionRoots::defaultCap, now);
    roots.hold("session", {path}, now);
    auto const name = nix::hashString(nix::HashAlgorithm::SHA256, "session").to_string(nix::HashFormat::Nix32, false);
    std::filesystem::create_directories(dir / ("." + name + "." + std::to_string(::getpid()) + ".0") / "left");
    assert(roots.expire(now + ttl) == 1);
    assert(!std::filesystem::exists(dir / name));
    fixture.collect();
    assert(!fixture.kept(path));
}

// However often the daemon restarts, a session ends one ttl after its last hold.
void aSessionsAgeSurvivesRestarts(const Fixture & fixture)
{
    auto const path = fixture.add("restarts");
    auto const dir = fixture.dir / "restarts";
    auto const wall = SessionRoots::WallClock::now();
    {
        SessionRoots first(fixture.open(), dir);
        first.hold("session", {path});
    }
    for (auto const later : {ttl / 3, 2 * ttl / 3}) {
        SessionRoots const next(fixture.open(), dir, ttl, SessionRoots::defaultCap, SessionRoots::Clock::now(), wall + later);
        fixture.collect();
        assert(fixture.kept(path));
    }
    auto const now = SessionRoots::Clock::now();
    SessionRoots last(fixture.open(), dir, ttl, SessionRoots::defaultCap, now, wall + (2 * ttl / 3));
    auto const ended = last.expire(now + (ttl / 3) + std::chrono::seconds(1));
    assert(ended == 1);
    fixture.collect();
    assert(!fixture.kept(path));
}

auto run() -> int
{
    nix::initLibStore();
    std::filesystem::path const dir = nix::createTempDir(std::filesystem::temp_directory_path(), "session-roots-test");
    nix::AutoDelete const cleanup(dir);
    auto const uri = "local?root=" + (dir / "root").string();
    Fixture const fixture{.dir = dir, .uri = uri, .store = nix::openStore(uri)};
    aHeldPathSurvivesTheGc(fixture);
    aRunningGcIsToldOfAHeldPath(fixture);
    anExpiredOrEvictedSessionsPathsAreCollected(fixture);
    aSessionsAgeSurvivesRestarts(fixture);
    aRestartKeepsLiveSessionsAndEndsExpiredOnes(fixture);
    aRestartEvictsDownToTheCap(fixture);
    anUnremovableSessionDoesNotStopExpiry(fixture);
    aLiveSessionKeepsTheDaemonUp(fixture);
    aHoldWithoutPathsOpensNoSession(fixture);
    aSessionWhoseHoldIsUnderWayStays(fixture);
    aMissingStateDirectoryFailsOnlyHolds(fixture);
    aRepeatedHoldMakesNoNewFile(fixture);
    aMovedAwayNameInUseIsPassedOver(fixture);
    aFailedFirstHoldOpensNoSession(fixture);
    aDanglingSessionLinkGoes(fixture);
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
