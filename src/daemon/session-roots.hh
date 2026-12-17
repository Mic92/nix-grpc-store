#pragma once
// GC roots per client session (x-nix-session), kept until `ttl` after the
// session's last hold. A held path is a symlink in the session's directory
// that the nix-daemon knows as an indirect root, so no connection stays open
// per session and a restart keeps the roots. The directory's mtime is the
// last hold, so a session's age survives restarts too.

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <iterator>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>
#include <nix/store/indirect-root-store.hh>
#include <nix/store/local-fs-store.hh>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-open.hh>
#include <nix/store/store-reference.hh>
#include <nix/util/error.hh> // NOLINT(misc-include-cleaner): which header has SysError differs per Nix version.
#include <nix/util/file-descriptor.hh>
#include <nix/util/hash.hh>
#include <nix/util/logging.hh>
#include <nix/util/ref.hh>
#include <nix/util/serialise.hh>
#include <nix/util/unix-domain-socket.hh>

#include "logfmt.hh"

namespace nixgrpc {

class SessionRoots
{
public:
    using Clock = std::chrono::steady_clock;
    using WallClock = std::chrono::file_clock;
    // The store to register roots with: the shared pool.
    using Open = std::function<nix::ref<nix::Store>()>;

    static constexpr std::chrono::seconds defaultTtl{3600};
    static constexpr size_t defaultCap = 256;

    // Where the GC of a store with this config takes new roots while it runs:
    // in its state directory, which a chroot store (?root=) has of its own.
    static auto gcSocketOf(const nix::LocalFSStoreConfig & config) -> std::filesystem::path
    {
        return std::filesystem::path(config.stateDir.get()) / "gc-socket" / "socket";
    }

    // The same for the store `uri` names, unopened; none for a store elsewhere.
    static auto gcSocketOf(const std::string & uri) -> std::optional<std::filesystem::path>
    {
        auto const config = nix::resolveStoreConfig(nix::StoreReference::parse(uri));
        if (auto const * const local = dynamic_cast<const nix::LocalFSStoreConfig *>(&*config)) {
            return gcSocketOf(*local);
        }
        return std::nullopt;
    }

    // `dir` as the nix-daemon spells a link in it: it registers the absPath
    // of a link (nix daemon.cc AddIndirectRoot), without '//', '.' or '..',
    // and the entry's name is that string's hash.
    static auto normalOf(const std::filesystem::path & dir) -> std::filesystem::path
    {
        auto normal = std::filesystem::absolute(dir).lexically_normal();
        return normal.has_filename() ? normal : normal.parent_path();
    }

    // Takes over the sessions an earlier run left in `dir`, at the age their
    // directory's mtime gives, ends those past `ttl` and evicts the least
    // recently used down to `cap`. A wall clock that went
    // back counts as no time passed; one that jumped ahead while we were down
    // ends sessions early.
    // NOLINTBEGIN(bugprone-easily-swappable-parameters): named at every call.
    SessionRoots(
        Open open,
        const std::filesystem::path & dir,
        std::chrono::seconds ttl = defaultTtl,
        size_t cap = defaultCap,
        Clock::time_point now = Clock::now(),
        WallClock::time_point wallNow = WallClock::now())
        // NOLINTEND(bugprone-easily-swappable-parameters)
        : open_(std::move(open))
        , dir_(normalOf(dir))
        , ttl_(ttl)
        , cap_(cap)
    {
        // A daemon that holds nothing (a scheduler, a read-only proxy) needs
        // no writable `dir`: a hold makes it, and fails while it cannot.
        std::error_code made;
        std::filesystem::create_directories(dir_, made);
        if (made) {
            nix::warn("cannot make '%s' (%s): holding session roots fails until it can", dir_.string(), made.message());
        }
        try {
            if (dynamic_cast<nix::IndirectRootStore *>(open_().get_ptr().get()) == nullptr) {
                nix::warn("the store takes no indirect roots (not on this machine?): sessions will hold no paths");
            }
        } catch (nix::Error & err) {
            // It fails its first call too; that is where it matters.
            nix::warn("cannot open the store to check it: %s", err.what());
        }
        {
            absl::MutexLock const lock(mutex_);
            std::error_code missing;
            for (const auto & entry : std::filesystem::directory_iterator(dir_, missing)) {
                auto name = entry.path().filename().string();
                // Moved away (remove()) by a run that ended before removing it.
                if (name.starts_with('.')) {
                    doomed_.push_back(entry.path());
                    continue;
                }
                // Gone or unreadable (a dangling symlink): expired.
                std::error_code error;
                auto const mtime = std::filesystem::last_write_time(entry.path(), error);
                auto const age = error ? WallClock::duration(ttl_)
                                       : std::clamp<WallClock::duration>(wallNow - mtime, {}, ttl_);
                held_.emplace(std::move(name), Held{.last = now - std::chrono::duration_cast<Clock::duration>(age)});
            }
            expireLocked(now);
            while (held_.size() > cap_) {
                if (!evictOldest()) {
                    break;
                }
            }
        }
        removeDoomed();
    }

    // Returns once every path is a root, for a GC that starts later and for one
    // that is running, on a store of this machine. Not for a GC that deleted a
    // path before this hold, between the caller's validity check and the hold.
    // Also refreshes the session. No-op without a session or without paths: a
    // writer's query that found nothing present opens no session.
    void hold(std::string_view session, const std::vector<nix::StorePath> & paths, Clock::time_point now = Clock::now())
    {
        if (session.empty() || paths.empty()) {
            return;
        }
        // Client-chosen, so not a file name as it is.
        auto const name = nix::hashString(nix::HashAlgorithm::SHA256, session).to_string(nix::HashFormat::Nix32, false);
        std::shared_ptr<nix::Store> const store = open_().get_ptr();
        // A store elsewhere (ssh-ng) cannot see our links: nothing is held there.
        auto * const roots = dynamic_cast<nix::IndirectRootStore *>(store.get());
        std::vector<std::filesystem::path> links;
        {
            absl::MutexLock const lock(mutex_);
            // Before the session is added: one whose directory cannot be made
            // holds nothing, and would take a place under the cap and keep
            // the daemon up until it expired.
            auto const dir = dir_ / name;
            std::filesystem::create_directories(dir);
            auto found = held_.find(name);
            if (found == held_.end()) {
                // A session whose hold is under way is not evicted
                // (evictOldest): with only such sessions left, this one comes
                // in over the cap, and the next new session evicts back down.
                while (held_.size() >= cap_) {
                    if (!evictOldest()) {
                        logLine(
                            LogLevel::info,
                            {{"event", "sessions_over_cap"}, {"sessions", std::to_string(held_.size() + 1)}});
                        break;
                    }
                }
                found = held_.emplace(name, Held{.last = now}).first;
            }
            found->second.last = now;
            for (const auto & path : paths) {
                auto link = dir / path.to_string();
                if (!std::filesystem::is_symlink(link)) {
                    std::filesystem::create_symlink(store->printStorePath(path), link);
                }
                links.push_back(std::move(link));
            }
            std::filesystem::last_write_time(dir, WallClock::now());
            if (roots != nullptr) {
                ++found->second.holding;
            }
        }
        if (roots == nullptr) {
            removeDoomed();
            return;
        }
        auto const done = [&] -> void {
            absl::MutexLock const lock(mutex_);
            if (auto const found = held_.find(name); found != held_.end()) {
                --found->second.holding;
            }
        };
        try {
            // In the try: the count above is undone however this ends.
            removeDoomed();
            // Unless registered already: each registration makes a new symlink
            // and renames it over the old (nix indirect-root-store.cc makeSymlink),
            // so it needs a free inode even then. A link whose registration
            // failed, or whose entry names another link, is registered again.
            // The nix-daemon's GC drops the registration once the link is gone.
            for (const auto & link : links) {
                if (!registered(link, *roots)) {
                    registerLink(link, *roots);
                }
            }
            tellRunningGc(paths, *roots);
        } catch (...) {
            done();
            throw;
        }
        done();
    }

    // A running GC read the indirect roots when it started (nix 7dc6d7f2
    // gc.cc:544-551, "the set of permanent roots cannot increase now"), but
    // keeps every root sent to its socket for the whole run (:505). We speak
    // its clients' protocol (:131-140: a line per path, '1' back) without
    // their probe of the GC lock (:103-107), which we cannot open: gc.lock is
    // root's, mode 0600 (pathlocks.cc:20). The probe is not needed: a GC takes
    // its lock (:410), binds this socket (:420) and only then reads the roots
    // (:544-551), and hold() registers the indirect roots before connecting.
    // So a GC whose socket is missing or refuses us has not read the roots
    // yet and will see ours. A socket left by a crashed GC refuses the
    // connection too (ECONNREFUSED) and counts as no GC; the next GC unlinks
    // it before binding (unix-domain-socket.cc:186). A GC that hangs up is
    // done. A GC that starts and finishes before this hold can still collect
    // the path; that race is older than this code.
    static void tellRunningGc(const std::vector<nix::StorePath> & paths, const nix::LocalFSStore & store)
    {
        sockaddr_un addr{};
        addr.sun_family = AF_UNIX;
        auto const socket = gcSocketOf(store.config).string();
        if (socket.size() >= sizeof(addr.sun_path)) {
            throw nix::Error("GC socket path '%s' is too long", socket);
        }
        std::ranges::copy(socket, std::begin(addr.sun_path));
        nix::AutoCloseFD const conn = nix::createUnixDomainSocket();
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
        if (::connect(conn.get(), reinterpret_cast<const sockaddr *>(&addr), sizeof(addr)) != 0) {
            if (errno == ENOENT || errno == ECONNREFUSED) {
                return; // no GC running
            }
            throw nix::SysError("connecting to the GC at '%s'", socket);
        }
        try {
            for (const auto & path : paths) {
                nix::writeFull(conn.get(), store.printStorePath(path) + "\n", false);
                std::array<char, 1> ack{};
                nix::readFull(conn.get(), ack.data(), ack.size());
            }
        } catch (nix::EndOfFile &) {
            return; // the GC ended
        } catch (nix::SysError & err) {
            if (err.errNo != EPIPE && err.errNo != ECONNRESET) {
                throw;
            }
        }
    }

    auto expire(Clock::time_point now = Clock::now()) -> size_t
    {
        size_t ended = 0;
        {
            absl::MutexLock const lock(mutex_);
            ended = expireLocked(now);
        }
        removeDoomed();
        return ended;
    }

    [[nodiscard]] auto size() -> size_t
    {
        absl::MutexLock const lock(mutex_);
        return held_.size();
    }

private:
    // The gcroots/auto entry for `link` in the state directory of `store`
    // (nix gc.cc addIndirectRoot).
    [[nodiscard]] static auto entryOf(const std::filesystem::path & link, const nix::LocalFSStore & store)
        -> std::filesystem::path
    {
        auto const hash = nix::hashString(nix::HashAlgorithm::SHA1, link.string());
        return std::filesystem::path(store.config.stateDir.get()) / "gcroots" / "auto"
               / hash.to_string(nix::HashFormat::Nix32, false);
    }

    // Registers `link` with the nix-daemon, which puts the entry in its own
    // state directory. The GC socket and registered() take that directory
    // from the store's config: an entry not there went to another, whose
    // running GC is not told, so the hold fails. A findRoots (a GC,
    // --print-roots) that found the link missing before we made it may
    // unlink the new entry once: registering again finds it then.
    static void registerLink(const std::filesystem::path & link, nix::IndirectRootStore & roots)
    {
        auto const entry = entryOf(link, roots);
        // Not looked for (unsearchable, say) is no answer: the hold fails.
        auto const there = [&] -> bool {
            std::error_code error;
            auto const type = std::filesystem::symlink_status(entry, error).type();
            if (type == std::filesystem::file_type::not_found) {
                return false;
            }
            if (error) {
                throw nix::Error(
                    "cannot look for the nix-daemon's registration of '%s' at '%s': %s",
                    link.string(),
                    entry.string(),
                    error.message());
            }
            return true;
        };
        roots.addIndirectRoot(link);
        if (!there()) {
            roots.addIndirectRoot(link);
        }
        if (!there()) {
            throw nix::Error(
                "the nix-daemon's registration of '%s' is not at '%s': the store's state directory (?state=) is "
                "not the nix-daemon's, or this process does not see it (another mount namespace)",
                link.string(),
                entry.string());
        }
    }

    // Whether that entry names `link`. Not safe against a findRoots that
    // found the entry's link missing (the session's directory moved away)
    // and unlinks the entry after this finds it naming the new link: that
    // link is then no root until held again. Registering anyway has the same
    // window, as nix renames a new entry over the old; only a link name of
    // its own for each directory of a session would close it.
    [[nodiscard]] static auto registered(const std::filesystem::path & link, const nix::LocalFSStore & store) -> bool
    {
        std::error_code error;
        auto const target = std::filesystem::read_symlink(entryOf(link, store), error);
        return !error && target == link;
    }

    struct Held
    {
        Clock::time_point last;
        unsigned holding = 0; // holds registering: while any is, neither evicted nor expired
    };

    // The least recently used, of those whose hold is not under way: that
    // hold is about to say its paths are roots. False if every one's is.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) auto evictOldest() -> bool
    {
        auto oldest = held_.end();
        for (auto it = held_.begin(); it != held_.end(); ++it) {
            if (it->second.holding == 0 && (oldest == held_.end() || it->second.last < oldest->second.last)) {
                oldest = it;
            }
        }
        if (oldest == held_.end()) {
            return false;
        }
        remove(oldest->first);
        held_.erase(oldest);
        return true;
    }

    // Moves `name`'s directory out of the way: its links stop being roots at
    // once, and a later hold of the session makes a new one. Its files go in
    // removeDoomed(), outside mutex_, which every writer's hold takes. A
    // directory we cannot move keeps its roots, but must not stop expiry: it
    // is forgotten here and tried again at the next start.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) void remove(const std::string & name)
    {
        std::filesystem::path doomed;
        std::error_code error;
        // Past a name an earlier run with this pid left (a reused pid).
        for (;;) {
            doomed = dir_ / ("." + name + "." + std::to_string(::getpid()) + "." + std::to_string(doomedCount_++));
            std::filesystem::rename(dir_ / name, doomed, error);
            if (error != std::errc::directory_not_empty && error != std::errc::file_exists
                && error != std::errc::is_a_directory) {
                break;
            }
        }
        if (error == std::errc::no_such_file_or_directory) {
            return;
        }
        if (error) {
            nix::warn("cannot remove session roots '%s': %s", (dir_ / name).string(), error.message());
            return;
        }
        doomed_.push_back(std::move(doomed));
    }

    // What remove() moved away, and what an earlier run left so. One that
    // cannot be removed holds no root; the next start tries again.
    void removeDoomed() ABSL_LOCKS_EXCLUDED(mutex_)
    {
        std::vector<std::filesystem::path> doomed;
        {
            absl::MutexLock const lock(mutex_);
            doomed.swap(doomed_);
        }
        for (const auto & path : doomed) {
            std::error_code error;
            std::filesystem::remove_all(path, error);
            if (error) {
                nix::warn("cannot remove ended session roots '%s': %s", path.string(), error.message());
            }
        }
    }

    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) auto expireLocked(Clock::time_point now) -> size_t
    {
        size_t ended = 0;
        for (auto it = held_.begin(); it != held_.end();) {
            if (it->second.holding == 0 && now - it->second.last >= ttl_) {
                remove(it->first);
                it = held_.erase(it);
                ++ended;
            } else {
                ++it;
            }
        }
        return ended;
    }

    Open open_;
    std::filesystem::path dir_;
    std::chrono::seconds ttl_;
    size_t cap_;
    absl::Mutex mutex_;
    std::map<std::string, Held, std::less<>> held_ ABSL_GUARDED_BY(mutex_);
    std::vector<std::filesystem::path> doomed_ ABSL_GUARDED_BY(mutex_);
    size_t doomedCount_ ABSL_GUARDED_BY(mutex_) = 0;
};

} // namespace nixgrpc
