#pragma once
// GC roots per client session (x-nix-session), kept until `ttl` after the
// session's last hold. A held path is a symlink into the store in the
// session's directory under the Nix state directory's gcroots, which Nix's GC
// takes as a root, so no connection stays open per session and a restart
// keeps the roots. The directory's mtime is the session's last hold.
//
// A session belongs to the process that holds its directory's flock shared,
// from its first hold until it ends the session or exits. A removal takes the
// flock exclusive without waiting, so no process removes a session another
// live process holds: it leaves that session to that process. It holds the
// flock exclusive only to read the mtime and rename, so a hold waits for that
// or, should another process lock the moved directory first, for its delete.
// A session no process holds (its process stopped) is removed once its mtime
// is `ttl` old, by any process here: each looks at every expiry, and stays up
// until then. It counts toward no cap.

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/util/error.hh>
#include <nix/util/file-descriptor.hh>
#include <nix/util/hash.hh>
#include <nix/util/logging.hh>
#include <nix/util/ref.hh>

#include "logfmt.hh"

namespace nixgrpc {

class SessionRoots
{
public:
    using Clock = std::chrono::steady_clock;
    using WallClock = std::chrono::file_clock;
    // A new nix-daemon connection, not a pooled one: the temp roots a hold
    // adds on it end when it is closed.
    using Open = std::function<nix::ref<nix::Store>()>;

    static constexpr std::chrono::seconds defaultTtl{3600};
    static constexpr size_t defaultCap = 256;

    // `dir` is in the store's gcroots. Removes the sessions no process holds
    // there whose mtime is `ttl` old and ends the others at that age. A wall
    // clock that went back counts as no time passed; one that jumped ahead
    // while no process held them ends them early.
    // NOLINTBEGIN(bugprone-easily-swappable-parameters): named at every call.
    SessionRoots(
        Open open,
        std::filesystem::path dir,
        std::chrono::seconds ttl = defaultTtl,
        size_t cap = defaultCap,
        Clock::time_point now = Clock::now(),
        WallClock::time_point wallNow = WallClock::now())
        // NOLINTEND(bugprone-easily-swappable-parameters)
        : open_(std::move(open))
        , dir_(std::move(dir))
        , ttl_(ttl)
        , cap_(cap)
    {
        {
            absl::MutexLock const lock(mutex_);
            look(now, wallNow);
        }
        removeDoomed(now);
    }

    // Returns once every path is a root, for a GC that starts later and for one
    // that is running. Not for a GC that deleted a path before this hold. A
    // path need not be valid yet: its link roots it once it is. Also refreshes
    // the session. No-op without a session or without paths: a writer's query
    // that found nothing present opens no session.
    void hold(std::string_view session, const std::vector<nix::StorePath> & paths, Clock::time_point now = Clock::now())
    {
        if (session.empty() || paths.empty()) {
            return;
        }
        // Client-chosen, so not a file name as it is.
        auto const name = nix::hashString(nix::HashAlgorithm::SHA256, session).to_string(nix::HashFormat::Nix32, false);
        auto const dir = dir_ / name;
        std::shared_ptr<nix::AutoCloseFD> locked;
        {
            absl::MutexLock const lock(mutex_);
            auto const found = held_.find(name);
            auto & held = found == held_.end() ? admit(name, now) : found->second;
            held.last = now;
            // Not ended while its links are made, outside the lock.
            ++held.holding;
            locked = held.locked;
        }
        try {
            // Locked already, unless this is the session's first hold here or
            // its directory was removed from outside.
            if (!locked || !named(locked->get(), dir)) {
                locked = std::make_shared<nix::AutoCloseFD>(lockForHold(dir));
            }
            if (::futimens(locked->get(), nullptr) != 0) {
                throw std::filesystem::filesystem_error(
                    "cannot hold session roots", dir, std::error_code(errno, std::generic_category()));
            }
            makeLinks(dir, paths);
        } catch (std::filesystem::filesystem_error & err) {
            release(name, std::move(locked), false);
            // As any other failed write: the callers' handlers take nix::Error.
            auto const missing = err.code() == std::errc::no_such_file_or_directory
                                 || err.code() == std::errc::permission_denied
                                 || err.code() == std::errc::read_only_file_system;
            throw nix::SysError(
                err.code().value(), "cannot hold session roots in '%s'%s", dir_.string(),
                missing ? " (it must exist, writable by this user)" : "");
        } catch (...) {
            release(name, std::move(locked), false);
            throw;
        }
        release(name, std::move(locked), true);
    }

    // Ends this process's sessions past their ttl, and those whose every hold
    // failed, and removes the sessions no process holds once their mtime is
    // ttl old.
    auto expire(Clock::time_point now = Clock::now()) -> size_t
    {
        size_t ended = 0;
        // Closed after the lock, with the temp roots of the sessions ended here
        // and those evicted since the last expiry.
        std::vector<std::shared_ptr<nix::Store>> retired;
        {
            absl::MutexLock const lock(mutex_);
            auto const wallNow = WallClock::now();
            for (auto session = held_.begin(); session != held_.end();) {
                auto & held = session->second;
                if (held.holding > 0 || (held.locked && now - held.last < ttl_)) {
                    ++session;
                    continue;
                }
                auto const name = session->first;
                auto locked = std::move(held.locked);
                session = held_.erase(session);
                end(name, locked ? std::move(*locked) : nix::AutoCloseFD(), false, now, wallNow);
                ++ended;
            }
            auto const due = [&](const auto & each) -> bool { return now - each.second >= ttl_; };
            std::erase_if(found_, due);
            std::erase_if(failed_, due);
            look(now, wallNow);
            retired.swap(retired_);
        }
        removeDoomed(now);
        return ended;
    }

    // What keeps this process up: its sessions, and those it found.
    [[nodiscard]] auto size() -> size_t
    {
        absl::MutexLock const lock(mutex_);
        return held_.size() + found_.size();
    }

private:
    struct Held
    {
        Clock::time_point last = Clock::time_point::min();
        unsigned holding = 0; // holds making links: while any is, neither evicted nor expired
        // The directory, flocked shared, once a hold succeeded. Shared with the
        // holds under way, and only ever the last one here once none is.
        std::shared_ptr<nix::AutoCloseFD> locked;
    };

    struct Doomed
    {
        std::filesystem::path path;
        nix::AutoCloseFD locked; // flocked, so that no other process deletes it too
    };

    // The session's directory, made if it is not there, flocked shared. One
    // that a removal in another process moved away meanwhile is made again.
    static auto lockForHold(const std::filesystem::path & dir) -> nix::AutoCloseFD
    {
        for (;;) {
            std::error_code error;
            std::filesystem::create_directory(dir, error);
            if (error) {
                throw std::filesystem::filesystem_error("cannot hold session roots", dir, error);
            }
            auto locked = openDirectory(dir);
            if (!locked && errno != ENOENT) {
                throw std::filesystem::filesystem_error(
                    "cannot hold session roots", dir, std::error_code(errno, std::generic_category()));
            }
            if (locked) {
                // Not across a signal (our handlers do not restart calls):
                // never returns the fd without the lock.
                while (::flock(locked.get(), LOCK_SH) != 0) {
                    if (errno != EINTR) {
                        throw std::filesystem::filesystem_error(
                            "cannot hold session roots", dir, std::error_code(errno, std::generic_category()));
                    }
                }
                if (named(locked.get(), dir)) {
                    return locked;
                }
            }
        }
    }

    // To flock: a directory, not a symlink to one.
    static auto openDirectory(const std::filesystem::path & dir) -> nix::AutoCloseFD
    {
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): open(2) is vararg.
        return {::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)};
    }

    // Whether `dir` still names the directory open as `file`: only a removal,
    // which holds its flock exclusive, renames it.
    static auto named(int file, const std::filesystem::path & dir) -> bool
    {
        struct stat opened{};
        struct stat current{};
        return ::fstat(file, &opened) == 0 && ::lstat(dir.c_str(), &current) == 0 && opened.st_dev == current.st_dev
               && opened.st_ino == current.st_ino;
    }

    // Makes the links missing in `dir` (a repeat hold makes none and calls no
    // one). Each path is a temp root on the roots connection first: a GC that
    // is already running read the gcroots before the link, and Nix's GC keeps
    // what it was told until it ends.
    ABSL_LOCKS_EXCLUDED(mutex_) void makeLinks(const std::filesystem::path & dir, const std::vector<nix::StorePath> & paths)
    {
        std::vector<nix::StorePath> missing;
        for (const auto & path : paths) {
            if (!std::filesystem::is_symlink(dir / path.to_string())) {
                missing.push_back(path);
            }
        }
        if (missing.empty()) {
            return;
        }
        auto const store = roots();
        try {
#if NIX_COMPAT_HAS_ADD_TEMP_ROOTS
            // One call where the nix-daemon takes it (2.36 and later), which
            // addTempRoot then knows; else addTempRoot sends each.
            store->addTempRoots({missing.begin(), missing.end()});
#endif
            for (const auto & path : missing) {
                store->addTempRoot(path);
            }
        } catch (...) {
            absl::MutexLock const lock(mutex_);
            if (roots_ == store) {
                retired_.push_back(std::move(roots_));
            }
            throw;
        }
        for (const auto & path : missing) {
            std::error_code made;
            std::filesystem::create_symlink(store->printStorePath(path), dir / path.to_string(), made);
            // A concurrent hold of the session made it.
            if (made && made != std::errc::file_exists) {
                throw std::filesystem::filesystem_error("cannot hold session roots", dir / path.to_string(), made);
            }
        }
    }

    // The roots connection, opened outside the lock: holds share it.
    ABSL_LOCKS_EXCLUDED(mutex_) auto roots() -> std::shared_ptr<nix::Store>
    {
        {
            absl::MutexLock const lock(mutex_);
            if (roots_) {
                return roots_;
            }
        }
        auto opened = open_().get_ptr();
        absl::MutexLock const lock(mutex_);
        if (!roots_) {
            roots_ = std::move(opened);
        }
        return roots_;
    }

    // `locked` is the directory this hold flocked or reused, kept if the hold
    // `succeeded`. This hold's copy, or the one it replaces, is dropped here,
    // under the lock: once no hold is under way, the session's one fd is
    // `held.locked`, and no other flock of ours keeps us from taking it
    // exclusive.
    ABSL_LOCKS_EXCLUDED(mutex_) void
    release(const std::string & name, std::shared_ptr<nix::AutoCloseFD> locked, bool succeeded)
    {
        absl::MutexLock const lock(mutex_);
        auto & held = held_.at(name);
        if (succeeded) {
            std::swap(held.locked, locked);
        }
        std::shared_ptr<nix::AutoCloseFD> const dropped = std::move(locked);
        --held.holding;
    }

    // Adds a session, evicting this process's least recently used down to the
    // cap first. A session whose hold is under way is not evicted: with only
    // such sessions left, this one comes in over the cap, and the next new
    // session evicts back down.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) auto admit(const std::string & name, Clock::time_point now) -> Held &
    {
        found_.erase(name);
        while (held_.size() >= cap_) {
            auto oldest = held_.end();
            for (auto session = held_.begin(); session != held_.end(); ++session) {
                if (session->second.holding == 0
                    && (oldest == held_.end() || session->second.last < oldest->second.last)) {
                    oldest = session;
                }
            }
            if (oldest == held_.end()) {
                logLine(LogLevel::info, {{"event", "sessions_over_cap"}, {"sessions", std::to_string(held_.size() + 1)}});
                break;
            }
            auto const evicted = oldest->first;
            auto locked = std::move(oldest->second.locked);
            held_.erase(oldest);
            end(evicted, locked ? std::move(*locked) : nix::AutoCloseFD(), true, now, WallClock::now());
        }
        return held_.emplace(name, Held{}).first->second;
    }

    // Looks at what is neither held here nor looked at already: another
    // process made it, or held it until it stopped.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) void look(Clock::time_point now, WallClock::time_point wallNow)
    {
        std::error_code error;
        for (auto entry = std::filesystem::directory_iterator(dir_, error);
             entry != std::filesystem::directory_iterator(); entry.increment(error)) {
            auto const name = entry->path().filename().string();
            if (held_.contains(name) || found_.contains(name) || failed_.contains(name)) {
                continue;
            }
            if (!name.starts_with('.')) {
                end(name, {}, false, now, wallNow);
                continue;
            }
            // Moved away (end()) by a process that stopped before deleting it.
            auto locked = openDirectory(entry->path());
            if (locked && ::flock(locked.get(), LOCK_EX | LOCK_NB) == 0) {
                doomed_.push_back({.path = entry->path(), .locked = std::move(locked)});
            }
        }
    }

    // Ends the session `name` in this process: takes its directory's flock
    // exclusive (on `locked`, ours if we held it) and moves the directory out
    // of the way, unless another live process holds it (it is that one's), or
    // unless, not `evicting`, its mtime is less than ttl old (no process holds
    // it: it is ended at that age). Its links stop being roots once
    // removeDoomed() deletes them, outside mutex_ and outside any writer's
    // call. So does every temp root of the roots connection, which the next
    // hold that makes links opens again; it is closed outside mutex_ too
    // (retired_). A directory we cannot move keeps its roots, but must not
    // stop expiry: it is tried again after ttl.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) void end(
        const std::string & name,
        nix::AutoCloseFD locked,
        bool evicting,
        Clock::time_point now,
        WallClock::time_point wallNow)
    {
        auto const dir = dir_ / name;
        if (!locked) {
            locked = openDirectory(dir);
            // Not a directory, so no hold's: a link here would root its target
            // for good, and anything here fails the session's holds.
            if (!locked && (errno == ENOTDIR || errno == ELOOP)) {
                std::error_code error;
                std::filesystem::remove(dir, error);
                return;
            }
        }
        // Gone, held elsewhere, or moved away meanwhile: not ours to remove.
        if (!locked || ::flock(locked.get(), LOCK_EX | LOCK_NB) != 0 || !named(locked.get(), dir)) {
            return;
        }
        std::error_code error;
        auto const mtime = std::filesystem::last_write_time(dir, error);
        // The clock went back since: it ages from now on.
        if (mtime > wallNow && ::futimens(locked.get(), nullptr) != 0) {
            failed_.insert_or_assign(name, now);
            return;
        }
        auto const age = error ? WallClock::duration(ttl_) : std::clamp<WallClock::duration>(wallNow - mtime, {}, ttl_);
        if (!evicting && age < ttl_) {
            found_.insert_or_assign(name, now - std::chrono::duration_cast<Clock::duration>(age));
            return;
        }
        if (roots_) {
            retired_.push_back(std::move(roots_));
        }
        auto doomed = dir_ / ("." + name + "." + process_ + "." + std::to_string(removed_++));
        std::filesystem::rename(dir, doomed, error);
        if (error) {
            nix::warn("cannot remove session roots '%s': %s", dir.string(), error.message());
            failed_.insert_or_assign(name, now);
            return;
        }
        // Shared now: a hold waiting on it goes on to make the directory again,
        // and another process, which deletes only what it locks exclusive,
        // leaves it. Should one take it in between, that one deletes it.
        if (::flock(locked.get(), LOCK_SH | LOCK_NB) != 0) {
            return;
        }
        doomed_.push_back({.path = std::move(doomed), .locked = std::move(locked)});
    }

    // What end() moved away, and what a stopped process left so.
    ABSL_LOCKS_EXCLUDED(mutex_) void removeDoomed(Clock::time_point now)
    {
        std::vector<Doomed> doomed;
        {
            absl::MutexLock const lock(mutex_);
            doomed.swap(doomed_);
        }
        for (const auto & each : doomed) {
            std::error_code error;
            std::filesystem::remove_all(each.path, error);
            if (error) {
                nix::warn("cannot remove ended session roots '%s': %s", each.path.string(), error.message());
                absl::MutexLock const lock(mutex_);
                failed_.insert_or_assign(each.path.filename().string(), now);
            }
        }
    }

    // Names this process's moved-away directories apart from every other
    // process's that share the directory.
    static auto processId() -> std::string
    {
        std::random_device random;
        std::uniform_int_distribution<uint64_t> any;
        return std::to_string(any(random)) + "-" + std::to_string(any(random));
    }

    Open open_;
    std::filesystem::path dir_;
    std::chrono::seconds ttl_;
    size_t cap_;
    std::string const process_ = processId();
    absl::Mutex mutex_;
    std::map<std::string, Held, std::less<>> held_ ABSL_GUARDED_BY(mutex_);
    // Sessions no process held when looked at, and when they were last held.
    std::map<std::string, Clock::time_point, std::less<>> found_ ABSL_GUARDED_BY(mutex_);
    // What could not be removed, and when that was tried.
    std::map<std::string, Clock::time_point, std::less<>> failed_ ABSL_GUARDED_BY(mutex_);
    std::vector<Doomed> doomed_ ABSL_GUARDED_BY(mutex_);
    size_t removed_ ABSL_GUARDED_BY(mutex_) = 0;
    // The connection holds add temp roots on (see end()), and one to close
    // outside the lock.
    std::shared_ptr<nix::Store> roots_ ABSL_GUARDED_BY(mutex_);
    std::vector<std::shared_ptr<nix::Store>> retired_ ABSL_GUARDED_BY(mutex_);
};

} // namespace nixgrpc
