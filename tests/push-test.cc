#include <cassert>
#include <string>

#include <fcntl.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): SIGPIPE is POSIX, not in <csignal>.
#include <unistd.h>

#include <nix/util/file-descriptor.hh>

#include "push.hh"

#ifdef __linux__
#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdio>
#include <filesystem>
#include <ios>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <stdlib.h> // NOLINT(modernize-deprecated-headers): mkdtemp is POSIX, not in <cstdlib>.
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>

#include <nix/util/file-system.hh>
#endif

namespace {

#ifdef __linux__

constexpr size_t chunkBytes = 4096;

// One thread of ours as the kernel sees it: its state, and the syscall it
// sleeps in with its arguments ("running" when it is in none). A thread gone
// since it was listed reads as neither.
struct Task
{
    char state = '?';
    std::string syscall;
};

// The first line of a /proc file, or nothing where it cannot be read. Opened
// close-on-exec, as anything open while startProcess forks goes to niks3.
auto firstLine(const std::string & path) -> std::string
{
    constexpr size_t lineBytes = 1024;
    nix::AutoCloseFD const file{::open(path.c_str(), O_RDONLY | O_CLOEXEC)}; // NOLINT(cppcoreguidelines-pro-type-vararg)
    std::array<char, lineBytes> bytes{};
    ssize_t const got = file ? ::read(file.get(), bytes.data(), bytes.size()) : -1;
    if (got <= 0) {
        return {};
    }
    std::string const text(bytes.data(), static_cast<size_t>(got));
    return text.substr(0, text.find('\n'));
}

auto task(const std::string & tid) -> Task
{
    Task task;
    std::string const line = firstLine("/proc/self/task/" + tid + "/stat");
    if (auto const end = line.rfind(')'); end != std::string::npos && end + 2 < line.size()) {
        task.state = line.at(end + 2);
    }
    task.syscall = firstLine("/proc/self/task/" + tid + "/syscall");
    return task;
}

// The descriptor a sleeping task writes to.
auto sleepsWritingTo(const Task & task) -> std::optional<long>
{
    // The kernel prints the arguments in hex, after "0x".
    std::istringstream fields(task.syscall);
    long number = 0;
    long descriptor = 0;
    if (task.state != 'S' || !(fields >> number >> std::hex >> descriptor) || number != SYS_write) {
        return std::nullopt;
    }
    return descriptor;
}

auto isPipe(long descriptor) -> bool
{
    std::error_code error;
    auto const target = std::filesystem::read_symlink("/proc/self/fd/" + std::to_string(descriptor), error);
    return !error && target.string().starts_with("pipe:");
}

auto threads() -> std::vector<std::string>
{
    std::vector<std::string> tids;
    std::error_code error;
    for (std::filesystem::directory_iterator it("/proc/self/task", error), end; !error && it != end; it.increment(error)) {
        tids.push_back(it->path().filename());
    }
    return tids;
}

// A thread of ours sleeps writing into a pipe that only the child drains.
auto aWriteToTheChildSleeps() -> bool
{
    return std::ranges::any_of(threads(), [](const std::string & tid) -> bool {
        auto const descriptor = sleepsWritingTo(task(tid));
        return descriptor && *descriptor > STDERR_FILENO && isPipe(*descriptor);
    });
}

// The caller waits on the child: it sleeps while every other thread of ours
// but the watcher sleeps too, so nothing of ours can wake it, only the child
// or a timer. A caller that does not wait on the child sleeps only on a lock
// that a running thread holds: no thread holds a lock that pushLog takes
// while it sleeps, nor across a write to the child. logLine holds the stdio
// lock on stderr across its write, but the test's stderr is a file, which a
// write does not sleep on.
auto waitsOnChild(const std::string & caller, const std::string & watcher) -> bool
{
    return task(caller).state == 'S' && std::ranges::all_of(threads(), [&](const std::string & tid) -> bool {
        return tid == caller || tid == watcher || task(tid).state == 'S';
    });
}

// Our stderr goes to `file` while it lives, and back with what it got.
class StderrToFile
{
public:
    explicit StderrToFile(std::filesystem::path file)
        : path(std::move(file))
        , saved(fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0)) // NOLINT(cppcoreguidelines-pro-type-vararg)
    {
        nix::AutoCloseFD const out{::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, S_IRUSR | S_IWUSR)}; // NOLINT(cppcoreguidelines-pro-type-vararg)
        assert(saved && out);
        int const moved = ::dup2(out.get(), STDERR_FILENO);
        assert(moved != -1);
    }

    StderrToFile(const StderrToFile &) = delete;
    StderrToFile(StderrToFile &&) = delete;
    auto operator=(const StderrToFile &) -> StderrToFile & = delete;
    auto operator=(StderrToFile &&) -> StderrToFile & = delete;

    ~StderrToFile()
    {
        static_cast<void>(std::fflush(stderr));
        static_cast<void>(::dup2(saved.get(), STDERR_FILENO));
        try {
            nix::writeFull(STDERR_FILENO, nix::readFile(path.string()), false);
        } catch (...) { // NOLINT(bugprone-empty-catch): what was logged is lost, not the test's verdict
        }
    }

private:
    std::filesystem::path path;
    nix::AutoCloseFD saved;
};

// How often our stderr has said the queue gave way: its oldest log was
// dropped. It reads on from where it last stopped.
class Drops
{
public:
    explicit Drops(const std::filesystem::path & stderrFile)
        : captured(::open(stderrFile.c_str(), O_RDONLY | O_CLOEXEC)) // NOLINT(cppcoreguidelines-pro-type-vararg)
    {
    }

    auto operator()() -> int
    {
        std::array<char, chunkBytes> bytes{};
        for (ssize_t got = 0; captured && (got = ::read(captured.get(), bytes.data(), bytes.size())) > 0;) {
            partial.append(bytes.data(), static_cast<size_t>(got));
        }
        for (size_t end = 0; (end = partial.find('\n')) != std::string::npos; partial.erase(0, end + 1)) {
            count += partial.substr(0, end).contains("event=build_log_dropped") ? 1 : 0;
        }
        return count;
    }

private:
    nix::AutoCloseFD captured;
    std::string partial; // read, but not yet to its end of line
    int count = 0;
};

// A build log must not wait for a child that does not read its stdin, nor
// for a write to it that the child holds up, nor for its ack, nor for room
// in its queue. The child reads nothing until its gate opens, and only a
// caller found waiting on it opens the gate, so a pushLog that waits ends
// with the gate open instead of hanging. The caller logs until a write to the
// child sleeps, then on behind it until the queue gives way, and once more.
//
// Known limits: a pushLog that waits a short while and then drops, rather
// than until the child acts, is caught only when the watcher reads it
// asleep three times running, which under load it may not be; and one that
// spins instead of sleeping is never read asleep: the alarm ends the test.
void aLogDoesNotWaitForTheChild()
{
    constexpr mode_t ownerOnly = S_IRUSR | S_IWUSR;
    // PushProcess drops past a queue of a few dozen logs. A queue that has
    // not given way after this many never will, and the test says so instead
    // of logging on: a step count, not a time.
    constexpr int dropWithin = 1'000'000;
    // Only for a pushLog that spins instead of sleeping, which the watcher
    // never reads asleep: the alarm ends the test rather than leaving it to
    // hang. The assertions below decide every other case.
    constexpr unsigned room = 60; // seconds: far above a slow run
    // Its own directory: a run that aborted leaves its directory behind.
    std::string unique = (std::filesystem::temp_directory_path() / "push-test-XXXXXX").string();
    if (mkdtemp(unique.data()) == nullptr) {
        throw std::system_error(errno, std::generic_category(), "mkdtemp");
    }
    auto const dir = std::filesystem::path(unique);
    auto const gate = dir / "gate";
    if (mkfifo(gate.c_str(), ownerOnly) != 0) {
        throw std::runtime_error("mkfifo");
    }
    // A writer kept open, and kept from the child: the child's open does not
    // block, its read does.
    nix::AutoCloseFD shut{::open(gate.c_str(), O_RDWR | O_CLOEXEC)}; // NOLINT(cppcoreguidelines-pro-type-vararg)
    assert(shut);
    // Our stderr goes to a file while the test runs, where the caller reads
    // whether the queue gave way; it is passed on afterwards.
    auto const stderrFile = dir / "stderr";
    auto const openGate = [&] -> void {
        if (!shut) {
            return;
        }
        // Children started later read an empty file; the one reading now sees EOF.
        nix::AutoCloseFD const empty{::open((dir / "open").c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, ownerOnly)}; // NOLINT(cppcoreguidelines-pro-type-vararg)
        std::filesystem::rename(dir / "open", gate);
        shut.close();
    };
    std::atomic<bool> opened = false;
    std::atomic<bool> threw = false;
    bool gaveWay = false;
    {
        StderrToFile const captured(stderrFile);
        nixgrpc::PushProcess push({"sh", "-c", "read -r _ < \"$0\"", gate.string()});
        std::string const caller = std::to_string(gettid());
        std::atomic<bool> done = false;
        std::atomic<int> pushed = 0;
        std::thread watch([&] -> void {
            std::string const watcher = std::to_string(gettid());
            // The threads are read one at a time, so one reading can catch the
            // caller asleep just before a thread that wakes it falls asleep
            // itself. Read as waiting three times running, with no pushLog
            // returned in between, the caller slept through them.
            constexpr int sameAnswers = 3;
            int answers = 0;
            int last = -1;
            while (!done) {
                int const now = pushed;
                answers = now == last && waitsOnChild(caller, watcher) ? answers + 1 : 0;
                last = now;
                if (answers == sameAnswers) {
                    opened = true;
                    openGate();
                    return;
                }
                std::this_thread::yield();
            }
        });
        auto const log = [&] -> bool {
            try {
                push.pushLog("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-" + std::to_string(pushed) + ".drv");
            } catch (...) {
                threw = true;
                return false;
            }
            pushed++;
            return true;
        };
        ::alarm(room);
        // Ends: the child drains nothing, so the writes fill its pipe.
        while (!opened && !aWriteToTheChildSleeps() && log()) {
        }
        // Ends: with the writer held up the queue fills, and its oldest
        // gives way, or the logs reach dropWithin.
        Drops drops(stderrFile);
        int const dropped = drops();
        for (int i = 0; i < dropWithin && !opened && drops() == dropped && log(); i++) {
        }
        gaveWay = drops() != dropped || opened || threw;
        static_cast<void>(log());
        ::alarm(0);
        done = true;
        watch.join();
        // Before `push` ends, which waits for the child to leave.
        openGate();
    }
    std::filesystem::remove_all(dir);
    assert(!opened && "pushLog waited for the child");
    assert(!threw && "pushLog threw");
    assert(gaveWay && "the queue never gave way: no build_log_dropped within dropWithin logs");
}

#else

// A build log must not wait for a child that does not read its stdin. The
// child reads nothing until the gate closes, so a log that waits for it
// waits for good and the alarm ends the test. A slow machine, or a slow
// reader of our stderr, only takes longer. On Linux the test reads its
// threads instead (above), and the alarm only ends a pushLog that spins.
void aLogDoesNotWaitForTheChild()
{
    constexpr int logs = 5000; // more than a pipe holds
    constexpr unsigned room = 60; // seconds: far above a slow run
    nix::Pipe gate;
    gate.create();
    // The child inherits the read side: startProcess passes on what is not
    // close-on-exec. The `:` keeps the shell, and with it the ack pipe.
    assert(fcntl(gate.readSide.get(), F_SETFD, 0) != -1); // NOLINT(cppcoreguidelines-pro-type-vararg,misc-include-cleaner): its header differs per platform
    nixgrpc::PushProcess push(
        {"sh", "-c", "read -r _ < /dev/fd/" + std::to_string(gate.readSide.get()) + "; cat > /dev/null; :"});
    ::alarm(room);
    for (int i = 0; i < logs; i++) {
        push.pushLog("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-" + std::to_string(i) + ".drv");
    }
    // Before `push` ends: it sends the child what is queued and waits for it.
    gate.writeSide.close();
}

#endif

} // namespace

// Nix's startProcess() never frees the logger it makes for the child.
extern "C" auto __lsan_default_suppressions() -> const char * // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
{
    return "leak:libnixutil";
}

auto main() -> int
try {
    // As in the daemon: a child that is gone fails the write.
    (void) ::signal(SIGPIPE, SIG_IGN); // NOLINT(misc-include-cleaner): its header differs per platform
    aLogDoesNotWaitForTheChild();
    return 0;
} catch (...) {
    return 1;
}
