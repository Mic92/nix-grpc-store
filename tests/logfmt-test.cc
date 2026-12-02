// The log writer (logfmt.hh). Once it runs, logLine and Dispatcher::Lock
// queue their lines and return, also while the writer is held up at stderr;
// the lines leave in the order they were queued; and the process does not
// leave without them: not by a normal exit, not by flushLog and _Exit (the
// shutdown watchdog's way), not on a fatal signal while the writer writes. A
// fatal signal gives up once its grace has passed with no line written. A
// child of fork writes its own lines, not its
// parent's.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <ios>
#include <iterator>
#include <map>
#include <print>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <linux/prctl.h>
#include <poll.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): sigaction is POSIX, not in <csignal>.
#include <stdlib.h> // NOLINT(modernize-deprecated-headers): mkdtemp is POSIX, not in <cstdlib>.
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include "dispatcher.hh"
#include "logfmt.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"

// LeakSanitizer's, where it runs.
extern "C" void __lsan_disable() __attribute__((weak)); // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
extern "C" void __lsan_enable() __attribute__((weak)); // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)

namespace {

using nixgrpc::Dispatcher;
using nixgrpc::logLine;
using nixgrpc::LogLevel;

// More than a pipe holds: its writer sleeps until the pipe is read.
constexpr size_t fillBytes = size_t{1} << 20U;
// What a child that did not leave the way it was to exits with.
constexpr int notLeft = 99;
// What a child that exits writes last, not through the log.
constexpr std::string_view lastWord = "left\n";
// What the child that flushes and leaves by _Exit exits with.
constexpr int flushed = 42;
// A crash's grace that no child here waits out, and one that is soon over.
constexpr std::chrono::hours longGrace{1};
constexpr std::chrono::milliseconds shortGrace{1};

// Waits for another process are bounded by this many readings, not a clock.
constexpr int steps = 1'000'000;

auto firstLine(const std::string & path) -> std::string
{
    std::ifstream file(path);
    std::string line;
    std::getline(file, line);
    return line;
}

// A task's state, or '?' once it is gone.
auto state(const std::string & task) -> char
{
    auto const line = firstLine(task + "/stat");
    auto const end = line.rfind(')');
    return end != std::string::npos && end + 2 < line.size() ? line.at(end + 2) : '?';
}

auto writesToStderr(const std::string & task) -> bool
{
    std::istringstream fields(firstLine(task + "/syscall"));
    long number = -1;
    long descriptor = -1;
    return state(task) == 'S' && fields >> number >> std::hex >> descriptor && number == SYS_write
           && descriptor == STDERR_FILENO;
}

auto waitsOnAFutex(const std::string & task) -> bool
{
    std::istringstream fields(firstLine(task + "/syscall"));
    long number = -1;
    return state(task) == 'S' && fields >> number && number == SYS_futex;
}

auto tasks(pid_t pid) -> std::vector<std::string> // NOLINT(misc-include-cleaner): pid_t comes from <sys/types.h>.
{
    std::vector<std::string> found;
    std::error_code error;
    auto const dir = "/proc/" + std::to_string(pid) + "/task";
    for (std::filesystem::directory_iterator it(dir, error), end; !error && it != end; it.increment(error)) {
        found.push_back(it->path().string());
    }
    return found;
}

// The state of a process's first thread, from /proc: 'R' while it runs, 'S'
// asleep, 'Z' once the process is gone.
auto stateOf(int pid) -> char
{
    std::ifstream stat("/proc/" + std::to_string(pid) + "/stat");
    std::string line;
    std::getline(stat, line);
    auto const end = line.rfind(") ");
    return end == std::string::npos ? '\0' : line.at(end + 2);
}

// What holds the child's log writer up: a line the pipe cannot hold.
enum class Held : std::uint8_t {
    untilAsleep, // the pipe is read once the first thread sleeps in `leave`
    byAFullPipe, // for good, nobody reads the pipe
};

// In the child, once its writer runs and before it logs its three lines.
void holdUp()
{
    logLine(LogLevel::info, {{"fill", std::string(fillBytes, 'x')}});
}

// The child. It starts the log writer with `grace`, holds it up, logs three
// lines, the second through a scheduler's lock, says on `toldWrite` that
// each of them returned, and leaves by `leave`.
[[noreturn]] void logsAndLeaves(std::chrono::milliseconds grace, int toldWrite, const std::function<void()> & leave)
{
    // Runs after the writer's exit handler: a line logged once the writer
    // is gone is written by its caller, after the others, and what is then
    // written straight to stderr comes after them all.
    static_cast<void>(std::atexit([] -> void {
        logLine(LogLevel::info, {{"n", "3"}});
        static_cast<void>(write(STDERR_FILENO, lastWord.data(), lastWord.size()));
    }));
    // The previous action of each fatal signal: the handler of the writer
    // must put it back and raise the signal again.
    struct sigaction own{};
    own.sa_handler = [](int signo) -> void { _exit(signo); };
    for (int const sig : {SIGABRT, SIGSEGV, SIGBUS, SIGFPE, SIGILL}) {
        sigaction(sig, &own, nullptr);
    }
    // A scheduler a worker greets and leaves: Dispatcher::Lock hands the
    // lines of its critical section (worker_gone) to the writer too.
    nixgrpc::Metrics metrics{""};
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x", .present = {}, .lookupThreads = 0, .nowMs = [] -> double { return 0; }},
        metrics};
    Dispatcher::Worker worker{
        .send = [](const nix::remote::SchedCmd &) -> bool { return true; }, .abort = [] -> void {}, .id = {}};
    nix::remote::WorkerMsgs msgs;
    auto * hel = msgs.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(2);
    disp.workerMsgs(worker, msgs);
    nixgrpc::startLogWriter(grace);
    holdUp();
    logLine(LogLevel::info, {{"n", "1"}});
    disp.workerGone(worker);
    logLine(LogLevel::info, {{"n", "2"}});
    static_cast<void>(write(toldWrite, "", 1));
    leave();
    _exit(notLeft);
}

struct Left
{
    bool returned = false; // every logLine returned while the writer was held up
    bool gone = false; // the child left by itself
    std::string said; // what the child wrote to its stderr
    int status = 0; // as waitpid gave it
};

// A child of the test (logsAndLeaves) whose stderr is a pipe. Held
// untilAsleep, the pipe is read once the child's first thread is found
// asleep after its lines; byAFullPipe, only once the child is gone. Only a child that is held up is
// waited for `heldUpMs`, and then killed.
auto leavesBy(const std::function<void()> & leave, Held held, std::chrono::milliseconds grace) -> Left
{
    constexpr int heldUpMs = 60'000;
    constexpr size_t chunkBytes = 65536;
    std::array<int, 2> err{};
    std::array<int, 2> told{};
    assert(pipe(err.data()) == 0 && pipe(told.data()) == 0);
    auto const [errRead, errWrite] = err;
    auto const [toldRead, toldWrite] = told;
    auto const child = fork();
    assert(child >= 0);
    if (child == 0) {
        dup2(errWrite, STDERR_FILENO);
        logsAndLeaves(grace, toldWrite, leave);
    }
    close(errWrite);
    close(toldWrite);
    Left left;
    std::array<char, chunkBytes> chunk{};
    // NOLINTBEGIN(misc-include-cleaner): <poll.h> has them.
    pollfd waits{.fd = toldRead, .events = POLLIN, .revents = 0};
    char byte = 0;
    left.returned = poll(&waits, 1, heldUpMs) == 1 && read(toldRead, &byte, 1) == 1;
    if (left.returned && held == Held::untilAsleep) {
        for (int i = 0; i < steps && !std::string_view("SZX").contains(stateOf(child)) && stateOf(child) != '\0'; i++) {
            std::this_thread::yield();
        }
        // Read until the child is gone and the pipe ends.
        pollfd data{.fd = errRead, .events = POLLIN, .revents = 0};
        for (;;) {
            if (poll(&data, 1, heldUpMs) != 1) {
                break;
            }
            auto const got = read(errRead, chunk.data(), chunk.size());
            if (got <= 0) {
                left.gone = got == 0;
                break;
            }
            left.said.append(chunk.data(), static_cast<size_t>(got));
        }
    } else {
        // The child's end of this pipe closes when the child is gone.
        left.gone = left.returned && poll(&waits, 1, heldUpMs) == 1;
    }
    // NOLINTEND(misc-include-cleaner)
    if (!left.gone) {
        kill(child, SIGKILL);
    }
    for (auto got = read(errRead, chunk.data(), chunk.size()); got > 0; got = read(errRead, chunk.data(), chunk.size())) {
        left.said.append(chunk.data(), static_cast<size_t>(got));
    }
    waitpid(child, &left.status, 0);
    close(errRead);
    close(toldRead);
    return left;
}

// The child's writer is held up until its first thread sleeps in `leave`.
// However it leaves, it exits with `code`, every logLine returned before,
// and its stderr has the three lines whole and in order, and ends with
// `last`.
void leavesWithItsLines(const std::function<void()> & leave, int code, std::string_view last)
{
    auto const left = leavesBy(leave, Held::untilAsleep, longGrace);
    assert(left.returned && "a thread that logs waited for a stderr that is held up");
    assert(left.gone && "the process did not leave by itself");
    auto const one = left.said.find(" n=1\n");
    auto const gone = left.said.find(" event=worker_gone ");
    auto const two = left.said.find(" n=2\n");
    assert(
        one != std::string::npos && one < gone && gone < two && two != std::string::npos
        && "a line queued before the process left is missing, cut or out of order");
    assert(left.said.ends_with(last) && "the last line the process wrote is not the one expected");
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFEXITED(left.status) && WEXITSTATUS(left.status) == code && "the process left another way than it was to");
}

// A crash whose writer is held up for good still ends the process, by the
// signal's previous action.
void aCrashEnds(Held held, std::chrono::milliseconds grace)
{
    auto const left = leavesBy([] -> void { static_cast<void>(::raise(SIGABRT)); }, held, grace);
    assert(left.returned && "a thread that logs waited for a stderr that is held up");
    assert(left.gone && "a crash waited for a writer that cannot write");
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFEXITED(left.status) && WEXITSTATUS(left.status) == SIGABRT && "the crash left another way than it was to");
}

auto voluntarySwitches(const std::string & task) -> long
{
    std::ifstream status(task + "/status");
    std::string_view const key = "voluntary_ctxt_switches:";
    for (std::string line; std::getline(status, line);) {
        if (line.starts_with(key)) {
            return std::stol(line.substr(key.size()));
        }
    }
    return -1;
}

// A crash waits for its log writer while it writes, for as long as it
// writes: a reader that holds stderr up, yet lets a page through every so
// often, holds the crash up for as long as it takes to read. A child makes
// its stderr a pipe of a page, logs many pages, says which thread will
// crash, and aborts. The pipe is read a page at a time, once every
// twentieth of the grace's polls of the crash: many graces in all. Every
// line must be on it, in order, and the child must die of SIGABRT.
void aCrashWaitsForAWriterThatWrites()
{
    constexpr int crashLines = 2500; // over sixty pages: a wait that gave up after its grace would read twenty
    // Five seconds' polls, so that the test is failed only by being held off
    // the CPU for over four and a half.
    constexpr int grace = 5000;
    constexpr long pollsPerPage = grace / 20;
    constexpr size_t pageBytes = 4096;
    constexpr size_t padBytes = 48;
    std::array<int, 2> err{};
    std::array<int, 2> said{};
    assert(pipe2(err.data(), O_CLOEXEC) == 0 && pipe2(said.data(), O_CLOEXEC) == 0);
    auto const [errRead, errWrite] = err;
    auto const [saidRead, saidWrite] = said;
    assert(fcntl(errWrite, F_SETPIPE_SZ, static_cast<int>(pageBytes)) >= 0); // NOLINT(cppcoreguidelines-pro-type-vararg)
    pid_t const child = fork();
    assert(child >= 0);
    if (child == 0) {
        dup2(errWrite, STDERR_FILENO);
        nixgrpc::startLogWriter(std::chrono::milliseconds{grace});
        std::string const pad(padBytes, 'x');
        for (int seq = 0; seq < crashLines; seq++) {
            logLine(LogLevel::info, {{"event", "slow"}, {"n", std::to_string(seq)}, {"pad", pad}});
        }
        // No core dump: writing one, the process lingers after its crash.
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): prctl(2) is variadic.
        static_cast<void>(prctl(PR_SET_DUMPABLE, 0, 0, 0, 0));
        pid_t const tid = gettid();
        static_cast<void>(write(saidWrite, &tid, sizeof tid));
        std::abort();
    }
    close(errWrite);
    close(saidWrite);
    pid_t tid = 0;
    bool const toldUs = read(saidRead, &tid, sizeof tid) == sizeof tid;
    close(saidRead);
    auto const crashing = "/proc/" + std::to_string(child) + "/task/" + std::to_string(tid);
    std::string text;
    std::array<char, pageBytes> chunk{};
    for (ssize_t got = 1; toldUs && got > 0;) {
        long const mark = voluntarySwitches(crashing);
        for (int i = 0; i < steps; i++) {
            auto const now = voluntarySwitches(crashing);
            if (now < 0 || now - mark >= pollsPerPage || std::string_view("ZXx?").contains(state(crashing))) {
                break;
            }
            std::this_thread::yield();
        }
        got = read(errRead, chunk.data(), chunk.size());
        if (got > 0) {
            text.append(chunk.data(), static_cast<size_t>(got));
        }
    }
    int status = 0;
    waitpid(child, &status, 0);
    close(errRead);
    int next = 0;
    std::string_view const key = "event=slow n=";
    for (size_t at = 0; (at = text.find(key, at)) != std::string::npos; at += 1) {
        next += std::stoi(text.substr(at + key.size())) == next ? 1 : 0;
    }
    assert(toldUs && next == crashLines && "a crash gave up on a writer that was still writing");
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT && "the process did not die of its signal");
}

// A child of fork has neither its parent's writer nor the lines its parent
// queued. With our stderr a full pipe, so that lines of ours wait in the
// queue and our writer sleeps writing, a child logs to a file of its own,
// flushes and exits. Its line must be there and none of ours, and it must
// exit 0. A child that took its parent's writer for its own would wait for
// it for good: found with one thread, asleep on a futex, three readings
// running.
void aForkedChildLogsOnlyItsOwn()
{
    constexpr int ourLines = 4;
    constexpr size_t chunkBytes = 65536;
    std::string dir = (std::filesystem::temp_directory_path() / "logfmt-test-XXXXXX").string();
    assert(mkdtemp(dir.data()) != nullptr);
    auto const file = std::filesystem::path(dir) / "stderr";
    std::array<int, 2> err{};
    assert(pipe2(err.data(), O_CLOEXEC) == 0);
    auto const [errRead, errWrite] = err;
    std::string const room(static_cast<size_t>(fcntl(errWrite, F_GETPIPE_SZ)), '\0'); // NOLINT(cppcoreguidelines-pro-type-vararg)
    // NOLINTNEXTLINE(misc-include-cleaner): ssize_t comes from <sys/types.h>.
    assert(write(errWrite, room.data(), room.size()) == static_cast<ssize_t>(room.size()));
    int const ourStderr = fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0); // NOLINT(cppcoreguidelines-pro-type-vararg)
    assert(ourStderr >= 0 && dup2(errWrite, STDERR_FILENO) >= 0);
    // No assertion may fail while our stderr is the pipe: its message would
    // wait for room too.
    // A child that exits leaks the line our writer is writing at the fork:
    // only the writer's stack, which the child does not have, holds it.
    // LeakSanitizer is told to ignore these lines.
    if (__lsan_disable != nullptr) {
        __lsan_disable();
    }
    for (int seq = 0; seq < ourLines; seq++) {
        logLine(LogLevel::info, {{"event", "parents"}, {"n", std::to_string(seq)}});
    }
    if (__lsan_enable != nullptr) {
        __lsan_enable();
    }
    // The fork comes once our writer is found asleep writing to the pipe.
    bool ready = false;
    auto const self = "/proc/" + std::to_string(getpid()) + "/task/" + std::to_string(gettid());
    for (int i = 0; i < steps && !ready; i++) {
        auto const ours = tasks(getpid());
        ready = std::ranges::any_of(ours, [&](const std::string & task) -> bool { return task != self && writesToStderr(task); });
        std::this_thread::yield();
    }
    static_cast<void>(std::fflush(stdout)); // the child's exit would write it again
    pid_t const child = fork();
    if (child == 0) {
        int const out = open(file.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0600); // NOLINT(cppcoreguidelines-pro-type-vararg)
        if (out < 0 || dup2(out, STDERR_FILENO) < 0) {
            std::_Exit(2);
        }
        logLine(LogLevel::info, {{"event", "childs"}});
        nixgrpc::flushLog();
        // By exit: its atexit handler, the writer's, finds no writer to join.
        std::exit(0); // NOLINT(concurrency-mt-unsafe): what is tested, a normal exit.
    }
    int status = 0;
    bool exited = false;
    bool stuck = false;
    int alone = 0;
    auto const main = "/proc/" + std::to_string(child) + "/task/" + std::to_string(child);
    for (int i = 0; child > 0 && i < steps && !exited && !stuck; i++) {
        exited = waitpid(child, &status, WNOHANG) == child;
        alone = !exited && tasks(child).size() == 1 && waitsOnAFutex(main) ? alone + 1 : 0;
        stuck = alone == 3;
        std::this_thread::yield();
    }
    if (child > 0 && !exited) {
        kill(child, SIGKILL);
        waitpid(child, &status, 0);
    }
    // Our writer goes on once the pipe is read.
    std::string ours;
    std::thread reader([&] -> void {
        std::array<char, chunkBytes> chunk{};
        for (ssize_t got = 0; (got = read(errRead, chunk.data(), chunk.size())) > 0;) {
            ours.append(chunk.data(), static_cast<size_t>(got));
        }
    });
    nixgrpc::flushLog();
    dup2(ourStderr, STDERR_FILENO);
    close(ourStderr);
    close(errWrite);
    reader.join();
    close(errRead);
    std::ifstream stream(file);
    std::string const text{std::istreambuf_iterator<char>(stream), std::istreambuf_iterator<char>()};
    std::println("logfmt-test: forked: ready={} exited={} stuck={} status={:#x}", ready, exited, stuck, status);
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        std::println("logfmt-test: the child's stderr:\n{}", text);
    }
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    assert(ready && child > 0 && "our writer was not found writing to the full pipe before the fork");
    assert(!stuck && exited && "a child of fork waited for its parent's log writer");
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0 && "a child of fork did not leave by its exit");
    assert(!text.contains("event=parents") && "a child of fork wrote lines its parent had queued");
    assert(text.contains("event=childs") && "a line a child of fork logged is missing");
    assert(ours.contains("event=parents n=" + std::to_string(ourLines - 1)) && "a line we logged before a fork is missing");
    std::filesystem::remove_all(dir);
}

// With no thread for the writer (EAGAIN, at a limit of threads), lines are
// written by their callers: starting the writer does not throw. A child at
// a limit of no processes of its user starts the writer, logs to a file of
// its own, flushes and exits 0; the line must be in the file. Skipped where
// a thread starts anyway (CAP_SYS_RESOURCE, CAP_SYS_ADMIN or root).
void aLineWithNoThreadForItsWriterIsWritten()
{
    constexpr int skipped = 77;
    std::string dir = (std::filesystem::temp_directory_path() / "logfmt-test-XXXXXX").string();
    assert(mkdtemp(dir.data()) != nullptr);
    auto const file = std::filesystem::path(dir) / "stderr";
    static_cast<void>(std::fflush(stdout)); // a child that exits would write it again
    pid_t const child = fork();
    assert(child >= 0);
    if (child == 0) {
        int const out = open(file.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0600); // NOLINT(cppcoreguidelines-pro-type-vararg)
        if (out < 0 || dup2(out, STDERR_FILENO) < 0) {
            std::_Exit(2);
        }
        rlimit const none{.rlim_cur = 0, .rlim_max = 0};
        static_cast<void>(setrlimit(RLIMIT_NPROC, &none));
        bool started = true;
        try {
            std::thread([] -> void {}).join();
        } catch (std::system_error &) {
            started = false;
        }
        if (started) {
            std::_Exit(skipped);
        }
        nixgrpc::startLogWriter(longGrace);
        logLine(LogLevel::info, {{"event", "nothread"}});
        nixgrpc::flushLog();
        std::_Exit(0);
    }
    int status = 0;
    waitpid(child, &status, 0);
    std::ifstream stream(file);
    std::string const text{std::istreambuf_iterator<char>(stream), std::istreambuf_iterator<char>()};
    std::filesystem::remove_all(dir);
    std::println("logfmt-test: no thread for the writer: status={:#x} logged={}", status, text.contains("event=nothread"));
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    if (WIFEXITED(status) && WEXITSTATUS(status) == skipped) {
        return;
    }
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0 && "starting the writer with no thread for it did not return");
    assert(text.contains("event=nothread") && "a line logged with no thread for its writer is missing");
}

// How a child of crashesBy ended: its exit status.
constexpr int kernelSent = 11; // the previous action ran with the kernel's siginfo
constexpr int raisedAnew = 12; // the previous action ran with a raise's
constexpr int wentOn = 13; // the signal had no effect

// A child: the previous action of SIGSEGV and SIGBUS is the default, or one
// that tells which siginfo it ran with; the writer starts, and `crash`
// crashes it.
auto crashesBy(void (*crash)(), bool byDefault) -> int
{
    static_cast<void>(std::fflush(stdout)); // a child that exits would write it again
    pid_t const child = fork();
    assert(child >= 0);
    if (child == 0) {
        struct sigaction own{};
        own.sa_flags = SA_SIGINFO;
        // NOLINTNEXTLINE(misc-include-cleaner): <signal.h> has siginfo_t.
        own.sa_sigaction = [](int, siginfo_t * info, void *) -> void { _exit(info->si_code > 0 ? kernelSent : raisedAnew); };
        struct sigaction byDefaultAction{};
        byDefaultAction.sa_handler = SIG_DFL;
        for (int const sig : {SIGSEGV, SIGBUS}) {
            sigaction(sig, byDefault ? &byDefaultAction : &own, nullptr);
        }
        // No core dump: writing one, the process lingers after its crash.
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): prctl(2) is variadic.
        static_cast<void>(prctl(PR_SET_DUMPABLE, 0, 0, 0, 0));
        nixgrpc::startLogWriter(longGrace);
        crash();
        _exit(wentOn);
    }
    int status = 0;
    waitpid(child, &status, 0);
    return status;
}

// A fault the kernel raised recurs once the crash handler returns, with its
// own siginfo for the previous action (and a core): it is not raised anew.
// A memory error that needs no action (SIGBUS, BUS_MCEERR_AO) does not recur,
// so it is raised anew, and the process dies of it as with no handler.
void aKernelFaultTakesItsCourse()
{
    auto const fault = crashesBy(
        [] -> void {
            auto const page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
            void * const where = mmap(nullptr, page, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
            if (where != MAP_FAILED) {
                *static_cast<volatile char *>(where) = 1;
            }
        },
        false);
    auto const memoryError = crashesBy(
        [] -> void {
            siginfo_t info{}; // NOLINT(misc-include-cleaner): <signal.h> has it.
            info.si_signo = SIGBUS;
            info.si_code = BUS_MCEERR_AO;
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): syscall(2) is variadic.
            static_cast<void>(syscall(SYS_rt_tgsigqueueinfo, getpid(), gettid(), SIGBUS, &info));
        },
        true);
    std::println("logfmt-test: kernel fault: status={:#x}; memory error: status={:#x}", fault, memoryError);
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFEXITED(fault) && WEXITSTATUS(fault) == kernelSent && "a fault the kernel raised was raised anew");
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFSIGNALED(memoryError) && WTERMSIG(memoryError) == SIGBUS && "a memory error that needs no action left the process going");
}

// The writer is a thread of ours named log-writer, so that /proc tells it
// from the threads that log.
void theWriterIsNamed()
{
    bool named = false;
    for (int i = 0; i < steps && !named; i++) {
        named = std::ranges::any_of(
            tasks(getpid()), [](const std::string & task) -> bool { return firstLine(task + "/comm") == "log-writer"; });
        std::this_thread::yield();
    }
    assert(named && "no thread of ours is named log-writer");
}

// The log writer holds no lock while our stderr's reader holds up its
// write: a thread that writes to stderr itself (Nix's logger, gRPC's) then
// waits in a write of its own, not on a lock behind the writer. With our
// stderr a full pipe and the writer found asleep writing a line, another
// thread writes with stdio: it must be found asleep writing, not on a
// futex three readings running.
void aStalledWriterHoldsNoLock()
{
    constexpr size_t chunkBytes = 65536;
    std::array<int, 2> err{};
    assert(pipe2(err.data(), O_CLOEXEC) == 0);
    auto const [errRead, errWrite] = err;
    std::string const room(static_cast<size_t>(fcntl(errWrite, F_GETPIPE_SZ)), '\0'); // NOLINT(cppcoreguidelines-pro-type-vararg)
    // NOLINTNEXTLINE(misc-include-cleaner): ssize_t comes from <sys/types.h>.
    assert(write(errWrite, room.data(), room.size()) == static_cast<ssize_t>(room.size()));
    nixgrpc::flushLog();
    int const ourStderr = fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0); // NOLINT(cppcoreguidelines-pro-type-vararg)
    assert(ourStderr >= 0 && dup2(errWrite, STDERR_FILENO) >= 0);
    // No assertion may fail while our stderr is the pipe.
    logLine(LogLevel::info, {{"event", "held"}});
    auto const writerWrites = [] -> bool {
        return std::ranges::any_of(tasks(getpid()), [](const std::string & task) -> bool {
            return firstLine(task + "/comm") == "log-writer" && writesToStderr(task);
        });
    };
    bool writerHeld = false;
    for (int i = 0; i < steps && !writerHeld; i++) {
        writerHeld = writerWrites();
        std::this_thread::yield();
    }
    std::atomic<int> otherTid = 0;
    std::thread other([&] -> void {
        otherTid = gettid();
        static_cast<void>(std::fputs("logfmt-test: direct\n", stderr));
    });
    bool writes = false;
    bool locked = false;
    int onAFutex = 0;
    for (int i = 0; writerHeld && i < steps && !writes && !locked; i++) {
        auto const task = "/proc/self/task/" + std::to_string(otherTid);
        writes = otherTid != 0 && writesToStderr(task);
        onAFutex = otherTid != 0 && waitsOnAFutex(task) ? onAFutex + 1 : 0;
        locked = onAFutex == 3;
        std::this_thread::yield();
    }
    std::string stalled;
    std::thread reader([&] -> void {
        std::array<char, chunkBytes> chunk{};
        for (ssize_t got = 0; (got = read(errRead, chunk.data(), chunk.size())) > 0;) {
            stalled.append(chunk.data(), static_cast<size_t>(got));
        }
    });
    other.join();
    nixgrpc::flushLog();
    dup2(ourStderr, STDERR_FILENO);
    close(ourStderr);
    close(errWrite);
    reader.join();
    close(errRead);
    std::println("logfmt-test: no lock: writerHeld={} writes={} locked={}", writerHeld, writes, locked);
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    assert(writerHeld && "the log writer was never found writing to the full pipe");
    assert(writes && !locked && "a thread writing to stderr waited on a lock behind the log writer");
    assert(stalled.contains("event=held") && stalled.contains("logfmt-test: direct"));
}

// Each of a few threads logs its lines numbered in order; on our stderr, a
// file, each thread's lines must come in that order. How the threads' lines
// interleave is not asked: the order they were queued in, which no caller
// chose.
void aThreadsLinesKeepTheirOrder()
{
    constexpr int threadsLogging = 4;
    constexpr int linesPerThread = 1000;
    std::string unique = (std::filesystem::temp_directory_path() / "logfmt-test-XXXXXX").string();
    assert(mkdtemp(unique.data()) != nullptr);
    auto const file = std::filesystem::path(unique) / "stderr";
    nixgrpc::flushLog();
    int const ourStderr = fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0); // NOLINT(cppcoreguidelines-pro-type-vararg)
    int const out = open(file.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0600); // NOLINT(cppcoreguidelines-pro-type-vararg)
    assert(ourStderr >= 0 && out >= 0 && dup2(out, STDERR_FILENO) >= 0);
    {
        std::vector<std::jthread> threads;
        threads.reserve(threadsLogging);
        for (int thread = 0; thread < threadsLogging; thread++) {
            threads.emplace_back([thread] -> void {
                for (int seq = 0; seq < linesPerThread; seq++) {
                    logLine(LogLevel::info, {{"event", "ordered"}, {"thread", std::to_string(thread)}, {"n", std::to_string(seq)}});
                }
            });
        }
    }
    nixgrpc::flushLog();
    dup2(ourStderr, STDERR_FILENO);
    close(out);
    close(ourStderr);
    std::ifstream lines(file);
    std::map<std::string, int> next;
    int count = 0;
    bool inOrder = true;
    for (std::string line; std::getline(lines, line);) {
        std::string_view const threadKey = " thread=";
        std::string_view const seqKey = " n=";
        auto const thread = line.substr(line.find(threadKey) + threadKey.size(), 1);
        auto const seq = std::stoi(line.substr(line.find(seqKey) + seqKey.size()));
        inOrder = inOrder && seq == next[thread];
        next[thread] = seq + 1;
        count++;
    }
    std::filesystem::remove_all(unique);
    assert(inOrder && "a thread's lines came out of the order it logged them in");
    assert(count == threadsLogging * linesPerThread && "a line logged is missing");
}

// A line logged while the process leaves, once the writer's exit handler
// has told the writer the queue is all there is but before the writer has
// written it, goes out after what was queued. A child starts its writer,
// makes its stderr a full pipe that nobody reads, logs, and leaves by exit,
// whose exit handler then waits to join the writer, held up by the pipe. A
// thread of the child finds it so, asleep on a futex, says so, and logs a
// line; once that thread is gone or asleep, the pipe is read. The line must
// come after every line queued before.
void aLineLoggedWhileTheQueueDrainsGoesAfterIt()
{
    constexpr int linesQueued = 1000;
    constexpr size_t chunkBytes = 4096;
    std::array<int, 2> err{};
    std::array<int, 2> said{};
    assert(pipe2(err.data(), O_CLOEXEC) == 0 && pipe2(said.data(), O_CLOEXEC) == 0);
    auto const [errRead, errWrite] = err;
    auto const [saidRead, saidWrite] = said;
    std::string const room(static_cast<size_t>(fcntl(errWrite, F_GETPIPE_SZ)), '\0'); // NOLINT(cppcoreguidelines-pro-type-vararg)
    // NOLINTNEXTLINE(misc-include-cleaner): ssize_t comes from <sys/types.h>.
    assert(write(errWrite, room.data(), room.size()) == static_cast<ssize_t>(room.size()));
    static_cast<void>(std::fflush(stdout)); // a child that exits would write it again
    pid_t const child = fork();
    assert(child >= 0);
    if (child == 0) {
        dup2(errWrite, STDERR_FILENO);
        // Registered before the writer's own exit handler, so run after it.
        static std::thread late;
        static_cast<void>(std::atexit([] -> void {
            if (late.joinable()) {
                late.join();
            }
        }));
        nixgrpc::startLogWriter(longGrace);
        for (int seq = 0; seq < linesQueued; seq++) {
            logLine(LogLevel::info, {{"event", "queued"}, {"n", std::to_string(seq)}});
        }
        static std::atomic<bool> leaving = false;
        late = std::thread([main = "/proc/self/task/" + std::to_string(gettid()), saidWrite] -> void {
            bool found = false;
            for (int i = 0; i < steps && !found; i++) {
                found = leaving && waitsOnAFutex(main);
                std::this_thread::yield();
            }
            pid_t const tid = found ? gettid() : 0;
            static_cast<void>(write(saidWrite, &tid, sizeof tid));
            logLine(LogLevel::info, {{"event", "drainlate"}});
        });
        leaving = true;
        std::exit(0); // NOLINT(concurrency-mt-unsafe): what is tested, a normal exit.
    }
    close(errWrite);
    close(saidWrite);
    fcntl(saidRead, F_SETFL, O_NONBLOCK); // NOLINT(cppcoreguidelines-pro-type-vararg)
    pid_t tid = 0;
    bool told = false;
    // Each reading waits a millisecond at most for the word.
    pollfd word{.fd = saidRead, .events = POLLIN, .revents = 0}; // NOLINT(misc-include-cleaner): <poll.h> has it.
    for (int i = 0; i < steps && !told; i++) {
        static_cast<void>(poll(&word, 1, 1));
        told = read(saidRead, &tid, sizeof tid) == sizeof tid;
    }
    close(saidRead);
    bool const found = told && tid > 0;
    if (!told) {
        kill(child, SIGKILL);
    }
    // Gone once its line is queued, or asleep writing it.
    auto const late = "/proc/" + std::to_string(child) + "/task/" + std::to_string(tid);
    bool settled = false;
    for (int i = 0; found && i < steps && !settled; i++) {
        auto const now = state(late);
        settled = now == 'S' || now == '?' || now == 'Z';
        std::this_thread::yield();
    }
    std::string text;
    std::array<char, chunkBytes> chunk{};
    for (ssize_t got = 0; (got = read(errRead, chunk.data(), chunk.size())) > 0;) {
        text.append(chunk.data(), static_cast<size_t>(got));
    }
    close(errRead);
    int status = 0;
    waitpid(child, &status, 0);
    auto const last = text.find("event=queued n=" + std::to_string(linesQueued - 1));
    auto const drainLate = text.find("event=drainlate");
    std::println(
        "logfmt-test: logged while the queue drains: found={} settled={} status={:#x} last={} late={}", found, settled,
        status, last != std::string::npos, drainLate != std::string::npos);
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    assert(found && settled && "the child was not found leaving, its writer held up");
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    assert(last != std::string::npos && drainLate != std::string::npos && "a line is missing");
    assert(last < drainLate && "a line logged while the queue drained went out before it");
}

} // namespace

auto main() -> int
try {
    leavesWithItsLines(
        [] -> void {
            std::exit(0); // NOLINT(concurrency-mt-unsafe): what is tested, a normal exit.
        },
        0,
        " n=3\nleft\n");
    leavesWithItsLines(
        [] -> void {
            nixgrpc::flushLog();
            std::_Exit(flushed);
        },
        flushed,
        " n=2\n");
    for (int const sig : {SIGABRT, SIGSEGV, SIGBUS, SIGFPE, SIGILL}) {
        leavesWithItsLines([sig] -> void { static_cast<void>(::raise(sig)); }, sig, " n=2\n");
    }
    // Its stderr is full and nobody reads it: the crash waits out its grace
    // with no line written, or somewhat longer, and ends.
    aCrashEnds(Held::byAFullPipe, shortGrace);
    aCrashWaitsForAWriterThatWrites();
    // The writer has written every line and sleeps when the exit begins:
    // the exit must wake it.
    leavesWithItsLines(
        [] -> void {
            nixgrpc::flushLog();
            std::exit(0); // NOLINT(concurrency-mt-unsafe): what is tested, a normal exit.
        },
        0,
        " n=3\nleft\n");
    aLineWithNoThreadForItsWriterIsWritten();
    aKernelFaultTakesItsCourse();
    aLineLoggedWhileTheQueueDrainsGoesAfterIt();
    // Last: it starts our own writer.
    nixgrpc::startLogWriter(longGrace);
    aThreadsLinesKeepTheirOrder();
    theWriterIsNamed();
    aStalledWriterHoldsNoLock();
    aForkedChildLogsOnlyItsOwn();
    return 0;
} catch (std::exception &) {
    return 1;
}
