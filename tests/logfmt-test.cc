// The log writer (logfmt.hh). Once it runs, logLine and Dispatcher::Lock
// queue their lines and return, also while the writer is held up at stderr;
// the lines leave in the order they were queued; and the process does not
// leave without them: not by a normal exit, not by flushLog and _Exit (the
// shutdown watchdog's way), not on a fatal signal while stderr has room. A
// fatal signal does not wait for a full stderr, nor for more looks than its
// grace has milliseconds.

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <functional>
#include <string>
#include <string_view>
#include <thread>

#include <poll.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): sigaction is POSIX, not in <csignal>.
#include <stdio.h> // NOLINT(modernize-deprecated-headers): flockfile is POSIX, not in <cstdio>.
#include <sys/wait.h>
#include <unistd.h>

#include "dispatcher.hh"
#include "logfmt.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"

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

// What holds the child's log writer up.
enum class Held : std::uint8_t {
    untilAsleep, // stderr's lock, kept by a thread until the first thread sleeps in `leave`
    byTheLeaver, // stderr's lock, kept by the first thread itself: for good
    byAFullPipe, // a line the pipe cannot hold: for good, nobody reads the pipe
};

// In the child, once its writer runs and before it logs its three lines.
void holdUp(Held held, const std::atomic<bool> & leaving)
{
    if (held == Held::byAFullPipe) {
        logLine(LogLevel::info, {{"fill", std::string(fillBytes, 'x')}});
        return;
    }
    if (held == Held::byTheLeaver) {
        flockfile(stderr);
        return;
    }
    static std::atomic<bool> holds = false;
    std::thread([self = getpid(), &leaving] -> void {
        flockfile(stderr);
        holds = true;
        holds.notify_one();
        while (!leaving || stateOf(self) != 'S') {
            std::this_thread::yield();
        }
        funlockfile(stderr);
    }).detach();
    holds.wait(false);
}

// The child. It starts the log writer with `grace`, holds it up, logs three
// lines, the second through a scheduler's lock, says on `toldWrite` that
// each of them returned, and leaves by `leave`.
[[noreturn]] void logsAndLeaves(
    Held held, std::chrono::milliseconds grace, int toldWrite, const std::function<void()> & leave)
{
    static std::atomic<bool> leaving = false;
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
    holdUp(held, leaving);
    logLine(LogLevel::info, {{"n", "1"}});
    disp.workerGone(worker);
    logLine(LogLevel::info, {{"n", "2"}});
    static_cast<void>(write(toldWrite, "", 1));
    leaving = true;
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

// A child of the test (logsAndLeaves) whose stderr is a pipe that nobody
// reads before the child is gone. Only a child that is held up is waited
// for `heldUpMs`, and then killed.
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
        logsAndLeaves(held, grace, toldWrite, leave);
    }
    close(errWrite);
    close(toldWrite);
    Left left;
    // NOLINTBEGIN(misc-include-cleaner): <poll.h> has them.
    pollfd waits{.fd = toldRead, .events = POLLIN, .revents = 0};
    char byte = 0;
    left.returned = poll(&waits, 1, heldUpMs) == 1 && read(toldRead, &byte, 1) == 1;
    // The child's end of this pipe closes when the child is gone.
    left.gone = left.returned && poll(&waits, 1, heldUpMs) == 1;
    // NOLINTEND(misc-include-cleaner)
    if (!left.gone) {
        kill(child, SIGKILL);
    }
    std::array<char, chunkBytes> chunk{};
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
    // Its stderr is full: the crash does not wait at all.
    aCrashEnds(Held::byAFullPipe, longGrace);
    // Its stderr has room, but the thread that crashes holds the lock the
    // writer needs: the crash waits out its grace, or somewhat longer, and
    // ends.
    aCrashEnds(Held::byTheLeaver, shortGrace);
    // The writer has written every line and sleeps when the exit begins:
    // the exit must wake it.
    leavesWithItsLines(
        [] -> void {
            nixgrpc::flushLog();
            std::exit(0); // NOLINT(concurrency-mt-unsafe): what is tested, a normal exit.
        },
        0,
        " n=3\nleft\n");
    return 0;
} catch (std::exception &) {
    return 1;
}
