#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <functional>
#include <string>
#include <string_view>
#include <utility>

#include <fcntl.h>
#include <poll.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): SIGPIPE is POSIX, not in <csignal>.
#include <sys/ucontext.h> // NOLINT(misc-include-cleaner): ucontext_t's header differs per platform
#include <sys/wait.h>
#include <unistd.h>

#include <nix/util/file-descriptor.hh>

#include "logfmt.hh"
#include "push.hh"

namespace {

// A build log must not wait for a child that does not read its stdin.
void aLogDoesNotWaitForTheChild()
{
    constexpr int logs = 5000; // more than a pipe holds
    constexpr std::chrono::seconds prompt{1};
    nixgrpc::PushProcess push({"sleep", "2"});
    auto const before = std::chrono::steady_clock::now();
    for (int i = 0; i < logs; i++) {
        push.pushLog("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-" + std::to_string(i) + ".drv");
    }
    assert(std::chrono::steady_clock::now() - before < prompt);
}

// How long a step that must not wait for our stderr is waited for.
constexpr std::chrono::seconds patience{20};
// One line of the child with no end: more than its pipe holds, of a letter
// that no line of ours has.
constexpr size_t longLine = size_t{1} << 17U;

// As niks3 push, the child writes to its stderr before each ack: a line,
// with a NUL byte in it; one line of `longLine` letters with no end; that
// line's end and another line in ONE write, so that one read holds two
// newlines (the printf of the system, whose output to a pipe goes out when
// it ends, not the shell's, which writes at each newline); a fourth line;
// and, once its stdin ends, a last line with no newline.
constexpr std::string_view pushChild =
    R"(read -r _; printf 'upl\000ading 1\n' >&2; echo '{"id":1,"status":"ok"}';)"
    R"(read -r _; q=qqqqqqqq; i=0; while [ "$i" -lt 14 ]; do q=$q$q; i=$((i+1)); done;)"
    R"( printf %s "$q" >&2; echo '{"id":2,"status":"ok"}';)"
    R"(read -r _; env printf '\nuploading 3\n' >&2; echo '{"id":3,"status":"ok"}';)"
    R"(read -r _; echo 'uploading 4' >&2; echo '{"id":4,"status":"ok"}';)"
    R"(read -r _; printf last >&2)";

// A second child: a whole line and a part of the next in ONE write (the
// system's printf again); then that line's end, and its stderr ends after
// a newline.
constexpr std::string_view partChild =
    R"(read -r _; env printf 'whole\npart' >&2; echo '{"id":1,"status":"ok"}';)"
    R"(read -r _; echo ' end' >&2; echo '{"id":2,"status":"ok"}')";

// How many threads took SIGUSR1.
std::atomic<int> interrupted{0}; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables): a signal handler's

// Restarts no system call: a read it interrupts fails with EINTR. From its
// return on the thread that took the signal has it blocked, so that the
// next one goes to another thread.
// NOLINTBEGIN(misc-include-cleaner): <signal.h> and <sys/ucontext.h> have them.
void interruptOnce(int signo, siginfo_t * /*info*/, void * context)
{
    static_cast<void>(sigaddset(&static_cast<ucontext_t *>(context)->uc_sigmask, signo));
    interrupted.fetch_add(1);
}

// SIGUSR1 blocked (SIG_BLOCK) or open (SIG_UNBLOCK) in the calling thread,
// and so in every thread it starts from then on.
auto maskInterrupts(int how) -> bool
{
    sigset_t usr1{};
    static_cast<void>(sigemptyset(&usr1));
    static_cast<void>(sigaddset(&usr1, SIGUSR1));
    return pthread_sigmask(how, &usr1, nullptr) == 0;
}

// SIGUSR1 gets that handler, blocked in the calling thread.
auto handleInterrupts() -> bool
{
    struct sigaction act{};
    act.sa_sigaction = interruptOnce;
    act.sa_flags = SA_SIGINFO;
    return sigaction(SIGUSR1, &act, nullptr) == 0 && maskInterrupts(SIG_BLOCK);
}

// One signal to the process for each of the push's two threads, once they
// had time to come to sleep in their reads: true once two threads took one.
auto interruptsBothReaders() -> bool
{
    constexpr int toSleepMs = 200;
    static_cast<void>(poll(nullptr, 0, toSleepMs));
    for (int taken = 0; taken < 2; taken++) {
        if (kill(getpid(), SIGUSR1) != 0) {
            return false;
        }
        auto const until = std::chrono::steady_clock::now() + patience;
        while (interrupted.load() <= taken && std::chrono::steady_clock::now() < until) {
            static_cast<void>(poll(nullptr, 0, 1));
        }
        if (interrupted.load() <= taken) {
            return false;
        }
    }
    return true;
}
// NOLINTEND(misc-include-cleaner)

// Our stderr becomes a pipe that is full and that nobody reads: whoever
// writes to it sleeps until the read side, returned, is read.
auto stallStderr() -> nix::AutoCloseFD
{
    nix::Pipe err;
    err.create();
    // NOLINTBEGIN(cppcoreguidelines-pro-type-vararg,misc-include-cleaner): <fcntl.h> has them.
    if (fcntl(err.writeSide.get(), F_SETFL, O_NONBLOCK) == -1) {
        std::_Exit(1);
    }
    size_t room = 0;
    while (::write(err.writeSide.get(), ".", 1) == 1) {
        room++;
    }
    if (room == 0 || fcntl(err.writeSide.get(), F_SETFL, 0) == -1 || dup2(err.writeSide.get(), STDERR_FILENO) == -1) {
        std::_Exit(1);
    }
    // NOLINTEND(cppcoreguidelines-pro-type-vararg,misc-include-cleaner)
    return std::move(err.readSide);
}

// Reads our stderr into `said` until `there` holds: false if it does not
// within `patience`.
auto arrives(int from, std::string & said, const std::function<bool()> & there) -> bool
{
    constexpr size_t chunkBytes = 65536;
    auto const until = std::chrono::steady_clock::now() + patience;
    std::string chunk(chunkBytes, '\0');
    while (!there()) {
        auto const left = std::chrono::duration_cast<std::chrono::milliseconds>(until - std::chrono::steady_clock::now());
        // NOLINTBEGIN(misc-include-cleaner): <poll.h> has them.
        pollfd waits{.fd = from, .events = POLLIN, .revents = 0};
        if (left.count() <= 0 || poll(&waits, 1, static_cast<int>(left.count())) != 1) {
            return false;
        }
        // NOLINTEND(misc-include-cleaner)
        auto const got = ::read(from, chunk.data(), chunk.size());
        if (got <= 0) {
            return false;
        }
        said.append(chunk.data(), static_cast<size_t>(got));
    }
    return true;
}

// A push of one path returns: false if it is still waiting after `patience`.
auto returns(nixgrpc::PushProcess & push) -> bool
{
    auto const until = std::chrono::steady_clock::now() + patience;
    try {
        push.pushWait({"/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-pushed"}, [until] -> bool {
            return std::chrono::steady_clock::now() > until;
        });
        return true;
    } catch (std::exception &) {
        return false;
    }
}

using Must = std::function<void(bool, std::string_view)>;

// A second child, once our stderr is read. The part of a line that came
// with a whole line waits for its end: a line of ours logged in between
// does not land inside it. And a stderr that ends after a newline leaves no
// empty line: none is there half a second after the child is gone.
void aPartWaitsAndAnEndLeavesNoLine(const Must & must, int err, std::string & said)
{
    constexpr int afterTheEndMs = 500;
    auto const has = [&](std::string_view text) -> bool { return said.contains(text); };
    {
        nixgrpc::PushProcess push({"sh", "-c", std::string(partChild)});
        must(returns(push), "the second child's push waited");
        must(arrives(err, said, [&] -> bool { return has("\nwhole\n"); }), "the second child's whole line did not arrive");
        nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", "between"}});
        must(
            returns(push) && arrives(err, said, [&] -> bool { return has("\npart end\n"); }),
            "a part of a child's line did not wait for its end");
    }
    constexpr std::string_view exited = " event=niks3_push_exited ";
    auto const bothExited = [&] -> bool {
        auto const first = said.find(exited);
        return first != std::string::npos && said.find(exited, first + 1) != std::string::npos;
    };
    must(arrives(err, said, bothExited), "the second child's end did not arrive");
    static_cast<void>(poll(nullptr, 0, afterTheEndMs));
    nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", "after"}});
    must(
        arrives(err, said, [&] -> bool { return has(" event=after\n"); }) && !has("\n\n"),
        "a child whose stderr ended with a whole line left an empty line");
}

// In a child of the test, whose stderr is stalled and which runs the log
// writer, as the daemon does. It leaves with 0, or says on the test's own
// stderr what did not hold and leaves with 1: nothing here may write to the
// stalled stderr itself, or wait for the log writer, which sleeps there.
[[noreturn]] void pushesWithItsStderrStalled()
{
    nix::AutoCloseFD const ours{fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0)}; // NOLINT(misc-include-cleaner): its header differs per platform
    auto const must = [&](bool held, std::string_view what) -> void {
        if (!held) {
            std::string const line = "push-test: " + std::string(what) + "\n";
            static_cast<void>(::write(ours.get(), line.data(), line.size()));
            std::_Exit(1);
        }
    };
    must(handleInterrupts(), "the signal's handler or mask could not be set");
    auto const err = stallStderr();
    nixgrpc::startLogWriter(patience);
    std::string said;
    auto const has = [&](std::string_view text) -> bool { return said.contains(text); };
    {
        nixgrpc::PushProcess push({"sh", "-c", std::string(pushChild)});
        // The signal is open only in the two threads the first push starts.
        // NOLINTNEXTLINE(misc-include-cleaner): their header differs per platform
        must(maskInterrupts(SIG_UNBLOCK) && returns(push) && maskInterrupts(SIG_BLOCK), "the first push waited for a stderr that nobody reads");
        must(returns(push), "the second push waited for a stderr that nobody reads");
        must(
            arrives(err.get(), said, [&] -> bool { return static_cast<size_t>(std::ranges::count(said, 'q')) >= longLine / 2; }),
            "a line of the child with no end waits for its end");
        must(returns(push), "the third push waited");
        must(
            arrives(err.get(), said, [&] -> bool { return has("\nuploading 3\n"); }),
            "a whole line of the child did not arrive while the child runs");
        // The child waits for its fourth request: the thread that copies
        // its stderr and the one that reads its acks sleep in their reads,
        // and each has one interrupted. The copy must go on.
        must(interruptsBothReaders(), "no thread of the push took the signal");
        must(returns(push), "the fourth push waited");
        must(
            arrives(err.get(), said, [&] -> bool { return has("\nuploading 4\n"); }),
            "a read of the child's stderr that a signal interrupted ended the copy");
    }
    must(
        arrives(err.get(), said, [&] -> bool { return has("last\n") && has(" event=niks3_push_exited "); }),
        "the child's last line, left without a newline, did not arrive with one");
    auto const started = said.find(" event=niks3_push_started ");
    auto const lines = said.find("\nupl" + std::string(1, '\0') + "ading 1\n" + std::string(longLine, 'q') + "\nuploading 3\n");
    must(
        started != std::string::npos && lines != std::string::npos && started < lines,
        "the child's lines are not on our stderr as it wrote them");
    aPartWaitsAndAnEndLeavesNoLine(must, err.get(), said);
    std::_Exit(0);
}

// A stderr that nobody reads holds up no push, though the child logs before
// each ack: the child's stderr is a pipe of its own, and its lines reach
// ours through the log writer, as it wrote them and in its order.
void aStalledStderrHoldsUpNoPushWait()
{
    auto const child = fork();
    assert(child >= 0);
    if (child == 0) {
        try {
            pushesWithItsStderrStalled();
        } catch (...) {
            std::_Exit(2);
        }
    }
    int status = 0;
    assert(waitpid(child, &status, 0) == child);
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0 && "the child of the test says above what did not hold");
}

// A line logged while no log writer runs is written by its length too: a
// NUL byte does not cut it.
void aLineLoggedWithNoWriterIsWrittenWhole()
{
    std::string const line = std::string("nul") + '\0' + "byte\n";
    nix::Pipe err;
    err.create();
    nix::AutoCloseFD const ours{fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0)};
    assert(ours && dup2(err.writeSide.get(), STDERR_FILENO) != -1);
    nixgrpc::logText(line);
    assert(dup2(ours.get(), STDERR_FILENO) != -1);
    err.writeSide.close();
    std::string got(line.size() + 1, '\0');
    auto const count = ::read(err.readSide.get(), got.data(), got.size());
    assert(count >= 0 && std::string_view(got.data(), static_cast<size_t>(count)) == line && "a line logged with no writer was cut at its NUL byte");
}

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
    // First: it forks, and no test before it may have left a thread.
    aStalledStderrHoldsUpNoPushWait();
    aLineLoggedWithNoWriterIsWrittenWhole();
    aLogDoesNotWaitForTheChild();
    return 0;
} catch (...) {
    return 1;
}
