#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <functional>
#include <print>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <poll.h>
#include <sched.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): SIGPIPE is POSIX, not in <csignal>.
#include <stdlib.h> // NOLINT(modernize-deprecated-headers): mkdtemp is POSIX, not in <cstdlib>.
#include <sys/resource.h>
#include <sys/syscall.h>
#include <sys/types.h>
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

auto threads() -> std::vector<std::string>
{
    std::vector<std::string> tids;
    std::error_code error;
    for (std::filesystem::directory_iterator it("/proc/self/task", error), end; !error && it != end; it.increment(error)) {
        tids.push_back(it->path().filename());
    }
    return tids;
}

// All of a file, or nothing where it cannot be opened. Opened close-on-exec,
// as firstLine is.
auto contents(const std::filesystem::path & file) -> std::string
{
    constexpr size_t chunkBytes = 4096;
    nix::AutoCloseFD const input{::open(file.c_str(), O_RDONLY | O_CLOEXEC)}; // NOLINT(cppcoreguidelines-pro-type-vararg)
    std::string text;
    std::array<char, chunkBytes> bytes{};
    for (ssize_t got = 0; input && (got = ::read(input.get(), bytes.data(), bytes.size())) > 0;) {
        text.append(bytes.data(), static_cast<size_t>(got));
    }
    return text;
}

// Waits for another thread or process are bounded by this many readings.
constexpr int dropWithin = 1'000'000;

// Two threads start, and a third does not: the limit on tasks counts this
// process's own, from one.
auto twoMoreTasksAndNoThird() -> bool
{
    nix::Pipe hold;
    hold.create();
    auto const sit = [held = hold.readSide.get()] -> void {
        char byte = 0;
        static_cast<void>(::read(held, &byte, 1));
    };
    std::vector<std::thread> sitting;
    bool third = true;
    try {
        sitting.emplace_back(sit);
        sitting.emplace_back(sit);
        try {
            std::thread([] -> void {}).join();
        } catch (std::system_error &) {
            third = false;
        }
    } catch (std::system_error &) {
        third = true; // fewer than two: not the limit this test takes
    }
    hold.writeSide.close();
    for (auto & one : sitting) {
        one.join();
    }
    // A joined thread counts until the kernel lets it go, gone from
    // /proc/self/task.
    constexpr int steps = 1'000'000;
    for (int step = 0; step < steps && threads().size() > 1; step++) {
        std::this_thread::yield();
    }
    return sitting.size() == 2 && !third;
}

// Every thread of the process `pid` asleep on a futex: one that waits on a
// lock or a condition no thread of it will release. A process with a thread
// asleep in anything else, a reader in poll, say, is never read so, though
// it may wait for good too.
auto allOnAFutex(int pid) -> bool
{
    auto const dir = "/proc/" + std::to_string(pid) + "/task";
    std::error_code error;
    bool any = false;
    for (std::filesystem::directory_iterator it(dir, error), end; !error && it != end; it.increment(error)) {
        auto const tid = dir + "/" + it->path().filename().string();
        std::string const line = firstLine(tid + "/stat");
        auto const close = line.rfind(')');
        std::istringstream fields(firstLine(tid + "/syscall"));
        long number = -1;
        if (close == std::string::npos || close + 2 >= line.size() || line.at(close + 2) != 'S' || !(fields >> number) || number != SYS_futex) {
            return false;
        }
        any = true;
    }
    return any && !error;
}

// Waits for the child `pid` of the test by readings: one found with every
// thread asleep on a futex stuckReadings readings running waits for good,
// and is killed. Whether it exited of itself.
auto exitedUnstuck(int pid, int & status) -> bool
{
    constexpr int stuckReadings = 100;
    bool exited = false;
    for (int asleep = 0; !exited && asleep < stuckReadings;) {
        exited = waitpid(pid, &status, WNOHANG) == pid;
        asleep = !exited && allOnAFutex(pid) ? asleep + 1 : 0;
        std::this_thread::yield();
    }
    if (!exited) {
        kill(pid, SIGKILL);
        waitpid(pid, &status, 0);
    }
    return exited;
}

// A build log at a limit of threads fails as any upload of one does, said on
// our stderr: the thread that sends build logs goes on, and the process with
// it. A child of the test, in a user namespace of its own, where the limit on
// its user's tasks counts its own, is first checked to have room for two more
// tasks and no third, or the test is skipped (exit 77). It has room for three
// tasks: itself, the thread that sends build logs, and the push child, and
// none for the thread that reads the child. It sends a build log, waits by
// readings for its failure on its stderr, and exits; it must exit 0, with the
// failure there, not die of the exception that left the sending thread.
auto aBuildLogAtTheLimitOfThreadsFails() -> bool
{
    constexpr int sent = 0;
    constexpr int setupFailed = 2;
    constexpr int noFailure = 3;
    constexpr int skipped = 77;
    constexpr rlim_t tasks = 3;
    std::string unique = (std::filesystem::temp_directory_path() / "push-test-XXXXXX").string();
    if (mkdtemp(unique.data()) == nullptr) {
        throw std::system_error(errno, std::generic_category(), "mkdtemp");
    }
    auto const file = std::filesystem::path(unique) / "stderr";
    auto const drvPath = std::string("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-log-at-the-limit.drv");
    static_cast<void>(std::fflush(stdout)); // a child that exits would write it again
    auto const child = fork();
    assert(child >= 0);
    if (child == 0) {
        int const out = ::open(file.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600); // NOLINT(cppcoreguidelines-pro-type-vararg)
        if (out < 0 || dup2(out, STDERR_FILENO) < 0) {
            std::_Exit(setupFailed);
        }
        rlimit const limit{.rlim_cur = tasks, .rlim_max = tasks};
        if (unshare(CLONE_NEWUSER) != 0 || setrlimit(RLIMIT_NPROC, &limit) != 0 || !twoMoreTasksAndNoThird()) {
            std::_Exit(skipped);
        }
        bool failed = false;
        {
            nixgrpc::PushProcess push(nixgrpc::PushProcess::Argv{"sh", "-c", "while read -r line; do :; done"});
            push.pushLog(drvPath);
            for (int step = 0; step < dropWithin && !failed; step++) {
                failed = contents(file).contains("event=build_log_push_failed drv=" + drvPath);
                std::this_thread::yield();
            }
        }
        std::_Exit(failed ? sent : noFailure);
    }
    int status = 0;
    bool const exited = exitedUnstuck(child, status);
    auto const text = contents(file);
    std::filesystem::remove_all(unique);
    int const code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    if (code == skipped) {
        std::println("push-test: a build log at the limit of threads: skipped, no user namespace or limit as taken");
        return false;
    }
    std::println("push-test: a build log at the limit of threads: stuck={} status={:#x}", !exited, status);
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    assert(exited && "a child of the test waited for good");
    assert(!WIFSIGNALED(status) && "a build log at the limit of threads ended the process");
    assert(code == sent && text.contains("event=build_log_push_failed drv=" + drvPath) && "a build log at the limit of threads did not fail on our stderr");
    return true;
}

} // namespace

// Nix's startProcess() never frees the logger it makes for the child.
extern "C" auto __lsan_default_suppressions() -> const char * // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
{
    return "leak:libnixutil";
}

// With "at-the-limit", only the test at a limit of threads, its own test
// (exit 77 where it is skipped); otherwise every other test.
auto main(int argc, char ** argv) -> int // NOLINT(misc-const-correctness): main's own signature
try {
    // As in the daemon: a child that is gone fails the write.
    (void) ::signal(SIGPIPE, SIG_IGN); // NOLINT(misc-include-cleaner): its header differs per platform
    if (argc == 2 && std::string_view(argv[1]) == "at-the-limit") { // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
        constexpr int skippedTest = 77;
        return aBuildLogAtTheLimitOfThreadsFails() ? 0 : skippedTest;
    }
    // First: it forks, and no test before it may have left a thread.
    aStalledStderrHoldsUpNoPushWait();
    aLineLoggedWithNoWriterIsWrittenWhole();
    aLogDoesNotWaitForTheChild();
    return 0;
} catch (...) {
    return 1;
}
