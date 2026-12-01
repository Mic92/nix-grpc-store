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
#include <optional>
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
#include <sys/stat.h>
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
// One line of the child with no end, of a letter that no line of ours has:
// more than three times what its pipe holds, so that the child's write ends
// only after a read past a pipe's worth of it has been taken.
constexpr size_t longLine = size_t{1} << 19U;

// As niks3 push, the child writes to its stderr before each ack: a line,
// with a NUL byte in it; one line of `longLine` letters with no end; that
// line's end and another line in ONE write, so that one read holds two
// newlines (the printf of the system, whose output to a pipe goes out when
// it ends, not the shell's, which writes at each newline); a fourth line;
// and, once its stdin ends, a last line with no newline.
constexpr std::string_view pushChild =
    R"(read -r _; printf 'upl\000ading 1\n' >&2; echo '{"id":1,"status":"ok"}';)"
    R"(read -r _; q=qqqqqqqq; i=0; while [ "$i" -lt 16 ]; do q=$q$q; i=$((i+1)); done;)"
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

// One signal to the process for the push's reader, once it had time to come
// to sleep in its wait: true once it took it.
auto interruptsTheReader() -> bool
{
    constexpr int toSleepMs = 200;
    static_cast<void>(poll(nullptr, 0, toSleepMs));
    if (kill(getpid(), SIGUSR1) != 0) {
        return false;
    }
    auto const until = std::chrono::steady_clock::now() + patience;
    while (interrupted.load() == 0 && std::chrono::steady_clock::now() < until) {
        static_cast<void>(poll(nullptr, 0, 1));
    }
    return interrupted.load() != 0;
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
        // The signal is open only in the thread the first push starts.
        // NOLINTNEXTLINE(misc-include-cleaner): their header differs per platform
        must(maskInterrupts(SIG_UNBLOCK) && returns(push) && maskInterrupts(SIG_BLOCK), "the first push waited for a stderr that nobody reads");
        must(returns(push), "the second push waited for a stderr that nobody reads");
        // The child's line with no end is all read by now; it waits for its
        // end, and a line of ours logged now comes before it.
        nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", "between"}});
        must(
            arrives(err.get(), said, [&] -> bool { return has(" event=between\n"); }) && !has("q"),
            "a line of the child with no end did not wait for its end");
        must(returns(push), "the third push waited");
        must(
            arrives(err.get(), said, [&] -> bool { return has("\nuploading 3\n"); }),
            "a whole line of the child did not arrive while the child runs");
        // The child waits for its fourth request: the thread that reads its
        // stderr and its acks sleeps in its wait, and has it interrupted.
        // The copy must go on.
        must(interruptsTheReader(), "no thread of the push took the signal");
        must(returns(push), "the fourth push waited");
        must(
            arrives(err.get(), said, [&] -> bool { return has("\nuploading 4\n"); }),
            "a wait for the child's stderr that a signal interrupted ended the copy");
    }
    must(
        arrives(err.get(), said, [&] -> bool { return has("last\n") && has(" event=niks3_push_exited "); }),
        "the child's last line, left without a newline, did not arrive with one");
    auto const started = said.find(" event=niks3_push_started ");
    auto const first = said.find("\nupl" + std::string(1, '\0') + "ading 1\n");
    auto const lines = said.find("\n" + std::string(longLine, 'q') + "\nuploading 3\n");
    must(
        started != std::string::npos && first != std::string::npos && lines != std::string::npos && started < first && first < lines,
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

// At a limit of threads (EAGAIN) a push works on: one thread reads the
// child's acks and its stderr, and the push needs no other; and where that
// reader cannot start, the push fails to its caller and leaves no child
// behind, so the next push starts another. A child of the test, in a user
// namespace of its own, where the limit on its user's tasks counts its own,
// is first checked to have room for two more tasks and no third, or the
// test is skipped (exit 77). One task short of the reader, its pushWait must
// fail, and no child of it may be left; at three tasks (itself, the push
// child and the reader) the next pushWait must return, and the push child's
// line must reach its stderr. The test waits for its child as exitedUnstuck
// does.
auto aPushAtTheLimitOfThreadsWorks() -> bool
{
    constexpr int returned = 0;
    constexpr int setupFailed = 2;
    constexpr int secondFailed = 3;
    constexpr int childLeft = 4;
    constexpr int firstReturned = 5;
    constexpr int skipped = 77;
    constexpr rlim_t tasks = 3;
    std::string unique = (std::filesystem::temp_directory_path() / "push-test-XXXXXX").string();
    if (mkdtemp(unique.data()) == nullptr) {
        throw std::system_error(errno, std::generic_category(), "mkdtemp");
    }
    auto const file = std::filesystem::path(unique) / "stderr";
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
        rlimit const noReader{.rlim_cur = tasks - 1, .rlim_max = tasks};
        if (setrlimit(RLIMIT_NPROC, &noReader) != 0) {
            std::_Exit(setupFailed);
        }
        nixgrpc::PushProcess push(nixgrpc::PushProcess::Argv{
            "sh",
            "-c",
            R"(while read -r line; do echo Uploading >&2; id=${line#*\"id\":}; printf '{"id":%s,"status":"ok"}\n' "${id%%,*}"; done)"});
        bool firstFailed = false;
        try {
            push.pushWait({"/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-no-reader"}, [] -> bool { return false; });
        } catch (std::system_error &) {
            firstFailed = true;
        }
        if (!firstFailed) {
            std::_Exit(firstReturned);
        }
        if (waitpid(-1, nullptr, WNOHANG) != -1 || errno != ECHILD) {
            std::_Exit(childLeft);
        }
        if (setrlimit(RLIMIT_NPROC, &limit) != 0) {
            std::_Exit(setupFailed);
        }
        try {
            push.pushWait({"/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-at-the-limit"}, [] -> bool { return false; });
        } catch (std::exception &) {
            std::_Exit(secondFailed);
        }
        std::_Exit(returned);
    }
    int status = 0;
    bool const exited = exitedUnstuck(child, status);
    auto const text = contents(file);
    std::filesystem::remove_all(unique);
    int const code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    if (code == skipped) {
        std::println("push-test: at the limit of threads: skipped, no user namespace or limit as taken");
        return false;
    }
    std::println("push-test: at the limit of threads: stuck={} status={:#x} uploading={}", !exited, status, text.contains("Uploading"));
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    assert(exited && "a child of the test waited for good");
    assert(code != firstReturned && "a push one task short of its reader returned");
    assert(code != childLeft && "a push whose reader could not start left its child");
    assert(code == returned && "a push at the limit of threads did not return");
    assert(text.contains("Uploading") && "the push child's line at the limit of threads is missing");
    return true;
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

// A child that exits and leaves a process holding its stderr (niks3's token
// command inherits niks3's stderr and may outlive it) has its last line,
// left without a newline, on our stderr with one before its exit: that
// process holds up neither. The test plays that process with a sleep the
// child starts, and ends it before the push goes.
void aChildsLastLineComesBeforeItsExit()
{
    std::string unique = (std::filesystem::temp_directory_path() / "push-test-XXXXXX").string();
    if (mkdtemp(unique.data()) == nullptr) {
        throw std::system_error(errno, std::generic_category(), "mkdtemp");
    }
    auto const dir = std::filesystem::path(unique);
    auto const file = dir / "stderr";
    auto const holder = dir / "holder";
    nix::AutoCloseFD const ourStderr{fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0)}; // NOLINT(cppcoreguidelines-pro-type-vararg)
    nix::AutoCloseFD const out{::open(file.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600)}; // NOLINT(cppcoreguidelines-pro-type-vararg)
    assert(ourStderr && out);
    assert(dup2(out.get(), STDERR_FILENO) != -1);
    constexpr std::string_view exited = " event=niks3_push_exited ";
    std::string text;
    {
        nixgrpc::PushProcess push(nixgrpc::PushProcess::Argv{
            "sh", "-c", R"(sleep 2147483647 > /dev/null & echo $! > "$0"; read -r _; printf Leaving >&2)", holder.string()});
        auto const until = std::chrono::steady_clock::now() + patience;
        try {
            push.pushWait({"/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-leaving"}, [until] -> bool {
                return std::chrono::steady_clock::now() > until;
            });
        } catch (std::exception &) { // NOLINT(bugprone-empty-catch): the child exits on the request
        }
        for (int step = 0; step < dropWithin && !text.contains(exited); step++) {
            text = contents(file);
            std::this_thread::yield();
        }
        std::istringstream pids(contents(holder));
        for (int pid = 0; pids >> pid;) {
            kill(pid, SIGKILL);
        }
    }
    assert(dup2(ourStderr.get(), STDERR_FILENO) != -1);
    std::filesystem::remove_all(dir);
    auto const last = text.find("Leaving\n");
    auto const end = text.find(exited);
    std::println("push-test: last line before exit: last={} exit={}", last, end);
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    assert(end != std::string::npos && "the child's exit is missing from our stderr");
    assert(last != std::string::npos && last < end && "the child's last line did not come before its exit");
}

// The state of a process of ours, or '?' where it is gone or not yet known.
auto processState(const std::string & pid) -> char
{
    std::string const line = firstLine("/proc/" + pid + "/stat");
    auto const end = line.rfind(')');
    return end != std::string::npos && end + 2 < line.size() ? line.at(end + 2) : '?';
}

// The pid the child wrote, or none before it did.
auto pidIn(const std::filesystem::path & file) -> std::optional<std::string>
{
    auto const text = contents(file);
    auto const end = text.find('\n');
    if (end == std::string::npos || end == 0) {
        return std::nullopt;
    }
    return text.substr(0, end);
}

// The test's own hold on the child's stderr pipe, for
// aWriterLeftHoldingStderrIsCopiedNoFurther's hook.
int heldStderr = -1; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables): written by the test, read by the reader's hook
// The bytes that hook wrote into the pipe; less than its lines, or none, and
// the test tells nothing.
std::atomic<long> lateWritten = -1; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables): written by the reader's hook

// A process the child leaves holding its stderr (niks3's token command
// inherits niks3's stderr and may outlive it) has what it wrote by the
// child's reaping copied, and no more: the copy after the reaping, under the
// State lock, ends at what the pipe held then. The test holds the pipe
// itself, opened from the child's fd 2 while the child waits on `goFifo`,
// and plays that process: once the child is reaped and what the pipe holds
// is measured (PushProcess::afterStderrMeasured), it writes lateLines
// lines there, and must have written them all. The child acks once
// `cancelled` opens the gate, which holds the reader in that ack; then it
// writes its own lines, earlyLines of them, more than a read takes, and
// exits, and `cancelled` returns once it is a zombie. So the pipe holds some
// of them when it is measured. Every early line must reach our stderr, and
// no late one.
void aWriterLeftHoldingStderrIsCopiedNoFurther()
{
    constexpr int earlyLines = 1000; // about 9 KB: more than a read of 4096
    constexpr int lateLines = 10;
    std::string unique = (std::filesystem::temp_directory_path() / "push-test-XXXXXX").string();
    if (mkdtemp(unique.data()) == nullptr) {
        throw std::system_error(errno, std::generic_category(), "mkdtemp");
    }
    auto const dir = std::filesystem::path(unique);
    auto const file = dir / "stderr";
    auto const goFifo = dir / "go";
    auto const childPid = dir / "child-pid";
    assert(mkfifo(goFifo.c_str(), 0600) == 0);
    nix::AutoCloseFD const ourStderr{fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0)}; // NOLINT(cppcoreguidelines-pro-type-vararg)
    nix::AutoCloseFD const out{::open(file.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600)}; // NOLINT(cppcoreguidelines-pro-type-vararg)
    assert(ourStderr && out);
    assert(dup2(out.get(), STDERR_FILENO) != -1);
    std::string status;
    bool opened = false;
    bool held = false;
    {
        nixgrpc::PushProcess push(nixgrpc::PushProcess::Argv{
            "sh",
            "-c",
            R"(echo $$ > "$0"; read -r line; read -r _ < "$1"; id=${line#*\"id\":}; printf '{"id":%s,"status":"ok"}\n' "${id%%,*}"; seq -f 'early %.0f' 0 "$2" >&2; exit)",
            childPid.string(),
            goFifo.string(),
            std::to_string(earlyLines - 1)});
        bool asked = false;
        auto const cancelled = [&] -> bool {
            if (asked) {
                return false;
            }
            asked = true;
            for (int step = 0; step < dropWithin && !pidIn(childPid); step++) {
                std::this_thread::yield();
            }
            if (auto const pid = pidIn(childPid)) {
                heldStderr = ::open(("/proc/" + *pid + "/fd/2").c_str(), O_WRONLY | O_NONBLOCK | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg)
            }
            held = heldStderr >= 0;
            int gateFd = -1;
            for (int step = 0; step < dropWithin && gateFd < 0; step++) {
                gateFd = ::open(goFifo.c_str(), O_WRONLY | O_NONBLOCK | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg)
                if (gateFd < 0) {
                    std::this_thread::yield();
                }
            }
            if (gateFd < 0) {
                // The child never came to read the gate: it is ended, so
                // that the push fails rather than waits for it for good.
                if (auto const pid = pidIn(childPid)) {
                    static_cast<void>(::kill(std::stoi(*pid), SIGKILL));
                }
                return false;
            }
            opened = true;
            {
                nix::AutoCloseFD const gate{gateFd};
                nix::writeFull(gate.get(), "\n", false);
            }
            // A zombie: exited, its lines written, and not reaped, so the
            // reader is still held. It exits once it has written them.
            for (auto const pid = pidIn(childPid); pid && processState(*pid) != 'Z';) {
                std::this_thread::yield();
            }
            return false;
        };
        nixgrpc::PushProcess::afterStderrMeasured = [] -> void {
            std::string late;
            for (int seq = 0; seq < lateLines; seq++) {
                late += "late " + std::to_string(seq) + "\n";
            }
            lateWritten = ::write(heldStderr, late.data(), late.size());
        };
        try {
            push.pushWait({"/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-writer-left"}, cancelled);
            status = "ok";
        } catch (std::exception & err) {
            status = err.what();
        }
    }
    nixgrpc::PushProcess::afterStderrMeasured = nullptr;
    long const wroteLate = lateWritten.exchange(-1);
    if (heldStderr >= 0) {
        ::close(heldStderr);
        heldStderr = -1;
    }
    assert(dup2(ourStderr.get(), STDERR_FILENO) != -1);
    auto const text = contents(file);
    std::filesystem::remove_all(dir);
    auto const count = [&](std::string_view key) -> int {
        int found = 0;
        for (size_t at = 0; (at = text.find(key, at)) != std::string::npos; at += key.size()) {
            found++;
        }
        return found;
    };
    int const early = count("early ");
    int const late = count("late ");
    std::string lateText;
    for (int seq = 0; seq < lateLines; seq++) {
        lateText += "late " + std::to_string(seq) + "\n";
    }
    std::println(
        "push-test: a writer left holding stderr: opened={} held={} status={} wroteLate={} early={} late={}",
        opened, held, status, wroteLate, early, late);
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    assert(opened && held && "the child's stderr was not held, or its gate not opened, within the steps");
    assert(std::cmp_equal(wroteLate, lateText.size()) && "the late lines were not written into the pipe after it was measured");
    assert(status == "ok");
    assert(early == earlyLines && "a line the child wrote before it was reaped is missing from our stderr");
    assert(late == 0 && "the reader copied on past what the pipe held when the child was reaped");
}

} // namespace

// Nix's startProcess() never frees the logger it makes for the child.
extern "C" auto __lsan_default_suppressions() -> const char * // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
{
    return "leak:libnixutil";
}

// With "at-the-limit", only the tests at a limit of threads, its own test
// (exit 77 where both are skipped); otherwise every other test.
auto main(int argc, char ** argv) -> int // NOLINT(misc-const-correctness): main's own signature
try {
    // As in the daemon: a child that is gone fails the write.
    (void) ::signal(SIGPIPE, SIG_IGN); // NOLINT(misc-include-cleaner): its header differs per platform
    if (argc == 2 && std::string_view(argv[1]) == "at-the-limit") { // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
        constexpr int skippedTest = 77;
        bool const pushRan = aPushAtTheLimitOfThreadsWorks();
        bool const logRan = aBuildLogAtTheLimitOfThreadsFails();
        return pushRan || logRan ? 0 : skippedTest;
    }
    // First: it forks, and no test before it may have left a thread.
    aStalledStderrHoldsUpNoPushWait();
    aLineLoggedWithNoWriterIsWrittenWhole();
    aLogDoesNotWaitForTheChild();
    aChildsLastLineComesBeforeItsExit();
    aWriterLeftHoldingStderrIsCopiedNoFurther();
    return 0;
} catch (...) {
    return 1;
}
