#include <cassert>
#include <chrono>
#include <string>

#include <signal.h> // NOLINT(modernize-deprecated-headers): SIGPIPE is POSIX, not in <csignal>.

#include "push.hh"

// The second test reads what our threads do from /proc.
#ifdef __linux__
#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <filesystem>
#include <ios>
#include <optional>
#include <sstream>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <unistd.h>

#include <nix/util/file-descriptor.hh>
#endif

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

#ifdef __linux__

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

auto threads() -> std::vector<std::string>
{
    std::vector<std::string> tids;
    std::error_code error;
    for (std::filesystem::directory_iterator it("/proc/self/task", error), end; !error && it != end; it.increment(error)) {
        tids.push_back(it->path().filename());
    }
    return tids;
}

// A thread of ours sleeps in a write above stderr: only the log writer
// writes there, into the pipe the child drains.
auto aWriteToTheChildSleeps() -> bool
{
    return std::ranges::any_of(threads(), [](const std::string & tid) -> bool {
        auto const descriptor = sleepsWritingTo(task(tid));
        return descriptor && *descriptor > STDERR_FILENO;
    });
}

// A log line that cannot be written holds up the thread that writes it, as
// every logLine does, and nothing else: not the log writer, nor another
// pushLog. The queue fills behind a log writer the child holds up, and a
// first caller drops a log while our stderr is a full pipe that nobody
// reads: it sleeps writing that it did. Then the child reads all it is sent,
// and a second pushLog must return. It does only if the log writer got the
// queue below its bound and the first caller does not hold the queue.
// Otherwise every thread of ours but this one comes to sleep, none in a
// write to the child; read so three times running, the second caller is
// held up. No clock decides: each loop gives up after `steps` steps.
//
// Known limits: a pushLog that spins is never read asleep, and the test
// hangs joining it; an exception while our stderr is the full pipe ends in
// std::terminate, whose message waits for room in that pipe: the test hangs.
void aStalledStderrHoldsUpOnlyItsWriter()
{
    constexpr int steps = 1'000'000; // logs or readings, not a time
    // The child reads nothing until this pipe ends, then all it is sent; the
    // `:` keeps the shell, and with it the ack pipe, until then. The child
    // inherits the read side: startProcess passes on every descriptor not
    // marked close-on-exec.
    nix::Pipe gate;
    gate.create();
    assert(fcntl(gate.readSide.get(), F_SETFD, 0) != -1); // NOLINT(cppcoreguidelines-pro-type-vararg)
    nix::AutoCloseFD const ourStderr{fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0)}; // NOLINT(cppcoreguidelines-pro-type-vararg)
    assert(ourStderr);
    bool firstStalled = false;
    bool secondReturned = false;
    {
        nixgrpc::PushProcess push(
            {"sh", "-c", "read -r _ < \"$0\"; cat > /dev/null; :", "/proc/self/fd/" + std::to_string(gate.readSide.get())});
        // Closing it opens the gate. Declared after `push`, it is closed
        // before `push` ends, which joins a log writer the child may hold up.
        nix::AutoCloseFD shut{std::move(gate.writeSide)};
        auto const log = [&](int number) -> void {
            push.pushLog("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-" + std::to_string(number) + ".drv");
        };
        // The child drains nothing: the log writer comes to sleep writing to it.
        for (int i = 0; i < steps && !aWriteToTheChildSleeps(); i++) {
            log(i);
        }
        // Our stderr becomes a pipe with no room left, which nothing reads
        // until the verdict is in. No assertion may fail while it is: its
        // message would wait for room too.
        nix::Pipe err;
        err.create();
        int const room = fcntl(err.writeSide.get(), F_GETPIPE_SZ); // NOLINT(cppcoreguidelines-pro-type-vararg)
        assert(room > 0);
        std::string nuls(static_cast<size_t>(room), '\0');
        nix::writeFull(err.writeSide.get(), nuls);
        assert(dup2(err.writeSide.get(), STDERR_FILENO) != -1);

        // The first caller logs until the queue is full and its next log
        // drops one: then it sleeps in logLine.
        std::atomic<bool> released = false;
        std::atomic<int> firstTid = 0;
        std::thread first([&] -> void {
            firstTid = gettid();
            for (int i = 0; i < steps && !released; i++) {
                log(i);
            }
        });
        for (int i = 0; i < steps && !firstStalled; i++) {
            firstStalled = firstTid != 0 && sleepsWritingTo(task(std::to_string(firstTid))) == STDERR_FILENO;
            std::this_thread::yield();
        }

        // The child now reads all it is sent.
        shut.close();
        std::atomic<bool> secondDone = false;
        std::string const self = std::to_string(gettid());
        // True once the second caller is done. False once nothing of ours but
        // this thread can move, three readings running (one reading can catch
        // a thread asleep just before another wakes it), or after `steps`.
        auto const doneBeforeAllSleep = [&] -> bool {
            constexpr int sameAnswers = 3;
            int answers = 0;
            for (int i = 0; i < steps && answers < sameAnswers; i++) {
                // The threads before the flag: a thread that moved in between
                // reads as awake, or the flag shows what it did.
                bool const asleep = !aWriteToTheChildSleeps() && std::ranges::all_of(threads(), [&](const std::string & tid) -> bool {
                    return tid == self || task(tid).state == 'S';
                });
                if (secondDone) {
                    return true;
                }
                answers = asleep ? answers + 1 : 0;
                std::this_thread::yield();
            }
            return false;
        };
        std::optional<std::thread> second;
        if (firstStalled) {
            // Until the log writer sleeps again, for want of a log or on the lock.
            static_cast<void>(doneBeforeAllSleep());
            second.emplace([&] -> void {
                log(0);
                secondDone = true;
            });
            secondReturned = doneBeforeAllSleep();
        }

        // Room in our stderr: the first caller goes on, and a second behind it.
        released = true;
        nix::readFull(err.readSide.get(), nuls.data(), nuls.size());
        first.join();
        if (second) {
            second->join();
        }
        dup2(ourStderr.get(), STDERR_FILENO);
    }
    assert(firstStalled && "the first caller did not sleep writing to stderr");
    assert(secondReturned && "a second pushLog waited behind a stalled stderr write");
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
#ifdef __linux__
    aStalledStderrHoldsUpOnlyItsWriter();
#endif
    return 0;
} catch (...) {
    return 1;
}
