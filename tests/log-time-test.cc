// A log line's time takes no lock of glibc's. gmtime_r takes glibc's
// time-zone lock, and a child of fork has that lock as the forking moment
// left it: held for good, if another thread held it then. A thread of ours
// reads a time zone from a fifo nobody writes, holding that lock while it
// waits to open it; once it is found so, we fork, and the child logs. Its
// line must go out, and its time be the one gmtime_r gives for the clock the
// line reads, read before and after.

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <print>
#include <sstream>
#include <string>
#include <thread>

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#include <signal.h> // NOLINT(modernize-deprecated-headers): kill is POSIX, not in <csignal>.
#include <stdlib.h> // NOLINT(modernize-deprecated-headers): mkdtemp, setenv, WIFEXITED are POSIX.
#include <time.h> // NOLINT(modernize-deprecated-headers): tzset, gmtime_r are POSIX, not in <ctime>.

#include "logfmt.hh"

namespace {

// Waits for another task are bounded by this many readings, not a clock.
constexpr int steps = 1'000'000;

auto firstLine(const std::string & path) -> std::string
{
    std::ifstream file(path);
    std::string line;
    std::getline(file, line);
    return line;
}

// Whether the task sleeps inside the system call `number`.
auto sleepsIn(const std::string & task, long number) -> bool
{
    auto const state = firstLine(task + "/stat");
    auto const end = state.rfind(')');
    std::istringstream fields(firstLine(task + "/syscall"));
    long current = -1;
    return end != std::string::npos && end + 2 < state.size() && state.at(end + 2) == 'S' && fields >> current && current == number;
}

// The time field gmtime_r and strftime give for the clock a log line reads.
auto utcNow() -> std::string
{
    std::time_t const now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    std::tm utc{};
    gmtime_r(&now, &utc);
    std::array<char, sizeof("ts=2000-01-01T00:00:00Z")> text{};
    static_cast<void>(std::strftime(text.data(), text.size(), "ts=%Y-%m-%dT%H:%M:%SZ", &utc));
    return text.data();
}

} // namespace

auto main() -> int
try {
    std::string dir = (std::filesystem::temp_directory_path() / "log-time-test-XXXXXX").string();
    assert(mkdtemp(dir.data()) != nullptr);
    auto const file = dir + "/stderr";
    auto const zone = dir + "/zone";
    assert(mkfifo(zone.c_str(), 0600) == 0);
    auto const before = utcNow();
    assert(setenv("TZ", zone.c_str(), 1) == 0); // NOLINT(concurrency-mt-unsafe): no other thread runs yet.
    std::atomic<int> readerTid = 0;
    std::atomic<bool> zoneRead = false;
    std::thread reader([&] -> void {
        readerTid = gettid();
        tzset();
        zoneRead = true;
    });
    bool opening = false;
    for (int i = 0; i < steps && !opening; i++) {
        opening = readerTid != 0 && sleepsIn("/proc/self/task/" + std::to_string(readerTid.load()), SYS_openat);
        std::this_thread::yield();
    }
    assert(opening && "the time zone's reader was not found opening it");
    auto const child = fork();
    if (child == 0) {
        int const out = open(file.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0600); // NOLINT(cppcoreguidelines-pro-type-vararg)
        if (out < 0 || dup2(out, STDERR_FILENO) < 0) {
            std::_Exit(2);
        }
        nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", "childs"}});
        std::_Exit(0);
    }
    assert(child > 0);
    // The child has one thread: asleep on a futex, it waits for what nothing
    // will do, and is killed.
    int status = 0;
    bool exited = false;
    bool stuck = false;
    for (int i = 0; i < steps && !exited && !stuck; i++) {
        exited = waitpid(child, &status, WNOHANG) == child;
        stuck = !exited && sleepsIn("/proc/" + std::to_string(child), SYS_futex);
        std::this_thread::yield();
    }
    if (!exited) {
        kill(child, SIGKILL);
        waitpid(child, &status, 0);
    }
    // The reader opens the fifo, finds it empty, and lets the lock go.
    int const writer = open(zone.c_str(), O_WRONLY | O_NONBLOCK | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg)
    assert(writer >= 0 && "the time zone's reader does not wait to open the fifo");
    close(writer);
    for (int i = 0; i < steps && !zoneRead; i++) {
        std::this_thread::yield();
    }
    assert(zoneRead && "the time zone's reader did not let the lock go");
    reader.join();
    auto const after = utcNow();
    std::ifstream stream(file);
    std::string const text{std::istreambuf_iterator<char>(stream), std::istreambuf_iterator<char>()};
    auto const stamp = text.substr(0, text.find(' '));
    std::println("log-time-test: exited={} status={:#x} line={}", exited, status, text.substr(0, text.find('\n')));
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    assert(exited && "a child of fork waited for good for the time-zone lock its parent held");
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    assert(stamp.size() == before.size() && before <= stamp && stamp <= after && "a line's time is not the one gmtime_r gives");
    std::filesystem::remove_all(dir);
    return 0;
} catch (...) {
    return 1;
}
