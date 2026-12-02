// A crash inside malloc keeps the lock of its arena, which the log writer
// may need to free a line the crashing thread allocated: the crash's wait
// for the writer must end anyway, and the process die of its signal. Apart
// from logfmt-test, which links jemalloc: the crash is glibc malloc's own.
//
// A child re-runs this program as `crash-inside-malloc`, its stderr a pipe.
// A thread of it logs more lines than the pipe holds before it is read, says
// which thread it is, and makes malloc find its heap corrupt, which aborts
// holding the arena's lock. The crash waits polling: found to have polled
// ten times its grace since the writer last wrote, alive, it waits for good.
#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <print>
#include <string>
#include <string_view>
#include <thread>

#include <fcntl.h>
#include <poll.h>
#include <linux/prctl.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): kill is POSIX, not in <csignal>.
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include "logfmt.hh"

namespace {

constexpr int steps = 1'000'000;
constexpr size_t chunkBytes = 4096;
constexpr int lines = 2000;
constexpr std::chrono::milliseconds crashGrace{1000};
constexpr std::string_view crashInsideMalloc = "crash-inside-malloc";
constexpr int saidFd = 3;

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

// The child, our stderr the pipe and saidFd where it says which thread
// crashes.
[[noreturn]] void crashesInsideMalloc()
{
    nixgrpc::startLogWriter(crashGrace);
    std::thread crashing([] -> void {
        std::string const pad(300, 'x');
        for (int seq = 0; seq < lines; seq++) {
            nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", "crashing"}, {"n", std::to_string(seq)}, {"pad", pad}});
        }
        // No core dump: writing one, the process lingers after its crash.
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): prctl(2) is variadic.
        static_cast<void>(prctl(PR_SET_DUMPABLE, 0, 0, 0, 0));
        int const tid = gettid();
        static_cast<void>(write(saidFd, &tid, sizeof tid));
        constexpr size_t below = 100'000;
        constexpr size_t topSizeAt = below + 8; // the size field of the chunk after it: the heap's top
        // NOLINTBEGIN: corrupts the heap on purpose
        char * volatile chunk = static_cast<char *>(std::malloc(below)); // not one the compiler may leave out
        *reinterpret_cast<size_t *>(chunk + topSizeAt) = ~size_t{0} >> 8;
        void * volatile more = std::malloc(below + 10'000); // "malloc(): corrupted top size": abort
        static_cast<void>(more);
        // NOLINTEND
        std::abort();
    });
    crashing.join();
    std::_Exit(0);
}

#ifdef __has_feature
#if __has_feature(address_sanitizer)
#define LOGFMT_TEST_OTHER_MALLOC 1
#endif
#endif

void aCrashInsideMallocStillLeaves()
{
#ifdef LOGFMT_TEST_OTHER_MALLOC
    std::println("logfmt-malloc-test: crash inside malloc: skipped, not glibc's malloc");
#else
    std::array<int, 2> err{};
    std::array<int, 2> said{};
    assert(pipe2(err.data(), O_CLOEXEC) == 0 && pipe2(said.data(), O_CLOEXEC) == 0);
    auto const [errRead, errWrite] = err;
    auto const [saidRead, saidWrite] = said;
    static_cast<void>(std::fflush(stdout)); // a child that exits would write it again
    auto const child = fork();
    assert(child >= 0);
    if (child == 0) {
        // A process of its own: its thread's arena then has only that
        // thread's memory, which the crash's corruption needs.
        constexpr size_t argBytes = 32;
        std::array<char, argBytes> self{};
        std::array<char, argBytes> what{};
        std::ranges::copy(std::string_view("/proc/self/exe"), self.begin());
        std::ranges::copy(crashInsideMalloc, what.begin());
        std::array<char *, 3> argv{self.data(), what.data(), nullptr};
        if (dup2(errWrite, STDERR_FILENO) < 0) {
            std::_Exit(2);
        }
        // dup2 onto itself would leave it to close on exec.
        if ((saidWrite == saidFd ? fcntl(saidWrite, F_SETFD, 0) : dup2(saidWrite, saidFd)) < 0) { // NOLINT(cppcoreguidelines-pro-type-vararg)
            std::_Exit(2);
        }
        execv(self.data(), argv.data());
        std::_Exit(2);
    }
    close(errWrite);
    close(saidWrite);
    fcntl(errRead, F_SETFL, O_NONBLOCK); // NOLINT(cppcoreguidelines-pro-type-vararg)
    fcntl(saidRead, F_SETFL, O_NONBLOCK); // NOLINT(cppcoreguidelines-pro-type-vararg)
    int tid = 0;
    std::array<char, chunkBytes> chunk{};
    // Its lines are read only once it says which thread crashes.
    // Each reading waits a millisecond at most for the word.
    pollfd word{.fd = saidRead, .events = POLLIN, .revents = 0}; // NOLINT(misc-include-cleaner): <poll.h> has it.
    for (int i = 0; i < steps && read(saidRead, &tid, sizeof tid) != sizeof tid; i++) {
        static_cast<void>(poll(&word, 1, 1)); // NOLINT(misc-include-cleaner): <poll.h> has it.
    }
    close(saidRead);
    auto const crashing = "/proc/" + std::to_string(child) + "/task/" + std::to_string(tid);
    // The crash's polls since the writer last wrote, and how many say it
    // waits for good.
    long const hungPolls = 10L * crashGrace.count();
    long since = voluntarySwitches(crashing);
    int status = 0;
    bool exited = false;
    bool waits = false;
    std::string text;
    for (int i = 0; tid != 0 && i < steps && !exited && !waits; i++) {
        bool wrote = false;
        for (auto got = read(errRead, chunk.data(), chunk.size()); got > 0; got = read(errRead, chunk.data(), chunk.size())) {
            text.append(chunk.data(), static_cast<size_t>(got));
            wrote = true;
        }
        // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has it.
        exited = waitpid(child, &status, WNOHANG) == child;
        auto const now = exited ? -1 : voluntarySwitches(crashing);
        since = wrote ? now : since;
        waits = now >= 0 && now - since > hungPolls;
        std::this_thread::yield();
    }
    if (!exited) {
        kill(child, SIGKILL);
        waitpid(child, &status, 0);
    }
    for (auto got = read(errRead, chunk.data(), chunk.size()); got > 0; got = read(errRead, chunk.data(), chunk.size())) {
        text.append(chunk.data(), static_cast<size_t>(got));
    }
    close(errRead);
    bool const inMalloc = text.contains("malloc(): corrupted top size");
    std::println(
        "logfmt-malloc-test: crash inside malloc: told={} exited={} waits={} inMalloc={} status={:#x}", tid != 0, exited,
        waits, inMalloc, status);
    static_cast<void>(std::fflush(stdout)); // before an assertion ends us
    assert(tid != 0 && "the child never said which thread crashes");
    assert(!waits && exited && "a crash inside malloc waited for the log writer for good");
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT && "the process did not die of its signal");
#endif
}

} // namespace

auto main(int argc, char ** argv) -> int // NOLINT(misc-const-correctness): main's own signature
try {
    if (argc == 2 && std::string_view(argv[1]) == crashInsideMalloc) { // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
        crashesInsideMalloc();
    }
    aCrashInsideMallocStillLeaves();
    return 0;
} catch (std::exception &) {
    return 1;
}
