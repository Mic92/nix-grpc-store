#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <string>

#include <signal.h> // NOLINT(modernize-deprecated-headers): SIGABRT's checks are POSIX, not in <csignal>.
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <nix/util/file-descriptor.hh>

#include "logfmt.hh"

namespace {

// A process logs a line longer than a pipe holds, and crashes. The crash
// waits for the stderr writer while it writes: with `read` the line arrives
// whole. If nobody reads, the crash still ends the process by its signal.
void aCrashWaitsWhileTheWriterWrites(bool read, std::chrono::milliseconds grace)
{
    constexpr std::size_t longerThanAPipe = std::size_t{1} << 22U;
    constexpr unsigned stuckSeconds = 60;
    nix::Pipe err;
    err.create();
    auto const child = fork();
    assert(child >= 0);
    if (child == 0) {
        static_cast<void>(::alarm(stuckSeconds)); // a wait without end fails the test
        static_cast<void>(::dup2(err.writeSide.get(), STDERR_FILENO));
        rlimit const noCore{.rlim_cur = 0, .rlim_max = 0};
        static_cast<void>(::setrlimit(RLIMIT_CORE, &noCore));
        nixgrpc::startStderrWriter(grace);
        nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", std::string(longerThanAPipe, 'x')}});
        std::abort();
    }
    err.writeSide.close();
    auto const said = read ? nix::drainFD(err.readSide.get()) : "";
    int status = 0;
    assert(::waitpid(child, &status, 0) == child);
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT && "the crash did not end the process by its signal");
    assert((!read || said.ends_with('\n')) && "a crash lost the line logged before it");
}

} // namespace

auto main() -> int
try {
    constexpr std::chrono::seconds plenty{30};
    constexpr std::chrono::milliseconds brief{100};
    aCrashWaitsWhileTheWriterWrites(true, plenty);
    aCrashWaitsWhileTheWriterWrites(false, brief);
    return 0;
} catch (...) {
    return 1;
}
