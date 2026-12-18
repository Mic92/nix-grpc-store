#include <cassert>
#include <chrono>
#include <cstdlib>

#include <fcntl.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): SIGABRT's checks are POSIX, not in <csignal>.
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <nix/util/file-descriptor.hh>

#include "logfmt.hh"

namespace {

// A crash whose stderr is a full pipe that nobody reads still ends the
// process by its signal: the crash waits for the stderr writer only while
// it writes.
void aCrashWithAFullStderrEnds()
{
    nix::Pipe err;
    err.create();
    auto const child = fork();
    assert(child >= 0);
    if (child == 0) {
        // NOLINTBEGIN(cppcoreguidelines-pro-type-vararg,misc-include-cleaner): <fcntl.h> has them.
        static_cast<void>(::fcntl(err.writeSide.get(), F_SETFL, O_NONBLOCK));
        while (::write(err.writeSide.get(), ".", 1) == 1) {
        }
        static_cast<void>(::fcntl(err.writeSide.get(), F_SETFL, 0));
        // NOLINTEND(cppcoreguidelines-pro-type-vararg,misc-include-cleaner)
        static_cast<void>(::dup2(err.writeSide.get(), STDERR_FILENO));
        rlimit const noCore{.rlim_cur = 0, .rlim_max = 0};
        static_cast<void>(::setrlimit(RLIMIT_CORE, &noCore));
        nixgrpc::startStderrWriter(std::chrono::milliseconds::zero());
        nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", "crashing"}});
        std::abort();
    }
    err.writeSide.close();
    int status = 0;
    assert(::waitpid(child, &status, 0) == child);
    // NOLINTNEXTLINE(misc-include-cleaner): <sys/wait.h> has them.
    assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT && "the crash did not end the process by its signal");
}

} // namespace

auto main() -> int
try {
    aCrashWithAFullStderrEnds();
    return 0;
} catch (...) {
    return 1;
}
