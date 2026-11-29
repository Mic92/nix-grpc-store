#include <cassert>
#include <filesystem>
#include <string>

#include <signal.h> // NOLINT(modernize-deprecated-headers): sigset_t and SIGPIPE are POSIX, not in <csignal>.

#include <nix/util/file-system.hh>

#include "push.hh"

namespace {

// NOLINTBEGIN(misc-include-cleaner): the signal headers differ per platform.
// On Linux SIGPIPE is blocked, so it stays pending on the thread that wrote.
// On macOS it goes to the process, and XNU may pick a dispatch worker that
// does not inherit the mask: it is ignored there, as on other systems.
void quietSigpipe()
{
#ifdef __linux__
    sigset_t pipe;
    sigemptyset(&pipe);
    sigaddset(&pipe, SIGPIPE);
    int const blocked = pthread_sigmask(SIG_BLOCK, &pipe, nullptr);
    assert(blocked == 0);
#else
    (void) ::signal(SIGPIPE, SIG_IGN);
#endif
}

#ifdef __linux__
auto sigpipePending() -> bool
{
    sigset_t pending;
    int const got = sigpending(&pending);
    assert(got == 0);
    return sigismember(&pending, SIGPIPE) == 1;
}
#endif
// NOLINTEND(misc-include-cleaner)

// A build log must not wait for the child: only the log thread writes to it.
// The child closes its stdin as soon as it starts, after which a write fails.
// A write on the caller's thread makes pushLog throw, unless it swallows the
// error; on Linux its SIGPIPE also stays pending on the thread that wrote.
void aLogDoesNotWaitForTheChild()
{
    constexpr int logs = 5000; // more than a pipe holds
    auto const dir = std::filesystem::path(nix::createTempDir());
    auto const started = (dir / "started").string();
    {
        nixgrpc::PushProcess push({"sh", "-c", R"(exec 0<&-; : > "$0")", started});
        for (int i = 0; i < logs; i++) {
            push.pushLog("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-" + std::to_string(i) + ".drv");
        }
#ifdef __linux__
        assert(!sigpipePending());
#endif
    }
    // The destructor reaped the child, so it ran.
    assert(std::filesystem::exists(started));
    std::filesystem::remove_all(dir);
}

} // namespace

// Nix's startProcess() never frees the logger it makes for the child.
extern "C" auto __lsan_default_suppressions() -> const char * // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
{
    return "leak:libnixutil";
}

auto main() -> int
try {
    // Before any thread starts, so every thread inherits it: a write to a
    // child that is gone fails instead of ending the test.
    quietSigpipe();
    aLogDoesNotWaitForTheChild();
    return 0;
} catch (...) {
    return 1;
}
