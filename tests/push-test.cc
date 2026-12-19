#include <string>

#include <signal.h> // NOLINT(modernize-deprecated-headers): SIGPIPE is POSIX, not in <csignal>.

#include "push.hh"

namespace {

// A build log must not wait for the child: only the log thread writes to it.
// The child closes its stdin, so a write on the caller's thread throws.
void aLogDoesNotWaitForTheChild()
{
    constexpr int logs = 5000; // more than a pipe holds
    nixgrpc::PushProcess push({"sh", "-c", "exec 0<&-"});
    for (int i = 0; i < logs; i++) {
        push.pushLog("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-" + std::to_string(i) + ".drv");
    }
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
    aLogDoesNotWaitForTheChild();
    return 0;
} catch (...) {
    return 1;
}
