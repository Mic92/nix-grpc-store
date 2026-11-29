#include <cassert>
#include <string>

#include <fcntl.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): SIGPIPE is POSIX, not in <csignal>.
#include <unistd.h>

#include <nix/util/file-descriptor.hh>

#include "push.hh"

namespace {

// A build log must not wait for a child that does not read its stdin. The
// child reads nothing until the gate closes, so a log that waits for it
// waits for good and the alarm ends the test. A slow machine, or a slow
// reader of our stderr, only takes longer.
void aLogDoesNotWaitForTheChild()
{
    constexpr int logs = 5000; // more than a pipe holds
    constexpr unsigned room = 60; // seconds: far above a slow run
    nix::Pipe gate;
    gate.create();
    // The child inherits the read side: startProcess passes on what is not
    // close-on-exec. The `:` keeps the shell, and with it the ack pipe.
    assert(fcntl(gate.readSide.get(), F_SETFD, 0) != -1); // NOLINT(cppcoreguidelines-pro-type-vararg,misc-include-cleaner): its header differs per platform
    nixgrpc::PushProcess push(
        {"sh", "-c", "read -r _ < /dev/fd/" + std::to_string(gate.readSide.get()) + "; cat > /dev/null; :"});
    ::alarm(room);
    for (int i = 0; i < logs; i++) {
        push.pushLog("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-" + std::to_string(i) + ".drv");
    }
    // Before `push` ends: it sends the child what is queued and waits for it.
    gate.writeSide.close();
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
