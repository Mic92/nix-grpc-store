#include <cassert>
#include <chrono>
#include <cstddef>
#include <exception>
#include <string>
#include <thread>

#include <fcntl.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): SIGPIPE is POSIX, not in <csignal>.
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

// Our stderr is a pipe filled to the last byte that nobody reads, and the
// child writes twice that much to its stderr before it acks, as niks3 push
// logs a line per NAR: the push returns all the same. Our stderr is then
// read until the stderr writer wrote every line. Last: it starts our own
// writer.
void aFullStderrHoldsUpNoPush()
{
    nix::Pipe err;
    err.create();
    // NOLINTBEGIN(cppcoreguidelines-pro-type-vararg,misc-include-cleaner): <fcntl.h> has them.
    assert(::fcntl(err.writeSide.get(), F_SETFL, O_NONBLOCK) == 0);
    std::size_t room = 0;
    while (::write(err.writeSide.get(), ".", 1) == 1) {
        room++;
    }
    assert(room > 0 && ::fcntl(err.writeSide.get(), F_SETFL, 0) == 0);
    nix::AutoCloseFD const ours{::fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0)};
    // NOLINTEND(cppcoreguidelines-pro-type-vararg,misc-include-cleaner)
    assert(ours && ::dup2(err.writeSide.get(), STDERR_FILENO) != -1);
    nixgrpc::startStderrWriter(std::chrono::milliseconds::zero());
    bool pushed = false;
    try {
        nixgrpc::PushProcess push(
            {"sh",
             "-c",
             R"(read -r _; yes uploading | head -c "$1" >&2; echo '{"id":1,"status":"ok"}')",
             "sh",
             std::to_string(2 * room)});
        push.pushWait({"/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-pushed"});
        pushed = true;
    } catch (std::exception &) { // NOLINT(bugprone-empty-catch): asserted below, once stderr is ours again
    }
    std::jthread reads([&err, room] -> void {
        std::string chunk(room, '\0');
        while (::read(err.readSide.get(), chunk.data(), chunk.size()) > 0) {
        }
    });
    nixgrpc::flushLog();
    assert(::dup2(ours.get(), STDERR_FILENO) != -1);
    err.writeSide.close();
    reads.join();
    assert(pushed && "a push waited for a stderr that nobody reads");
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
    aFullStderrHoldsUpNoPush();
    return 0;
} catch (...) {
    return 1;
}
