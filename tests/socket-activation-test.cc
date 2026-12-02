// The Acceptor of socket-activation.hh on listening sockets of the test's
// own. Its accept() is this file's (linked with --wrap=accept): it accepts as
// the kernel's does unless a test says otherwise, so what another process sharing the fd would do comes the
// same way every run.

#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include <sys/poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <grpcpp/server_builder.h>

#include <nix/util/file-descriptor.hh>

#include "idle.hh"
#include "socket-activation.hh"

namespace {

constexpr std::chrono::seconds kLimit{20};

// What the next accept() does.
enum class Next : uint8_t {
    accept,
    eagain, // fails: another process took the connection poll() announced
    block,  // waits for `gate`: another process took it, and the next is not there yet
};

// NOLINTBEGIN(cppcoreguidelines-avoid-non-const-global-variables): accept() reads them.
std::atomic<Next> nextAccept{Next::accept};
// Where acceptor threads say what they did ('a' waits in accept(), 'h' handed
// a connection to gRPC, 'e' ended), and where the test hears it.
int told = -1;
int heard = -1;
int made = 0;
int gate = -1;
// NOLINTEND(cppcoreguidelines-avoid-non-const-global-variables)

void say(char what)
{
    (void) ::write(told, &what, 1);
}

// Says 'e' when the thread that made it ends.
struct Ends // NOLINT(cppcoreguidelines-special-member-functions): one per thread, never copied.
{
    ~Ends()
    {
        say('e');
    }
};

// What an acceptor thread said next.
auto said() -> char
{
    pollfd pfd{.fd = heard, .events = POLLIN, .revents = 0};
    char what = 0;
    assert(::poll(&pfd, 1, static_cast<int>(std::chrono::milliseconds(kLimit).count())) == 1);
    assert(::read(heard, &what, 1) == 1);
    return what;
}

class Handed : public grpc::experimental::ExternalConnectionAcceptor
{
public:
    void HandleNewConnection(NewConnectionParameters * params) override
    {
        ::close(params->fd);
        say('h');
    }
};

// A listening socket with a connection waiting, and the client's end of it.
struct Pending
{
    nix::AutoCloseFD sock;
    nix::AutoCloseFD client;
};

auto pending() -> Pending
{
    nix::AutoCloseFD sock(::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
    nix::AutoCloseFD client(::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    auto const name = "nix-grpc-acceptor-test/" + std::to_string(::getpid()) + "/" + std::to_string(made++);
    name.copy(&addr.sun_path[1], name.size());
    auto const len = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + 1 + name.size());
    // NOLINTBEGIN(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
    assert(::bind(sock.get(), reinterpret_cast<const sockaddr *>(&addr), len) == 0);
    assert(::listen(sock.get(), 1) == 0);
    assert(::connect(client.get(), reinterpret_cast<const sockaddr *>(&addr), len) == 0);
    // NOLINTEND(cppcoreguidelines-pro-type-reinterpret-cast)
    return {.sock = std::move(sock), .client = std::move(client)};
}

// A connection that another process took between poll() and accept() leaves
// accept() with EAGAIN: the thread goes on and hands the next one to gRPC.
void acceptingGoesOnAfterEagain()
{
    auto const conns = pending();
    nextAccept = Next::eagain;
    nixgrpc::IdleTracker idle;
    nixgrpc::Acceptor acceptor({conns.sock.get()}, std::make_shared<Handed>(), idle);
    acceptor.start();
    assert(said() == 'h');
    assert(acceptor.stop(kLimit));
    assert(said() == 'e');
}

// One left in accept() keeps stop() from saying that no thread accepts any
// more. It hands the connection it gets to gRPC, and then leaves.
void stopSaysWhetherAThreadStillAccepts()
{
    auto const conns = pending();
    nix::Pipe gatePipe;
    gatePipe.create();
    gate = gatePipe.readSide.get();
    nextAccept = Next::block;
    nixgrpc::IdleTracker idle;
    nixgrpc::Acceptor acceptor({conns.sock.get()}, std::make_shared<Handed>(), idle);
    acceptor.start();
    assert(said() == 'a');
    assert(!acceptor.stop(std::chrono::milliseconds(0)));
    assert(::write(gatePipe.writeSide.get(), "x", 1) == 1);
    assert(said() == 'h');
    assert(said() == 'e');
}

// A connection handed to gRPC counts as activity, so an idle exit that has
// stopped accepting sees it when it looks again.
void anAcceptedConnectionIsActivity()
{
    nixgrpc::IdleTracker idle;
    auto const conns = pending();
    auto const start = std::chrono::steady_clock::now();
    nixgrpc::Acceptor acceptor({conns.sock.get()}, std::make_shared<Handed>(), idle);
    acceptor.start();
    assert(said() == 'h');
    assert(acceptor.stop(kLimit));
    assert(said() == 'e');
    auto const idleFor = idle.idleFor();
    assert(idleFor <= std::chrono::steady_clock::now() - start);
}

} // namespace

// NOLINTNEXTLINE(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp,misc-use-internal-linkage): the name --wrap gives it.
extern "C" auto __wrap_accept(int sock, sockaddr * addr, socklen_t * len) -> int
{
    thread_local Ends const ends;
    switch (nextAccept.exchange(Next::accept)) {
    case Next::accept:
        break;
    case Next::eagain:
        errno = EAGAIN;
        return -1;
    case Next::block: {
        say('a');
        char byte = 0;
        (void) ::read(gate, &byte, 1);
        break;
    }
    }
    return ::accept4(sock, addr, len, 0);
}

auto main() -> int
{
    nix::Pipe saying;
    saying.create();
    told = saying.writeSide.get();
    heard = saying.readSide.get();
    acceptingGoesOnAfterEagain();
    stopSaysWhetherAThreadStillAccepts();
    anAcceptedConnectionIsActivity();
    return 0;
}
