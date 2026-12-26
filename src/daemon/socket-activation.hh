#pragma once
// systemd socket activation. gRPC cannot adopt a listening socket, but it
// accepts already-connected fds with any ServerCredentials, so we accept()
// ourselves.

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <optional>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <grpcpp/server_builder.h>

#include <nix/util/environment-variables.hh>
#include <nix/util/file-descriptor.hh>

#include "idle.hh"
#include "parse-int.hh"

namespace nixgrpc {

template<typename T>
inline auto envInt(const char * name) -> std::optional<T>
{
    return parseInt<T>(nix::getEnv(name).value_or(""));
}

// sd_listen_fds(3) without libsystemd. Call before starting threads.
inline auto systemdListenFds() -> std::vector<int>
{
    constexpr int firstFd = 3;
    auto count = envInt<int>("LISTEN_FDS");
    if (!count || envInt<pid_t>("LISTEN_PID") != ::getpid()) {
        return {};
    }
    std::vector<int> fds;
    for (int sockFd = firstFd; sockFd < firstFd + *count; ++sockFd) {
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): C API.
        ::fcntl(sockFd, F_SETFD, FD_CLOEXEC);
        fds.push_back(sockFd);
    }
    for (const char * name : {"LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES"}) {
        // NOLINTNEXTLINE(concurrency-mt-unsafe): runs before any thread starts.
        ::unsetenv(name);
    }
    return fds;
}

// sd_notify(3) without libsystemd. Best effort, errors are ignored.
inline void sdNotify(std::string_view state)
{
    auto path = nix::getEnv("NOTIFY_SOCKET");
    if (!path || path->size() < 2 || path->size() >= sizeof(sockaddr_un::sun_path)) {
        return;
    }
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    std::ranges::copy(*path, std::begin(addr.sun_path));
    if (path->starts_with('@')) {
        addr.sun_path[0] = '\0'; // abstract namespace
    }
    auto const addrLen = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + path->size());
    nix::AutoCloseFD const sock(::socket(AF_UNIX, SOCK_DGRAM, 0));
    if (!sock) {
        return;
    }
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
    ::sendto(sock.get(), state.data(), state.size(), 0, reinterpret_cast<const sockaddr *>(&addr), addrLen);
}

// Half of WatchdogSec=, or zero if the watchdog is off.
inline auto sdWatchdogInterval() -> std::chrono::microseconds
{
    auto const usec = envInt<uint64_t>("WATCHDOG_USEC");
    return std::chrono::microseconds(usec.value_or(0) / 2);
}

// Accepts on the listen fds and hands the connections to gRPC, one thread per
// fd. After stop() a new connection waits in the listen queue for the next
// activation instead of reaching a server that is shutting down. The fds stay
// open: they belong to systemd.
class Acceptor
{
public:
    using Grpc = grpc::experimental::ExternalConnectionAcceptor;

    Acceptor(std::vector<int> listenFds, std::shared_ptr<Grpc> acceptor, IdleTracker & idle)
        : listenFds(std::move(listenFds))
        , acceptor(std::move(acceptor))
        , idle(&idle)
    {
    }

    Acceptor(const Acceptor &) = delete;
    Acceptor(Acceptor &&) = delete;
    auto operator=(const Acceptor &) -> Acceptor & = delete;
    auto operator=(Acceptor &&) -> Acceptor & = delete;

    ~Acceptor()
    {
        stop();
    }

    void start()
    {
        wake.create();
        for (int const listenFd : listenFds) {
            threads.emplace_back([this, listenFd] -> void { loop(listenFd); });
        }
    }

    // Returns once no thread accepts any more.
    void stop()
    {
        if (threads.empty()) {
            return;
        }
        char const byte = 0;
        static_cast<void>(::write(wake.writeSide.get(), &byte, 1));
        threads.clear();
        wake.close();
    }

private:
    std::vector<int> listenFds;
    std::shared_ptr<Grpc> acceptor;
    IdleTracker * idle;
    nix::Pipe wake;
    std::vector<std::jthread> threads;

    void loop(int listenFd) const
    {
        while (true) {
            // poll() first, so stop() can wake us: the listen fds are not
            // ours to shut down, and whether they block is the unit's choice.
            std::array<pollfd, 2> fds{{
                {.fd = listenFd, .events = POLLIN, .revents = 0},
                {.fd = wake.readSide.get(), .events = POLLIN, .revents = 0},
            }};
            if (::poll(fds.data(), fds.size(), -1) < 0) {
                if (errno == EINTR) {
                    continue;
                }
                return;
            }
            if (std::get<1>(fds).revents != 0) {
                return;
            }
            // No accept4 on macOS.
            int const conn = ::accept(listenFd, nullptr, nullptr);
            if (conn < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR || errno == ECONNABORTED
                    || errno == EMFILE || errno == ENFILE) {
                    continue;
                }
                return;
            }
            // Before gRPC has it, so a stop() that follows sees it.
            idle->accepted();
            // NOLINTBEGIN(cppcoreguidelines-pro-type-vararg): C API.
            ::fcntl(conn, F_SETFD, FD_CLOEXEC);
            ::fcntl(conn, F_SETFL, static_cast<unsigned>(std::max(0, ::fcntl(conn, F_GETFL))) | unsigned{O_NONBLOCK});
            // NOLINTEND(cppcoreguidelines-pro-type-vararg)
            Grpc::NewConnectionParameters params;
            params.listener_fd = listenFd;
            params.fd = conn;
            acceptor->HandleNewConnection(&params);
        }
    }
};

} // namespace nixgrpc
