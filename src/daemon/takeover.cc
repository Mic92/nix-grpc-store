#include "takeover.hh"

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <sys/types.h> // NOLINT(misc-include-cleaner): pid_t; darwin declares it in <sys/_types/_pid_t.h>.

#include <stdlib.h> // NOLINT(modernize-deprecated-headers): setenv is POSIX, not in <cstdlib>.

#include <nix/util/environment-variables.hh>
#include <nix/util/error.hh>
#include <nix/util/file-descriptor.hh>

// For the handshake, which is built on Linux only.
#ifdef __linux__
#  include <iterator>

#  include <sys/poll.h>
#  include <sys/socket.h>
#  include <sys/syscall.h>
#  include <sys/un.h>
#  include <sys/wait.h>
#  include <unistd.h>

#  include <nix/util/file-system.hh>

#  include "logfmt.hh"
#  include "socket-activation.hh"
#endif

namespace nixgrpc::takeover {

namespace {
constexpr std::array<std::string_view, 2> notifyVars = {"NOTIFY_SOCKET", "WATCHDOG_USEC"};
} // namespace

auto notifyEnv() -> std::string
{
    std::string env;
    for (auto const name : notifyVars) {
        if (auto value = nix::getEnv(std::string(name))) {
            env.append(name).append("=").append(*value).append("\n");
        }
    }
    return env;
}

void applyNotifyEnv(std::string_view env)
{
    while (!env.empty()) {
        auto const end = std::min(env.find('\n'), env.size());
        auto const line = env.substr(0, end);
        env.remove_prefix(std::min(end + 1, env.size()));
        auto const sep = line.find('=');
        // A line without '=' sets nothing.
        if (sep == std::string_view::npos || std::ranges::find(notifyVars, line.substr(0, sep)) == notifyVars.end()) {
            continue;
        }
        // NOLINTNEXTLINE(concurrency-mt-unsafe): before any thread starts.
        ::setenv(std::string(line.substr(0, sep)).c_str(), std::string(line.substr(sep + 1)).c_str(), 1);
    }
}

#ifdef __linux__

namespace {
constexpr std::string_view readyMsg = "ready";
constexpr std::string_view okMsg = "ok";
// As many as one message carries (SCM_MAX_FD), so none is cut off.
constexpr size_t maxFds = 253;
// "ready" and "ok" fit.
constexpr size_t maxMsg = 8;
// The sd_notify environment fits.
constexpr size_t maxEnv = 4096;
constexpr std::chrono::milliseconds noLimit{-1};

// In the abstract namespace: it goes away with the process, and the name
// says which main process listens. The peer checks decide who may use it.
// NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
auto address(pid_t pid) -> std::pair<sockaddr_un, socklen_t>
{
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    auto const name = "nix-grpc-daemon/takeover/" + std::to_string(pid);
    // sun_path[0] stays '\0'.
    std::ranges::copy(name, std::next(std::begin(addr.sun_path)));
    return {addr, static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + 1 + name.size())};
}

auto peerCred(int sock) -> ucred
{
    ucred cred{};
    socklen_t len = sizeof(cred);
    // NOLINTNEXTLINE(misc-include-cleaner): SOL_SOCKET and SO_PEERCRED come from <sys/socket.h>.
    if (::getsockopt(sock, SOL_SOCKET, SO_PEERCRED, &cred, &len) != 0) {
        // NOLINTNEXTLINE(misc-include-cleaner): which header has SysError differs per Nix version.
        throw nix::SysError("takeover: SO_PEERCRED");
    }
    return cred;
}

// Same unit: same cgroup. Our own uid could be another service's too.
// NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
auto sameCgroup(pid_t pid) -> bool
{
    try {
        return nix::readFile(std::string("/proc/self/cgroup"))
               == nix::readFile("/proc/" + std::to_string(pid) + "/cgroup");
    } catch (nix::Error &) {
        return false;
    }
}

// Whether `sock` gets readable within `timeout` (negative: no limit); a
// signal ends the wait early. Throws if `reload`, unless -1, hangs up first.
auto readable(int sock, std::chrono::milliseconds timeout, int reload = -1) -> bool
{
    // poll() skips a negative fd.
    std::array<pollfd, 2> fds{{
        {.fd = sock, .events = POLLIN, .revents = 0},
        {.fd = reload, .events = POLLIN, .revents = 0},
    }};
    int const res = ::poll(fds.data(), fds.size(), static_cast<int>(timeout.count()));
    if (res < 0 && errno != EINTR) {
        throw nix::SysError("takeover: poll");
    }
    if (std::get<1>(fds).revents != 0) {
        throw nix::Error("takeover: systemd gave up on the reload");
    }
    return res > 0;
}

// Whether the peer of `sock` has gone. For a connection on which no message
// is due: only a hang-up makes it readable.
auto gone(int sock) -> bool
{
    return readable(sock, std::chrono::milliseconds(0));
}

// `msg` with `fds` attached.
void sendFds(int sock, std::string_view msg, const std::vector<int> & fds)
{
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast,misc-include-cleaner): sendmsg only reads it; iovec comes from <sys/socket.h>.
    iovec iov{.iov_base = const_cast<char *>(msg.data()), .iov_len = msg.size()};
    std::vector<char> control(CMSG_SPACE(sizeof(int) * fds.size()));
    msghdr hdr{};
    hdr.msg_iov = &iov;
    hdr.msg_iovlen = 1;
    if (!fds.empty()) {
        hdr.msg_control = control.data();
        hdr.msg_controllen = control.size();
        cmsghdr * cmsg = CMSG_FIRSTHDR(&hdr);
        cmsg->cmsg_level = SOL_SOCKET;
        cmsg->cmsg_type = SCM_RIGHTS;
        cmsg->cmsg_len = CMSG_LEN(sizeof(int) * fds.size());
        std::memcpy(CMSG_DATA(cmsg), fds.data(), sizeof(int) * fds.size());
    }
    if (::sendmsg(sock, &hdr, 0) != static_cast<ssize_t>(msg.size())) {
        throw nix::SysError("takeover: send");
    }
}

// One message, empty if the peer has gone, and the fds attached to it.
auto receive(int sock) -> std::pair<std::string, std::vector<nix::AutoCloseFD>>
{
    std::array<char, maxMsg> buf{};
    iovec iov{.iov_base = buf.data(), .iov_len = buf.size()};
    std::vector<char> control(CMSG_SPACE(sizeof(int) * maxFds));
    msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.data();
    msg.msg_controllen = control.size();
    auto const len = ::recvmsg(sock, &msg, MSG_CMSG_CLOEXEC | MSG_DONTWAIT);
    std::vector<nix::AutoCloseFD> fds;
    if (len > 0) {
        for (cmsghdr * cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr; cmsg = CMSG_NXTHDR(&msg, cmsg)) {
            if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS) {
                std::vector<int> raw((cmsg->cmsg_len - CMSG_LEN(0)) / sizeof(int));
                std::memcpy(raw.data(), CMSG_DATA(cmsg), raw.size() * sizeof(int));
                for (int const passed : raw) {
                    fds.emplace_back(passed);
                }
            }
        }
    }
    return {std::string(buf.data(), static_cast<size_t>(std::max<ssize_t>(len, 0))), std::move(fds)};
}

} // namespace

Offer::Offer()
    : listener(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC | SOCK_NONBLOCK, 0))
{
    auto const [addr, len] = address(::getpid());
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
    if (::bind(listener.get(), reinterpret_cast<const sockaddr *>(&addr), len) != 0
        || ::listen(listener.get(), 1) != 0) {
        throw nix::SysError("takeover: listening");
    }
}

auto Offer::wait(std::chrono::milliseconds timeout) -> Event
{
    if (sent) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return Event::gone;
        }
        if (!readable(conn.get(), timeout)) {
            return Event::none;
        }
        auto const [msg, attached] = receive(conn.get());
        if (msg != readyMsg) {
            return Event::gone;
        }
        watchesOlder = !attached.empty();
        return Event::ready;
    }
    if (!readable(listener.get(), timeout)) {
        return Event::none;
    }
    nix::AutoCloseFD fresh(::accept4(listener.get(), nullptr, nullptr, SOCK_CLOEXEC));
    auto const cred = peerCred(fresh.get());
    // Every local user can connect to the name, and every unit of our user.
    if (cred.uid != ::geteuid() || !sameCgroup(cred.pid)) {
        logLine(
            LogLevel::info,
            {{"event", "takeover_refused"}, {"pid", std::to_string(cred.pid)}, {"uid", std::to_string(cred.uid)}});
        return Event::none;
    }
    conn = std::move(fresh);
    peerPid = cred.pid;
    return Event::requested;
}

void Offer::send(const std::vector<int> & fds, std::string_view env, std::chrono::milliseconds patience)
{
    // Never empty on the wire: a zero-length seqpacket reads as EOF.
    sendFds(conn.get(), "\n" + std::string(env), fds);
    sent = true;
    deadline = std::chrono::steady_clock::now() + patience;
}

auto Offer::makeMain(std::chrono::milliseconds timeout) -> bool
{
    sdNotify("MAINPID=" + std::to_string(peerPid));
    return sdNotifyBarrier(timeout) && !gone(conn.get());
}

void Offer::accept(const std::vector<int> & older)
{
    // A successor that predates links reads the message with recv(), which
    // drops (closes) what is attached: it watches this process alone.
    sendFds(conn.get(), okMsg, older);
}

void Offer::reject()
{
    conn.close();
    sent = false;
    watchesOlder = false;
}

Predecessor::Predecessor(pid_t pid, const Detached * reload)
    : pid_(pid)
    , sock(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0))
{
    auto const [addr, len] = address(pid);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
    if (::connect(sock.get(), reinterpret_cast<const sockaddr *>(&addr), len) != 0) {
        throw nix::SysError(
            "process %d offers no takeover (not the main process of a socket-activated node that is its own "
            "scheduler's only builder, or an older nix-grpc-daemon)",
            pid);
    }
    // The name is no proof: anyone can listen on it while that process does not.
    if (auto const cred = peerCred(sock.get()); cred.pid != pid) {
        throw nix::Error("takeover: process %d answered for process %d", cred.pid, pid);
    }
    // Until the sockets come, or systemd gives up on the reload. Not until a
    // signal: the read below would wait on without a look at the reload.
    while (!readable(sock.get(), noLimit, reload != nullptr ? reload->reloadFd() : -1)) {
    }
    std::array<char, maxEnv> buf{};
    iovec iov{.iov_base = buf.data(), .iov_len = buf.size()};
    std::vector<char> control(CMSG_SPACE(sizeof(int) * maxFds));
    msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.data();
    msg.msg_controllen = control.size();
    auto const got = ::recvmsg(sock.get(), &msg, MSG_CMSG_CLOEXEC);
    for (cmsghdr * cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr; cmsg = CMSG_NXTHDR(&msg, cmsg)) {
        if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS) {
            fds_.resize((cmsg->cmsg_len - CMSG_LEN(0)) / sizeof(int));
            std::memcpy(fds_.data(), CMSG_DATA(cmsg), fds_.size() * sizeof(int));
        }
    }
    if (got <= 0 || fds_.empty()) {
        throw nix::Error("takeover: process %d did not hand over its sockets", pid);
    }
    env_ = std::string_view(buf.data(), static_cast<size_t>(got)).substr(1);
}

auto Predecessor::ready(std::chrono::milliseconds patience) -> std::vector<Link>
{
    // In the same record, so that it comes with "ready" or not at all: an fd,
    // which says that we watch the links passed to us. A predecessor that
    // predates links reads the record with recv(), which drops (closes) it.
    nix::Pipe token;
    token.create();
    sendFds(sock.get(), readyMsg, {token.readSide.get()});
    // A signal ends a wait early: wait on until `patience` is over.
    auto const deadline = std::chrono::steady_clock::now() + patience;
    for (;;) {
        auto const left = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (readable(sock.get(), std::max(left, std::chrono::milliseconds(0)))) {
            break;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            throw nix::Error("takeover: process %d did not let go", pid_);
        }
    }
    auto [msg, passed] = receive(sock.get());
    if (msg != okMsg) {
        throw nix::Error("takeover: process %d did not let go", pid_);
    }
    std::vector<Link> links;
    links.emplace_back(std::move(sock));
    for (auto & older : passed) {
        links.emplace_back(std::move(older));
    }
    return links;
}

Link::Link(nix::AutoCloseFD sock_)
    : sock(std::move(sock_))
    // Whoever listened: the generation the link was made to.
    , pid_(peerCred(sock.get()).pid)
{
}

auto Link::alive() -> bool
{
    return !gone(sock.get());
}

Detached::Detached()
{
    nix::Pipe verdictPipe;
    verdictPipe.create();
    // The control process holds the write side: its exit hangs it up.
    nix::Pipe reloadPipe;
    reloadPipe.create();
    char byte = 0;
    auto const child = ::fork();
    if (child < 0) {
        throw nix::SysError("takeover: fork");
    }
    if (child > 0) {
        // systemd's control process. A signal does not end its waits: only
        // the daemon's verdict, or systemd's SIGKILL, ends the reload.
        verdictPipe.writeSide.close();
        reloadPipe.readSide.close();
        while (::waitpid(child, nullptr, 0) < 0 && errno == EINTR) {
        }
        for (;;) {
            auto const len = ::read(verdictPipe.readSide.get(), &byte, 1);
            if (len < 0 && errno == EINTR) {
                continue;
            }
            ::_exit(len == 1 ? EXIT_SUCCESS : EXIT_FAILURE);
        }
    }
    // The child between them: forks the daemon and leaves, so the kernel
    // gives the daemon to the manager. Only the control process may hold the
    // write side of `reload`.
    reloadPipe.writeSide.close();
    // Readable once this process has exited, which is when the kernel has
    // handed the daemon to the manager. Opened here, before the daemon
    // exists, so that it cannot name another process.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): syscall(2) is vararg.
    auto const pidfd = static_cast<int>(::syscall(SYS_pidfd_open, ::getpid(), 0));
    auto const err = errno;
    middle = nix::AutoCloseFD(pidfd);
    if (!middle) {
        // Says why the reload failed, as on a kernel before 5.3, which has
        // no pidfd_open.
        logLine(
            LogLevel::info,
            {{"event", "takeover_failed"}, {"error", nix::SysError(err, "takeover: pidfd_open").msg()}});
        ::_exit(EXIT_FAILURE);
    }
    if (auto const daemon = ::fork(); daemon != 0) {
        ::_exit(daemon > 0 ? EXIT_SUCCESS : EXIT_FAILURE);
    }
    verdict = std::move(verdictPipe.writeSide);
    reload = std::move(reloadPipe.readSide);
}

void Detached::adopted() const
{
    constexpr std::chrono::seconds patience{30};
    auto const deadline = std::chrono::steady_clock::now() + patience;
    // Until the child between the control process and the daemon has exited,
    // or the reload ends; a signal ends a wait early.
    for (;;) {
        auto const left =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
        if (left.count() < 0) {
            throw nix::Error("takeover: the process between the reload and the daemon never left");
        }
        if (readable(middle.get(), left, reload.get())) {
            return;
        }
    }
}

void Detached::ensureReloadWaits() const
{
    readable(-1, std::chrono::milliseconds(0), reload.get());
}

void Detached::report()
{
    char const byte = 0;
    static_cast<void>(::write(verdict.get(), &byte, 1));
}

#else

// The handshake is written for Linux: elsewhere no offer is made, and
// --take-over is refused. No object exists, as the constructors throw; the
// members keep the signatures of the Linux ones, which use the object.
// NOLINTBEGIN(readability-convert-member-functions-to-static)
Offer::Offer()
{
    throw nix::Error("a takeover needs Linux");
}

auto Offer::wait(std::chrono::milliseconds /*timeout*/) -> Event
{
    return Event::none;
}

void Offer::send(const std::vector<int> & /*fds*/, std::string_view /*env*/, std::chrono::milliseconds /*patience*/) {}

auto Offer::makeMain(std::chrono::milliseconds /*timeout*/) -> bool
{
    return false;
}

void Offer::accept(const std::vector<int> & /*older*/) {}

void Offer::reject() {}

// NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
Predecessor::Predecessor(pid_t pid, const Detached * /*reload*/)
    : pid_(pid)
{
    throw nix::Error("--take-over needs Linux");
}

auto Predecessor::ready(std::chrono::milliseconds /*patience*/) -> std::vector<Link>
{
    return {};
}

Link::Link(nix::AutoCloseFD sock_)
    : sock(std::move(sock_))
{
}

auto Link::alive() -> bool
{
    return false;
}

Detached::Detached()
{
    throw nix::Error("--take-over needs Linux");
}

void Detached::adopted() const {}

void Detached::ensureReloadWaits() const {}

void Detached::report() {}

// NOLINTEND(readability-convert-member-functions-to-static)
#endif

} // namespace nixgrpc::takeover
