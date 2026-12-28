#include "takeover.hh"

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <functional>
#include <iterator>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <sys/mman.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

#include <stdlib.h> // NOLINT(modernize-deprecated-headers): setenv is POSIX, not in <cstdlib>.

#include <nix/util/environment-variables.hh>
#include <nix/util/error.hh>
#include <nix/util/file-descriptor.hh>
#include <nix/util/file-system.hh>

#include "logfmt.hh"
#include "socket-activation.hh"

namespace nixgrpc::takeover {

namespace {
constexpr std::array<std::string_view, 2> notifyVars = {"NOTIFY_SOCKET", "WATCHDOG_USEC"};
constexpr std::string_view reloadMsg = "reload";
constexpr std::string_view readyMsg = "ready";
constexpr std::string_view buildsMsg = "builds";
constexpr std::string_view checkedMsg = "checked";
// What the verdict socket holds until the old process takes some of it back.
constexpr std::string_view verdictBytes = "vv";

auto address(const std::string & path) -> std::pair<sockaddr_un, socklen_t>
{
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    // With its terminating NUL.
    if (path.size() >= sizeof(addr.sun_path)) {
        throw nix::Error("takeover: '%s' is too long for a socket", path);
    }
    std::ranges::copy(path, std::begin(addr.sun_path));
    return {addr, static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + path.size() + 1)};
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

enum class Woke : uint8_t { none, fd, other };

// Looks (timeout 0) or waits (-1: no limit) until `desc` or, unless -1,
// `other` is readable, and says which, `other` first. A signal does not end
// the wait.
auto await(int desc, std::chrono::milliseconds timeout, int other = -1) -> Woke
{
    // poll() skips a negative fd.
    std::array<pollfd, 2> fds{{
        {.fd = desc, .events = POLLIN, .revents = 0},
        {.fd = other, .events = POLLIN, .revents = 0},
    }};
    while (::poll(fds.data(), fds.size(), static_cast<int>(timeout.count())) < 0) {
        if (errno != EINTR) {
            throw nix::SysError("takeover: poll");
        }
    }
    if (std::get<1>(fds).revents != 0) {
        return Woke::other;
    }
    return std::get<0>(fds).revents != 0 ? Woke::fd : Woke::none;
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
    // A peer gone is an error here, not a SIGPIPE; a signal is not.
    ssize_t sent = 0;
    while ((sent = ::sendmsg(sock, &hdr, MSG_NOSIGNAL)) < 0 && errno == EINTR) {
    }
    if (std::cmp_not_equal(sent, msg.size())) {
        throw nix::SysError("takeover: send");
    }
}

// The next message, empty if the peer has gone, and the fds attached to it.
// Throws if the fds did not fit.
auto receive(int sock) -> std::pair<std::string, std::vector<nix::AutoCloseFD>>
{
    // Its length, whatever it is: a seqpacket socket keeps messages whole.
    ssize_t size = 0;
    while ((size = ::recv(sock, nullptr, 0, MSG_PEEK | MSG_TRUNC | MSG_DONTWAIT)) < 0 && errno == EINTR) {
    }
    std::string buf(static_cast<size_t>(std::max<ssize_t>(size, 1)), '\0');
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
    if (len > 0 && (msg.msg_flags & (MSG_TRUNC | MSG_CTRUNC)) != 0) {
        throw nix::Error("takeover: a message did not fit");
    }
    buf.resize(static_cast<size_t>(std::max<ssize_t>(len, 0)));
    return {std::move(buf), std::move(fds)};
}

// Reads `count` bytes of a socket that holds them.
void takeBack(int sock, size_t count)
{
    std::array<char, verdictBytes.size()> buf{};
    while (count != 0) {
        auto const len = ::read(sock, buf.data(), count);
        if (len > 0) {
            count -= static_cast<size_t>(len);
        } else if (len == 0 || errno != EINTR) {
            return;
        }
    }
}

// A memfd's content, from the start: the sender's writes moved the offset
// both share.
auto readMemfd(int mem) -> std::string
{
    struct stat info{};
    if (::fstat(mem, &info) != 0) {
        throw nix::SysError("takeover: fstat");
    }
    std::string payload(static_cast<size_t>(info.st_size), '\0');
    size_t done = 0;
    while (done < payload.size()) {
        auto const len = ::pread(mem, &payload.at(done), payload.size() - done, static_cast<off_t>(done));
        if (len <= 0) {
            throw nix::SysError("takeover: reading a record");
        }
        done += static_cast<size_t>(len);
    }
    return payload;
}

} // namespace

// NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
auto offerPath(pid_t pid) -> std::optional<std::string>
{
    // systemd lists the unit's runtime directories, separated by ':'.
    auto const dirs = nix::getEnv("RUNTIME_DIRECTORY");
    if (!dirs || dirs->empty()) {
        return std::nullopt;
    }
    return dirs->substr(0, dirs->find(':')) + "/" + std::to_string(pid);
}

auto sameUnit(pid_t pid) -> bool
{
    try {
        return nix::readFile(std::string("/proc/self/cgroup"))
               == nix::readFile("/proc/" + std::to_string(pid) + "/cgroup");
    } catch (nix::Error &) {
        return false;
    }
}

auto readable(int desc) -> bool
{
    return await(desc, std::chrono::milliseconds(0)) != Woke::none;
}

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

Offer::Offer(std::string path_)
    : path(std::move(path_))
    , owner(::getpid())
    , listener(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC | SOCK_NONBLOCK, 0))
{
    auto const [addr, len] = address(path);
    // A process of our pid is gone: it was not us.
    if (::unlink(path.c_str()) != 0 && errno != ENOENT) {
        throw nix::SysError("takeover: removing '%s'", path);
    }
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
    if (::bind(listener.get(), reinterpret_cast<const sockaddr *>(&addr), len) != 0
        || ::listen(listener.get(), 1) != 0) {
        throw nix::SysError("takeover: listening at '%s'", path);
    }
}

Offer::~Offer()
{
    // Never a verdict by default.
    giveVerdict(verdictBytes.size());
    // Nothing offered here any more: a reload finds no offer.
    if (listener && ::getpid() == owner) {
        static_cast<void>(::unlink(path.c_str()));
    }
}

auto Offer::fds() const -> std::vector<int>
{
    if (conn) {
        return {conn.get(), reload.get()};
    }
    if (listener) {
        return {listener.get()};
    }
    return {};
}

auto Offer::poll() -> Event
{
    auto const now = std::chrono::milliseconds(0);
    if (!conn) {
        if (!listener || await(listener.get(), now) != Woke::fd) {
            return Event::none;
        }
        nix::AutoCloseFD fresh(::accept4(listener.get(), nullptr, nullptr, SOCK_CLOEXEC));
        if (!fresh) {
            return Event::none;
        }
        auto const cred = peerCred(fresh.get());
        // Only our user can enter the directory, and every unit of our user.
        // The cgroup is read by pid, which may be another process's once the
        // peer has gone; one in our cgroup would pass for it, and the peer
        // could have handed on its connection. Only a process of our uid gets
        // that far. SO_PEERPIDFD would close the window from Linux 6.5 on;
        // NixOS still supports 6.1.
        if (cred.uid != ::geteuid() || !sameUnit(cred.pid)) {
            logLine(
                LogLevel::info,
                {{"event", "takeover_refused"}, {"pid", std::to_string(cred.pid)}, {"uid", std::to_string(cred.uid)}});
            return Event::none;
        }
        conn = std::move(fresh);
        peerPid = cred.pid;
    }
    switch (await(conn.get(), now, reload.get())) {
    case Woke::none:
        return Event::none;
    case Woke::other:
        return Event::gone;
    case Woke::fd:
        break;
    }
    auto [msg, attached] = receive(conn.get());
    if (!reload) {
        // First the end of its reload, which ends every wait for it.
        if (msg != reloadMsg || attached.size() != 1) {
            return Event::gone;
        }
        reload = std::move(attached.front());
        return Event::requested;
    }
    // Ready only once it holds the sockets.
    return msg == readyMsg && sent ? Event::ready : Event::gone;
}

void Offer::send(const std::vector<int> & fds, std::string_view env)
{
    if (fds.empty() || fds.size() > maxFds) {
        throw nix::Error("takeover: cannot pass %d sockets", fds.size());
    }
    // Never empty on the wire: a zero-length seqpacket reads as EOF.
    sendFds(conn.get(), "\n" + std::string(env), fds);
    sent = true;
}

auto Offer::confirm(
    const std::vector<int> & older,
    std::string_view running,
    const std::function<bool()> & stop,
    const std::function<void()> & keepAlive,
    std::chrono::milliseconds tick) -> std::optional<std::string>
{
    // A takeover passes every link or none: more than a record carries
    // throw.
    try {
        std::array<int, 2> pair{-1, -1};
        if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair.data()) != 0) {
            throw nix::SysError("takeover: socketpair");
        }
        verdictOurs = nix::AutoCloseFD(pair.at(0));
        verdictTheirs = nix::AutoCloseFD(pair.at(1));
        nix::writeFull(verdictOurs.get(), verdictBytes);
        std::vector<int> fds{verdictTheirs.get()};
        fds.insert(fds.end(), older.begin(), older.end());
        sendRecord(conn.get(), buildsMsg, running, fds);
        // Still the main process: it keeps the unit's watchdog.
        for (;;) {
            auto const woke = await(conn.get(), tick, reload.get());
            if (woke == Woke::other) {
                return "its reload is over";
            }
            if (woke == Woke::fd) {
                break;
            }
            keepAlive();
        }
        if (receive(conn.get()).first != checkedMsg) {
            return "it did not take the builds";
        }
    } catch (std::exception & err) {
        return err.what();
    }
    // Its reload failed: whatever the successor does now, the operator was
    // told that this process serves on.
    if (readable(reload.get())) {
        return "its reload is over";
    }
    if (!sdNotify("MAINPID=" + std::to_string(peerPid))) {
        return "systemd could not be told";
    }
    // systemd reads its notifications in order.
    sdNotifyBarrier();
    // It sends nothing until its verdict (Builder::startTelling()), so this
    // is a hang-up: systemd refused a process that was gone, and this one is
    // still the main process. What it sends later is read by the caller.
    if (readable(conn.get())) {
        return "it is gone";
    }
    // From here on the successor is or will be the main process: no way back,
    // and no step that can fail.
    giveVerdict(stop() ? 1 : 0);
    // Nothing connects to this generation any more, and from now on only the
    // successor's records are read.
    static_cast<void>(::unlink(path.c_str()));
    listener.close();
    reload.close();
    return std::nullopt;
}

void Offer::giveVerdict(size_t back)
{
    if (!verdictOurs) {
        return;
    }
    takeBack(verdictTheirs.get(), back);
    // The successor reads what is left once both directions are shut.
    static_cast<void>(::shutdown(verdictOurs.get(), SHUT_RDWR));
    verdictOurs.close();
    verdictTheirs.close();
}

void Offer::letGo()
{
    // After the builds: all of the verdict back.
    giveVerdict(verdictBytes.size());
    // Before them: the successor reads the end of the connection.
    conn.close();
    reload.close();
    peerPid = 0;
    sent = false;
}

Predecessor::Predecessor(pid_t pid, const Detached & reload)
    : pid_(pid)
    , sock(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0))
{
    auto const path = offerPath(pid);
    if (!path) {
        throw NoOffer("process %d offers no takeover: the unit has no RuntimeDirectory=", pid);
    }
    auto const [addr, len] = address(*path);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
    if (::connect(sock.get(), reinterpret_cast<const sockaddr *>(&addr), len) != 0) {
        if (errno == ENOENT || errno == ECONNREFUSED) {
            throw NoOffer("process %d offers no takeover", pid);
        }
        throw nix::SysError("takeover: connecting to '%s'", *path);
    }
    // Only the process that listens there may answer.
    if (auto const cred = peerCred(sock.get()); cred.pid != pid || cred.uid != ::geteuid()) {
        throw nix::Error("takeover: process %d (uid %d) answered for process %d", cred.pid, cred.uid, pid);
    }
    sendFds(sock.get(), reloadMsg, {reload.reloadFd()});
    if (await(sock.get(), std::chrono::milliseconds(-1), reload.reloadFd()) == Woke::other) {
        throw nix::Error("takeover: the reload is over");
    }
    auto [msg, passed] = receive(sock.get());
    if (msg.empty() || passed.empty()) {
        throw nix::Error("takeover: process %d did not hand over its sockets", pid);
    }
    for (auto & passedFd : passed) {
        fds_.push_back(passedFd.release());
    }
    env_ = msg.substr(1);
}

auto Predecessor::ready() -> std::string
{
    sendFds(sock.get(), readyMsg, {});
    // Until it sends the builds or lets go: no MAINPID= before the builds.
    await(sock.get(), std::chrono::milliseconds(-1));
    auto record = readRecord(sock.get());
    if (!record) {
        throw LetGo("takeover: process %d let go", pid_);
    }
    if (record->kind != buildsMsg || record->fds.empty()) {
        throw nix::Error("takeover: process %d sent '%s'", pid_, record->kind);
    }
    verdict = std::move(record->fds.front());
    // Before the verdict: from then on nothing may fail.
    older_.reserve(record->fds.size());
    older_.push_back(std::make_shared<Link>(std::move(sock)));
    for (auto & older : record->fds | std::views::drop(1)) {
        older_.push_back(std::make_shared<Link>(std::move(older)));
    }
    return std::move(record->payload);
}

auto Predecessor::confirm() -> bool
{
    sendFds(older_.front()->fd(), checkedMsg, {});
    // The verdict is what is left once the old process has shut the socket.
    // Every failure of poll and read here (EINTR, ENOMEM) is retried.
    pollfd hangUp{.fd = verdict.get(), .events = 0, .revents = 0};
    while (::poll(&hangUp, 1, -1) < 0) {
    }
    std::array<char, verdictBytes.size() + 1> buf{};
    size_t left = 0;
    for (ssize_t len = 0; (len = ::read(verdict.get(), buf.data(), buf.size())) != 0;) {
        left += static_cast<size_t>(std::max<ssize_t>(len, 0));
    }
    if (left < verdictBytes.size() - 1) {
        throw LetGo("takeover: process %d let go", pid_);
    }
    return left < verdictBytes.size();
}

Link::Link(nix::AutoCloseFD sock_)
    : sock(std::move(sock_))
    // Whoever listened: the generation the link was made to.
    , pid_(peerCred(sock.get()).pid)
{
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): kind, then payload.
void sendRecord(int sock, std::string_view kind, std::string_view payload, const std::vector<int> & fds)
{
    if (fds.size() >= maxFds) {
        throw nix::Error("takeover: a record cannot pass %d fds", fds.size());
    }
    nix::AutoCloseFD const mem(::memfd_create("nix-grpc-daemon-takeover", MFD_CLOEXEC));
    if (!mem) {
        throw nix::SysError("takeover: memfd_create");
    }
    nix::writeFull(mem.get(), payload);
    std::vector<int> all{mem.get()};
    all.insert(all.end(), fds.begin(), fds.end());
    sendFds(sock, kind, all);
}

auto readRecord(int sock) -> std::optional<Record>
{
    auto [kind, attached] = receive(sock);
    if (kind.empty()) {
        return std::nullopt;
    }
    if (attached.empty()) {
        throw nix::Error("takeover: a record without its payload");
    }
    Record record{.kind = std::move(kind), .payload = readMemfd(attached.front().get()), .fds = {}};
    std::ranges::move(attached | std::views::drop(1), std::back_inserter(record.fds));
    return record;
}

void waitAny(const std::vector<int> & fds, std::chrono::milliseconds timeout)
{
    std::vector<pollfd> watched;
    watched.reserve(fds.size());
    for (int const desc : fds) {
        watched.push_back({.fd = desc, .events = POLLIN, .revents = 0});
    }
    if (::poll(watched.data(), watched.size(), static_cast<int>(timeout.count())) < 0 && errno != EINTR) {
        throw nix::SysError("takeover: poll");
    }
}

Detached::Detached()
{
    nix::Pipe verdictPipe;
    verdictPipe.create();
    // The control process holds the write side: one byte once the manager
    // has adopted the daemon, and its exit hangs it up.
    nix::Pipe reloadPipe;
    reloadPipe.create();
    char byte = 0;
    auto const middle = ::fork();
    if (middle < 0) {
        throw nix::SysError("takeover: fork");
    }
    if (middle > 0) {
        // systemd's control process. A signal does not end its waits: only
        // the daemon's verdict, or systemd's SIGKILL, ends the reload.
        verdictPipe.writeSide.close();
        reloadPipe.readSide.close();
        while (::waitpid(middle, nullptr, 0) < 0 && errno == EINTR) {
        }
        // The kernel gives a process's children to the reaper before the
        // process can be waited for (exit_notify()).
        static_cast<void>(::write(reloadPipe.writeSide.get(), &byte, 1));
        for (;;) {
            auto const len = ::read(verdictPipe.readSide.get(), &byte, 1);
            if (len < 0 && errno == EINTR) {
                continue;
            }
            ::_exit(len == 1 && byte == 0 ? EXIT_SUCCESS : EXIT_FAILURE);
        }
    }
    // The child between them: forks the daemon and leaves. Only the control
    // process may hold the write side of `reload`.
    reloadPipe.writeSide.close();
    if (auto const daemon = ::fork(); daemon != 0) {
        ::_exit(daemon > 0 ? EXIT_SUCCESS : EXIT_FAILURE);
    }
    verdict = std::move(verdictPipe.writeSide);
    reload = std::move(reloadPipe.readSide);
    ssize_t len = 0;
    while ((len = ::read(reload.get(), &byte, 1)) < 0 && errno == EINTR) {
    }
    if (len != 1) {
        throw nix::Error("takeover: the reload is over");
    }
}

void Detached::report(bool succeeded)
{
    char const byte = succeeded ? 0 : 1;
    static_cast<void>(::write(verdict.get(), &byte, 1));
    verdict.close();
}

} // namespace nixgrpc::takeover
