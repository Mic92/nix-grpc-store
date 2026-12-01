#pragma once
// Hands a socket-activated daemon over to its next generation inside the
// same systemd unit. `systemctl reload` runs the new generation as ExecReload
// with the main process's PID. It forks twice (Detached): the parent is
// systemd's control process and exits once the takeover is done, the
// grandchild goes on as the daemon.
//
// The daemon connects to the main process (Predecessor -> Offer), which sends
// its listening sockets and the sd_notify environment systemd gave it. When
// the daemon serves, it says so. The old process then makes it the unit's
// main process (MAINPID=) and, once systemd has read that and the new one
// still lives, confirms; otherwise it serves on. The connection between the
// two stays open for as long as the old process lives: systemd kills the rest
// of the unit (KillMode=mixed) as soon as the main process exits, so the new
// one must not end before the old one has.

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <sys/types.h>

#include <nix/util/error.hh>
#include <nix/util/file-descriptor.hh>

namespace nixgrpc::takeover {

class Detached;

// The main process makes no offer at all, as one started before takeovers
// existed. Every other failure of a takeover is a plain error.
class NoOffer : public nix::Error
{
public:
    using nix::Error::Error;
};

// How long a successor may take to serve. systemd's timeout for the reload
// ends only the control process, not a daemon that hangs.
constexpr std::chrono::seconds readyPatience{120};
// How long the old process may take to confirm.
constexpr std::chrono::seconds okPatience{30};
// How long the old process may take to send its sockets. A reload without a
// timeout (TimeoutStartSec=infinity) would otherwise leave the successor
// waiting for good on an old process that hangs.
constexpr std::chrono::seconds socketsPatience{30};

// The main process's side, driven from one thread.
class Offer
{
public:
    // Listens where Predecessor looks for this process.
    Offer();

    enum class Event : uint8_t {
        none,      // nothing happened within the timeout
        requested, // a process of this user and unit asks: send() or reject()
        ready,     // it serves now: makeMain(), then accept() or reject()
        gone,      // it left or did not get ready in time: reject()
    };

    auto wait(std::chrono::milliseconds timeout) -> Event;

    // Who asked.
    [[nodiscard]] auto peer() const -> pid_t
    {
        return peerPid;
    }

    void send(const std::vector<int> & fds, std::string_view env, std::chrono::milliseconds patience = readyPatience);
    // After `ready`: asks systemd to make the successor the unit's main
    // process and waits up to `timeout` until systemd has read that. True if
    // the successor lives then, so it lived when systemd checked it. False if
    // it is gone, which systemd refuses, or if systemd did not answer.
    auto makeMain(std::chrono::milliseconds timeout) -> bool;
    // Confirms to the successor that it is the main process now.
    void accept();
    void reject();

private:
    nix::AutoCloseFD listener;
    nix::AutoCloseFD conn;
    pid_t peerPid = 0;
    [[maybe_unused]] bool sent = false; // Read on Linux only.
    std::chrono::steady_clock::time_point deadline;
};

// The successor's side.
class Predecessor
{
public:
    // Connects to main process `pid` and receives what Offer::send() sent.
    // Throws NoOffer if nothing listens there, and an error if systemd gives
    // up on `reload`, if any, meanwhile, or if the sockets do not come
    // within `patience`.
    explicit Predecessor(
        pid_t pid, const Detached * reload = nullptr, std::chrono::milliseconds patience = socketsPatience);

    [[nodiscard]] auto fds() const -> const std::vector<int> &
    {
        return fds_;
    }

    [[nodiscard]] auto env() const -> const std::string &
    {
        return env_;
    }

    [[nodiscard]] auto pid() const -> pid_t
    {
        return pid_;
    }

    // We serve. Returns once the predecessor has made us the main process;
    // throws if it has not within `patience`.
    void ready(std::chrono::milliseconds patience = okPatience);
    // False once the predecessor has exited.
    auto alive() -> bool;

private:
    pid_t pid_;
    nix::AutoCloseFD sock;
    std::vector<int> fds_;
    std::string env_;
};

// The forks for ExecReload, before any thread exists. The parent is systemd's
// control process: it exits with success once the daemon reports, with
// failure if the daemon ends without. The daemon, its grandchild, returns
// once the child between them is gone, so that it is a child of systemd's
// manager: systemd does not wait on stop for a main process that is not.
class Detached
{
public:
    Detached();
    // Hangs up once the control process is gone, as when systemd gives up on
    // the reload and kills it.
    [[nodiscard]] auto reloadFd() const -> int
    {
        return reload.get();
    }
    // Throws if the control process is gone.
    void ensureReloadWaits() const;
    // The takeover is done.
    void report();

private:
    nix::AutoCloseFD verdict;
    nix::AutoCloseFD reload;
};

// The start of a successor under `reload`. If main process `pid` makes no
// offer, the reload does what it did before takeovers: the process gets
// SIGTERM, on which it drains, the reload is reported done, and this returns
// nothing: the caller leaves, and systemd starts the next generation.
auto takeOverOrDrain(pid_t pid, Detached & reload) -> std::optional<Predecessor>;

// What systemd told this process about sd_notify, as Offer::send() passes it.
auto notifyEnv() -> std::string;
// Sets what notifyEnv() returned, and nothing else. Before any thread exists.
void applyNotifyEnv(std::string_view env);

} // namespace nixgrpc::takeover
