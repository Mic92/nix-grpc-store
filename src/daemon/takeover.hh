#pragma once
// Hands a socket-activated daemon over to its next generation inside the
// same systemd unit (Linux only). `systemctl reload` runs the new generation
// as ExecReload with the main process's PID. It forks twice (Detached): the
// parent is systemd's control process and exits with the takeover's result,
// the grandchild goes on as the daemon.
//
// The main process offers takeovers on a socket in the unit's runtime
// directory, which only the unit's user can enter. The daemon connects to it
// (Predecessor -> Offer) and passes the end of a pipe that hangs up when the
// reload is over. The main process stops accepting and sends its listening
// sockets and the sd_notify environment systemd gave it. When the daemon
// serves, it says so, and the old process sends it the builds it hands over,
// its links (below) and one end of a verdict socket holding two bytes. The
// daemon checks the builds and says so. Unless the reload is over by then,
// the old process makes it the unit's main process (MAINPID=), waits until
// systemd has read that, and gives its verdict unless the daemon has gone.
// Only then does the daemon accept.
//
// The verdict rule: after MAINPID= the old process only takes bytes back out
// of the verdict socket and shuts it down, so the verdict cannot be lost:
// none taken back, the daemon is the main process; one, it is and the unit is
// to stop; both, it is let go. Before the builds, the old process lets go by
// closing the connection. A shutdown, not a close, ends the verdict: a child
// of the old process that holds a copy of the socket does not delay it. A
// crashed old process takes back nothing; before MAINPID= systemd then ends
// the unit with its main process. So exactly one process serves.
//
// A main process that offers nothing, as one from before takeovers, is
// stopped as before takeovers if it is one of this unit: SIGTERM, and it
// drains.
//
// The connection between two generations stays open for as long as the
// older one lives: a Link. systemd kills the rest of the unit (KillMode=mixed)
// as soon as the main process exits, so the main process neither idles out
// nor stops while an older generation lives. The old process passes on its
// links to the generations older than itself with the builds, so the main
// process watches every one of them and a generation that handed over exits
// once it has drained.
//
// The builds are a record, and so is everything on a link after them: the end
// of each build the old process runs and, from the new one, the scheduler's
// revokes and who waits for a build. A record's payload is in a memfd: it
// arrives whole or not at all, and has no size limit. A passed link keeps the
// records not read yet.
//
// No step has a clock of its own: each wait ends on the peer's message (for
// the barrier, systemd's), the peer's exit, or the end of the reload, which
// systemd bounds (TimeoutStartSec=). The main process waits in its serve
// loop's ticks, and keeps its watchdog meanwhile.

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <sys/types.h>

#include <nix/util/error.hh>
#include <nix/util/file-descriptor.hh>

namespace nixgrpc::takeover {

// As many fds as one message carries (the kernel's SCM_MAX_FD).
constexpr size_t maxFds = 253;

// Where main process `pid` offers takeovers: in the unit's runtime directory
// (RuntimeDirectory=), nothing without one.
auto offerPath(pid_t pid) -> std::optional<std::string>;

// Whether process `pid` runs in this process's cgroup: in a unit without
// delegation, whether it is one of this unit.
auto sameUnit(pid_t pid) -> bool;

class Detached;

// The main process's side, driven from one thread.
class Offer
{
public:
    // Listens at `path` (offerPath()), in place of a socket a process of the
    // same pid left there.
    explicit Offer(std::string path);
    ~Offer();
    Offer(const Offer &) = delete;
    Offer(Offer &&) = delete;
    auto operator=(const Offer &) -> Offer & = delete;
    auto operator=(Offer &&) -> Offer & = delete;

    enum class Event : uint8_t {
        none,      // nothing to do yet
        requested, // a process of this user and unit asks: send() or letGo()
        ready,     // it serves now: confirm() or letGo()
        gone,      // it left, or the reload is over: letGo()
    };

    // What to wait for, readable, before poll(). After confirm(): the
    // successor's records, until it hangs up.
    [[nodiscard]] auto fds() const -> std::vector<int>;
    // The next event, without waiting.
    auto poll() -> Event;

    // Who asked.
    [[nodiscard]] auto peer() const -> pid_t
    {
        return peerPid;
    }

    void send(const std::vector<int> & fds, std::string_view env);
    // After `ready`: passes the successor `running`, the builds this process
    // hands over, and `older`, its links that still live. Once the successor
    // has checked them, and unless the reload is over by then, asks systemd
    // to make it the unit's main process and returns once systemd has read
    // that and the successor has its verdict: nothing then, else why not,
    // and letGo() follows. `stop`, asked after MAINPID=: whether the unit is
    // to stop, as this process was told while it was the main one. While it
    // waits for the successor, `keepAlive` runs every `tick`.
    auto confirm(
        const std::vector<int> & older,
        std::string_view running,
        const std::function<bool()> & stop,
        const std::function<void()> & keepAlive,
        std::chrono::milliseconds tick) -> std::optional<std::string>;
    // Lets go of the successor, which then exits: a close(), which cannot
    // fail.
    void letGo();
    // After confirm(): the connection to the successor.
    [[nodiscard]] auto successor() const -> int
    {
        return conn.get();
    }

private:
    std::string path;
    // Removes the socket: not a child that inherited this.
    pid_t owner;
    nix::AutoCloseFD listener;
    nix::AutoCloseFD conn;
    // The successor's reload: hangs up once that is over.
    nix::AutoCloseFD reload;
    // Both ends of the verdict socket, from the builds on: the successor's
    // holds the bytes.
    nix::AutoCloseFD verdictOurs;
    nix::AutoCloseFD verdictTheirs;
    // Takes `back` of the bytes back and ends the verdict.
    void giveVerdict(size_t back);
    pid_t peerPid = 0;
    // send() passed the sockets.
    bool sent = false;
};

// A connection to an older generation of this unit, open for as long as that
// generation lives.
class Link
{
public:
    explicit Link(nix::AutoCloseFD sock);

    // The generation at the other end.
    [[nodiscard]] auto pid() const -> pid_t
    {
        return pid_;
    }

    [[nodiscard]] auto fd() const -> int
    {
        return sock.get();
    }

private:
    nix::AutoCloseFD sock;
    pid_t pid_ = 0;
};

// The main process offers no takeover: none in its runtime directory, or the
// process that offered one there is gone.
class NoOffer : public nix::Error
{
public:
    using nix::Error::Error;
};

// The main process let go of its successor, which did not become the main
// process.
class LetGo : public nix::Error
{
public:
    using nix::Error::Error;
};

// The successor's side.
class Predecessor
{
public:
    // Connects to main process `pid` and receives what Offer::send() sent.
    // Throws NoOffer if it offers none, and throws if `reload` is over first.
    Predecessor(pid_t pid, const Detached & reload);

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

    // We serve. Returns the builds the predecessor hands over
    // (Offer::confirm()); throws LetGo if it let go of us instead.
    auto ready() -> std::string;

    // From ready() on: the predecessor and the generations older than it that
    // still live.
    [[nodiscard]] auto older() const -> const std::vector<std::shared_ptr<Link>> &
    {
        return older_;
    }

    // The builds checked: returns once the predecessor has made us the main
    // process, with whether the unit is to stop; throws LetGo if it let go of
    // us instead. Once the predecessor has asked systemd, nothing here fails.
    auto confirm() -> bool;

private:
    pid_t pid_;
    nix::AutoCloseFD sock;
    std::vector<int> fds_;
    std::string env_;
    // From ready() on: the predecessor's link holds `sock`.
    nix::AutoCloseFD verdict;
    std::vector<std::shared_ptr<Link>> older_;
};

// The forks for ExecReload, before any thread exists. The parent is systemd's
// control process: it exits with what the daemon reports, with failure if
// the daemon ends without a report. The child between them leaves at once, so
// that the kernel gives the daemon, its grandchild, to the manager: systemd
// supervises as a main process only a child of its own. The control process
// says when that happened: the daemon returns from the constructor then, and
// throws if the reload is over first.
class Detached
{
public:
    Detached();
    // Hangs up once the control process is gone: the reload is over, as when
    // systemd gives up on it and kills the control process.
    [[nodiscard]] auto reloadFd() const -> int
    {
        return reload.get();
    }
    // Whether the takeover succeeded: the reload's exit status.
    void report(bool succeeded);

private:
    nix::AutoCloseFD verdict;
    nix::AutoCloseFD reload;
};

// A record on a link: `kind`, with `payload` in a memfd and `fds` after it.
void sendRecord(int sock, std::string_view kind, std::string_view payload, const std::vector<int> & fds = {});
struct Record
{
    std::string kind;
    std::string payload;
    std::vector<nix::AutoCloseFD> fds;
};
// The next record on `sock`, nothing once the peer has gone.
auto readRecord(int sock) -> std::optional<Record>;
// Whether `desc` is readable now: a record or a hang-up.
auto readable(int desc) -> bool;
// Returns once one of `fds` is readable, after `timeout`, or on a signal.
void waitAny(const std::vector<int> & fds, std::chrono::milliseconds timeout);

// What systemd told this process about sd_notify, as Offer::send() passes it.
auto notifyEnv() -> std::string;
// Sets what notifyEnv() returned, and nothing else. Before any thread exists.
void applyNotifyEnv(std::string_view env);

} // namespace nixgrpc::takeover
