// The handshake of takeover.hh between processes of one test, as the old
// and new generation of a unit would run it. Every wait of the test process
// is bounded by kLimit, so a step that never comes fails an assertion.

#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <fcntl.h>
#include <linux/prctl.h>
#include <sys/poll.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

#include <signal.h> // NOLINT(modernize-deprecated-headers): kill and SIGKILL are POSIX, not in <csignal>.
#include <stdlib.h> // NOLINT(modernize-deprecated-headers): setenv and WIFEXITED are POSIX.

#include <nix/util/environment-variables.hh>
#include <nix/util/error.hh>
#include <nix/util/file-descriptor.hh>

#include "takeover.hh"

using nixgrpc::takeover::Detached;
using nixgrpc::takeover::Offer;
using nixgrpc::takeover::Predecessor;
using Event = Offer::Event;

namespace {
// What geteuid() says in this process, if not the kernel's.
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables,misc-include-cleaner): geteuid() reads it; uid_t comes from <sys/types.h>.
std::optional<uid_t> euid;
} // namespace

// takeover.cc's geteuid(): a test may play a process of another user.
extern "C" auto geteuid() noexcept -> uid_t
{
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): syscall(2) is variadic.
    return euid.value_or(static_cast<uid_t>(::syscall(SYS_geteuid)));
}

namespace {

constexpr std::chrono::seconds kLimit{20};
constexpr std::chrono::milliseconds atOnce{0};
constexpr std::chrono::milliseconds noLimit{-1};
// Longer than any sd_notify message these tests send.
constexpr size_t kMessage = 256;
constexpr suseconds_t kTickUsec = 1000;

// Where the handler of SIGALRM says that it ran, if anywhere.
int ticked = -1; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables): a signal handler reads it.

// SIGALRM again and again from now on, so that one comes during a wait.
void tick()
{
    // NOLINTBEGIN(misc-include-cleaner): <signal.h> forwards these.
    struct sigaction act{};
    act.sa_handler = [](int) -> void {
        if (ticked != -1) {
            (void) ::write(ticked, "t", 1);
        }
    };
    assert(::sigaction(SIGALRM, &act, nullptr) == 0);
    // NOLINTEND(misc-include-cleaner)
    itimerval const every{.it_interval = {.tv_sec = 0, .tv_usec = kTickUsec}, .it_value = {.tv_sec = 0, .tv_usec = kTickUsec}};
    assert(::setitimer(ITIMER_REAL, &every, nullptr) == 0);
}

// Runs `body` in a child; its exit status is whether it held.
// NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <unistd.h>.
auto spawn(const std::function<bool()> & body) -> pid_t
{
    auto const pid = ::fork();
    assert(pid >= 0);
    if (pid == 0) {
        // Dies with the test: a failed assert there ends the run, not waits on us.
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): prctl(2) is variadic.
        (void) ::prctl(PR_SET_PDEATHSIG, SIGKILL, 0, 0, 0);
        bool held = false;
        try {
            held = body();
        } catch (...) { // NOLINT(bugprone-empty-catch): the exit status says it
        }
        ::_exit(held ? 0 : 1);
    }
    return pid;
}

auto comes(int desc) -> bool
{
    pollfd pfd{.fd = desc, .events = POLLIN, .revents = 0};
    return ::poll(&pfd, 1, static_cast<int>(std::chrono::milliseconds(kLimit).count())) == 1;
}

// What `desc` says next, as text.
auto said(int desc) -> std::string
{
    std::array<char, kMessage> buf{};
    assert(comes(desc));
    auto const len = ::read(desc, buf.data(), buf.size());
    return {buf.data(), static_cast<size_t>(len > 0 ? len : 0)};
}

// How `pid` ended, as waitpid(2) says it.
auto endOf(pid_t pid) -> int
{
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): syscall(2) is variadic.
    nix::AutoCloseFD const handle(static_cast<int>(::syscall(SYS_pidfd_open, pid, 0)));
    assert(comes(handle.get()));
    int status = 0;
    assert(::waitpid(pid, &status, 0) == pid);
    return status;
}

auto exitStatus(pid_t pid) -> int
{
    auto const status = endOf(pid);
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

void theSuccessorGetsTheSocketsAndSeesThePredecessorGo()
{
    auto offer = std::make_unique<Offer>();
    auto const self = ::getpid();
    // Stands in for a listening socket: whatever reads it reads what we write.
    nix::Pipe listening;
    listening.create();
    nix::Pipe sawUs;
    sawUs.create();
    nix::Pipe left; // closed: this process's offer is gone
    left.create();
    auto const child = spawn([&] -> bool {
        left.writeSide.close();
        Predecessor pred(self);
        bool held = pred.pid() == self && pred.fds().size() == 1;
        char byte = 0;
        held = held && ::read(pred.fds().front(), &byte, 1) == 1 && byte == 'x';
        nixgrpc::takeover::applyNotifyEnv(pred.env());
        held = held && nix::getEnv("NOTIFY_SOCKET") == "/run/systemd/notify" && nix::getEnv("WATCHDOG_USEC") == "15000000"
               && !nix::getEnv("LD_PRELOAD");
        auto links = pred.ready();
        held = links.size() == 1 && links.front().pid() == self && links.front().alive() && held;
        (void) ::write(sawUs.writeSide.get(), "s", 1);
        (void) ::read(left.readSide.get(), &byte, 1);
        return held && !links.front().alive();
    });
    // The name is taken while this offer listens.
    bool taken = false;
    try {
        Offer const second;
    } catch (nix::Error &) {
        taken = true;
    }
    assert(taken);
    assert(offer->wait(kLimit) == Event::requested);
    assert(offer->peer() == child);
    assert(::write(listening.writeSide.get(), "x", 1) == 1);
    // What systemd gave this process, set once the child has its own environment.
    // NOLINTBEGIN(concurrency-mt-unsafe): this test has no threads.
    assert(::setenv("NOTIFY_SOCKET", "/run/systemd/notify", 1) == 0);
    assert(::setenv("WATCHDOG_USEC", "15000000", 1) == 0);
    offer->send({listening.readSide.get()}, nixgrpc::takeover::notifyEnv() + "LD_PRELOAD=/evil.so\n");
    assert(::unsetenv("NOTIFY_SOCKET") == 0);
    assert(::unsetenv("WATCHDOG_USEC") == 0);
    // NOLINTEND(concurrency-mt-unsafe)
    assert(offer->wait(kLimit) == Event::ready);
    assert(offer->peerWatchesOlder());
    offer->accept();
    // Handed over to a successor that watches the older generations itself.
    assert(!nixgrpc::takeover::mustOutliveOlder(offer.get()));
    // The main process waits for them.
    assert(nixgrpc::takeover::mustOutliveOlder(nullptr));
    // The successor still sees us.
    assert(said(sawUs.readSide.get()) == "s");
    offer.reset(); // as when this process exits
    left.writeSide.close();
    assert(exitStatus(child) == 0);
}

// Once it has handed over, the old generation no longer listens: nothing
// connects to it again, and its name is free.
void theOldGenerationStopsListeningOnceItHandedOver()
{
    Offer offer;
    auto const self = ::getpid();
    nix::Pipe listening;
    listening.create();
    auto const child = spawn([&] -> bool {
        // Without our copy of the offer's socket, as a successor systemd starts.
        ::close_range(3, ~0U, 0);
        Predecessor pred(self);
        pred.ready();
        return true;
    });
    assert(offer.wait(kLimit) == Event::requested);
    offer.send({listening.readSide.get()}, "");
    assert(offer.wait(kLimit) == Event::ready);
    offer.accept();
    bool freed = true;
    try {
        Offer const again;
    } catch (nix::Error &) {
        freed = false;
    }
    assert(freed);
    assert(exitStatus(child) == 0);
}

// Three generations: this process, `second` that took over from it, and
// `third` that took over from `second`. With its confirmation `second` passes
// on its link to this one, so `third` sees each of the two go by itself:
// `second` first, while this one lives on.
void theSuccessorWatchesTheOlderGenerationsItIsPassed()
{
    auto first = std::make_unique<Offer>();
    auto const self = ::getpid();
    nix::Pipe listening;
    listening.create();
    nix::Pipe secondOffers; // `second` listens for its successor
    secondOffers.create();
    nix::Pipe secondGoes; // closed: `second` exits
    secondGoes.create();
    auto const second = spawn([&] -> bool {
        secondOffers.readSide.close();
        secondGoes.writeSide.close();
        Predecessor pred(self);
        auto links = pred.ready();
        Offer offer;
        nix::Pipe ours;
        ours.create();
        if (::write(secondOffers.writeSide.get(), "o", 1) != 1 || offer.wait(kLimit) != Event::requested) {
            return false;
        }
        offer.send({ours.readSide.get()}, "");
        if (offer.wait(kLimit) != Event::ready) {
            return false;
        }
        std::vector<int> older;
        older.reserve(links.size());
        for (auto const & link : links) {
            older.push_back(link.fd());
        }
        offer.accept(older);
        char byte = 0;
        (void) ::read(secondGoes.readSide.get(), &byte, 1);
        return true;
    });
    secondOffers.writeSide.close();
    secondGoes.readSide.close();
    assert(first->wait(kLimit) == Event::requested);
    first->send({listening.readSide.get()}, "");
    assert(first->wait(kLimit) == Event::ready);
    first->accept();
    assert(said(secondOffers.readSide.get()) == "o");

    nix::Pipe report; // `third`: 'l' it has both links, 's' `second` went first
    report.create();
    auto const third = spawn([&] -> bool {
        // Only what a successor of its own has: not this process's side of
        // its link to `second`, which would keep that link up for it.
        auto const keep = static_cast<unsigned>(report.writeSide.get());
        ::close_range(3, keep - 1, 0);
        ::close_range(keep + 1, ~0U, 0);
        Predecessor pred(second);
        auto links = pred.ready();
        if (links.size() != 2 || links.front().pid() != second || links.back().pid() != self
            || ::write(report.writeSide.get(), "l", 1) != 1) {
            return false;
        }
        // A link is readable once its generation has gone.
        if (!comes(links.front().fd()) || links.front().alive() || !links.back().alive()
            || ::write(report.writeSide.get(), "s", 1) != 1) {
            return false;
        }
        return comes(links.back().fd()) && !links.back().alive();
    });
    report.writeSide.close();
    assert(said(report.readSide.get()) == "l");
    secondGoes.writeSide.close();
    assert(exitStatus(second) == 0);
    assert(said(report.readSide.get()) == "s");
    first.reset(); // as when this process exits
    assert(exitStatus(third) == 0);
}

// A successor that predates links, as a rollback starts one: it says "ready"
// with nothing attached and reads the answer with recv(). It does not watch
// the older generations, and still gets its "ok".
void aSuccessorThatPredatesLinksDoesNotWatchTheOlderGenerations()
{
    Offer offer;
    auto const self = ::getpid();
    nix::Pipe listening;
    listening.create();
    auto const child = spawn([&] -> bool {
        nix::AutoCloseFD const sock(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0));
        sockaddr_un addr{};
        addr.sun_family = AF_UNIX;
        auto const name = "nix-grpc-daemon/takeover/" + std::to_string(self);
        name.copy(&addr.sun_path[1], name.size());
        auto const len = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + 1 + name.size());
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
        if (::connect(sock.get(), reinterpret_cast<const sockaddr *>(&addr), len) != 0) {
            return false;
        }
        std::array<char, kMessage> buf{};
        // The sockets: recv() closes them.
        std::string_view const ready = "ready";
        if (::recv(sock.get(), buf.data(), buf.size(), 0) <= 0
            || ::send(sock.get(), ready.data(), ready.size(), 0) != static_cast<ssize_t>(ready.size())) {
            return false;
        }
        auto const got = ::recv(sock.get(), buf.data(), buf.size(), 0);
        return got == 2 && std::string(buf.data(), 2) == "ok";
    });
    assert(offer.wait(kLimit) == Event::requested);
    offer.send({listening.readSide.get()}, "");
    assert(offer.wait(kLimit) == Event::ready);
    assert(!offer.peerWatchesOlder());
    offer.accept({listening.readSide.get()});
    // Handed over to one that watches this process alone: this one waits
    // for the older generations itself.
    assert(nixgrpc::takeover::mustOutliveOlder(&offer));
    assert(exitStatus(child) == 0);
}

void aSuccessorThatDoesNotServeGivesTheNodeBack()
{
    Offer offer;
    auto const self = ::getpid();
    nix::Pipe listening;
    listening.create();
    nix::Pipe hold; // closed: the child goes
    hold.create();
    // One that hangs: its time runs out.
    auto const hangs = spawn([&] -> bool {
        hold.writeSide.close();
        Predecessor const pred(self);
        char byte = 0;
        (void) ::read(hold.readSide.get(), &byte, 1);
        return true;
    });
    assert(offer.wait(kLimit) == Event::requested);
    offer.send({listening.readSide.get()}, "", atOnce);
    assert(offer.wait(atOnce) == Event::gone);
    offer.reject();
    hold.writeSide.close();
    assert(exitStatus(hangs) == 0);
    // One that dies before it serves.
    auto const dies = spawn([&] -> bool {
        Predecessor const pred(self);
        return true; // and gone, without ready()
    });
    assert(offer.wait(kLimit) == Event::requested);
    offer.send({listening.readSide.get()}, "");
    assert(offer.wait(kLimit) == Event::gone);
    offer.reject();
    assert(exitStatus(dies) == 0);
    // And the next one may try.
    auto const again = spawn([&] -> bool {
        Predecessor pred(self);
        pred.ready();
        return true;
    });
    assert(offer.wait(kLimit) == Event::requested);
    offer.send({listening.readSide.get()}, "");
    assert(offer.wait(kLimit) == Event::ready);
    offer.accept();
    assert(exitStatus(again) == 0);
}

void aRejectedSuccessorDoesNotTakeOver()
{
    Offer offer;
    auto const self = ::getpid();
    nix::Pipe listening;
    listening.create();
    // Rejected before it has the sockets, and once it serves.
    for (bool const served : {false, true}) {
        auto const child = spawn([&] -> bool {
            try {
                Predecessor pred(self);
                pred.ready();
            } catch (nix::Error &) {
                return true;
            }
            return false;
        });
        assert(offer.wait(kLimit) == Event::requested);
        if (served) {
            offer.send({listening.readSide.get()}, "");
            assert(offer.wait(kLimit) == Event::ready);
        }
        offer.reject();
        assert(exitStatus(child) == 0);
    }
}

// A successor reads at most 16 sockets: more are refused before any is sent.
void anOfferPassesNoMoreSocketsThanASuccessorReads()
{
    constexpr size_t tooMany = 17;
    Offer offer;
    auto const self = ::getpid();
    nix::Pipe listening;
    listening.create();
    auto const child = spawn([&] -> bool {
        try {
            Predecessor const pred(self);
        } catch (nix::Error &) {
            return true;
        }
        return false;
    });
    assert(offer.wait(kLimit) == Event::requested);
    bool refused = false;
    try {
        offer.send(std::vector<int>(tooMany, listening.readSide.get()), "");
    } catch (nix::Error & err) {
        refused = std::string(err.what()).contains("cannot pass");
    }
    assert(refused);
    // Nor none.
    bool refusedNone = false;
    try {
        offer.send({}, "");
    } catch (nix::Error & err) {
        refusedNone = std::string(err.what()).contains("cannot pass");
    }
    assert(refusedNone);
    offer.reject();
    assert(exitStatus(child) == 0);
}

// What the successor does not take in whole is an error, not a part taken:
// an environment longer than it reads...
void anEnvironmentThatDoesNotFitIsAnError()
{
    constexpr size_t tooLong = 8192;
    Offer offer;
    auto const self = ::getpid();
    nix::Pipe listening;
    listening.create();
    auto const child = spawn([&] -> bool {
        try {
            Predecessor const pred(self);
        } catch (nix::Error & err) {
            return std::string(err.what()).contains("did not hand over");
        }
        return false;
    });
    assert(offer.wait(kLimit) == Event::requested);
    offer.send({listening.readSide.get()}, std::string(tooLong, 'x'));
    assert(exitStatus(child) == 0);
}

// ... and links it has no room for, here at its limit of open files.
void linksThatDoNotArriveAreAnError()
{
    Offer offer;
    auto const self = ::getpid();
    nix::Pipe listening;
    listening.create();
    auto const child = spawn([&] -> bool {
        Predecessor pred(self);
        // Room for the pipe ready() makes, and for nothing it receives.
        int room = 0;
        {
            // NOLINTBEGIN(cppcoreguidelines-pro-type-vararg): open(2) is variadic.
            nix::AutoCloseFD const first(::open("/dev/null", O_RDONLY | O_CLOEXEC));
            nix::AutoCloseFD const second(::open("/dev/null", O_RDONLY | O_CLOEXEC));
            // NOLINTEND(cppcoreguidelines-pro-type-vararg)
            room = second.get() + 1;
        }
        rlimit limit{};
        if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) {
            return false;
        }
        limit.rlim_cur = static_cast<rlim_t>(room);
        if (::setrlimit(RLIMIT_NOFILE, &limit) != 0) {
            return false;
        }
        try {
            pred.ready();
        } catch (nix::Error & err) {
            return std::string(err.what()).contains("did not fit");
        }
        return false;
    });
    assert(offer.wait(kLimit) == Event::requested);
    offer.send({listening.readSide.get()}, "");
    assert(offer.wait(kLimit) == Event::ready);
    offer.accept({listening.readSide.get()});
    assert(exitStatus(child) == 0);
}

void noTakeoverFromAProcessThatOffersNone()
{
    bool refused = false;
    try {
        Predecessor const pred(::getpid());
    } catch (nix::Error & err) {
        refused = std::string(err.what()).contains("offers no takeover");
    }
    assert(refused);
}

// A main process that makes no offer, as one started before takeovers
// existed, gets what a reload gave it then: SIGTERM, and the reload succeeds.
void aMainProcessWithoutAnOfferIsToldToDrain()
{
    nix::Pipe hold; // never written: the old process waits for its signal
    hold.create();
    auto const old = spawn([&] -> bool {
        char byte = 0;
        (void) ::read(hold.readSide.get(), &byte, 1);
        return false;
    });
    auto const reload = spawn([&] -> bool {
        Detached detached;
        ::_exit(nixgrpc::takeover::takeOverOrDrain(old, detached) ? 1 : 0);
    });
    assert(exitStatus(reload) == 0);
    auto const status = endOf(old);
    assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGTERM);
}

// A process that takes takeover.cc's name for the offer of process `pid`,
// and hangs up on whoever connects. Returns once it listens.
auto impostorOf(pid_t pid) -> pid_t
{
    nix::Pipe listens;
    listens.create();
    auto const impostor = spawn([&] -> bool {
        nix::AutoCloseFD const sock(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0));
        sockaddr_un addr{};
        addr.sun_family = AF_UNIX;
        auto const name = "nix-grpc-daemon/takeover/" + std::to_string(pid);
        name.copy(&addr.sun_path[1], name.size());
        auto const len = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + 1 + name.size());
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
        if (::bind(sock.get(), reinterpret_cast<const sockaddr *>(&addr), len) != 0 || ::listen(sock.get(), 1) != 0
            || ::write(listens.writeSide.get(), "l", 1) != 1) {
            return false;
        }
        nix::AutoCloseFD const conn(::accept(sock.get(), nullptr, nullptr));
        return static_cast<bool>(conn);
    });
    assert(said(listens.readSide.get()) == "l");
    return impostor;
}

// The name of an offer is no proof of who listens on it.
void noTakeoverFromAnImpostor()
{
    auto const self = ::getpid();
    auto const impostor = impostorOf(self);
    bool refused = false;
    try {
        Predecessor const pred(self);
    } catch (nix::Error & err) {
        refused = std::string(err.what()).contains("answered for");
    }
    assert(refused);
    assert(exitStatus(impostor) == 0);
}

// Nor from a process of another user, which may have come to have the pid
// of the main process.
void noTakeoverFromAProcessOfAnotherUser()
{
    Offer offer;
    auto const self = ::getpid();
    auto const child = spawn([&] -> bool {
        euid = ::getuid() + 1;
        try {
            Predecessor const pred(self);
        } catch (nix::Error & err) {
            return std::string(err.what()).contains("answered for");
        }
        return false;
    });
    // One that took it for ours waits for the sockets: this ends the wait.
    (void) offer.wait(kLimit);
    offer.reject();
    assert(exitStatus(child) == 0);
}

// Only a main process without an offer is told to drain. A takeover that
// fails otherwise, as one an impostor answers, fails the reload, and the
// process named gets no signal: it ends by ours.
void aTakeoverThatFailsOtherwiseSignalsNobody()
{
    nix::Pipe hold; // never written: the old process waits for a signal
    hold.create();
    auto const old = spawn([&] -> bool {
        char byte = 0;
        (void) ::read(hold.readSide.get(), &byte, 1);
        return false;
    });
    auto const impostor = impostorOf(old);
    auto const reload = spawn([&] -> bool {
        Detached detached;
        ::_exit(nixgrpc::takeover::takeOverOrDrain(old, detached) ? 1 : 0);
    });
    assert(exitStatus(reload) == 1);
    assert(exitStatus(impostor) == 0);
    ::kill(old, SIGKILL);
    auto const status = endOf(old);
    assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
}

// What a unit's ExecReload sees of a daemon that ends without a report.
void theReloadFailsIfTheDaemonReportsNothing()
{
    auto const reload = spawn([] -> bool {
        Detached const detached; // returns in the daemon only
        ::_exit(0);
    });
    assert(exitStatus(reload) == 1);
}

// A daemon whose reload systemd gave up on, and killed, does not take over.
void aDaemonWhoseReloadWasKilledGivesUp()
{
    for (bool const killed : {true, false}) {
        nix::Pipe daemonUp;
        daemonUp.create();
        nix::Pipe goOn;
        goOn.create();
        nix::Pipe verdict;
        verdict.create();
        auto const reload = spawn([&] -> bool {
            Detached detached;
            char byte = 0;
            assert(::write(daemonUp.writeSide.get(), "u", 1) == 1);
            assert(::read(goOn.readSide.get(), &byte, 1) == 1);
            try {
                detached.ensureReloadWaits();
                assert(::write(verdict.writeSide.get(), "k", 1) == 1);
            } catch (nix::Error &) {
                assert(::write(verdict.writeSide.get(), "g", 1) == 1);
            }
            detached.report();
            ::_exit(0);
        });
        // The daemon is there before its reload goes.
        assert(said(daemonUp.readSide.get()) == "u");
        if (killed) {
            ::kill(reload, SIGKILL);
            exitStatus(reload);
        }
        assert(::write(goOn.writeSide.get(), "x", 1) == 1);
        assert(said(verdict.readSide.get()) == (killed ? "g" : "k"));
        if (!killed) {
            assert(exitStatus(reload) == 0);
        }
    }
}

// Nor does one still waiting for the sockets when systemd kills its reload:
// the wait ends with the reload ('g'), not with the offer or with a signal
// that came first ('t').
void theWaitForTheSocketsEndsWithTheReload()
{
    auto offer = std::make_unique<Offer>();
    auto const self = ::getpid();
    nix::Pipe verdict;
    verdict.create();
    nix::Pipe ticks;
    ticks.create();
    auto const reload = spawn([&] -> bool {
        // As ExecReload runs it: a process of its own, which does not hold
        // the main process's offer.
        offer.reset();
        Detached const detached;
        ticked = ticks.writeSide.get();
        tick();
        try {
            Predecessor const pred(self, &detached);
            assert(::write(verdict.writeSide.get(), "p", 1) == 1);
        } catch (nix::Error & err) {
            bool const gaveUp = std::string(err.what()).contains("gave up on the reload");
            assert(::write(verdict.writeSide.get(), gaveUp ? "g" : "t", 1) == 1);
        }
        ::_exit(0);
    });
    assert(offer->wait(kLimit) == Event::requested);
    // Signals reach it after it asked, each read at least one more: by then
    // it waits for the sockets.
    for (int seen = 0; seen < 3; seen++) {
        assert(!said(ticks.readSide.get()).empty());
    }
    ::kill(reload, SIGKILL);
    exitStatus(reload);
    offer->reject();
    assert(said(verdict.readSide.get()) == "g");
}

// systemd supervises a main process that is not its child as an alien: it
// does not wait for it on stop. The daemon is the manager's child, which this
// test plays as a subreaper, as systemd's user managers are.
void theDaemonIsTheManagersChild()
{
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): prctl(2) is variadic.
    assert(::prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) == 0);
    nix::Pipe pids;
    pids.create();
    auto const reload = spawn([&] -> bool {
        Detached detached;
        std::array<pid_t, 2> const ours{::getpid(), ::getppid()};
        assert(::write(pids.writeSide.get(), ours.data(), sizeof(ours)) == sizeof(ours));
        detached.report();
        ::_exit(0);
    });
    std::array<pid_t, 2> theirs{};
    assert(comes(pids.readSide.get()));
    assert(::read(pids.readSide.get(), theirs.data(), sizeof(theirs)) == sizeof(theirs));
    assert(exitStatus(reload) == 0);
    auto const [daemon, parent] = theirs;
    assert(parent == ::getpid());
    assert(exitStatus(daemon) == 0);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg): prctl(2) is variadic.
    assert(::prctl(PR_SET_CHILD_SUBREAPER, 0, 0, 0, 0) == 0);
}

// Stands in for systemd at its notify socket: says each message on `seen`,
// then answers BARRIER=1 as systemd does, by closing the fd that came with it.
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): where from, where to.
void manage(int sock, int seen)
{
    for (;;) {
        std::array<char, kMessage> buf{};
        // NOLINTNEXTLINE(misc-include-cleaner): iovec comes from <sys/socket.h>.
        iovec iov{.iov_base = buf.data(), .iov_len = buf.size()};
        alignas(cmsghdr) std::array<char, CMSG_SPACE(sizeof(int))> control{};
        msghdr msg{};
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1;
        msg.msg_control = control.data();
        msg.msg_controllen = control.size();
        auto const len = ::recvmsg(sock, &msg, MSG_CMSG_CLOEXEC);
        if (len <= 0 || ::write(seen, buf.data(), static_cast<size_t>(len)) != len) {
            return;
        }
        if (cmsghdr const * cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr) {
            int passed = -1;
            std::memcpy(&passed, CMSG_DATA(cmsg), sizeof(passed));
            ::close(passed);
        }
    }
}

// The successor becomes the main process only once systemd has read MAINPID=
// and it still lives then: systemd refuses a process that is gone.
void theOldProcessKeepsTheUnitUnlessSystemdTakesALiveSuccessor()
{
    auto const self = ::getpid();
    nix::Pipe listening;
    listening.create();
    nix::AutoCloseFD const notify(::socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0));
    auto const name = "@nix-grpc-takeover-test/" + std::to_string(self);
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    name.copy(&addr.sun_path[1], name.size() - 1, 1);
    auto const len = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + name.size());
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
    assert(::bind(notify.get(), reinterpret_cast<const sockaddr *>(&addr), len) == 0);
    nix::Pipe seen;
    seen.create();
    nix::Pipe answer; // written: the manager starts to read
    answer.create();
    auto const manager = spawn([&] -> bool {
        char byte = 0;
        if (::read(answer.readSide.get(), &byte, 1) == 1) {
            manage(notify.get(), seen.writeSide.get());
        }
        return true;
    });
    {
        Offer offer;
        auto const child = spawn([&] -> bool {
            Predecessor pred(self);
            pred.ready();
            return true;
        });
        assert(offer.wait(kLimit) == Event::requested);
        offer.send({listening.readSide.get()}, "");
        assert(offer.wait(kLimit) == Event::ready);
        // No systemd to ask.
        assert(!offer.makeMain(noLimit));
        // NOLINTNEXTLINE(concurrency-mt-unsafe): this test has no threads.
        assert(::setenv("NOTIFY_SOCKET", name.c_str(), 1) == 0);
        // systemd does not answer in time.
        assert(!offer.makeMain(atOnce));
        assert(::write(answer.writeSide.get(), "x", 1) == 1);
        assert(offer.makeMain(kLimit));
        auto const asked = "MAINPID=" + std::to_string(child) + "BARRIER=1";
        assert(said(seen.readSide.get()) == asked + asked);
        offer.accept();
        assert(exitStatus(child) == 0);
    }
    {
        Offer offer;
        // Says it serves, and is gone before the answer.
        auto const child = spawn([&] -> bool {
            Predecessor pred(self);
            try {
                pred.ready(atOnce);
            } catch (nix::Error &) {
                return true;
            }
            return false;
        });
        assert(offer.wait(kLimit) == Event::requested);
        offer.send({listening.readSide.get()}, "");
        assert(offer.wait(kLimit) == Event::ready);
        assert(exitStatus(child) == 0);
        assert(!offer.makeMain(kLimit));
        // Nor does a confirmation that comes too late pass for one.
        bool unconfirmed = false;
        try {
            offer.accept();
        } catch (nix::Error &) {
            unconfirmed = true;
        }
        assert(unconfirmed);
    }
    ::kill(manager, SIGKILL);
    exitStatus(manager);
    // NOLINTNEXTLINE(concurrency-mt-unsafe): this test has no threads.
    assert(::unsetenv("NOTIFY_SOCKET") == 0);
}

// A signal, as the daemon's SIGTERM, ends a wait early, with nothing to say.
// The wait has no limit, so only the signal ends it: in a child, for which
// this process waits.
void aSignalEndsAWait()
{
    auto const waits = spawn([] -> bool {
        Offer offer;
        tick();
        return offer.wait(noLimit) == Event::none;
    });
    assert(exitStatus(waits) == 0);
}

} // namespace

auto main() -> int
{
    theSuccessorGetsTheSocketsAndSeesThePredecessorGo();
    theOldGenerationStopsListeningOnceItHandedOver();
    theSuccessorWatchesTheOlderGenerationsItIsPassed();
    aSuccessorThatPredatesLinksDoesNotWatchTheOlderGenerations();
    aSuccessorThatDoesNotServeGivesTheNodeBack();
    aRejectedSuccessorDoesNotTakeOver();
    anOfferPassesNoMoreSocketsThanASuccessorReads();
    anEnvironmentThatDoesNotFitIsAnError();
    linksThatDoNotArriveAreAnError();
    noTakeoverFromAProcessThatOffersNone();
    aMainProcessWithoutAnOfferIsToldToDrain();
    noTakeoverFromAnImpostor();
    noTakeoverFromAProcessOfAnotherUser();
    aTakeoverThatFailsOtherwiseSignalsNobody();
    theReloadFailsIfTheDaemonReportsNothing();
    aDaemonWhoseReloadWasKilledGivesUp();
    theWaitForTheSocketsEndsWithTheReload();
    theDaemonIsTheManagersChild();
    theOldProcessKeepsTheUnitUnlessSystemdTakesALiveSuccessor();
    aSignalEndsAWait();
    return 0;
}
