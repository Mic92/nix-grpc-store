#include "generation.hh"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <signal.h> // NOLINT(modernize-deprecated-headers): kill is POSIX, not in <csignal>.
#include <unistd.h>

#include <grpcpp/server.h>

#include <nix/util/error.hh>
#include <nix/util/file-descriptor.hh>

#include "backend.hh"
#include "builder.hh"
#include "coordinator.hh"
#include "logfmt.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"
#include "options.hh"
#include "socket-activation.hh"
#include "takeover.hh"
#include "tunnels.hh"

namespace nixgrpc {

namespace {

constexpr std::string_view doneRecord = "done";
constexpr std::string_view revokeRecord = "revoke";
constexpr std::string_view attachRecord = "attach";
constexpr std::string_view detachRecord = "detach";

// The builds one generation hands to the next: "<pid> <assign id> <drv>" a line.
auto encodeMoved(const std::vector<Builder::Moved> & moved) -> std::string
{
    std::string text;
    for (const auto & mov : moved) {
        text += std::to_string(mov.runsIn) + ' ' + std::to_string(mov.assignId) + ' ' + mov.drvPath + '\n';
    }
    return text;
}

auto decodeMoved(const std::string & text) -> std::vector<Builder::Moved>
{
    std::vector<Builder::Moved> moved;
    std::istringstream lines(text);
    Builder::Moved mov;
    while (lines >> mov.runsIn >> mov.assignId >> mov.drvPath) {
        moved.push_back(mov);
    }
    if (!lines.eof()) {
        throw nix::Error("takeover: a malformed list of builds");
    }
    return moved;
}

// A build's end: "<mode> <timeout> <silence> <size of Done>", a newline, the
// Done, the result.
auto encodeEnded(const Builder::Ended & ended) -> std::string
{
    auto const done = ended.done.SerializeAsString();
    auto const & [mode, timeout, silence] = ended.settings;
    return std::to_string(mode) + ' ' + std::to_string(timeout) + ' ' + std::to_string(silence) + ' '
           + std::to_string(done.size()) + '\n' + done + ended.resultWire;
}

auto decodeEnded(const std::string & text) -> Builder::Ended
{
    Builder::Ended ended;
    auto const eol = text.find('\n');
    std::istringstream head(text.substr(0, eol));
    auto & [mode, timeout, silence] = ended.settings;
    size_t size = 0;
    head >> mode >> timeout >> silence >> size;
    if (eol == std::string::npos || !head || size > text.size() - eol - 1
        || !ended.done.ParseFromString(text.substr(eol + 1, size))) {
        throw nix::Error("takeover: a malformed end of a build");
    }
    ended.resultWire = text.substr(eol + 1 + size);
    return ended;
}

auto recordOf(Builder::Tell what) -> std::string_view
{
    switch (what) {
    case Builder::Tell::revoke:
        return revokeRecord;
    case Builder::Tell::attach:
        return attachRecord;
    case Builder::Tell::detach:
        return detachRecord;
    }
    return revokeRecord;
}

} // namespace

struct Generation::State
{
    State(const Options & options, std::atomic<bool> & nodeHandedOver)
        : options(&options)
        , nodeHandedOver(&nodeHandedOver)
    {
    }

    const Options * options;
    std::atomic<bool> * nodeHandedOver;
    std::vector<int> listenFds;
    // The reload's daemon, and the generation it takes over from.
    std::optional<takeover::Detached> detached;
    std::optional<takeover::Predecessor> predecessor;
    // This process's offer to a successor.
    std::optional<takeover::Offer> offer;
    // What a successor's start pauses and its takeover stops (start()).
    Acceptor * acceptor = nullptr;
    Coordinator * coord = nullptr;
    Builder * builder = nullptr;
    grpc::Server * server = nullptr;
    std::optional<tunnel::Tunnels> * tunnels = nullptr;
    // A successor starts: no builds are assigned, nothing is accepted.
    bool paused = false;
    // A successor took the node over: drain like after a SIGTERM.
    bool handedOver = false;
    // Shutdown() since the takeover: GOAWAY, then it waits for the calls.
    std::jthread * goaway = nullptr;
    // The older generations, which may still be draining: our predecessor
    // and those it passed on.
    std::vector<std::shared_ptr<takeover::Link>> older;

    // NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
    void takeOver(pid_t pid)
    {
        auto & reload = detached.emplace();
        try {
            predecessor.emplace(pid, reload);
        } catch (takeover::NoOffer & err) {
            // A main process from before takeovers, or one of a unit that
            // does not hand over: stopped as then, it drains, and the socket
            // starts the next one. Only one of this unit: a wrong pid stops
            // nothing, and the reload fails.
            bool const ours = takeover::sameUnit(pid);
            logLine(
                LogLevel::info,
                {{"event", "takeover_unoffered"},
                 {"pid", std::to_string(pid)},
                 {"error", err.what()},
                 {"ours", ours ? "1" : "0"}});
            reload.report(ours && ::kill(pid, SIGTERM) == 0);
            std::_Exit(EXIT_SUCCESS);
        }
        takeover::applyNotifyEnv(predecessor->env());
        listenFds = predecessor->fds();
        logLine(LogLevel::info, {{"event", "taking_over"}, {"pid", std::to_string(pid)}});
    }

    // Listens for a successor, on a node that hands over.
    void offerHere()
    {
        if (!options->handsOver() || listenFds.empty()) {
            return;
        }
        try {
            auto const path = takeover::offerPath(::getpid());
            if (!path) {
                throw nix::Error("the unit has no RuntimeDirectory=");
            }
            offer.emplace(*path);
        } catch (std::exception & err) {
            logLine(LogLevel::info, {{"event", "takeover_unavailable"}, {"error", err.what()}});
        }
    }

    // The successor's builder takes on what its predecessor handed over,
    // before its scheduler takes any client: placed where they are, they
    // count against max-jobs, and a client asking for one gets its placement.
    void adopt(std::vector<Builder::Moved> moved) const
    {
        // NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
        std::map<pid_t, std::weak_ptr<takeover::Link>> links;
        for (auto const & link : older) {
            links.emplace(link->pid(), link);
        }
        // A build in a generation that has exited already is not there to wait for.
        std::erase_if(moved, [&](const Builder::Moved & mov) -> bool {
            return mov.runsIn != 0 && !links.contains(mov.runsIn);
        });
        if (!coord->builder) {
            return;
        }
        // NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
        coord->builder->adopt(moved, [links](pid_t runsIn, Builder::Tell what, const std::string & drvPath) -> void {
            auto const found = links.find(runsIn);
            auto const link = found == links.end() ? nullptr : found->second.lock();
            if (!link) {
                return;
            }
            try {
                takeover::sendRecord(link->fd(), recordOf(what), drvPath);
            } catch (std::exception & err) {
                logLine(
                    LogLevel::info,
                    {{"event", "takeover_record_unsent"}, {"drv", drvPath}, {"error", err.what()}});
            }
        });
        coord->builder->greet();
    }

    // A successor asked to take over and did not: serve on.
    void resume(takeover::Offer & off, Metrics & metrics)
    {
        off.letGo();
        if (!std::exchange(paused, false)) {
            return;
        }
        try {
            metrics.serve(true);
        } catch (std::exception & err) {
            logLine(LogLevel::info, {{"event", "metrics_unavailable"}, {"error", err.what()}});
        }
        acceptor->start();
        // A stop that came meanwhile keeps the builder out for good.
        if (stopSignal == 0) {
            builder->setUnavailable(Builder::Unavailable::stopping, false);
        }
    }

    // The successor serves: it takes over, unless the builds or systemd say
    // otherwise. False if it did not. Waits for the successor in steps of
    // `tick`, keeping the watchdog as the serve loop does.
    auto handOver(takeover::Offer & off, const std::string & peer, std::chrono::milliseconds tick) -> bool
    {
        std::vector<int> olderFds;
        olderFds.reserve(older.size());
        for (auto const & link : older) {
            olderFds.push_back(link->fd());
        }
        // Its own: the connection may close here once the successor has gone.
        auto const out = std::make_shared<nix::AutoCloseFD>(::fcntl(off.successor(), F_DUPFD_CLOEXEC, 0));
        // Made before the successor may become the main process, after which
        // nothing here may fail. New calls on our connections then go to new
        // ones, which the successor accepts; calls in flight here go on.
        // Without a takeover, the promise goes unkept and the thread ends.
        std::jthread ender;
        std::promise<bool> ending;
        auto const keepAlive = [] -> void {
            if (sdWatchdogInterval().count() != 0) {
                sdNotify("WATCHDOG=1");
            }
        };
        std::optional<std::string> why;
        bool confirmed = false;
        try {
            ender = std::jthread([srv = server, ends = ending.get_future()] mutable -> void {
                try {
                    if (ends.get()) {
                        srv->Shutdown();
                    }
                } catch (std::future_error &) { // NOLINT(bugprone-empty-catch): no takeover
                }
            });
            coord->handOver([&](Builder & builder) -> bool {
                return builder.handOff(
                    ::getpid(),
                    [&](const std::vector<Builder::Moved> & moved) -> bool {
                        // A stop that came while systemd read who the main
                        // process is was meant for the unit.
                        why = off.confirm(
                            olderFds, encodeMoved(moved), [] -> bool { return stopSignal != 0; }, keepAlive, tick);
                        confirmed = !why;
                        return confirmed;
                    },
                    [out, peer](const Builder::Ended & ended) -> void {
                        try {
                            takeover::sendRecord(out->get(), doneRecord, encodeEnded(ended));
                        } catch (std::exception & err) {
                            logLine(
                                LogLevel::info,
                                {{"event", "takeover_record_unsent"}, {"pid", peer}, {"error", err.what()}});
                        }
                    });
            });
        } catch (std::exception & err) {
            // Before the verdict this process serves on. After it, the
            // scheduler here missed telling its clients (restarting()): they
            // reconnect when this process exits.
            why = err.what();
        }
        if (!confirmed) {
            logLine(LogLevel::info, {{"event", "takeover_failed"}, {"pid", peer}, {"reason", why.value_or("")}});
            return false;
        }
        handedOver = true;
        *nodeHandedOver = true;
        // Its builder serves on what it holds.
        paused = false;
        // The successor watches them now, and reads what they send.
        older.clear();
        try {
            logLine(LogLevel::info, {{"event", "handed_over"}, {"pid", peer}});
            if (why) {
                logLine(LogLevel::info, {{"event", "handed_over_incomplete"}, {"error", *why}});
            }
            // The idle tunnels close, so the balancer uses the successor's.
            // Before Shutdown(): the server, still running, took every tunnel
            // it was handed.
            if (tunnels->has_value()) {
                tunnels->value().stop();
            }
        } catch (std::exception &) { // NOLINT(bugprone-empty-catch): the successor serves either way
        }
        ending.set_value(true);
        *goaway = std::move(ender);
        return true;
    }

    // What the successor sends after the takeover: the scheduler's revokes,
    // and whether a call there waits for a build that runs here.
    void readSuccessor(takeover::Offer & off) const
    {
        try {
            while (off.successor() >= 0 && takeover::readable(off.successor())) {
                auto record = takeover::readRecord(off.successor());
                if (!record) {
                    // It has gone, and the unit with it.
                    off.letGo();
                    return;
                }
                if (record->kind == revokeRecord) {
                    nix::remote::Revoke rev;
                    rev.set_drv_path(record->payload);
                    builder->onRevoke(rev);
                } else if (record->kind == attachRecord || record->kind == detachRecord) {
                    bool const waits = record->kind == attachRecord;
                    logLine(
                        LogLevel::info,
                        {{"event", "successor_waits"}, {"drv", record->payload}, {"waits", waits ? "1" : "0"}});
                    builder->waitedFor(record->payload, waits);
                }
            }
        } catch (std::exception & err) {
            logLine(LogLevel::info, {{"event", "takeover_record_failed"}, {"error", err.what()}});
        }
    }

    // What the older generations send: the ends of the builds they run, and
    // their exits.
    void readLinks()
    {
        std::erase_if(older, [&](const std::shared_ptr<takeover::Link> & link) -> bool {
            try {
                while (takeover::readable(link->fd())) {
                    auto record = takeover::readRecord(link->fd());
                    if (!record) {
                        logLine(
                            LogLevel::info, {{"event", "predecessor_exited"}, {"pid", std::to_string(link->pid())}});
                        if (coord->builder) {
                            coord->builder->goneElsewhere(link->pid());
                        }
                        return true;
                    }
                    if (record->kind == doneRecord && coord->builder) {
                        coord->builder->endedElsewhere(link->pid(), decodeEnded(record->payload));
                    }
                }
            } catch (std::exception & err) {
                logLine(LogLevel::info, {{"event", "takeover_record_failed"}, {"error", err.what()}});
            }
            return false;
        });
    }

    // One step of a successor taking the node over.
    void takeOverStep(takeover::Offer & off, Metrics & metrics, std::chrono::milliseconds tick)
    {
        using Event = takeover::Offer::Event;
        auto event = Event::none;
        try {
            event = off.poll();
        } catch (std::exception & err) {
            // Whoever knocked, this process serves on.
            logLine(LogLevel::info, {{"event", "takeover_failed"}, {"error", err.what()}});
            event = Event::gone;
        }
        auto const peer = std::to_string(off.peer());
        switch (event) {
        case Event::none:
            return;
        case Event::requested:
            try {
                // No builds get assigned here any more, and new connections
                // wait in the backlog for the successor, whose scheduler
                // assigns them.
                paused = true;
                builder->setUnavailable(Builder::Unavailable::stopping, true);
                acceptor->stop();
                // Frees the port for the successor.
                metrics.serve(false);
                off.send(listenFds, takeover::notifyEnv());
                logLine(LogLevel::info, {{"event", "takeover_started"}, {"pid", peer}});
            } catch (std::exception & err) {
                logLine(LogLevel::info, {{"event", "takeover_failed"}, {"pid", peer}, {"error", err.what()}});
                resume(off, metrics);
            }
            return;
        case Event::ready:
            // This process serves on if a stop came first, or if the
            // successor did not become the main process.
            if (stopSignal != 0) {
                logLine(LogLevel::info, {{"event", "takeover_failed"}, {"pid", peer}, {"reason", "stopping"}});
                resume(off, metrics);
            } else if (!handOver(off, peer, tick)) {
                resume(off, metrics);
            }
            return;
        case Event::gone:
            logLine(LogLevel::info, {{"event", "takeover_failed"}, {"pid", peer}});
            resume(off, metrics);
            return;
        }
    }
};

Generation::Generation(const Options & options, std::atomic<bool> & handedOver)
    : state(std::make_unique<State>(options, handedOver))
{
    if (options.takeOverFrom) {
        state->takeOver(*options.takeOverFrom);
    } else {
        state->listenFds = systemdListenFds();
    }
    // Before anything says that this process serves: a reload that comes
    // then finds the offer.
    state->offerHere();
}

Generation::~Generation() = default;

auto Generation::listenFds() const -> const std::vector<int> &
{
    return state->listenFds;
}

auto Generation::offerPath() const -> std::optional<std::string>
{
    return state->offer ? takeover::offerPath(::getpid()) : std::nullopt;
}

void Generation::becomeMain(Coordinator & coord, Metrics & metrics)
{
    auto & ours = *state;
    ours.coord = &coord;
    if (!ours.predecessor || !ours.detached) {
        return;
    }
    auto & pred = *ours.predecessor;
    auto & reload = *ours.detached;
    bool stop = false;
    try {
        // Read and taken on before we may become the main process: a list we
        // cannot read leaves the predecessor serving on, and after the
        // verdict nothing may fail. A process let go exits.
        auto moved = decodeMoved(pred.ready());
        ours.older = pred.older();
        ours.adopt(std::move(moved));
        stop = pred.confirm();
    } catch (std::exception & err) {
        // Not the main process: the predecessor serves on, or the unit ends
        // with it. Leave at once: nothing was accepted here, and Server's
        // destructor would wait for calls.
        logLine(LogLevel::info, {{"event", "takeover_failed"}, {"error", err.what()}});
        ours.offer.reset();
        std::_Exit(EXIT_FAILURE);
    }
    // From here on this is the unit's main process, and nothing fails: it
    // serves, and watches every older generation.
    if (stop) {
        stopSignal = stopSignal + 1;
    }
    reload.report(true);
    try {
        logLine(LogLevel::info, {{"event", "took_over"}, {"pid", std::to_string(pred.pid())}});
        metrics.serve(true);
    } catch (std::exception & err) {
        logLine(LogLevel::info, {{"event", "metrics_unavailable"}, {"error", err.what()}});
    }
    try {
        // Only now: before its verdict the predecessor reads nothing else.
        if (coord.builder) {
            coord.builder->startTelling();
        }
    } catch (std::exception & err) {
        logLine(LogLevel::info, {{"event", "takeover_record_unsent"}, {"error", err.what()}});
    }
}

void Generation::announceReady() const
{
    if (!state->predecessor) {
        sdNotify("READY=1");
    }
}

void Generation::start(
    Acceptor * acceptor,
    Coordinator & coord,
    grpc::Server & server,
    std::optional<tunnel::Tunnels> & tunnels,
    std::jthread & goaway)
{
    auto & ours = *state;
    ours.acceptor = acceptor;
    ours.coord = &coord;
    ours.server = &server;
    ours.tunnels = &tunnels;
    ours.goaway = &goaway;
    if (acceptor == nullptr || !coord.builder) {
        ours.offer.reset();
        return;
    }
    ours.builder = &*coord.builder;
}

void Generation::wait(Metrics & metrics, std::chrono::milliseconds tick)
{
    auto & ours = *state;
    if (ours.offer && !ours.handedOver && stopSignal != 0) {
        // A stop wins over a successor still starting.
        if (ours.paused) {
            logLine(LogLevel::info, {{"event", "takeover_failed"}, {"pid", std::to_string(ours.offer->peer())}});
        }
        ours.resume(*ours.offer, metrics);
        ours.offer.reset();
    }
    std::vector<int> watched;
    if (ours.offer) {
        watched = ours.offer->fds();
    }
    for (auto const & link : ours.older) {
        watched.push_back(link->fd());
    }
    takeover::waitAny(watched, tick);
    if (ours.offer && !ours.handedOver) {
        ours.takeOverStep(*ours.offer, metrics, tick);
    } else if (ours.offer) {
        ours.readSuccessor(*ours.offer);
    }
    ours.readLinks();
}

auto Generation::handedOver() const -> bool
{
    return state->handedOver;
}

auto Generation::paused() const -> bool
{
    return state->paused;
}

auto Generation::mayEnd() const -> bool
{
    return state->older.empty() && !state->paused;
}

void Generation::endCalls(grpc::Server & server, std::chrono::seconds grace)
{
    if (state->goaway != nullptr && state->goaway->joinable()) {
        // Shutdown() has been under way since the takeover.
        state->goaway->join();
        return;
    }
    server.Shutdown(std::chrono::system_clock::now() + grace);
}

} // namespace nixgrpc
