#pragma once
// This process's place in the succession of generations of a node that hands
// over to its next generation on reload (takeover.hh). Implemented in
// generation-linux.cc; elsewhere a node has one generation and --take-over is
// refused (generation-unsupported.cc).

#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "options.hh"

namespace grpc {
class Server;
} // namespace grpc

namespace nixgrpc {

class Acceptor;
class Coordinator;
class Metrics;

namespace tunnel {
class Tunnels;
} // namespace tunnel

class Generation
{
public:
    // The listening sockets, from systemd or, with --take-over, from the main
    // process this one takes over from: then the parent, systemd's control
    // process for the reload, does not return from here. If that process
    // offers no takeover, it is stopped as without takeovers (SIGTERM, and it
    // drains) if it is one of this unit, and this one does not return
    // either; the reload fails if it is not. On a node that hands
    // over, this process offers to be taken over from here on, though it
    // takes up a request only once started.
    //
    // Before the sandbox and before any thread: the forks of a takeover.
    // `handedOver` is set once a successor has taken over.
    Generation(const Options & options, std::atomic<bool> & handedOver);
    ~Generation();
    Generation(const Generation &) = delete;
    Generation(Generation &&) = delete;
    auto operator=(const Generation &) -> Generation & = delete;
    auto operator=(Generation &&) -> Generation & = delete;

    [[nodiscard]] auto listenFds() const -> const std::vector<int> &;
    // The socket this process offers takeovers on, which the sandbox must let
    // it remove.
    [[nodiscard]] auto offerPath() const -> std::optional<std::string>;

    // Serving, but before the tunnels: a successor becomes the unit's main
    // process, takes on the builds its predecessor hands over, lets the
    // reload return and serves /metrics. It exits if the predecessor lets go
    // of it. Nothing for a process that takes over from none.
    void becomeMain(Coordinator & coord, Metrics & metrics);
    // Serving, the tunnels too: tells systemd, unless this process took over,
    // which the unit's start is long over for.
    void announceReady() const;
    // From now on a successor may take over: its start pauses `acceptor`, the
    // builder and /metrics, the takeover stops `tunnels` and ends `server`'s
    // calls in `goaway`, which outlives neither this nor `server`.
    void start(
        Acceptor * acceptor,
        Coordinator & coord,
        grpc::Server & server,
        std::optional<tunnel::Tunnels> & tunnels,
        std::jthread & goaway);
    // Waits up to `tick`, and acts on what wakes it: the steps of a successor
    // taking over, and the records of the other generations.
    void wait(Metrics & metrics, std::chrono::milliseconds tick);

    // A successor took over: this process is not the unit's main one.
    [[nodiscard]] auto handedOver() const -> bool;
    // A successor starts: no builds are assigned, nothing is accepted.
    [[nodiscard]] auto paused() const -> bool;
    // Whether this process may end: no older generation lives, and no
    // successor is starting. The main process may not end while an older
    // generation lives: systemd would take that for the unit's end and kill
    // that generation's builds (KillMode=mixed).
    [[nodiscard]] auto mayEnd() const -> bool;
    // Ends `server`'s calls, waiting up to `grace` for them.
    void endCalls(grpc::Server & server, std::chrono::seconds grace);

private:
    struct State;
    std::unique_ptr<State> state;
};

} // namespace nixgrpc
