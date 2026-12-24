#include "generation.hh"

#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <grpcpp/server.h>

#include <nix/util/error.hh>

#include "options.hh"
#include "socket-activation.hh"

namespace nixgrpc {

struct Generation::State
{
    std::vector<int> listenFds;
};

Generation::Generation(const Options & options, std::atomic<bool> & /*handedOver*/)
    : state(std::make_unique<State>())
{
    if (options.takeOverFrom) {
        throw nix::Error("--take-over is supported on Linux only");
    }
    state->listenFds = systemdListenFds();
}

Generation::~Generation() = default;

auto Generation::listenFds() const -> const std::vector<int> &
{
    return state->listenFds;
}

// NOLINTBEGIN(readability-convert-member-functions-to-static): generation-linux.cc uses the object.
auto Generation::offerPath() const -> std::optional<std::string>
{
    return std::nullopt;
}

void Generation::becomeMain(Coordinator & /*coord*/, Metrics & /*metrics*/) {}

void Generation::announceReady() const
{
    sdNotify("READY=1");
}

void Generation::start(
    Acceptor * /*acceptor*/,
    Coordinator & /*coord*/,
    grpc::Server & /*server*/,
    std::optional<tunnel::Tunnels> & /*tunnels*/,
    std::jthread & /*goaway*/)
{
}

void Generation::wait(Metrics & /*metrics*/, std::chrono::milliseconds tick)
{
    std::this_thread::sleep_for(tick);
}

auto Generation::handedOver() const -> bool
{
    return false;
}

auto Generation::paused() const -> bool
{
    return false;
}

auto Generation::mayEnd() const -> bool
{
    return true;
}

void Generation::endCalls(grpc::Server & server, std::chrono::seconds grace)
{
    server.Shutdown(std::chrono::system_clock::now() + grace);
}
// NOLINTEND(readability-convert-member-functions-to-static)

} // namespace nixgrpc
