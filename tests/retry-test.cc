// Which failures the client retries, and the backoff under a deadline.

#include <cassert>
#include <exception>
#include <optional>
#include <utility>

#include <grpcpp/support/status.h>

#include "retry.hh"

namespace {

auto unavailable(const char * msg) -> grpc::Status { return {grpc::StatusCode::UNAVAILABLE, msg}; }

// A BuildDerivation that fails on our own credentials fails the build at
// once (buildAssigned), as no other worker takes them either; a worker's
// UNAVAILABLE hands the build back, and an error it answers fails it.
void aBuildOnOurOwnCredentialsFails()
{
    assert(nixgrpc::buildBounce(unavailable("no healthy upstream")));
    assert(!nixgrpc::buildBounce(unavailable("Getting metadata from plugin failed with error: reading token file")));
    assert(!nixgrpc::buildBounce({grpc::StatusCode::NOT_FOUND, "missing: a.drv"}));
}

// A worker that left or did not take the build: `refused` names the
// placement in the next Want, so the scheduler places the drv elsewhere;
// `left` makes the first such bounce per worker free (Executor::bounced).
void readsABounce()
{
    auto const reach = nixgrpc::bounceOf(
        unavailable("upstream connect error or disconnect/reset before headers. reset reason: connection failure"));
    assert(reach.refused && reach.left);
    // The balancer routed past the unhealthy worker to one that does not
    // expect the drv.
    auto const notHere = nixgrpc::bounceOf({grpc::StatusCode::FAILED_PRECONDITION, "not scheduled here: a.drv"});
    assert(notHere.refused && notHere.left);
    // Not reached although its words read like TLS.
    auto const tls = nixgrpc::bounceOf(unavailable("upstream connect error or disconnect/reset before headers. reset "
                                                   "reason: connection failure, transport failure reason: TLS error: "
                                                   "Ssl handshake failed"));
    assert(tls.left);
    auto const shutdown = nixgrpc::bounceOf({grpc::StatusCode::CANCELLED, "Cancelling all calls"});
    assert(!shutdown.refused && shutdown.left);
    auto const cut = nixgrpc::bounceOf({grpc::StatusCode::UNKNOWN, "Stream removed"});
    assert(!cut.refused && !cut.left);
}

// What GrpcStatusError is to the store: a failed call that keeps its status.
struct Failed : std::exception
{
    grpc::Status status;
    explicit Failed(grpc::Status status)
        : status(std::move(status))
    {
    }
};

// An upload to the assigned worker that fails as BuildDerivation's call does
// when the worker leaves hands the build back (buildAssigned, Run::recover);
// any other failure, and a token that cannot be read, fail the build.
void anUploadTheWorkerLeftHandsTheBuildBack()
{
    // The status uploadOrLeft returns, or nothing if the failure got through.
    auto const upload = [](const grpc::Status & fails) -> std::optional<grpc::Status> {
        try {
            return nixgrpc::uploadOrLeft<Failed>([&] -> void {
                if (!fails.ok()) {
                    throw Failed(fails);
                }
            });
        } catch (const Failed &) {
            return std::nullopt;
        }
    };
    auto const went = upload(grpc::Status::OK);
    assert(went && went->ok());
    for (auto const code :
         {grpc::StatusCode::FAILED_PRECONDITION,
          grpc::StatusCode::ABORTED,
          grpc::StatusCode::UNAVAILABLE,
          grpc::StatusCode::CANCELLED,
          grpc::StatusCode::UNKNOWN,
          grpc::StatusCode::INTERNAL}) {
        auto const left = upload({code, "x"});
        assert(left && left->error_code() == code);
    }
    for (auto const code :
         {grpc::StatusCode::NOT_FOUND,
          grpc::StatusCode::PERMISSION_DENIED,
          grpc::StatusCode::UNAUTHENTICATED,
          grpc::StatusCode::INVALID_ARGUMENT,
          grpc::StatusCode::RESOURCE_EXHAUSTED}) {
        assert(!upload({code, "x"}));
    }
    assert(!upload(unavailable("Getting metadata from plugin failed with error: reading token file")));
}

// Messages as seen in nixbot build logs.
void classifiesFarmErrors()
{
    assert(nixgrpc::goneAway(unavailable(
        "failed to connect to all addresses; last error: UNKNOWN: ipv4:65.21.215.17:50051: handshaker shutdown")));
    assert(nixgrpc::goneAway(unavailable(
        "failed to connect to all addresses; last error: UNKNOWN: ipv4:65.21.215.17:50051: tcp handshaker shutdown")));
    assert(nixgrpc::goneAway(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                                         "ipv4:65.21.215.17:50051: connection attempt timed out before "
                                         "receiving SETTINGS frame")));
    assert(!nixgrpc::goneAway(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                                          "ipv4:65.21.215.17:50051: Ssl handshake failed: certificate verify failed")));
    // The peer took the connection and closed it before it spoke TLS.
    assert(nixgrpc::goneAway(unavailable("failed to connect to all addresses; last error: UNAVAILABLE: "
                                         "ipv4:127.0.0.1:41288: Handshake read failed (Socket closed)")));
    // The peer does not speak TLS, or refuses us with a TLS alert.
    assert(!nixgrpc::goneAway(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                                          "ipv4:127.0.0.1:41916: Ssl handshake failed (TSI_PROTOCOL_FAILURE): "
                                          "SSL_ERROR_SSL: error:0A00010B:SSL routines::wrong version number")));
    assert(!nixgrpc::goneAway(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                                          "ipv4:127.0.0.1:42678: Ssl handshake failed (TSI_PROTOCOL_FAILURE): "
                                          "SSL_ERROR_SSL: error:0A000410:SSL routines::ssl/tls alert handshake failure")));
    assert(!nixgrpc::goneAway({grpc::StatusCode::PERMISSION_DENIED, "Connection reset"}));
    // Whatever the daemon says with UNAVAILABLE is worth a retry.
    assert(nixgrpc::goneAway(unavailable("publish failed: niks3 push exited with 1")));
    assert(nixgrpc::goneAway(unavailable("no healthy upstream")));
    // gRPC's words for a token file that cannot be read. Its text may hold any path.
    assert(!nixgrpc::goneAway(unavailable("Getting metadata from plugin failed with error: reading token file: error: "
                                          "opening file \"/run/unreachable/token\": No such file or directory")));
    // A call that reached a daemon as it exited idle, before any handler took it.
    assert(nixgrpc::goneAway({grpc::StatusCode::CANCELLED, ""}));
    assert(!nixgrpc::goneAway({grpc::StatusCode::CANCELLED, "Cancelled by build hook"}));
    assert(nixgrpc::streamBroken({grpc::StatusCode::UNKNOWN, "Stream removed (Socket closed)"}));
    assert(!nixgrpc::streamBroken(unavailable("Getting metadata from plugin failed with error: token file '/run/Stream removed/token' is empty or multi-line")));
}

} // namespace

auto main() -> int
try {
    aBuildOnOurOwnCredentialsFails();
    readsABounce();
    anUploadTheWorkerLeftHandsTheBuildBack();
    classifiesFarmErrors();
    return 0;
} catch (...) {
    return 1;
}
