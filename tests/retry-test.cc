// Which failures the client retries, and the backoff under a deadline.

#include <cassert>

#include <grpcpp/support/status.h>

#include "bounce.hh"
#include "retry.hh"

namespace {

auto unavailable(const char * msg) -> grpc::Status { return {grpc::StatusCode::UNAVAILABLE, msg}; }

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

// Which ends of a build call leave the build going on at the worker
// (bounce.hh), unmarked as gRPC ends a call it cut off, and marked as the
// worker marks its own answers (build-answer.hh).
void tellsACutFromAnAnswer()
{
    // A stream that broke mid-build, in each code gRPC gives it.
    assert(nixgrpc::buildGoesOn({grpc::StatusCode::UNKNOWN, "Stream removed (RST_STREAM (Received RST_STREAM with error code 2))"}, false));
    assert(nixgrpc::buildGoesOn({grpc::StatusCode::INTERNAL, "Received RST_STREAM with error code 2"}, false));
    // The client's keepalive pings went unanswered, or the kernel dropped
    // the connection whose packets were lost.
    assert(nixgrpc::buildGoesOn(unavailable("Stream removed (ping timeout)"), false));
    assert(nixgrpc::buildGoesOn(unavailable("Stream removed (recvmsg:Connection timed out (110))"), false));
    // The worker shut down under the call; another call builds the drv.
    assert(nixgrpc::buildGoesOn({grpc::StatusCode::CANCELLED, "Cancelling all calls"}, false));
    assert(nixgrpc::buildGoesOn({grpc::StatusCode::ABORTED, "superseded"}, true));
    // Not reached, or not built there.
    assert(!nixgrpc::buildGoesOn(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                                             "ipv4:127.0.0.1:50051: connection failure"), false));
    assert(!nixgrpc::buildGoesOn({grpc::StatusCode::FAILED_PRECONDITION, "not scheduled here"}, true));
    // Whatever words gRPC puts together: a worker never reached holds nothing.
    assert(!nixgrpc::buildGoesOn(unavailable("Stream removed (connection failure)"), false));
    // A worker that predates the mark, whose own upload's stream broke
    // (main.cc's "publish failed: ..."): its answer, not a cut.
    assert(!nixgrpc::buildGoesOn(unavailable("node: publish failed: niks3 push: Stream removed"), false));
    // The worker's own answers in the codes a cut also ends with, whatever
    // they quote: the build ended there.
    for (auto const & answer :
         {unavailable("node: worker shutting down: cannot fetch: Stream removed"),
          grpc::Status{grpc::StatusCode::INTERNAL, "node: corrupt shared result"},
          grpc::Status{grpc::StatusCode::UNKNOWN, "node: Stream removed"},
          grpc::Status{grpc::StatusCode::CANCELLED, "Cancelling all calls"}}) {
        assert(!nixgrpc::buildGoesOn(answer, true));
    }
}

} // namespace

auto main() -> int
try {
    readsABounce();
    classifiesFarmErrors();
    tellsACutFromAnAnswer();
    return 0;
} catch (...) {
    return 1;
}
