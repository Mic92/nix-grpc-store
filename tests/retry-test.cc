// Which failures the client retries, and the backoff under a deadline.

#include <cassert>

#include <grpcpp/support/status.h>

#include "channel.hh"
#include "retry.hh"

namespace {

auto unavailable(const char * msg) -> grpc::Status { return {grpc::StatusCode::UNAVAILABLE, msg}; }

// As a call that did not cancel itself sees it.
auto gone(const grpc::Status & status) -> bool
{
    nixgrpc::Call const call;
    return nixgrpc::goneAway(status, call);
}

// Messages as seen in nixbot build logs.
void classifiesFarmErrors()
{
    assert(gone(unavailable(
        "failed to connect to all addresses; last error: UNKNOWN: ipv4:65.21.215.17:50051: handshaker shutdown")));
    assert(gone(unavailable(
        "failed to connect to all addresses; last error: UNKNOWN: ipv4:65.21.215.17:50051: tcp handshaker shutdown")));
    assert(gone(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                            "ipv4:65.21.215.17:50051: connection attempt timed out before "
                            "receiving SETTINGS frame")));
    assert(!gone(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                             "ipv4:65.21.215.17:50051: Ssl handshake failed: certificate verify failed")));
    // The peer took the connection and closed it before it spoke TLS.
    assert(gone(unavailable("failed to connect to all addresses; last error: UNAVAILABLE: "
                            "ipv4:127.0.0.1:41288: Handshake read failed (Socket closed)")));
    // The peer does not speak TLS, or refuses us with a TLS alert.
    assert(!gone(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                             "ipv4:127.0.0.1:41916: Ssl handshake failed (TSI_PROTOCOL_FAILURE): "
                             "SSL_ERROR_SSL: error:0A00010B:SSL routines::wrong version number")));
    assert(!gone(unavailable("failed to connect to all addresses; last error: UNKNOWN: "
                             "ipv4:127.0.0.1:42678: Ssl handshake failed (TSI_PROTOCOL_FAILURE): "
                             "SSL_ERROR_SSL: error:0A000410:SSL routines::ssl/tls alert handshake failure")));
    assert(!gone({grpc::StatusCode::PERMISSION_DENIED, "Connection reset"}));
    // Whatever the daemon says with UNAVAILABLE is worth a retry.
    assert(gone(unavailable("publish failed: niks3 push exited with 1")));
    assert(gone(unavailable("no healthy upstream")));
    // gRPC's words for a token file that cannot be read. Its text may hold any path.
    assert(!gone(unavailable("Getting metadata from plugin failed with error: reading token file: error: "
                             "opening file \"/run/unreachable/token\": No such file or directory")));
    // A call that reached a daemon as it exited idle, before any handler took it.
    assert(gone({grpc::StatusCode::CANCELLED, ""}));
    assert(gone({grpc::StatusCode::CANCELLED, "Cancelled by build hook"}));
    // The same status from a call that cancelled itself is ours, not a peer gone away.
    nixgrpc::Call own;
    own.cancel();
    assert(!nixgrpc::goneAway({grpc::StatusCode::CANCELLED, ""}, own));
    assert(nixgrpc::streamBroken({grpc::StatusCode::UNKNOWN, "Stream removed (Socket closed)"}));
    assert(!nixgrpc::streamBroken(unavailable("Getting metadata from plugin failed with error: token file '/run/Stream removed/token' is empty or multi-line")));
}

} // namespace

auto main() -> int
try {
    classifiesFarmErrors();
    return 0;
} catch (...) {
    return 1;
}
