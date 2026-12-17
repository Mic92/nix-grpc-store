// Which failures the client retries, and the backoff under a deadline.

#include <atomic>
#include <cassert>
#include <chrono>
#include <string>

#include <grpcpp/support/status.h>

#include "retry.hh"

namespace {

auto unavailable(const char * msg) -> grpc::Status { return {grpc::StatusCode::UNAVAILABLE, msg}; }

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

// A full worker's answer leaves the client the budget of a service that
// answered (restart-grace), not that of one never reached (connect-timeout).
void aFullWorkerAnswered()
{
    auto const full = std::string(nixgrpc::outOfSpace) + "opening lock file: No space left on device";
    assert(nixgrpc::serviceAnswered(grpc::Status::OK));
    assert(nixgrpc::serviceAnswered(unavailable(full.c_str())));
    assert(!nixgrpc::serviceAnswered(unavailable("no healthy upstream")));
    assert(!nixgrpc::serviceAnswered(unavailable(
        "failed to connect to all addresses; last error: UNKNOWN: ipv4:65.21.215.17:50051: handshaker shutdown")));
    assert(!nixgrpc::serviceAnswered({grpc::StatusCode::INTERNAL, full}));

    // The store's retry loop, with a connect-timeout of 0 (no retry) and a
    // restart-grace that fits the first pause (0.5 s) but not the second (1 s).
    constexpr std::chrono::milliseconds restartGrace{750};
    auto tries = [&](const grpc::Status & answer) -> unsigned {
        std::atomic<bool> answered = false;
        unsigned count = 0;
        nixgrpc::retryWhileGone(
            answered, std::chrono::milliseconds(0), restartGrace,
            [&] -> grpc::Status {
                count++;
                return answer;
            },
            [](const grpc::Status &, std::chrono::milliseconds) -> void {});
        return count;
    };
    assert(tries(unavailable("failed to connect to all addresses; last error: Connection refused")) == 1);
    assert(tries(unavailable(full.c_str())) == 2);
}

} // namespace

auto main() -> int
try {
    classifiesFarmErrors();
    aFullWorkerAnswered();
    return 0;
} catch (...) {
    return 1;
}
