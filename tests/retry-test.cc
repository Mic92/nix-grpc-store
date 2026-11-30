// Which failures the client retries, and the backoff under a deadline.

#include <cassert>
#include <chrono>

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

constexpr std::chrono::seconds budget{10};
constexpr std::chrono::seconds each{12};
// Ends a loop that would not end.
constexpr int most = 100;

// The attempts retryWithin() makes on this test's own clock when every
// attempt takes `each` and fails with `failure`. `accepts`: the server
// accepted each.
auto attemptsMade(bool accepts, const grpc::Status & failure) -> int
{
    std::chrono::steady_clock::time_point clock;
    int made = 0;
    auto const last = nixgrpc::retryWithin(
        [] -> std::chrono::milliseconds { return budget; },
        [&](bool & accepted) -> grpc::Status {
            accepted = accepts;
            clock += each;
            return ++made < most ? failure : grpc::Status::OK;
        },
        [&] -> std::chrono::steady_clock::time_point { return clock; },
        [&](const grpc::Status & /*failed*/, std::chrono::milliseconds pause) -> void { clock += pause; });
    // What it gave up with is what the caller reports.
    assert(last.error_code() == failure.error_code() && last.error_message() == failure.error_message());
    return made;
}

void retriesEndWithinTheBudget()
{
    // A cut behind a proxy, once the server's headers are out.
    grpc::Status const cut{grpc::StatusCode::INTERNAL, "Stream removed (RST_STREAM)"};
    // Accepted and cut off every time: the attempts' own time never counts,
    // the pauses do, and 0.5 + 1 + 2 + 4 s fit in 10 s where 4 s more do not.
    assert(attemptsMade(true, cut) == 5);
    // What the server answers counts as before, a failed publish too.
    assert(attemptsMade(true, unavailable("publish failed: niks3 push exited with 1")) == 2);
    // A stream that broke before the server accepted is not retried.
    assert(attemptsMade(false, cut) == 1);
}

} // namespace

auto main() -> int
try {
    classifiesFarmErrors();
    retriesEndWithinTheBudget();
    return 0;
} catch (...) {
    return 1;
}
