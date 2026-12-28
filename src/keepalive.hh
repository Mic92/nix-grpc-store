#pragma once
// HTTP/2 keepalive for streams that may be silent for hours (builds).
// Set GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA to 0 too: by default pings slow to one a minute on a silent stream.

namespace nixgrpc {

constexpr int kKeepaliveTimeMs = 20'000;
constexpr int kKeepaliveTimeoutMs = 20'000;
// The shortest ping interval a server accepts. Older clients and the balancer ping too: do not raise it.
constexpr int kMinPingIntervalMs = 10'000;
static_assert(kMinPingIntervalMs < kKeepaliveTimeMs);

} // namespace nixgrpc
