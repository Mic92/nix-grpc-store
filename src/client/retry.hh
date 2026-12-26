#pragma once
// Which failed calls the client retries and for how long, shared by the
// unary store calls, the Schedule stream and the NAR fetch streams.

#include <algorithm>
#include <array>
#include <chrono>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <grpcpp/support/status.h>

#include "channel.hh"
#include "retry-pause.hh"

namespace nixgrpc {

// TCP/DNS-level failures. TLS rejections are not here: retrying those only
// delays the error. gRPC words a connect timeout as "handshaker shutdown",
// with or without a "tcp " prefix, and that is no TLS problem either.
inline auto transportError(std::string_view msg) -> bool
{
    static constexpr auto needles = std::to_array<std::string_view>({
        "Connection refused",
        "Connection reset",
        "No route",
        "unreachable",
        "timed out",
        "handshaker shutdown",
        "DNS",
        "GOAWAY"});
    return std::ranges::any_of(needles, [&](std::string_view needle) -> bool { return msg.contains(needle); });
}

// TLS said no: a certificate was refused or the peer does not speak TLS.
// A peer that closes during the handshake without saying so ("Handshake
// read failed") is restarting, and not listed.
inline auto tlsRejected(std::string_view msg) -> bool
{
    static constexpr auto needles = std::to_array<std::string_view>({"andshake failed", "certificate"});
    return std::ranges::any_of(needles, [&](std::string_view needle) -> bool { return msg.contains(needle); });
}

// The detail when gRPC could not get the call's credentials, such as an
// unreadable token file. It reports that as UNAVAILABLE whatever our
// plugin answered, and no retry helps.
inline auto credentialsFailed(const grpc::Status & status) -> std::optional<std::string>
{
    static constexpr std::string_view prefix = "Getting metadata from plugin failed with error: ";
    auto const & msg = status.error_message();
    if (status.error_code() != grpc::StatusCode::UNAVAILABLE || !msg.starts_with(prefix)) {
        return std::nullopt;
    }
    return msg.substr(prefix.size());
}

// A worker or the balancer restarting under us, or not reachable right now.
// The daemon sends UNAVAILABLE only for that; TLS setup failures are config errors.
inline auto goneAway(const grpc::Status & status, const Call & call) -> bool
{
    auto const & msg = status.error_message();
    switch (status.error_code()) {
    case grpc::StatusCode::UNAVAILABLE:
        return !credentialsFailed(status) && (transportError(msg) || !tlsRejected(msg));
    case grpc::StatusCode::CANCELLED:
        // A daemon shutting down or a peer that stopped reading, in whatever
        // words gRPC uses, unless the call cancelled itself.
        return !call.cancelled();
    default:
        return false;
    }
}

// The connection died under an open stream. Only callers that know what the
// stream already delivered can retry this safely.
inline auto streamBroken(const grpc::Status & status) -> bool
{
    return !credentialsFailed(status) && status.error_message().contains("Stream removed");
}

// What a call to the worker a build was assigned to may end with when that
// worker went away or would not take the call: the build goes to the
// scheduler again. The codes buildAssigned bounces a BuildDerivation on.
inline auto workerLeft(const grpc::Status & status) -> bool
{
    if (credentialsFailed(status)) {
        return false;
    }
    switch (status.error_code()) {
    case grpc::StatusCode::FAILED_PRECONDITION:
    case grpc::StatusCode::ABORTED:
    case grpc::StatusCode::UNAVAILABLE:
    case grpc::StatusCode::CANCELLED:
    case grpc::StatusCode::UNKNOWN:
    case grpc::StatusCode::INTERNAL:
        return true;
    default:
        return false;
    }
}

// Runs `upload`, the upload of a build's inputs to its assigned worker,
// which throws a `Failed` holding the call's `status` when the call fails.
// Returns the status of a failure that reads as a lost connection to the
// worker (`left`, streamBroken), so the caller hands the build back, and OK
// after an upload that went through. Any other failure is the worker's
// answer, or our own, and fails the build.
template<typename Failed, typename Upload>
auto uploadOrLeft(const Upload & upload) -> grpc::Status
{
    try {
        upload();
    } catch (const Failed & failed) {
        if (!failed.left && !streamBroken(failed.status)) {
            throw;
        }
        return failed.status;
    }
    return grpc::Status::OK;
}

// The pauses of one retry loop, under a budget counted from its first
// failure: a call cut off late still gets the whole budget.
class Backoff
{
public:

    explicit Backoff(std::function<std::chrono::milliseconds()> budget)
        : budget(std::move(budget))
    {
    }

    // Whether one more pause still ends before the deadline.
    [[nodiscard]] auto exhausted() -> bool
    {
        auto const now = std::chrono::steady_clock::now();
        if (!deadline) {
            deadline = now + budget();
        }
        return now + retryPause(retry) > *deadline;
    }

    // The pause to sleep now.
    [[nodiscard]] auto next() -> std::chrono::milliseconds { return retryPause(retry++); }

    // A call the server took and lost, `span` long. The longest one once the
    // deadline is set does not count, it moves the deadline. The others and
    // the pauses count, so a cut that repeats costs one attempt more.
    void exclude(std::chrono::steady_clock::duration span)
    {
        if (deadline && span > excluded) {
            *deadline += span - excluded;
            excluded = span;
        }
    }

    // An attempt made progress: the server was reachable, so the next
    // failure starts the budget anew.
    void renew()
    {
        deadline.reset();
        retry = 1;
        excluded = {};
    }

private:
    std::function<std::chrono::milliseconds()> budget;
    std::optional<std::chrono::steady_clock::time_point> deadline;
    unsigned retry = 1;
    std::chrono::steady_clock::duration excluded{};
};

struct RetryPolicy
{
    // Empty: never retry.
    std::function<bool(const grpc::Status &, const Call &)> retryable;
    // Asked per call: the store allows more once the server has answered.
    std::function<std::chrono::milliseconds()> budget = [] -> std::chrono::milliseconds { return {}; };

    [[nodiscard]] auto shouldRetry(const grpc::Status & status, const Call & call, Backoff & backoff) const -> bool
    {
        return !status.ok() && retryable && retryable(status, call) && !backoff.exhausted();
    }
};

} // namespace nixgrpc
