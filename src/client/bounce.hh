#pragma once
// What the end of a call to the assigned worker means for its build
// (build.cc buildAssigned).

#include <grpcpp/support/status.h>

#include "executor.hh"
#include "retry.hh"

namespace nixgrpc {

// The worker does not hold the build: it answered that it does not expect
// the drv (also another worker, when the balancer routed past an unhealthy
// one), or it never got the call: no handler answered, and no stream broke
// under it (`answered` as buildGoesOn takes it).
inline auto notTaken(const grpc::Status & status, bool answered) -> bool
{
    switch (status.error_code()) {
    case grpc::StatusCode::FAILED_PRECONDITION:
        return true;
    case grpc::StatusCode::UNAVAILABLE:
        return !answered && !streamBroken(status);
    default:
        return false;
    }
}

// The stream to the worker broke under the call, whatever code gRPC gives
// that (UNKNOWN, INTERNAL, or UNAVAILABLE "Stream removed", as when the
// keepalive pings go unanswered), or the worker shut down under it
// (CANCELLED): the build may go on there, and the scheduler sends us back
// to it. Or another call already builds the drv (ABORTED), and the
// scheduler sends us there. `answered`: the worker's handler returned the
// status (build-answer.hh), so the stream did not break under the call,
// whatever its message quotes; a worker that predates the mark never says,
// and its "publish failed: ..." quotes its own upload's broken stream.
inline auto buildGoesOn(const grpc::Status & status, bool answered) -> bool
{
    switch (status.error_code()) {
    case grpc::StatusCode::ABORTED:
        return true;
    case grpc::StatusCode::CANCELLED:
    case grpc::StatusCode::UNKNOWN:
    case grpc::StatusCode::INTERNAL:
        return !answered;
    case grpc::StatusCode::UNAVAILABLE:
        return !answered && streamBroken(status) && !status.error_message().contains("publish failed");
    default:
        return false;
    }
}

// How a call to the assigned worker that ended with `status` bounces its
// job; `answered` as buildGoesOn takes it.
inline auto bounceOf(const grpc::Status & status, bool answered) -> exec::Bounce
{
    bool const refused = notTaken(status, answered);
    return {.refused = refused, .left = refused || goneAway(status), .held = buildGoesOn(status, answered)};
}

// How an upload of a build's inputs to its assigned worker that came back
// from uploadOrLeft bounces its job: the worker was lost under it, and no
// build started there, so none goes on.
inline auto uploadBounce(const grpc::Status & status) -> exec::Bounce
{
    return {.refused = notTaken(status, false), .left = true};
}

} // namespace nixgrpc
