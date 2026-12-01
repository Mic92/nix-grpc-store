#pragma once
// What the end of a call to the assigned worker means for its build
// (build.cc buildAssigned).

#include <grpcpp/support/status.h>

#include "executor.hh"
#include "retry.hh"

namespace nixgrpc {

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
    bool const held = buildGoesOn(status, answered);
    return {.refused = !held && status.error_code() == grpc::StatusCode::UNAVAILABLE, .held = held};
}

} // namespace nixgrpc
