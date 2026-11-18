#pragma once
// The fields of a Want the client fills in beyond the drv's own.

#include <cstdint>

#include "nix_remote.pb.h"

namespace nixgrpc {

// The assignment whose worker would not serve the drv, in `refused` and in
// field 8, where clients and schedulers of a downstream fork name it.
inline void setRefused(nix::remote::Want & want, uint64_t refused)
{
    want.set_refused(refused);
    want.set_bounced_assign_id(refused);
}

} // namespace nixgrpc
