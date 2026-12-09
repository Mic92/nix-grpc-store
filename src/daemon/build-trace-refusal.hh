#pragma once

#include <string_view>

namespace nixgrpc {

// Whether nix-daemon's error `plain` (ANSI escapes removed) says it refused to
// record the build trace a build made because it already records another for
// that output. Nix 2.35 through current master throws a plain nix::Error for
// it from LocalStore::registerDrvOutput, which reaches us over the worker
// protocol as text only: "Trying to register a realisation of
// '<drv>^<output>', but we already have another one locally."
inline auto refusesOtherBuildTrace(std::string_view plain) -> bool
{
    return plain.contains("Trying to register a realisation of '");
}

} // namespace nixgrpc
