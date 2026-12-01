// refusesOtherBuildTrace knows nix-daemon's refusal of the build trace a
// build made, in the words of Nix 2.35 through current master. The text is
// what NixOS/nix 7dc6d7f2 said, verbatim, when a local rebuild of a
// non-reproducible floating output met the stale trace of an earlier build,
// in a store whose directory was /build/store.

#include <cassert>
#include <cstdio>

#include "daemon/build-trace-refusal.hh"

auto main() -> int
{
    using nixgrpc::refusesOtherBuildTrace;

    // Nix 2.35 through current master (NixOS/nix 7dc6d7f2), a local rebuild.
    assert(refusesOtherBuildTrace(
        "error: Trying to register a realisation of 'mxvkvmw53my0cly41y6r3zk0r2whydyx-nondet.drv^out', but we "
        "already have another one locally.\n"
        "       Local:  /build/store/9x9lkc4b7n070ph74drk95mclw39yq7j-nondet\n"
        "       Remote: /build/store/mzk7mm3iz99h8pmpcxsqxp02z22rw40p-nondet"));

    // Other failures of a build are not.
    assert(!refusesOtherBuildTrace(
        "error: Cannot build '/nix/store/mxvkvmw53my0cly41y6r3zk0r2whydyx-nondet.drv'.\n"
        "       Reason: builder failed with exit code 1."));
    assert(!refusesOtherBuildTrace("error: path '/nix/store/sk8hp4bk80d4pj3cgvgm5dwlbhn960cb-nondet' is not valid"));
    assert(!refusesOtherBuildTrace(""));

    std::puts("ok");
    return 0;
}
