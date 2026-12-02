// drainTick: a draining pass gives back leases and expires sessions.

#include <cassert>

#include "drain-pass.hh"

namespace {

struct Ticked
{
    int ticks = 0;

    void tick()
    {
        ++ticks;
    }
};

} // namespace

auto main() -> int
{
    Ticked coord;
    Ticked sessions;
    nixgrpc::drainTick(coord, sessions);
    assert(coord.ticks == 1);
    assert(sessions.ticks == 1);
    return 0;
}
