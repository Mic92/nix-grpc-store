#pragma once
// What one pass of the serve loop ticks in a daemon that takes no more builds.

namespace nixgrpc {

template<typename Coord, typename Service>
void drainTick(Coord & coord, Service & service)
{
    coord.tick(); // gives back unclaimed leases
    // A drain lasts as long as its builds: a session still ends an hour
    // after its last call, and with it its temp roots.
    service.tick();
}

} // namespace nixgrpc
