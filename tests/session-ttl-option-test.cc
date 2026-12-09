// parseOptions: --session-ttl takes a positive number of seconds.

#include <cassert>
#include <chrono>
#include <exception>
#include <iostream>
#include <optional>
#include <string_view>
#include <vector>

#include <nix/util/error.hh>

#include "options.hh"

namespace {

// Nothing where parseOptions refuses the flags, 0 where it takes them and
// sets no TTL.
auto sessionTtl(std::vector<std::string_view> flags) -> std::optional<std::chrono::seconds::rep>
{
    flags.insert(flags.begin(), "nix-grpc-daemon");
    try {
        return nixgrpc::parseOptions(flags).sessionTtl.value_or(std::chrono::seconds(0)).count();
    } catch (nix::Error &) {
        return std::nullopt;
    }
}

} // namespace

auto main() -> int
try {
    assert(sessionTtl({}) == 0);
    assert(sessionTtl({"--session-ttl", "60"}) == 60);
    assert(!sessionTtl({"--session-ttl", "x"}));
    // 0 would end each session at the next tick, between its calls.
    assert(!sessionTtl({"--session-ttl", "0"}));
    return 0;
} catch (std::exception & err) {
    std::cerr << err.what() << "\n";
    return 1;
}
