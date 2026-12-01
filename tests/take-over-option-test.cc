// parseOptions: --take-over names the main process a successor takes over from.

#include <cassert>
#include <exception>
#include <iostream>
#include <optional>
#include <string_view>
#include <vector>

#include <nix/util/error.hh>

#include "options.hh"

namespace {

// Nothing where parseOptions refuses the flags, -1 where it takes them and
// no takeover is asked for.
// NOLINTNEXTLINE(misc-include-cleaner): pid_t comes from <sys/types.h>.
auto takeOverFrom(std::vector<std::string_view> flags) -> std::optional<pid_t>
{
    flags.insert(flags.begin(), "nix-grpc-daemon");
    try {
        return nixgrpc::parseOptions(flags).takeOverFrom.value_or(-1);
    } catch (nix::Error &) {
        return std::nullopt;
    }
}

} // namespace

auto main() -> int
try {
    assert(takeOverFrom({}) == -1);
    assert(takeOverFrom({"--take-over", "4711"}) == 4711);
    assert(takeOverFrom({"--take-over=4711"}) == 4711);
    assert(!takeOverFrom({"--take-over"}));
    assert(!takeOverFrom({"--take-over", ""}));
    assert(!takeOverFrom({"--take-over", "main"}));
    // To kill(), these name every process, a group of them or the caller's
    // own group: a successor that finds no offer signals the process named.
    assert(!takeOverFrom({"--take-over", "0"}));
    assert(!takeOverFrom({"--take-over=-1"}));
    assert(!takeOverFrom({"--take-over=-4711"}));
    // init is no unit's main process.
    assert(!takeOverFrom({"--take-over", "1"}));
    // Only a node that is its own scheduler's only builder hands over.
    assert(takeOverFrom({"--role", "scheduler"}) == -1);
    assert(!takeOverFrom({"--take-over", "4711", "--role", "scheduler"}));
    assert(takeOverFrom({"--role", "builder", "--scheduler", "s:50051"}) == -1);
    assert(!takeOverFrom({"--take-over", "4711", "--role", "builder", "--scheduler", "s:50051"}));
    return 0;
} catch (std::exception & err) {
    std::cerr << err.what() << "\n";
    return 1;
}
