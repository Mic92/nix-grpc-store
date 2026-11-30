#pragma once
// --machines-file: the machines a builder's nix-daemon hands builds on to
// (Hello.machines), kept by whoever runs them:
//
//   {"machines": [{"systems": {"x86_64-linux": ["kvm", "nixos-test"]}, "jobs": 8}, ...]}
//
// One entry per set of build slots: the features it offers for each system
// it builds, and how many builds it takes at once, of all its systems
// together. An entry with "jobs": 0 takes none.

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include <nix/util/error.hh>
#include <nix/util/file-system.hh>
#include <nix/util/terminal.hh>

#include "scheduler.hh"

namespace nixgrpc {

namespace detail {
inline auto strings(const nlohmann::json & doc) -> std::vector<std::string>
{
    if (!doc.is_array()) {
        throw nix::Error("machines: features are not a list");
    }
    std::vector<std::string> out;
    for (const auto & item : doc) {
        if (!item.is_string()) {
            throw nix::Error("machines: a feature is not a string");
        }
        out.push_back(item.get<std::string>());
    }
    return out;
}
} // namespace detail

// Throws nix::Error unless `text` states machines as above.
inline auto parseMachines(std::string_view text) -> std::vector<sched::Machine>
{
    auto const doc = nlohmann::json::parse(text, nullptr, false);
    if (!doc.contains("machines") || !doc.at("machines").is_array()) {
        throw nix::Error("machines: not an object with a list of machines");
    }
    std::vector<sched::Machine> machines;
    for (const auto & machine : doc.at("machines")) {
        if (!machine.contains("systems") || !machine.at("systems").is_object() || !machine.contains("jobs")) {
            throw nix::Error("machines: a machine without systems or jobs");
        }
        const auto & jobs = machine.at("jobs");
        if (!jobs.is_number_unsigned() || jobs.get<uint64_t>() > std::numeric_limits<uint32_t>::max()) {
            throw nix::Error("machines: jobs is not a count of builds");
        }
        sched::Machine mach{.systems = {}, .jobs = jobs.get<uint32_t>()};
        for (const auto & [system, features] : machine.at("systems").items()) {
            mach.systems.emplace(system, detail::strings(features));
        }
        machines.push_back(std::move(mach));
    }
    return machines;
}

// A machines file, read at every look: no time or size is trusted, since a
// file kept in the Nix store keeps its time, and its size too when the new
// text is as long as the old.
class MachinesFile
{
public:
    // A file that is absent, unreadable or states something else keeps the
    // machines of the last good read, and says why: a file caught while it is
    // rewritten does not lift their bound. Before a good read there are none,
    // and the builder takes builds as it would without the file.
    struct Read
    {
        std::vector<sched::Machine> machines;
        std::string error;
        auto operator==(const Read &) const -> bool = default;
    };

    explicit MachinesFile(std::string path)
        : path(std::move(path))
    {
    }

    // None while the file states what it stated at the last look.
    auto changed() -> std::optional<Read>
    {
        Read now;
        try {
            now.machines = parseMachines(nix::readFile(path));
        } catch (nix::Error & err) {
            if (seen) {
                now.machines = seen->machines;
            }
            now.error = nix::filterANSIEscapes(err.info().msg.str(), true);
        }
        if (seen == now) {
            return std::nullopt;
        }
        seen = now;
        return seen;
    }

private:
    std::string path;
    std::optional<Read> seen;
};

} // namespace nixgrpc
