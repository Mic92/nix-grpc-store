// parseMachines and MachinesFile: what a builder takes from --machines-file.

#include <cassert>
#include <exception>
#include <filesystem>
#include <string>
#include <string_view>
#include <vector>

#include <nix/util/error.hh>
#include <nix/util/file-system.hh>

#include "machines.hh"
#include "scheduler.hh"

namespace {

using nixgrpc::sched::Machine;

auto refused(std::string_view text) -> bool
{
    try {
        nixgrpc::parseMachines(text);
    } catch (nix::Error &) {
        return true;
    }
    return false;
}

void testParse()
{
    auto const machines = nixgrpc::parseMachines(R"({"machines": [
        {"systems": {"x86_64-linux": ["kvm", "nixos-test"], "i686-linux": []}, "jobs": 8},
        {"systems": {"aarch64-linux": []}, "jobs": 0},
        {"systems": {"x86_64-linux": []}, "jobs": 4294967295}]})");
    assert((machines
            == std::vector<Machine>{
                {.systems = {{"i686-linux", {}}, {"x86_64-linux", {"kvm", "nixos-test"}}}, .jobs = 8},
                {.systems = {{"aarch64-linux", {}}}, .jobs = 0},
                {.systems = {{"x86_64-linux", {}}}, .jobs = 4294967295U}}));
    assert(nixgrpc::parseMachines(R"({"machines": []})").empty());
    assert(refused(R"({"machines": [{"systems": {"x": []}, "jobs": 4294967296}]})"));
    assert(refused(R"({"machines": [{"systems": {"x": []}, "jobs": -1}]})"));
    assert(refused(R"({"machines": [{"systems": {"x": []}, "jobs": 1.5}]})"));
    assert(refused(R"({"machines": [{"systems": {"x": "kvm"}, "jobs": 4}]})"));
    assert(refused(R"({"machines": [{"systems": {"x": [1]}, "jobs": 4}]})"));
    assert(refused(R"({"machines": [{"jobs": 4}]})"));
    assert(refused(R"({"machines": {"a": {"systems": {"x": []}, "jobs": 1}}})"));
    assert(refused(R"({"machines": [{"systems": [["kvm"]], "jobs": 1}]})"));
    assert(refused(R"({})"));
    assert(refused(R"([])"));
    assert(refused(""));
}

void testFile()
{
    auto const path = std::filesystem::path(nix::createTempDir()).string() + "/machines.json";
    nixgrpc::MachinesFile file(path);
    // Absent: no machines, and why. Then nothing until it changes.
    auto read = file.changed();
    assert(read && read->machines.empty() && !read->error.empty());
    assert(!file.changed());
    // Not machines: still none, and the other reason is said.
    nix::writeFile(path, R"({"machines": [{"systems": {"x": []}}]})");
    read = file.changed();
    assert(read && read->machines.empty() && !read->error.empty());
    nix::writeFile(path, R"({"machines": [{"systems": {"x": []}, "jobs": 2}]})");
    read = file.changed();
    assert((read && read->error.empty() && read->machines == std::vector<Machine>{{.systems = {{"x", {}}}, .jobs = 2}}));
    assert(!file.changed());
    // Rewritten with the same size and the same modification time, as a
    // file kept in the Nix store can be: read all the same.
    auto const stamp = std::filesystem::last_write_time(path);
    nix::writeFile(path, R"({"machines": [{"systems": {"x": []}, "jobs": 3}]})");
    std::filesystem::last_write_time(path, stamp);
    read = file.changed();
    assert(read && read->machines.at(0).jobs == 3);
}

} // namespace

auto main() -> int
try {
    testParse();
    testFile();
    return 0;
} catch (std::exception &) {
    return 1;
}
