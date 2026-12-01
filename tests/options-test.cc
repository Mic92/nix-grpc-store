// parseOptions: how many builds a builder takes at once.

#include <cassert>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <unistd.h>

#include <nix/store/local-settings.hh>
#include <nix/util/config-global.hh>
#include <nix/util/environment-variables.hh>
#include <nix/util/error.hh>

#include "options.hh"

namespace {

// Where the test's nix-daemon would listen: nothing, until the test puts a file there.
auto socket() -> const std::string &
{
    static const std::string path =
        std::filesystem::temp_directory_path() / ("options-test-" + std::to_string(::getpid()));
    return path;
}

// Nothing where parseOptions refuses the flags.
auto maxJobs(std::vector<std::string_view> flags) -> std::optional<unsigned>
{
    flags.insert(flags.begin(), {"nix-grpc-daemon", "--proxy-socket", socket()});
    try {
        return nixgrpc::parseOptions(flags).maxJobs;
    } catch (nix::Error &) {
        return std::nullopt;
    }
}

void setNix(const std::string & name, const std::string & value)
{
    if (!nix::globalConfig.set(name, value)) {
        throw nix::Error("nix has no %s setting", name);
    }
}

// Without --max-jobs: what nix's max-jobs gives.
auto maxJobsOfNix(const std::string & value) -> std::optional<unsigned>
{
    setNix("max-jobs", value);
    return maxJobs({});
}

} // namespace

auto main() -> int
try {
    // Root's nixbld is the machine's group: name none.
    nix::setEnv("NIX_CONFIG", "build-users-group =");
    assert(maxJobs({"--max-jobs", "100"}) == 100);
    assert(!maxJobs({"--max-jobs", "0"}));
    assert(maxJobsOfNix("100") == 100);
    assert(maxJobsOfNix("0") == 1);
    // A group nobody has counts no users.
    nix::setEnv("NIX_CONFIG", "build-users-group = options-test-no-such-group");
    assert(maxJobsOfNix("100") == 100);
    // A group without members (nogroup, as in the build sandbox): root's
    // nix-daemon fails every build there, so the builder takes none.
    nix::setEnv("NIX_CONFIG", "build-users-group = nogroup");
    assert(maxJobsOfNix("100") == 0);
    nix::setEnv("NIX_CONFIG", "build-users-group = options-test-no-such-group");
    // No more than nix-daemon has build users: its uid ranges before any
    // group, 128 by default.
    setNix("extra-experimental-features", "auto-allocate-uids");
    setNix("auto-allocate-uids", "true");
    assert(maxJobsOfNix("200") == 128);
    assert(maxJobs({"--max-jobs", "200"}) == 128);
    assert(maxJobsOfNix("100") == 100);
    setNix("id-count", std::to_string(2 * nix::maxIdsPerBuild));
    assert(maxJobsOfNix("200") == 2);
    // Only root takes build users: nix-daemon is whoever owns its socket,
    // here the test's own user, so run as root the bound stays.
    std::ofstream{socket()}.close();
    assert(maxJobsOfNix("200") == (::geteuid() == 0 ? 2U : 200U));
    std::filesystem::remove(socket());
    // No uid range for a build: none.
    setNix("id-count", "0");
    assert(maxJobsOfNix("200") == 0);
    return 0;
} catch (std::exception & err) {
    std::cerr << err.what() << "\n";
    return 1;
}
