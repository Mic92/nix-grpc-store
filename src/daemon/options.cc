// Command line of nix-grpc-daemon.

#include "options.hh"
#include "nix-compat.hh"

#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <string_view>
#include <vector>

#include <grp.h>
#include <sys/stat.h>
#include <unistd.h>

#include <grpc/grpc_security_constants.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/security/tls_certificate_provider.h>
#include <grpcpp/security/tls_credentials_options.h>

#include <nix/store/globals.hh>
#include <nix/store/local-settings.hh>
#include <nix/util/configuration.hh>
#include <nix/util/error.hh>
#include <nix/util/file-system.hh>
#include <nix/util/strings.hh>
#include <nix/util/environment-variables.hh>

#include "acl.hh"
#include "logfmt.hh"
#include "niks3-client.hh"
#include "parse-int.hh"
#include "scheduler.hh"
#include "tunnel-protocol.hh"
#include "tunnel.hh"
#include "tunnels.hh"
#include "xfcc.hh"

namespace nixgrpc {

namespace {
constexpr unsigned maxLookupThreads = 1024;
constexpr unsigned maxTunnelCount = 256;

auto parseLogLevel(std::string_view value) -> LogLevel
{
    if (value == "debug") {
        return LogLevel::debug;
    }
    if (value != "info") {
        throw nix::Error("--log-level must be 'info' or 'debug'");
    }
    return LogLevel::info;
}

auto parseSize(std::string_view value) -> uint64_t
{
    constexpr std::string_view units = "KMGT";
    constexpr unsigned bitsPerUnit = 10;
    unsigned shift = 0;
    if (!value.empty()) {
        auto unit = units.find(static_cast<char>(std::toupper(static_cast<unsigned char>(value.back()))));
        if (unit != std::string_view::npos) {
            shift = static_cast<unsigned>(unit + 1) * bitsPerUnit;
            value.remove_suffix(1);
        }
    }
    auto number = parseInt<uint64_t>(value);
    if (!number || *number > (UINT64_MAX >> shift)) {
        throw nix::Error("--min-free expects an integer with optional K/M/G/T suffix");
    }
    return *number << shift;
}

auto localHostName() -> std::string
{
    constexpr size_t maxLen = 256;
    std::array<char, maxLen> buf{};
    if (::gethostname(buf.data(), buf.size() - 1) != 0) {
        return "?";
    }
    return buf.data();
}
} // namespace

namespace {
// Defaults and the `niks3 push` command line, once all flags are known.
void finishNiks3(Niks3Config & niks3, const std::string & tlsCert, const std::string & tlsKey)
{
    if (niks3.clientCert.empty() && niks3.clientKey.empty()) {
        niks3.clientCert = tlsCert;
        niks3.clientKey = tlsKey;
    }
    if (niks3.clientCert.empty() != niks3.clientKey.empty()) {
        throw nix::Error("--niks3-client-cert and --niks3-client-key go together");
    }
    if (niks3.url.starts_with("http://") && !niks3.tokenFile.empty()) {
        logLine(LogLevel::info, {{"event", "warning"}, {"msg", "--niks3 http:// sends the bearer token in clear"}});
    }
    auto & argv = niks3.pushArgv;
    if (argv.empty()) {
        argv = {"niks3", "push"};
    }
    argv.insert(argv.end(), {"--stdin", "--server-url", niks3.url});
    // Ride out a cache outage here: a build whose upload fails is lost, and
    // every worker uploads to the same cache.
    // Go's flag package takes -flag, --flag and either with =value.
    auto const setsRetryTimeout = [](std::string_view arg) -> bool {
        arg.remove_prefix(std::min(arg.find_first_not_of('-'), arg.size()));
        return arg == "retry-timeout" || arg.starts_with("retry-timeout=");
    };
    if (std::ranges::none_of(argv, setsRetryTimeout)) {
        argv.insert(argv.end(), {"--retry-timeout", "10m"});
    }
    if (!niks3.tokenFile.empty()) {
        argv.insert(argv.end(), {"--auth-token-path", niks3.tokenFile});
    }
    if (!niks3.clientCert.empty()) {
        argv.insert(argv.end(), {"--client-cert", niks3.clientCert, "--client-key", niks3.clientKey});
    }
}

// `$(POD_IP):50051` is an unbracketed address on IPv6 pod networks.
auto bracketHost(std::string_view addr) -> std::string
{
    auto const colon = addr.rfind(':');
    if (colon == std::string_view::npos || addr.starts_with('[') || addr.starts_with("unix:") || !addr.substr(0, colon).contains(':')) {
        return std::string(addr);
    }
    return "[" + std::string(addr.substr(0, colon)) + "]" + std::string(addr.substr(colon));
}

// build-users-group from nix.conf, as root's nix-daemon reads it: Nix's own
// setting starts from the reader's uid, which is not nix-daemon's. It is read
// through the same configuration that gives this process's settings, so
// auto-allocate-uids and it are read alike.
struct RootsGroup : nix::Config
{
    nix::Setting<std::string> name{this, "nixbld", "build-users-group", ""};
};

// max-jobs, but no more than the nix-daemon at `socket` has build users
// for, as user-lock.cc takes them: its auto-allocated uid slots, else the
// members of build-users-group. Nix takes them as root alone: the socket's
// owner stands for nix-daemon's uid, though systemd's socket is root's even
// for a nix-daemon of another user (NixOS nix.daemonUser), which is then
// bounded all the same; without a socket, root.
auto servable(unsigned jobs, const std::string & socket) -> unsigned
{
    struct stat owner{};
    if (stat(socket.c_str(), &owner) == 0 && owner.st_uid != 0) {
        return jobs;
    }
    RootsGroup root;
    nix::loadConfFile(root);
    auto const & name = root.name.get();
#ifndef __linux__
    // Outside Linux, auto-allocate-uids takes effect only with a group.
    if (name.empty()) {
        return jobs;
    }
#endif
    std::optional<unsigned> users;
    if (auto const * uids = nix::settings.getLocalSettings().getAutoAllocateUidSettings()) {
        users = uids->uidCount / nix::maxIdsPerBuild;
    } else if (!name.empty()) {
        group grp{};
        group * found = nullptr;
        // Grown until the entry fits.
        std::vector<char> buf(sizeof grp);
        while (getgrnam_r(name.c_str(), &grp, buf.data(), buf.size(), &found) == ERANGE) {
            buf.resize(buf.size() * 2);
        }
        // Null when the group is missing and on any error.
        if (found != nullptr) {
            auto * const * const end = std::ranges::find(grp.gr_mem, std::unreachable_sentinel, nullptr);
            users = static_cast<unsigned>(std::ranges::distance(grp.gr_mem, end));
        }
    }
    // No group: nothing to go by. A group without members gives none:
    // nix-daemon fails every build there.
    if (!users || *users >= jobs) {
        return jobs;
    }
    logLine(
        LogLevel::info,
        {{"event", "max_jobs_build_users"}, {"max_jobs", std::to_string(jobs)}, {"build_users", std::to_string(*users)}});
    return *users;
}
} // namespace

// NOLINTNEXTLINE(readability-function-cognitive-complexity): flat flag list.
auto parseOptions(const std::vector<std::string_view> & args) -> Options
{
    Options options;
    for (size_t idx = 1; idx < args.size(); ++idx) {
        // Also `--flag=value`, one list item in a container spec.
        std::string_view arg = args.at(idx);
        std::optional<std::string_view> inlineValue;
        if (auto const sep = arg.find('='); arg.starts_with("--") && sep != std::string_view::npos) {
            inlineValue = arg.substr(sep + 1);
            arg = arg.substr(0, sep);
        }
        auto const next = [&] -> std::string_view {
            if (inlineValue) {
                return *std::exchange(inlineValue, std::nullopt);
            }
            if (++idx >= args.size()) {
                throw nix::Error("flag '%s' requires an argument", arg);
            }
            return args.at(idx);
        };
        if (arg == "--listen") {
            options.listen = next();
        } else if (arg == "--proxy-socket") {
            options.socketPath = next();
        } else if (arg == "--proxy-store") {
            options.storeUri = next();
        } else if (arg == "--tls-cert") {
            options.tlsCert = next();
        } else if (arg == "--tls-key") {
            options.tlsKey = next();
        } else if (arg == "--client-ca") {
            options.clientCA = next();
        } else if (arg == "--client-spiffe-bundles") {
            options.clientSpiffeBundles = next();
        } else if (arg == "--allow") {
            options.acl.addRule(next());
        } else if (arg == "--trusted-proxy") {
            options.proxies.add(next());
        } else if (arg == "--trust-clients") {
            options.acl.trustClients();
        } else if (arg == "--allow-anonymous") {
            options.acl.allowAnonymous(parseRole(next()));
        } else if (arg == "--worker-name") {
            options.workerName = next();
        } else if (arg == "--metrics-listen") {
            options.metricsListen = next();
        } else if (arg == "--idle-timeout") {
            auto secs = parseInt<unsigned>(next());
            if (!secs) {
                throw nix::Error("--idle-timeout expects a non-negative integer");
            }
            options.idleTimeout = std::chrono::seconds(*secs);
        } else if (arg == "--log-level") {
            options.logLevel = parseLogLevel(next());
        } else if (arg == "--oidc-config") {
            options.oidcConfig = next();
        } else if (arg == "--niks3") {
            options.niks3.url = next();
        } else if (arg == "--niks3-token-file") {
            options.niks3.tokenFile = next();
        } else if (arg == "--niks3-client-cert") {
            options.niks3.clientCert = next();
        } else if (arg == "--niks3-client-key") {
            options.niks3.clientKey = next();
        } else if (arg == "--niks3-push") {
            // The program plus extra flags, e.g. "niks3 push --max-concurrent-uploads 8".
            auto words = nix::shellSplitString(next());
            options.niks3.pushArgv = {words.begin(), words.end()};
        } else if (arg == "--role") {
            options.builder = options.scheduler = false;
            for (auto & role : nix::tokenizeString<std::vector<std::string>>(next(), ",")) {
                if (role == "builder") {
                    options.builder = true;
                } else if (role == "scheduler") {
                    options.scheduler = true;
                } else {
                    throw nix::Error("--role: unknown role '%s' (builder, scheduler)", role);
                }
            }
        } else if (arg == "--scheduler") {
            options.schedulerAddr = next();
        } else if (arg == "--scheduler-token-file") {
            options.schedulerTokenFile = next();
        } else if (arg == "--advertise") {
            options.advertise = next();
        } else if (arg == "--tunnel") {
            options.tunnels.emplace_back(next());
            (void) tunnel::parseBalancer(options.tunnels.back());
        } else if (arg == "--tunnel-count") {
            auto count = parseInt<unsigned>(next());
            if (!count || *count < 1 || *count > maxTunnelCount) {
                throw nix::Error("--tunnel-count expects an integer in 1..%d", maxTunnelCount);
            }
            options.tunnelCount = *count;
        } else if (arg == "--extra-system") {
            options.extraSystems.emplace_back(next());
        } else if (arg == "--max-jobs") {
            auto jobs = parseInt<unsigned>(next());
            if (!jobs || *jobs < 1 || *jobs > static_cast<unsigned>(sched::FreeIndex::maxSlots)) {
                throw nix::Error("--max-jobs expects an integer in 1..%d", sched::FreeIndex::maxSlots);
            }
            options.maxJobs = *jobs;
        } else if (arg == "--lookup-threads") {
            auto threads = parseInt<unsigned>(next());
            if (!threads || *threads < 1 || *threads > maxLookupThreads) {
                throw nix::Error("--lookup-threads expects an integer in 1..%d", maxLookupThreads);
            }
            options.lookupThreads = *threads;
        } else if (arg == "--sandbox") {
            options.sandbox = true;
        } else if (arg == "--sandbox-write") {
            options.sandboxWrite.emplace_back(next());
        } else if (arg == "--min-free") {
            options.minFree = parseSize(next());
        } else {
            throw nix::Error("unknown flag '%s'", arg);
        }
    }
    if (options.workerName.empty()) {
        options.workerName = localHostName();
    }
    if (options.niks3.enabled()) {
        finishNiks3(options.niks3, options.tlsCert, options.tlsKey);
    }
    if (!options.schedulerTokenFile.empty() && options.schedulerAddr.starts_with(plaintextScheme)) {
        throw nix::Error("--scheduler-token-file with --scheduler http:// would send the token in clear");
    }
    if (!options.builder && !options.scheduler) {
        throw nix::Error("--role: need at least one of builder, scheduler");
    }
    if (!options.builder) {
        options.maxJobs = 0;
    } else {
        options.maxJobs = servable(
            options.maxJobs != 0
                ? options.maxJobs
                : std::clamp(nixcompat::maxBuildJobs(), 1U, static_cast<unsigned>(sched::FreeIndex::maxSlots)),
            options.socketPath);
    }
    if (options.schedulerAddr.empty() && !options.scheduler) {
        throw nix::Error("--role builder without --scheduler has nobody to take work from");
    }
    if (options.idleTimeout && !options.schedulerAddr.empty()) {
        // Nothing would bring it back to take work.
        throw nix::Error("--idle-timeout with --scheduler: the builder must stay connected");
    }
    if (!options.tunnels.empty()) {
        if (!options.builder || options.tlsCert.empty()) {
            throw nix::Error("--tunnel requires --role builder and --tls-cert/--tls-key");
        }
        if (!options.advertise.empty()) {
            throw nix::Error("--tunnel with --advertise: the balancer finds a tunnelled builder by its certificate's name and --worker-name");
        }
        if (!tunnel::validName(options.workerName)) {
            throw nix::Error("--tunnel: --worker-name '%s' must consist of letters, digits and -._/", options.workerName);
        }
        options.advertise = tunnel::nodeName(tunnel::certName(options.tlsCert), options.workerName);
    }
    options.advertise = bracketHost(options.advertise);
    if (options.advertise.empty()) {
        options.advertise = options.listen;
    }
    if (options.storeDir.empty()) {
        options.storeDir = nix::getEnv("NIX_STORE_DIR").value_or("/nix/store");
    }
    if (!options.clientCA.empty() && !options.clientSpiffeBundles.empty()) {
        // gRPC would verify every client against the bundle map alone.
        throw nix::Error("--client-ca and --client-spiffe-bundles cannot be combined");
    }
    if ((options.acl.active() || options.acl.anonymousRole()) && !options.verifiesClients() && options.oidcConfig.empty()) {
        throw nix::Error("--allow/--allow-anonymous requires --client-ca, --client-spiffe-bundles or --oidc-config");
    }
    if (!options.oidcConfig.empty() && options.tlsCert.empty()) {
        // Bearer tokens in clear text are replayable by anyone on the path.
        logLine(LogLevel::info, {{"event", "warning"}, {"msg", "--oidc-config without --tls-cert sends bearer tokens in clear"}});
    }
    if (!options.proxies.empty() && !options.verifiesClients()) {
        throw nix::Error("--trusted-proxy requires --client-ca or --client-spiffe-bundles");
    }
    if (options.verifiesClients() || !options.oidcConfig.empty()) {
        options.acl.requireIdentity();
    }
    return options;
}

auto makeServerCredentials(const Options & options) -> std::shared_ptr<grpc::ServerCredentials>
{
    if (options.tlsCert.empty()) {
        if (options.verifiesClients()) {
            throw nix::Error("--client-ca/--client-spiffe-bundles requires --tls-cert/--tls-key");
        }
        return grpc::InsecureServerCredentials();
    }
    (void) nix::readFile(options.tlsKey);
    (void) nix::readFile(options.tlsCert);
    for (const auto & file : {options.clientCA, options.clientSpiffeBundles}) {
        if (!file.empty()) {
            (void) nix::readFile(file);
        }
    }
    // Re-read periodically: cert-manager/ACME renew the files in place.
    using grpc::experimental::FileWatcherCertificateProvider;
    auto tls = grpc::experimental::TlsServerCredentialsOptions::Create(
                   std::make_shared<FileWatcherCertificateProvider>(options.tlsKey, options.tlsCert, certRefreshSeconds))
                   .value();
    if (!options.clientCA.empty()) {
        tls.set_root_certificate_provider(
            std::make_shared<FileWatcherCertificateProvider>(options.clientCA, certRefreshSeconds));
    }
    if (!options.clientSpiffeBundles.empty()) {
        // A client chain must lead to the roots of the trust domain its
        // SPIFFE ID names: with one flat CA file a federated domain's CA
        // could sign an ID of ours.
        tls.set_root_certificate_provider(std::make_shared<FileWatcherCertificateProvider>(
            "", "", "", options.clientSpiffeBundles, certRefreshSeconds));
    }
    // Cert-less clients pass the handshake and are denied by the ACL with a
    // readable UNAUTHENTICATED instead of an opaque "Socket closed".
    tls.set_cert_request_type(
        options.verifiesClients() ? GRPC_SSL_REQUEST_CLIENT_CERTIFICATE_AND_VERIFY : GRPC_SSL_DONT_REQUEST_CLIENT_CERTIFICATE);
    return grpc::experimental::TlsServerCredentials(tls);
}


} // namespace nixgrpc
