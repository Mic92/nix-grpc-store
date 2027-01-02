#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include <nix/store/globals.hh>
#if __has_include(<nix/store/named-key.hh>)
#include <nix/store/named-key.hh>
#else
#include <nix/store/keys.hh>
#endif
#include <nix/store/path-info.hh>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-open.hh>
#include <nix/util/environment-variables.hh>
#include <nix/util/error.hh>
#include <nix/util/serialise.hh>
#include <nix/util/sync.hh>
#include <nix/util/terminal.hh>

#include <sys/wait.h>
#include <unistd.h>

#include "cachix-client.hh"
#include "http.hh"
#include "logfmt.hh"
#include "nix-compat.hh"
#include "push.hh"
#include "niks3-client.hh"

namespace nixgrpc {

class Cache
{
    struct Remote
    {
        Niks3Client client;
        PushProcess push;
        // Only spawned on first use.
        PushProcess verifyingPush;

        explicit Remote(const Niks3Config & cfg)
            : client(cfg)
            , push(cfg.pushArgv)
            , verifyingPush(withVerify(cfg.pushArgv))
        {
        }

        static auto withVerify(PushProcess::Argv argv) -> PushProcess::Argv
        {
            argv.emplace_back("--verify-s3-integrity");
            return argv;
        }
    };
    std::optional<Remote> remote;

    struct CachixBackend
    {
        CachixClient client;
        CachixConfig config;

        explicit CachixBackend(const CachixConfig & cfg)
            : client(cfg), config(cfg)
        {
        }

        auto cacheName() const -> std::string_view
        {
            return config.cacheName.empty() ? config.url : config.cacheName;
        }

        auto pushArgv() const -> const PushProcess::Argv &
        {
            static const PushProcess::Argv empty{};
            if (!config.pushArgv.empty()) {
                return config.pushArgv;
            }
            // Compute default on first call and cache it.
            static std::optional<PushProcess::Argv> computed;
            if (!computed) {
                computed = PushProcess::Argv{"cachix", "push", std::string(cacheName())};
            }
            return *computed;
        }
    };
    std::optional<CachixBackend> cachix;

public:
    explicit Cache(const Niks3Config & niks3Cfg, const CachixConfig & cachixCfg = {})
    {
        if (niks3Cfg.enabled()) {
            remote.emplace(niks3Cfg);
        } else if (cachixCfg.enabled()) {
            cachix.emplace(cachixCfg);
        }
    }

    [[nodiscard]] auto hasRemote() const -> bool
    {
        return remote.has_value() || cachix.has_value();
    }

    [[nodiscard]] auto client() const -> const Niks3Client *
    {
        return remote ? &remote->client : nullptr;
    }

    // Subset of `keys` ("<hash>.narinfo") the binary cache can serve, pushed
    // or as the dependency of a pushed path. Empty without a remote backend.
    [[nodiscard]] auto holds(const std::vector<std::string> & keys) -> std::unordered_set<std::string>
    {
        if (keys.empty()) {
            return {};
        }

        if (remote) {
            auto call = remote->client.post("/api/objects/exists", nlohmann::json{{"keys", keys}});
            auto status = call->perform();
            if (!http::ok(status)) {
                throw nix::Error("niks3 objects/exists: HTTP %d: %s", status, call->body());
            }
            auto reply = nlohmann::json::parse(call->body(), nullptr, /*allow_exceptions=*/false);
            auto const found = reply.is_object() ? reply.find("exists") : reply.end();
            // Go encodes an empty slice as null.
            if (found == reply.end() || !(found->is_array() || found->is_null())) {
                throw nix::Error("niks3 objects/exists: malformed reply: %s", call->body());
            }
            std::unordered_set<std::string> res;
            for (const auto & key : *found) {
                if (key.is_string()) {
                    res.insert(key.get<std::string>());
                }
            }
            return res;
        } else if (cachix) {
            return cachix->client.holds(keys);
        }

        return {};
    }

    // Make locally valid paths visible to other nodes. No-op without a remote backend.
    // With `verify`, niks3 checks the bucket instead of trusting its database,
    // at one S3 lookup per object in the closure.
    auto publish(const std::vector<std::string> & paths, const Cancelled & cancelled = never, bool verify = false)
        -> PushProcess::Pushed
    {
        if (paths.empty()) {
            return {};
        }

        if (remote) {
            return (verify ? remote->verifyingPush : remote->push).pushWait(paths, cancelled);
        } else if (cachix) {
            return cachixPush(*cachix, paths);
        }

        return {};
    }

    // Keeps the log of a failed build in the cache, where `nix log` finds it.
    // A successful build's log goes up with its outputs.
    void publishLog(const std::string & drvPath)
    {
        if (remote) {
            remote->push.pushLog(drvPath);
        }
    }

    struct Offered
    {
        nix::ref<nix::Store> store;
        nix::ref<const nix::ValidPathInfo> info;
    };

    // Finds a path in a substituter. We must not copy it into our store.
    // A build hook on this machine may hold the lock for that path.
    // With `verify`, also downloads the NAR: a cache can list a path whose NAR is gone.
    auto offered(const nix::Store & local, const nix::StorePath & path, bool verify = false) -> std::optional<Offered>
    {
        auto const keys = nix::getDefaultPublicKeys();
        for (const auto & ref : nix::settings.getWorkerSettings().substituters.get()) {
            auto const name = ref.render();
            auto const miss = [&](const std::string & why) -> void {
                logLine(LogLevel::debug, {{"event", "offer_miss"}, {"path", std::string(path.to_string())}, {"substituter", name}, {"error", why}});
            };
            try {
                auto const sub = substituter(ref);
                if (sub->storeDir != local.storeDir) {
                    miss("another store directory");
                    continue;
                }
                auto const info = sub->queryPathInfo(path);
                if (sub->config.isTrusted || info->isContentAddressed(local) || info->checkSignatures(local, keys) > 0) {
                    if (verify) {
                        nix::NullSink sink;
                        sub->narFromPath(path, sink);
                    }
                    return Offered{.store = sub, .info = info};
                }
                miss("no signature by a trusted key");
            } catch (nix::Error & err) {
                miss(nix::filterANSIEscapes(err.info().msg.str(), true));
            }
        }
        return std::nullopt;
    }

    // References the client skipped as present may live only in the cache.
    void completeRefs(nix::Store & store, const nix::ValidPathInfo & info) const
    {
        if (!hasRemote()) {
            return;
        }
        for (const auto & ref : info.references) {
            if (ref != info.path) {
                substitute(store, ref);
            }
        }
    }

private:
    // Runs a one-shot command with lines on stdin, waits for exit 0.
    static void runWithStdin(const PushProcess::Argv & argv, const std::vector<std::string> & lines)
    {
        nix::Pipe toChild;
        toChild.create();

        auto const pid = nix::startProcess(
            [&] -> void {
                if (dup2(toChild.readSide.get(), STDIN_FILENO) == -1) {
                    throw nix::SysError("dup2");
                }
                nix::Strings const args(argv.begin(), argv.end());
                execvp(argv.front().c_str(), nix::stringsToCharPtrs(args).data());
                throw nix::SysError("exec %s", argv.front());
            },
            {.dieWithParent = false});

        {
            auto stdinFd = std::move(toChild.writeSide);
            for (const auto & line : lines) {
                nix::writeFull(stdinFd.get(), line + "\n", false);
            }
        }

        int status;
        if (waitpid(pid, &status, 0) < 0) {
            throw nix::SysError("waitpid failed");
        }

        if (!WIFEXITED(status)) {
            throw nix::Error("child terminated abnormally");
        }

        auto const exitCode = WEXITSTATUS(status);
        if (exitCode != 0) {
            throw nix::Error("exit code %d", exitCode);
        }
    }

    auto cachixPush(const CachixBackend & backend, const std::vector<std::string> & paths)
        -> PushProcess::Signatures
    {
        if (paths.empty()) {
            return {};
        }

        auto const argv = backend.pushArgv();
        if (argv.empty()) {
            throw nix::Error("cachix push: no command configured");
        }

        logLine(LogLevel::debug, {{"event", "cachix_push_start"}, {"paths", std::to_string(paths.size())}});

        runWithStdin(argv, paths);

        logLine(LogLevel::debug, {{"event", "cachix_push_done"}, {"paths", std::to_string(paths.size())}});

        return {};
    }

    // Opens a substituter once. If that fails, the next call tries again.
    auto substituter(const nix::StoreReference & ref) -> nix::ref<nix::Store>
    {
        auto opened = substituters.lock();
        auto const name = ref.render();
        if (auto const found = opened->find(name); found != opened->end()) {
            return found->second;
        }
        return opened->emplace(name, nix::openStore(nix::StoreReference{ref})).first->second;
    }

    nix::Sync<std::map<std::string, nix::ref<nix::Store>>> substituters;

public:
    // Path valid locally afterwards, or throws.
    static void substitute(nix::Store & store, const nix::StorePath & path)
    {
        if (!store.isValidPath(path)) {
            nixcompat::ensurePath(store, path);
        }
    }
};

} // namespace nixgrpc