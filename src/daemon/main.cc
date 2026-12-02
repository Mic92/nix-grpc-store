// gRPC server that proxies tunnelled Nix worker-protocol connections straight
// to a nix-daemon unix socket. The real nix-daemon handles trust, forking and
// interrupt-on-hangup; this process only moves bytes (and optionally zstd).
//
// QueryValidPaths, QueryPathInfos, AddMultipleToStore and NarsFromPaths are
// handled natively (via a Store opened on the same socket) so `nix copy`
// avoids the tunnel's per-batch zstd flushes and per-path round trips.

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <system_error>
#include <chrono>
#include <csignal>
#include <signal.h> // NOLINT(modernize-deprecated-headers): sigaction is POSIX, not in <csignal>
#include <cstddef>
#include <initializer_list>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <functional>
#include <future>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <iterator>
#include <set>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include <sys/socket.h>

#include <bzlib.h>
#include <fcntl.h>
#include <unistd.h>

#include <grpc/grpc.h>
#include <grpc/impl/channel_arg_names.h>
#include <grpcpp/resource_quota.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/health_check_service_interface.h>
#include <grpcpp/passive_listener.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/support/status.h>
#include <grpcpp/support/sync_stream.h>

#include <nix/store/build-result.hh>
#include <nix/store/derivations.hh>
#include <nix/store/derived-path.hh>
#include <nix/store/globals.hh>
#include <nix/store/local-fs-store.hh>
#include <nix/store/path-info.hh>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/store/worker-protocol.hh>
// Generic definitions for the std::vector serialiser wrappers used by
// BuildPaths, which libnixstore does not instantiate explicitly.
#include <nix/store/worker-protocol-impl.hh> // IWYU pragma: keep
#include <nix/util/environment-variables.hh>
#include <nix/util/error.hh>
#include <nix/util/file-descriptor.hh>
#include <nix/util/file-system.hh>
#include <nix/util/ref.hh>
#include <nix/util/repair-flag.hh>
#include <nix/util/users.hh>
#include <nix/util/serialise.hh>
#include <nix/util/strings.hh>
#include <nix/util/unix-domain-socket.hh>
#include <nix/util/util.hh>

#include "build-answer.hh"
#include "build-log.hh"
#include "acl.hh"
#include "auth.hh"
#include "backend.hh"
#include "builder.hh"
#include "cache.hh"
#include "coordinator.hh"
#include "drain-pass.hh"
#include "options.hh"
#include "push.hh"
#include "tunnel.hh"
#include "tunnels.hh"
#include "idle.hh"
#include "import-paths.hh"
#include "log-spill.hh"
#include "client-stream.hh"
#include "keepalive.hh"
#include "local-store.hh"
#include "logfmt.hh"
#include "oidc.hh"
#include "path-info-wire.hh"
#include "metrics.hh"
#include "nix-compat.hh"
#include "nix_remote.grpc.pb.h"
#include "nix_remote.pb.h"
#include "pump.hh"
#include "socket-activation.hh"
#include "session-roots.hh"
#include "upload-claims.hh"
#include "parse-int.hh"
#include "sandbox.hh"
#include "takeover.hh"
#include "upload-spool.hh"

using GrpcStream = grpc::ServerReaderWriter<nix::remote::Chunk, nix::remote::Chunk>;
using AddMultipleReader = grpc::ServerReader<nix::remote::AddMultipleChunk>;
using NarFrameWriter = grpc::ServerWriter<nix::remote::NarFrame>;
using BuildWriter = grpc::ServerWriter<nix::remote::BuildDerivationChunk>;
using BuildLogWriter = grpc::ServerWriter<nix::remote::GetBuildLogChunk>;

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables): signal handler.
volatile std::sig_atomic_t nixgrpc::stopSignal = 0;

namespace {
using nixgrpc::stopSignal;

static_assert(static_cast<int>(nixgrpc::SpillKind::line) == static_cast<int>(nixgrpc::BuildEvent::Kind::line));
static_assert(static_cast<int>(nixgrpc::SpillKind::phase) == static_cast<int>(nixgrpc::BuildEvent::Kind::phase));

class NixRemoteService final : public nix::remote::NixRemote::Service
{
    std::string workerName;
    nixgrpc::Metrics & metrics;
    nixgrpc::IdleTracker & idle;
    nixgrpc::LogLevel logLevel;
    nixgrpc::Auth & auth;
    nixgrpc::Backends backends;
    nixgrpc::Coordinator & coord;

    nixgrpc::LocalStore local;
    nixgrpc::UploadClaims uploads;
    nixgrpc::SessionRoots sessions;

    // Retryable on another worker or later: guarded() maps it to UNAVAILABLE.
    struct Unavailable : nix::Error
    {
        using nix::Error::Error;
    };

    // Publishing makes our paths everyone's. Without it the client may not rely on them.
    // Returns the paths the cache took from us.
    auto publish(
        nix::Store & localStore,
        const std::vector<std::string> & paths,
        const nixgrpc::Cancelled & cancelled,
        bool verify = false) -> nixgrpc::PushProcess::Signatures
    {
        nixgrpc::PushProcess::Signatures signed_;
        try {
            signed_ = coord.cache.publish(paths, cancelled, verify);
        } catch (nixgrpc::CancelledWait &) {
            throw;
        } catch (nix::Error & err) {
            throw Unavailable("publish failed: %s", err.what());
        }
        // Built here the paths are only "ultimate", a client checking
        // signatures would refuse them. Outside the catch: a local nix-daemon
        // hiccup must stay retryable.
        for (const auto & [path, sigs] : signed_) {
            nixcompat::addSignatures(localStore, localStore.parseStorePath(path), sigs);
        }
        return signed_;
    }

    // Returns why the cache could not take a build's outputs.
    auto publishOutputs(
        nix::Store & localStore,
        const std::vector<std::string> & built,
        const nixgrpc::Cancelled & cancelled,
        bool verify,
        std::vector<std::pair<std::string, uint64_t>> & outputs) -> std::optional<std::string>
    {
        nixgrpc::PushProcess::Signatures taken;
        try {
            taken = publish(localStore, built, cancelled, verify);
        } catch (Unavailable & err) {
            // niks3 push already retried, and another worker would upload
            // to the same cache: fail instead of rebuilding elsewhere.
            metrics.event("publish_failed");
            return err.what();
        }
        for (const auto & path : built) {
            auto const storePath = localStore.parseStorePath(path);
            // The cache signs what it takes. An output it did not sign was
            // published by another build, and a build need not be
            // reproducible: nodes answer as one store, so this one has to
            // hold the published copy too.
            if (coord.cache.hasRemote() && !taken.contains(path)) {
                adoptPublished(localStore, storePath);
            }
            outputs.emplace_back(path, localStore.queryPathInfo(storePath)->narSize);
        }
        return std::nullopt;
    }

    // Failing here gives the build back, and the next Want is answered from the cache.
    void adoptPublished(nix::Store & localStore, const nix::StorePath & path)
    {
        try {
            nixcompat::substituteOver(localStore, path);
        } catch (nix::Error & err) {
            if (nixgrpc::LocalStore::lost(err)) {
                throw;
            }
            throw Unavailable("cannot fetch the published copy of '%s': %s", localStore.printStorePath(path), err.what());
        }
        metrics.event("published_copy_adopted");
        nixgrpc::logLine(
            nixgrpc::LogLevel::info, {{"event", "published_copy_adopted"}, {"path", localStore.printStorePath(path)}});
    }

public:
    // begin() throws this for callers the ACL refuses.
    struct Denied : std::exception
    {
        grpc::Status status;
        explicit Denied(grpc::Status status_)
            : status(std::move(status_))
        {
        }
    };

private:

    // gRPC aborts the process if a handler lets an exception escape.
    template<typename F>
    auto guarded(F && func) -> grpc::Status
    {
        nixgrpc::IdleTracker::Guard const active(idle);
        try {
            return std::forward<F>(func)();
        } catch (Denied & denied) {
            return denied.status;
        } catch (nixgrpc::CancelledWait & err) {
            return {grpc::StatusCode::UNAVAILABLE, err.what()};
        } catch (Unavailable & err) {
            return {grpc::StatusCode::UNAVAILABLE, err.what()};
        } catch (std::exception & err) {
            if (stopSignal != 0) {
                return {grpc::StatusCode::UNAVAILABLE, std::string("worker shutting down: ") + err.what()};
            }
            if (dynamic_cast<const nixgrpc::ClientGone *>(&err) != nullptr
                || dynamic_cast<const nixgrpc::NarTooLong *>(&err) != nullptr) {
                return {grpc::StatusCode::INVALID_ARGUMENT, err.what()};
            }
            if (local.dropIfLost(err)) {
                return {grpc::StatusCode::UNAVAILABLE, std::string("local nix-daemon connection lost: ") + err.what()};
            }
            nixgrpc::logLine(
                nixgrpc::LogLevel::info, {{"event", "handler_error"}, {"error", std::string(err.what())}});
            return {grpc::StatusCode::INTERNAL, err.what()};
        }
    }

    void logDebug(std::initializer_list<std::pair<std::string_view, std::string>> fields)
    {
        if (logLevel == nixgrpc::LogLevel::debug) {
            nixgrpc::logLine(nixgrpc::LogLevel::debug, fields);
        }
    }

    using Fields = std::vector<nixgrpc::LogField>;

    // The authorised, counted part of an RPC. done() writes the one info line per call.
    struct Rpc
    {
        grpc::ServerContext * context;
        std::string_view method;
        nixgrpc::Caller caller;
        std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();

        void done(const Fields & extra) const
        {
            auto const secs = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start);
            Fields fields{
                {"event", "rpc"},
                {"method", std::string(method)},
                {"cn", caller.name},
                {"peer", context->peer()},
                {"duration_s", std::to_string(secs.count())}};
            fields.insert(fields.end(), extra.begin(), extra.end());
            nixgrpc::logLine(nixgrpc::LogLevel::info, fields);
        }
    };

    // identify + authorize + count. Cheap RPCs log at debug here, expensive ones call done().
    auto begin(grpc::ServerContext & context, std::string_view method, nixgrpc::Role minRole, uint32_t buildMode = 0)
        -> Rpc
    {
        auto caller = auth.identify(context);
        if (auto const status = auth.authorize(caller, method, minRole, buildMode); !status.ok()) {
            throw Denied{status};
        }
        metrics.countRpc(std::string(method), caller.name);
        logDebug({{"event", "rpc_start"}, {"method", std::string(method)}, {"cn", caller.name}, {"peer", context.peer()}});
        return Rpc{.context = &context, .method = method, .caller = std::move(caller)};
    }

    // Writers only: a session pins disk until it expires.
    void holdForSession(const Rpc & rpc, const std::vector<nix::StorePath> & paths)
    {
        if (rpc.caller.role < nixgrpc::Role::write) {
            return;
        }
        auto const & meta = rpc.context->client_metadata();
        if (auto const found = meta.find("x-nix-session"); found != meta.end()) {
            sessions.hold(std::string_view(found->second.data(), found->second.size()), paths);
        }
    }

public:
    void tick()
    {
        sessions.expire();
    }

    NixRemoteService(
        std::string socketPath,
        std::string storeUri,
        std::string workerName,
        nixgrpc::Metrics & metrics,
        nixgrpc::IdleTracker & idle,
        nixgrpc::LogLevel logLevel,
        nixgrpc::Auth & auth,
        nixgrpc::Coordinator & coord,
        std::chrono::seconds sessionTtl)
        : workerName(std::move(workerName))
        , metrics(metrics)
        , idle(idle)
        , logLevel(logLevel)
        , auth(auth)
        , backends{.socketPath = std::move(socketPath)}
        , coord(coord)
        , local(std::move(storeUri))
        , sessions([this] -> nix::ref<nix::Store> { return local.scoped(); }, sessionTtl)
    {
    }

    auto Connect(grpc::ServerContext * context, GrpcStream * stream) -> grpc::Status override
    {
        return guarded([&] -> grpc::Status {
            // The opaque worker protocol cannot be inspected here. Builds sent
            // through it bypass the scheduler, hence trusted only.
            auto const rpc = begin(*context, "Connect", nixgrpc::Role::trusted);

            nix::AutoCloseFD sock;
            try {
                sock = nix::connect(std::filesystem::path{backends.socketPath});
            } catch (nix::Error & err) {
                return {grpc::StatusCode::UNAVAILABLE, err.what()};
            }

            std::atomic<uint64_t> bytesIn{0};
            std::atomic<bool> received{false};
            std::jthread receiver([&] -> void {
                try {
                    bytesIn = nixgrpc::pumpStreamToFd(*stream, sock.get());
                } catch (...) {
                    nix::ignoreExceptionInDestructor();
                }
                received = true;
                ::shutdown(sock.get(), SHUT_WR);
            });

            uint64_t bytesOut = 0;
            try {
                bytesOut = nixgrpc::pumpFdToStream(sock.get(), *stream);
            } catch (...) {
                nix::ignoreExceptionInDestructor();
            }

            // nix-daemon hung up first: the client still waits for a reply, so end the call.
            if (!received) {
                context->TryCancel();
            }
            receiver.join();
            rpc.done({{"bytes_in", std::to_string(bytesIn.load())}, {"bytes_out", std::to_string(bytesOut)}});
            metrics.countTunnelBytes(rpc.caller.name, bytesIn, bytesOut);
            return grpc::Status::OK;
        });
    }

    auto QueryValidPaths(
        grpc::ServerContext * context,
        const nix::remote::QueryValidPathsRequest * request,
        nix::remote::QueryValidPathsReply * reply) -> grpc::Status override
    {
        return guarded([&] -> grpc::Status {
            auto const rpc = begin(*context, "QueryValidPaths", nixgrpc::Role::readOnly);
            nixgrpc::Metrics::Held const held(metrics, "QueryValidPaths");
            auto const localStore = local.shared();
            nix::StorePathSet paths;
            for (const auto & path : request->paths()) {
                paths.insert(nix::StorePath(path));
            }
            // Substituting fills this node's disk, so read-only callers only query.
            auto const substitute = request->substitute() && rpc.caller.role >= nixgrpc::Role::write;
            std::vector<std::string> valid;
            nixgrpc::Metrics::Phase phase(metrics, "QueryValidPaths", "query");
            auto const here = localStore->queryValidPaths(paths, substitute ? nix::Substitute : nix::NoSubstitute);
                holdForSession(rpc, {here.begin(), here.end()});
            for (const auto & path : here) {
                reply->add_paths(std::string(path.to_string()));
                valid.push_back(localStore->printStorePath(path));
                paths.erase(path);
            }
            if (coord.cache.hasRemote()) {
                // Nodes answer as one store: what the cache has, every node can serve,
                for (const auto & path : inCache(paths)) {
                    reply->add_paths(std::string(path.to_string()));
                }
                // and what only we have must become so before the client relies on it.
                phase.next("publish");
                publish(*localStore, valid, [&] -> bool { return context->IsCancelled(); });
            }
            return grpc::Status::OK;
        });
    }

    // An import that waits for a path lock must not stop reading its stream:
    // the unread bytes can fill an HTTP/2 window that other uploads share.
    template<class Source>
    auto importUploads(
        nix::Store & localStore,
        Source & source,
        nix::RepairFlag repair,
        nix::CheckSigsFlag checkSigs,
        const nixgrpc::Cancelled & cancelled,
        std::vector<std::string> & imported) -> nixgrpc::ImportStats
    {
        struct Owned
        {
            std::shared_ptr<const nix::ValidPathInfo> info;
            std::promise<void> promise;
            nixgrpc::SpoolRange nar{};
        };
        nixgrpc::NarSpool spool;
        std::vector<Owned> owned;
        std::map<std::string, std::shared_future<void>> theirs;
        std::set<std::string> seen;
        auto stats = nixgrpc::importPaths(
            localStore, source, [&](const nix::ValidPathInfo & info, nix::Source & nar) -> void {
                auto const name = localStore.printStorePath(info.path);
                // A repeat would wait on its own claim.
                if (!seen.insert(name).second) {
                    nixgrpc::NarSpool::discard(nar, info.narSize);
                    return;
                }
                auto entry = uploads.enter(name);
                if (entry.owner) {
                    owned.push_back({.info = std::make_shared<const nix::ValidPathInfo>(info),
                                     .promise = std::move(entry.promise),
                                     .nar = spool.add(nar, info.narSize)});
                } else {
                    nixgrpc::NarSpool::discard(nar, info.narSize);
                    theirs.emplace(name, std::move(entry.result));
                }
            });
        // The owner's failure is not ours: a replay can succeed.
        auto const await = [&](const std::string & name, const std::shared_future<void> & result) -> void {
            while (result.wait_for(nixgrpc::cancelPoll) != std::future_status::ready) {
                if (cancelled()) {
                    throw nixgrpc::CancelledWait("gave up waiting for a concurrent upload");
                }
            }
            try {
                result.get();
            } catch (const std::future_error &) {
                throw Unavailable("a concurrent upload of '%s' failed", name);
            }
        };
        // Only references are awaited, so two uploads cannot wait on each other.
        for (auto & item : owned) {
            for (const auto & ref : item.info->references) {
                if (auto const other = theirs.find(localStore.printStorePath(ref)); other != theirs.end()) {
                    await(other->first, other->second);
                }
            }
            auto reader = spool.reader(item.nar);
            coord.cache.completeRefs(localStore, *item.info);
            localStore.addToStore(*item.info, reader, repair, checkSigs);
            imported.push_back(localStore.printStorePath(item.info->path));
            item.promise.set_value();
        }
        // Ours to publish as well: the owner may have answered before publishing.
        for (const auto & [name, result] : theirs) {
            await(name, result);
            imported.push_back(name);
        }
        return stats;
    }

    auto AddMultipleToStore(
        grpc::ServerContext * context,
        AddMultipleReader * reader,
        nix::remote::AddMultipleReply * /*reply*/) -> grpc::Status override
    {
        return guarded([&] -> grpc::Status {
            auto const rpc = begin(*context, "AddMultipleToStore", nixgrpc::Role::write);
            auto localStore = local.scoped();

            nix::remote::AddMultipleChunk first;
            if (!reader->Read(&first)) {
                return {grpc::StatusCode::INVALID_ARGUMENT, "empty AddMultipleToStore stream"};
            }
            auto repair = first.repair() ? nix::Repair : nix::NoRepair;
            // The nix-daemon downgrades this to CheckSigs if we are not a
            // trusted user, same as for the tunnelled protocol.
            auto checkSigs = first.check_sigs() ? nix::CheckSigs : nix::NoCheckSigs;
            if (rpc.caller.role == nixgrpc::Role::write) {
                // write may only import signed paths, no matter how trusted
                // the proxy's own uid is.
                repair = nix::NoRepair;
                checkSigs = nix::CheckSigs;
            }

            nixgrpc::ClientStream upload(*reader);
            nixgrpc::ZstdReaderSource<nixgrpc::ClientStream<AddMultipleReader>, nix::remote::AddMultipleChunk> source(
                upload, std::move(*first.mutable_data()));

            nixgrpc::Metrics::Held const held(metrics, "AddMultipleToStore");
            nixgrpc::Metrics::Phase phase(metrics, "AddMultipleToStore", "recv");
            std::vector<std::string> imported;
            auto const cancelled = [&] -> bool { return context->IsCancelled() || stopSignal != 0; };
            auto const stats = importUploads(*localStore, source, repair, checkSigs, cancelled, imported);
            holdForSession(
                rpc,
                imported | std::views::transform([&](const auto & path) -> nix::StorePath {
                    return localStore->parseStorePath(path);
                }) | std::ranges::to<std::vector>());
            phase.next("publish");
            publish(*localStore, imported, cancelled);
            phase.done();
            rpc.done({{"paths", std::to_string(stats.paths)}, {"nar_bytes_in", std::to_string(stats.narBytes)}});
            metrics.countNarBytes("in", rpc.caller.name, stats.narBytes);
            return grpc::Status::OK;
        });
    }

    auto QueryPathInfos(
        grpc::ServerContext * context,
        const nix::remote::QueryPathInfosRequest * request,
        nix::remote::QueryPathInfosReply * reply) -> grpc::Status override
    {
        return guarded([&] -> grpc::Status {
            auto const rpc = begin(*context, "QueryPathInfos", nixgrpc::Role::readOnly);
            auto const localStore = local.shared();
            for (const auto & name : request->paths()) {
                nix::StorePath const path(name);
                std::shared_ptr<const nix::ValidPathInfo> info;
                try {
                    auto const remote = offeredIfRemote(*localStore, path);
                    info = remote ? remote->info.get_ptr() : localStore->queryPathInfo(path).get_ptr();
                } catch (nix::Error & err) {
                    if (nixgrpc::LocalStore::lost(err)) {
                        throw;
                    }
                    // invalid here and not substitutable: omitted from the reply
                    logDebug({{"event", "path_info_miss"}, {"path", name}, {"error", err.what()}});
                    continue;
                }
                nixgrpc::encodePathInfo(*localStore, *info, reply->add_infos());
            }
            return grpc::Status::OK;
        });
    }


    auto QueryMissing(
        grpc::ServerContext * context,
        const nix::remote::QueryMissingRequest * request,
        nix::remote::QueryMissingReply * reply) -> grpc::Status override
    {
        return guarded([&] -> grpc::Status {
            auto const rpc = begin(*context, "QueryMissing", nixgrpc::Role::readOnly);
            auto const localStore = local.shared();
            auto const missing = localStore->queryMissing(parseTargets(*localStore, request->targets()));
            for (const auto & path : missing.willBuild) {
                reply->add_will_build(std::string(path.to_string()));
            }
            for (const auto & path : missing.willSubstitute) {
                reply->add_will_substitute(std::string(path.to_string()));
            }
            for (const auto & path : missing.unknown) {
                reply->add_unknown(std::string(path.to_string()));
            }
            reply->set_download_size(missing.downloadSize);
            reply->set_nar_size(missing.narSize);
            return grpc::Status::OK;
        });
    }

    auto StoreInfo(
        grpc::ServerContext * context,
        const nix::remote::StoreInfoRequest * /*request*/,
        nix::remote::StoreInfoReply * reply) -> grpc::Status override
    {
        return guarded([&] -> grpc::Status {
            auto const rpc = begin(*context, "StoreInfo", nixgrpc::Role::readOnly);
            // build-remote sends BuildDerivation and unsigned inputs only to stores that trust it.
            reply->set_trusted(rpc.caller.role == nixgrpc::Role::trusted);
            return grpc::Status::OK;
        });
    }

    // Finds the log like LocalFSStore::getBuildLogExact, but streams it
    // instead of loading it whole: a small .bz2 can expand to gigabytes.
    auto GetBuildLog(
        grpc::ServerContext * context,
        const nix::remote::GetBuildLogRequest * request,
        BuildLogWriter * writer) -> grpc::Status override
    {
        return guarded([&] -> grpc::Status {
            auto const rpc = begin(*context, "GetBuildLog", nixgrpc::Role::readOnly);
            std::optional<nix::StorePath> drvPath;
            try {
                drvPath.emplace(request->drv_path());
            } catch (nix::BadStorePath & err) {
                return {grpc::StatusCode::INVALID_ARGUMENT, err.what()};
            }
            auto const localStore = local.shared();
            auto * const fsStore = dynamic_cast<nix::LocalFSStore *>(&*localStore);
            if (fsStore == nullptr) {
                return {grpc::StatusCode::UNIMPLEMENTED, "the store behind this daemon keeps no build logs"};
            }
            auto const base = std::string(drvPath->to_string());
            for (auto const & rel : {nix::LocalFSStore::drvsLogDir / base.substr(0, 2) / base.substr(2),
                                     nix::LocalFSStore::drvsLogDir / base}) {
                auto const plain = fsStore->config.logDir.get() / rel;
                auto bz2 = plain;
                bz2 += ".bz2";
                bool const compressed = !nix::pathExists(plain);
                auto const & path = compressed ? bz2 : plain;
                // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg,bugprone-signed-bitwise,misc-include-cleaner): C API takes int flags, and its header differs per platform.
                auto const file = nix::AutoCloseFD{::open(path.c_str(), O_RDONLY | O_CLOEXEC)};
                if (!file) {
                    auto const err = errno;
                    if (compressed && err == ENOENT) {
                        continue;
                    }
                    return {grpc::StatusCode::INTERNAL, "cannot open " + path.string() + ": " + std::system_category().message(err)};
                }
                try {
                    nixgrpc::ZstdWriterSink<BuildLogWriter, nix::remote::GetBuildLogChunk> sink(*writer);
                    if (!compressed) {
                        nix::FdSource(file.get()).drainInto(sink);
                    } else if (!bunzip2(file.get(), sink)) {
                        // Part of the log may be sent already, so no fallback to the next file.
                        return {grpc::StatusCode::DATA_LOSS, bz2.string() + " does not decompress"};
                    }
                    sink.finish();
                } catch (nixgrpc::StreamClosed &) {
                    return {grpc::StatusCode::CANCELLED, "the client went away"};
                }
                rpc.done({{"drv", request->drv_path()}});
                return grpc::Status::OK;
            }
            return {grpc::StatusCode::NOT_FOUND, "no build log of " + request->drv_path()};
        });
    }

    // Reads into `buf`, retrying on EINTR. 0 at end of file.
    static auto readSome(int logFd, std::span<char> buf) -> size_t
    {
        for (;;) {
            auto const got = ::read(logFd, buf.data(), buf.size());
            if (got >= 0) {
                return static_cast<size_t>(got);
            }
            if (errno != EINTR) {
                // Not a SysError, see GetBuildLog.
                throw nix::Error("reading build log: %s", std::system_category().message(errno));
            }
        }
    }

    // Decompresses the concatenated bzip2 streams in `logFd` into `out`.
    // Returns false on corrupt data. Like libarchive in nix, an empty file is
    // an empty log and trailing garbage is ignored.
    static auto bunzip2(int logFd, nix::Sink & out) -> bool
    {
        static constexpr size_t bufSize = 64 << 10;
        static constexpr unsigned bidBytes = 14; // libarchive's bzip2 bid
        std::vector<char> input(bufSize);
        std::vector<char> output(bufSize);
        bz_stream strm{};
        std::unique_ptr<bz_stream, decltype(&BZ2_bzDecompressEnd)> decoder(nullptr, &BZ2_bzDecompressEnd);
        bool ended = false;
        auto const trailingGarbage = [&] -> bool {
            return ended && strm.total_in_hi32 == 0 && strm.total_in_lo32 < bidBytes;
        };
        for (;;) {
            if (strm.avail_in == 0) {
                auto const got = readSome(logFd, input);
                if (got == 0) {
                    return !decoder || trailingGarbage();
                }
                strm.next_in = input.data();
                strm.avail_in = static_cast<unsigned>(got);
            }
            if (!decoder) {
                if (auto const ret = BZ2_bzDecompressInit(&strm, 0, 0); ret != BZ_OK) {
                    throw nix::Error("BZ2_bzDecompressInit failed: %d", ret);
                }
                decoder.reset(&strm);
            }
            strm.next_out = output.data();
            strm.avail_out = static_cast<unsigned>(output.size());
            auto const ret = BZ2_bzDecompress(&strm);
            if (ret == BZ_DATA_ERROR || ret == BZ_DATA_ERROR_MAGIC) {
                return trailingGarbage();
            }
            if (ret != BZ_OK && ret != BZ_STREAM_END) {
                throw nix::Error("BZ2_bzDecompress failed: %d", ret);
            }
            out({output.data(), output.size() - strm.avail_out});
            if (ret == BZ_STREAM_END) {
                decoder.reset();
                ended = true;
            }
        }
    }

    // Which of `paths` the farm's cache holds. A path that another
    // substituter offers is left out: a node may distrust its signature or
    // its NAR may be gone, and the client would build nothing for it.
    auto inCache(const nix::StorePathSet & paths) -> std::vector<nix::StorePath>
    {
        auto const key = [](const nix::StorePath & path) -> std::string {
            return std::string(path.hashPart()) + ".narinfo";
        };
        std::vector<std::string> keys;
        keys.reserve(paths.size());
        for (const auto & path : paths) {
            keys.push_back(key(path));
        }
        std::unordered_set<std::string> held;
        try {
            held = coord.cache.holds(keys);
        } catch (std::exception & err) {
            // The scheduler does the same: without an answer the path is built.
            nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", "present_failed"}, {"error", err.what()}});
        }
        std::vector<nix::StorePath> found;
        for (const auto & path : paths) {
            if (held.contains(key(path))) {
                found.push_back(path);
            }
        }
        return found;
    }

    // Outputs built on another node live only in the cache. Clients read them back through us.
    auto offeredIfRemote(nix::Store & store, const nix::StorePath & path) const -> std::optional<nixgrpc::Cache::Offered>
    {
        if (!coord.cache.hasRemote() || store.isValidPath(path)) {
            return std::nullopt;
        }
        return coord.cache.offered(store, path);
    }

    static auto parseTargets(nix::Store & store, const auto & strings) -> std::vector<nix::DerivedPath>
    {
        std::vector<nix::DerivedPath> targets;
        targets.reserve(static_cast<size_t>(strings.size()));
        for (const auto & target : strings) {
            targets.push_back(nix::DerivedPath::parse(store, target));
        }
        return targets;
    }

    // nix found no substitute for `path` (its error `err` says so), and the
    // cache lost it (Cache::lost). nix's error reads the same whether no
    // substituter had the path, its NAR was gone or the NAR download failed,
    // so the cache is asked. An error from a cache that did not answer, or
    // from our nix-daemon, is not this, nor is a path niks3 does not list.
    [[nodiscard]] auto cacheLost(const nix::StorePath & path, const nix::Error & err) -> bool
    {
        auto const what = std::string_view(err.what());
        if (!what.contains("there is no substituter that can build it")
            && !what.contains("does not exist and cannot be created")) {
            return false;
        }
        try {
            return coord.cache.lost(path.hashPart());
        } catch (std::exception & lookup) {
            nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", "cache_lookup_failed"}, {"error", lookup.what()}});
            return false;
        }
    }

    // Inputs may have been uploaded to, or built on, another worker. On
    // failure, `missing` names the input if the cache lost it, or if this
    // node has no cache that can tell (Cache::tellsLost).
    auto gatherInputs(
        nix::Store & localStore,
        const nix::BasicDerivation & drv,
        nix::Store & roots,
        nixgrpc::Metrics::Inputs & counted,
        std::string & missing) -> grpc::Status
    {
        std::optional<nix::StorePath> fetching;
        try {
            const auto & inputs = nixcompat::drvInputs(drv);
            counted.wanted = inputs.size();
            auto const local = localStore.queryValidPaths(inputs);
            counted.fetched = inputs.size() - local.size();
            auto const before = std::chrono::steady_clock::now();
            for (const auto & input : inputs) {
                roots.addTempRoot(input);
                if (local.contains(input)) {
                    continue;
                }
                fetching = input;
                nixcompat::ensurePath(localStore, input);
                fetching.reset();
                counted.bytes += localStore.queryPathInfo(input)->narSize;
            }
            counted.seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - before).count();
            metrics.inputs(counted);
        } catch (nix::Error & err) {
            metrics.event("input_not_substitutable");
            // No worker can get an input the cache lost: named, the client
            // builds it. Past a cache or nix-daemon that failed, another
            // worker may: unnamed, the client asks the scheduler for one, up
            // to its reschedule-retries. Without a cache that can tell, any
            // input not got is named: else one the GC took after the client
            // planned is never built.
            bool const lost = fetching && cacheLost(*fetching, err);
            if (lost) {
                metrics.event("input_lost");
            }
            if (fetching && (lost || !coord.cache.tellsLost())) {
                missing = localStore.printStorePath(*fetching);
            }
            return {grpc::StatusCode::FAILED_PRECONDITION, workerName + ": input not substitutable: " + err.what()};
        }
        return grpc::Status::OK;
    }

    static auto missingFeature(nix::Store & store, const nix::BasicDerivation & drv) -> std::optional<std::string>
    {
        for (const auto & feature : nixcompat::requiredSystemFeatures(store, drv)) {
            if (!nix::settings.systemFeatures.get().contains(feature)) {
                return feature;
            }
        }
        return std::nullopt;
    }

    static auto staticOutputs(nix::Store & store, const nix::BasicDerivation & drv)
        -> std::map<std::string, nix::StorePath>
    {
        std::map<std::string, nix::StorePath> res;
        for (const auto & [name, output] : drv.outputs) {
            if (auto path = output.path(store, drv.name, name)) {
                res.emplace(name, *path);
            }
        }
        return res;
    }

    // Who a build runs for. It does not have to be an RPC.
    struct Caller
    {
        std::function<bool()> gone; // it no longer waits for the result
        nixgrpc::BuildEventSink log;
        bool cacheLost = false;   // it builds again because the cache lost the NAR
        bool keeps = false;       // it cancels at the scheduler: `gone` alone does not end the build
        std::string missingInput; // out: the input that could not be fetched
    };

    // Second caller for a drv that already builds here: wait for its result.
    static auto attach(const Caller & caller, nixgrpc::Expected::Shared & shared) -> std::optional<std::string>
    {
        const auto & log = caller.log;
        log({.text = "attached to the build already running on this worker"});
        shared.attached++;
        auto const completed = nixgrpc::followSpill(
            shared.spill, shared.mutex, shared.cv, shared.finished, nixgrpc::cancelPoll,
            [&] -> bool { return caller.gone() || stopSignal >= nixgrpc::kCancelBuilds; },
            [&](nixgrpc::SpillKind kind, std::string_view text) -> void {
                log({.kind = static_cast<nixgrpc::BuildEvent::Kind>(kind), .text = std::string(text)});
            });
        shared.attached--;
        if (!completed) {
            return std::nullopt;
        }
        // Set before `finished`, and never written again.
        return shared.resultWire;
    }

    auto attached(
        const Caller & caller,
        nixgrpc::Expected::Shared & shared,
        const std::array<uint64_t, 3> & settings,
        nix::remote::BuildDerivationDone & done) -> grpc::Status
    {
        metrics.event("attached");
        auto wire = attach(caller, shared);
        if (shared.revoked) {
            return {grpc::StatusCode::ABORTED, "superseded, another worker was already building this"};
        }
        if (!wire) {
            throw nixgrpc::CancelledWait("gave up waiting for the running build");
        }
        if (wire->empty()) {
            return {grpc::StatusCode::UNAVAILABLE, "the build this call attached to did not finish, retry"};
        }
        // Its result (a timeout, or no check) is not ours. Retrying after it finished builds anew.
        if (shared.settings != settings) {
            return {grpc::StatusCode::UNAVAILABLE, "the build this call attached to ran with other mode or limits, retry"};
        }
        if (!done.ParseFromString(*wire)) {
            return {grpc::StatusCode::INTERNAL, "corrupt shared result"};
        }
        return grpc::Status::OK;
    }

    // Sends the owner's log from its own thread, so a slow client can't
    // block the relay.
    class OwnerRelay
    {
    public:
        OwnerRelay(const Caller & caller, nixgrpc::Expected::Shared & shared)
            : shared_(shared)
            , thread_([&caller, &shared, &log = caller.log] -> void {
                (void) nixgrpc::followSpill(
                    shared.spill, shared.mutex, shared.cv, shared.finished, nixgrpc::cancelPoll,
                    [&] -> bool { return caller.gone() || stopSignal >= nixgrpc::kCancelBuilds; },
                    [&](nixgrpc::SpillKind kind, std::string_view text) -> void {
                        log({.kind = static_cast<nixgrpc::BuildEvent::Kind>(kind), .text = std::string(text)});
                    });
            })
        {
        }

        OwnerRelay(const OwnerRelay &) = delete;
        OwnerRelay(OwnerRelay &&) = delete;
        auto operator=(const OwnerRelay &) -> OwnerRelay & = delete;
        auto operator=(OwnerRelay &&) -> OwnerRelay & = delete;

        // Builder::finished already did this unless the Expect was gone.
        ~OwnerRelay()
        {
            {
                const std::scoped_lock lock(shared_.mutex);
                shared_.finished = true;
                shared_.cv.notify_all();
            }
            thread_.join();
        }

    private:
        nixgrpc::Expected::Shared & shared_;
        std::jthread thread_;
    };

    // gRPC errors mean "ask the scheduler again", build outcomes travel as BuildResult.
    auto build(
        Caller & caller,
        nix::Store & localStore,
        const nix::StorePath & drvPath,
        const nix::BasicDerivation & drv,
        uint64_t assignId,
        nix::BuildMode mode,
        nixgrpc::Backends::Limits limits,
        nixgrpc::Metrics::Inputs & inputs,
        nix::remote::BuildDerivationDone & done) -> grpc::Status
    {
        if (!coord.builder) {
            return {grpc::StatusCode::FAILED_PRECONDITION, "not a builder"};
        }
        auto & builder = *coord.builder;
        auto const outPaths = staticOutputs(localStore, drv);
        if (outPaths.size() != drv.outputs.size()) {
            return {grpc::StatusCode::UNIMPLEMENTED, "builds need statically known output paths"};
        }
        if (auto feature = missingFeature(localStore, drv)) {
            return {grpc::StatusCode::FAILED_PRECONDITION, "lacks system feature '" + *feature + "'"};
        }
        auto const drvName = std::string(drvPath.to_string());
        // The client is here: the lease holds through its upload. NOT_FOUND
        // makes it upload the closure and retry, so admit comes after.
        // A client that names no assignment may be ahead of its Expect.
        if (!builder.claim(drvName, assignId) && assignId != 0) {
            metrics.event("unexpected_build");
            return {grpc::StatusCode::FAILED_PRECONDITION, "not scheduled here: " + drvName};
        }
        if (!localStore.isValidPath(drvPath)) {
            try {
                nixcompat::ensurePath(localStore, drvPath);
            } catch (nix::Error &) {
                return {grpc::StatusCode::NOT_FOUND, "missing: " + localStore.printStorePath(drvPath)};
            }
        }
        auto adm = builder.admit(drvName, caller.keeps);
        if (!adm) {
            metrics.event("unexpected_build");
            return {grpc::StatusCode::FAILED_PRECONDITION, "not scheduled here: " + drvName};
        }
        std::array<uint64_t, 3> const settings{static_cast<uint64_t>(mode), limits.buildTimeout, limits.maxSilentTime};
        if (adm->attach) {
            return attached(caller, *adm->shared, settings, done);
        }

        // From here on we own the Expect and must report Done exactly once.
        adm->shared->settings = settings;
        auto outcome = nix::remote::Done::FAILED;
        auto reason = nix::remote::Done::REASON_UNSPECIFIED;
        std::vector<std::pair<std::string, uint64_t>> outputs;
        std::string wire;
        auto const report = [&] -> void { builder.finished(drvName, outcome, outputs, wire, reason); };
        auto const tee = [&](const nixgrpc::BuildEvent & event) -> void {
            adm->shared->logged(static_cast<nixgrpc::SpillKind>(event.kind), event.text);
        };
        OwnerRelay const relay(caller, *adm->shared);
        try {
            auto status =
                buildExpected(
                    caller, *adm->shared, localStore, drvPath, drv, mode, limits, tee, inputs, outPaths, done, outcome,
                    outputs);
            // No result to share unless the build produced one: attachers of a
            // failed owner must retry, not return an empty Done as success.
            if (status.ok()) {
                wire = done.SerializeAsString();
            } else if (auto const why = giveBackReason(status)) {
                outcome = nix::remote::Done::GIVEN_BACK;
                reason = *why;
            } else {
                outcome = nix::remote::Done::FAILED;
            }
            report();
            return status;
        } catch (nixgrpc::CancelledWait &) {
            outcome = nix::remote::Done::CANCELLED;
            report();
            if (adm->shared->revoked) {
                metrics.event("revoked");
                return {grpc::StatusCode::ABORTED, "superseded, another worker was already building this"};
            }
            throw;
        } catch (...) {
            report();
            throw;
        }
    }

    // A failure of this worker, not of the build: another one may do better.
    static auto giveBackReason(const grpc::Status & status) -> std::optional<nix::remote::Done::Reason>
    {
        switch (status.error_code()) {
        case grpc::StatusCode::FAILED_PRECONDITION:
            return nix::remote::Done::INPUT_UNAVAILABLE;
        case grpc::StatusCode::UNAVAILABLE:
            return nix::remote::Done::TRANSIENT_FAILURE;
        default:
            return std::nullopt;
        }
    }

    auto buildExpected(
        Caller & caller,
        nixgrpc::Expected::Shared & shared,
        nix::Store & localStore,
        const nix::StorePath & drvPath,
        const nix::BasicDerivation & drv,
        nix::BuildMode mode,
        nixgrpc::Backends::Limits limits,
        const nixgrpc::BuildEventSink & log,
        nixgrpc::Metrics::Inputs & inputs,
        const std::map<std::string, nix::StorePath> & outPaths,
        nix::remote::BuildDerivationDone & done,
        nix::remote::Done::Outcome & outcome,
        std::vector<std::pair<std::string, uint64_t>> & outputs) -> grpc::Status
    {
        auto const cancelled = [&] -> bool {
            return shared.uncalled(caller.gone()) || shared.revoked || stopSignal >= nixgrpc::kCancelBuilds;
        };
        nixgrpc::Metrics::Phase phase(metrics, "BuildDerivation", "substitute");
        // Roots inputs and outputs until publish is done.
        auto const roots = local.scoped();
        std::string missing;
        if (auto status = gatherInputs(localStore, drv, *roots, inputs, missing); !status.ok()) {
            caller.missingInput = std::move(missing);
            return status;
        }
        for (const auto & [name, path] : outPaths) {
            roots->addTempRoot(path);
        }
        nix::BuildResult res;
        log({.text = workerName + ": building " + std::string(drvPath.to_string())});
        try {
            phase.next("build");
            nixgrpc::Metrics::Held const building(metrics, "build_slot");
            res = backends.storedBuild(cancelled, localStore, drvPath, mode, limits, log);
            phase.done();
        } catch (nix::Error &) {
            if (cancelled()) {
                throw nixgrpc::CancelledWait("build interrupted");
            }
            throw;
        }
        if (!nixcompat::succeeded(res) && cancelled()) {
            // nix-daemon killed the builder when we hung up and still got its
            // "failed: signal 9" result out before the socket closed.
            throw nixgrpc::CancelledWait("build interrupted");
        }
        metrics.event(nixcompat::succeeded(res) ? "built" : "build_failed");
        if (auto const status = nixcompat::failureStatus(res)) {
            metrics.buildFailure(nixcompat::failureStatusName(*status));
            coord.cache.publishLog(localStore.printStorePath(drvPath));
        }
        if (nixcompat::succeeded(res)) {
            std::vector<std::string> built;
            built.reserve(outPaths.size());
            for (const auto & [name, path] : outPaths) {
                built.push_back(localStore.printStorePath(path));
            }
            phase.next("publish");
            // The build is paid for: publish it also when the client left or the
            // scheduler moved on. The cache keeps one of two builds of a path.
            auto const stopping = [] -> bool { return stopSignal >= nixgrpc::kCancelBuilds; };
            // Verify: the client rebuilt this because the cache lost its NAR.
            if (auto const why = publishOutputs(localStore, built, stopping, caller.cacheLost, outputs)) {
                res = nixcompat::failed(nixcompat::FailureStatus::MiscFailure, *why);
            } else {
                outcome = nix::remote::Done::BUILT;
            }
            phase.done();
        } else if (nixcompat::failureStatus(res) == nixcompat::FailureStatus::TransientFailure && nixcompat::isSandboxed(drv)) {
            // ENOSPC and the like: not the build's fault, let the scheduler place it again.
            // Nix reports every failed fixed-output build as transient too, which is the build's result.
            return {grpc::StatusCode::UNAVAILABLE, nixcompat::buildFailureMsg(res).value_or("transient failure")};
        }
        nixgrpc::encodeResult(localStore, res, &done);
        return grpc::Status::OK;
    }

    auto BuildDerivation(
        grpc::ServerContext * context,
        const nix::remote::BuildDerivationRequest * request,
        BuildWriter * writer) -> grpc::Status override
    {
        auto status = guarded([&] -> grpc::Status {
            auto const rpc = begin(*context, "BuildDerivation", nixgrpc::Role::write, request->build_mode());
            // The whole call, attachers too: the drain waits for it.
            nixgrpc::Metrics::Held const inflight(metrics, "BuildDerivation");
            if (request->protocol() != nixcompat::kBuildProtocolWire
                || request->build_mode() > static_cast<uint32_t>(nix::bmCheck)) {
                return {grpc::StatusCode::INVALID_ARGUMENT, "unsupported build protocol or mode"};
            }
            // No drain check: the scheduler stops sending new work, and what it already sent runs.
            auto const localStore = local.shared();
            auto const sendLogLine = [&](nixgrpc::BuildEvent event) -> void {
                writer->Write(nixgrpc::toChunk<nix::remote::BuildDerivationChunk>(std::move(event)));
            };

            nix::StorePath const drvPath(request->drv_path());
            nix::StringSource drvSource(request->drv());
            nix::BasicDerivation drv;
            nixcompat::readDrv(drvSource, *localStore, drv, nix::Derivation::nameFromPath(drvPath));
            auto const mode = static_cast<nix::BuildMode>(request->build_mode());
            nixgrpc::Backends::Limits const limits{
                .buildTimeout = request->build_timeout(), .maxSilentTime = request->max_silent_time()};

            std::vector<nix::StorePath> held{drvPath};
            std::ranges::copy(nixcompat::drvInputs(drv), std::back_inserter(held));
            for (auto & [name, path] : staticOutputs(*localStore, drv)) {
                held.push_back(std::move(path));
            }
            holdForSession(rpc, held);

            nix::remote::BuildDerivationChunk chunk;
            nixgrpc::Metrics::Inputs inputs;
            Caller caller{
                .gone = [context] -> bool { return context->IsCancelled(); },
                .log = sendLogLine,
                .cacheLost = context->client_metadata().contains("x-nix-cache-lost"),
                .keeps = request->cancels_at_scheduler(),
            };
            if (auto const status =
                    build(caller, *localStore, drvPath, drv, request->assign_id(), mode, limits, inputs, *chunk.mutable_done());
                !status.ok()) {
                if (!caller.missingInput.empty()) {
                    context->AddTrailingMetadata("x-nix-missing-input", caller.missingInput);
                }
                return {status.error_code(), workerName + ": " + status.error_message()};
            }
            writer->Write(chunk);
            rpc.done(
                {{"drv", std::string(drvPath.to_string())},
                 {"assign_id", std::to_string(request->assign_id())},
                 {"outputs", std::to_string(chunk.done().outputs_size())},
                 {"inputs", std::to_string(inputs.wanted)},
                 {"inputs_fetched", std::to_string(inputs.fetched)},
                 {"input_bytes", std::to_string(inputs.bytes)},
                 {"input_s", std::to_string(static_cast<int>(inputs.seconds))}});
            return grpc::Status::OK;
        });
        // So the client tells this answer from a stream that broke under the
        // call, whatever its message quotes (nixgrpc::buildGoesOn).
        nixgrpc::markAnswered(*context);
        return status;
    }

    auto FetchNars(
        grpc::ServerContext * context,
        const nix::remote::FetchNarsRequest * request,
        NarFrameWriter * writer) -> grpc::Status override
    {
        return guarded([&] -> grpc::Status {
            auto const rpc = begin(*context, "FetchNars", nixgrpc::Role::readOnly);
            nixgrpc::Metrics::Held const held(metrics, "FetchNars"); // the drain waits for it
            auto const localStore = local.scoped();

            class TaggingWriter
            {
                NarFrameWriter * writer;
                uint32_t pathIndex = 0;

            public:
                explicit TaggingWriter(NarFrameWriter * writer)
                    : writer(writer)
                {
                }

                void setPathIndex(uint32_t index)
                {
                    pathIndex = index;
                }

                auto Write(nix::remote::NarFrame & frame) -> bool
                {
                    frame.set_path_index(pathIndex);
                    return writer->Write(frame);
                }
            };

            TaggingWriter tagged(writer);
            nixgrpc::ZstdWriterSink<TaggingWriter, nix::remote::NarFrame> sink(tagged);

            uint64_t narBytes = 0;
            nix::LambdaSink counting([&](std::string_view data) -> void {
                sink(data);
                narBytes += data.size();
            });

            for (int idx = 0; idx < request->paths_size(); ++idx) {
                tagged.setPathIndex(static_cast<uint32_t>(idx));
                nix::StorePath const path(request->paths(idx));
                auto const remote = offeredIfRemote(*localStore, path);
                (remote ? *remote->store : *localStore).narFromPath(path, counting);
                sink.flush();
                nix::remote::NarFrame eofFrame;
                eofFrame.set_path_index(static_cast<uint32_t>(idx));
                eofFrame.set_eof(true);
                if (!writer->Write(eofFrame)) {
                    throw nix::Error("gRPC stream closed by peer");
                }
            }
            rpc.done({{"paths", std::to_string(request->paths_size())}, {"nar_bytes_out", std::to_string(narBytes)}});
            metrics.countNarBytes("out", rpc.caller.name, narBytes);
            return grpc::Status::OK;
        });
    }
};

} // namespace

namespace {
// Claimed leases count too: their clients may still be uploading.
auto drained(nixgrpc::Coordinator & coord, nixgrpc::Metrics & metrics) -> bool
{
    return (!coord.builder || coord.builder->holding() == 0)
           && metrics.inflightNow("BuildDerivation") + metrics.inflightNow("FetchNars") == 0;
}

using nixgrpc::logLine;
using nixgrpc::LogLevel;
namespace takeover = nixgrpc::takeover;

// The main process of a socket-activated node that is its own scheduler's
// only builder: a successor may take the node over, see takeover.hh.
struct Succession
{
    Succession(nixgrpc::Acceptor & accepting, nixgrpc::Builder & building)
        : acceptor(&accepting)
        , builder(&building)
    {
    }

    nixgrpc::Acceptor * acceptor;
    nixgrpc::Builder * builder;
    // Lives as long as this process: the successor waits for it to close.
    takeover::Offer offer;
    // A successor starts: no builds are assigned, nothing is accepted.
    bool paused = false;
};

// This process's place in the succession of generations of such a node.
struct Generation
{
    std::vector<int> listenFds;
    std::optional<nixgrpc::Acceptor> acceptor;
    std::optional<Succession> succession;
    // We take over from it.
    std::optional<takeover::Predecessor> predecessor;
    // The older generations, which may still be draining: our predecessor
    // and those it passed on.
    std::vector<takeover::Link> older;
    // Shutdown() since the takeover: GOAWAY, then it waits for the calls.
    std::thread goaway;
    // A successor took the node over: drain like after a SIGTERM.
    bool handedOver = false;

    // Whether an older generation lives.
    auto olderAlive() -> bool
    {
        std::erase_if(older, [](takeover::Link & link) -> bool {
            if (link.alive()) {
                return false;
            }
            logLine(LogLevel::info, {{"event", "predecessor_exited"}, {"pid", std::to_string(link.pid())}});
            return true;
        });
        return !older.empty();
    }

    // While an older generation lives the main process may not end: systemd
    // would take that for the unit's end and kill that generation's builds
    // (KillMode=mixed). Nor may one that handed over to a successor that
    // does not watch them (one that predates links).
    auto mustOutliveOlder() -> bool
    {
        // Handed over, it keeps the offer it accepted on.
        auto const * handedTo = handedOver && succession ? &succession->offer : nullptr;
        return takeover::mustOutliveOlder(handedTo) && olderAlive();
    }

    // The links a successor gets with the unit: those that still live.
    auto olderFds() -> std::vector<int>
    {
        olderAlive();
        std::vector<int> fds;
        fds.reserve(older.size());
        for (auto const & link : older) {
            fds.push_back(link.fd());
        }
        return fds;
    }

    // A successor is starting.
    [[nodiscard]] auto paused() const -> bool
    {
        return succession && succession->paused;
    }
};

// The listening sockets, from systemd or from the predecessor we take over
// from. In that case systemd's reload waits for the parent, and the child,
// which returns, becomes the daemon.
auto inherit(Generation & gen, const nixgrpc::Options & options) -> std::optional<takeover::Detached>
{
    if (!options.takeOverFrom) {
        gen.listenFds = nixgrpc::systemdListenFds();
        return std::nullopt;
    }
    std::optional<takeover::Detached> detached;
    gen.predecessor = takeover::takeOverOrDrain(*options.takeOverFrom, detached.emplace());
    if (!gen.predecessor) {
        // A main process from before takeovers: the reload drains it, as it
        // did then, and systemd starts this generation from the socket.
        auto const said = "nix-grpc-daemon: process " + std::to_string(*options.takeOverFrom)
                          + " offers no takeover, sent it SIGTERM to drain instead\n";
        static_cast<void>(std::fputs(said.c_str(), stderr));
        std::_Exit(0);
    }
    auto const & pred = *gen.predecessor;
    takeover::applyNotifyEnv(pred.env());
    gen.listenFds = pred.fds();
    logLine(LogLevel::info, {{"event", "taking_over"}, {"pid", std::to_string(pred.pid())}});
    return detached;
}

// From now on a successor may take over, on a node that hands over.
void offerTakeover(Generation & gen, nixgrpc::Coordinator & coord, const nixgrpc::Options & options)
{
    if (!gen.acceptor || !coord.builder || !options.handsOver()) {
        return;
    }
    try {
        gen.succession.emplace(*gen.acceptor, *coord.builder);
    } catch (std::exception & err) {
        logLine(LogLevel::info, {{"event", "takeover_unavailable"}, {"error", err.what()}});
    }
}

// We serve: once the predecessor has made us the main process, let the reload
// return.
void becomeMain(takeover::Detached & detached, takeover::Predecessor & pred, std::vector<takeover::Link> & older)
{
    try {
        // From here on we may become the main process, and outlive the
        // reload. Not if systemd gave up on it.
        detached.ensureReloadWaits();
        older = pred.ready();
    } catch (std::exception & err) {
        // The predecessor serves on. Leave at once, with the connections
        // we took: Server's destructor would wait for their calls.
        logLine(LogLevel::info, {{"event", "takeover_failed"}, {"error", err.what()}});
        std::_Exit(1);
    }
    detached.report();
    logLine(LogLevel::info, {{"event", "took_over"}, {"pid", std::to_string(pred.pid())}});
}

// Serving. A successor is not the main process yet, whose messages alone
// systemd reads, and the unit runs already: it becomes the main one instead.
void announceReady(std::optional<takeover::Detached> & detached, Generation & gen)
{
    if (!detached) {
        nixgrpc::sdNotify("READY=1");
    } else if (gen.predecessor) {
        becomeMain(*detached, *gen.predecessor, gen.older);
    }
}

// A successor asked to take over and did not: serve on.
void resume(Succession & next, nixgrpc::Metrics & metrics)
{
    next.offer.reject();
    try {
        metrics.serve(true);
    } catch (std::exception & err) {
        logLine(LogLevel::info, {{"event", "metrics_unavailable"}, {"error", err.what()}});
    }
    next.acceptor->start();
    next.paused = false;
    // A stop that came meanwhile keeps the builder out for good.
    if (stopSignal == 0) {
        next.builder->setUnavailable(nixgrpc::Builder::Unavailable::stopping, false);
    }
}

// One step of a successor taking the node over, waiting up to `tick` for it.
void takeOverStep(
    Generation & gen,
    Succession & next,
    grpc::Server & server,
    nixgrpc::Coordinator & coord,
    nixgrpc::Metrics & metrics,
    std::chrono::milliseconds tick)
{
    // The successor waits 30 s for its answer.
    static constexpr std::chrono::seconds barrierTimeout{10};
    using Event = takeover::Offer::Event;
    auto & offer = next.offer;
    auto event = Event::none;
    try {
        event = offer.wait(tick);
    } catch (std::exception & err) {
        // Whoever knocked, this process serves on.
        logLine(LogLevel::info, {{"event", "takeover_failed"}, {"error", err.what()}});
        event = next.paused ? Event::gone : Event::none;
        if (!next.paused) {
            offer.reject();
        }
    }
    auto const peer = std::to_string(offer.peer());
    switch (event) {
    case Event::none:
        return;
    case Event::requested:
        try {
            // No builds get assigned here any more, and new connections wait
            // in the backlog for the successor, whose scheduler assigns them.
            next.paused = true;
            next.builder->setUnavailable(nixgrpc::Builder::Unavailable::stopping, true);
            next.acceptor->stop();
            // Frees the port for the successor.
            metrics.serve(false);
            offer.send(gen.listenFds, takeover::notifyEnv());
            logLine(LogLevel::info, {{"event", "takeover_started"}, {"pid", peer}});
        } catch (std::exception & err) {
            logLine(LogLevel::info, {{"event", "takeover_failed"}, {"pid", peer}, {"error", err.what()}});
            resume(next, metrics);
        }
        return;
    case Event::ready:
        // Until systemd has made the successor the main process this one is,
        // and serves on if that fails. Before the successor lets the reload
        // return.
        if (!offer.makeMain(barrierTimeout)) {
            logLine(LogLevel::info, {{"event", "takeover_failed"}, {"pid", peer}});
            resume(next, metrics);
            return;
        }
        // New calls on our connections go to new ones, which the successor
        // accepts. Calls in flight here go on.
        gen.goaway = std::thread([&server] -> void { server.Shutdown(); });
        // Our scheduler's clients reconnect, to the successor's.
        coord.restarting();
        gen.handedOver = true;
        logLine(LogLevel::info, {{"event", "handed_over"}, {"pid", peer}});
        try {
            offer.accept(gen.olderFds());
        } catch (std::exception & err) {
            logLine(LogLevel::info, {{"event", "takeover_unconfirmed"}, {"pid", peer}, {"error", err.what()}});
        }
        return;
    case Event::gone:
        logLine(LogLevel::info, {{"event", "takeover_failed"}, {"pid", peer}});
        resume(next, metrics);
        return;
    }
}

// Waits up to `tick`, meanwhile taking the steps of a successor taking over.
void waitTick(
    Generation & gen,
    grpc::Server & server,
    nixgrpc::Coordinator & coord,
    nixgrpc::Metrics & metrics,
    std::chrono::milliseconds tick)
{
    if (gen.succession && !gen.handedOver && stopSignal != 0) {
        // A stop wins over a successor still starting.
        if (gen.succession->paused) {
            logLine(
                LogLevel::info, {{"event", "takeover_failed"}, {"pid", std::to_string(gen.succession->offer.peer())}});
            resume(*gen.succession, metrics);
        }
        gen.succession.reset();
    }
    if (gen.succession && !gen.handedOver) {
        takeOverStep(gen, *gen.succession, server, coord, metrics, tick);
    } else {
        std::this_thread::sleep_for(tick);
    }
}

// No builds are taken from now on, and the health check says so.
void startDraining(grpc::Server & server, nixgrpc::Coordinator & coord)
{
    nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", "draining"}});
    if (coord.builder) {
        coord.builder->setUnavailable(nixgrpc::Builder::Unavailable::stopping, true);
    }
    server.GetHealthCheckService()->SetServingStatus("", false);
}

// Returns on idle timeout or SIGTERM, or after a takeover. A builder's first
// SIGTERM, or a successor taking over, only stops it taking builds, and this
// returns once those in flight have reported. The supervisor's stop timeout or
// a second signal bounds that.
void serve(
    grpc::Server & server,
    NixRemoteService & service,
    const nixgrpc::Options & options,
    nixgrpc::IdleTracker const & idle,
    nixgrpc::Coordinator & coord,
    nixgrpc::Metrics & metrics,
    Generation & gen)
{
    auto const watchdog = nixgrpc::sdWatchdogInterval();
    auto const tick = std::chrono::duration_cast<std::chrono::milliseconds>(
        watchdog.count() != 0 ? std::min<std::chrono::nanoseconds>(watchdog, std::chrono::seconds(1))
                              : std::chrono::seconds(1));
    bool draining = false;
    for (;;) {
        bool const older = gen.mustOutliveOlder();
        if (stopSignal == 0 && !gen.handedOver) {
            if (options.idleTimeout && idle.idleFor() >= *options.idleTimeout && !older && !gen.paused()) {
                return;
            }
            coord.tick();
            service.tick();
        } else {
            if (!draining) {
                draining = true;
                startDraining(server, coord);
            }
            nixgrpc::drainTick(coord, service);
            if (stopSignal >= nixgrpc::kCancelBuilds || (drained(coord, metrics) && !older)) {
                return;
            }
        }
        if (watchdog.count() != 0) {
            nixgrpc::sdNotify("WATCHDOG=1");
        }
        waitTick(gen, server, coord, metrics, tick);
    }
}

auto exitEvent(bool handedOver) -> const char *
{
    if (handedOver) {
        return "handed_over_exit";
    }
    return stopSignal != 0 ? "signal_exit" : "idle_exit";
}
} // namespace

namespace {

constexpr std::string_view unixPrefix = "unix:";

// Nix saves substituter lookups in the home directory. Our user has none.
// We use systemd's cache directory, or a temporary one if it is not set.
auto lookupCache() -> std::unique_ptr<nix::AutoDelete>
{
    if (nix::getEnv("NIX_CACHE_HOME") || nix::getEnv("XDG_CACHE_HOME")) {
        return nullptr;
    }
    std::unique_ptr<nix::AutoDelete> temporary;
    std::filesystem::path dir;
    if (auto const kept = nix::getEnv("CACHE_DIRECTORY")) {
        dir = std::filesystem::path(kept->substr(0, kept->find(':'))) / "nix";
        std::filesystem::create_directories(dir);
    } else {
        dir = nix::createTempDir(std::filesystem::temp_directory_path(), "nix-grpc-daemon-lookups");
        temporary = std::make_unique<nix::AutoDelete>(dir);
    }
    nix::setEnv("NIX_CACHE_HOME", dir.c_str());
    return temporary;
}

// What the daemon may write, execute, connect to and listen on after startup.
auto sandboxPolicy(const nixgrpc::Options & options, bool listenFdsEmpty) -> nixgrpc::sandbox::Policy
{
    using nixgrpc::sandbox::CanonicalPath;
    namespace fs = std::filesystem;
    nixgrpc::sandbox::Policy policy;
    policy.execPaths.push_back(CanonicalPath::from(options.storeDir));
    policy.writePaths.push_back(CanonicalPath::from(fs::temp_directory_path()));
    if (auto const lookups = nix::getCacheDir(); fs::exists(lookups)) {
        policy.writePaths.push_back(CanonicalPath::from(lookups));
    }
    for (auto const & path : options.sandboxWrite) {
        policy.writePaths.push_back(CanonicalPath::from(path));
    }
    policy.connectSockets.push_back(CanonicalPath::from(options.socketPath));

    // Only what the daemon binds itself: systemd hands over the main listener.
    // An address we cannot read a TCP port from leaves binding unrestricted.
    std::vector<uint16_t> ports;
    for (const std::string_view addr : {std::string_view(options.metricsListen), std::string_view(listenFdsEmpty ? options.listen : "")}) {
        if (addr.empty()) {
            continue;
        }
        if (addr.starts_with(unixPrefix)) {
            policy.listenSockets.push_back(CanonicalPath::from(addr.substr(unixPrefix.size())));
            continue;
        }
        auto const port = nixgrpc::parseInt<uint16_t>(addr.substr(addr.rfind(':') + 1));
        if (!port) {
            policy.listenPorts = nixgrpc::sandbox::AnyPort{};
            return policy;
        }
        ports.push_back(*port);
    }
    policy.listenPorts = std::move(ports);
    return policy;
}

void startTunnels(
    std::optional<nixgrpc::tunnel::Tunnels> & tunnels,
    const nixgrpc::Options & options,
    std::unique_ptr<grpc::experimental::PassiveListener> listener,
    nixgrpc::Builder & builder)
{
    std::vector<nixgrpc::tunnel::Balancer> balancers;
    balancers.reserve(options.tunnels.size());
    for (const auto & spec : options.tunnels) {
        balancers.push_back(nixgrpc::tunnel::parseBalancer(spec));
    }
    tunnels.emplace(nixgrpc::tunnel::Tunnels::Config{
        .balancers = std::move(balancers),
        .tls = {.cert = options.tlsCert, .key = options.tlsKey, .ca = options.clientCA},
        .name = nixgrpc::tunnel::certName(options.tlsCert),
        .instance = options.workerName,
        .system = nix::settings.thisSystem.get(),
        .perSet = options.tunnelCount,
        .adopt = [listener = std::shared_ptr(std::move(listener))](nix::AutoCloseFD sock) -> void {
            if (auto const status = listener->AcceptConnectedFd(sock.get()); !status.ok()) {
                // gRPC may or may not have closed it by now.
                (void) sock.release();
                throw nix::Error("gRPC did not take the tunnel: %s", std::string(status.message()));
            }
            (void) sock.release();
        },
    });
    builder.onAvailability([&tunnels](bool takes) -> void { tunnels->setTakesWork(takes); });
}

} // namespace

auto main(int argc, char ** argv) -> int
try {
    // Pump threads write to a socket whose peer may already be gone; we want
    // EPIPE, not process death.
    // NOLINTBEGIN(misc-include-cleaner): darwin's <signal.h> forwards these.
    struct sigaction act{};
    act.sa_handler = SIG_IGN;
    sigaction(SIGPIPE, &act, nullptr);
    // Polled by the main loop so in-flight RPCs get the shutdown grace.
    act.sa_handler = [](int) -> void { stopSignal = stopSignal + 1; };
    for (int const sig : {SIGTERM, SIGINT}) {
        sigaction(sig, &act, nullptr);
    }
    // NOLINTEND(misc-include-cleaner)

    // Required before nix::openStore() in the native RPC handlers.
    nix::initLibStore();
    auto const lookups = lookupCache();

    const std::span args(argv, static_cast<size_t>(argc));
    auto options = nixgrpc::parseOptions({args.begin(), args.end()});
    Generation gen;
    auto detached = inherit(gen, options);
    auto const & listenFds = gen.listenFds;
    if (options.sandbox) {
        nixgrpc::sandbox::apply(sandboxPolicy(options, listenFds.empty()));
    }
    if (listenFds.empty() && options.idleTimeout) {
        // Nobody would restart us on the next connection.
        throw nix::Error("--idle-timeout requires systemd socket activation");
    }

    nixgrpc::Metrics metrics(options.metricsListen);
    metrics.buildInfo(
        NIX_GRPC_VERSION,
        options.workerName,
        nix::settings.thisSystem.get(),
        nix::concatStringsSep(",", nix::settings.systemFeatures.get()));
    nixgrpc::IdleTracker idle;
    if (options.storeUri.empty()) {
        options.storeUri = "unix://" + options.socketPath;
    }
    std::optional<nixgrpc::oidc::Verifier> oidc;
    if (!options.oidcConfig.empty()) {
        auto cfg = nixgrpc::oidc::loadConfig(options.oidcConfig);
        for (const auto & provider : cfg.providers) {
            nixgrpc::logLine(
                nixgrpc::LogLevel::info,
                {{"event", "oidc_provider"}, {"name", provider.name}, {"issuer", provider.issuer}});
        }
        oidc.emplace(std::move(cfg));
    }
    nixgrpc::Auth auth{.acl = options.acl, .proxies = options.proxies, .oidc = &oidc, .metrics = &metrics};
    // Outlives the builder, which tells it when to leave.
    std::optional<nixgrpc::tunnel::Tunnels> tunnels;
    nixgrpc::Coordinator coord(options, auth, metrics, idle);
    nixgrpc::logLine(
        nixgrpc::LogLevel::info,
        {{"event", "roles"},
         {"builder", coord.builder ? "1" : "0"},
         {"scheduler", coord.scheduler ? "1" : "0"},
         {"scheduler_addr", options.schedulerAddr},
         {"advertise", options.advertise},
         {"niks3", options.niks3.url},
         {"max_jobs", std::to_string(options.maxJobs)}});
    NixRemoteService service(
        options.socketPath,
        options.storeUri,
        options.workerName,
        metrics,
        idle,
        options.logLevel,
        auth,
        coord,
        options.sessionTtl.value_or(nixgrpc::SessionRoots::defaultTtl));

    grpc::EnableDefaultHealthCheckService(true);
    grpc::ServerBuilder builder;
    // Clients stream NARs in 256 KiB chunks and Wants in 4 MiB batches. The
    // quota bounds what peers, authenticated or not, can make us buffer.
    constexpr int maxReceiveBytes = 64 << 20;
    constexpr size_t memoryQuotaBytes = size_t{1} << 30U;
    grpc::ResourceQuota quota("nix-grpc-daemon");
    quota.Resize(memoryQuotaBytes);
    builder.SetResourceQuota(quota);
    builder.SetMaxReceiveMessageSize(maxReceiveBytes);
    builder.SetMaxSendMessageSize(-1);
    // A balancer keeps idle upstream connections alive with pings.
    builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
    // Builds keep streams silent for hours: drop clients that vanished without a FIN.
    builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIME_MS, nixgrpc::kKeepaliveTimeMs);
    builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, nixgrpc::kKeepaliveTimeoutMs);
    builder.AddChannelArgument(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
    constexpr int minPingIntervalMs = 10'000;
    builder.AddChannelArgument(GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS, minPingIntervalMs);
    auto const creds = nixgrpc::makeServerCredentials(options);
    std::shared_ptr<grpc::experimental::ExternalConnectionAcceptor> acceptor;
    if (listenFds.empty()) {
        builder.AddListeningPort(options.listen, creds);
    } else {
        options.listen = "systemd";
        acceptor = builder.experimental().AddExternalConnectionAcceptor(
            grpc::ServerBuilder::experimental_type::ExternalConnectionType::FROM_FD, creds);
    }
    std::unique_ptr<grpc::experimental::PassiveListener> tunnelled;
    if (!options.tunnels.empty()) {
        builder.experimental().AddPassiveListener(creds, tunnelled);
    }
    builder.RegisterService(&service);
    if (coord.scheduler) {
        builder.RegisterService(coord.scheduler.get());
        builder.RegisterService(coord.eds.get());
    }

    auto server = builder.BuildAndStart();
    if (!server) {
        throw nix::Error("failed to start gRPC server on '%s'", options.listen);
    }
    if (acceptor) {
        gen.acceptor.emplace(listenFds, acceptor).start();
    }
    offerTakeover(gen, coord, options);

    nixgrpc::logLine(
        nixgrpc::LogLevel::info,
        {{"event", "startup"}, {"listen", options.listen}, {"proxy_socket", options.socketPath}});
    coord.start(*server);
    if (tunnelled && coord.builder) {
        startTunnels(tunnels, options, std::move(tunnelled), *coord.builder);
    }
    announceReady(detached, gen);

    serve(*server, service, options, idle, coord, metrics, gen);
    nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", exitEvent(gen.handedOver)}});
    stopSignal = nixgrpc::kCancelBuilds;
    nixgrpc::sdNotify("STOPPING=1");
    server->GetHealthCheckService()->SetServingStatus(false);
    if (tunnels) {
        tunnels->stop();
    }
    coord.restarting();
    // Shutdown() then waits for handlers stuck in nix. Clients already got CANCELLED.
    static constexpr std::chrono::seconds shutdownGrace{5};
    std::thread([] -> void {
        std::this_thread::sleep_for(shutdownGrace + std::chrono::seconds(1));
        nixgrpc::logLine(nixgrpc::LogLevel::info, {{"event", "shutdown_forced"}});
        std::_Exit(0);
    }).detach();
    if (gen.goaway.joinable()) {
        // Shutdown() has been under way since the takeover; give what is left
        // the same grace. _Exit: that thread may still use the server.
        std::thread([&server] -> void {
            std::this_thread::sleep_for(shutdownGrace);
            grpc_server_cancel_all_calls(server->c_server());
        }).detach();
        gen.goaway.join();
        std::_Exit(0);
    }
    server->Shutdown(std::chrono::system_clock::now() + shutdownGrace);
    server->Wait();
    if (coord.builder) {
        // The builder outlives the tunnels and still reports changes.
        coord.builder->onAvailability({});
    }
    tunnels.reset();
    return 0;
} catch (const std::exception & err) {
    // Formatting or logging could itself throw and escape main; use plain
    // C stdio which cannot.
    static_cast<void>(std::fputs("nix-grpc-daemon: ", stderr));
    static_cast<void>(std::fputs(err.what(), stderr));
    static_cast<void>(std::fputc('\n', stderr));
    return 1;
}
