// NarFetcher against in-process servers whose FetchNars fails in scripted ways.

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <grpcpp/channel.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/support/status.h>
#include <zstd.h>

#include <nix/store/path.hh>
#include <nix/util/error.hh>
#include <nix/util/serialise.hh>

#include "nar-fetcher.hh"
#include "retry.hh"
#include "nix_remote.grpc.pb.h"
#include "nix_remote.pb.h"

namespace {

using Handler = std::function<grpc::Status(int call, const nix::remote::FetchNarsRequest &,
                                           grpc::ServerWriter<nix::remote::NarFrame> &)>;

class ScriptedService final : public nix::remote::NixRemote::Service
{
public:
    explicit ScriptedService(Handler handler) : handler(std::move(handler)) {}

    [[nodiscard]] auto calls() const -> int { return callCount; }

    [[nodiscard]] auto requests() -> std::vector<std::vector<std::string>>
    {
        std::scoped_lock const lock(mutex);
        return seen;
    }

    auto FetchNars(
        grpc::ServerContext * /*ctx*/,
        const nix::remote::FetchNarsRequest * request,
        grpc::ServerWriter<nix::remote::NarFrame> * writer) -> grpc::Status override
    {
        {
            std::scoped_lock const lock(mutex);
            seen.emplace_back(request->paths().begin(), request->paths().end());
        }
        return handler(callCount++, *request, *writer);
    }

private:
    Handler handler;
    std::atomic<int> callCount = 0;
    std::mutex mutex;
    std::vector<std::vector<std::string>> seen;
};

struct Fixture
{
    ScriptedService service;
    std::unique_ptr<grpc::Server> server;
    std::shared_ptr<grpc::Channel> channel;

    explicit Fixture(Handler handler) : service(std::move(handler))
    {
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&service);
        server = builder.BuildAndStart();
        assert(server);
        channel = grpc::CreateChannel("127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials());
    }

    auto fetcher(nixgrpc::RetryPolicy retry = {}) -> std::unique_ptr<nixgrpc::NarFetcher>
    {
        return std::make_unique<nixgrpc::NarFetcher>(
            [this] -> std::shared_ptr<grpc::Channel> { return channel; }, "test", 1, std::move(retry));
    }
};

// Without eof the NAR stays unfinished. Without a hash, as a server from
// before resumes sends it.
auto sendNar(grpc::ServerWriter<nix::remote::NarFrame> & writer, uint32_t index, const std::string & nar, bool eof = true,
             const std::string & hash = "") -> bool
{
    std::string compressed(ZSTD_compressBound(nar.size()), '\0');
    auto const size = ZSTD_compress(compressed.data(), compressed.size(), nar.data(), nar.size(), 1);
    assert(!ZSTD_isError(size));
    compressed.resize(size);
    nix::remote::NarFrame frame;
    frame.set_path_index(index);
    frame.set_data(compressed);
    frame.set_eof(eof);
    frame.set_nar_hash(hash);
    return writer.Write(frame);
}

// What a server that resumes sends first when the request has an offset.
auto resumeAt(const nix::remote::FetchNarsRequest & request, grpc::ServerWriter<nix::remote::NarFrame> & writer,
              const std::string & hash) -> void
{
    nix::remote::NarFrame resumed;
    resumed.set_offset(request.offset());
    resumed.set_nar_hash(hash);
    writer.Write(resumed);
}

auto narOf(const std::string & path) -> std::string { return "nar of " + path; }

// What the build hook sees when the balancer does not finish the TLS
// handshake in time.
auto connectFailed() -> grpc::Status
{
    return {grpc::StatusCode::UNAVAILABLE,
            "failed to connect to all addresses; last error: UNKNOWN: ipv4:127.0.0.1:1: handshaker shutdown"};
}

constexpr std::chrono::seconds retryBudget{10};

auto anyUnavailable() -> nixgrpc::RetryPolicy
{
    return {
        .retryable = [](const grpc::Status & status) -> bool {
            return status.error_code() == grpc::StatusCode::UNAVAILABLE;
        },
        .budget = [] -> std::chrono::milliseconds { return retryBudget; },
    };
}

auto budgetOf(std::chrono::milliseconds budget) -> nixgrpc::RetryPolicy
{
    return {.retryable = anyUnavailable().retryable, .budget = [budget] -> std::chrono::milliseconds { return budget; }};
}

auto fetch(nixgrpc::NarFetcher & fetcher, const nix::StorePath & path) -> std::string
{
    nix::StringSink sink;
    fetcher.fetchInto(path, sink);
    return sink.s;
}

auto fetchFails(nixgrpc::NarFetcher & fetcher, const nix::StorePath & path) -> bool
{
    try {
        fetch(fetcher, path);
    } catch (nix::Error &) {
        return true;
    }
    return false;
}

// The NAR, or nothing if the fetch failed.
auto fetched(nixgrpc::NarFetcher & fetcher, const nix::StorePath & path) -> std::optional<std::string>
{
    try {
        return fetch(fetcher, path);
    } catch (nix::Error &) {
        return std::nullopt;
    }
}

auto pathA() -> nix::StorePath { return {"00000000000000000000000000000000-a"}; }
auto pathB() -> nix::StorePath { return {"11111111111111111111111111111111-b"}; }
auto pathC() -> nix::StorePath { return {"22222222222222222222222222222222-c"}; }

// Half of the first path's NAR, named `hash`, then the stream breaks.
auto cutHalfway(const nix::remote::FetchNarsRequest & request, grpc::ServerWriter<nix::remote::NarFrame> & writer,
                const std::string & hash) -> grpc::Status
{
    auto const nar = narOf(request.paths(0));
    sendNar(writer, 0, nar.substr(0, nar.size() / 2), false, hash);
    return {grpc::StatusCode::UNAVAILABLE, "Stream removed (Socket closed)"};
}

// A server that resumes: the first path from the request's offset, the rest
// whole, each NAR named `hash`.
auto serve(const nix::remote::FetchNarsRequest & request, grpc::ServerWriter<nix::remote::NarFrame> & writer,
           const std::string & hash) -> grpc::Status
{
    if (request.offset() != 0) {
        resumeAt(request, writer, hash);
    }
    for (int i = 0; i < request.paths_size(); ++i) {
        sendNar(writer, static_cast<uint32_t>(i), narOf(request.paths(i)).substr(i == 0 ? request.offset() : 0), true, hash);
    }
    return grpc::Status::OK;
}

// A starved client misses the connect deadline once; the copy must survive.
void connectFailureIsRetried()
{
    Fixture fix([](int call, const auto & request, auto & writer) -> grpc::Status {
        if (call < 2) {
            return connectFailed();
        }
        sendNar(writer, 0, narOf(request.paths(0)));
        return grpc::Status::OK;
    });
    auto fetcher = fix.fetcher(anyUnavailable());

    assert(fetch(*fetcher, pathA()) == narOf(std::string(pathA().to_string())));
    assert(fix.service.calls() == 3);
}

// After a mid-stream break, finished paths are kept and the rest is asked
// for again, a path cut off from where it ended.
void midStreamBreakRefetchesUntouchedPaths()
{
    Fixture fix([](int call, const auto & request, auto & writer) -> grpc::Status {
        for (int i = 0; i < request.paths_size(); ++i) {
            sendNar(writer, static_cast<uint32_t>(i), narOf(request.paths(i)));
            if (call == 0) {
                return {grpc::StatusCode::UNAVAILABLE, "Stream removed (Socket closed)"};
            }
        }
        return grpc::Status::OK;
    });
    auto fetcher = fix.fetcher(anyUnavailable());
    fetcher->recordOrder({pathA(), pathB()}, {{pathA(), 2}, {pathB(), 1}});

    assert(fetch(*fetcher, pathA()) == narOf(std::string(pathA().to_string())));
    assert(fetch(*fetcher, pathB()) == narOf(std::string(pathB().to_string())));
    auto const requests = fix.service.requests();
    assert(requests.size() == 2);
    assert(requests.at(1) == std::vector<std::string>{std::string(pathB().to_string())});
}

// A stream cut off later than the retry budget, twice, still gets the paths
// it had not started: an attempt that delivered gets the budget anew.
void lateCutsAreRetried()
{
    constexpr std::chrono::seconds budget{1};
    Fixture fix([&](int, const auto & request, auto & writer) -> grpc::Status {
        sendNar(writer, 0, narOf(request.paths(0)));
        if (request.paths_size() == 1) {
            return grpc::Status::OK;
        }
        std::this_thread::sleep_for(budget);
        return {grpc::StatusCode::UNAVAILABLE, "Stream removed (Socket closed)"};
    });
    auto fetcher = fix.fetcher(budgetOf(budget));
    fetcher->recordOrder({pathA(), pathB(), pathC()}, {{pathA(), 3}, {pathB(), 2}, {pathC(), 1}});

    assert(fetch(*fetcher, pathA()) == narOf(std::string(pathA().to_string())));
    assert(!fetchFails(*fetcher, pathB()));
    assert(!fetchFails(*fetcher, pathC()));
    assert(fix.service.calls() == 3);
}

// Attempts that deliver nothing get the budget once, from the first failure,
// even one that came later than the budget. The server would deliver at call
// `delivers`: a client that never gave up stops there.
void unproductiveAttemptsEnd()
{
    constexpr std::chrono::seconds budget{1};
    constexpr int delivers = 3;
    Fixture fix([&](int call, const auto & request, auto & writer) -> grpc::Status {
        if (call == 0) {
            std::this_thread::sleep_for(budget);
        }
        if (call < delivers) {
            return {grpc::StatusCode::UNAVAILABLE, "Stream removed (Socket closed)"};
        }
        sendNar(writer, 0, narOf(request.paths(0)));
        return grpc::Status::OK;
    });
    auto fetcher = fix.fetcher(budgetOf(budget));

    assert(fetchFails(*fetcher, pathA()));
    assert(fix.service.calls() == 2);
}

// A path cut off mid-NAR goes on where it ended.
void midPathBreakResumes()
{
    std::atomic<uint64_t> asked = 0;
    Fixture fix([&](int call, const auto & request, auto & writer) -> grpc::Status {
        if (call == 0) {
            return cutHalfway(request, writer, "sha256-one");
        }
        asked = request.offset();
        return serve(request, writer, "sha256-one");
    });
    auto fetcher = fix.fetcher(anyUnavailable());

    auto const nar = narOf(std::string(pathA().to_string()));
    assert(fetched(*fetcher, pathA()) == nar);
    assert(asked == nar.size() / 2);
    assert(fix.service.calls() == 2);
}

// A stream cut off twice, each time after one more byte of the same path,
// still resumes: the bytes renew a budget that the second pause would spend.
void repeatedCutsResume()
{
    Fixture fix([](int call, const auto & request, auto & writer) -> grpc::Status {
        if (call == 2) {
            return serve(request, writer, "sha256-one");
        }
        if (request.offset() != 0) {
            resumeAt(request, writer, "sha256-one");
        }
        sendNar(writer, 0, narOf(request.paths(0)).substr(request.offset(), 1), false, "sha256-one");
        return {grpc::StatusCode::UNAVAILABLE, "Stream removed (Socket closed)"};
    });
    auto fetcher = fix.fetcher(budgetOf(std::chrono::seconds{1}));

    assert(fetched(*fetcher, pathA()) == narOf(std::string(pathA().to_string())));
    assert(fix.service.calls() == 3);
}

// The retry may reach a node with another NAR of the path, or the start came
// from a server that did not name its NAR: the rest is not joined to it.
void resumeFromAnotherNarIsRefused()
{
    for (auto const & [start, rest] :
         std::vector<std::pair<std::string, std::string>>{{"sha256-one", "sha256-two"}, {"sha256-one", ""}, {"", ""}}) {
        Fixture fix([&](int call, const auto & request, auto & writer) -> grpc::Status {
            return call == 0 ? cutHalfway(request, writer, start) : serve(request, writer, rest);
        });
        auto fetcher = fix.fetcher(anyUnavailable());

        assert(fetchFails(*fetcher, pathA()));
        assert(fix.service.calls() == 2);
    }
}

// A fresh stream whose first frame claims an offset is refused: the client
// has none of the bytes before it.
void freshStreamAtAnOffsetIsRefused()
{
    constexpr uint64_t claimed = 5;
    Fixture fix([](int, const auto & request, auto & writer) -> grpc::Status {
        nix::remote::NarFrame frame;
        frame.set_offset(claimed);
        writer.Write(frame);
        sendNar(writer, 0, narOf(request.paths(0)).substr(claimed));
        return grpc::Status::OK;
    });
    auto fetcher = fix.fetcher(anyUnavailable());

    assert(fetchFails(*fetcher, pathA()));
}

// A server must say that it resumes: the same NAR sent from its start is not
// joined to the bytes the client has.
void sameNarFromTheStartIsRefused()
{
    Fixture fix([](int call, const auto & request, auto & writer) -> grpc::Status {
        if (call == 0) {
            return cutHalfway(request, writer, "sha256-one");
        }
        sendNar(writer, 0, narOf(request.paths(0)), true, "sha256-one");
        return grpc::Status::OK;
    });
    auto fetcher = fix.fetcher(anyUnavailable());

    assert(fetchFails(*fetcher, pathA()));
}

// A server from before resumes ignores the offset and sends the path's start
// again. As then, the path cut off fails and the one not started arrives.
void serverThatStartsOverFailsThatPathAlone()
{
    Fixture fix([](int call, const auto & request, auto & writer) -> grpc::Status {
        if (call == 0) {
            return cutHalfway(request, writer, "");
        }
        for (int i = 0; i < request.paths_size(); ++i) {
            sendNar(writer, static_cast<uint32_t>(i), narOf(request.paths(i)));
        }
        return grpc::Status::OK;
    });
    auto fetcher = fix.fetcher(anyUnavailable());
    fetcher->recordOrder({pathA(), pathB()}, {{pathA(), 2}, {pathB(), 1}});

    // Both readers wait before the path fails: a later one would start over.
    auto rest = std::async(std::launch::async, [&] -> std::optional<std::string> { return fetched(*fetcher, pathB()); });
    assert(fetchFails(*fetcher, pathA()));
    assert(rest.get() == narOf(std::string(pathB().to_string())));
    auto const requests = fix.service.requests();
    assert(requests.size() == 3);
    assert(requests.at(2) == std::vector<std::string>{std::string(pathB().to_string())});
}

// A server from before resumes is sending the path's start again when the
// client refuses it. The client gives that call up then, not when the session
// is reaped: until it does, the server's handler stays in its write.
void refusedCallIsGivenUp()
{
    std::promise<void> givenUp;
    Fixture fix([&](int call, const auto & request, auto & writer) -> grpc::Status {
        if (call == 0) {
            return cutHalfway(request, writer, "");
        }
        while (sendNar(writer, 0, narOf(request.paths(0)), false)) {
        }
        givenUp.set_value();
        return grpc::Status::CANCELLED;
    });
    auto fetcher = fix.fetcher(anyUnavailable());

    assert(fetchFails(*fetcher, pathA()));
    constexpr std::chrono::seconds soon{5};
    assert(givenUp.get_future().wait_for(soon) == std::future_status::ready);
}

// A path's frames name one NAR.
void otherHashMidPathIsRefused()
{
    Fixture fix([](int, const auto & request, auto & writer) -> grpc::Status {
        auto const nar = narOf(request.paths(0));
        sendNar(writer, 0, nar.substr(0, nar.size() / 2), false, "sha256-one");
        sendNar(writer, 0, nar.substr(nar.size() / 2), true, "sha256-two");
        return grpc::Status::OK;
    });
    auto fetcher = fix.fetcher();

    assert(fetchFails(*fetcher, pathA()));
}

void nonRetryableFailsAtOnce()
{
    Fixture fix([](int, const auto &, auto &) -> grpc::Status {
        return {grpc::StatusCode::PERMISSION_DENIED, "no"};
    });
    auto fetcher = fix.fetcher(anyUnavailable());

    assert(fetchFails(*fetcher, pathA()));
    assert(fix.service.calls() == 1);
}

// A stream that breaks behind its last path leaves nothing to retry: the
// client asks for no budget. The budget here is empty, so that a client that
// asked would end there and not retry without a path.
void breakBehindTheLastPathEnds()
{
    std::atomic<int> budgets = 0;
    Fixture fix([](int, const auto & request, auto & writer) -> grpc::Status {
        sendNar(writer, 0, narOf(request.paths(0)));
        return {grpc::StatusCode::UNAVAILABLE, "Stream removed (Socket closed)"};
    });
    nixgrpc::RetryPolicy const counted{
        .retryable = anyUnavailable().retryable,
        .budget = [&] -> std::chrono::milliseconds {
            ++budgets;
            return {};
        },
    };
    auto fetcher = fix.fetcher(counted);

    assert(fetch(*fetcher, pathA()) == narOf(std::string(pathA().to_string())));
    // The session ends by the stream's status, not by the fetcher's end.
    constexpr int polls = 500;
    constexpr std::chrono::milliseconds poll{10};
    for (int i = 0; i < polls && fetcher->sessionCount() > 0; ++i) {
        std::this_thread::sleep_for(poll);
    }
    assert(fetcher->sessionCount() == 0);
    assert(budgets == 0);
    assert(fix.service.calls() == 1);
}

constexpr size_t siblings = 20000;

// One session fetches A, many siblings and B. Its first call ends with
// `first`, after starting every NAR but B's if `cutOff`. Later calls deliver.
// Once A failed, path `next` of the order must be fetched again. The siblings
// keep the session busy failing paths while `next` is asked for.
void freshAfterFailure(const grpc::Status & first, bool cutOff, nixgrpc::RetryPolicy retry, size_t next)
{
    Fixture fix([&](int call, const auto & request, auto & writer) -> grpc::Status {
        for (int i = 0; i < request.paths_size(); ++i) {
            if (call > 0) {
                sendNar(writer, static_cast<uint32_t>(i), narOf(request.paths(i)));
            } else if (cutOff && i + 1 < request.paths_size()) {
                sendNar(writer, static_cast<uint32_t>(i), "part", false);
            }
        }
        return call > 0 ? grpc::Status::OK : first;
    });
    auto fetcher = fix.fetcher(std::move(retry));
    std::vector<nix::StorePath> order{pathA()};
    for (size_t i = 0; i < siblings; ++i) {
        auto const hash = std::to_string(i);
        order.emplace_back(std::string(pathA().hashPart().size() - hash.size(), '0') + hash + "-sibling");
    }
    order.push_back(pathB());
    fetcher->recordOrder(order, {});

    assert(fetchFails(*fetcher, pathA()));
    assert(!fetchFails(*fetcher, order.at(next)));
}

// A failed fetch is not cached: nix repl keeps the store after ^C and asks
// for the same path again. The same goes for the other paths of its session.
void failedFetchIsRetried()
{
    grpc::Status const denied{grpc::StatusCode::PERMISSION_DENIED, "no"};
    freshAfterFailure(denied, false, {}, 0);
    freshAfterFailure(denied, false, {}, siblings + 1);
    freshAfterFailure(denied, true, {}, siblings + 1);
    freshAfterFailure({grpc::StatusCode::UNAVAILABLE, "Stream removed (Socket closed)"}, true, anyUnavailable(), siblings);
}

// A path recorded twice before any fetch is asked for once.
void rerecordedPathIsFetchedOnce()
{
    Fixture fix([](int, const auto & request, auto & writer) -> grpc::Status {
        for (int i = 0; i < request.paths_size(); ++i) {
            sendNar(writer, static_cast<uint32_t>(i), narOf(request.paths(i)));
        }
        return grpc::Status::OK;
    });
    auto fetcher = fix.fetcher();
    fetcher->recordOrder({pathA()}, {});
    fetcher->recordOrder({pathA(), pathB()}, {});

    assert(fetch(*fetcher, pathA()) == narOf(std::string(pathA().to_string())));
    assert(fetch(*fetcher, pathB()) == narOf(std::string(pathB().to_string())));
    std::vector<std::vector<std::string>> const once{
        {std::string(pathA().to_string()), std::string(pathB().to_string())}};
    assert(fix.service.requests() == once);
}

// Each unannounced path gets a session; finished ones must not pile up.
void finishedSessionsGo()
{
    Fixture fix([](int, const auto & request, auto & writer) -> grpc::Status {
        sendNar(writer, 0, narOf(request.paths(0)));
        return grpc::Status::OK;
    });
    auto fetcher = fix.fetcher();
    for (int i = 0; i < 3; ++i) {
        assert(fetch(*fetcher, pathA()) == narOf(std::string(pathA().to_string())));
    }
    // The last thread may still be on its way out.
    constexpr int polls = 100;
    constexpr std::chrono::milliseconds poll{10};
    for (int i = 0; i < polls && fetcher->sessionCount() > 0; ++i) {
        std::this_thread::sleep_for(poll);
    }
    assert(fetcher->sessionCount() == 0);
}

} // namespace

auto main() -> int
try {
    failedFetchIsRetried();
    connectFailureIsRetried();
    midStreamBreakRefetchesUntouchedPaths();
    lateCutsAreRetried();
    unproductiveAttemptsEnd();
    midPathBreakResumes();
    repeatedCutsResume();
    resumeFromAnotherNarIsRefused();
    freshStreamAtAnOffsetIsRefused();
    sameNarFromTheStartIsRefused();
    serverThatStartsOverFailsThatPathAlone();
    refusedCallIsGivenUp();
    otherHashMidPathIsRefused();
    nonRetryableFailsAtOnce();
    breakBehindTheLastPathEnds();
    rerecordedPathIsFetchedOnce();
    finishedSessionsGo();
    return 0;
} catch (...) {
    return 1;
}
