// nixgrpc::Call against an in-process server.

#include <atomic>
#include <cassert>
#include <memory>
#include <string>
#include <thread>

#include <grpcpp/grpcpp.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/support/status.h>

#include <nix/util/signals.hh>

// Not standalone: needs signals.hh first, so keep it in a block of its own.
#if __has_include(<nix/util/signals-impl.hh>)
#include <nix/util/signals-impl.hh> // IWYU pragma: keep
#endif

#include "bounce.hh"
#include "build-answer.hh"
#include "channel.hh"
#include "nix_remote.grpc.pb.h"
#include "nix_remote.pb.h"
#include "store.hh"

namespace {

// 2.37 moved these from nix::unix to nix.
using namespace nix;
using namespace nix::unix;

// Answers only once the client gives up, so every call ends cancelled.
class HoldingService final : public nix::remote::NixRemote::Service
{
public:
    std::atomic<bool> holding = false;

    auto StoreInfo(grpc::ServerContext * ctx, const nix::remote::StoreInfoRequest * /*request*/,
                   nix::remote::StoreInfoReply * /*reply*/) -> grpc::Status override
    {
        holding = true;
        while (!ctx->IsCancelled()) {
            std::this_thread::yield();
        }
        return grpc::Status::OK;
    }
};

struct Fixture
{
    mutable HoldingService service;
    std::unique_ptr<grpc::Server> server;
    std::unique_ptr<nix::remote::NixRemote::Stub> stub;

    Fixture()
    {
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&service);
        server = builder.BuildAndStart();
        assert(server);
        stub = nix::remote::NixRemote::NewStub(
            grpc::CreateChannel("127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials()));
    }

    auto storeInfo(nixgrpc::Call & call) const -> grpc::Status
    {
        nix::remote::StoreInfoRequest const request;
        nix::remote::StoreInfoReply reply;
        return stub->StoreInfo(&call.ctx(), request, &reply);
    }
};

// A SIGINT after the flag check but before the callback exists must still
// cancel the call. The hook raises it from inside checkInterrupt().
void interruptDuringSetupCancelsTheCall()
{
    Fixture const fix;
    bool fired = false;
    interruptCheck = [&fired] -> bool {
        if (!fired) {
            fired = true;
            triggerInterrupt();
        }
        return false;
    };
    grpc::Status status;
    {
        nixgrpc::Call call;
        status = fix.storeInfo(call);
    }
    interruptCheck = nullptr;
    nix::setInterrupted(false);
    assert(fired);
    assert(status.error_code() == grpc::StatusCode::CANCELLED);
}

void startingAfterInterruptThrows()
{
    nix::setInterrupted(true);
    bool threw = false;
    try {
        nixgrpc::Call const call;
    } catch (nix::Interrupted &) {
        threw = true;
    }
    nix::setInterrupted(false);
    assert(threw);
}

// A Call made with a function runs it on the interrupt. One started after
// the interrupt throws like any other and runs nothing.
void interruptRunsTheFunctionOfACallMadeWithOne()
{
    int ran = 0;
    {
        nixgrpc::Call const call([&ran] -> void { ran++; });
        nix::unix::triggerInterrupt();
    }
    assert(ran == 1);
    bool threw = false;
    try {
        nixgrpc::Call const call([&ran] -> void { ran++; });
    } catch (nix::Interrupted &) {
        threw = true;
    }
    nix::setInterrupted(false);
    assert(threw && ran == 1);
}

// Nix copies an interrupt callback under its lock and calls it outside, so
// it can run after its Call unregistered it. That breaks only for a call in
// flight: TryCancel still holds the context's mutex when the next Call
// reuses the stack slot.
void interruptRacingTheEndOfACallIsHarmless()
{
    Fixture const fix;
    constexpr int calls = 2000;
    std::atomic<int> left = calls;
    std::jthread signals([&] -> void {
        while (left > 0) {
            if (fix.service.holding.exchange(false)) {
                triggerInterrupt();
            }
        }
    });
    for (; left > 0; --left) {
        try {
            nixgrpc::Call call;
            assert(fix.storeInfo(call).error_code() == grpc::StatusCode::CANCELLED);
        } catch (nix::Interrupted &) {
            nix::setInterrupted(false);
        }
    }
    signals.join();
    nix::setInterrupted(false);
}

// A worker whose BuildDerivation answers `answer`, in a code a cut call
// also ends with; marked as main.cc marks its answers, unless `marks` is off.
class Answers final : public nix::remote::NixRemote::Service
{
public:
    bool marks = false;
    grpc::Status answer;

    auto BuildDerivation(grpc::ServerContext * ctx, const nix::remote::BuildDerivationRequest * /*request*/,
                         grpc::ServerWriter<nix::remote::BuildDerivationChunk> * /*writer*/) -> grpc::Status override
    {
        if (marks) {
            nixgrpc::markAnswered(*ctx);
        }
        return answer;
    }
};

// The client reads the worker's mark off the ended call (build-answer.hh),
// and a marked answer is no cut: refused if UNAVAILABLE (bounce.hh).
void theWorkersMarkReachesTheClient()
{
    Answers service;
    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service);
    auto const server = builder.BuildAndStart();
    assert(server);
    auto const stub = nix::remote::NixRemote::NewStub(
        grpc::CreateChannel("127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials()));
    for (auto const & answer :
         {grpc::Status{grpc::StatusCode::INTERNAL, "node: corrupt shared result"},
          grpc::Status{grpc::StatusCode::UNAVAILABLE, "node: worker shutting down: cannot fetch: Stream removed"}}) {
        for (bool const marks : {true, false}) {
            service.answer = answer;
            service.marks = marks;
            grpc::ClientContext ctx;
            nix::remote::BuildDerivationRequest const request;
            auto reader = stub->BuildDerivation(&ctx, request);
            nix::remote::BuildDerivationChunk chunk;
            while (reader->Read(&chunk)) {
            }
            auto const status = reader->Finish();
            assert(status.error_code() == answer.error_code());
            assert(nixgrpc::answered(ctx) == marks);
            for (bool const logged : {true, false}) {
                auto const bounce = nixgrpc::bounceOf(status, ctx, logged);
                // Unmarked, as from a worker that predates the mark: its
                // words read as a cut.
                assert(bounce.cut == !marks);
                assert(bounce.refused == (marks && answer.error_code() == grpc::StatusCode::UNAVAILABLE));
                // Held for us only if the worker had logged the build to us.
                assert(bounce.took == (bounce.cut && logged));
            }
        }
    }
    server->Shutdown();
}

// The `logged` that buildAssigned passes to bounceOf: the worker sent the
// build's log (a line or a phase), not just its result.
void onlyTheBuildsLogCountsAsLogged()
{
    nix::GrpcStore::BuildLogActivity act("building 'a.drv'", {});
    nix::remote::BuildDerivationChunk chunk;
    chunk.mutable_done();
    assert(!act.relay(chunk));
    assert(!act.opened());
    chunk.set_phase("buildPhase");
    assert(act.relay(chunk));
    assert(act.opened());
}

} // namespace

auto main() -> int
try {
    interruptDuringSetupCancelsTheCall();
    startingAfterInterruptThrows();
    interruptRunsTheFunctionOfACallMadeWithOne();
    interruptRacingTheEndOfACallIsHarmless();
    theWorkersMarkReachesTheClient();
    onlyTheBuildsLogCountsAsLogged();
    return 0;
} catch (...) {
    return 1;
}
