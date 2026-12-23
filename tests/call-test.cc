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

#include "channel.hh"
#include "nix_remote.grpc.pb.h"
#include "nix_remote.pb.h"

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

} // namespace

auto main() -> int
try {
    interruptDuringSetupCancelsTheCall();
    startingAfterInterruptThrows();
    interruptRacingTheEndOfACallIsHarmless();
    return 0;
} catch (...) {
    return 1;
}
