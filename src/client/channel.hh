#pragma once
// Client channel setup: credential file lookup, per-call bearer token, fixed
// routing headers and gRPC runtime lifetime.

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <grpcpp/client_context.h>
#include <grpcpp/security/auth_context.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/support/client_interceptor.h>
#include <grpcpp/support/config.h>
#include <grpcpp/support/interceptor.h>
#include <grpcpp/support/status.h>
#include <grpcpp/support/string_ref.h>

#include <nix/util/file-system.hh>
#include <nix/util/signals.hh>
#include <nix/util/util.hh>

namespace nixgrpc {

class Leave;

// The only way to start an RPC: owns the ClientContext and cancels it on
// SIGINT for as long as the call lives, so no call can forget to be
// interruptible. Hold it only while a call runs; an idle holder would be
// cancelled for nothing.
class Call
{
  // Hides TryCancel, so a cancel goes through Call, which remembers it.
  struct Context : grpc::ClientContext
  {
  private:
    using grpc::ClientContext::TryCancel;
  };
  struct State
  {
    Context context;
    std::atomic<bool> cancelled = false;
    void cancel()
    {
      cancelled = true;
      static_cast<grpc::ClientContext &>(context).TryCancel();
    }
  };
  // Shared with the callback: Nix calls it from a copy, outside its lock,
  // so it can still run after this Call unregistered it.
  std::shared_ptr<State> state = std::make_shared<State>();
  std::unique_ptr<nix::InterruptCallback> onInterrupt;
  friend class Leave;

public:
  // Registers before checking: a signal between the two would be lost.
  Call()
    : onInterrupt(nix::createInterruptCallback([state = state] -> void { state->cancel(); }))
  {
    nix::checkInterrupt();
  }

  // A call of `run`'s: interrupts reach it through the Leave.
  explicit Call(Leave & run);

  Call(const Call &) = delete;
  Call(Call &&) = delete;
  auto operator=(const Call &) -> Call & = delete;
  auto operator=(Call &&) -> Call & = delete;
  ~Call() = default;

  [[nodiscard]] auto ctx() -> Context & { return state->context; }
  void cancel() { state->cancel(); }
  [[nodiscard]] auto cancelled() const -> bool { return state->cancelled; }
};

// A run that has something to say before it ends, across its calls (one per
// reconnect): the first SIGINT, or one that came before, has `run` run and
// ends pause(); if `run` had nowhere to say it (false), the run's call in
// flight, as one still connecting, is cancelled then. Every later SIGINT
// cancels that call, and a call made after the first starts cancelled.
// `run` runs on a thread of its own, not on nix's signal thread: it may
// wait for a write to a scheduler that does not read, and that thread must
// stay free for the interrupt that cancels the write.
class Leave
{
  // Shared with the callback: Nix calls it from a copy, outside its lock,
  // so it can still run after this Leave unregistered it.
  struct Shared
  {
    bool asked = false;     // an interrupt came
    bool over = false;      // the Leave ends
    std::shared_ptr<Call::State> current; // the call in flight
    std::mutex mutex;       // never held while `run` runs
    std::condition_variable cv;
  };
  std::shared_ptr<Shared> shared = std::make_shared<Shared>();
  std::thread leaver;
  std::unique_ptr<nix::InterruptCallback> onInterrupt;
  friend class Call;

public:
  explicit Leave(std::function<bool()> run)
    : leaver([shared = shared, run = std::move(run)] -> void {
        {
          std::unique_lock lock(shared->mutex);
          shared->cv.wait(lock, [&] -> bool { return shared->asked || shared->over; });
          if (!shared->asked) {
            return;
          }
        }
        if (!run()) {
          std::scoped_lock const lock(shared->mutex);
          if (shared->current) {
            shared->current->cancel();
          }
        }
      })
    , onInterrupt(nix::createInterruptCallback([shared = shared] -> void {
        std::scoped_lock const lock(shared->mutex);
        if (std::exchange(shared->asked, true) && shared->current) {
          shared->current->cancel();
        }
        shared->cv.notify_all();
      }))
  {
    // Registered first: a signal between the two would be lost.
    if (nix::isInterrupted()) {
      std::scoped_lock const lock(shared->mutex);
      shared->asked = true;
      shared->cv.notify_all();
    }
  }

  Leave(const Leave &) = delete;
  Leave(Leave &&) = delete;
  auto operator=(const Leave &) -> Leave & = delete;
  auto operator=(Leave &&) -> Leave & = delete;

  // Waits for `run` if it was asked for; none starts after it.
  ~Leave()
  {
    {
      std::scoped_lock const lock(shared->mutex);
      shared->over = true;
    }
    shared->cv.notify_all();
    leaver.join();
  }

  // Waits `delay`, less if an interrupt comes; then true.
  auto pause(std::chrono::milliseconds delay) -> bool
  {
    std::unique_lock lock(shared->mutex);
    return shared->cv.wait_for(lock, delay, [&] -> bool { return shared->asked; });
  }
};

inline Call::Call(Leave & run)
{
  std::scoped_lock const lock(run.shared->mutex);
  run.shared->current = state;
  if (run.shared->asked) {
    state->cancel();
  }
}

// The server rejects an expired client cert during the TLS handshake, which
// gRPC reports only as "Socket closed", so check up front.
auto readValidCert(const std::string & path) -> std::string;
// Must run before the first channel: gRPC reads these once at init.
void enableGrpcTracing();
// Same lookup order as Nix's ssl-cert-file setting.
auto defaultCaCert() -> std::string;
// Env override, then per-user XDG data dir, then system-wide location.
auto defaultClientCred(const char * envVar, const std::string & fileName) -> std::string;
// gRPC frees TLS endpoints on EventEngine threads that outlive
// grpc_shutdown_blocking(), racing OpenSSL's atexit cleanup. Owning the
// default EventEngine lets us wait for those threads (bounded, nix may exit
// with a store still referenced). Not at plugin load: nix-daemon's forked
// workers must not run this.
void retainGrpcRuntime();

// Stamps fixed headers (x-nix-system from `system=`) on every RPC so a
// balancer routes store queries and uploads like the builds that follow.
class StaticHeaders final : public grpc::experimental::Interceptor {
public:
  using Headers = std::vector<std::pair<std::string, std::string>>;
  explicit StaticHeaders(std::shared_ptr<const Headers> headers) : headers(std::move(headers)) {}
  void Intercept(grpc::experimental::InterceptorBatchMethods * methods) override {
    if (methods->QueryInterceptionHookPoint(
            grpc::experimental::InterceptionHookPoints::PRE_SEND_INITIAL_METADATA)) {
      auto * metadata = methods->GetSendInitialMetadata();
      for (const auto & [key, value] : *headers) {
        if (!metadata->contains(key)) {
          metadata->emplace(key, value);
        }
      }
    }
    methods->Proceed();
  }

  class Factory final : public grpc::experimental::ClientInterceptorFactoryInterface {
  public:
    explicit Factory(Headers hdrs) : headers(std::make_shared<const Headers>(std::move(hdrs))) {}
    auto CreateClientInterceptor(grpc::experimental::ClientRpcInfo * /*info*/)
        -> grpc::experimental::Interceptor * override {
      return new StaticHeaders(headers); // NOLINT(cppcoreguidelines-owning-memory): gRPC deletes it
    }
  private:
    std::shared_ptr<const Headers> headers;
  };

private:
  std::shared_ptr<const Headers> headers;
};

// Reads the token per call so k8s projected volumes and CI refreshers work.
class TokenFileCredentials final : public grpc::MetadataCredentialsPlugin {
  std::string path;

public:
  explicit TokenFileCredentials(std::string path) : path(std::move(path)) {}

  [[nodiscard]] auto IsBlocking() const -> bool override { return true; }
  auto DebugString() -> std::string override { return "TokenFile(" + path + ")"; }

  auto GetMetadata(grpc::string_ref /*serviceUrl*/, grpc::string_ref /*methodName*/,
                   const grpc::AuthContext & /*channelAuthContext*/,
                   std::multimap<grpc::string, grpc::string> * metadata) -> grpc::Status override {
    try {
      auto const token = nix::chomp(nix::readFile(path));
      if (token.empty() || token.find_first_of("\r\n") != std::string::npos) {
        return {grpc::StatusCode::UNAUTHENTICATED, "token file '" + path + "' is empty or multi-line"};
      }
      metadata->emplace("authorization", "Bearer " + token);
      return grpc::Status::OK;
    } catch (std::exception & err) {
      return {grpc::StatusCode::UNAUTHENTICATED, std::string("reading token file: ") + err.what()};
    }
  }
};

} // namespace nixgrpc
