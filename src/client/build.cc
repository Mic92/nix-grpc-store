// grpc:// Store: builds through the Schedule stream and BuildDerivation.

#include "store.hh"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <set>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

#include <grpcpp/grpcpp.h>
#include <grpcpp/support/status.h>
#include <grpcpp/support/sync_stream.h>

#include <nix/store/build-result.hh>
#include <nix/store/derivations.hh>
#include <nix/store/derived-path.hh>
#include <nix/store/path-info.hh>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-open.hh>
#include <nix/store/worker-protocol.hh>
#include <nix/util/error.hh>
#include <nix/util/repair-flag.hh>
#include <nix/util/fmt.hh>
#include <nix/util/logging.hh>
#include <nix/util/serialise.hh>
#include <nix/util/signals.hh>
#include <nix/util/strings.hh>

#include "channel.hh"
#include "executor.hh"
#include "nix-compat.hh"
#include "nix_remote.grpc.pb.h"
#include "nix_remote.pb.h"
#include "retry.hh"
#include "top-down.hh"

namespace nix {

// The balancer routes on the system. The worker's own beats the drv's, which
// may be `builtin` or an extra platform only some workers offer.
auto GrpcStore::routingFor(const BasicDerivation & drv, const std::string & workerAddr, const std::string & workerSystem)
    -> Metadata {
  Metadata meta{{"x-nix-system", workerSystem.empty() ? drv.platform : workerSystem},
                {"x-nix-features", concatStringsSep(",", nixcompat::requiredSystemFeatures(*this, drv))}};
  if (!workerAddr.empty()) {
    meta.emplace_back("x-nix-worker", workerAddr);
  }
    meta.emplace_back("x-nix-session", session);
  return meta;
}

void GrpcStore::uploadDrvClosure(Store & evalStore, std::vector<StorePath> drvPaths, const Metadata & headers) {
  auto const missing = nixgrpc::missingTopDown(
      std::move(drvPaths),
      [](const StorePath & path) -> std::vector<StorePath> { return {path}; },
      [&](const StorePath & path) -> StorePathSet {
        if (const auto * resolved = unstored(path)) {
          return resolved->sources;
        }
        return evalStore.queryPathInfo(path)->references;
      },
      [&](const StorePathSet & paths) -> StorePathSet { return queryValidPathsRouted(paths, NoSubstitute, headers); });
  if (missing.empty()) {
    return;
  }
  StorePathSet stored;
  std::vector<const Unstored *> resolved;
  for (const auto & path : missing) {
    if (const auto * drv = unstored(path)) {
      resolved.push_back(drv);
    } else {
      stored.insert(path);
    }
  }
  PathsSource sources;
  // addMultipleToStore wants references before referrers.
  Activity act(*logger, lvlInfo, actCopyPaths,
               fmt("copying %d paths to '%s'", missing.size(), config->authority.to_string()));
  for (const auto & path : evalStore.topoSortPaths(stored) | std::views::reverse) {
    auto info = evalStore.queryPathInfo(path);
    // NOLINTNEXTLINE(bugprone-exception-escape): libc++ coroutine frames trip this.
    sources.emplace_back(*info, sinkToSource([this, &evalStore, info, parent = act.id](Sink & sink) -> void {
      auto const pathS = printStorePath(info->path);
      const std::vector<Logger::Field> fields{pathS, "local", config->authority.to_string()};
      const Activity pathAct(*logger, lvlInfo, actCopyPath,
                             fmt("copying path '%s' to '%s'", pathS, config->authority.to_string()), fields,
                             parent);
      uint64_t sent = 0;
      LambdaSink progress([&](std::string_view data) -> void {
        sent += data.size();
        pathAct.progress(sent, info->narSize);
      });
      TeeSink tee{sink, progress};
      evalStore.narFromPath(info->path, tee);
    }));
  }
  // Last: nothing refers to them, and they refer to the sources above.
  for (const auto * drv : resolved) {
    sources.emplace_back(drv->info, std::make_unique<StringSource>(drv->nar));
  }
  addMultipleToStoreRouted(std::move(sources), act, NoRepair, CheckSigs, headers);
}

auto GrpcStore::tryBuildDerivation(const remote::BuildDerivationRequest & request, const Metadata & headers,
                        std::optional<BuildResult> & res, std::string & missingInput) -> grpc::Status {
  // ^C cancels the stream so the worker stops the build at once.
  nixgrpc::Call call;
  addHeaders(call.ctx(), headers);
  auto reader = stub->BuildDerivation(&call.ctx(), request);

  // Named like nix's own actBuild so log UIs merge them, opened lazily so the NOT_FOUND probe is silent.
  auto const drv = printStorePath(StorePath(request.drv_path()));
  BuildLogActivity act(fmt("building '%s' on %s", drv, config->authority.to_string()),
                       {drv, config->authority.to_string(), 1, 1});
  auto status = readBuildStream(*reader, act, [&](const remote::BuildDerivationDone & done) -> void {
    StringSource source(done.result());
    res = WorkerProto::Serialise<BuildResult>::read(
        *this, WorkerProto::ReadConn{.from = source, .version = nixcompat::buildProtocolVersion()});
  });
  const auto & trailers = call.ctx().GetServerTrailingMetadata();
  if (auto const found = trailers.find("x-nix-missing-input"); found != trailers.end()) {
    missingInput.assign(found->second.data(), found->second.size());
  }
  return status;
}

auto GrpcStore::buildAssigned(const Job & job, const nixgrpc::exec::Placement & where, Store & evalStore)
    -> Attempt {
  remote::BuildDerivationRequest request;
  request.set_drv_path(std::string(job.drvPath.to_string()));
  request.set_build_mode(static_cast<uint32_t>(job.mode));
  request.set_protocol(nixcompat::kBuildProtocolWire);
  request.set_assign_id(where.assignId);
  request.set_build_timeout(static_cast<uint64_t>(nixcompat::buildTimeout()));
  request.set_max_silent_time(static_cast<uint64_t>(nixcompat::maxSilentTime()));
  {
    StringSink sink;
    nixcompat::writeDrv(sink, *this, job.drv);
    *request.mutable_drv() = std::move(sink.s);
  }
  auto headers = routingFor(job.drv, where.addr, where.system);
  if (job.cacheLost) {
    headers.emplace_back("x-nix-cache-lost", "1");
  }
  std::optional<BuildResult> res;
  std::string missing;
  auto status = tryBuildDerivation(request, headers, res, missing);
  if (status.error_code() == grpc::StatusCode::NOT_FOUND) {
    try {
      uploadDrvClosure(evalStore, {job.drvPath}, headers);
    } catch (LostInput & lost) {
      return MissingInput{.path = lost.path};
    }
    status = tryBuildDerivation(request, headers, res, missing);
  }
  // Our own cancel ends the stream CANCELLED, and a dead worker looks the same.
  if (!status.ok()) {
    checkInterrupt();
  }
  switch (status.error_code()) {
  case grpc::StatusCode::FAILED_PRECONDITION: // not expected there (any more), or an input missing
    if (!missing.empty()) {
      return MissingInput{.path = parseStorePath(missing)};
    }
    [[fallthrough]];
  case grpc::StatusCode::ABORTED:             // superseded: the scheduler already sent where to go
  case grpc::StatusCode::UNAVAILABLE:         // worker gone or failing for a while
  case grpc::StatusCode::CANCELLED:           // worker shut down (ours was checked above)
  case grpc::StatusCode::UNKNOWN:             // worker died mid-stream ("Stream removed"),
  case grpc::StatusCode::INTERNAL:            //   or RST_STREAM via the balancer
    if (status.error_code() != grpc::StatusCode::ABORTED) {
      printError("%s: %s, asking the scheduler again", job.drvPath.to_string(), firstLine(status.error_message()));
    }
    return Bounced{.refused = status.error_code() == grpc::StatusCode::UNAVAILABLE};
  default:
    checkStatus(status, "BuildDerivation");
  }
  if (!res) {
    throw Error("gRPC BuildDerivation stream ended without a result");
  }
  return std::move(*res);
}

auto GrpcStore::localEvalStore(const StorePathSet & drvPaths) -> std::shared_ptr<Store> {
  std::shared_ptr<Store> local = nix::openStore();
  if (local.get() == this || !std::ranges::all_of(drvPaths, [&](const StorePath & drv) -> bool {
        return local->isValidPath(drv);
      })) {
    throw Error("'%s' builds from derivations in a local store\nhint: pass --eval-store auto",
                config->authority.to_string());
  }
  return local;
}

// Wires the executor to the Schedule stream and the build threads.
struct GrpcStore::Run final : GrpcStore::Session {
  using JobId = nixgrpc::exec::JobId;

  GrpcStore & store;
  Store & evalStore;

  std::mutex mutex;
  std::condition_variable cv;
  nixgrpc::exec::Executor exe;
  std::vector<Job *> byId;
  std::deque<Job> recoveredJobs; // deque: build threads keep references while jobs are added
  std::map<std::string, JobId, std::less<>> byName;
  std::set<std::pair<JobId, StorePath>> recovered; // (job, missing input) pairs already recovered
  bool open = true;              // more jobs may come
  bool closed = false;           // WritesDone sent
  grpc::ClientReaderWriter<remote::ClientMsgs, remote::SchedMsgs> * stream = nullptr;
  bool ended = false;            // no scheduler any more: `status` or `error` says why
  grpc::Status status;
  std::exception_ptr error;

  Metadata streamHeaders;        // set before `scheduler` starts
  std::vector<std::jthread> builders;
  std::jthread scheduler;
  std::jthread reaper;

  Run(GrpcStore & store, Store & evalStore)
      : store(store), evalStore(evalStore),
        exe({.threads = 0,
             .rescheduleRetries = store.config->rescheduleRetries,
             .keepGoing = nixcompat::keepGoing()}) {}
  Run(const Run &) = delete;
  auto operator=(const Run &) -> Run & = delete;
  Run(Run &&) = delete;
  auto operator=(Run &&) -> Run & = delete;

  // Placed builds still finish, everything else is given up.
  // NOLINTNEXTLINE(bugprone-exception-escape): only out of memory or a broken mutex.
  ~Run() override {
    {
      std::scoped_lock const lock(mutex);
      open = false;
      exe.abandon();
      flushLocked();
    }
    join();
  }

  void join() {
    if (scheduler.joinable()) {
      scheduler.join();
    }
    builders.clear();
    reaper = {};
  }

  void add(std::map<StorePath, Job> & jobs) override {
    if (jobs.empty()) {
      return;
    }
    auto const headers = store.routingFor(jobs.begin()->second.drv);
    // Uploading here keeps a build from waiting on the upload of its inputs' derivations.
    std::vector<StorePath> drvPaths;
    drvPaths.reserve(jobs.size());
    for (const auto & [drvPath, job] : jobs) {
      // A resolved derivation refers to outputs of its inputs: no builder takes it before they are built.
      if (store.unstored(drvPath) == nullptr) {
        drvPaths.push_back(drvPath);
      }
    }
    if (!drvPaths.empty()) {
      store.uploadDrvClosure(evalStore, std::move(drvPaths), headers);
    }

    std::scoped_lock const lock(mutex);
    for (auto & [drvPath, job] : jobs) {
      addWithInputs(job);
    }
    auto const threads = std::min<size_t>(store.config->maxBuilds, exe.remainingJobs());
    while (builders.size() < threads) {
      builders.emplace_back([this] -> void { work(); });
    }
    exe.setThreads(builders.size());
    if (!scheduler.joinable()) {
      streamHeaders = headers;
      scheduler = std::jthread([this] -> void { schedule(); });
      reaper = std::jthread([this](const std::stop_token & stop) -> void { reapUnplaceable(stop); });
    }
    flushLocked();
  }

  auto wait() -> std::vector<const Job *> override {
    std::unique_lock lock(mutex);
    cv.wait(lock, [&] -> bool { return exe.hasDone() || ended || exe.remainingJobs() == 0; });
    throwIfEnded();
    std::vector<const Job *> done;
    for (auto const jid : exe.takeDone()) {
      collectResult(jid);
      done.push_back(byId.at(jid));
    }
    return done;
  }

  void stop() override {
    std::scoped_lock const lock(mutex);
    exe.stop();
    flushLocked();
  }

  // Waits for all jobs.
  void finish() {
    {
      std::scoped_lock const lock(mutex);
      open = false;
      flushLocked();
    }
    join();
    throwIfEnded();
    for (auto const jid : exe.takeDone()) {
      collectResult(jid);
    }
  }

  // The jobs an ended stream leaves behind would only report a lost connection.
  void throwIfEnded() const {
    if (!ended) {
      return;
    }
    checkInterrupt();
    if (error) {
      std::rethrow_exception(error);
    }
    if (!status.ok() && status.error_code() != grpc::StatusCode::CANCELLED) {
      throw store.statusError(status, "Schedule");
    }
  }

  // Thread body.
  void schedule() {
    grpc::Status last;
    std::exception_ptr thrown;
    try {
      last = store.scheduleUntilDone(*this, streamHeaders);
    } catch (...) {
      thrown = std::current_exception();
    }
    std::scoped_lock const lock(mutex);
    status = std::move(last);
    error = std::move(thrown);
    ended = true;
    exe.abandon();
    flushLocked();
  }

  [[nodiscard]] auto unfinished(JobId jid) const -> bool {
    return !std::holds_alternative<nixgrpc::exec::state::Done>(exe.at(jid));
  }

  // NOLINTNEXTLINE(misc-no-recursion)
  auto addWithInputs(Job & job) -> JobId {
    if (auto const found = byName.find(job.drvPath.to_string());
        found != byName.end() && (unfinished(found->second) || byId.at(found->second) == &job)) {
      return found->second;
    }
    std::vector<JobId> inputs;
    inputs.reserve(job.inputs.size());
    for (auto * input : job.inputs) {
      inputs.push_back(addWithInputs(*input));
    }
    return addLocked(job, inputs);
  }

  auto addLocked(Job & job, const std::vector<JobId> & inputs) -> JobId {
    auto const jid = exe.add(static_cast<double>(job.cpHintMs), inputs);
    byId.push_back(&job);
    byName.insert_or_assign(std::string(job.drvPath.to_string()), jid);
    return jid;
  }

  [[nodiscard]] auto finishedLocked() const -> bool { return !open && exe.remainingJobs() == 0; }

  struct Work {
    JobId jid;
    Job * job;
    nixgrpc::exec::Placement where;
  };

  auto next() -> std::optional<Work> {
    std::unique_lock lock(mutex);
    for (;;) {
      cv.wait(lock, [&] -> bool { return exe.hasReady() || finishedLocked(); });
      if (auto job = exe.next()) {
        return Work{.jid = job->first, .job = byId.at(job->first), .where = std::move(job->second)};
      }
      if (finishedLocked()) {
        return std::nullopt;
      }
    }
  }

  void fillWant(remote::Want * want, const Job & job) const {
    want->set_drv_path(std::string(job.drvPath.to_string()));
    for (const auto & [name, out] : job.drv.outputs) {
      // Without output keys the scheduler can't answer Cached from the
      // listing that claims the lost NAR still exists.
      if (auto path = out.path(store, job.drv.name, name); path && !job.cacheLost) {
        want->add_out_keys(std::string(path->hashPart()) + ".narinfo");
      }
    }
    for (const auto & input : nixcompat::drvInputs(job.drv)) {
      want->add_inputs(store.printStorePath(input));
    }
    for (const auto & feat : nixcompat::requiredSystemFeatures(store, job.drv)) {
      want->add_required_features(feat);
    }
    want->set_cp_hint_ms(job.cpHintMs);
    want->set_build_mode(static_cast<uint32_t>(job.mode));
    want->set_system(job.drv.platform);
    want->set_linger_s(store.config->linger.get());
    want->set_lease_id(store.config->lease.get());
    debug("grpc: want %s", job.drvPath.to_string());
  }

  // Under `mutex`. Batches stay below the server's receive limit.
  void flushLocked() {
    static constexpr size_t maxBatchBytes = 4UL << 20U;
    auto const cancels = exe.takeCancels();
    auto const wants = exe.takeWants();
    remote::ClientMsgs batch;
    size_t bytes = 0;
    std::vector<JobId> sent;
    auto const write = [&] -> void {
      if (stream != nullptr && batch.msgs_size() > 0 && !stream->Write(batch)) {
        stream = nullptr;
        exe.disconnected();
      }
      if (stream == nullptr) {
        exe.unsent(sent);
      }
      batch.Clear();
      bytes = 0;
      sent.clear();
    };
    for (auto const jid : cancels) {
      batch.add_msgs()->mutable_cancel()->set_drv_path(std::string(byId.at(jid)->drvPath.to_string()));
    }
    for (auto const jid : wants) {
      auto * msg = batch.add_msgs();
      fillWant(msg->mutable_want(), *byId.at(jid));
      msg->mutable_want()->set_refused(exe.refused(jid));
      bytes += msg->ByteSizeLong();
      sent.push_back(jid);
      if (bytes >= maxBatchBytes) {
        write();
      }
    }
    write();
    if (finishedLocked() && stream != nullptr && !closed) {
      closed = true;
      stream->WritesDone();
    }
    cv.notify_all();
  }

  // Build thread body.
  void work() {
    while (auto work = next()) {
      Attempt res;
      try {
        if (isInterrupted()) {
          throw Interrupted("interrupted");
        }
        res = store.buildAssigned(*work->job, work->where, evalStore);
        if (auto * missing = std::get_if<MissingInput>(&res)) {
          res = recover(*work, missing->path);
        }
      } catch (Interrupted &) {
        res = nixcompat::failed(nixcompat::FailureStatus::MiscFailure, "interrupted");
      } catch (std::exception & err) {
        // nix reports only the top-level result, so a failed leaf would just read "dependency failed".
        printError("%s: %s", work->job->drvPath.to_string(), err.what());
        res = nixcompat::failed(nixcompat::FailureStatus::MiscFailure, err.what());
      }
      std::scoped_lock const lock(mutex);
      if (auto * result = std::get_if<BuildResult>(&res)) {
        bool const succeeded = nixcompat::succeeded(*result);
        work->job->result = std::move(*result);
        if (work->job->lostInput) {
          exe.withdraw(work->jid);
        } else {
          exe.finished(work->jid, succeeded);
        }
      } else if (const auto * bounce = std::get_if<Bounced>(&res)) {
        exe.bounced(work->jid, std::chrono::steady_clock::now(), bounce->refused);
      }
            flushLocked();
    }
  }

  // A drv output becomes a job in this run, a source or .drv is uploaded again.
  auto recover(const Work & work, const StorePath & path) -> Attempt {
    auto const pathS = store.printStorePath(path);
    auto const lost = [&] -> Attempt {
      work.job->lostInput = path;
      return nixcompat::failed(nixcompat::FailureStatus::MiscFailure, fmt("input '%s' is missing on the farm", pathS));
    };
    {
      std::scoped_lock const lock(mutex);
      if (!recovered.emplace(work.jid, path).second) {
        if (work.job->resolved) {
          return lost();
        }
        throw Error("input '%s' is missing on the farm", pathS);
      }
    }
    auto const producer = work.job->farmInputs.find(path);
    if (producer == work.job->farmInputs.end()) {
      // A build made it, and the client has no copy to upload.
      if (work.job->resolved && !evalStore.isValidPath(path)) {
        return lost();
      }
      warn("%s: worker lacks '%s', uploading it again", work.job->drvPath.to_string(), pathS);
      store.uploadDrvClosure(evalStore, {work.job->drvPath}, store.routingFor(work.job->drv, work.where.addr, work.where.system));
      return Bounced{};
    }
    warn("%s: farm lacks '%s', building '%s' too", work.job->drvPath.to_string(), pathS,
         producer->second.to_string());
    auto const drvPath = producer->second;
    auto const full = evalStore.readDerivation(drvPath);
    std::scoped_lock const lock(mutex);
    auto const name = std::string(drvPath.to_string());
    // One that ended before the cache lost its output is built again.
    if (auto const found = byName.find(name);
        found == byName.end() || (!unfinished(found->second) && !byId.at(found->second)->cacheLost)) {
      auto noJobs = [](const StorePath &) -> bool { return false; };
      auto & job = recoveredJobs.emplace_back(store.farmJob(evalStore, drvPath, full, noJobs));
      job.cpHintMs = work.job->cpHintMs + 1; // ahead of the build waiting for it
      job.mode = work.job->mode == bmRepair ? bmRepair : bmNormal; // as loadJobs
      job.cacheLost = true;
      addLocked(job, {});
    }
    exe.blockOn(work.jid, byName.at(name));
    return MissingInput{.path = path};
  }

  static auto drvOf(const remote::SchedMsg & msg) -> std::string {
    switch (msg.msg_case()) {
    case remote::SchedMsg::kAssigned:
      return msg.assigned().drv_path();
    case remote::SchedMsg::kCached:
      return msg.cached().drv_path();
    case remote::SchedMsg::kUnplaceable:
      return msg.unplaceable().drv_path();
    case remote::SchedMsg::kPlaceable:
      return msg.placeable().drv_path();
    default:
      return {};
    }
  }

  // Input-addressed only (checked in buildPaths), so every output has a path.
  [[nodiscard]] auto cachedResult(const Job & job) const -> BuildResult {
    std::map<std::string, StorePath> outs;
    for (const auto & [outName, out] : job.drv.outputs) {
      if (auto path = out.path(store, job.drv.name, outName)) {
        outs.emplace(outName, *path);
      }
    }
    return nixcompat::alreadyValid(job.drvPath, std::move(outs));
  }

  // A scheduler decision. Ignores anything stale or unknown.
  void onMsgs(const remote::SchedMsgs & msgs) {
    std::scoped_lock const lock(mutex);
    for (const auto & msg : msgs.msgs()) {
      onMsgLocked(msg);
    }
    flushLocked();
  }

  void onMsgLocked(const remote::SchedMsg & msg) {
    auto const name = drvOf(msg);
    auto const found = byName.find(name);
    if (found == byName.end()) {
      return;
    }
    auto const jid = found->second;
    switch (msg.msg_case()) {
    case remote::SchedMsg::kAssigned:
      debug("grpc: assigned %s -> %s", name, msg.assigned().worker_addr());
      exe.onAssigned(jid, {.addr = msg.assigned().worker_addr(),
                          .assignId = msg.assigned().assign_id(),
                          .system = msg.assigned().worker_system()});
      break;
    case remote::SchedMsg::kCached:
      exe.onCached(jid);
      break;
    case remote::SchedMsg::kUnplaceable:
      if (exe.onUnplaceable(jid, msg.unplaceable().reason(), std::chrono::steady_clock::now())) {
        warn("%s: %s, waiting up to %ds for a worker", name, msg.unplaceable().reason(), store.restartGrace().count());
      }
      break;
    case remote::SchedMsg::kPlaceable:
      exe.onPlaceable(jid);
      break;
    default:
      break;
    }
  }

  // Thread body: fail jobs whose Unplaceable outlived the grace.
  void reapUnplaceable(const std::stop_token & stop) {
    std::unique_lock lock(mutex);
    while (!stop.stop_requested() && !finishedLocked()) {
      auto const wake = exe.reap(std::chrono::steady_clock::now(), store.restartGrace());
      flushLocked();
      cv.wait_until(lock, wake);
    }
  }

  void attach(grpc::ClientReaderWriter<remote::ClientMsgs, remote::SchedMsgs> * fresh) {
    std::scoped_lock const lock(mutex);
    stream = fresh;
    closed = false;
    exe.connected();
    flushLocked();
  }

  // Whether another stream is needed.
  auto detach() -> bool {
    std::scoped_lock const lock(mutex);
    stream = nullptr;
    exe.disconnected();
    return !finishedLocked();
  }

  auto progress() -> uint64_t {
    std::scoped_lock const lock(mutex);
    return exe.progress();
  }

  void collectResult(JobId jid) {
    using nixcompat::FailureStatus;
    using nixgrpc::exec::Outcome;
    auto & job = *byId.at(jid);
    const auto & done = std::get<nixgrpc::exec::state::Done>(exe.at(jid));
    job.outcome = done.outcome;
    if (job.result) {
      return;
    }
    switch (done.outcome) {
    case Outcome::cached:
      job.result = cachedResult(job);
      break;
    case Outcome::dependencyFailed: {
      auto const input = exe.failedInput(jid);
      job.result = nixcompat::failed(
          FailureStatus::DependencyFailed,
          fmt("dependency '%s' failed", input ? byId.at(*input)->drvPath.to_string() : "?"));
      break;
    }
    case Outcome::unplaceable:
    case Outcome::gaveUp:
      // nix reports only the top-level result. Say why a leaf failed.
      printError("%s: %s", job.drvPath.to_string(), done.message);
      [[fallthrough]];
    default:
      job.result = nixcompat::failed(FailureStatus::MiscFailure,
                                     isInterrupted() ? std::string("interrupted") : done.message);
    }
  }
};

// A scheduler dying mid-stream shows as UNKNOWN/INTERNAL "Stream removed"
// or an RST_STREAM. It holds soft state only, so any of these is worth a
// reconnect. Config errors (auth, TLS, bad request) are not.
namespace {
auto schedulerGone(const grpc::Status & status) -> bool {
  return nixgrpc::goneAway(status) || status.error_code() == grpc::StatusCode::UNKNOWN
         || status.error_code() == grpc::StatusCode::INTERNAL;
}

struct StreamEnd {
  bool answered = false;   // got at least one message
  bool restarting = false; // the scheduler announced it and we closed the stream
};

// Pump one Schedule stream into `run` until it closes.
template <typename Stream, typename Run>
auto readSchedule(Stream & stream, Run & run, grpc::ClientContext & ctx) -> StreamEnd {
  StreamEnd end;
  remote::SchedMsgs msgs;
  while (stream.Read(&msgs)) {
    end.answered = true;
    run.onMsgs(msgs);
    if (std::ranges::any_of(msgs.msgs(), &remote::SchedMsg::has_restarting)) {
      // Leave now. A scheduler that yields to another keeps the connection open.
      end.restarting = true;
      ctx.TryCancel();
    }
  }
  return end;
}

void logReconnect(const std::string & where, const grpc::Status & status, bool restarting) {
  if (restarting) {
    // Announced restart: not worth a red line.
    debug("grpc: scheduler at %s restarting, reconnecting", where);
  } else {
    printError("scheduler at %s: %s, reconnecting", where, GrpcStore::firstLine(status.error_message()));
  }
}
} // namespace

// The scheduler holds soft state only: on a broken stream reconnect and
// re-Want everything not done. Placed jobs carry on.
auto GrpcStore::scheduleUntilDone(Run & run, const Metadata & headers) -> grpc::Status {
  // One long build may be all there is, so a long-lived stream counts as progress.
  static constexpr std::chrono::seconds healthyStream{30};
  grpc::Status status;
  std::optional<nixgrpc::Backoff> backoff;
  bool handover = false;
  for (;;) {
    nixgrpc::Call call;
    addHeaders(call.ctx(), headers);
    auto const before = run.progress();
    auto const opened = std::chrono::steady_clock::now();
    auto stream = sched->Schedule(&call.ctx());
    run.attach(stream.get());
    debug("grpc: Schedule stream open");
    auto const [answered, restarting] = readSchedule(*stream, run, call.ctx());
    status = stream->Finish();
    if (!run.detach()) {
      return grpc::Status::OK;
    }
    if (isInterrupted() || !(restarting || schedulerGone(status))) {
      return status;
    }
    bool const recovered =
        run.progress() != before || (answered && std::chrono::steady_clock::now() - opened >= healthyStream);
    if (!backoff || recovered) {
      backoff.emplace(restartGrace());
    }
    if (backoff->exhausted()) {
      return status;
    }
    // The balancer has no healthy upstream until the new leader is up, so
    // retries after an announced restart belong to the same handover.
    handover = recovered ? restarting : handover || restarting;
    logReconnect(config->authority.to_string(), status, handover);
    std::this_thread::sleep_for(backoff->next());
  }
}

auto GrpcStore::releaseLease(const std::string & lease) -> uint32_t {
  std::optional<uint32_t> builds;
  retrying("Release", [&] -> grpc::Status {
    nixgrpc::Call call;
    auto stream = sched->Schedule(&call.ctx());
    remote::ClientMsgs msgs;
    msgs.add_msgs()->mutable_release()->set_lease_id(lease);
    // Half-closed, the stream ends once the scheduler answered, or at once
    // if it does not know Release.
    if (stream->Write(msgs)) {
      stream->WritesDone();
    }
    remote::SchedMsgs answer;
    while (stream->Read(&answer)) {
      for (const auto & msg : answer.msgs()) {
        // The first answer counts: a retry after it finds the lease ended.
        if (msg.has_released() && !builds) {
          builds = msg.released().builds();
        }
      }
    }
    return stream->Finish();
  });
  if (!builds) {
    throw Error("scheduler at '%s' does not know Release: it ended the stream without an answer",
                config->authority.to_string());
  }
  return *builds;
}

void GrpcStore::runJobs(std::map<StorePath, Job> & jobs, Store & evalStore) {
  Run run(*this, evalStore);
  run.add(jobs);
  run.finish();
  // A request can name one, so report its result.
  for (auto & job : run.recoveredJobs) {
    jobs.emplace(job.drvPath, std::move(job));
  }
}

auto GrpcStore::openSession(Store & evalStore) -> std::unique_ptr<Session> {
  return std::make_unique<Run>(*this, evalStore);
}

namespace {
auto wantedOutputs(Store & evalStore, const DerivedPath::Built & built) -> std::map<std::string, StorePath> {
  std::map<std::string, StorePath> wanted;
  for (auto & [name, path] : evalStore.queryStaticPartialDerivationOutputMap(built.drvPath->getBaseStorePath())) {
    if (path && built.outputs.contains(name)) {
      wanted.emplace(name, *path);
    }
  }
  return wanted;
}
} // namespace

auto GrpcStore::buildRequests(const std::vector<DerivedPath> & reqs, BuildMode buildMode, Store & evalStore,
                              std::map<StorePath, Job> & jobs) -> std::shared_ptr<Resolver> {
  if (auto resolver = resolverFor(reqs, buildMode, evalStore, false)) {
    return resolver;
  }
  try {
    loadJobs(reqs, buildMode, evalStore, jobs);
  } catch (NotStatic &) {
    // Below a fixed-output derivation, which has static paths whatever it reads.
    jobs.clear();
    if (auto resolver = resolverFor(reqs, buildMode, evalStore, true)) {
      return resolver;
    }
    throw;
  }
  runJobs(jobs, evalStore);
  return nullptr;
}

auto GrpcStore::dispatchBuild(const std::vector<DerivedPath> & reqs, BuildMode buildMode,
                   const std::shared_ptr<Store> & evalStoreIn) -> std::vector<KeyedBuildResult> {
  Store * evalStore = evalStoreIn.get();
  std::shared_ptr<Store> local;
  if (evalStore == nullptr || evalStore == this) {
    StorePathSet drvs;
    for (const auto & req : reqs) {
      if (const auto * built = std::get_if<DerivedPath::Built>(&req.raw())) {
        drvs.insert(built->drvPath->getBaseStorePath());
      }
    }
    if (!drvs.empty()) {
      local = localEvalStore(drvs);
      evalStore = local.get();
    }
  }
  std::map<StorePath, Job> jobs;
  std::shared_ptr<Resolver> resolver;
  if (evalStore != nullptr) {
    resolver = buildRequests(reqs, buildMode, *evalStore, jobs);
  }

  // Opaque paths: "building" them means making them valid, i.e. substituting.
  StorePathSet opaque;
  for (const auto & req : reqs) {
    if (const auto * opq = std::get_if<DerivedPath::Opaque>(&req.raw())) {
      opaque.insert(opq->path);
    }
  }
  auto const validOpaque = opaque.empty() ? StorePathSet{} : queryValidPaths(opaque, Substitute);

  std::vector<KeyedBuildResult> results;
  results.reserve(reqs.size());
  for (const auto & req : reqs) {
    KeyedBuildResult res{{}, req};
    if (const auto * built = std::get_if<DerivedPath::Built>(&req.raw())) {
      auto const drvPath = built->drvPath->getBaseStorePath();
      if (resolver != nullptr) {
        static_cast<BuildResult &>(res) = resolvedResult(*resolver, *built);
      } else if (auto const job = jobs.find(drvPath); job == jobs.end()) {
        // No job was created: the server already has the requested outputs.
        static_cast<BuildResult &>(res) = nixcompat::alreadyValid(drvPath, wantedOutputs(*evalStore, *built));
      } else if (job->second.result) {
        static_cast<BuildResult &>(res) = *job->second.result;
      }
    } else if (validOpaque.contains(std::get<DerivedPath::Opaque>(req.raw()).path)) {
      nixcompat::setAlreadyValid(res);
    } else {
      static_cast<BuildResult &>(res) = nixcompat::failed(
          nixcompat::FailureStatus::MiscFailure,
          fmt("path '%s' does not exist and cannot be substituted", req.to_string(*this)));
    }
    results.push_back(std::move(res));
  }
  return results;
}

auto GrpcStore::buildOne(const StorePath & drvPath, const BasicDerivation & drv, BuildMode buildMode,
              Store * evalStore) -> BuildResult {
  if (nixcompat::drvType(drv).isImpure()) {
    throw Error("'%s' is impure, and the farm does not build impure derivations", printStorePath(drvPath));
  }
  std::shared_ptr<Store> local;
  if (evalStore == nullptr || evalStore == this) {
    local = localEvalStore({drvPath});
    evalStore = local.get();
  }
  std::map<StorePath, Job> jobs;
  jobs.emplace(drvPath, Job{.drvPath = drvPath, .drv = drv, .mode = buildMode});
  runJobs(jobs, *evalStore);
  auto & job = jobs.begin()->second;
  if (!job.result) {
    throw Error("'%s' was not built", printStorePath(drvPath));
  }
  return std::move(*job.result);
}

auto GrpcStore::basicForFarm(Store & evalStore, const StorePath & drvPath, const Derivation & full)
    -> BasicDerivation {
  auto basic = nixcompat::toBasicDrv(full, [&](const StorePath & dep, const std::string & output) -> StorePath {
    auto path = evalStore.queryStaticPartialDerivationOutputMap(dep)[output];
    if (!path) {
      throw NotStatic("'%s': input '%s!%s' has no statically known path (floating content-addressed?)",
                      printStorePath(drvPath), printStorePath(dep), output);
    }
    return *path;
  });
  if (!basic || std::ranges::any_of(basic->outputs, [&](const auto & out) -> bool {
        return !out.second.path(*this, basic->name, out.first);
      })) {
    throw NotStatic("'%s': needs statically known input and output paths "
                    "(no floating content-addressed or dynamic derivations)",
                    printStorePath(drvPath));
  }
  return std::move(*basic);
}

// Inputs are not jobs if the farm already has (or can substitute) the outputs
// their dependants use: the worker fetches them when it builds the dependant.
// Neither is a requested derivation whose requested outputs the farm has,
// unless --repair or --check forces a rebuild.
//
// The server is queried top-down. One QueryValidPaths for the whole closure is
// slow: with a remote cache configured, the daemon publishes every path it
// holds before it answers.
//
// Lookahead queries use NoSubstitute so answering doesn't download anything
// (a daemon with a shared cache still reports what the cache has). Only for
// a derivation that is actually needed do we ask the server to substitute
// what's missing, like nix does before building. Whatever can't be
// substituted, e.g. due to an untrusted signature, gets built.
auto GrpcStore::missingInputDrvs(const std::vector<DerivedPath> & reqs, BuildMode buildMode, Store & evalStore)
    -> StorePathSet {
  std::map<StorePath, Derivation> drvs;
  std::map<StorePath, std::map<std::string, std::optional<StorePath>>> outputs;
  std::function<void(const StorePath &)> collect = [&](const StorePath & drvPath) -> void {
    if (drvs.contains(drvPath)) {
      return;
    }
    outputs.emplace(drvPath, evalStore.queryStaticPartialDerivationOutputMap(drvPath));
    auto const & full = drvs.emplace(drvPath, evalStore.readDerivation(drvPath)).first->second;
    nixcompat::forInputDrvs(full, collect);
  };
  std::map<StorePath, std::vector<StorePath>> tops;
  for (const auto & req : reqs) {
    if (const auto * built = std::get_if<DerivedPath::Built>(&req.raw())) {
      auto & wanted = tops[built->drvPath->getBaseStorePath()];
      for (auto & [name, path] : wantedOutputs(evalStore, *built)) {
        wanted.push_back(std::move(path));
      }
      collect(built->drvPath->getBaseStorePath());
    }
  }
  return nixgrpc::missingForBuild(
      tops, buildMode != bmNormal,
      [&](const StorePath & drvPath) -> std::map<StorePath, std::vector<StorePath>> {
        std::map<StorePath, std::vector<StorePath>> used;
        nixcompat::forInputOutputs(drvs.at(drvPath), [&](const StorePath & input, const std::string & name) -> void {
          auto & paths = used[input];
          if (auto const path = outputs.at(input).find(name); path != outputs.at(input).end() && path->second) {
            paths.push_back(*path->second);
          }
        });
        return used;
      },
      [&](const StorePathSet & paths) -> StorePathSet { return queryValidPaths(paths, NoSubstitute); },
      [&](const StorePathSet & paths) -> StorePathSet { return queryValidPaths(paths, Substitute); });
}

auto GrpcStore::farmJob(Store & evalStore, const StorePath & drvPath, const Derivation & full,
                        const std::function<bool(const StorePath &)> & isJob) -> Job {
  Job job{.drvPath = drvPath, .drv = basicForFarm(evalStore, drvPath, full)};
  nixcompat::forInputDrvs(full, [&](const StorePath & input) -> void {
    if (isJob(input)) {
      return;
    }
    for (auto & [name, path] : evalStore.queryStaticPartialDerivationOutputMap(input)) {
      if (path) {
        job.farmInputs.emplace(*path, input);
      }
    }
  });
  return job;
}

void GrpcStore::loadJobs(const std::vector<DerivedPath> & reqs, BuildMode buildMode, Store & evalStore,
                  std::map<StorePath, Job> & jobs) {
  auto const missing = missingInputDrvs(reqs, buildMode, evalStore);
  std::function<Job &(const StorePath &)> load = [&](const StorePath & drvPath) -> Job & {
    if (auto const found = jobs.find(drvPath); found != jobs.end()) {
      return found->second;
    }
    auto const full = evalStore.readDerivation(drvPath);
    auto const isJob = [&](const StorePath & input) -> bool { return missing.contains(input); };
    auto & job = jobs.emplace(drvPath, farmJob(evalStore, drvPath, full, isJob)).first->second;
    // As in nix's DerivationResolutionGoal: --repair applies to inputs too,
    // --check doesn't.
    job.mode = buildMode == bmRepair ? bmRepair : bmNormal;
    nixcompat::forInputDrvs(full, [&](const StorePath & input) -> void {
      if (!isJob(input)) {
        return;
      }
      auto & dep = load(input);
      dep.dependants.push_back(&job);
      job.inputs.push_back(&dep);
    });
    return job;
  };
  for (const auto & req : reqs) {
    if (const auto * built = std::get_if<DerivedPath::Built>(&req.raw())) {
      if (const auto * opaque = std::get_if<SingleDerivedPath::Opaque>(&built->drvPath->raw())) {
        if (missing.contains(opaque->path)) {
          load(opaque->path).mode = buildMode;
        }
      } else {
        throw Error("'%s': dynamic derivations are not supported", req.to_string(*this));
      }
    }
  }
  setCpHints(jobs);
}

void GrpcStore::setCpHints(std::map<StorePath, Job> & jobs) {
  // cp_hint: longest chain of dependants above each job, 1 s per drv.
  constexpr uint64_t perDrvMs = 1000;
  std::function<uint64_t(Job &)> height = [&](Job & job) -> uint64_t {
    if (job.cpHintMs != 0) {
      return job.cpHintMs;
    }
    uint64_t above = 0;
    for (auto * dep : job.dependants) {
      above = std::max(above, height(*dep));
    }
    return job.cpHintMs = above + perDrvMs;
  };
  for (auto & [path, job] : jobs) {
    height(job);
  }
}

void GrpcStore::throwOnFailedBuilds(std::vector<KeyedBuildResult> & results) {
  for (auto & res : results) {
    if (auto errorMsg = nixcompat::buildFailureMsg(res)) {
      throw Error("build of '%s' failed: %s", res.path.to_string(*this),
                  *errorMsg);
    }
  }
}

} // namespace nix
