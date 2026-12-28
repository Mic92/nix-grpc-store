// grpc:// Store: builds of closures in which a build gives some input or output paths.

#include "store.hh"

#include <algorithm>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include <nix/store/build-result.hh>
#include <nix/store/content-address.hh>
#include <nix/store/derivations.hh>
#include <nix/store/derived-path.hh>
#include <nix/store/keys.hh>
#include <nix/store/outputs-spec.hh>
#include <nix/store/path-info.hh>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-open.hh>
#include <nix/util/archive.hh>
#include <nix/util/configuration.hh>
#include <nix/util/error.hh>
#include <nix/util/experimental-features.hh>
#include <nix/util/fmt.hh>
#include <nix/util/hash.hh>
#include <nix/util/logging.hh>
#include <nix/util/repair-flag.hh>
#include <nix/util/serialise.hh>
#include <nix/util/signals.hh>
#include <nix/util/signature/local-keys.hh>
#include <nix/util/types.hh>

#include "executor.hh"
#include "nix-compat.hh"

namespace nix {

namespace {
auto cancelled() -> BuildResult {
  // The executor's words for a job it stopped.
  return nixcompat::failed(nixcompat::FailureStatus::MiscFailure, "cancelled: another build failed");
}

// `path` as its base derivation and the outputs to follow: (a, [x, y]) for a^x^y.
auto chain(const SingleDerivedPath & path) -> std::pair<StorePath, std::vector<std::string>> {
  std::vector<std::string> outputs;
  const auto * cur = &path;
  while (const auto * built = std::get_if<SingleDerivedPath::Built>(&cur->raw())) {
    outputs.push_back(built->output);
    cur = &*built->drvPath;
  }
  std::ranges::reverse(outputs);
  return {std::get<SingleDerivedPath::Opaque>(cur->raw()).path, std::move(outputs)};
}
} // namespace

// Resolves derivations whose paths, or which themselves, only a build
// gives. Whenever builds end, it plans again and adds what became ready to
// the session, with the static derivations it needs.
struct GrpcStore::Resolver {
  enum class Status : uint8_t { done, pending, failed };
  using Need = std::function<Status(const StorePath &, const std::string &)>;

  struct Node {
    const Derivation * drv;
    std::map<std::string, std::optional<StorePath>> outputs; // static, then as built
    bool resolve = false;   // a build gives one of its input or output paths
    bool below = false;     // or one of a derivation below it, if `walked`
    bool walked = false;
    bool requested = false;
    bool asked = false;     // the farm, for its static outputs
    bool valid = false;     // `result` is the farm's word, and no build
    bool sought = false;    // a realisation of the past, once
    bool lost = false;      // no builder can fetch an output the farm lists: build it again, once
    bool building = false;
    StorePathSet missed;    // inputs that no builder could fetch
    std::optional<BuildResult> result; // of the resolved derivation
  };

  // A job for a resolved derivation.
  struct Flight {
    BuildMode mode;
    StorePathSet origins; // the derivations that resolved to it
  };

  struct Plan {
    StorePathSet ready;                     // to resolve: every input path is known
    std::map<StorePath, StringSet> statics; // outputs the static path makes valid
    StorePathSet unasked;
    std::map<StorePath, Status> seen;
  };

  GrpcStore & store;
  Store & evalStore;
  BuildMode mode;
  std::map<StorePath, Derivation> drvs;
  std::map<StorePath, Node> nodes;
  std::set<std::pair<StorePath, std::string>> held; // static outputs the farm has
  std::map<StorePath, BuildResult> staticResults;
  std::deque<std::map<StorePath, Job>> batches; // as added to the session
  std::map<StorePath, Job *> staticJobs;        // unfinished
  std::map<StorePath, Flight> flights;          // unfinished, by resolved derivation
  StorePathSet gone;                            // outputs the farm lost
  StorePathSet fetched;
  std::optional<PublicKeys> keys;
  StringSet unsignedFrom;
  bool failed = false;
  // A static fixed-output derivation can still read a floating one, which
  // loadJobs cannot build. `deep` looks for that in the whole closure.
  bool deep;

  Resolver(GrpcStore & store, Store & evalStore, BuildMode mode, bool deep)
      : store(store), evalStore(evalStore), mode(mode), deep(deep) {}
  Resolver(const Resolver &) = delete;
  auto operator=(const Resolver &) -> Resolver & = delete;
  Resolver(Resolver &&) = delete;
  auto operator=(Resolver &&) -> Resolver & = delete;
  ~Resolver() = default;

  auto derivation(const StorePath & drvPath) -> const Derivation & {
    auto found = drvs.find(drvPath);
    if (found == drvs.end()) {
      found = drvs.emplace(drvPath, evalStore.readDerivation(drvPath)).first;
    }
    return found->second;
  }

  auto staticOutput(const StorePath & drvPath, const std::string & output) -> std::optional<StorePath> {
    const auto & drv = derivation(drvPath);
    auto const out = drv.outputs.find(output);
    if (out == drv.outputs.end()) {
      throw Error("derivation '%s' does not have an output named '%s'", store.printStorePath(drvPath), output);
    }
    return out->second.path(store, drv.name, output);
  }

  auto node(const StorePath & drvPath) -> Node & {
    if (auto const found = nodes.find(drvPath); found != nodes.end()) {
      return found->second;
    }
    const auto & drv = derivation(drvPath);
    if (nixcompat::drvType(drv).isImpure()) {
      throw Error("'%s' is impure, and the farm does not build impure derivations", store.printStorePath(drvPath));
    }
    Node fresh{.drv = &drv};
    for (const auto & [name, out] : drv.outputs) {
      auto path = out.path(store, drv.name, name);
      fresh.resolve = fresh.resolve || !path;
      fresh.outputs.emplace(name, std::move(path));
    }
    // A fixed-output derivation has its path whatever its inputs are.
    nixcompat::forBuiltInputs(drv, [&](const SingleDerivedPath & dep, const std::string & output) -> void {
      if (!fresh.resolve) {
        const auto * opaque = std::get_if<SingleDerivedPath::Opaque>(&dep.raw());
        fresh.resolve = opaque == nullptr || !staticOutput(opaque->path, output);
      }
    });
    return nodes.emplace(drvPath, std::move(fresh)).first->second;
  }

  // Whether `drvPath` is built here, after its inputs, and not by loadJobs.
  auto ours(const StorePath & drvPath) -> bool {
    if (!deep) {
      return node(drvPath).resolve;
    }
    std::function<bool(const StorePath &)> walk = [&](const StorePath & curPath) -> bool {
      auto & cur = node(curPath);
      if (!cur.walked) {
        cur.walked = true;
        cur.below = cur.resolve;
        nixcompat::forBuiltInputs(*cur.drv, [&](const SingleDerivedPath & dep, const std::string & /*output*/) -> void {
          const auto * opaque = std::get_if<SingleDerivedPath::Opaque>(&dep.raw());
          cur.below = cur.below || opaque == nullptr || walk(opaque->path);
        });
      }
      return cur.below;
    };
    return walk(drvPath);
  }

  auto needs(const DerivedPath & req) -> bool {
    const auto * built = std::get_if<DerivedPath::Built>(&req.raw());
    if (built == nullptr) {
      return false;
    }
    const auto * opaque = std::get_if<SingleDerivedPath::Opaque>(&built->drvPath->raw());
    return opaque == nullptr || ours(opaque->path);
  }

  auto outputOf(const StorePath & drvPath, const std::string & output) -> std::optional<StorePath> {
    const auto & outputs = node(drvPath).outputs;
    auto const out = outputs.find(output);
    return out == outputs.end() ? std::nullopt : out->second;
  }

  // The derivation that `path` names, if the builds that make it are done.
  auto concrete(const SingleDerivedPath & path) -> std::optional<StorePath> {
    auto [drvPath, outputs] = chain(path);
    for (const auto & output : outputs) {
      auto made = outputOf(drvPath, output);
      if (!made) {
        return std::nullopt;
      }
      drvPath = std::move(*made);
    }
    return drvPath;
  }

  // A derivation that a build made exists on the farm only.
  void fetch(const StorePath & drvPath) {
    if (!fetched.contains(drvPath) && !evalStore.isValidPath(drvPath)) {
      if (!drvPath.isDerivation()) {
        throw Error("'%s' was built as a derivation, and is none", store.printStorePath(drvPath));
      }
      copyClosure(store, evalStore, StorePathSet{drvPath}, NoRepair, NoCheckSigs);
    }
    fetched.insert(drvPath);
  }

  // As `concrete`, and asks for the builds that are not done.
  auto needDrv(const SingleDerivedPath & path, const Need & need) -> std::pair<Status, std::optional<StorePath>> {
    auto [drvPath, outputs] = chain(path);
    for (const auto & output : outputs) {
      if (auto const status = need(drvPath, output); status != Status::done) {
        return {status, std::nullopt};
      }
      auto made = outputOf(drvPath, output);
      if (!made) {
        throw Error("the farm built '%s' without a path for its output '%s'", store.printStorePath(drvPath), output);
      }
      drvPath = std::move(*made);
      fetch(drvPath);
    }
    return {Status::done, std::move(drvPath)};
  }

  auto needStatic(const StorePath & drvPath, const std::string & output, Plan & plan) -> Status {
    if (auto const res = staticResults.find(drvPath);
        res != staticResults.end() && !nixcompat::succeeded(res->second)) {
      return Status::failed;
    }
    if (held.contains({drvPath, output})) {
      return Status::done;
    }
    if (!staticJobs.contains(drvPath)) {
      plan.statics[drvPath].insert(output);
    }
    return Status::pending;
  }

  auto needResolved(const StorePath & drvPath, Node & cur, Plan & plan, const Need & need) -> Status {
    if (cur.building) {
      return Status::pending;
    }
    // Its paths are static: like the static path, ask for them before its inputs get built.
    if (!cur.asked && (!cur.requested || mode == bmNormal)
        && std::ranges::all_of(cur.outputs, [](const auto & out) -> bool { return out.second.has_value(); })) {
      plan.unasked.insert(drvPath);
      return Status::pending;
    }
    bool ready = true;
    std::optional<StorePath> failedDep;
    nixcompat::forBuiltInputs(*cur.drv, [&](const SingleDerivedPath & dep, const std::string & output) -> void {
      auto [status, depPath] = needDrv(dep, need);
      if (status == Status::done) {
        status = need(*depPath, output);
      }
      if (status == Status::failed) {
        failedDep = dep.getBaseStorePath();
      }
      // Our job waits for the job of a static input.
      ready = ready && (status == Status::done || (depPath && !ours(*depPath)));
    });
    if (failedDep) {
      cur.result = nixcompat::failed(nixcompat::FailureStatus::DependencyFailed,
                                     fmt("dependency '%s' failed", failedDep->to_string()));
      return Status::failed;
    }
    if (ready) {
      plan.ready.insert(drvPath);
    }
    return Status::pending;
  }

  // Whether the farm has `output` of `drvPath`. If not, `plan` gets what brings it.
  auto needOutput(const StorePath & drvPath, const std::string & output, Plan & plan, const Need & need) -> Status {
    auto & cur = node(drvPath);
    if (!cur.outputs.contains(output)) {
      throw Error("derivation '%s' does not have an output named '%s'", store.printStorePath(drvPath), output);
    }
    if (!ours(drvPath)) {
      return needStatic(drvPath, output, plan);
    }
    if (cur.result) {
      return nixcompat::succeeded(*cur.result) ? Status::done : Status::failed;
    }
    if (auto const seen = plan.seen.find(drvPath); seen != plan.seen.end()) {
      return seen->second;
    }
    auto const status = needResolved(drvPath, cur, plan, need);
    plan.seen.emplace(drvPath, status);
    return status;
  }

  static auto wanted(const Node & cur, const OutputsSpec & spec) -> StringSet {
    if (const auto * names = std::get_if<OutputsSpec::Names>(&spec.raw)) {
      return *names;
    }
    StringSet all;
    for (const auto & [name, out] : cur.outputs) {
      all.insert(name);
    }
    return all;
  }

  // The request's derivation, once it is known and each wanted output is `status`.
  auto needRequest(const DerivedPath::Built & req, const Need & need, Status & status) -> std::optional<StorePath> {
    auto [made, drvPath] = needDrv(*req.drvPath, need);
    status = made;
    if (!drvPath) {
      return std::nullopt;
    }
    auto & cur = node(*drvPath);
    // A check or a repair builds what it names, valid or not.
    if (cur.valid && mode != bmNormal) {
      cur.valid = false;
      cur.result.reset();
    }
    cur.requested = true;
    for (const auto & output : wanted(cur, req.outputs)) {
      status = std::max(status, need(*drvPath, output));
    }
    return drvPath;
  }

  void ask(const StorePathSet & drvPaths) {
    StorePathSet paths;
    for (const auto & drvPath : drvPaths) {
      for (const auto & [name, out] : nodes.at(drvPath).outputs) {
        if (out) {
          paths.insert(*out);
        }
      }
    }
    auto const valid = store.queryValidPaths(paths, Substitute);
    for (const auto & drvPath : drvPaths) {
      auto & cur = nodes.at(drvPath);
      cur.asked = true;
      std::map<std::string, StorePath> outputs;
      for (const auto & [name, out] : cur.outputs) {
        if (out && valid.contains(*out)) {
          outputs.emplace(name, *out);
        }
      }
      if (outputs.size() == cur.outputs.size() && (!cur.requested || mode == bmNormal)) {
        cur.valid = true;
        cur.result = nixcompat::alreadyValid(drvPath, std::move(outputs));
      }
    }
  }

  auto makePlan(const std::vector<DerivedPath> & reqs) -> Plan {
    for (;;) {
      Plan plan;
      const Need need = [&](const StorePath & drvPath, const std::string & output) -> Status {
        return needOutput(drvPath, output, plan, need);
      };
      for (const auto & req : reqs) {
        if (const auto * built = std::get_if<DerivedPath::Built>(&req.raw())) {
          Status status{};
          needRequest(*built, need, status);
        }
      }
      if (plan.unasked.empty()) {
        return plan;
      }
      ask(plan.unasked);
    }
  }

  void loadStatics(const Plan & plan, std::map<StorePath, Job> & jobs) {
    std::vector<DerivedPath> inputs;
    std::vector<DerivedPath> requested;
    for (const auto & [drvPath, outputs] : plan.statics) {
      (nodes.at(drvPath).requested ? requested : inputs)
          .emplace_back(DerivedPath::Built{.drvPath = makeConstantStorePathRef(drvPath),
                                           .outputs = OutputsSpec::Names{StringSet(outputs)}});
    }
    if (!inputs.empty()) {
      store.loadJobs(inputs, bmNormal, evalStore, jobs);
      for (auto & [drvPath, job] : jobs) {
        job.mode = inputMode();
      }
    }
    if (!requested.empty()) {
      store.loadJobs(requested, mode, evalStore, jobs);
    }
  }

  [[nodiscard]] auto inputMode() const -> BuildMode { return mode == bmRepair ? bmRepair : bmNormal; }

  void linkStatics(const Node & cur, Job & job, std::map<StorePath, Job> & jobs) {
    StorePathSet deps;
    nixcompat::forBuiltInputs(*cur.drv, [&](const SingleDerivedPath & dep, const std::string & /*output*/) -> void {
      if (auto const depPath = concrete(dep); depPath && !ours(*depPath)) {
        deps.insert(*depPath);
      }
    });
    for (const auto & dep : deps) {
      if (auto const input = jobs.find(dep); input != jobs.end()) {
        input->second.dependants.push_back(&job);
        job.inputs.push_back(&input->second);
        continue;
      }
      if (auto const running = staticJobs.find(dep); running != staticJobs.end()) {
        job.inputs.push_back(running->second);
        continue;
      }
      // As farmJob: one that the farm lost becomes a job.
      for (const auto & [name, out] : nodes.at(dep).outputs) {
        if (out) {
          job.farmInputs.emplace(*out, dep);
        }
      }
    }
  }

  auto resolve(const StorePath & drvPath, const Node & cur) -> std::pair<StorePath, BasicDerivation> {
    // Its static output paths hold for the derivation as it is, not as resolved.
    if (!cur.resolve) {
      return {drvPath, store.basicForFarm(evalStore, drvPath, *cur.drv)};
    }
    auto resolved =
        nixcompat::tryResolve(*cur.drv, store,
                              [&](const SingleDerivedPath & dep, const std::string & output) -> std::optional<StorePath> {
                                auto const depPath = concrete(dep);
                                return depPath ? outputOf(*depPath, output) : std::nullopt;
                              });
    if (!resolved) {
      throw Error("cannot resolve '%s': an input has no path", store.printStorePath(drvPath));
    }
    auto resolvedPath = store.keepUnstored(evalStore, *resolved);
    debug("grpc: resolved %s -> %s", drvPath.to_string(), resolvedPath.to_string());
    return {std::move(resolvedPath), std::move(*resolved)};
  }

  auto waitsForStatic(const Node & cur) -> bool {
    bool found = false;
    nixcompat::forBuiltInputs(*cur.drv, [&](const SingleDerivedPath & dep, const std::string & /*output*/) -> void {
      auto const depPath = concrete(dep);
      found = found || (depPath && staticJobs.contains(*depPath));
    });
    return found;
  }

  // Two derivations can resolve to the same one, and share its job.
  void loadResolved(const Plan & plan, std::map<StorePath, Job> & jobs) {
    for (const auto & drvPath : plan.ready) {
      auto & cur = nodes.at(drvPath);
      auto const wantedMode = cur.requested ? mode : inputMode();
      auto [resolvedPath, resolved] = resolve(drvPath, cur);
      auto const [flight, first] = flights.try_emplace(resolvedPath, Flight{.mode = wantedMode, .origins = {}});
      auto const job = jobs.find(resolvedPath);
      // Already sent, without the inputs of this one: ready again when it ends.
      if (!first && job == jobs.end() && (flight->second.mode != wantedMode || waitsForStatic(cur))) {
        continue;
      }
      flight->second.origins.insert(drvPath);
      cur.building = true;
      if (first) {
        auto & fresh = jobs.emplace(resolvedPath, Job{.drvPath = resolvedPath, .drv = std::move(resolved)}).first->second;
        fresh.mode = wantedMode;
        fresh.resolved = true;
        fresh.cacheLost = cur.lost;
        linkStatics(cur, fresh, jobs);
      } else if (job != jobs.end()) {
        job->second.cacheLost = job->second.cacheLost || cur.lost;
        if (cur.requested) {
          job->second.mode = flight->second.mode = mode;
        }
        linkStatics(cur, job->second, jobs);
      }
    }
  }

  void hold(const StorePath & drvPath) {
    for (const auto & [name, out] : node(drvPath).outputs) {
      held.emplace(drvPath, name);
    }
  }

  // Whether the farm turned out to have something: plan again.
  auto submit(const Plan & plan, Session & session) -> bool {
    auto & jobs = batches.emplace_back();
    try {
      loadStatics(plan, jobs);
    } catch (NotStatic &) {
      if (deep) {
        throw;
      }
      deep = true;
      batches.pop_back();
      return true;
    }
    bool found = false;
    for (const auto & [drvPath, outputs] : plan.statics) {
      if (auto const job = jobs.find(drvPath); job != jobs.end()) {
        staticJobs.emplace(drvPath, &job->second);
        continue;
      }
      for (const auto & output : outputs) {
        held.emplace(drvPath, output);
      }
      found = true;
    }
    loadResolved(plan, jobs);
    for (auto & [drvPath, job] : jobs) {
      job.cpHintMs = 0;
    }
    setCpHints(jobs);
    if (jobs.empty()) {
      batches.pop_back();
    } else {
      session.add(jobs);
    }
    return found;
  }

  void keep(const StorePath & drvPath, const StorePath & resolvedPath, const BuildResult & result,
            const std::map<std::string, StorePath> & built) {
    auto & cur = nodes.at(drvPath);
    cur.result = result;
    if (auto const why = nixcompat::buildFailureMsg(*cur.result)) {
      failed = true;
      // nix reports only the top-level result. Say why a leaf failed.
      if (!cur.requested) {
        printError("%s: %s", drvPath.to_string(), *why);
      }
      return;
    }
    for (auto & [name, out] : cur.outputs) {
      auto const path = built.find(name);
      if (path == built.end()) {
        failed = true;
        cur.result = nixcompat::failed(nixcompat::FailureStatus::MiscFailure,
                                       fmt("the farm built '%s' without its output '%s'",
                                           store.printStorePath(drvPath), name));
        return;
      }
      out = path->second;
      store.rememberOutput(drvPath, name, path->second);
      store.rememberOutput(resolvedPath, name, path->second);
    }
  }

  void takeStatic(const Job & job) {
    staticJobs.erase(job.drvPath);
    auto & res = staticResults.insert_or_assign(job.drvPath, job.result.value_or(cancelled())).first->second;
    if (nixcompat::succeeded(res)) {
      hold(job.drvPath);
    } else {
      failed = true;
    }
  }

  // Whether to build the origins again, once the lost input is built again.
  auto retry(const StorePath & lostInput, const StorePathSet & origins) -> bool {
    bool fresh = false;
    for (const auto & drvPath : origins) {
      fresh = nodes.at(drvPath).missed.insert(lostInput).second || fresh;
    }
    return fresh && (forget(lostInput) || gone.contains(lostInput));
  }

  void takeResolved(const Job & job) {
    auto const origins = std::move(flights.extract(job.drvPath).mapped().origins);
    for (const auto & drvPath : origins) {
      nodes.at(drvPath).building = false;
    }
    if (job.lostInput && retry(*job.lostInput, origins)) {
      return;
    }
    auto result = job.result.value_or(cancelled());
    auto const built = nixcompat::builtOutputPaths(result);
    // An input of one origin can fail the job. The others then get another.
    bool const done = nixcompat::succeeded(result);
    bool const blamed = job.outcome == nixgrpc::exec::Outcome::dependencyFailed
                        && std::ranges::any_of(origins, [&](const StorePath & drvPath) -> bool {
                             return staticFailed(nodes.at(drvPath));
                           });
    for (const auto & drvPath : origins) {
      if ((!done && !blamed) || staticFailed(nodes.at(drvPath)) != done) {
        keep(drvPath, job.drvPath, result, built);
      }
    }
  }

  void take(const std::vector<const Job *> & done) {
    // A static input ends before or together with the jobs it fails.
    for (const auto * job : done) {
      if (!flights.contains(job->drvPath)) {
        takeStatic(*job);
      }
    }
    for (const auto * job : done) {
      if (flights.contains(job->drvPath)) {
        takeResolved(*job);
      }
    }
  }

  auto staticFailed(const Node & cur) -> bool {
    bool found = false;
    nixcompat::forBuiltInputs(*cur.drv, [&](const SingleDerivedPath & dep, const std::string & /*output*/) -> void {
      if (auto const depPath = concrete(dep); depPath && !ours(*depPath)) {
        auto const res = staticResults.find(*depPath);
        found = found || (res != staticResults.end() && !nixcompat::succeeded(res->second));
      }
    });
    return found;
  }

  // No builder could fetch `path`, although the cache lists it. Has the
  // derivation that made it built again, once. False: there is none.
  auto forget(const StorePath & path) -> bool {
    bool found = false;
    for (auto & [drvPath, cur] : nodes) {
      if (cur.lost || !cur.result || !nixcompat::succeeded(*cur.result)
          || std::ranges::none_of(cur.outputs, [&](const auto & out) -> bool { return out.second == path; })) {
        continue;
      }
      warn("the farm lacks '%s', building '%s' again", store.printStorePath(path), drvPath.to_string());
      cur.lost = true;
      gone.insert(path);
      cur.valid = false;
      cur.result.reset();
      for (auto & [name, out] : cur.outputs) {
        out = staticOutput(drvPath, name);
      }
      found = true;
    }
    return found;
  }

  auto realised(const StorePath & resolvedPath, const std::string & output) -> std::optional<StorePath> {
    if (auto built = store.builtOutput(resolvedPath, output)) {
      return built;
    }
    if (auto past = nixcompat::realisedOutput(evalStore, resolvedPath, output)) {
      return std::move(past->path);
    }
    // As Nix's substitution goal: no substituter without `substitute`.
    if (!nixcompat::useSubstitutes()) {
      return std::nullopt;
    }
    if (!keys) {
      keys = getDefaultPublicKeys();
    }
    for (auto & sub : getDefaultSubstituters()) {
      try {
        auto past = nixcompat::realisedOutput(*sub, resolvedPath, output, &*keys);
        if (!past) {
          continue;
        }
        if (past->trusted) {
          return std::move(past->path);
        }
        auto const from = sub->config.getHumanReadableURI();
        debug("grpc: no trusted key signed the realisation of %s from %s", resolvedPath.to_string(), from);
        if (unsignedFrom.insert(from).second) {
          warn("ignoring build trace entries from '%s' that no key in 'trusted-public-keys' signed, the first for '%s'",
               from, resolvedPath.to_string());
        }
      } catch (Error & e) {
        debug("grpc: a substituter gave no realisation of %s: %s", resolvedPath.to_string(), e.what());
      }
    }
    return std::nullopt;
  }

  // Skips what an earlier build made, if a realisation names its outputs and
  // the farm has them. Whether there was any.
  auto settle(const Plan & plan) -> bool {
    struct Known {
      StorePath drvPath;
      StorePath resolvedPath;
      std::map<std::string, StorePath> outputs;
    };
    std::vector<Known> known;
    StorePathSet inputs;
    StorePathSet requested;
    for (const auto & drvPath : plan.ready) {
      auto & cur = nodes.at(drvPath);
      // A check or a repair builds what it names.
      if (cur.sought || !cur.resolve || (cur.requested && mode != bmNormal)) {
        continue;
      }
      cur.sought = true;
      Known found{.drvPath = drvPath, .resolvedPath = resolve(drvPath, cur).first, .outputs = {}};
      for (const auto & [name, out] : cur.outputs) {
        auto path = realised(found.resolvedPath, name);
        if (!path) {
          break;
        }
        found.outputs.emplace(name, std::move(*path));
      }
      if (found.outputs.size() != cur.outputs.size()) {
        continue;
      }
      for (const auto & [name, path] : found.outputs) {
        (cur.requested ? requested : inputs).insert(path);
      }
      known.push_back(std::move(found));
    }
    if (known.empty()) {
      return false;
    }
    // Only what a request names is made valid now. Builders fetch the inputs.
    auto valid = inputs.empty() ? StorePathSet{} : store.queryValidPaths(inputs, NoSubstitute);
    if (!requested.empty()) {
      valid.merge(store.queryValidPaths(requested, Substitute));
    }
    bool settled = false;
    for (const auto & found : known) {
      if (!std::ranges::all_of(found.outputs, [&](const auto & out) -> bool { return valid.contains(out.second); })) {
        continue;
      }
      keep(found.drvPath, found.resolvedPath, nixcompat::alreadyValid(found.resolvedPath, found.outputs),
           found.outputs);
      nodes.at(found.drvPath).valid = true;
      settled = true;
    }
    return settled;
  }

  void run(const std::vector<DerivedPath> & reqs) {
    auto const session = store.openSession(evalStore);
    for (;;) {
      checkInterrupt();
      if (failed && !nixcompat::keepGoing()) {
        session->stop();
      } else {
        auto const plan = makePlan(reqs);
        if (settle(plan) || submit(plan, *session)) {
          continue;
        }
      }
      if (staticJobs.empty() && flights.empty()) {
        return;
      }
      auto const done = session->wait();
      if (done.empty()) {
        throw Error("the farm session ended with builds left");
      }
      take(done);
    }
  }

  auto result(const DerivedPath::Built & req) -> BuildResult {
    Plan none;
    const Need need = [&](const StorePath & drvPath, const std::string & output) -> Status {
      return needOutput(drvPath, output, none, need);
    };
    Status status{};
    auto const drvPath = needRequest(req, need, status);
    if (!drvPath) {
      return status == Status::failed
                 ? nixcompat::failed(nixcompat::FailureStatus::DependencyFailed,
                                     fmt("failed to obtain derivation of '%s'", req.drvPath->to_string(store)))
                 : cancelled();
    }
    auto & cur = node(*drvPath);
    if (ours(*drvPath)) {
      return cur.result ? *cur.result : cancelled();
    }
    if (auto const res = staticResults.find(*drvPath); res != staticResults.end()) {
      return res->second;
    }
    if (status != Status::done) {
      return cancelled();
    }
    std::map<std::string, StorePath> outputs;
    for (const auto & name : wanted(cur, req.outputs)) {
      if (const auto & out = cur.outputs.at(name)) {
        outputs.emplace(name, *out);
      }
    }
    return nixcompat::alreadyValid(*drvPath, std::move(outputs));
  }
};

auto GrpcStore::resolverFor(const std::vector<DerivedPath> & reqs, BuildMode buildMode, Store & evalStore, bool deep)
    -> std::shared_ptr<Resolver> {
  auto resolver = std::make_shared<Resolver>(*this, evalStore, buildMode, deep);
  if (!std::ranges::any_of(reqs, [&](const DerivedPath & req) -> bool { return resolver->needs(req); })) {
    return nullptr;
  }
  // Without it Nix resolves no placeholder.
  experimentalFeatureSettings.require(Xp::CaDerivations);
  resolver->run(reqs);
  return resolver;
}

auto GrpcStore::resolvedResult(Resolver & resolver, const DerivedPath::Built & req) -> BuildResult {
  return resolver.result(req);
}

auto GrpcStore::keepUnstored(Store & evalStore, const BasicDerivation & drv) -> StorePath {
  auto const text = nixcompat::unparseResolved(*this, drv);
  StringSink nar;
  dumpString(text, nar);
  std::string name(drv.name);
  name += drvExtension;
  auto info = nixcompat::pathInfoFromCA(
      *this, name, TextInfo{.hash = hashString(HashAlgorithm::SHA256, text), .references = nixcompat::drvInputs(drv)},
      hashString(HashAlgorithm::SHA256, nar.s));
  info.narSize = nar.s.size();
  auto path = info.path;
  // A derivation without input derivations resolves to itself.
  if (evalStore.isValidPath(path)) {
    return path;
  }
  auto sources = evalStore.queryValidPaths(info.references);
  std::scoped_lock const lock(resolvedMutex);
  unstoredDrvs.try_emplace(path, Unstored{.info = std::move(info), .nar = std::move(nar.s), .sources = std::move(sources)});
  return path;
}

auto GrpcStore::unstored(const StorePath & drvPath) -> const Unstored * {
  std::scoped_lock const lock(resolvedMutex);
  auto const found = unstoredDrvs.find(drvPath);
  return found == unstoredDrvs.end() ? nullptr : &found->second;
}

void GrpcStore::rememberOutput(const StorePath & drvPath, const std::string & output, const StorePath & path) {
  std::scoped_lock const lock(resolvedMutex);
  builtOutputs.insert_or_assign({drvPath, output}, path);
}

auto GrpcStore::builtOutput(const StorePath & drvPath, const std::string & output) -> std::optional<StorePath> {
  std::scoped_lock const lock(resolvedMutex);
  auto const found = builtOutputs.find({drvPath, output});
  return found == builtOutputs.end() ? std::nullopt : std::optional(found->second);
}

} // namespace nix
