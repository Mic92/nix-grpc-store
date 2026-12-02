#pragma once
// Prometheus metrics, served on --metrics-listen.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <prometheus/counter.h>
#include <prometheus/exposer.h>
#include <prometheus/gauge.h>
#include <prometheus/histogram.h>
#include <prometheus/registry.h>

namespace nixgrpc {

class Metrics
{
    std::shared_ptr<prometheus::Registry> registry = std::make_shared<prometheus::Registry>();
    std::unique_ptr<prometheus::Exposer> exposer;

    prometheus::Family<prometheus::Counter> * rpcs =
        &prometheus::BuildCounter()
             .Name("nix_grpc_rpcs_total")
             .Help("RPCs handled, by method and client certificate CN")
             .Register(*registry);
    prometheus::Family<prometheus::Counter> * denied =
        &prometheus::BuildCounter()
             .Name("nix_grpc_denied_total")
             .Help("RPCs refused by authorization, by method and reason: bad_token, anonymous, no_rule, role")
             .Register(*registry);
    prometheus::Family<prometheus::Counter> * tunnelBytes =
        &prometheus::BuildCounter()
             .Name("nix_grpc_tunnel_bytes_total")
             .Help("Uncompressed bytes through the Connect tunnel, by direction and client certificate CN")
             .Register(*registry);
    prometheus::Family<prometheus::Counter> * narBytes =
        &prometheus::BuildCounter()
             .Name("nix_grpc_nar_bytes_total")
             .Help("Uncompressed NAR bytes imported/exported, by direction and client certificate CN")
             .Register(*registry);

    prometheus::Family<prometheus::Histogram> * phases =
        &prometheus::BuildHistogram()
             .Name("nix_grpc_phase_seconds")
             .Help("Wall time of one phase of an RPC, by method and phase")
             .Register(*registry);
    prometheus::Family<prometheus::Histogram> * queueSeconds =
        &prometheus::BuildHistogram()
             .Name("nix_grpc_queue_seconds")
             .Help("Wall time a derivation waited for a worker, by system")
             .Register(*registry);
    prometheus::Family<prometheus::Histogram> * lookupSeconds =
        &prometheus::BuildHistogram()
             .Name("nix_grpc_lookup_seconds")
             .Help("Wall time of a batch of Wants before it is queued: waiting for a lookup thread, then asking the cache")
             .Register(*registry);
    prometheus::Family<prometheus::Histogram> * lookupKeys =
        &prometheus::BuildHistogram()
             .Name("nix_grpc_lookup_keys")
             .Help("Outputs one cache lookup of a batch of Wants asked about, and how many of them the cache has")
             .Register(*registry);
    prometheus::Family<prometheus::Counter> * inputsCtr =
        &prometheus::BuildCounter()
             .Name("nix_grpc_build_inputs_total")
             .Help("Build inputs by state: already local, or fetched from a substituter")
             .Register(*registry);
    prometheus::Counter * inputBytesCtr =
        &prometheus::BuildCounter()
             .Name("nix_grpc_build_input_bytes_total")
             .Help("Uncompressed NAR bytes of build inputs fetched from a substituter")
             .Register(*registry)
             .Add({});
    prometheus::Family<prometheus::Histogram> * inputSeconds =
        &prometheus::BuildHistogram()
             .Name("nix_grpc_build_input_seconds")
             .Help("Wall time one build spent fetching its missing inputs")
             .Register(*registry);
    prometheus::Family<prometheus::Gauge> * inflight =
        &prometheus::BuildGauge()
             .Name("nix_grpc_inflight")
             .Help("Things currently held or awaited, by kind")
             .Register(*registry);
    prometheus::Family<prometheus::Counter> * events =
        &prometheus::BuildCounter().Name("nix_grpc_events_total").Help("Scheduling events, by kind").Register(*registry);
    prometheus::Family<prometheus::Counter> * buildFailures =
        &prometheus::BuildCounter()
             .Name("nix_grpc_build_failures_total")
             .Help("Failed builds, by Nix BuildResult failure status")
             .Register(*registry);
    prometheus::Family<prometheus::Gauge> * unavailableFam =
        &prometheus::BuildGauge()
             .Name("nix_grpc_unavailable")
             .Help("1 while this worker takes no new builds for the reason, else 0")
             .Register(*registry);
    prometheus::Family<prometheus::Gauge> * sched =
        &prometheus::BuildGauge().Name("nix_grpc_sched").Help("Scheduler state on this node, by kind").Register(*registry);
    prometheus::Family<prometheus::Gauge> * schedSystemFam =
        &prometheus::BuildGauge()
             .Name("nix_grpc_sched_system")
             .Help("Scheduler state per system and feature set: queued, unplaceable, running, slots, free, lingering")
             .Register(*registry);
    // Touched on every scheduler message; Family::Add hashes the label map each time.
    prometheus::Gauge * schedQueuedGauge = &sched->Add({{"kind", "queued"}});
    prometheus::Gauge * schedWorkersGauge = &sched->Add({{"kind", "workers"}});
    prometheus::Gauge * schedRestedGauge = &sched->Add({{"kind", "rested"}});
    prometheus::Gauge * schedLeaderGauge = &sched->Add({{"kind", "leader"}});

    // NOLINTNEXTLINE(*-magic-numbers)
    prometheus::Histogram::BucketBoundaries buckets{0.05, 0.25, 1, 2, 5, 10, 30, 60, 120, 300, 900, 3600};

public:
    // Times consecutive phases of one RPC: the current phase ends at next(), done() or destruction.
    class Phase
    {
        Metrics & metrics;
        std::string method;
        prometheus::Histogram * hist = nullptr;
        std::chrono::steady_clock::time_point start;

    public:
        // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): method, then phase.
        Phase(Metrics & metrics, std::string method, const std::string & phase)
            : metrics(metrics)
            , method(std::move(method))
        {
            next(phase);
        }
        Phase(const Phase &) = delete;
        Phase(Phase &&) = delete;
        auto operator=(const Phase &) -> Phase & = delete;
        auto operator=(Phase &&) -> Phase & = delete;
        ~Phase()
        {
            done();
        }

        void next(const std::string & phase)
        {
            done();
            hist = &metrics.phases->Add({{"method", method}, {"phase", phase}}, metrics.buckets);
            start = std::chrono::steady_clock::now();
        }

        void done()
        {
            if (hist != nullptr) {
                hist->Observe(std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count());
                hist = nullptr;
            }
        }
    };

    // Increments a gauge for its lifetime.
    class Held
    {
        prometheus::Gauge * gauge;

    public:
        Held(Metrics & metrics, const std::string & kind)
            : gauge(&metrics.inflight->Add({{"kind", kind}}))
        {
            gauge->Increment();
        }
        Held(const Held &) = delete;
        Held(Held &&) = delete;
        auto operator=(const Held &) -> Held & = delete;
        auto operator=(Held &&) -> Held & = delete;
        ~Held()
        {
            gauge->Decrement();
        }
    };

    auto inflightNow(const std::string & kind) -> double
    {
        return inflight->Add({{"kind", kind}}).Value();
    }

    void event(const std::string & kind)
    {
        events->Add({{"kind", kind}}).Increment();
    }
    // Exports the series at 0, so increase() sees its first event.
    void declareEvent(const std::string & kind)
    {
        events->Add({{"kind", kind}});
    }
    void buildFailure(std::string_view reason)
    {
        buildFailures->Add({{"reason", std::string(reason)}}).Increment();
    }
    // For hot paths: resolve the label once, Increment() is then lock-free.
    auto eventCounter(const std::string & kind) -> prometheus::Counter &
    {
        return events->Add({{"kind", kind}});
    }

    // Join target for dashboards; pod names are not stable on Kubernetes.
    void buildInfo(
        const std::string & version, const std::string & worker, const std::string & system, const std::string & features)
    {
        prometheus::BuildGauge()
            .Name("nix_grpc_build_info")
            .Help("Constant 1, labelled with daemon version, --worker-name, system and system-features")
            .Register(*registry)
            .Add({{"version", version}, {"worker", worker}, {"system", system}, {"features", features}})
            .Set(1);
    }

    void buildSlots(unsigned count)
    {
        prometheus::BuildGauge()
            .Name("nix_grpc_build_slots")
            .Help("Configured concurrent builds (--max-jobs)")
            .Register(*registry)
            .Add({})
            .Set(count);
    }

    void unavailable(std::string_view reason, bool holds) const
    {
        unavailableFam->Add({{"reason", std::string(reason)}}).Set(holds ? 1 : 0);
    }
    [[nodiscard]] auto unavailableNow(std::string_view reason) const -> double
    {
        return unavailableFam->Add({{"reason", std::string(reason)}}).Value();
    }

    void schedQueued(size_t count) const
    {
        schedQueuedGauge->Set(static_cast<double>(count));
    }
    // Seconds from enqueue to assignment.
    // The three below are for hot paths: Add() takes a lock and builds a
    // histogram to look one up, so callers keep what they get.
    auto queueWait(std::string_view system) -> prometheus::Histogram &
    {
        return queueSeconds->Add({{"system", std::string(system)}}, buckets);
    }

    // Not part of queueWait: a derivation is queued only after its lookup.
    auto lookupStage(const char * stage) -> prometheus::Histogram &
    {
        return lookupSeconds->Add({{"stage", stage}}, buckets);
    }

    // How long a lookup takes depends on how much it asks about.
    auto lookupSize(const char * result) -> prometheus::Histogram &
    {
        static const prometheus::Histogram::BucketBoundaries counts{1, 3, 10, 30, 100, 300, 1000, 3000, 10000};
        return lookupKeys->Add({{"result", result}}, counts);
    }

    // What one build fetched before it started.
    struct Inputs
    {
        size_t wanted = 0;
        size_t fetched = 0;
        uint64_t bytes = 0;
        double seconds = 0;
    };

    void inputs(const Inputs & counted)
    {
        inputsCtr->Add({{"state", "local"}}).Increment(static_cast<double>(counted.wanted - counted.fetched));
        inputsCtr->Add({{"state", "fetched"}}).Increment(static_cast<double>(counted.fetched));
        inputBytesCtr->Increment(static_cast<double>(counted.bytes));
        inputSeconds->Add({}, buckets).Observe(counted.seconds);
    }
    [[nodiscard]] auto schedQueuedNow() const -> double
    {
        return schedQueuedGauge->Value();
    }
    void schedWorkers(size_t count) const
    {
        schedWorkersGauge->Set(static_cast<double>(count));
    }
    void schedRested(size_t count) const
    {
        schedRestedGauge->Set(static_cast<double>(count));
    }
    [[nodiscard]] auto schedWorkersNow() const -> double
    {
        return schedWorkersGauge->Value();
    }
    void schedLeader(bool leader) const
    {
        schedLeaderGauge->Set(leader ? 1 : 0);
    }
    [[nodiscard]] auto schedSystem(const std::string & system, const std::string & features, const std::string & kind, size_t count) const
        -> prometheus::Gauge *
    {
        auto * gauge = &schedSystemFam->Add({{"system", system}, {"features", features}, {"kind", kind}});
        gauge->Set(static_cast<double>(count));
        return gauge;
    }
    void schedSystemRemove(prometheus::Gauge * gauge) const
    {
        schedSystemFam->Remove(gauge);
    }
    // The nix_grpc_sched_system series with these labels, if exported.
    [[nodiscard]] auto schedSystemNow(std::string_view system, std::string_view features, std::string_view kind) const
        -> std::optional<double>
    {
        for (const auto & family : schedSystemFam->Collect()) {
            for (const auto & metric : family.metric) {
                auto const has = [&](std::string_view name, std::string_view value) -> bool {
                    return std::ranges::any_of(metric.label, [&](const prometheus::ClientMetric::Label & label) -> bool {
                        return label.name == name && label.value == value;
                    });
                };
                if (has("system", system) && has("features", features) && has("kind", kind)) {
                    return metric.gauge.value;
                }
            }
        }
        return std::nullopt;
    }

    void schedClients(int delta) const
    {
        sched->Add({{"kind", "clients"}}).Increment(delta);
    }

    // `listen` empty: keep counting but do not serve /metrics.
    explicit Metrics(const std::string & listen)
    {
        if (!listen.empty()) {
            exposer = std::make_unique<prometheus::Exposer>(listen);
            exposer->RegisterCollectable(registry);
        }
    }

    void countRpc(const std::string & method, const std::string & commonName)
    {
        rpcs->Add({{"method", method}, {"cn", commonName}}).Increment();
    }

    void countDenied(const std::string & method, const std::string & reason)
    {
        denied->Add({{"method", method}, {"reason", reason}}).Increment();
    }

    void countTunnelBytes(const std::string & commonName, uint64_t bytesIn, uint64_t bytesOut)
    {
        tunnelBytes->Add({{"direction", "in"}, {"cn", commonName}}).Increment(static_cast<double>(bytesIn));
        tunnelBytes->Add({{"direction", "out"}, {"cn", commonName}}).Increment(static_cast<double>(bytesOut));
    }

    void countNarBytes(const std::string & direction, const std::string & commonName, uint64_t bytes)
    {
        narBytes->Add({{"direction", direction}, {"cn", commonName}}).Increment(static_cast<double>(bytes));
    }
};

} // namespace nixgrpc
