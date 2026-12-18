# Helm chart in k3s. Workers and envoy run from our images, niks3, garage
# and postgres as NixOS services on the node. Workers authenticate to niks3
# with their service account token, and the client uses one for the farm.
# The test builds through the balancer, runs a Job with the client image,
# fills a store to trigger harmonia-gc, and deletes a worker pod mid-build.
{
  pkgs,
  niks3,
  chart,
  dockerWorker,
  dockerLb,
  dockerClient,
  nixPkgs,
  clientModule,
}:
let
  inherit (pkgs) lib;
  niks3Pkgs = niks3.packages.${pkgs.stdenv.hostPlatform.system};
  system = pkgs.stdenv.hostPlatform.system;

  chartTgz =
    pkgs.runCommand "nix-grpc-farm-chart.tgz" { nativeBuildInputs = [ pkgs.kubernetes-helm ]; }
      ''
        cp -r ${chart} chart && chmod -R u+w chart
        helm package chart
        mv nix-grpc-farm-*.tgz $out
      '';

  hostIP = "192.168.1.1";
  nodePort = 30051;
  signingPublicKey = "farm-test-1:RkClDwvfixdOwourBI4UD9hudE3xfU5EBQcMFUVuRV8=";
  niks3Url = "http://${hostIP}:5751";

  # Bearer tokens need TLS on the client side, so the balancer and workers
  # get certificates. SANs cover the NodePort address and the headless
  # Service name envoy dials.
  certs = pkgs.runCommand "k3s-farm-certs" { nativeBuildInputs = [ pkgs.openssl ]; } ''
    mkdir $out && cd $out
    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -keyout ca.key -out ca.crt -subj /CN=farm-ca
    issue() {
      openssl req -newkey rsa:2048 -nodes -keyout $1.key -out $1.csr -subj /CN=$2
      openssl x509 -req -in $1.csr -days 3650 -CA ca.crt -CAkey ca.key -set_serial 0x$(openssl rand -hex 8) \
        -extfile <(printf "subjectAltName=$3") -out $1.crt
    }
    issue lb lb "IP:127.0.0.1,IP:${hostIP},DNS:nix-grpc-farm.farm.svc"
    issue lb-renewed lb "IP:127.0.0.1,IP:${hostIP},DNS:nix-grpc-farm.farm.svc,DNS:renewed.example"
    issue worker worker "DNS:worker,DNS:nix-grpc-farm-scheduler.farm.svc"
  '';

  jobExpr = pkgs.writeText "job.nix" ''
    { tag }:
    let
      mk = name: deps: derivation {
        inherit name;
        system = builtins.currentSystem;
        builder = "/bin/sh";
        args = [ "-c" "echo ''${name}-''${tag} ''${toString deps} > $out" ];
      };
      a = mk "k3s-a" [ ];
      b = mk "k3s-b" [ a ];
    in
    mk "k3s-top" [ a b ]
  '';
  nfbFlake = pkgs.writeText "flake.nix" ''
    {
      outputs = _: {
        checks.${system}.t = derivation {
          name = "nfb-ci";
          system = "${system}";
          builder = "/bin/sh";
          args = [ "-c" "echo > $out" ];
        };
      };
    }
  '';
  slowExpr = pkgs.writeText "slow.nix" ''
    { tag }:
    derivation {
      name = "slow-''${tag}";
      system = builtins.currentSystem;
      builder = "/bin/sh";
      args = [ "-c" "read -t 20 x < /dev/zero; echo > $out" ];
    }
  '';
  groupName = lib.replaceStrings [ "_" ] [ "-" ] system;
  # The pod spec from docs/kubernetes.md "Connect CI jobs in the cluster".
  ciJob = (pkgs.formats.json { }).generate "ci-job.json" {
    apiVersion = "batch/v1";
    kind = "Job";
    metadata = {
      name = "ci";
      namespace = "ci";
    };
    spec = {
      backoffLimit = 0;
      template.spec = {
        serviceAccountName = "builder";
        restartPolicy = "Never";
        containers = [
          {
            name = "build";
            image = "${dockerClient.imageName}:${dockerClient.imageTag}";
            env = [
              {
                name = "FARM";
                value = "grpc://nix-grpc-farm.farm.svc:50051?token-file=/var/run/secrets/nix-grpc-farm/token&ca-cert=/var/run/secrets/nix-grpc-farm/ca.crt";
              }
              {
                name = "NIX_CONFIG";
                value = ''
                  substituters = ${niks3Url}
                  trusted-public-keys = ${signingPublicKey}
                '';
              }
            ];
            command = [
              "bash"
              "-euc"
              ''
                nix build -L --store "$FARM" --eval-store auto -f /job/job.nix --argstr tag ci
                cp /job/flake.nix /tmp && cd /tmp && git init -q && git add flake.nix
                nix-fast-build --store "$FARM" --no-download --skip-cached
                out=$(nix eval --raw .#checks.${system}.t.outPath)
                if test -e "$out"; then echo "$out was downloaded" >&2; exit 1; fi
              ''
            ];
            volumeMounts = [
              {
                name = "nix-grpc-farm";
                mountPath = "/var/run/secrets/nix-grpc-farm";
                readOnly = true;
              }
              {
                name = "job";
                mountPath = "/job";
              }
            ];
          }
        ];
        volumes = [
          {
            name = "nix-grpc-farm";
            projected.sources = [
              {
                serviceAccountToken = {
                  audience = "nix-grpc-farm";
                  path = "token";
                };
              }
              {
                configMap = {
                  name = "nix-grpc-farm-ca";
                  items = [
                    {
                      key = "ca.crt";
                      path = "ca.crt";
                    }
                  ];
                };
              }
            ];
          }
          {
            name = "job";
            configMap.name = "job";
          }
        ];
      };
    };
  };
  # rollout()'s positive control (testScript): its first container is
  # killed for its liveness probe; a restarted one marks itself alive, and
  # only then is it Ready. The probes only read the mark.
  probeControl = (pkgs.formats.json { }).generate "probe-control.json" {
    apiVersion = "apps/v1";
    kind = "Deployment";
    metadata = {
      name = "probe-control";
      namespace = "farm";
    };
    spec = {
      replicas = 1;
      selector.matchLabels.app = "probe-control";
      template = {
        metadata.labels.app = "probe-control";
        spec = {
          containers = [
            {
              name = "main";
              image = "${dockerWorker.imageName}:${dockerWorker.imageTag}";
              imagePullPolicy = "Never";
              command = [
                "/bin/sh"
                "-c"
                "if [ -e /s/once ]; then : > /s/alive; else : > /s/once; fi; exec sleep 100000"
              ];
              livenessProbe = {
                exec.command = [
                  "/bin/sh"
                  "-c"
                  "[ -e /s/alive ]"
                ];
                periodSeconds = 1;
                failureThreshold = 1;
                # Not the default 1 s: a later run timed out would be a
                # second kill.
                timeoutSeconds = 60;
              };
              readinessProbe = {
                exec.command = [
                  "/bin/sh"
                  "-c"
                  "[ -e /s/alive ]"
                ];
                periodSeconds = 1;
              };
              volumeMounts = [
                {
                  name = "s";
                  mountPath = "/s";
                }
              ];
            }
          ];
          volumes = [
            {
              name = "s";
              emptyDir = { };
            }
          ];
          terminationGracePeriodSeconds = 1;
        };
      };
    };
  };
  chartValues = {
    image = {
      repository = dockerWorker.imageName;
      tag = dockerWorker.imageTag;
    };
    lbImage = {
      repository = dockerLb.imageName;
      tag = dockerLb.imageTag;
    };
    niks3 = {
      serverURL = niks3Url;
      cacheURL = niks3Url;
      # From a Secret, as for a signing key made outside the chart.
      publicKeysFrom.secretKeyRef = {
        name = "niks3-signing";
        key = "public_key";
      };
      auth.serviceAccountToken.enabled = true;
    };
    # The VM has no route to cache.nixos.org and every build would wait for
    # its lookup to time out.
    upstreamCaches = {
      urls = [ ];
      publicKeys = [ ];
    };
    auth.workloadIdentity = {
      enabled = true;
      allowedServiceAccounts = [ "ci:builder" ];
    };
    tls = {
      clientCA.existingSecret = "farm-ca";
      lb.existingSecret = "farm-lb-tls";
      worker.existingSecret = "farm-worker-tls";
      worker.serverName = "worker";
    };
    workers.${groupName} = {
      inherit system;
      replicas = 2;
      maxJobs = 2;
      minFree = "500M";
    };
    gc = {
      ensureFree = "2G";
      interval = 10;
    };
    lb = {
      replicas = 1;
      healthCheckInterval = "1s";
      service = {
        type = "NodePort";
        inherit nodePort;
      };
    };
    logLevel = "debug";
    # Above the slow build (20 s) so a pod delete can drain it.
    terminationGracePeriodSeconds = 60;
  };
in
pkgs.testers.runNixOSTest {
  name = "nix-grpc-farm-k3s";
  # checks.helm lints these without booting a VM.
  passthru = { inherit chartValues; };
  globalTimeout = 1200;

  nodes.machine =
    { config, ... }:
    {
      imports = [
        clientModule
        (import ./lib/niks3-node.nix {
          inherit pkgs niks3;
          listenHost = hostIP;
          apiToken = "farm-token-that-is-at-least-36-characters-long";
        })
      ];
      virtualisation = {
        memorySize = 4096;
        cores = 4;
        diskSize = 16384;
      };
      networking.firewall.enable = false;
      assertions = [
        {
          assertion = config.networking.primaryIPAddress == hostIP;
          message = "hostIP";
        }
      ];
      nix.package = nixPkgs.nix-everything;
      nix.settings = {
        experimental-features = [ "nix-command" ];
        substituters = lib.mkForce [ ];
        trusted-public-keys = [ signingPublicKey ];
      };
      programs.nix-grpc-store.enable = true;
      environment.systemPackages = [
        pkgs.kubectl
        pkgs.grpc-health-probe
        pkgs.openssl
      ];
      environment.sessionVariables.KUBECONFIG = "/etc/rancher/k3s/k3s.yaml";

      services.niks3 = {
        # What the niks3 chart's workloadIdentity helper renders, pointed at
        # k3s from outside the cluster.
        oidc.allowInsecure = true;
        oidc.providers.kubernetes = {
          audience = "niks3";
          jwksUrl = "https://127.0.0.1:6443/openid/v1/jwks";
          caFile = "/run/niks3-k8s-ca.crt";
          bearerTokenFile = "/run/niks3-k8s-token";
          boundSubject = [ "system:serviceaccount:farm:nix-grpc-farm" ];
          scopes = [ "write" ];
        };
      };
      # niks3 reads the issuer from a k8s token and the API server CA. In a
      # pod both come from the service account mount.
      systemd.services.niks3 = {
        after = [ "k3s.service" ];
        serviceConfig.ExecStartPre = [
          "+${pkgs.writeShellScript "k8s-token" ''
            until ${pkgs.kubectl}/bin/kubectl --kubeconfig /etc/rancher/k3s/k3s.yaml -n kube-system create token default > /run/niks3-k8s-token 2>/dev/null \
                && [ -s /run/niks3-k8s-token ] \
                && install -m0644 /var/lib/rancher/k3s/server/tls/server-ca.crt /run/niks3-k8s-ca.crt; do
              sleep 2
            done
          ''}"
        ];
        serviceConfig.TimeoutStartSec = "infinity";
      };

      # rollout() reads kubelet's probe kills from its journal: keep them all.
      systemd.services.k3s.serviceConfig.LogRateLimitIntervalSec = 0;
      services.k3s = {
        enable = true;
        role = "server";
        extraFlags = [
          # The gc subtest fills the disk on purpose.
          "--kubelet-arg=eviction-hard=nodefs.available<1%,imagefs.available<1%"
          # A changed Secret reaches its volume within this, a minute by default.
          "--kubelet-arg=sync-frequency=5s"
          # kubelet logs each probe kill at level 2 (rollout).
          "--vmodule=kuberuntime_manager=2"
        ];
        disable = [
          "traefik"
          "metrics-server"
          "local-storage"
        ];
        images = [
          config.services.k3s.package.airgap-images
          dockerWorker
          dockerLb
          dockerClient
        ];
        manifests.ci.content = [
          {
            apiVersion = "v1";
            kind = "Namespace";
            metadata.name = "ci";
          }
          {
            apiVersion = "v1";
            kind = "Namespace";
            metadata.name = "farm";
          }
          {
            apiVersion = "v1";
            kind = "ServiceAccount";
            metadata = {
              name = "builder";
              namespace = "ci";
            };
          }
        ];
        autoDeployCharts.nix-grpc-farm = {
          package = chartTgz;
          targetNamespace = "farm";
          values = chartValues;
        };
      };
    };

  testScript = ''
    ${import ./lib/waits.nix}
    import json
    import re
    def kubectl(args: str) -> str:
        return machine.succeed("kubectl -n farm " + args)
    def pod_ip(selector: str) -> str:
        return kubectl(f"get pod {selector} -o jsonpath='{{.items[0].status.podIP}}{{.status.podIP}}'").strip()
    def listing(args: str):
        # kubectl's JSON, through the shared directory: execute's output
        # comes over a QEMU virtconsole, which drops what the driver does
        # not take in time (hw/char/virtio-console.c, flush_buf), and a
        # listing runs to 100 KB. None if kubectl fails.
        status, _ = machine.execute(f"kubectl -n farm {args} -o json > /tmp/shared/listing.json", timeout=None)
        return json.loads((machine.shared_dir / "listing.json").read_text())["items"] if status == 0 else None
    def copy_probe_kills() -> None:
        # The follower (below) writes into /run; each look copies its
        # files into the shared directory with short writes, as listing()
        # does. Its own writes there, through a descriptor held for the
        # whole test, failed now and then with EBADF. The end first: once
        # it is there, the other two are complete.
        status, out = machine.execute(
            "{ if [ -e /run/probe-kills.end ]; then cp /run/probe-kills.end /tmp/shared/; fi; cp /run/probe-kills /run/probe-kills.err /tmp/shared/; } 2>&1",
            timeout=None,
        )
        if status != 0:
            raise RequestedAssertionFailed(f"copying rollout()'s record of probe kills into the shared directory failed with status {status}: {out!r}")
    def probe_kills() -> dict[tuple[str, str], list[str]]:
        # The containers kubelet killed for a probe, by ID, per (pod,
        # container), in the order of its lines in probe-kills (below).
        # Fails once the follower that writes them has ended.
        copy_probe_kills()
        end = machine.shared_dir / "probe-kills.end"
        if end.exists():
            err = machine.shared_dir / "probe-kills.err"
            said = err.read_text(errors="replace").strip() if err.exists() else ""
            raise RequestedAssertionFailed(f"the follower of k3s.service's journal, rollout()'s record of probe kills, ended with status {end.read_text().strip()}: {said!r}")
        kills = machine.shared_dir / "probe-kills"
        killed: dict[tuple[str, str], list[str]] = {}
        for line in (kills.read_text(errors="replace") if kills.exists() else "").splitlines():
            m = re.search(r'containerName="([^"]*)" containerStatusID=\{"Type":"[^"]*","ID":"([^"]*)"\} pod="farm/([^"]*)" containerMessage="Container [^"]* failed (liveness|startup) probe', line)
            if m and m[2] not in killed.setdefault((m[3], m[1]), []):
                killed[(m[3], m[1])].append(m[2])
        return killed
    def rollout(deployment: str) -> None:
        # Complete as `rollout status` judges it (its spec seen, every
        # replica updated and available, none old), without its progress
        # deadline. The chart's helm-install Job creates it first.
        # The status can predate a pod's deletion, so as many pods as it
        # has replicas must also be Ready and not being deleted.
        # A container of its pods that exited (restarted, crash looping, or
        # an init container that failed) never makes it complete: that
        # fails it, after dump(). Not one that kubelet killed for a failed
        # liveness or startup probe: those time out in wall time, which a
        # starved run can overrun, so such a restart is waited out. Its
        # record is kubelet's log line for the kill (probe-kills, below),
        # which the restart can show before. So a restart with no such
        # line is waited on while its last exit can be a probe kill, and
        # fails the rollout once it cannot; one whose line never comes
        # ends at the test's bound.
        fields = "{.metadata.generation} {.status.observedGeneration} {.spec.replicas} {.status.replicas} {.status.updatedReplicas} {.status.availableReplicas}"
        labels = "{{range $k, $v := .spec.selector.matchLabels}}{{$k}}={{$v}},{{end}}"
        def killable(spec, status) -> bool:
            # A container without a liveness or startup probe is never
            # killed for one. containerd sets the reason, OOMKilled or
            # else Completed (exit 0) or Error; kubelet adds none for a
            # probe. The kill is SIGTERM, then SIGKILL after the grace
            # period: 143 or 137, or the program's own exit on SIGTERM,
            # 0 for envoy, nix-daemon and nix-grpc-daemon.
            t = (status.get("lastState") or {}).get("terminated")
            return ("livenessProbe" in spec or "startupProbe" in spec) and (
                t is None or (t.get("reason") != "OOMKilled" and t.get("exitCode") in (0, 137, 143))
            )
        def complete() -> bool:
            # Its first look: the record's follower has not ended.
            probe_kills()
            status, out = machine.execute(f"kubectl -n farm get deployment {deployment} -o jsonpath='{fields}'", timeout=None)
            f = out.split()
            done = status == 0 and len(f) == 6 and f[0] == f[1] and f[2] == f[3] == f[4] == f[5]
            # Read after the status, so a restart or deletion before it is seen.
            status, sel = machine.execute(f"kubectl -n farm get deployment {deployment} -o go-template='{labels}'", timeout=None)
            if status != 0 or not sel.strip(","):
                return False
            pods = listing(f"get pods -l {sel.strip(',')}")
            if pods is None:
                return False
            specs = {(p["metadata"]["name"], c["name"]): c for p in pods for c in p["spec"].get("initContainers", []) + p["spec"]["containers"]}
            inits = {(p["metadata"]["name"], c["name"]) for p in pods for c in p["spec"].get("initContainers", [])}
            restarts = {
                (p["metadata"]["name"], c["name"]): c
                for p in pods
                for c in p.get("status", {}).get("initContainerStatuses", []) + p.get("status", {}).get("containerStatuses", [])
                if c["restartCount"] > 0
            }
            if restarts:
                # Each restart leaves one stopped container, so the
                # restarts are all kills once as many of the stopped ones
                # have a line, the last stopped one among them. kubelet
                # logs a line before its kill and the follower keeps their
                # order, so only the lines up to the last stopped one's
                # count: any after it are for containers killed later (the
                # running one, which may have its line before it stops, or
                # one after it), and explain none of these restarts.
                killed = probe_kills()
                def last(c) -> str:
                    return (((c.get("lastState") or {}).get("terminated") or {}).get("containerID") or "").partition("://")[2]
                def explained(k, c) -> int:
                    ids = killed.get(k, [])
                    return ids.index(last(c)) + 1 if last(c) in ids else 0
                unexplained = [k for k, c in restarts.items() if explained(k, c) < c["restartCount"]]
                # Fails at once when the last stopped container has no line
                # and its exit cannot be a probe kill, or is an init
                # container's: kubelet logs no line when it kills a sidecar
                # for a probe (kuberuntime_container.go), so nothing would
                # explain its restart. And when the last stopped one has its
                # line but too few others do: kubelet logs each line before
                # its kill, and the follower keeps their order, so an older
                # one with no line by now was no probe kill.
                exited = {
                    k: restarts[k]["restartCount"] for k in unexplained
                    if last(restarts[k]) in killed.get(k, []) or k in inits or not killable(specs[k], restarts[k])
                }
                if exited:
                    dump()
                    raise RequestedAssertionFailed(f"a container of deployment {deployment} exited before it rolled out: restarts {exited}")
                if unexplained:
                    return False
            ready = [
                p for p in pods
                if "deletionTimestamp" not in p["metadata"]
                and any(c["type"] == "Ready" and c["status"] == "True" for c in p.get("status", {}).get("conditions", []))
            ]
            return done and len(ready) == int(f[2])
        wait_until(f"deployment {deployment} rolled out", complete)
    def dump() -> None:
        machine.execute(
            "{ kubectl get pods -A; kubectl get events -A --sort-by=.lastTimestamp | tail -40;"
            " kubectl -n kube-system logs -l batch.kubernetes.io/job-name=helm-install-nix-grpc-farm --tail=40;"
            " kubectl -n farm describe pods | tail -80;"
            " kubectl -n farm logs -l app.kubernetes.io/component=worker --all-containers --prefix --tail=30;"
            " kubectl -n farm logs -l app.kubernetes.io/component=scheduler --tail=30; } >&2")

    wait_unit(machine, "k3s.service")
    # kubelet's probe kills, for rollout(): its line for each
    # (kuberuntime_manager.go, "Message for Container of pod", logged for
    # its kills only; probe_kills() picks the probe kills by their
    # wording), followed from the journal's start into /run, where the
    # journal's rotation cannot take them; probe_kills() copies them into
    # the shared directory. Its end,
    # with its status and what journalctl and grep said, fails rollout()
    # at its next look. grep reads every byte as text (LC_ALL=C, -a), so an
    # invalid UTF-8 byte or a NUL in a line does not end it.
    machine.succeed(
        "rm -f /tmp/shared/probe-kills /tmp/shared/probe-kills.end /tmp/shared/probe-kills.err /run/probe-kills.end /run/probe-kills.new;"
        + " : > /run/probe-kills; : > /run/probe-kills.err;"
        + " { r=0; journalctl -f -n all -o cat -u k3s.service 2>> /run/probe-kills.err | LC_ALL=C grep -a --line-buffered 'Message for Container of pod' >> /run/probe-kills 2>> /run/probe-kills.err || r=$?;"
        + " echo $r > /run/probe-kills.new; mv /run/probe-kills.new /run/probe-kills.end; } </dev/null >/dev/null 2>&1 &"
    )
    # Pods wait in ContainerCreating until these exist.
    wait_succeeds(machine, "kubectl get ns farm")
    kubectl("create secret tls farm-lb-tls --cert=${certs}/lb.crt --key=${certs}/lb.key")
    kubectl("create secret tls farm-worker-tls --cert=${certs}/worker.crt --key=${certs}/worker.key")
    kubectl("create secret generic farm-ca --from-file=ca.crt=${certs}/ca.crt")
    kubectl("create secret generic niks3-signing --from-literal=public_key=${signingPublicKey}")
    machine.succeed("kubectl apply -f ${probeControl}")

    with subtest("rollout() reads a probe kill from kubelet's line"):
        # rollout()'s positive control, before any rollout relies on the
        # record: a change in kubelet's line fails here, at once, rather than
        # leaving every probe kill unexplained until the test's bound.
        kills = machine.shared_dir / "probe-kills"
        wait_until(
            "kubelet's line for the probe kill of probe-control",
            lambda: probe_kills() is not None and kills.exists() and "probe-control-" in kills.read_text(errors="replace"),
        )
        parsed = [k for k in probe_kills() if k[0].startswith("probe-control-")]
        assert parsed, f"rollout() does not parse kubelet's line: {kills.read_text(errors='replace')}"
        # Its line explains its restart, which rollout() must have seen:
        # the pod is Ready only in a restarted container.
        rollout("probe-control")
        control_restarts = kubectl("get pods -l app=probe-control -o jsonpath='{.items[*].status.containerStatuses[*].restartCount}'").split()
        assert control_restarts and all(int(r) >= 1 for r in control_restarts), f"probe-control rolled out before its restart: {control_restarts}"
        kubectl("delete deployment probe-control")

    with subtest("chart deploys and workers become Ready"):
        for d in ["lb", "scheduler", "worker-${groupName}"]:
            rollout(f"nix-grpc-farm-{d}")
        wait_unit(machine, "niks3.service")
        # envoy has health-checked both workers and the scheduler
        lb_ip = pod_ip("-l app.kubernetes.io/component=lb")
        wait_succeeds(
            machine,
            f"test $(curl -sf {lb_ip}:9901/stats/prometheus | grep -v '^#' | grep '^envoy_cluster_membership_healthy' | grep -v 'envoy_cluster_name=\"admin\"' | awk '{{s+=$2}} END {{print s+0}}') -ge 3",
        )
        # The admin API is not reachable from the pod network.
        machine.fail(f"curl -sf {lb_ip}:9901/clusters")
        sched_ip = pod_ip("-l app.kubernetes.io/component=scheduler")
        wait_succeeds(machine, f"curl -sf http://{sched_ip}:9464/metrics | grep -qx 'nix_grpc_sched{{kind=\"workers\"}} 2'")

    pods = kubectl("get pods -l app.kubernetes.io/component=worker --field-selector=status.phase=Running -o jsonpath='{.items[*].metadata.name}'").split()
    assert len(pods) == 2, pods

    with subtest("workers trust the cache's key from niks3.publicKeysFrom"):
        # A worker without it would rebuild what the cache has, not fail.
        for pod in pods:
            keys = kubectl(f"exec {pod} -c nix-daemon -- nix config show trusted-public-keys").split()
            assert "${signingPublicKey}" in keys, (pod, keys)

    machine.succeed("kubectl -n ci create token builder --audience nix-grpc-farm > /tmp/builder.jwt")
    store = "grpc://127.0.0.1:${toString nodePort}?ca-cert=${certs}/ca.crt&token-file=/tmp/builder.jwt"
    def build(expr: str, tag: str) -> str:
        return machine.succeed(f"nix build -L --store '{store}' --eval-store auto -f {expr} --argstr tag {tag} 2>&1")
    def out_path(expr: str, tag: str) -> str:
        return machine.succeed(f"nix eval --raw -f {expr} --argstr tag {tag} outPath").strip()

    with subtest("build through the balancer lands in the cache"):
        build("${jobExpr}", "t1")
        top = out_path("${jobExpr}", "t1")
        machine.fail(f"test -e {top}")
        machine.succeed(f"nix copy --from ${niks3Url} {top} && grep k3s-top-t1 {top}")
        # --worker-name from the downward API
        out = build("${jobExpr}", "t2")
        assert "machine/nix-grpc-farm-worker-" in out, out

    with subtest("a Job with the client image builds through the farm with its service account"):
        machine.succeed("kubectl -n ci create configmap nix-grpc-farm-ca --from-file=ca.crt=${certs}/ca.crt")
        machine.succeed("kubectl -n ci create configmap job --from-file=job.nix=${jobExpr} --from-file=flake.nix=${nfbFlake}")
        machine.succeed("kubectl apply -f ${ciJob}")
        try:
            # Complete or Failed, whichever comes first.
            wait_succeeds(machine, "kubectl -n ci get job ci -o jsonpath='{.status.conditions[*].type}' | grep -qE 'Complete|Failed'")
            machine.succeed("kubectl -n ci get job ci -o jsonpath='{.status.succeeded}' | grep -qx 1")
        finally:
            machine.execute("kubectl -n ci logs job/ci >&2")
        machine.succeed(f"curl -sf ${niks3Url}/{out_path('${jobExpr}', 'ci').removeprefix('/nix/store/').split('-')[0]}.narinfo > /dev/null")

    with subtest("a renewed balancer certificate is served without a rollout"):
        kubectl("create secret tls farm-lb-tls --cert=${certs}/lb-renewed.crt --key=${certs}/lb-renewed.key --dry-run=client -o yaml | kubectl -n farm apply -f -")
        lb_pod = kubectl("get pods -l app.kubernetes.io/component=lb -o jsonpath='{.items[0].metadata.name}'")
        wait_succeeds(machine, f"kubectl -n farm exec {lb_pod} -- cat /etc/envoy/tls/lb/tls.crt | openssl x509 -noout -ext subjectAltName | grep -q renewed.example")
        wait_succeeds(
            machine,
            "openssl s_client -connect 127.0.0.1:${toString nodePort} </dev/null 2>/dev/null "
            "| openssl x509 -noout -ext subjectAltName | grep -q renewed.example",
        )
        build("${jobExpr}", "t-renewed")

    with subtest("metrics carry build_info"):
        machine.succeed(f"curl -sf http://{pod_ip(pods[0])}:9464/metrics | grep -E 'nix_grpc_build_info\\{{.*worker=\"machine/{pods[0]}\"'")

    with subtest("harmonia-gc frees space and the worker stays Ready"):
        pod = pods[0]
        def sh(container: str, cmd: str) -> str:
            return kubectl(f"exec {pod} -c {container} -- sh -c {shlex.quote(cmd)}")
        # emptyDir sizeLimit is not a filesystem, so gc sees the node's disk.
        # Garbage for gc to find, then leave ~1G free: below ensureFree (2G), above minFree (500M).
        avail = int(sh("gc", "df -B1 /nix/store | awk 'NR==2 {print $4}'"))
        sh("nix-daemon", "for i in 1 2 3; do echo $i > /tmp/g$i; nix-store --add /tmp/g$i; done")
        runs = int(kubectl(f"logs {pod} -c gc | grep -c 'store paths deleted' || true"))
        sh("gc", f"fallocate -l {avail - 1024**3} /nix/fill")
        wait_stream(machine, f"kubectl -n farm logs -f {pod} -c gc", "store paths deleted", more_than=runs)
        sh("gc", "rm /nix/fill")
        ready = kubectl(f"get pod {pod} -o jsonpath='{{.status.conditions[?(@.type==\"Ready\")].status}}'").strip()
        assert ready == "True", ready
        sh("gc", "command -v nix-daemon && command -v niks3")  # tools survived gc

    with subtest("losing the balancer mid-build: the client reconnects and the build succeeds"):
        machine.succeed(f"systemd-run --unit vialb nix build -L --store '{store}' --eval-store auto -f ${slowExpr} --argstr tag lb1")
        wait_succeeds(machine, "journalctl -u vialb | grep -q \"building '/nix/store/.*-slow-lb1.drv'\"", clients=[(machine, "vialb")])
        kubectl("delete pod -l app.kubernetes.io/component=lb --wait=false")
        wait_until("vialb ended", lambda: ended(machine, "vialb"))
        machine.succeed("systemctl show -p Result --value vialb | grep -qx success || { journalctl -u vialb >&2; false; }")
        rollout("nix-grpc-farm-lb")

    with subtest("deleting a worker pod mid-build drains it: the build finishes there and publishes"):
        machine.succeed(f"systemd-run --unit slow nix build -L --store '{store}' --eval-store auto -f ${slowExpr} --argstr tag s1")
        def holder() -> str | None:
            # [2] keeps the probe from matching itself.
            return next((p for p in pods if machine.execute(f"kubectl -n farm exec {p} -c nix-daemon -- pgrep -f 'read -t [2]0 x'", timeout=None)[0] == 0), None)
        wait_until("a worker pod to run the slow build", lambda: holder() is not None, clients=[(machine, "slow")])
        busy = holder()
        assert busy is not None
        kubectl(f"delete pod {busy} --wait=false")
        # The worker has its SIGTERM and drains; its build still runs after.
        wait_stream(machine, f"kubectl -n farm logs -f {busy} -c nix-grpc-daemon", "event=draining( |$)")
        assert holder() == busy, "pod delete killed the build instead of draining"
        wait_until("slow ended", lambda: ended(machine, "slow"))
        machine.succeed("systemctl show -p Result --value slow | grep -qx success || { journalctl -u slow >&2; false; }")
        machine.fail("journalctl -u slow | grep -q 'asking the scheduler again'")
        narinfo = out_path("${slowExpr}", "s1").removeprefix("/nix/store/").split("-")[0] + ".narinfo"
        machine.succeed(f"curl -sf ${niks3Url}/{narinfo} > /dev/null")
  '';
}
