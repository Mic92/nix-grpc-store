# Multi-node end to end: niks3 + S3, two builder nodes (both may
# schedule, niks3 picks one) behind envoy, a CI client using the build hook and an OIDC
# developer.
{
  pkgs,
  nixPkgs,
  module,
  niks3,
  mockOidc,
  e2eTests,
}:

let
  inherit (pkgs) lib;
  system = pkgs.stdenv.hostPlatform.system;
  apiToken = "farm-token-that-is-at-least-36-characters-long";
  tokenFile = pkgs.writeText "niks3-token" apiToken;
  signingPublicKey = "farm-test-1:RkClDwvfixdOwourBI4UD9hudE3xfU5EBQcMFUVuRV8=";
  niks3Url = "http://lb:5751";
  niks3Pkgs = niks3.packages.${system};
  # A binary cache outside the farm that the builders substitute from but
  # whose signatures they do not trust. The client fills it.
  offerUrl = "file:///tmp/shared/offer";

  # nixos test framework: nodes get 192.168.1.<n> in attribute-name order.
  ip = {
    client = "192.168.1.1";
    lb = "192.168.1.2";
    worker1 = "192.168.1.3";
    worker2 = "192.168.1.4";
  };

  certs = "/run/test-certs";
  cert = commonName: subjectAltName: { inherit commonName subjectAltName; };

  oidcAudience = "grpc://lb:50051";
  oidcConfig = {
    allow_insecure = true;
    providers.mock = {
      issuer = "http://${ip.lb}:8080/oidc";
      audience = oidcAudience;
      rules = [
        {
          bound_subject = [ "dev:*" ];
          scopes = [ "write" ];
        }
        {
          # worker2's WorkerSession, see schedulerTokenFile below
          bound_subject = [ "node:*" ];
          scopes = [ "admin" ];
        }
      ];
    };
  };

  common = {
    virtualisation.memorySize = 1536;
    imports = [ ./lib/test-certs.nix ];
    # The balancer's server cert comes from a "public" CA that nodes and
    # clients only know through the system trust store, like Let's Encrypt.
    testCerts.cas = [
      "ca"
      "public-ca"
      "foreign-ca"
    ];
    testCerts.trusted = [ "public-ca" ];
    nix.package = nixPkgs.nix-everything;
    nix.settings.experimental-features = [ "nix-command" ];
  };

  worker =
    name:
    { config, ... }:
    {
      imports = [
        common
        module
      ];
      # The recovery test uploads a floating content-addressed derivation.
      nix.settings.experimental-features = [ "ca-derivations" ];
      # Without cache.nixos.org, which the VM cannot reach.
      nix.settings.substituters = lib.mkForce [ config.services.nix-grpc-daemon.niks3.cacheUrl ];
      services.nix-grpc-daemon = {
        enable = true;
        listen = "[::]:50051";
        advertise = "${ip.${name}}:50051";
        # Through the balancer, so builders follow the active scheduler.
        scheduler = "lb:50051";
        logLevel = "debug";
        idleTimeout = null;
        package = config.programs.nix-grpc-store.package;
        metricsListen = "127.0.0.1:9464";
        tls = {
          certFile = "${certs}/${name}.pem";
          keyFile = "${certs}/${name}.key";
          clientCaFile = "${certs}/ca.pem";
        };
        trustedProxies = [ "lb-*" ];
        accessRules = [
          {
            cn = "ci-*";
            role = "trusted";
          }
          {
            cn = "spiffe://farm.test/ci/*";
            role = "trusted";
          }
          {
            # Envoy reads the builder list with its own certificate.
            cn = "lb-*";
            role = "trusted";
          }
          {
            # worker1's WorkerSession by certificate. Worker2's CN has no
            # rule on purpose, it gets in with its OIDC token instead.
            cn = "worker-1";
            role = "trusted";
          }
        ];
        oidc = oidcConfig;
        minFree = "200M";
        niks3 = {
          package = niks3Pkgs.niks3;
          url = niks3Url;
          # Short, so the failed-upload test need not wait out the default.
          pushFlags = [
            "--retry-timeout"
            "3s"
          ];
          tokenFile = toString tokenFile;
          cacheUrl = niks3Url;
          publicKeys = [ signingPublicKey ];
        };
      };
      nix.settings.extra-substituters = [ "${offerUrl}?want-mass-query=true" ];
      programs.nix-grpc-store.enable = true;
      networking.firewall.allowedTCPPorts = [ 50051 ];
      testCerts.neededBy = [ "nix-grpc-daemon.service" ];
    };

  jobExpr = pkgs.writeText "job.nix" ''
    { tag, top ? tag, features ? [ ] }:
    let
      mk' = tag: name: deps: derivation {
        inherit name;
        system = builtins.currentSystem;
        requiredSystemFeatures = features;
        builder = "/bin/sh";
        args = [ "-c" "echo '@nix {\"action\":\"setPhase\",\"phase\":\"farmPhase\"}' >&2; echo LOG-''${name}-''${tag} >&2; echo ''${name}-''${tag} ''${toString deps} > $out" ];
      };
      mk = mk' tag;
      a = mk "farm-a" [ ];
      b = mk "farm-b" [ a ];
    in
    mk' top "farm-top" [ a b ]
  '';
  depExpr = pkgs.writeText "dep.nix" ''
    { tag, salt ? "", inputPath ? null, features ? [ ], jobFeatures ? features }:
    rec {
      input = if inputPath != null then builtins.storePath inputPath else derivation {
        name = "local-input-''${tag}";
        system = builtins.currentSystem;
        requiredSystemFeatures = features;
        builder = "/bin/sh";
        args = [ "-c" "echo ''${tag} > $out" ];
      };
      referrer = derivation {
        name = "refers-to-input-''${tag}";
        system = builtins.currentSystem;
        builder = "/bin/sh";
        args = [ "-c" "echo ''${input} > $out" ];
      };
      job = derivation {
        name = "uses-input-''${tag}''${salt}";
        system = builtins.currentSystem;
        requiredSystemFeatures = jobFeatures;
        builder = "/bin/sh";
        args = [ "-c" "read x < ''${input}; echo $x > $out" ];
      };
    }
  '';
  failExpr = pkgs.writeText "fail.nix" ''
    { tag }:
    derivation {
      name = "fail-''${tag}";
      system = builtins.currentSystem;
      builder = "/bin/sh";
      args = [ "-c" "echo BOOM-''${tag} >&2; exit 1" ];
    }
  '';
  slowExpr = pkgs.writeText "slow.nix" ''
    { tag, unique ? false }:
    derivation {
      name = "slow-''${tag}";
      system = builtins.currentSystem;
      builder = "/bin/sh";
      # Inner sh so a test can pkill it to let the build succeed early.
      args = [
        "-c"
        "/bin/sh -c 'read -t 90 x < /dev/zero'; ''${
          if unique then "read tag < /proc/sys/kernel/random/uuid" else "tag=''${tag}"
        }; echo $tag > $out"
      ];
    }
  '';
in
pkgs.testers.runNixOSTest {
  name = "nix-grpc-farm";
  globalTimeout = 1800;

  # For the vsock device the agent of tests/e2e listens on.
  sshBackdoor.enable = true;
  defaults.virtualisation.qemu.enableSharedMemory = true;
  defaults.imports = [ (import ./lib/e2e-agent.nix { inherit e2eTests; }) ];

  nodes = {
    worker1 = {
      imports = [ (worker "worker1") ];
      testCerts.certs.worker1 = cert "worker-1" "DNS:worker1,DNS:lb,IP:${ip.worker1},URI:spiffe://farm.test/worker/1";
      nix.settings.system-features = [ "vip" ];
      # Rewritten under the running daemon by the max-jobs e2e test.
      nix.extraOptions = "!include /run/nix-max-jobs.conf";
      services.nix-grpc-daemon.workerName = "node-a";
      # With worker2, two builders for a system other than the default.
      services.nix-grpc-daemon.extraSystems = [ "riscv64-linux" ];
    };
    worker2 = {
      imports = [ (worker "worker2") ];
      testCerts.certs.worker2 = cert "worker-2" "DNS:worker2,DNS:lb,IP:${ip.worker2},URI:spiffe://farm.test/worker/2";
      # Pins a build to worker2, like vip does for worker1.
      nix.settings.system-features = [ "w2" ];
      services.nix-grpc-daemon.extraSystems = [ "riscv64-linux" ];
      # Absent at first, then written by the machines subtest.
      services.nix-grpc-daemon.machinesFile = "/run/nix-grpc-machines.json";
      services.nix-grpc-daemon.schedulerTokenFile = "/run/scheduler-token";
      systemd.services.scheduler-token = {
        requiredBy = [ "nix-grpc-daemon.service" ];
        before = [ "nix-grpc-daemon.service" ];
        after = [ "network-online.target" ];
        wants = [ "network-online.target" ];
        serviceConfig.Type = "oneshot";
        serviceConfig.Restart = "on-failure";
        serviceConfig.RestartSec = 1;
        script = "${lib.getExe pkgs.curl} -sfG http://${ip.lb}:8081/issue --data-urlencode 'aud=${oidcAudience}' --data-urlencode sub=node:worker2 -o /run/scheduler-token";
      };
      specialisation.next.configuration.services.nix-grpc-daemon.workerName = "worker2-next";
    };

    lb =
      { config, ... }:
      {
        imports = [
          common
          module
          (import ./lib/niks3-node.nix {
            inherit pkgs niks3 apiToken;
            listenHost = "lb";
          })
        ];
        services.nix-grpc-farm-lb = {
          accessLog = true;
          enable = true;
          systems = [
            system
            "s390x-linux" # no builder offers it
            "riscv64-linux" # both builders offer it
          ];
          scheduler = [
            "${ip.worker1}:50051"
            "${ip.worker2}:50051"
          ];
          healthCheckInterval = "1s";
          tls = {
            certFile = "${certs}/lb.pem";
            keyFile = "${certs}/lb.key";
            clientCaFile = "${certs}/ca.pem";
            upstream = {
              certFile = "${certs}/lb-client.pem";
              keyFile = "${certs}/lb-client.key";
              caFile = "${certs}/ca.pem";
              spiffeId = "spiffe://farm.test/worker/";
            };
          };
        };
        testCerts = {
          createsCas = true;
          neededBy = [ "envoy.service" ];
          certs.lb = cert "lb" "DNS:lb" // { ca = "public-ca"; };
          certs.lb-client = cert "lb-1" "DNS:lb";
          # One test sends requests from here as the CI client.
          certs.ci = cert "ci-1" "DNS:client";
        };
        systemd.services.mock-oidc = {
          wantedBy = [ "multi-user.target" ];
          after = [ "network-online.target" ];
          wants = [ "network-online.target" ];
          serviceConfig.Restart = "on-failure";
          serviceConfig.ExecStart = "${lib.getExe mockOidc} -addr ${ip.lb}:8080 -issue-addr 0.0.0.0:8081";
        };
        networking.firewall.allowedTCPPorts = [
          8080
          8081
          50051
        ];
        environment.systemPackages = [
          pkgs.grpc-health-probe
          pkgs.curl
        ];
      };

    client =
      { ... }:
      {
        imports = [
          common
          module
        ];
        programs.nix-grpc-store.enable = true;
        testCerts.certs = {
          ci = cert "ci-1" "DNS:client";
          stranger = cert "stranger" "DNS:client";
          svid = cert "svid-1" "URI:spiffe://farm.test/ci/one";
          # From a CA nobody in the farm trusts.
          foreign = cert "foreign" "DNS:client" // { ca = "foreign-ca"; };
        };
        nix.settings.substituters = lib.mkForce [ ];
        # build-remote runs inside nix-daemon.service; prove the hook still
        # reaches the balancer with daemon egress filtering on.
        networking.nftables.enable = true;
        networking.nftables.flushRuleset = false;
        nix.firewall.enable = true;
      };
  };

  testScript = ''
    ${import ./lib/e2e.nix { inherit e2eTests; }}
    start_all()
    for n, a in [(client, "${ip.client}"), (lb, "${ip.lb}"), (worker1, "${ip.worker1}"), (worker2, "${ip.worker2}")]:
        n.wait_for_unit("network-addresses-eth1.service")
        n.succeed(f"ip -4 addr show | grep -qF {a}/ || {{ ip -4 addr >&2; false; }}")
    client.wait_for_unit("test-certs.service")
    lb.wait_for_unit("niks3.service")
    lb.wait_for_open_port(5751)
    lb.wait_for_unit("envoy.service")
    lb.wait_for_open_port(50051)
    for w in [worker1, worker2]:
        w.systemctl("start nix-grpc-daemon.service")

    env = {
        "NGS_WORKER1_IP": "${ip.worker1}",
        "NGS_WORKER2_IP": "${ip.worker2}",
        "NGS_SYSTEM": "${system}",
        "NGS_CERTS": "${certs}",
        "NGS_OIDC_AUDIENCE": "${oidcAudience}",
        "NGS_SIGNING_PUBKEY": "${signingPublicKey}",
        "NGS_NIKS3_URL": "${niks3Url}",
        "NGS_NIKS3_PUSH": "${lib.getExe niks3Pkgs.niks3} push --server-url ${niks3Url} --auth-token-path ${tokenFile}",
        "NGS_OFFER_URL": "${offerUrl}",
        "NGS_JOB_EXPR": "${jobExpr}",
        "NGS_DEP_EXPR": "${depExpr}",
        "NGS_FAIL_EXPR": "${failExpr}",
        "NGS_SLOW_EXPR": "${slowExpr}",
    }
    nodes = {"client": client, "lb": lb, "worker1": worker1, "worker2": worker2}

    with subtest("extraSystems are advertised"):
        # Either worker may hold the scheduler role.
        def advertised(last_try: bool) -> bool:
            return any(
                w.execute("journalctl -u nix-grpc-daemon -o cat | grep worker_hello | grep '${ip.worker2}' | grep -q riscv64-linux")[0] == 0
                for w in [worker1, worker2]
            )
        retry(advertised, timeout_seconds=60)

    with subtest("a builder reads its machines file again when it changes"):
        # One machine of a system no test builds for, so that it bounds nothing here.
        worker2.succeed("echo '{\"machines\": [{\"systems\": {\"s390x-linux\": []}, \"jobs\": 1}]}' > /run/nix-grpc-machines.json")
        worker2.wait_until_succeeds("journalctl -u nix-grpc-daemon -o cat | grep 'event=machines count=1'", timeout=60)
        worker2.succeed("echo '{\"machines\": []}' > /run/nix-grpc-machines.json")
        worker2.wait_until_succeeds("journalctl -u nix-grpc-daemon -o cat | grep 'event=machines count=0 error=\"\"'", timeout=60)

    with subtest("independent builds"):
        run_e2e(nodes, env, "farm::independent::", "--test-threads=3")

    with subtest("scheduler and lifecycle"):
        run_e2e(nodes, env, "farm::serial::", "--test-threads=1")
  '';
}
