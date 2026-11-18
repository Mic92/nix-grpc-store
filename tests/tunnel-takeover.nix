# A node that is its own scheduler's only builder and gets its builds and
# queries through tunnels to the balancer, reloaded mid-build: its successor
# opens tunnels of its own, and the old process, whose server takes no new
# connection once it handed over, must offer the balancer none
# (src/daemon/takeover.hh).
{
  pkgs,
  nixPkgs,
  module,
  niks3,
}:

let
  system = pkgs.stdenv.hostPlatform.system;
  apiToken = "farm-token-that-is-at-least-36-characters-long";
  niks3Url = "http://lb:5751";
  tunnelPort = 9443;

  # nixos test framework: nodes get 192.168.1.<n> in attribute-name order.
  singleIp = "192.168.1.3";

  common = {
    virtualisation.memorySize = 1536;
    imports = [ ./lib/test-certs.nix ];
    nix.package = nixPkgs.nix-everything;
    nix.settings.experimental-features = [ "nix-command" ];
  };

  tls = {
    certFile = "/run/test-certs/node.pem";
    keyFile = "/run/test-certs/node.key";
    clientCaFile = "/run/test-certs/ca.pem";
  };
  cert = commonName: subjectAltName: { inherit commonName subjectAltName; };

  # Says when it starts, without inputs to upload. If `hold`, it runs until
  # the test ends the inner sh.
  jobExpr = pkgs.writeText "job.nix" ''
    { tag, hold ? false }:
    derivation {
      name = "takeover-''${tag}";
      system = builtins.currentSystem;
      builder = "/bin/sh";
      args = [
        "-c"
        "echo STARTED-''${tag} >&2; ''${if hold then "/bin/sh -c 'read -t 300 x < /dev/zero'" else ":"}; echo ''${tag} > $out"
      ];
    }
  '';
in
pkgs.testers.runNixOSTest {
  name = "nix-grpc-tunnel-takeover";
  globalTimeout = 900;

  nodes = {
    client = {
      imports = [
        common
        module
      ];
      programs.nix-grpc-store.enable = true;
      testCerts.certs.node = cert "ci-1" "DNS:client";
      nix.settings.substituters = pkgs.lib.mkForce [ ];
    };

    lb = {
      imports = [
        common
        module
        (import ./lib/niks3-node.nix {
          inherit pkgs niks3 apiToken;
          listenHost = "lb";
        })
      ];
      services.nix-grpc-farm-lb = {
        enable = true;
        # Builds and queries go through the tunnels; only the scheduler is dialled.
        systems = [ ];
        tunnel.systems = [ system ];
        scheduler = [ "${singleIp}:50051" ];
        healthCheckInterval = "1s";
        tunnel.listen = "[::]:${toString tunnelPort}";
        tls = tls // {
          upstream = {
            inherit (tls) certFile keyFile;
            caFile = tls.clientCaFile;
          };
        };
      };
      testCerts = {
        createsCas = true;
        certs.node = cert "lb-1" "DNS:lb";
        neededBy = [ "envoy.service" ];
      };
      networking.firewall.allowedTCPPorts = [
        50051
        tunnelPort
      ];
      environment.systemPackages = [ pkgs.curl ];
    };

    # Both roles, no scheduler, socket-activated: it hands over on reload.
    single =
      { config, lib, ... }:
      {
        imports = [
          common
          module
        ];
        # Two slots: the old process's build keeps one until it ends.
        virtualisation.cores = 2;
        testCerts.certs.node = cert "worker-1" "DNS:single,IP:${singleIp}";
        services.nix-grpc-daemon = {
          enable = true;
          listen = "[::]:50051";
          logLevel = "debug";
          # The VM disk is small.
          minFree = "0";
          package = config.programs.nix-grpc-store.package;
          inherit tls;
          trustedProxies = [ "lb-*" ];
          accessRules = map (cn: {
            inherit cn;
            role = "trusted";
          }) [ "ci-*" "lb-*" "worker-*" ];
          niks3 = {
            package = niks3.packages.${system}.niks3;
            url = niks3Url;
            tokenFile = toString (pkgs.writeText "niks3-token" apiToken);
            cacheUrl = niks3Url;
            publicKeys = [ "farm-test-1:RkClDwvfixdOwourBI4UD9hudE3xfU5EBQcMFUVuRV8=" ];
          };
          tunnel.balancers = [ "lb:${toString tunnelPort}" ];
          # More idle tunnels on a balancer thread than its route has retries.
          tunnel.count = 32;
        };
        programs.nix-grpc-store.enable = true;
        testCerts.neededBy = [ "nix-grpc-daemon.service" ];
        networking.firewall.allowedTCPPorts = [ 50051 ];
        # The same daemon under another store path, so the unit reloads.
        specialisation.next.configuration =
          { config, lib, ... }:
          {
            services.nix-grpc-daemon.package = lib.mkForce (
              pkgs.runCommand "nix-grpc-daemon-next" { meta.mainProgram = "nix-grpc-daemon"; } ''
                install -Dm755 ${lib.getExe' config.programs.nix-grpc-store.package "nix-grpc-daemon"} $out/bin/nix-grpc-daemon
              ''
            );
          };
      };
  };

  testScript = ''
    start_all()
    lb.wait_for_unit("niks3.service")
    lb.wait_for_open_port(5751)
    lb.wait_for_open_port(50051)
    # The tunnels come from the daemon, not from its socket.
    single.systemctl("start nix-grpc-daemon.service")

    client.wait_for_unit("test-certs.service")
    certs = "/run/test-certs"
    store = f"grpc://lb:50051?client-cert={certs}/node.pem&client-key={certs}/node.key&ca-cert={certs}/ca.pem"
    unit = "nix-grpc-daemon.service"

    def build(tag: str, hold: bool = False) -> str:
        held = "true" if hold else "false"
        return f"nix build -L --no-link --print-out-paths --store '{store}' --eval-store auto -f ${jobExpr} --argstr tag {tag} --arg hold {held}"

    names = ["rq_total", "rq_5xx", "rq_retry", "cx_total"]
    counters = [f"cluster.{cluster}.upstream_{stat}" for cluster in ["tunnelled", "tunnelled-system"] for stat in names]

    # Envoy creates some counters, such as rq_5xx, only when they first count.
    def stats() -> dict[str, int]:
        out = lb.succeed(f"curl -sf 'localhost:9901/stats?filter=^cluster\\.tunnelled(-system)?\\.upstream_({'|'.join(names)})$'")
        found = {key: int(value) for key, value in (line.split(": ") for line in out.strip().splitlines())}
        return {key: found.get(key, 0) for key in counters}

    def main_pid() -> str:
        return single.succeed(f"systemctl show -P MainPID {unit}").strip()

    def calls(pid: str) -> int:
        return int(single.succeed(f"journalctl -o cat _PID={pid} | grep -c event=rpc_start || true"))

    with subtest("the node gets its builds and queries through its tunnels"):
        # The tunnels may still be opening, so the first build can find nobody.
        warm = client.wait_until_succeeds(build("warm"), timeout=180).strip()
        client.succeed(f"nix path-info --store '{store}' {warm}")
        now = stats()
        assert now["cluster.tunnelled.upstream_rq_total"] > 0, now
        assert now["cluster.tunnelled-system.upstream_rq_total"] > 0, now

    with subtest("after a takeover the balancer offers the old process no request"):
        client.succeed(f"systemd-run --unit long --setenv=PATH=/run/current-system/sw/bin sh -c \"{build('long', True)} > /root/long.out\"")
        client.wait_until_succeeds("journalctl -u long | grep -q STARTED-long", timeout=120)
        old = main_pid()
        single.succeed("/run/current-system/specialisation/next/bin/switch-to-configuration test")
        single.wait_until_succeeds(f"journalctl -o cat _PID={old} | grep -q event=handed_over", timeout=60)
        new = main_pid()
        assert new != old, f"no new main process: {new}"
        before, old_calls = stats(), calls(old)
        failed: list[str] = []
        for i in range(4):
            for command in [build(f"after{i}"), f"nix path-info --store '{store}' {warm}"]:
                status, out = client.execute(f"{command} 2>&1")
                if status != 0:
                    failed.append(out)
        after = stats()
        delta = {key: after[key] - before[key] for key in counters}
        print(f"envoy counters during the takeover's drain: {delta}")
        print(f"commands that failed after the takeover: {len(failed)}")
        # Once handed over, the old process offers no tunnel and has none taken.
        since = single.succeed(f"journalctl -o cat _PID={old}").split("event=handed_over", 1)[1]
        assert "event=tunnels_open" not in since and "event=tunnel_failed" not in since, f"the old process still offers tunnels:\n{since}"
        assert not failed, f"failed after the takeover: {failed}"
        assert client.execute("systemctl is-active long")[0] == 0, "the builds after the takeover waited for the old process"
        assert calls(old) == old_calls, single.succeed(f"journalctl -o cat _PID={old}")
        assert delta["cluster.tunnelled.upstream_rq_total"] >= 4, delta
        assert delta["cluster.tunnelled.upstream_rq_5xx"] == 0, delta
        assert delta["cluster.tunnelled-system.upstream_rq_5xx"] == 0, delta

    with subtest("the old process finishes its build and leaves"):
        single.succeed("pkill -f '^/bin/sh -c read -t 300 x'")
        client.wait_until_succeeds("! systemctl is-active long", timeout=180)
        journal = client.succeed("journalctl -u long")
        assert client.succeed("systemctl show -P Result long").strip() == "success", journal
        assert journal.count("STARTED-long") == 1, journal
        single.wait_until_succeeds(f"! test -d /proc/{old}", timeout=60)
        single.wait_until_succeeds(f"journalctl -u {unit} | grep -q 'event=predecessor_exited pid={old}'", timeout=60)
        client.succeed(build("later"))
  '';
}
