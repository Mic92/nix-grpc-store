# A node that is its own scheduler's only builder, as the module sets one up
# by default: both roles, socket-activated. Switches between this
# configuration and its specialisations reload the unit while a build runs,
# see src/daemon/takeover.hh and tests/e2e/handover.rs.
{
  pkgs,
  nixPkgs,
  module,
  e2eTests,
  # The daemon of a rollback, one that predates the links between
  # generations: runs handover::chain alone, with the specialisation `old`.
  oldDaemon ? null,
}:

let
  # Says when it starts, so the test knows the build is under way and how
  # often it ran, and if `hold`, runs until the test writes a line to the
  # fifo `release` in its build directory.
  slowExpr = pkgs.writeText "slow.nix" ''
    { tag, hold ? true }:
    derivation {
      name = "slow-''${tag}";
      system = builtins.currentSystem;
      builder = "/bin/sh";
      PATH = builtins.storePath "${pkgs.coreutils}" + "/bin";
      args = [ "-c" "mkfifo release; echo SLOW-STARTED-''${tag} >&2; ''${if hold then "read x < release" else ":"}; echo ''${tag} > $out" ];
    }
  '';
in
pkgs.testers.runNixOSTest {
  name = if oldDaemon == null then "nix-grpc-handover" else "nix-grpc-handover-chain";
  globalTimeout = 900;

  # For the vsock device the agent of tests/e2e listens on.
  sshBackdoor.enable = true;
  defaults.imports = [ (import ./lib/e2e-agent.nix { inherit e2eTests; }) ];

  nodes.machine =
    { config, lib, ... }:
    {
      imports = [ module ];

      virtualisation.memorySize = 2048;
      virtualisation.cores = 2;

      nix.package = nixPkgs.nix-everything;
      nix.settings = {
        experimental-features = [ "nix-command" ];
        substituters = lib.mkForce [ ];
      };
      system.extraDependencies = [ pkgs.coreutils ];
      # curl reads the metrics, python3 opens the fifo without blocking.
      environment.systemPackages = [
        pkgs.curl
        pkgs.python3
      ];

      programs.nix-grpc-store.enable = true;
      services.nix-grpc-daemon = {
        enable = true;
        listen = "[::]:50051";
        trustClients = true;
        # The VM disk is small.
        minFree = "0";
        package = config.programs.nix-grpc-store.package;
        # The old process has to free the port for its successor.
        metricsListen = "127.0.0.1:9464";
      };

      specialisation = {
        # The same daemon under another store path, so the unit changes and
        # the process that serves afterwards can be told apart by its
        # executable.
        next.configuration =
          { config, lib, ... }:
          {
            services.nix-grpc-daemon.package = lib.mkForce (
              pkgs.runCommand "nix-grpc-daemon-next" { meta.mainProgram = "nix-grpc-daemon"; } ''
                install -Dm755 ${lib.getExe' config.programs.nix-grpc-store.package "nix-grpc-daemon"} $out/bin/nix-grpc-daemon
              ''
            );
          };
        # Fails to start once it has the sockets: systemd's socket already
        # holds the metrics port.
        broken.configuration.services.nix-grpc-daemon.metricsListen = lib.mkForce "127.0.0.1:50051";
        # systemd gives a reload 5 s.
        quick-timeout.configuration.systemd.services.nix-grpc-daemon.serviceConfig.TimeoutStartSec = "5s";
        # Lets a session's paths go 60 s after its last call
        # (tests/e2e/handover.rs SESSION_TTL).
        short-sessions.configuration.services.nix-grpc-daemon.extraFlags = [
          "--session-ttl"
          "60"
        ];
        # Idles out 20 s after its last call.
        idle.configuration.services.nix-grpc-daemon.idleTimeout = lib.mkForce 20;
      }
      // lib.optionalAttrs (oldDaemon != null) {
        # A rollback to a daemon that predates the links between generations.
        old.configuration.services.nix-grpc-daemon.package = lib.mkForce oldDaemon;
      };
    };

  testScript =
    { nodes, ... }:
    ''
      ${import ./lib/e2e.nix { inherit e2eTests; }}
      machine.wait_for_unit("nix-daemon.socket")
      machine.wait_for_unit("nix-grpc-daemon.socket")

      run_e2e(
          {"machine": machine},
          {"NGS_SLOW_EXPR": "${slowExpr}", "NGS_BASE_SYSTEM": "${nodes.machine.system.build.toplevel}", "NGS_OLD_DAEMON": "${toString oldDaemon}"},
          ${if oldDaemon == null then ''"handover::", "--skip", "handover::chain::",'' else ''"handover::chain::",''}
          "--test-threads=1",
      )
    '';
}
