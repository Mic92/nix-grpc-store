# systemd units of nix-grpc-daemon, shared by the NixOS module and the
# flakelet (nix/flakelet-daemon.nix).
{
  cfg,
  lib,
  pkgs,
  nixPackage,
  name ? "nix-grpc-daemon",
}:
let
  builder = lib.elem "builder" cfg.roles;
  # A socket unit is not restarted when its listen address changes, and an
  # idle node would never register with the scheduler.
  socketActivated = cfg.idleTimeout != null;
  # Its own scheduler's only builder: while it drains nobody takes new builds,
  # and systemd starts no new process from the socket until the old one has
  # exited. So a reload hands the socket to a new process instead, see
  # src/daemon/takeover.hh.
  handOver = socketActivated && builder && lib.elem "scheduler" cfg.roles && cfg.scheduler == null;
  daemonArgs = import ./daemon-args.nix { inherit cfg lib pkgs; };
in
{
  inherit socketActivated;

  assertions = [
    {
      assertion = cfg.scheduler == null || cfg.idleTimeout == null;
      message = "services.nix-grpc-daemon.idleTimeout must be null with scheduler: an idle builder would stop taking work";
    }
  ];

  socket = {
    description = "Nix worker-protocol over gRPC";
    wantedBy = [ "sockets.target" ];
    socketConfig.ListenStream = lib.removePrefix "unix:" cfg.listen;
  };

  service = {
    description = "Nix worker-protocol over gRPC";
    # niks3 push shells out to `nix path-info`.
    path = lib.optional (cfg.niks3 != null) nixPackage;
    wantedBy = lib.optional (!socketActivated) "multi-user.target";
    requires = lib.optional socketActivated "${name}.socket";
    # nix-daemon is socket-activated; ordering after the socket is enough,
    # the first proxied connection will start it.
    after = lib.optional socketActivated "${name}.socket" ++ [ "nix-daemon.socket" ];
    wants = [ "nix-daemon.socket" ];
    # /tmp is a size-limited tmpfs.
    environment.TMPDIR = "/var/cache/${name}";
    serviceConfig = {
      CacheDirectory = name;
      Type = "notify";
      WatchdogSec = 30;
      User = "nix-grpc-daemon";
      Group = "nix-grpc-daemon";
      Restart = if socketActivated then "on-failure" else "always";
      # The listen fds come non-blocking, so an accept() after poll() does
      # not wait. A unit that shares the socket must set the same
      # (systemd.service(5), NonBlocking=).
      NonBlocking = true;
      ExecStart = lib.escapeShellArgs daemonArgs;
    }
    // lib.optionalAttrs (!socketActivated) {
      # Binds listen itself, which may be a port below 1024.
      AmbientCapabilities = [ "CAP_NET_BIND_SERVICE" ];
      CapabilityBoundingSet = [ "CAP_NET_BIND_SERVICE" ];
    }
    // lib.optionalAttrs builder {
      # The new generation forks: this exits once it is the main process.
      ExecReload =
        if handOver then
          "${lib.escapeShellArgs daemonArgs} --take-over $MAINPID"
        else
          "${pkgs.coreutils}/bin/kill -TERM $MAINPID";
      # stop drains too, and niks3 push must live on to publish.
      KillMode = "mixed";
      NoNewPrivileges = true;
      ProtectSystem = "strict";
      ProtectHome = true;
      PrivateTmp = true;
      RestrictAddressFamilies = [
        "AF_UNIX"
        "AF_INET"
        "AF_INET6"
      ];
    }
    // lib.optionalAttrs handOver {
      # Where the main process offers a reload to take it over. Only the
      # unit's user may enter it. Its own: a listen address may be under
      # /run/${name}, which this would make 0700 and remove at stop.
      RuntimeDirectory = "${name}-takeover";
      RuntimeDirectoryMode = "0700";
    };
  };

  # [Service] settings a host may override.
  serviceConfigDefaults = {
    LimitNOFILE = 65536;
    # Keep RPCs responsive next to builds in nix-daemon.service.
    CPUWeight = 1000;
    # Builds run in nix-daemon. This only bounds the proxy.
    MemoryMax = "2G";
  }
  // lib.optionalAttrs builder {
    TimeoutStopSec = "1h";
  };
}
