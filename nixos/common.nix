# Options and settings shared by the NixOS and nix-darwin modules.
{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.services.nix-grpc-daemon;
  verifiesClients = cfg.tls.clientCaFile != null || cfg.tls.clientSpiffeBundlesFile != null;
  builder = lib.elem "builder" cfg.roles;
in
{
  options.services.nix-grpc-daemon = {
    enable = lib.mkEnableOption "the nix-grpc-daemon proxy";

    package = lib.mkOption {
      type = lib.types.package;
      # The daemon only links `nix-util`, so any recent Nix's libs will do.
      default = (pkgs.callPackage ../nix/packages { nixPackages = pkgs.nix.libs; }).default;
      defaultText = lib.literalExpression "(pkgs.callPackage ./nix/packages { nixPackages = pkgs.nix.libs; }).default";
      description = "Package providing {command}`nix-grpc-daemon`.";
    };

    trustClients = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = ''
        Give clients the `trusted` role instead of `write` while
        {option}`accessRules` is empty (with rules, unmatched clients stay
        denied), and add the proxy user to
        `nix.settings.trusted-users`. Needed to use this daemon as a remote
        builder without access rules (clients import unsigned store paths).
      '';
    };

    listen = lib.mkOption {
      type = lib.types.str;
      default = "0.0.0.0:50051";
      description = ''
        Address to listen on, `host:port` or `unix:/path`. Bound by a
        systemd socket unit when {option}`idleTimeout` is set, otherwise
        by the daemon.
      '';
    };

    idleTimeout = lib.mkOption {
      type = lib.types.nullOr lib.types.ints.positive;
      default = if cfg.scheduler == null then 600 else null;
      defaultText = lib.literalExpression "if scheduler == null then 600 else null";
      description = ''
        Exit after this many seconds without in-flight RPCs or open farm
        streams. Must be `null` with {option}`scheduler`. systemd keeps
        the socket and restarts the daemon on the next connection. `null`
        runs the daemon as a plain service that binds {option}`listen` itself.
      '';
    };

    logLevel = lib.mkOption {
      type = lib.types.enum [
        "info"
        "debug"
      ];
      default = "info";
      description = ''
        Access log verbosity; `info` logs Connect sessions and bulk
        transfers, `debug` also logs path queries and session starts.
      '';
    };

    workerName = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = ''
        Name used in build-log prefixes, error messages and the
        `nix_grpc_build_info` metric. Defaults to the hostname.
      '';
    };

    metricsListen = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      example = "127.0.0.1:9464";
      description = "Address to serve Prometheus metrics on; disabled if unset.";
    };

    proxySocket = lib.mkOption {
      type = lib.types.path;
      default = "/nix/var/nix/daemon-socket/socket";
      description = "Path to the backing nix-daemon unix socket.";
    };

    tls = {
      certFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "PEM server certificate chain. Plaintext if unset.";
      };
      keyFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "PEM private key for {option}`certFile`.";
      };
      clientCaFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = ''
          PEM CA bundle used to verify client certificates. When set, clients
          must present a certificate signed by this CA (mTLS).
        '';
      };
      clientSpiffeBundlesFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = ''
          SPIFFE bundle map (gRFC A87): a JSON object `trust_domains` that
          maps each trust domain to its SPIFFE bundle. Replaces
          {option}`clientCaFile`: clients must present an X.509-SVID whose
          chain leads to the bundle of the trust domain in its SPIFFE ID.
          Use it when the daemon trusts more than one trust domain: with one
          flat CA file, each domain's CA could sign any other domain's IDs.
          The file is re-read when it changes.
        '';
      };
    };

    accessRules = lib.mkOption {
      type = lib.types.listOf (
        lib.types.submodule {
          options = {
            cn = lib.mkOption {
              type = lib.types.str;
              example = "ci-*";
              description = ''
                Glob pattern matched against the client certificate CN. A
                pattern that starts with `spiffe://` is matched against the
                certificate's SPIFFE ID instead, and its `*` stays inside
                one path segment.
              '';
            };
            role = lib.mkOption {
              type = lib.types.enum [
                "read-only"
                "write"
                "trusted"
              ];
              description = ''
                `read-only` allows path queries and NAR downloads.
                `write` additionally allows signed imports (signature
                checking is enforced) and server-side builds. `trusted`
                allows everything, including the raw worker-protocol
                tunnel and unsigned imports (the latter also needs
                {option}`trustClients`).
              '';
            };
          };
        }
      );
      default = [ ];
      example = lib.literalExpression ''
        [
          { cn = "ci-*"; role = "trusted"; }
          { cn = "spiffe://example.org/farm/client/*"; role = "trusted"; }
          { cn = "cache-mirror"; role = "read-only"; }
          { cn = "*"; role = "write"; }
        ]
      '';
      description = ''
        Ordered access-control rules mapping client certificate CNs to
        roles; the first matching rule wins and clients matching no rule
        are denied. Requires {option}`tls.clientCaFile`. When empty,
        authenticated clients get `write`, or `trusted` with
        {option}`trustClients`.
      '';
    };

    anonymousRole = lib.mkOption {
      type = lib.types.nullOr (
        lib.types.enum [
          "read-only"
          "write"
          "trusted"
        ]
      );
      default = null;
      example = "read-only";
      description = ''
        Role for clients that present no certificate. When set, a client
        certificate is no longer required (but still verified when
        presented). `read-only` turns the daemon into a public binary
        cache while certificate holders keep their {option}`accessRules`
        roles. Requires {option}`tls.clientCaFile`.
      '';
    };

    trustedProxies = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      example = [ "lb-*" ];
      description = ''
        CN globs of TLS-terminating balancers (see `services.nix-grpc-farm-lb.tls`).
        A peer with such a certificate is a proxy: the client identity comes
        from the `x-forwarded-client-cert` header it sets, or a forwarded
        bearer token. Requires {option}`tls.clientCaFile`.
      '';
    };

    oidc = lib.mkOption {
      type = lib.types.nullOr (pkgs.formats.json { }).type;
      default = null;
      example = lib.literalExpression ''
        {
          providers.github = {
            issuer = "https://token.actions.githubusercontent.com";
            audience = "grpc://cache.example.com";
            rules = [
              { bound_claims.repository_owner = [ "myorg" ]; scopes = [ "write" ]; }
              {
                bound_claims = { repository_owner = [ "myorg" ]; ref = [ "refs/heads/main" ]; };
                scopes = [ "admin" ];
              }
            ];
          };
          providers.k8s = {
            audience = "grpc://cache.example.com";
            ca_file = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
            bearer_token_file = "/var/run/secrets/kubernetes.io/serviceaccount/token";
            bound_claims."kubernetes.io.namespace" = [ "ci" ];
          };
        }
      '';
      description = ''
        Accept OIDC bearer tokens (`authorization: Bearer …`) besides client
        certificates. Same schema as niks3's `--oidc-config`, so one attrset
        can serve both. Scopes map to roles: `read` → read-only, `write` →
        write, `admin` → trusted. Providers may share an issuer if their
        audiences differ. A client certificate, when presented,
        takes precedence. Clients set `token-file` or `$NIX_GRPC_TOKEN_FILE`.
      '';
    };

    sandbox = {
      enable = lib.mkOption {
        type = lib.types.bool;
        default = true;
        description = ''
          Confine the daemon after startup: it may write only its temporary
          directory, execute only from the store and use only its sockets and
          ports. Reading stays unrestricted (Landlock on Linux, Seatbelt on macOS). The daemon refuses
          to start where the kernel offers neither.
        '';
      };
      writePaths = lib.mkOption {
        type = lib.types.listOf lib.types.path;
        default = [ ];
        description = "Extra directories the daemon may write. The temporary directory is always allowed.";
      };
    };

    extraFlags = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      description = "Additional command-line flags.";
    };

    roles = lib.mkOption {
      type = lib.types.listOf (lib.types.enum [ "builder" "scheduler" ]);
      default = [ "builder" "scheduler" ];
      description = ''
        `builder` runs assigned builds, `scheduler` keeps the queue. A
        single node has both and schedules onto itself.
      '';
    };
    scheduler = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      example = "lb.example.org:443";
      description = ''
        Scheduler (or balancer) address for a builder. `null` means
        in-process. TLS unless `http://`, presenting {option}`tls.certFile`
        and trusting the system CAs plus {option}`tls.clientCaFile`.
        Several scheduler-role nodes with this and {option}`niks3` set share
        the role: only the one holding the lock in niks3's database serves.
      '';
    };
    schedulerTokenFile = lib.mkOption {
      type = lib.types.nullOr lib.types.path;
      default = null;
      example = "/run/secrets/scheduler-token";
      description = ''
        Bearer token for {option}`scheduler`, instead of or next to the
        client certificate. Re-read when the file changes.
      '';
    };
    advertise = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      example = "10.0.0.7:50051";
      description = ''
        `IP:port` the balancer reaches this node at, as listed in its
        `workers`. Defaults to {option}`listen`.
      '';
    };
    tunnel = {
      balancers = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        example = [ "lb.example.org:9000" ];
        description = ''
          Set this on a builder that the balancer cannot connect to, for
          example one behind NAT. The builder then connects to the balancer
          and receives its builds over that connection.

          Each entry is the `host:port` of a balancer's tunnel port (its
          `tunnel.listen`). If the host name resolves to several addresses,
          the builder connects to all of them.

          The farm knows the builder by the common name of the certificate in
          {option}`tls.certFile` followed by its {option}`workerName`, for
          example `worker-b/b1`. The balancer must list that common name in
          its `tunnel.names`.

          The common name has to be the last entry of the certificate's
          subject, as in `O=Example, CN=worker-b`, and may consist of
          letters, digits and `-._`.
          Builders may therefore share a certificate as long as their worker
          names differ.
        '';
      };
      count = lib.mkOption {
        type = lib.types.nullOr (lib.types.ints.between 1 256);
        default = null;
        description = ''
          How many tunnels the builder opens to each balancer address;
          4 if unset. Must be at least the balancer's `tunnel.threads`.
        '';
      };
    };
    extraSystems = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      example = [ "aarch64-linux" ];
      description = ''
        Systems to advertise to the scheduler besides `system` and
        `extra-platforms`. For builds the local nix-daemon hands off
        elsewhere, e.g. through `external-builders`.
      '';
    };
    maxJobs = lib.mkOption {
      type = lib.types.nullOr (lib.types.ints.between 1 4294967295);
      default = null;
      description = "Concurrent builds. Defaults to `nix.settings.max-jobs`. No more than nix-daemon has build users.";
    };
    machinesFile = lib.mkOption {
      type = lib.types.nullOr lib.types.path;
      default = null;
      description = ''
        The machines this builder's nix-daemon hands builds on to, as JSON:
        `{"machines": [{"systems": {"<system>": [<features>]}, "jobs": N}]}`.
        An entry must take every build of a system whose features it lists:
        mandatory features cannot be stated. Read at start and whenever it
        changes. The builder then gets a build only while, by the
        scheduler's count, a machine that can run it has a free slot; a
        build none of them can run is bounded by `maxJobs` alone. Absent or
        unreadable from the start, it bounds nothing; unreadable later, the
        last machines read stay.
      '';
    };
    lookupThreads = lib.mkOption {
      type = lib.types.nullOr (lib.types.ints.between 1 1024);
      default = null;
      description = ''
        Cache lookups a scheduler runs at once for incoming build requests,
        32 by default. Raise it when requests wait on a slow cache while
        the scheduler is idle.
      '';
    };
    minFree = lib.mkOption {
      type = lib.types.str;
      default = "10G";
      description = ''
        Take no new builds below this much free space under /nix. `0` disables.
      '';
    };

    buildLogRetention = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = "30d";
      example = "7d";
      description = ''
        How long a NixOS builder keeps Nix's log of each build, as a systemd
        time span. `systemd-tmpfiles-clean` deletes older logs daily, by
        modification time, so reading a log does not keep it. `null` keeps
        them forever, as Nix does.
      '';
    };

    niks3 = lib.mkOption {
      default = null;
      description = ''
        Publish to and substitute from a niks3 binary cache. Required with
        more than one node.
      '';
      type = lib.types.nullOr (
        lib.types.submodule {
          options = {
            package = lib.mkOption {
              type = lib.types.package;
              example = lib.literalExpression "inputs.niks3.packages.\${system}.niks3";
              description = "Package providing the `niks3` client.";
            };
            url = lib.mkOption {
              type = lib.types.str;
              example = "https://niks3.example.org";
              description = "niks3 server URL.";
            };
            tokenFile = lib.mkOption {
              type = lib.types.nullOr lib.types.path;
              default = null;
              example = "/run/secrets/niks3-token";
              description = "Bearer token (API token or OIDC JWT). Re-read on change.";
            };
            clientCertFile = lib.mkOption {
              type = lib.types.nullOr lib.types.path;
              default = null;
              description = "Client certificate for niks3. Defaults to {option}`tls.certFile`.";
            };
            clientKeyFile = lib.mkOption {
              type = lib.types.nullOr lib.types.path;
              default = null;
              description = "Key for {option}`niks3.clientCertFile`. Defaults to {option}`tls.keyFile`.";
            };
            cacheUrl = lib.mkOption {
              type = lib.types.str;
              example = "https://cache.example.org";
              description = "Binary cache niks3 publishes to and nodes substitute from.";
            };
            publicKeys = lib.mkOption {
              type = lib.types.listOf lib.types.str;
              description = "Signing keys of {option}`cacheUrl`.";
            };
            pushFlags = lib.mkOption {
              type = lib.types.listOf lib.types.str;
              default = [ ];
              example = [ "--max-concurrent-uploads" "8" ];
              description = "Extra flags for `niks3 push --stdin`.";
            };
          };
        }
      );
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = !verifiesClients || cfg.tls.certFile != null;
        message = "services.nix-grpc-daemon.tls.clientCaFile/clientSpiffeBundlesFile requires tls.certFile/keyFile";
      }
      {
        assertion = cfg.tls.clientCaFile == null || cfg.tls.clientSpiffeBundlesFile == null;
        message = "services.nix-grpc-daemon.tls.clientCaFile and clientSpiffeBundlesFile cannot be combined";
      }
      {
        assertion = (cfg.tls.certFile == null) == (cfg.tls.keyFile == null);
        message = "services.nix-grpc-daemon.tls.certFile and tls.keyFile must be set together";
      }
      {
        assertion =
          (cfg.accessRules == [ ] && cfg.anonymousRole == null) || verifiesClients || cfg.oidc != null;
        message = "services.nix-grpc-daemon.accessRules/anonymousRole requires tls.clientCaFile, tls.clientSpiffeBundlesFile or oidc";
      }
      {
        assertion = cfg.trustedProxies == [ ] || verifiesClients;
        message = "services.nix-grpc-daemon.trustedProxies requires tls.clientCaFile or tls.clientSpiffeBundlesFile";
      }
      {
        assertion = cfg.tunnel.balancers == [ ] || (cfg.tls.certFile != null && lib.elem "builder" cfg.roles);
        message = "services.nix-grpc-daemon.tunnel.balancers requires tls.certFile/keyFile and the builder role";
      }
      {
        assertion = cfg.tunnel.balancers == [ ] || cfg.advertise == null;
        message = "services.nix-grpc-daemon.tunnel.balancers and advertise exclude each other: a tunnelled builder is reached under its certificate's name and worker name";
      }
      {
        assertion = cfg.oidc == null || cfg.tls.certFile != null || (cfg.oidc.allow_insecure or false);
        message = "services.nix-grpc-daemon.oidc sends bearer tokens, enable tls.certFile";
      }
    ];

    # Reach the local nix-daemon even when allowed-users is restricted.
    nix.settings.extra-allowed-users = [ "nix-grpc-daemon" ];
    # We submit builds by drv path, which needs a trusted user. Our own
    # access rules decide who may.
    nix.settings.extra-trusted-users = lib.mkIf (cfg.trustClients || builder) [ "nix-grpc-daemon" ];

    # The cache is the share between workers. A path another
    # worker just pushed must not be negatively cached here.
    nix.settings.substituters = lib.mkIf (cfg.niks3 != null) [ cfg.niks3.cacheUrl ];
    nix.settings.trusted-public-keys = lib.mkIf (cfg.niks3 != null) cfg.niks3.publicKeys;
    nix.settings.narinfo-cache-negative-ttl = lib.mkIf (cfg.niks3 != null) 0;
    nix.settings.keep-build-log = lib.mkIf builder true;
  };
}
