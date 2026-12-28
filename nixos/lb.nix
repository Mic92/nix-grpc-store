# Envoy in front of the nodes. `/nix.remote.Scheduler/*` goes to the one
# scheduler node (cluster `sched`, gRPC health service "nix.scheduler").
# Everything else goes to the per-system worker cluster: BuildDerivation to
# the worker named in x-nix-worker (override_host), the rest least-request.
# The members of the worker clusters come from the active scheduler over EDS.
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.nix-grpc-farm-lb;

  file = path: { filename = toString path; };
  json = pkgs.formats.json { };

  # Filesystem SDS so certs renewed in place (ACME) are reloaded.
  sdsFile =
    name: body:
    json.generate "envoy-sds-${name}.json" {
      resources = [
        (
          {
            "@type" = "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.Secret";
            inherit name;
          }
          // body
        )
      ];
    };
  sds = name: dir: body: {
    inherit name;
    sds_config = {
      resource_api_version = "V3";
      path_config_source = {
        path = toString (sdsFile name body);
        watched_directory.path = dir;
      };
    };
  };
  certSds =
    name: certFile: keyFile:
    sds name (builtins.dirOf (toString certFile)) {
      tls_certificate = {
        certificate_chain = file certFile;
        private_key = file keyFile;
      };
    };
  caSds = name: caFile: sds name (builtins.dirOf (toString caFile)) { validation_context.trusted_ca = file caFile; };

  upstreamTls = upstreamTlsFor cfg.tls.upstream.sni;
  upstreamTlsFor = sni: lib.optionalAttrs (cfg.tls.upstream.certFile != null) {
    transport_socket = {
      name = "envoy.transport_sockets.tls";
      typed_config = {
        "@type" = "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext";
        common_tls_context = {
          alpn_protocols = [ "h2" ];
          tls_certificate_sds_secret_configs = [
            (certSds "lb" cfg.tls.upstream.certFile cfg.tls.upstream.keyFile)
          ];
        }
        // (
          if sni == null && cfg.tls.upstream.spiffeId == null then
            { validation_context_sds_secret_config = caSds "ca" cfg.tls.upstream.caFile; }
          else
            {
              combined_validation_context = {
                default_validation_context.match_typed_subject_alt_names = [
                  (
                    if sni != null then
                      {
                        san_type = "DNS";
                        matcher.exact = sni;
                      }
                    else
                      {
                        san_type = "URI";
                        matcher.prefix = cfg.tls.upstream.spiffeId;
                      }
                  )
                ];
                validation_context_sds_secret_config = caSds "ca" cfg.tls.upstream.caFile;
              };
            }
        );
      }
      // lib.optionalAttrs (sni != null) { inherit sni; };
    };
  };

  stderrLog = fmt: {
    name = "envoy.access_loggers.stderr";
    typed_config = {
      "@type" = "type.googleapis.com/envoy.extensions.access_loggers.stream.v3.StderrAccessLog";
      log_format.text_format_source.inline_string = fmt + "\n";
    };
  };

  downstreamTls = lib.optionalAttrs (cfg.tls.certFile != null) {
    transport_socket = {
      name = "envoy.transport_sockets.tls";
      typed_config = {
        "@type" = "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.DownstreamTlsContext";
        common_tls_context = {
          alpn_protocols = [ "h2" ];
          tls_certificate_sds_secret_configs = [ (certSds "lb" cfg.tls.certFile cfg.tls.keyFile) ];
        }
        // lib.optionalAttrs (cfg.tls.clientCaFile != null) {
          validation_context_sds_secret_config = caSds "ca" cfg.tls.clientCaFile;
        };
      }
      // lib.optionalAttrs (cfg.tls.clientCaFile != null) {
        require_client_certificate = false;
      };
    };
  };

  endpoint = addr: {
    endpoint.address.socket_address =
      let
        m = builtins.match "(.*):([0-9]+)" addr;
      in
      rec {
        address = lib.removeSuffix "]" (lib.removePrefix "[" (builtins.elemAt m 0));
        port_value = lib.toInt (builtins.elemAt m 1);
        ipv4_compat = address == "::";
      };
  };

  http2 = {
    # Streams last hours; the default 1024 would 503 the next one.
    circuit_breakers.thresholds = [
      {
        max_connections = 1000000;
        max_pending_requests = 1000000;
        max_requests = 1000000;
      }
    ];
    typed_extension_protocol_options."envoy.extensions.upstreams.http.v3.HttpProtocolOptions" = {
      "@type" = "type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions";
      explicit_http_config.http2_protocol_options = {
        max_concurrent_streams = cfg.maxStreams;
        connection_keepalive = {
          interval = "30s";
          timeout = "10s";
        };
      };
    };
  };

  # A standby that just took over should get traffic within a second.
  probeDown = "1s";

  healthCheck = service: {
    timeout = "2s";
    interval = cfg.healthCheckInterval;
    no_traffic_interval = cfg.healthCheckInterval;
    unhealthy_interval = probeDown;
    unhealthy_edge_interval = probeDown;
    unhealthy_threshold = 2;
    healthy_threshold = 1;
    grpc_health_check = lib.optionalAttrs (service != "") { service_name = service; };
  };

  workerCluster =
    name:
    upstreamTls
    // http2
    // {
      inherit name;
      type = "EDS";
      connect_timeout = "5s";
      # A builder stops getting requests as soon as the scheduler drops it.
      ignore_health_on_host_removal = true;
      # With envoy's default 1 s window, list changes reach the workers late.
      # In tests, builders added around an EDS stream reopen then got no
      # requests at all.
      common_lb_config.update_merge_window = "0s";
      load_balancing_policy.policies = [
        {
          typed_extension_config = {
            name = "envoy.load_balancing_policies.override_host";
            typed_config = {
              "@type" = "type.googleapis.com/envoy.extensions.load_balancing_policies.override_host.v3.OverrideHost";
              override_host_sources = [ { header = "x-nix-worker"; } ];
              fallback_policy.policies = [
                {
                  typed_extension_config = {
                    name = "envoy.load_balancing_policies.least_request";
                    typed_config."@type" = "type.googleapis.com/envoy.extensions.load_balancing_policies.least_request.v3.LeastRequest";
                  };
                }
              ];
            };
          };
        }
      ];
      health_checks = [ (healthCheck "") ];
      eds_cluster_config = {
        service_name = name;
        eds_config = {
          resource_api_version = "V3";
          api_config_source = {
            api_type = "GRPC";
            transport_api_version = "V3";
            grpc_services = [
              {
                envoy_grpc = {
                  cluster_name = "sched";
                  # While no scheduler serves, Envoy waits up to 30 s between
                  # tries to open the stream again. A takeover reaches Envoy
                  # by a probe of `sched`, so trying once a probe is enough.
                  retry_policy.retry_back_off = {
                    base_interval = "0.5s"; # Envoy's own
                    max_interval = probeDown;
                  };
                };
              }
            ];
          };
        };
      };
    };

  schedCluster =
    upstreamTls
    // http2
    // {
      name = "sched";
      type = "STRICT_DNS";
      connect_timeout = "5s";
      # Only one node is ever SERVING, so never enter panic mode.
      health_checks = [ (healthCheck "nix.scheduler") ];
      common_lb_config.healthy_panic_threshold.value = 0;
      load_assignment = {
        cluster_name = "sched";
        endpoints = [ { lb_endpoints = map endpoint (lib.toList cfg.scheduler); } ];
      };
    };

  systemMatch =
    system:
    lib.optionalAttrs (system != cfg.defaultSystem) {
      headers = [
        {
          name = "x-nix-system";
          string_match.exact = system;
        }
      ];
    };

  # Envoy reads the builder list from the scheduler over its own connection.
  # A route for it here would let any client read the list.
  edsRoute = {
    match = {
      prefix = "/envoy.service.endpoint.v3.EndpointDiscoveryService/";
      grpc = { };
    };
    direct_response.status = 404;
  };

  schedRoute = {
    match = {
      prefix = "/nix.remote.Scheduler/";
      grpc = { };
    };
    route = {
      cluster = "sched";
      timeout = "0s";
      retry_policy = retryDeadHost;
    };
  };

  # An evicted or restarted backend stays resolvable and healthy for two
  # probe intervals. Nothing reached it, so try the next host instead.
  retryDeadHost = {
    retry_on = "connect-failure,refused-stream";
    num_retries = 2;
    retry_host_predicate = [
      {
        name = "envoy.retry_host_predicates.previous_hosts";
        typed_config."@type" =
          "type.googleapis.com/envoy.extensions.retry.host.previous_hosts.v3.PreviousHostsPredicate";
      }
    ];
    host_selection_retry_max_attempts = 3;
  };

  routesFor = system: [
    {
      match = {
        prefix = "/";
        grpc = { };
      }
      // systemMatch system;
      route = {
        cluster = system;
        timeout = "0s";
        retry_policy = retryDeadHost;
      };
    }
  ];

  tunnels = cfg.tunnel.listen != null;

  # Builders that connect to the balancer (`--tunnel`). `hostId` picks the
  # tunnel for a request. The builder's name was checked against its
  # certificate when it opened the tunnel, so here the chain is enough.
  tunnelCluster =
    name: hostId:
    upstreamTlsFor null
    // http2
    // {
      inherit name;
      # The default lets three requests at a time wait for a tunnel.
      circuit_breakers.thresholds = map (limits: limits // { max_retries = 1000000; }) http2.circuit_breakers.thresholds;
      connect_timeout = "5s";
      lb_policy = "CLUSTER_PROVIDED";
      cluster_type = {
        name = "envoy.clusters.reverse_connection";
        typed_config = {
          "@type" =
            "type.googleapis.com/envoy.extensions.clusters.reverse_connection.v3.ReverseConnectionClusterConfig";
          cleanup_interval = "60s";
          host_id_format = hostId;
        };
      };
    };

  # The common name of the builder's certificate if `tunnel.names` lists it.
  # Envoy gives the subject as text, common name first.
  # With `tunnel.spiffeId` a certificate without common name is known by
  # what follows that prefix in its SPIFFE ID.
  peerName =
    let
      pattern = lib.replaceStrings [ "." "*" ] [ "\\." "[^,+/\\\\]*" ];
      names = lib.concatMapStringsSep "|" pattern cfg.tunnel.names;
      prefix = lib.replaceStrings [ "." ] [ "\\." ] cfg.tunnel.spiffeId;
      byName = "re.extract(connection.subject_peer_certificate, r'^CN=(${names})(,|$)', r'\\1')";
      bySpiffeId = "re.extract(connection.uri_san_peer_certificate, r'^${prefix}([A-Za-z0-9._-]+)$', r'\\1')";
    in
    if cfg.tunnel.spiffeId == null then
      "%CEL(${byName})%"
    else
      # A certificate without URI has no such field to test, so ask for the name.
      "%CEL(connection.subject_peer_certificate.startsWith('CN=') ? ${byName} : ${bySpiffeId})%";

  # A builder joins the set its ALPN name asks for, under its certificate's name.
  tunnelChain = protocol: validation: {
    filter_chain_match.application_protocols = [ protocol ];
    transport_socket = {
      name = "envoy.transport_sockets.tls";
      typed_config = {
        "@type" = "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.DownstreamTlsContext";
        require_client_certificate = true;
        common_tls_context = {
          tls_certificate_sds_secret_configs = [ (certSds "lb" cfg.tls.certFile cfg.tls.keyFile) ];
          validation_context_sds_secret_config = caSds "ca" cfg.tls.upstream.caFile;
        };
      };
    };
    filters = [
      {
        name = "envoy.filters.network.reverse_tunnel";
        typed_config = {
          "@type" = "type.googleapis.com/envoy.extensions.filters.network.reverse_tunnel.v3.ReverseTunnel";
          inherit validation;
        };
      }
    ];
  };

  # Accept only a system name. Tunnels are also looked up by builder name,
  # so a builder must not be able to register under another builder's name.
  ownSystem = "%CEL(re.extract(request.headers['x-envoy-reverse-tunnel-cluster-id'], r'^([a-z0-9_]+-[a-z0-9]+)$', r'\\1'))%";

  tunnelListener = {
    name = "tunnels";
    address = (endpoint cfg.tunnel.listen).endpoint.address;
    listener_filters = [
      {
        name = "envoy.filters.listener.tls_inspector";
        typed_config."@type" =
          "type.googleapis.com/envoy.extensions.filters.listener.tls_inspector.v3.TlsInspector";
      }
    ];
    filter_chains = [
      # Envoy refuses a field that comes out empty only if it is the whole
      # field, which the tenant is; a builder sends its name there.
      (tunnelChain "nix-tunnel" {
        node_id_format = "${peerName}/%REQ(x-nix-instance)%";
        tenant_id_format = peerName;
      })
      (tunnelChain "nix-tunnel-any" {
        node_id_format = "any/${peerName}/%REQ(x-nix-instance)%";
        cluster_id_format = ownSystem;
        tenant_id_format = peerName;
      })
    ];
  };

  # A balancer that just started lacks its builders' tunnels for some
  # seconds. Nothing was sent to a builder when the connection fails.
  awaitTunnel = {
    retry_on = "connect-failure";
    num_retries = 10;
    retry_back_off = {
      base_interval = "0.5s";
      max_interval = "2s";
    };
  };

  # A tunnelled builder is known by a name, a dialled one by IP:port.
  tunnelRoute = {
    match = {
      prefix = "/";
      grpc = { };
      headers = [
        {
          name = "x-nix-worker";
          present_match = true;
        }
        {
          name = "x-nix-worker";
          string_match.safe_regex.regex = "^.+:[0-9]+$";
          invert_match = true;
        }
      ];
    };
    route = {
      cluster = "tunnelled";
      timeout = "0s";
      retry_policy = awaitTunnel;
    };
  };

  systemTunnelRoute = {
    cluster = "tunnelled-system";
    timeout = "0s";
    retry_policy = awaitTunnel;
  };

  # Path queries and uploads for a system that only tunnelled builders have.
  # Builds carry x-nix-worker and are routed by that header.
  tunnelledSystemRoute = system: {
    match = {
      prefix = "/";
      grpc = { };
      headers = [
        {
          name = "x-nix-system";
          string_match.exact = system;
        }
        {
          name = "x-nix-worker";
          present_match = false;
        }
      ];
    };
    route = systemTunnelRoute;
  };

  # Catch-all of a farm without dialled builders: requests for an unlisted
  # system, or for none, go to the tunnelled builders of the default system.
  defaultTunnelRoute = {
    match = {
      prefix = "/";
      grpc = { };
    };
    route = systemTunnelRoute;
    request_headers_to_add = [
      {
        header = {
          key = "x-nix-system";
          value = cfg.defaultSystem;
        };
        append_action = "OVERWRITE_IF_EXISTS_OR_ADD";
      }
    ];
  };

  systems = cfg.systems;
  # A system with dialled builders keeps using them.
  tunnelledSystems = lib.subtractLists systems cfg.tunnel.systems;
  ordered = lib.optionals (systems != [ ]) (lib.filter (s: s != cfg.defaultSystem) systems ++ [ cfg.defaultSystem ]);
in
{
  options.services.nix-grpc-farm-lb = {
    enable = lib.mkEnableOption "envoy load balancer for nix-grpc-daemon farm workers";

    listen = lib.mkOption {
      type = lib.types.str;
      default = "[::]:50051";
    };

    workers = lib.mkOption {
      type = lib.types.nullOr (lib.types.attrsOf (lib.types.nonEmptyListOf lib.types.str));
      default = null;
      visible = false;
      description = "Deprecated, use `systems`. Builders now register with the scheduler.";
    };

    systems = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      example = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      description = ''
        The systems the farm builds for. Each system has a worker cluster.
        Its members are the builders that are connected to the active
        scheduler and offer that system.

        A builder's `services.nix-grpc-daemon.advertise` is its address in
        the cluster, so it has to be an `IP:port`.

        Builders that connect to `tunnel.listen` are not in these clusters.
        List their systems in `tunnel.systems`. If all builders of the farm
        connect that way, set this to `[ ]`.
      '';
    };

    scheduler = lib.mkOption {
      type = lib.types.either lib.types.str (lib.types.listOf lib.types.str);
      example = [
        "10.0.0.4:50051"
        "10.0.0.5:50051"
      ];
      description = ''
        The node(s) with the `scheduler` role. With more than one, they
        take turns through niks3 and scheduler traffic goes to whichever
        holds the lock. A single string is a list of one.

        Envoy also gets the members of the worker clusters from the active
        scheduler, over the `StreamEndpoints` call. It authenticates with its
        own certificate, so the scheduler nodes need an access rule for it,
        for example `{ cn = "lb-*"; role = "trusted"; }`.
      '';
    };

    defaultSystem = lib.mkOption {
      type = lib.types.str;
      default = lib.head (systems ++ cfg.tunnel.systems);
      defaultText = lib.literalMD "first entry of `systems`, or of `tunnel.systems` if that is empty";
      description = "Cluster for requests without or with an unknown `x-nix-system` (store queries, uploads, `builtin`).";
    };

    healthCheckInterval = lib.mkOption {
      type = lib.types.str;
      default = "5s";
      description = "How often envoy probes gRPC health of workers and scheduler candidates. Two misses eject.";
    };

    admin = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = "127.0.0.1:9901";
      description = "Envoy admin listener (`/clusters`, `/stats`), or null.";
    };

    accessLog = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = ''
        Log one line per connection to the journal with the TLS handshake
        failure reason and the client certificate subject.
      '';
    };

    tunnel = {
      listen = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        example = "[::]:9000";
        description = ''
          Address of the tunnel port. Set this when some builders cannot be
          reached from the balancer, for example because they are behind NAT.
          Those builders connect to this port instead (their
          `services.nix-grpc-daemon.tunnel.balancers`) and receive their
          builds over that connection.

          A builder has to present a certificate signed by
          `tls.upstream.caFile`. The farm knows it by the common name of
          that certificate.

          Requires `tls.certFile` and `tls.upstream`.
        '';
      };
      systems = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        example = [ "x86_64-linux" ];
        description = ''
          Systems that only tunnelled builders build for.

          Path queries and uploads for one of these systems (the client
          sets it with `system=`) are sent to a tunnelled builder of that
          system. Without this they go to `defaultSystem`. A system that
          is also in `systems` is ignored here.

          This does not affect builds: a build always reaches the builder
          the scheduler picked.
        '';
      };
      names = lib.mkOption {
        type = lib.types.listOf (lib.types.strMatching "[A-Za-z0-9._*-]+");
        default = [
          "worker"
          "worker-*"
        ];
        description = ''
          Which certificates may open a tunnel, by common name. `*` stands
          for any characters.

          Every tunnel receives requests meant for builders, so list only
          the names of builder certificates. A client certificate signed by
          the same CA, such as `ci-1`, is then refused.
        '';
      };
      spiffeId = lib.mkOption {
        type = lib.types.nullOr (lib.types.strMatching "spiffe://[a-z0-9._-]+/([A-Za-z0-9._-]+/)*");
        default = null;
        example = "spiffe://example.org/farm/worker/";
        description = ''
          Which certificates may open a tunnel, by SPIFFE ID, next to
          those of `tunnel.names`. A certificate may if its ID is this
          prefix followed by one more segment, and that segment is the
          builder's name. Meant for certificates without a common name, as
          SPIRE issues them.
        '';
      };
      threads = lib.mkOption {
        type = lib.types.ints.between 1 256;
        default = 4;
        description = ''
          Number of Envoy worker threads. Only used when `tunnel.listen` is
          set.

          A thread can only use the tunnels it holds itself, so a builder
          needs at least one tunnel per thread. Keep the builders'
          `services.nix-grpc-daemon.tunnel.count` at this value or above;
          with fewer, some requests to that builder fail.
        '';
      };
    };

    maxStreams = lib.mkOption {
      type = lib.types.ints.positive;
      default = 1024;
      description = "HTTP/2 streams per connection, both directions. Must exceed client `max-builds`.";
    };

    tls = {
      certFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "PEM server certificate presented to clients. Plaintext listener if unset.";
      };
      keyFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
      };
      clientCaFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = ''
          Verify client certificates against this CA and forward the subject and
          SPIFFE ID to workers in `x-forwarded-client-cert`. Clients without a certificate
          are still accepted so bearer tokens keep working. The header is
          always overwritten, a client cannot inject one.
        '';
      };
      upstream = {
        certFile = lib.mkOption {
          type = lib.types.nullOr lib.types.path;
          default = null;
          description = ''
            Client certificate envoy presents to workers. Its CN must match the
            workers' `services.nix-grpc-daemon.trustedProxies`. Plaintext to
            workers if unset.
          '';
        };
        keyFile = lib.mkOption {
          type = lib.types.nullOr lib.types.path;
          default = null;
        };
        caFile = lib.mkOption {
          type = lib.types.nullOr lib.types.path;
          default = null;
          description = "CA that signed the workers' server certificates.";
        };
        sni = lib.mkOption {
          type = lib.types.nullOr lib.types.str;
          default = null;
          description = "SNI and name to verify on worker certificates. Unset verifies the chain only.";
        };
        spiffeId = lib.mkOption {
          type = lib.types.nullOr (lib.types.strMatching "spiffe://.+/");
          default = null;
          example = "spiffe://example.org/farm/worker/";
          description = ''
            Verify workers by SPIFFE ID in place of {option}`sni`: the ID in a
            worker's certificate must start with this prefix. Use it when
            {option}`caFile` is the bundle of a trust domain, which signs
            other workloads too.
          '';
        };
      };
    };
  };

  config = lib.mkIf cfg.enable {
    warnings = lib.optional (cfg.workers != null) ''
      services.nix-grpc-farm-lb.workers is deprecated and its addresses are ignored.
      Set `systems = [ ${lib.concatMapStringsSep " " (s: ''"${s}"'') (lib.attrNames cfg.workers)} ];`
      and give every builder an `advertise` of the form IP:port.
    '';
    services.nix-grpc-farm-lb = lib.mkIf (cfg.workers != null) {
      systems = lib.mkDefault (lib.attrNames cfg.workers);
      scheduler = lib.mkDefault (lib.head cfg.workers.${cfg.defaultSystem});
    };
    assertions = [
      {
        assertion = cfg.tls.upstream.sni == null || cfg.tls.upstream.spiffeId == null;
        message = "services.nix-grpc-farm-lb.tls.upstream.sni and spiffeId exclude each other";
      }
      {
        assertion = (cfg.tls.certFile == null) == (cfg.tls.keyFile == null);
        message = "services.nix-grpc-farm-lb.tls.certFile and keyFile go together";
      }
      {
        assertion = cfg.tls.clientCaFile == null || cfg.tls.certFile != null;
        message = "services.nix-grpc-farm-lb.tls.clientCaFile requires tls.certFile";
      }
      {
        assertion =
          (cfg.tls.upstream.certFile == null)
          == (cfg.tls.upstream.keyFile == null)
          && (cfg.tls.upstream.certFile == null) == (cfg.tls.upstream.caFile == null);
        message = "services.nix-grpc-farm-lb.tls.upstream.{certFile,keyFile,caFile} go together";
      }
      {
        assertion = systems != [ ] || tunnels;
        message = "services.nix-grpc-farm-lb.systems is empty and tunnel.listen is unset: the balancer would reach no builder";
      }
      {
        assertion = systems != [ ] || !tunnels || cfg.tunnel.systems != [ ];
        message = "services.nix-grpc-farm-lb.systems is empty, so tunnel.systems has to list the systems of the tunnelled builders";
      }
      {
        assertion = cfg.tunnel.systems == [ ] || tunnels;
        message = "services.nix-grpc-farm-lb.tunnel.systems requires tunnel.listen";
      }
      {
        assertion = !tunnels || (cfg.tls.certFile != null && cfg.tls.upstream.certFile != null);
        message = "services.nix-grpc-farm-lb.tunnel.listen requires tls.certFile and tls.upstream";
      }
    ];
    # restart in one step instead of stop ... activate ... start, so a
    # deploy is a sub-second blip that the client's connect retry absorbs.
    systemd.services.envoy.stopIfChanged = false;
    # The envoy module has no option for flags.
    systemd.services.envoy.serviceConfig.ExecStart = lib.mkIf tunnels (
      lib.mkForce "${lib.getExe config.services.envoy.package} -c ${json.generate "envoy.json" config.services.envoy.settings} --concurrency ${toString cfg.tunnel.threads}"
    );

    services.envoy = {
      enable = true;
      package = lib.mkDefault pkgs.envoy-bin;
      # Validation resolves STRICT_DNS names, which the build sandbox cannot.
      requireValidConfig = false;
      settings = {
        node = {
          id = "nix-grpc-farm-lb";
          cluster = "nix-grpc-farm";
        };
        bootstrap_extensions = lib.mkIf tunnels [
          {
            name = "envoy.bootstrap.reverse_tunnel.upstream_socket_interface";
            typed_config = {
              "@type" =
                "type.googleapis.com/envoy.extensions.bootstrap.reverse_tunnel.upstream_socket_interface.v3.UpstreamReverseConnectionSocketInterface";
              stat_prefix = "upstream_reverse_connection";
            };
          }
        ];
        admin = lib.mkIf (cfg.admin != null) { address = (endpoint cfg.admin).endpoint.address; };
        static_resources = {
          listeners = lib.optional tunnels tunnelListener ++ [
            {
              name = "farm";
              address = (endpoint cfg.listen).endpoint.address;
              access_log = lib.optional cfg.accessLog (stderrLog "conn peer=%DOWNSTREAM_REMOTE_ADDRESS% tls=%DOWNSTREAM_TLS_VERSION% subject=\"%DOWNSTREAM_PEER_SUBJECT%\" sni=%REQUESTED_SERVER_NAME% flags=%RESPONSE_FLAGS% tls_fail=\"%DOWNSTREAM_TRANSPORT_FAILURE_REASON%\" rx=%BYTES_RECEIVED% tx=%BYTES_SENT% ms=%DURATION%");
              filter_chains = [
                (
                  downstreamTls
                  // {
                  filters = [
                    {
                      name = "envoy.filters.network.http_connection_manager";
                      typed_config = {
                        "@type" =
                          "type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager";
                        stat_prefix = "farm";
                        codec_type = "HTTP2";
                        stream_idle_timeout = "0s";
                        http2_protocol_options = {
                          max_concurrent_streams = cfg.maxStreams;
                          connection_keepalive = {
                            interval = "10s";
                            timeout = "5s";
                          };
                        };
                        forward_client_cert_details = "SANITIZE_SET";
                        # The URI too: a node matches `spiffe://` rules on it.
                        set_current_client_cert_details = {
                          subject = true;
                          uri = true;
                        };
                        route_config.virtual_hosts = [
                          {
                            name = "farm";
                            domains = [ "*" ];
                            routes = [
                              edsRoute
                              schedRoute
                            ]
                            ++ lib.optional tunnels tunnelRoute
                            ++ map tunnelledSystemRoute tunnelledSystems
                            ++ lib.concatMap routesFor ordered
                            ++ lib.optional (systems == [ ]) defaultTunnelRoute;
                          }
                        ];
                        http_filters = [
                          {
                            name = "envoy.filters.http.router";
                            typed_config."@type" = "type.googleapis.com/envoy.extensions.filters.http.router.v3.Router";
                          }
                        ];
                      };
                    }
                  ];
                }
                )
              ];
            }
          ];
          clusters =
            map workerCluster systems
            ++ [ schedCluster ]
            ++ lib.optionals tunnels [
              (tunnelCluster "tunnelled" "%REQ(x-nix-worker)%")
              (tunnelCluster "tunnelled-system" "%REQ(x-nix-system)%")
            ];
        };
      };
    };
  };
}
