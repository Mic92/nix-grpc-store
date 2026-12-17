# End-to-end test: run nix-grpc-daemon backed by the system nix-daemon,
# then drive it from a Nix client that loads the plugin and speaks grpc://.
#
# Verifies the whole stack:
#   nix CLI → plugin → gRPC → nix-grpc-daemon → unix:// nix-daemon → LocalStore
{
  pkgs,
  nixPkgs,
  module,
  mockOidc,
  e2eTests,
  # "main", "upload" or "bench"
  phase ? "main",
}:

let
  oidcAudience = "grpc://localhost:50052";
  # mockoidc serves discovery under /oidc on :8080, tokens are minted on :8081/issue.
  oidcConfig = (pkgs.formats.json { }).generate "oidc.json" {
    allow_insecure = true;
    providers.mock = {
      issuer = "http://127.0.0.1:8080/oidc";
      audience = oidcAudience;
      rules = [
        {
          bound_subject = [ "repo:myorg/*" ];
          scopes = [ "write" ];
        }
        {
          bound_claims.repository_owner = [ "admins" ];
          scopes = [ "admin" ];
        }
        {
          bound_claims.groups = [ "readers" ];
          scopes = [ "read" ];
        }
      ];
    };
  };
  # Certs live under /run so they are freshly generated on every test run
  # (a store path would be cached and eventually expire).
  certDir = "/run/nix-grpc-certs";
  # Static throwaway signing key: the ACL subtest needs the daemon's
  # nix-daemon to trust a key at eval time (trusted-public-keys is static
  # nix.conf), so it cannot be generated at runtime like the TLS certs.
  signingSecretKey = "nix-grpc-test-1:1/icU6Hlts+rG2LxnM8NoIMcrLWAzdCgJEOLjewE8DxGQKUPC9+LF07Ci6sEjhQP2G50TfF9TkQFBwwVRW5FXw==";
  signingPublicKey = "nix-grpc-test-1:RkClDwvfixdOwourBI4UD9hudE3xfU5EBQcMFUVuRV8=";
in
pkgs.testers.runNixOSTest {
  name = "nix-grpc-store-${phase}";
  globalTimeout = 600;

  # The Rust tests in tests/e2e run on the driver host and drive the VM through
  # an agent on vsock, so independent tests overlap. The backdoor brings the
  # vsock device.
  sshBackdoor.enable = true;
  defaults.virtualisation.qemu.enableSharedMemory = true;
  defaults.imports = [ (import ./lib/e2e-agent.nix { inherit e2eTests; }) ];

  nodes.machine =
    { config, lib, ... }:
    {
      imports = [
        module
        ./lib/envoy-proxy.nix
      ];

      virtualisation.memorySize = 2048;
      virtualisation.diskSize = 24576;
      # The default overlay lives in RAM, and the 1 GiB uploads need more.
      virtualisation.writableStoreUseTmpfs = false;
      virtualisation.cores = 2;

      # Must be a Nix version the plugin bundle contains a build for.
      nix.package = nixPkgs.nix-everything;
      nix.settings = {
        experimental-features = [ "nix-command" "ca-derivations" ];
        # Keep the benchmark deterministic and offline.
        substituters = [ ];
        trusted-public-keys = [ signingPublicKey ];
      };

      programs.nix-grpc-store.enable = true;
      services.nix-grpc-daemon = {
        enable = true;
        listen = "127.0.0.1:50051";
        logLevel = "debug";
        idleTimeout = 3;
        # Test VM disk is ~1 GiB.
        minFree = "0";
        # Reuse the client bundle so the test doesn't compile the project twice.
        package = config.programs.nix-grpc-store.package;
        buildLogRetention = "1h";
      };
      # Bulk-upload subtest needs the daemon to be a trusted user so
      # nix copy --to can add unsigned paths.
      services.nix-grpc-daemon.trustClients = true;


      environment.systemPackages = [
        pkgs.perf
        pkgs.curl
        pkgs.openssl
      ];
      # Allow perf to resolve kernel symbols and record system-wide as root.
      boot.kernel.sysctl."kernel.kptr_restrict" = 0;
      boot.kernel.sysctl."kernel.perf_event_paranoid" = -1;

      # A trivial derivation we can add / build without network.
      environment.etc."hello.nix".text = ''
        derivation {
          name = "hello-grpc";
          system = builtins.currentSystem;
          builder = "/bin/sh";
          args = [ "-c" "echo hello-over-grpc > $out" ];
        }
      '';

      # Builders write arbitrary bytes to stderr; the log stream must carry
      # them.
      environment.etc."rawlog.nix".text = ''
        derivation {
          name = "rawlog-grpc";
          system = builtins.currentSystem;
          builder = "/bin/sh";
          args = [ "-c" "printf 'not utf-8: \\377\\n' >&2; echo rawlog-over-grpc > $out" ];
        }
      '';

      # Bench corpora as input-addressed outputs: CA paths from `nix store
      # add` are re-hashed on import (RewritingSink), skewing the benchmark.
      environment.etc."blob.nix".text = ''
        let
          mk = name: cmd:
            derivation {
              inherit name;
              system = builtins.currentSystem;
              builder = "/bin/sh";
              args = [ "-c" cmd ];
              PATH = builtins.storePath "${pkgs.coreutils}" + "/bin";
            };
        in
        {
          rand = mk "blob-rand" "dd if=/dev/urandom of=$out bs=1M count=256 status=none";
          text = mk "blob-text" "base64 /dev/zero | head -c $((256*1024*1024)) > $out";
        }
      '';
      system.extraDependencies = [ pkgs.coreutils ];

      # Self-signed CA plus server/client leaf certs for the mTLS subtest.
      systemd.services.nix-grpc-certs = {
        wantedBy = [ "multi-user.target" ];
        path = [ pkgs.openssl ];
        serviceConfig = {
          Type = "oneshot";
          RemainAfterExit = true;
          RuntimeDirectory = "nix-grpc-certs";
          RuntimeDirectoryPreserve = true;
        };
        script = ''
          cd ${certDir}
          openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
            -keyout ca.key -out ca.pem -subj /CN=nix-grpc-ca
          issue() {
            openssl req -newkey rsa:2048 -nodes \
              -keyout $1.key -out $1.csr -subj /CN=$2
            openssl x509 -req -in $1.csr -days 1 \
              -CA ca.pem -CAkey ca.key -set_serial 0x$RANDOM \
              -extfile <(printf 'subjectAltName=DNS:localhost') \
              -out $1.pem
          }
          issue server localhost
          issue client localhost
          # Distinct CNs for the ACL subtest.
          issue ro ro-client
          issue rw rw-client
          issue stranger stranger
          openssl req -newkey rsa:2048 -nodes \
            -keyout expired.key -out expired.csr -subj /CN=localhost
          openssl x509 -req -in expired.csr -not_before 20200101000000Z -not_after 20200102000000Z \
            -CA ca.pem -CAkey ca.key -set_serial 0x$RANDOM -out expired.pem

          # Two SPIFFE trust domains for the bundle-map subtest: ca.pem is
          # nt.example, other-ca.pem is other.example.
          openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
            -keyout other-ca.key -out other-ca.pem -subj /CN=other-ca
          svid() {
            openssl req -newkey rsa:2048 -nodes \
              -keyout $1.key -out $1.csr -subj /O=SPIRE
            openssl x509 -req -in $1.csr -days 1 \
              -CA $2.pem -CAkey $2.key -set_serial 0x$RANDOM \
              -extfile <(printf 'subjectAltName=URI:%s' "$3") \
              -out $1.pem
          }
          svid svid-client ca spiffe://nt.example/farm/client/one
          svid svid-stranger ca spiffe://nt.example/stranger
          svid svid-other other-ca spiffe://other.example/mirror
          # other.example's CA signs an nt.example ID.
          svid svid-forged other-ca spiffe://nt.example/farm/client/one
          x5c() { openssl x509 -in $1 -outform der | base64 -w0; }
          cat > spiffe-bundles.json <<EOF
          {"trust_domains": {
            "nt.example": {"keys": [{"kty": "RSA", "use": "x509-svid", "x5c": ["$(x5c ca.pem)"]}]},
            "other.example": {"keys": [{"kty": "RSA", "use": "x509-svid", "x5c": ["$(x5c other-ca.pem)"]}]}
          }}
          EOF
          chmod a+r ${certDir}/*
        '';
      };

      systemd.services.mock-oidc = {
        wantedBy = [ "multi-user.target" ];
        serviceConfig.ExecStart = "${lib.getExe mockOidc} -addr 127.0.0.1:8080";
      };

      # Second instance with mTLS and OIDC (module covers only one; hand-roll).
      # Not ordered after mock-oidc on purpose: the issuer may be down at boot.
      systemd.services.nix-grpc-daemon-mtls = {
        wantedBy = [ "multi-user.target" ];
        after = [
          "nix-daemon.socket"
          "nix-grpc-certs.service"
        ];
        requires = [ "nix-grpc-certs.service" ];
        serviceConfig.StateDirectory = "nix-grpc-daemon-mtls";
        serviceConfig.ExecStart = ''
          ${lib.getExe config.services.nix-grpc-daemon.package} --sandbox --listen 127.0.0.1:50052 \
            --proxy-socket /nix/var/nix/daemon-socket/socket \
            --tls-cert ${certDir}/server.pem --tls-key ${certDir}/server.key \
            --client-ca ${certDir}/ca.pem \
            --oidc-config ${oidcConfig} \
            --allow localhost=trusted \
            --allow ro-client=read-only \
            --allow rw-client=write \
            --allow-anonymous read-only \
            --metrics-listen 127.0.0.1:9464
        '';
      };

      systemd.services.nix-grpc-daemon-strict = {
        wantedBy = [ "multi-user.target" ];
        after = [
          "nix-daemon.socket"
          "nix-grpc-certs.service"
        ];
        requires = [ "nix-grpc-certs.service" ];
        serviceConfig.StateDirectory = "nix-grpc-daemon-strict";
        serviceConfig.ExecStart = ''
          ${lib.getExe config.services.nix-grpc-daemon.package} --sandbox --listen 127.0.0.1:50053 \
            --proxy-socket /nix/var/nix/daemon-socket/socket \
            --tls-cert ${certDir}/server.pem --tls-key ${certDir}/server.key \
            --client-ca ${certDir}/ca.pem \
            --allow localhost=trusted
        '';
      };

      systemd.services.nix-grpc-daemon-spiffe = {
        wantedBy = [ "multi-user.target" ];
        after = [
          "nix-daemon.socket"
          "nix-grpc-certs.service"
        ];
        requires = [ "nix-grpc-certs.service" ];
        serviceConfig.StateDirectory = "nix-grpc-daemon-spiffe";
        serviceConfig.ExecStart = ''
          ${lib.getExe config.services.nix-grpc-daemon.package} --sandbox --listen 127.0.0.1:50054 \
            --proxy-socket /nix/var/nix/daemon-socket/socket \
            --tls-cert ${certDir}/server.pem --tls-key ${certDir}/server.key \
            --client-spiffe-bundles ${certDir}/spiffe-bundles.json \
            --allow 'spiffe://nt.example/farm/client/*=trusted' \
            --allow spiffe://other.example/mirror=read-only \
            --allow localhost=trusted
        '';
      };
    };

  testScript = { nodes, ... }: ''
    ${import ./lib/e2e.nix { inherit e2eTests; }}
    machine.wait_for_unit("nix-daemon.socket")
    machine.wait_for_unit("nix-grpc-daemon.socket")

    env = {
        "NGS_CERT_DIR": "${certDir}",
        "NGS_OIDC_AUDIENCE": "${oidcAudience}",
        "NGS_SIGNING_KEY": "${signingSecretKey}",
    }
  '' + pkgs.lib.optionalString (phase == "main") ''
    # The nix-daemon registers a session's link under its own state
    # directory, named by the hash of the link as it spells it (without '//',
    # '.' or '..'). A store whose state directory is not the nix-daemon's
    # looks for that entry elsewhere, and its GC socket is the wrong one: the
    # hold fails. A sessions directory spelled otherwise still holds.
    with subtest("a hold registers where the store's state directory says"):
        exe = "${pkgs.lib.getExe nodes.machine.services.nix-grpc-daemon.package}"
        path = machine.succeed("echo other-state > /tmp/other-state-input && nix-store --add /tmp/other-state-input").strip()
        name = path.removeprefix("/nix/store/")
        # A session's QueryValidPaths of it holds the path (the plugin sends a
        # session with builds only); the status is in the trailers, the
        # message percent-encoded with its colours.
        machine.succeed(f"printf '\\000\\000\\000\\000\\{len(name) + 2:03o}\\012\\{len(name):03o}%s' {name} > /tmp/other-state-query")
        hold = (
            "curl -sS --http2-prior-knowledge -D - -o /dev/null -H 'content-type: application/grpc' -H 'te: trailers'"
            " -H 'x-nix-session: 0123456789abcdef0123456789abcdef' --data-binary @/tmp/other-state-query"
            " http://127.0.0.1:50059/nix.remote.NixRemote/QueryValidPaths"
        )
        store = "unix:///nix/var/nix/daemon-socket/socket?state=/tmp/other-state"
        machine.succeed(
            f"systemd-run --unit other-state -p Type=notify -p StateDirectory=other-state -- {exe} --listen 127.0.0.1:50059 --proxy-store '{store}'"
        )
        out = machine.succeed(hold)
        assert "grpc-status: 13" in out and "/tmp/other-state/gcroots/auto/" in out, out
        # Spelled with '//', '.' and a '..' after a symlink, which the kernel
        # resolves elsewhere: under --sandbox the daemon may write only the
        # sessions directory it checked, which must be the one its links name.
        machine.succeed(
            "systemctl stop other-state",
            "mkdir -p /tmp/elsewhere/link-target && ln -sfn /tmp/elsewhere/link-target /var/lib/spelling-link",
            f"systemd-run --unit other-spelling -p Type=notify -E STATE_DIRECTORY=/var/lib/spelling-link/..//other-spelling/./ -- {exe} --sandbox --listen 127.0.0.1:50059",
        )
        out = machine.succeed(hold)
        assert "grpc-status: 0" in out, out
        roots = machine.succeed("nix-store --gc --print-roots").splitlines()
        # Each line is '"<link>" -> <path>'.
        assert any(r.startswith('"/var/lib/other-spelling/sessions/') and r.endswith(f" -> {path}") for r in roots), roots
        # Where this process may not search, the registration is not found
        # either way: the hold fails.
        machine.succeed(
            "systemctl stop other-spelling",
            "mkdir -p /tmp/locked-state/gcroots/auto && chmod 0700 /tmp/locked-state/gcroots/auto",
            f"systemd-run --unit locked-state -p Type=notify -p User=nix-grpc-daemon -p StateDirectory=locked-state -- {exe} --listen 127.0.0.1:50059 --proxy-store 'unix:///nix/var/nix/daemon-socket/socket?state=/tmp/locked-state'",
        )
        out = machine.succeed(hold)
        assert "grpc-status: 13" in out and "cannot look for" in out and "/tmp/locked-state/gcroots/auto/" in out, out
        machine.succeed("systemctl stop locked-state")

    with subtest("daemon lifecycle"):
        run_e2e({"machine": machine}, env, "lifecycle::", "--test-threads=1")

    with subtest("transfers, access control, logs and metrics"):
        run_e2e({"machine": machine}, env, "transfer::", "access::", "--test-threads=4")

    with subtest("kept build logs expire"):
        machine.succeed(
            "mkdir -p /nix/var/log/nix/drvs/zy /nix/var/log/nix/drvs/zx",
            "echo old > /nix/var/log/nix/drvs/zy/old-retention.drv.bz2",
            "touch -m -d '1 day ago' /nix/var/log/nix/drvs/zy/old-retention.drv.bz2",
            "echo fresh > /nix/var/log/nix/drvs/zx/fresh-retention.drv.bz2",
            # A read and a chmod make atime and ctime fresh, which must not count.
            "cat /nix/var/log/nix/drvs/zy/old-retention.drv.bz2 > /dev/null",
            "chmod 0644 /nix/var/log/nix/drvs/zy/old-retention.drv.bz2",
            "systemd-tmpfiles --clean",
        )
        machine.fail("test -e /nix/var/log/nix/drvs/zy/old-retention.drv.bz2")
        machine.succeed("test -e /nix/var/log/nix/drvs/zx/fresh-retention.drv.bz2")
  '' + pkgs.lib.optionalString (phase == "bench") ''
    run_e2e({"machine": machine}, env, "bench::", "--test-threads=1")
  '' + pkgs.lib.optionalString (phase == "upload") ''
    with subtest("concurrent uploads of one input"):
        run_e2e({"machine": machine}, env, "upload::", "--test-threads=1")
  '';
}
