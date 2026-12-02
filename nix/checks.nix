{
  pkgs,
  packages,
  nixPackages,
  nixToolsWithPlugin,
  nixosModule,
  niks3,
  tribuchet,
  flakeletDaemon,
}:
let
  inherit (pkgs) lib;
  k3s = import ../tests/k3s.nix {
    inherit pkgs niks3;
    chart = ../deploy/helm/nix-grpc-farm;
    dockerWorker = packages.docker;
    dockerLb = packages.docker-lb;
    dockerClient = packages.docker-client;
    nixPkgs = nixPackages;
    clientModule = nixosModule;
  };
  # Drop once NixOS/nixpkgs#563394 reaches nixos-unstable.
  clangTools = pkgs.llvmPackages_22.clang-tools.overrideAttrs (old: {
    buildInputs = (old.buildInputs or [ ]) ++ [ pkgs.bash ];
  });
in
# Every per-version plugin package doubles as a compile check.
lib.filterAttrs (name: _: lib.hasPrefix "plugin-" name) packages
// {
  # contrib/build-client.sh against a fake nix and clock.
  build-client =
    pkgs.runCommand "build-client-self-test"
      {
        nativeBuildInputs = with pkgs; [
          bash
          coreutils
          gnused
          gnugrep
          python3
          zstd
        ];
      }
      ''
        bash ${../contrib/build-client.sh} --self-test > self-test.txt || {
          cat self-test.txt
          exit 1
        }
        cp self-test.txt $out
      '';
  # A grpc:// URL is only understood when the plugin registered the scheme.
  nix-with-plugin = pkgs.runCommand "nix-with-plugin-check" { } ''
    HOME=$TMPDIR ${packages.nix-with-plugin}/bin/nix --extra-experimental-features nix-command \
      store info --store 'grpc://127.0.0.1:1?insecure=1' 2>log || true
    grep -q "gRPC StoreInfo" log

    # grpc-linger: an --option read before the plugin is loaded reaches the
    # setting and the environment a build hook inherits, the default comes
    # from that environment, and NIX_CONFIG sets it too.
    nix="${packages.nix-with-plugin}/bin/nix --extra-experimental-features nix-command"
    sent=$(HOME=$TMPDIR $nix --option grpc-linger 7 eval --impure --raw --store dummy:// \
      --expr 'builtins.getEnv "NIX_GRPC_LINGER"')
    taken=$(HOME=$TMPDIR NIX_GRPC_LINGER=9 $nix config show grpc-linger)
    conf=$(HOME=$TMPDIR NIX_CONFIG='grpc-linger = 5' $nix config show grpc-linger)
    echo "grpc-linger: sent $sent, taken $taken, conf $conf"
    test "$sent $taken $conf" = "7 9 5"

    # grpc-lease travels the same way. release-lease needs it, and a
    # scheduler that does not answer fails the release within connect-timeout
    # plus 10 s, naming only the id's first 8 characters.
    sent=$(HOME=$TMPDIR $nix --option grpc-lease chain-7 eval --impure --raw --store dummy:// \
      --expr 'builtins.getEnv "NIX_GRPC_LEASE"')
    taken=$(HOME=$TMPDIR NIX_GRPC_LEASE=chain-9 $nix config show grpc-lease)
    echo "grpc-lease: sent $sent, taken $taken"
    test "$sent $taken" = "chain-7 chain-9"
    HOME=$TMPDIR $nix store info --store 'grpc://127.0.0.1:1?insecure=1&release-lease=true' 2>none.log && exit 1
    grep -q "no lease to end" none.log
    HOME=$TMPDIR NIX_CONFIG='grpc-lease = abcdefgh-secret' $nix store info \
      --store 'grpc://127.0.0.1:1?insecure=1&release-lease=true&connect-timeout=1' 2>silent.log && exit 1
    grep -q "did not answer the release of lease 'abcdefgh'" silent.log
    if grep -q secret silent.log; then exit 1; fi
    touch $out
  '';
  nix-tools-with-plugin = pkgs.runCommand "nix-tools-with-plugin-check" { } ''
    HOME=$TMPDIR ${packages.nix-tools-with-plugin}/bin/nix --extra-experimental-features nix-command \
      store info --store 'grpc://127.0.0.1:1?insecure=1' 2>nix.log || true
    grep -q "gRPC StoreInfo" nix.log

    test -x ${packages.nix-tools-with-plugin}/bin/nix-eval-jobs
    grep -aqF '${packages.nix-tools-with-plugin.plugin}/lib/nix/plugins' \
      ${packages.nix-tools-with-plugin}/bin/nix-fast-build
    touch $out
  '';
  # LLVM 23 is not in the darwin cache yet.
  # Same clang as clang-tidy so compile_commands carry flags it understands.
  # No PCH: the cc-wrapper's hardening flags are not in compile_commands, so
  # clang-tidy could not load it.
  clang-tidy = (packages.default.override { stdenv = pkgs.llvmPackages_22.stdenv; }).overrideAttrs (old: {
    pname = "nix-grpc-store-clang-tidy";
    separateDebugInfo = false;
    nativeBuildInputs = old.nativeBuildInputs ++ [ clangTools ];
    mesonFlags = (old.mesonFlags or [ ]) ++ [ "-Db_pch=false" ];
    # Meson generates a clang-tidy target from .clang-tidy. The generated
    # protobuf headers must exist before it runs.
    buildPhase = ''
      ninja nix_remote.pb.h nix_remote.grpc.pb.h eds.pb.h eds.grpc.pb.h
      ninja clang-tidy
    '';
    installPhase = "touch $out";
    doCheck = false;
    dontFixup = true;
  });
  spec = pkgs.runCommand "nix-grpc-store-spec" { nativeBuildInputs = [ pkgs.quint ]; } ''
    cd ${../spec}
    export HOME=$TMPDIR
    quint typecheck scheduler.qnt
    quint typecheck push.qnt
    quint run scheduler.qnt --main schedFixed --invariant=safety --max-steps=30 --max-samples=30000
    ! quint run scheduler.qnt --main schedNoPush --invariant=safety --max-steps=30 --max-samples=30000
    ! quint run scheduler.qnt --main schedTerminal --invariant=safety --max-steps=30 --max-samples=30000
    # The scripted traces state what each of these variants breaks.
    quint test scheduler.qnt --main schedFixed --max-samples=100
    quint test scheduler.qnt --main schedNoRevoke --match dupBuildTest --max-samples=100
    quint test scheduler.qnt --main schedNoFence --match dupBuildTest --max-samples=100
    quint test scheduler.qnt --main schedNoReport --match dupBuildTest --max-samples=100
    quint test scheduler.qnt --main schedHelloSteal --match helloStealTest --max-samples=100
    quint test scheduler.qnt --main schedNoLease --match staleDoneTest --max-samples=100
    quint run push.qnt --main pushFixed --invariant=safety --max-steps=12 --max-samples=20000
    touch $out
  '';
  exit-stress = import ../tests/exit-stress.nix {
    inherit pkgs;
    nix = nixPackages.nix-everything;
    package = packages.default;
  };
}
// lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
  sanitize-smoke = import ../tests/sanitize-smoke.nix {
    inherit pkgs;
    nix = nixPackages.nix-everything;
    package = packages.default.overrideAttrs (old: {
      pname = "nix-grpc-store-asan";
      mesonFlags = (old.mesonFlags or [ ]) ++ [
        "-Db_sanitize=address,undefined"
        "-Db_lundef=false"
      ];
      hardeningDisable = [ "fortify" ];
    });
  };

  # Smoke run so the fuzz targets keep compiling and do not crash on an
  # empty input. Real campaigns run locally via scripts/fuzz.sh.
  fuzz = pkgs.runCommand "nix-grpc-store-fuzz-smoke" { } ''
    for f in ${packages.fuzzers}/bin/fuzz-*; do
      [ "$f" = ${packages.fuzzers}/bin/fuzz-gen-seeds ] && continue
      "$f" -runs=200 -malloc_limit_mb=256 2>&1 | tail -n2
    done
    touch $out
  '';

  # Exercises the README ACME/step-ca substituter example.
  acme-vm = import ../tests/acme-substituter-test.nix {
    inherit pkgs;
    e2eTests = pkgs.callPackage ../tests/e2e { };
    nixPkgs = nixPackages;
    module = nixosModule;
  };

  vm = import ../tests/nixos-test.nix {
    e2eTests = pkgs.callPackage ../tests/e2e { };
    mockOidc = niks3.packages.${pkgs.stdenv.hostPlatform.system}.mock-oidc-server;
    inherit pkgs;
    nixPkgs = nixPackages;
    module = nixosModule;
  };

  vm-upload = import ../tests/nixos-test.nix {
    e2eTests = pkgs.callPackage ../tests/e2e { };
    mockOidc = niks3.packages.${pkgs.stdenv.hostPlatform.system}.mock-oidc-server;
    inherit pkgs;
    nixPkgs = nixPackages;
    module = nixosModule;
    phase = "upload";
  };

  waits-bound = import ../tests/waits-bound.nix { inherit pkgs; };

  helm = import ../tests/helm.nix {
    inherit pkgs;
    chart = ../deploy/helm/nix-grpc-farm;
    lbModule = ../nixos/lb.nix;
    extraValues = [ k3s.chartValues ];
  };

  flakelet = import ../tests/flakelet.nix {
    inherit pkgs flakeletDaemon;
    module = nixosModule;
  };

  tunnel = import ../tests/tunnel.nix {
    inherit pkgs niks3;
    nixPkgs = nixPackages;
    module = nixosModule;
  };

  farm = import ../tests/farm.nix {
    e2eTests = pkgs.callPackage ../tests/e2e { };
    inherit pkgs niks3;
    mockOidc = niks3.packages.${pkgs.stdenv.hostPlatform.system}.mock-oidc-server;
    nixPkgs = nixPackages;
    module = nixosModule;
  };
}
// lib.optionalAttrs (pkgs.stdenv.hostPlatform.system == "x86_64-linux") (
  let
    # contrib/build-client.sh's chains through this scheduler to a Tribuchet
    # hub, in Tribuchet's package set, against this tree.
    lease =
      scenario:
      tribuchet.inputs.nixpkgs.legacyPackages.x86_64-linux.testers.runNixOSTest (
        import ../tests/lease-test.nix {
          tribuchet = tribuchet.packages.x86_64-linux.default;
          nixosModule = tribuchet.nixosModules.default;
          slowBuild = "${tribuchet}/nix/tests/cancel.nix";
          nixGrpcStore = ../.;
          inherit scenario;
        }
      );
  in
  {
    inherit k3s;
    lease = lease "chain";
    lease-queue = lease "queue";
  }
)
