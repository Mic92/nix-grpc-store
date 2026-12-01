{
  pkgs,
  packages,
  nixPackages,
  nixToolsWithPlugin,
  nixosModule,
  niks3,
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
  # A grpc:// URL is only understood when the plugin registered the scheme.
  nix-with-plugin = pkgs.runCommand "nix-with-plugin-check" { } ''
    HOME=$TMPDIR ${packages.nix-with-plugin}/bin/nix --extra-experimental-features nix-command \
      store info --store 'grpc://127.0.0.1:1?insecure=1' 2>log || true
    grep -q "gRPC StoreInfo" log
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

  # A reload hands a node that is its own only builder over to its successor.
  handover = import ../tests/handover.nix {
    e2eTests = pkgs.callPackage ../tests/e2e { };
    inherit pkgs;
    nixPkgs = nixPackages;
    module = nixosModule;
  };

  # Reloads while older generations still build, among them a rollback.
  handover-chain = import ../tests/handover.nix {
    e2eTests = pkgs.callPackage ../tests/e2e { };
    inherit pkgs;
    nixPkgs = nixPackages;
    module = nixosModule;
    # A daemon that predates the links between generations (takeover.hh),
    # as a rollback starts one: the takeover before them.
    oldDaemon =
      (builtins.getFlake "github:Mic92/nix-grpc-store/4a1f866c92cd3181544d449ccfa30ee7f959e8eb")
      .packages.${pkgs.stdenv.hostPlatform.system}.default;
  };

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
// lib.optionalAttrs (pkgs.stdenv.hostPlatform.system == "x86_64-linux") { inherit k3s; }
