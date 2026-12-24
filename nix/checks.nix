{
  pkgs,
  packages,
  stableNix,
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
    touch $out
  '';
  dispatcher-stable-nix = pkgs.runCommand "dispatcher-stable-nix-check" { } ''
    HOME=$TMPDIR ${stableNix}/bin/nix --extra-experimental-features nix-command \
      --option plugin-files ${packages.plugin-dispatcher}/lib/nix/plugins \
      store info --store 'grpc://127.0.0.1:1?insecure=1' 2>&1 | tee log || true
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
  # tests/lazy-plugin-test.cc on the installed dispatcher, opened through a
  # symlink (as from a profile) that is switched to an install with a broken
  # client after the plugin is loaded: the client must come from the output
  # the plugin was mapped from. That client's entry calls a function nothing
  # defines and is linked lazily, so only RTLD_NOW makes it the store's error,
  # whose reason must name the client's file (as glibc and musl word it). Then:
  # under another Nix version there is no store type; a plugin whose file is
  # gone, or for which dladdr() fails (a preload shim), says so at open.
  lazy-plugin =
    pkgs.runCommandCC "nix-grpc-store-lazy-plugin"
      {
        nativeBuildInputs = [ pkgs.pkg-config ];
        buildInputs = [ nixPackages.nix-store ];
      }
      ''
        $CXX -std=c++23 -UNDEBUG -o lazy-plugin-test ${../tests/lazy-plugin-test.cc} \
          $(pkg-config --cflags --libs nix-store) -ldl
        versions=lib/nix/nix-grpc-store-versions/$(basename ${packages.default}/lib/nix/nix-grpc-store-versions/*)
        mkdir -p other/lib/nix/plugins other/$versions
        cp ${packages.default}/lib/nix/plugins/nix-grpc-store-loader.so other/lib/nix/plugins/
        cp ${packages.default}/$versions/nix-grpc-store.so other/$versions/
        echo 'void absent(void); void nix_grpc_store_open(void) { absent(); }' > client.c
        $CC -shared -fPIC -Wl,-z,lazy -o other/$versions/nix-grpc-store-impl.so client.c
        readelf -d other/$versions/nix-grpc-store-impl.so > dynamic
        if grep NOW dynamic; then exit 1; fi
        ln -s ${packages.plugin-dispatcher} current
        export HOME=$TMPDIR NIX_STATE_DIR=$TMPDIR/state
        ./lazy-plugin-test current/lib/nix/plugins/nix-grpc-store-loader.so current other
        fails() { local status=0; "$@" 2> log || status=$?; echo "exit status $status"; [ $status = 1 ]; }
        fails ./lazy-plugin-test other/lib/nix/plugins/nix-grpc-store-loader.so
        grep "could not load '.*nix-grpc-store-impl.so': .*nix-grpc-store-impl.so: [[:alpha:]]" log
        ./lazy-plugin-test other/lib/nix/plugins/nix-grpc-store-loader.so other-nix
        cp other/$versions/nix-grpc-store.so gone.so
        fails ./lazy-plugin-test ./gone.so gone
        grep "could not resolve the plugin's own file: .*gone.so': [[:alpha:]]" log
        echo 'int dladdr(const void *address, void *info) { return 0; }' > no-dladdr.c
        $CC -shared -fPIC -o no-dladdr.so no-dladdr.c
        fails env LD_PRELOAD=$PWD/no-dladdr.so ./lazy-plugin-test other/$versions/nix-grpc-store.so
        grep "could not resolve the plugin's own file: dladdr() names no file" log
        touch $out
      '';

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
