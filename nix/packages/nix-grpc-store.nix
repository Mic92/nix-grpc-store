{
  lib,
  abseil-cpp,
  stdenv,
  meson,
  ninja,
  pkg-config,
  protobuf,
  grpc,
  openssl,
  prometheus-cpp,
  zstd,
  bzip2,
  curl,
  nlohmann_json,
  jwt-cpp,
  jemalloc,
  python3,
  mold,
  # Nix component libraries. When building the client plugin these must be
  # ABI-compatible with the `nix` binary that will dlopen() the .so; the NixOS
  # client module passes `config.nix.package.libs.*` here for that reason.
  nix-store,
  nix-util,
  # "plugin" leaves the daemon out of the source and the build.
  components ? "all",
}:

let
  server = components == "all";
in
stdenv.mkDerivation {
  pname = if server then "nix-grpc-store" else "nix-grpc-store-plugin";
  version = lib.fileContents ../../.version;
  src = lib.fileset.toSource {
    root = ../..;
    fileset = lib.fileset.unions (
      [
        ../../.clang-tidy
        ../../.version
        ../../meson.build
        ../../meson.options
        ../../pch/client_pch.hh
        ../../proto/nix_remote.proto
        ../../src/client
        ../../src/keepalive.hh
        ../../src/macro-compat.hh
        ../../src/nix-compat.hh
        ../../src/path-info-wire.hh
        ../../src/pump.hh
        ../../src/top-down.hh
      ]
      ++ lib.optionals server [
        ../../pch/daemon_pch.hh
        ../../proto/eds.proto
        ../../src
        ../../fuzz
        ../../tests/.clang-tidy
        ../../tests/farm-mock.py
        ../../tests/farm-client-test.cc
        ../../tests/farm-sim-test.cc
        ../../tests/farm-client-test.sh
        ../../tests/oidc-test.cc
        ../../tests/oidc-test.sh
        ../../tests/acl-test.cc
        ../../tests/build-log-test.cc
        ../../tests/xfcc-test.cc
        ../../tests/sbpl-test.cc
        ../../tests/sandbox-test.cc
        ../../tests/takeover-test.cc
        ../../tests/take-over-option-test.cc
        ../../tests/log-spill-test.cc
        ../../tests/push-test.cc
        ../../tests/daemon-probe-test.cc
        ../../tests/tunnel-test.cc
        ../../tests/builder-test.cc
        ../../tests/local-store-test.cc
        ../../tests/plugin-loader-test.cc
        ../../tests/upload-claims-test.cc
        ../../tests/top-down-test.cc
        ../../tests/upload-spool-test.cc
        ../../tests/call-test.cc
        ../../tests/nar-fetcher-test.cc
        ../../tests/executor-test.cc
        ../../tests/retry-test.cc
        ../../tests/scheduler-test.cc
        ../../tests/dispatcher-test.cc
        ../../tests/http-test.cc
        ../../tests/dispatcher-bench.cc
        ../../tests/scheduler-grpc-bench.cc
        ../../tests/testdaemon.py
        ../../tests/startup-line-test.py
        ../../tests/keepalive-test.py
        ../../tests/plugin-client.cc
        ../../tests/listen-test.py
        ../../tests/testdaemon-bound-test.py
        ../../tests/testdaemon-test.py
        ../../tests/client-gone-test.py
        ../../tests/built-here-test.py
        ../../tests/client-keepalive-test.py
        ../../tests/keepalive-client.cc
      ]
    );
  };

  mesonFlags = lib.optional (!server) "-Dcomponents=plugin";

  doCheck = server;
  nativeCheckInputs = [ python3 ];
  # The tests bind loopback mock servers.
  __darwinAllowLocalNetworking = true;

  nativeBuildInputs = [
    meson
    ninja
    pkg-config
    protobuf
    grpc
  ]
  ++ lib.optional stdenv.hostPlatform.isLinux mold;

  buildInputs = [
    grpc
    openssl
    protobuf
    zstd
    nix-store
    nix-util
  ]
  ++ lib.optionals server [
    abseil-cpp
    prometheus-cpp
    curl
    nlohmann_json
    jwt-cpp
    jemalloc
    bzip2
  ];

  # Frame pointers for perf in the VM test. DWARF goes to the debug output,
  # unstripped it dragged every -dev input into the runtime closure.
  env.NIX_CFLAGS_COMPILE = "-fno-omit-frame-pointer";
  separateDebugInfo = true;

  meta = {
    description = "gRPC transport for the Nix remote store protocol";
    license = lib.licenses.mit;
  }
  // lib.optionalAttrs server { mainProgram = "nix-grpc-daemon"; };
}
