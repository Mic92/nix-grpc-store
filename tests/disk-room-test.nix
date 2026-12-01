# A builder with free inodes but less room than a NAR it must fetch: the
# fetch is answered out of space, which the client takes elsewhere, for the
# drv itself and for an input of it.
{
  pkgs,
  nixPkgs,
  module,
  niks3,
}:
let
  apiToken = "disk-room-token-that-is-at-least-36-characters-long";
  niks3Url = "http://localhost:5751";
  store = "grpc://127.0.0.1:50051?insecure=1";
  client = "local?root=/tmp/cli";
  # 1 MiB, more than the room the test leaves.
  pad = pkgs.lib.concatStrings (pkgs.lib.replicate 65536 "0123456789abcdef");
  expr = pkgs.writeText "drvs.nix" ''
    { src ? null }:
    let
      system = builtins.currentSystem;
    in
    rec {
      # A drv whose one reference is `src`.
      usesSrc = derivation {
        name = "uses-src";
        inherit system;
        builder = "/bin/sh";
        args = [ "-c" "test -s ''${builtins.storePath src} && echo used > $out" ];
      };
      big = derivation {
        name = "big-drv";
        inherit system;
        builder = "/bin/sh";
        args = [ "-c" "echo big > $out" ];
        pad = "${pad}";
      };
      input = derivation {
        name = "big-input";
        inherit system;
        builder = "/bin/sh";
        args = [ "-c" "i=0; while [ $i -lt 65536 ]; do printf 0123456789abcdef; i=$((i + 1)); done > $out" ];
      };
      user = derivation {
        name = "uses-big-input";
        inherit system;
        builder = "/bin/sh";
        args = [ "-c" "test -s ''${input} && echo used > $out" ];
      };
    }
  '';
in
pkgs.testers.runNixOSTest {
  name = "nix-grpc-disk-room";
  globalTimeout = 600;
  nodes.machine =
    { config, ... }:
    {
      imports = [
        module
        (import ./lib/niks3-node.nix {
          inherit pkgs niks3 apiToken;
          listenHost = "localhost";
        })
      ];
      virtualisation.memorySize = 2048;
      virtualisation.diskSize = 4096;
      nix.package = nixPkgs.nix-everything;
      nix.settings.experimental-features = [ "nix-command" ];
      programs.nix-grpc-store.enable = true;
      environment.systemPackages = [ pkgs.curl ];
      services.nix-grpc-daemon = {
        enable = true;
        listen = "127.0.0.1:50051";
        logLevel = "debug";
        trustClients = true;
        # Its errors reach the client as "<drv>: roomless: ...".
        workerName = "roomless";
        # Builds still come below any free space.
        minFree = "0";
        package = config.programs.nix-grpc-store.package;
        niks3 = {
          package = niks3.packages.${pkgs.stdenv.hostPlatform.system}.niks3;
          url = niks3Url;
          tokenFile = toString (pkgs.writeText "niks3-token" apiToken);
          cacheUrl = niks3Url;
          publicKeys = [ "farm-test-1:RkClDwvfixdOwourBI4UD9hudE3xfU5EBQcMFUVuRV8=" ];
        };
      };
    };

  testScript = ''
    import os

    machine.wait_for_unit("niks3.service")
    machine.wait_for_open_port(5751)
    machine.wait_for_unit("nix-grpc-daemon.socket")

    def inst(attr):
        return machine.succeed(f"nix-instantiate --store '${client}' ${expr} -A {attr}").strip()

    def only_in_niks3(path):
        machine.succeed(f"curl -sf ${niks3Url}/$(basename {path} | cut -d- -f1).narinfo")
        # A build's session still roots what it built: end that nix-daemon
        # connection, as its expiry would.
        machine.succeed(
            f"pids=$(nix-store -q --roots {path} | "
            r"sed -n 's/^{temp:\([0-9]*\)} -> .*/\1/p'); "
            '[ -z "$pids" ] || kill -9 $pids; for p in $pids; do tail --pid=$p -f /dev/null; done'
        )
        machine.succeed(f"nix-store --delete {path}")
        machine.fail(f"nix path-info {path}")

    big, inp, user = inst("big"), inst("input"), inst("user")

    # The drv itself only in niks3.
    machine.succeed(f"nix copy --store '${client}' --to '${store}' {big}")
    only_in_niks3(big)

    # An input's output only in niks3, its user's drv here.
    machine.succeed(f"nix build --no-link --store '${store}' --eval-store '${client}' {inp}^*", timeout=300)
    out = machine.succeed(f"nix-store --store '${client}' -q --outputs {inp}").strip()
    only_in_niks3(out)
    machine.succeed(f"nix copy --store '${client}' --to '${store}' {user}")

    # A source only in niks3, and a drv that refers to it, only in the client.
    src = machine.succeed("echo room > /tmp/src && nix store add-file --store '${client}' /tmp/src").strip()
    machine.succeed(f"nix copy --store '${client}' --to '${store}' {src}")
    only_in_niks3(src)
    uses_src = machine.succeed(f"nix-instantiate --store '${client}' ${expr} -A usesSrc --argstr src {src}").strip()

    # The store's filesystem shrunk to what it holds and 256 KiB: inodes to
    # spare, bytes fewer than either NAR.
    used = int(machine.succeed("df --output=used -B1 /nix/.rw-store | tail -n1"))
    machine.succeed(f"mount -o remount,size={used + 256 * 1024} /nix/.rw-store")
    left = int(machine.succeed("df --output=avail -B1 /nix/store | tail -n1"))
    assert 0 < left < 1024 * 1024, left

    def bounced(drv):
        return machine.fail(
            f"nix build --no-link --store '${store}&reschedule-retries=0' --eval-store '${client}' {drv}^* 2>&1",
            timeout=300,
        )

    with subtest("a drv the builder has no room to fetch is given back"):
        said = bounced(big)
        assert f"{os.path.basename(big)}: roomless: out of space: " in said, said

    with subtest("an input the builder has no room to fetch sends the drv elsewhere"):
        said = bounced(user)
        assert f"{os.path.basename(user)}: roomless: out of space: " in said, said

    # Now not a byte left; inodes still to spare.
    used = int(machine.succeed("df --output=used -B1 /nix/.rw-store | tail -n1"))
    machine.succeed(f"mount -o remount,size={used} /nix/.rw-store")
    left = int(machine.succeed("df --output=avail -B1 /nix/store | tail -n1"))
    assert left == 0, left

    with subtest("an upload the full builder cannot complete is answered out of space"):
        # The builder completes the drv's reference from niks3, and nix's
        # error of that fetch does not say why.
        said = machine.fail(f"nix copy --store '${client}' --to '${store}&restart-grace=1' {uses_src} 2>&1", timeout=300)
        assert "out of space: " in said and ", retrying" in said, said

    with subtest("the full builder answers a path query out of space"):
        absent = "/nix/store/00000000000000000000000000000000-absent"
        said = machine.fail(f"nix path-info --store '${store}&restart-grace=1' {absent} 2>&1", timeout=300)
        assert "out of space: " in said, said
  '';
}
