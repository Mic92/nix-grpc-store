# ASan/UBSan smoke test inside the build sandbox: chroot stores plus a nix
# daemon on a unix socket. The client preloads the ASan runtime so the
# uninstrumented nix binary can dlopen() the sanitized plugin.
{
  pkgs,
  package,
  nix,
}:
# Same compiler as the plugin so the preloaded runtime matches it.
package.stdenv.mkDerivation {
  name = "nix-grpc-store-sanitize-smoke";
  nativeBuildInputs = [
    nix
    package
  ];
  buildCommand = ''
    export HOME=$TMPDIR
    export NIX_DAEMON_SOCKET_PATH=$TMPDIR/daemon.sock
    export NIX_CONFIG="experimental-features = nix-command"
    export ASAN_OPTIONS=abort_on_error=1:detect_leaks=0
    export UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1

    trap 'echo === nixd.log ===; cat nixd.log; echo === daemon.log ===; cat daemon.log' EXIT

    nix daemon --store "local?root=$TMPDIR/remote" 2> nixd.log &
    for _ in $(seq 50); do
      [ -e "$NIX_DAEMON_SOCKET_PATH" ] && break
      sleep 0.2
    done

    # The native RPCs read NARs from the filesystem, so they need the
    # chroot store's real root.
    nix-grpc-daemon --listen 127.0.0.1:50051 \
      --proxy-socket "$NIX_DAEMON_SOCKET_PATH" \
      --proxy-store "unix://$NIX_DAEMON_SOCKET_PATH?root=$TMPDIR/remote" \
      --log-level debug 2> daemon.log &
    daemon_pid=$!
    store="grpc://127.0.0.1:50051?insecure=1"

    plugin=$(echo ${package}/lib/nix/nix-grpc-store-versions/*/nix-grpc-store.so)
    # GCC links libasan/libubsan into the .so; clang leaves the runtime to
    # the executable, so preload its combined asan+ubsan DSO.
    asan_rt=$($CC -print-file-name=${
      if package.stdenv.cc.isClang then
        "libclang_rt.asan-${package.stdenv.hostPlatform.parsed.cpu.name}.so"
      else
        "libasan.so"
    })
    client() {
      LD_PRELOAD=$asan_rt nix --option plugin-files "$plugin" "$@"
    }

    for _ in $(seq 50); do
      client store info --store "$store" > /dev/null 2>&1 && break
      sleep 0.2
    done
    client store info --json --store "$store"

    # Exercise the pipelined NAR stream, bulk import and batched queries.
    mkdir small
    for i in $(seq 50); do
      head -c 4096 /dev/urandom > small/f$i
    done
    paths=$(cd small && nix-store --store "local?root=$TMPDIR/src" --add f*)
    client copy --no-check-sigs --from "local?root=$TMPDIR/src" --to "$store" $paths
    client copy --no-check-sigs --from "$store" --to "local?root=$TMPDIR/dst" $paths
    for p in $paths; do
      cmp "$TMPDIR/src/$p" "$TMPDIR/dst/$p"
    done

    # Paths the daemon lacks cost no query of their own, in the sort or
    # after it: `nix path-info` sorts twenty of them, then looks up each.
    mkdir absent
    for i in $(seq 20); do
      echo "$i" > absent/a$i
    done
    absent=$(cd absent && nix-store --store "local?root=$TMPDIR/src" --add a*)
    asked() { grep -c 'event=rpc_start method=QueryPathInfos ' daemon.log || true; }
    before=$(asked)
    client path-info --json --store "$store" $absent > absent.json
    made=$(( $(asked) - before ))
    echo "path-info of 20 absent paths: $made QueryPathInfos"
    [ "$made" = 1 ]

    # A path whose info the client holds is sorted by it even when the
    # daemon that answers the sort has no info for it: the copy still starts
    # with the path it refers to. The destination's program holds the copy,
    # once the client has walked the closure, until a daemon that has only
    # the reference has taken the address.
    drv=$(nix-instantiate --store "local?root=$TMPDIR/remote" \
      --expr 'derivation { name = "referrer"; system = "none"; builder = ./small/f1; }')
    ref=$(nix-store --store "local?root=$TMPDIR/remote" --query --references "$drv")
    nix-store --store "local?root=$TMPDIR/other" --add small/f1
    NIX_DAEMON_SOCKET_PATH=$TMPDIR/other.sock nix daemon --store "local?root=$TMPDIR/other" 2>> nixd.log &
    for _ in $(seq 50); do
      [ -e "$TMPDIR/other.sock" ] && break
      sleep 0.2
    done
    mkfifo walked go
    exec 3<> walked 4<> go
    printf '#!%s\necho > %s\nread -r _ < %s\nexec nix daemon --stdio --store "local?root=%s"\n' \
      "$SHELL" "$PWD/walked" "$PWD/go" "$TMPDIR/dst2" > gate
    chmod +x gate
    # Copies "$@" from the grpc store; while the copy is held, a daemon in
    # front of the nix daemon at socket $1 (store root $2) takes the
    # address. Sets $first to the first path the copy then sends.
    held_copy() {
      local socket=$1 root=$2
      shift 2
      client copy --no-check-sigs --from "$store" \
        --to "ssh-ng://localhost?remote-program=$PWD/gate" "$@" 2> copy.log &
      copy_pid=$!
      read -r -t 120 _ <&3
      kill "$daemon_pid"
      wait "$daemon_pid" || [ $? = 143 ]
      nix-grpc-daemon --listen 127.0.0.1:50051 \
        --proxy-socket "$socket" --proxy-store "unix://$socket?root=$root" \
        --log-level debug 2>> daemon.log &
      daemon_pid=$!
      for _ in $(seq 50); do
        client store info --store "$store" > /dev/null 2>&1 && break
        sleep 0.2
      done
      echo >&4
      wait "$copy_pid" || true
      cat copy.log
      first=$(grep -o "copying path '[^']*' from" copy.log | head -n 1 | cut -d "'" -f 2)
      echo "first copied: $first"
    }
    held_copy "$TMPDIR/other.sock" "$TMPDIR/other" "$drv"
    [ "$first" = "$ref" ]

    # So is an output this process has just built, by the info its build
    # returned: the builder makes the smaller of two output paths refer to
    # the larger, the daemon that answers the sort has neither, and the copy
    # still starts with the one that refers to nothing.
    printf '%s\n' '(derivation {' \
      '  name = "built"; system = builtins.currentSystem; builder = "/bin/sh"; outputs = [ "a" "b" ];' \
      '  args = [ "-c" "if [ $a \\< $b ]; then echo > $b; echo $b > $a; else echo > $a; echo $a > $b; fi" ];' \
      '}).all' > built.nix
    held_copy "$NIX_DAEMON_SOCKET_PATH" "$TMPDIR/remote" --no-recursive \
      --eval-store "local?root=$TMPDIR/eval" -f built.nix
    refs=$(nix-store --store "local?root=$TMPDIR/other" --query --references "$first")
    [ -z "$refs" ]

    # A derivation the copy lists as absent, which another client uploads
    # before this one would: the copy builds it and reads it from the daemon.
    # The evaluation store's program holds the copy, once it has listed what
    # it will build, until the other upload is done.
    drv2=$(nix-instantiate --store "local?root=$TMPDIR/eval" --expr 'derivation {
      name = "uploaded-elsewhere"; system = builtins.currentSystem; builder = "/bin/sh"; args = [ "-c" "echo > $out" ]; }')
    printf '#!%s\necho > %s\nread -r _ < %s\nexec nix daemon --stdio --store "local?root=%s"\n' \
      "$SHELL" "$PWD/walked" "$PWD/go" "$TMPDIR/eval" > evalgate
    chmod +x evalgate
    client copy --no-check-sigs --no-recursive --from "$store" --to "local?root=$TMPDIR/dst3" \
      --eval-store "ssh-ng://localhost?remote-program=$PWD/evalgate" "$drv2^*" 2> elsewhere.log &
    build_pid=$!
    read -r -t 120 _ <&3
    client copy --no-check-sigs --from "local?root=$TMPDIR/eval" --to "$store" "$drv2"
    echo >&4
    wait "$build_pid" && built=0 || built=$?
    cat elsewhere.log
    echo "copy of a derivation uploaded elsewhere: exit $built"
    [ "$built" = 0 ]

    kill "$daemon_pid"
    wait "$daemon_pid" || [ $? = 143 ] # SIGTERM is the expected exit
    if grep -E 'AddressSanitizer|runtime error' daemon.log; then
      echo "sanitizer reports in daemon log" >&2
      exit 1
    fi
    touch $out
  '';
}
