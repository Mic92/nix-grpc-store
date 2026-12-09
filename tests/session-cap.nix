# A worker that has as many sessions as it keeps evicts those that only
# asked before those that held an upload or a build. The daemons run in the
# build sandbox as in sanitize-smoke; the collector's dry run tells whose
# temp roots are gone.
{
  pkgs,
  package,
  nix,
}:
pkgs.stdenv.mkDerivation {
  name = "nix-grpc-store-session-cap";
  nativeBuildInputs = [
    nix
    package
  ];
  buildCommand = ''
    export HOME=$TMPDIR
    export NIX_DAEMON_SOCKET_PATH=$TMPDIR/daemon.sock
    export NIX_CONFIG="experimental-features = nix-command"

    trap 'rc=$?; kill %1 %2 2>/dev/null || true; [ $rc = 0 ] || cat nixd.log daemon.log copy.log' EXIT
    nix daemon --store "local?root=$TMPDIR/remote" 2> nixd.log &
    for _ in $(seq 50); do
      [ -e "$NIX_DAEMON_SOCKET_PATH" ] && break
      sleep 0.2
    done
    nix-grpc-daemon --listen 127.0.0.1:50051 \
      --proxy-socket "$NIX_DAEMON_SOCKET_PATH" \
      --proxy-store "unix://$NIX_DAEMON_SOCKET_PATH?root=$TMPDIR/remote" 2> daemon.log &

    plugin=$(echo ${package}/lib/nix/nix-grpc-store-versions/*/nix-grpc-store.so)
    store="grpc://127.0.0.1:50051?insecure=1"
    src="local?root=$TMPDIR/src"
    client() { nix --option plugin-files "$plugin" "$@"; }
    for _ in $(seq 50); do
      client store info --store "$store" > /dev/null 2>&1 && break
      sleep 0.2
    done

    drv() {
      nix-instantiate --store "$src" -E "derivation { name = \"$1\"; system = builtins.currentSystem; builder = \"/bin/sh\"; args = [ \"-c\" \"echo > \$out\" ]; }"
    }
    build() { client build --no-link --eval-store "$src" --store "$store" "$@"; }
    # Names a session only for what the worker already has.
    copy() { client copy --no-check-sigs --from "$src" --to "$store" "$@" 2> copy.log; }

    # A session that held an upload and nothing else: a writer may not
    # repair, so its build is refused once the derivation is uploaded.
    uploaded=$(drv uploaded)
    build --repair "$uploaded^out" 2> refused.log || true
    grep -q 'may not call BuildDerivation(repair)' refused.log

    # A session that held a build: the worker has the derivation, and holds
    # it before a build this sandbox may not allow. The client first asks
    # what is missing, and the worker's shared nix-daemon connection roots
    # the derivation it reads for that answer, so the session also asks for
    # a path nothing else roots.
    echo kept > kept
    kept=$(nix-store --store "$src" --add kept)
    built=$(drv built)
    copy "$built" "$kept"
    build "$built^out" "$kept" || true

    # Sessions that only asked. With the two above, three more than
    # SessionRoots::defaultCap: the first of them has to go, and before it
    # the two above if a worker took all sessions alike.
    echo first > first
    echo other > other
    first=$(nix-store --store "$src" --add first)
    other=$(nix-store --store "$src" --add other)
    copy "$first" "$other"
    copy "$first"
    for _ in $(seq 256); do
      copy "$other"
    done

    for _ in $(seq 50); do
      nix-store --store "local?root=$TMPDIR/remote" --gc --print-dead > dead
      grep -q -F -x "$first" dead && break
      sleep 0.2
    done
    if ! grep -q -F -x "$first" dead; then
      echo "no session was evicted" >&2
      exit 1
    fi
    if grep -F -x -e "$uploaded" -e "$kept" dead; then
      echo "evicted before the sessions that only asked" >&2
      exit 1
    fi
    touch $out
  '';
}
