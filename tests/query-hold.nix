# A path the garbage collector takes between a worker's validity query and
# its hold for the session is not answered present. The daemons run in the
# build sandbox as in sanitize-smoke. A relay between nix-grpc-daemon and
# the nix daemon deletes the path when the hold for it passes, before it
# hands the hold on, and counts the validity queries of the path.
{
  pkgs,
  package,
  nix,
}:
pkgs.stdenv.mkDerivation {
  name = "nix-grpc-store-query-hold";
  nativeBuildInputs = [
    nix
    package
    pkgs.grpcurl
    pkgs.openssl
    pkgs.python3
  ];
  buildCommand = ''
    export HOME=$TMPDIR
    export NIX_DAEMON_SOCKET_PATH=$TMPDIR/daemon.sock
    export NIX_CONFIG="experimental-features = nix-command"
    remote="local?root=$TMPDIR/remote"
    src="local?root=$TMPDIR/src"
    relay=$TMPDIR/relay.sock

    touch nixd.log relay.log daemon.log build.log ro.log
    trap 'rc=$?; kill %1 %2 %3 %4 2>/dev/null || true; [ $rc = 0 ] || cat nixd.log relay.log daemon.log build.log ro.log' EXIT
    nix daemon --store "$remote" 2> nixd.log &
    for _ in $(seq 50); do
      [ -e "$NIX_DAEMON_SOCKET_PATH" ] && break
      sleep 0.2
    done

    # The worker has the source and not the derivation that uses it.
    echo kept > kept
    kept=$(nix-store --store "$remote" --add kept)
    drv=$(nix-instantiate --store "$src" -E 'derivation { name = "uses-kept"; system = builtins.currentSystem; builder = "/bin/sh"; args = [ "-c" "echo > $out" ]; src = ./kept; }')
    nix-store --store "$src" --query --references "$drv" | grep -q -F -x "$kept"

    python3 ${./delete-before-hold.py} "$relay" "$NIX_DAEMON_SOCKET_PATH" "$kept" deleted \
      timeout 60 nix-store --store "$remote" --delete "$kept" 2> relay.log &
    for _ in $(seq 50); do
      [ -e "$relay" ] && break
      sleep 0.2
    done
    nix-grpc-daemon --listen 127.0.0.1:50051 \
      --proxy-socket "$relay" \
      --proxy-store "unix://$relay?root=$TMPDIR/remote" 2> daemon.log &

    plugin=$(echo ${package}/lib/nix/nix-grpc-store-versions/*/nix-grpc-store.so)
    store="grpc://127.0.0.1:50051?insecure=1"
    client="nix --option plugin-files $plugin"
    for _ in $(seq 50); do
      $client store info --store "$store" > /dev/null 2>&1 && break
      sleep 0.2
    done

    # A build first asks, for its session, what the worker has of the
    # derivation's closure, and uploads the rest. The build itself may not
    # be allowed in this sandbox.
    timeout 300 $client build --no-link --eval-store "$src" --store "$store" "$drv^out" 2> build.log || true

    if [ "$(cat deleted 2> /dev/null)" != 0 ]; then
      echo "the path was not deleted between the query and the hold" >&2
      exit 1
    fi
    if ! nix-store --store "$remote" --check-validity "$kept"; then
      echo "a path deleted before it was held was answered present" >&2
      exit 1
    fi

    # A query that names no session holds nothing, and nix-daemon is asked
    # once.
    before=$(wc -l < deleted.queries)
    timeout 60 nix-store --option plugin-files "$plugin" --store "$store" --check-validity "$kept"
    asked=$(($(wc -l < deleted.queries) - before))
    if [ "$asked" != 1 ]; then
      echo "a query without a session was asked of nix-daemon $asked times" >&2
      exit 1
    fi

    # A read-only caller holds nothing, so its session does not make
    # nix-daemon asked twice.
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
      -addext subjectAltName=IP:127.0.0.1 -keyout tls.key -out tls.pem 2> /dev/null
    nix-grpc-daemon --listen 127.0.0.1:50052 --tls-cert tls.pem --tls-key tls.key \
      --client-ca tls.pem --allow-anonymous read-only \
      --proxy-socket "$relay" \
      --proxy-store "unix://$relay?root=$TMPDIR/remote" 2> ro.log &
    query="grpcurl -cacert tls.pem -import-path ${../proto} -proto nix_remote.proto"
    for _ in $(seq 50); do
      $query -d "{}" 127.0.0.1:50052 nix.remote.NixRemote/QueryValidPaths > /dev/null 2>&1 && break
      sleep 0.2
    done
    before=$(wc -l < deleted.queries)
    $query -H "x-nix-session: ro" -d "{\"paths\": [\"$(basename "$kept")\"]}" \
      127.0.0.1:50052 nix.remote.NixRemote/QueryValidPaths
    asked=$(($(wc -l < deleted.queries) - before))
    if [ "$asked" != 1 ]; then
      echo "a read-only query with a session was asked of nix-daemon $asked times" >&2
      exit 1
    fi
    touch $out
  '';
}
