"""Relays connections from LISTEN to the nix-daemon socket TARGET, and
appends every byte the clients send to OUT."""

import os
import socket
import sys
import threading

listen, target, out = sys.argv[1:4]
lock = threading.Lock()


def pump(src, dst, record):
    try:
        while data := src.recv(65536):
            if record:
                with lock, open(out, "ab") as f:
                    f.write(data)
            dst.sendall(data)
    finally:
        try:
            dst.shutdown(socket.SHUT_WR)
        except OSError:
            pass


if os.path.exists(listen):
    os.unlink(listen)
server = socket.socket(socket.AF_UNIX)
server.bind(listen)
server.listen(64)
while True:
    client, _ = server.accept()
    daemon = socket.socket(socket.AF_UNIX)
    try:
        daemon.connect(target)
    except OSError as err:
        # nix-daemon is down: this client fails, later ones may not.
        print(f"cannot reach {target}: {err}", file=sys.stderr, flush=True)
        daemon.close()
        client.close()
        continue
    threading.Thread(target=pump, args=(client, daemon, True), daemon=True).start()
    threading.Thread(target=pump, args=(daemon, client, False), daemon=True).start()
