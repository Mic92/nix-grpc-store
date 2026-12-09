#!/usr/bin/env python3
"""A peer that goes silent without closing its connection is pinged and, when
it does not answer, dropped: the HTTP/2 keepalive (src/keepalive.hh) of
  daemon   the daemon's server, towards a client;
  builder  a builder's session, towards its scheduler;
  client   the store plugin, towards the daemon.
The silent peer is this test. It speaks HTTP/2 as far as a peer must before
anything is asked of it, its own SETTINGS and the ack of the other side's,
and answers nothing after that.

usage: keepalive-test.py daemon|builder <nix-grpc-daemon>
       keepalive-test.py client <plugin-client> <nix-grpc-store plugin>
"""

import os
import socket
import subprocess
import sys
import tempfile
import threading
import time

import testdaemon

SETTINGS, PING = 0x4, 0x6
ACK = 0x1
PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
# The ping comes after 20 s of silence (src/keepalive.hh) and the drop when
# gRPC gives up on the ping: about 80 s in all with gRPC 1.84.
PATIENCE = 240


def frame(kind, flags=0):
    return bytes([0, 0, 0, kind, flags, 0, 0, 0, 0])


def silent(sock, client, conns):
    """Is the silent peer on `sock`, as a client or as a server, until the
    other side closes or PATIENCE is over. Adds to `conns`, and returns, when
    each PING came and when the close did, None while it has not."""
    began = time.monotonic()
    conn = {"pings": [], "closed": None}
    conns.append(conn)
    skip = 0 if client else len(PREFACE)
    buf = b""
    try:
        sock.sendall((PREFACE if client else b"") + frame(SETTINGS))
        while True:
            left = began + PATIENCE - time.monotonic()
            if left <= 0:
                return conn
            sock.settimeout(left)
            chunk = sock.recv(65536)
            if not chunk:
                break
            buf += chunk
            skip, buf = skip - min(skip, len(buf)), buf[skip:]
            while len(buf) >= 9 and len(buf) >= 9 + int.from_bytes(buf[:3], "big"):
                kind, flags = buf[3], buf[4]
                buf = buf[9 + int.from_bytes(buf[:3], "big") :]
                if kind == SETTINGS and not flags & ACK:
                    sock.sendall(frame(SETTINGS, ACK))
                elif kind == PING and not flags & ACK:
                    conn["pings"].append(round(time.monotonic() - began, 1))
    except TimeoutError:
        return conn
    except ConnectionError:
        pass
    conn["closed"] = round(time.monotonic() - began, 1)
    return conn


def verdict(case, conns, log):
    for conn in conns:
        if conn["pings"] and conn["closed"] is not None:
            print(f"PASS: {case}: PING at +{conn['pings'][0]}s unanswered, connection closed at +{conn['closed']}s")
            return 0
    with open(log) as f:
        print(f"FAIL: {case}: no connection was pinged and then closed within {PATIENCE} s: {conns}\n--- log ---\n{f.read()}")
    return 1


def daemon(tmp, exe):
    proc, log = testdaemon.start(exe, tmp, "--listen", "127.0.0.1:0")
    try:
        port = (testdaemon.startup(proc, log) or {}).get("port", "")
        if not port.isdigit():
            print("FAIL: daemon: no startup line with a port")
            return 1
        conns = []
        with socket.create_connection(("127.0.0.1", int(port)), timeout=PATIENCE) as sock:
            silent(sock, True, conns)
        return verdict("daemon", conns, log)
    finally:
        testdaemon.stop(proc)


def server():
    """A server that is the silent peer on every connection it gets. Returns
    its port, the connections, and an event set once one of them was pinged
    and then closed. Its threads print nothing: a thread still printing when
    the interpreter exits aborts it."""
    listener = socket.create_server(("127.0.0.1", 0))
    conns = []
    dropped = threading.Event()

    def serve(sock):
        with sock:
            conn = silent(sock, False, conns)
        if conn["pings"] and conn["closed"] is not None:
            dropped.set()

    def accept():
        while True:
            sock, _ = listener.accept()
            threading.Thread(target=serve, args=(sock,), daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    return listener.getsockname()[1], conns, dropped


def builder(tmp, exe):
    port, conns, dropped = server()
    scheduler = f"http://127.0.0.1:{port}"
    proc, log = testdaemon.start(exe, tmp, "--listen", "127.0.0.1:0", "--role", "builder", "--scheduler", scheduler)
    try:
        dropped.wait(PATIENCE)
        return verdict("builder", conns, log)
    finally:
        testdaemon.stop(proc)


def client(tmp, exe, plugin):
    port, conns, dropped = server()
    log = os.path.join(tmp, "client.log")
    with open(log, "w") as out:
        argv = [exe, plugin, f"grpc://127.0.0.1:{port}?insecure=true"]
        proc = subprocess.Popen(argv, stdout=out, stderr=subprocess.STDOUT)
    try:
        dropped.wait(PATIENCE)
        return verdict("client", conns, log)
    finally:
        proc.kill()
        proc.wait()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        sys.exit({"daemon": daemon, "builder": builder, "client": client}[sys.argv[1]](tmp, *sys.argv[2:]))
