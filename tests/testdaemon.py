"""A nix-grpc-daemon for a test, on ports it binds itself: started on port 0,
it says on its startup line which ports those became."""

import os
import re
import socket
import subprocess
import tempfile
import time

# How long a test waits for a daemon before it fails.
PATIENCE = 60


def start(daemon, tmp, *args, wrap=(), **popen):
    """The daemon, and the file its log goes to, in a directory of its own
    under `tmp`, which the test removes. Its nix-daemon socket is a path there
    where nothing listens, so a builder in it takes no builds."""
    own = tempfile.mkdtemp(dir=tmp)
    log = os.path.join(own, "daemon.log")
    argv = [*wrap, daemon, "--proxy-socket", os.path.join(own, "nix-daemon"), *args]
    with open(log, "w") as out:
        return subprocess.Popen(argv, stdout=out, stderr=subprocess.STDOUT, **popen), log


def startup(proc, log):
    """The fields of the daemon's startup line. None if it exits, or PATIENCE
    passes, without one."""
    deadline = time.monotonic() + PATIENCE
    while True:
        gone = proc.poll() is not None or time.monotonic() > deadline
        with open(log) as f:
            for line in f:
                if " event=startup " in line and line.endswith("\n"):
                    return dict(re.findall(r'(\w+)=("[^"]*"|\S*)', line))
        if gone:
            return None
        time.sleep(0.05)


def connect(port):
    """A connection to the gRPC server on `port` that has sent the HTTP/2
    client preface and read the server's SETTINGS frame header, the first
    thing a server sends. None if none came."""
    sock = socket.socket()
    sock.settimeout(PATIENCE)
    try:
        sock.connect(("127.0.0.1", port))
        sock.sendall(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + bytes([0, 0, 0, 4, 0, 0, 0, 0, 0]))
        head = b""
        while len(head) < 9:
            chunk = sock.recv(9 - len(head))
            if not chunk:
                break
            head += chunk
    except OSError:
        head = b""
    if len(head) == 9 and head[3] == 4:
        return sock
    sock.close()
    return None


def stop(proc):
    """Ends the daemon. A builder's first SIGTERM only stops it taking work."""
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
