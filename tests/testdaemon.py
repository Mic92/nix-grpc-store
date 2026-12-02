"""A nix-grpc-daemon for a test, on ports it binds itself: started on port 0,
it says on its startup line which ports those became."""

import atexit
import os
import re
import socket
import socketserver
import struct
import subprocess
import tempfile
import threading
import time

# How long a test waits for a daemon before it fails.
PATIENCE = 60
# Readings of a daemon asleep, every thread of it, with nothing new in its
# log, after which it is taken never to log its startup line.
IDLE_READINGS = 100
# serve()'s tick, at most 1 s (src/daemon/main.cc). A wait counts its steps,
# each at most TICK_S (Steps): a pause of the whole sandbox pauses the daemon
# too, and spends at most one step of it.
TICK_S = 1
# The daemon's times, named as in its source: a silent peer is pinged after
# KEEPALIVE_TIME_S and dropped KEEPALIVE_TIMEOUT_S later (src/keepalive.hh);
# a gone client's builds are held HOLD_S for its return (sched::Core::holdMs),
# and a placement nobody claims is given back after EXPECT_TIMEOUT_S
# (Builder::expectTimeout).
KEEPALIVE_TIME_S = 20
KEEPALIVE_TIMEOUT_S = 20
HOLD_S = 60
EXPECT_TIMEOUT_S = 60


class Steps:
    """A wait's time, counted in steps of at most TICK_S, against `limit`
    seconds."""

    def __init__(self, limit):
        self.limit = limit
        self.waited = 0.0
        self.last = time.monotonic()

    def over(self):
        now = time.monotonic()
        self.waited += min(now - self.last, TICK_S)
        self.last = now
        return self.waited > self.limit


class Hello(socketserver.BaseRequestHandler):
    def handle(self):
        if self.request.recv(8):
            self.request.sendall(struct.pack("<Q", 0x6478696F))
        while self.request.recv(4096):
            pass


def greeter(path):
    """A nix-daemon that only says hello: the builder takes no builds while
    its local nix-daemon does not answer (Coordinator::askLocalDaemon).

    A connection's error is printed, and the greeter goes on serving. It stops
    and is joined at exit, before the interpreter finalizes: a daemon thread
    still writing then holds stderr's lock, and finalization aborts the test
    (testdaemon-test.py)."""
    srv = socketserver.UnixStreamServer(path, Hello)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()

    # Exit functions run before finalization, and after the interpreter joins
    # the non-daemon threads, which is why this thread is a daemon one.
    @atexit.register
    def stop():
        srv.shutdown()
        thread.join()
        srv.server_close()


def start(daemon, tmp, *args, wrap=(), greet=False, **popen):
    """The daemon, and the file its log goes to, in a directory of its own
    under `tmp`, which the test removes. Its nix-daemon socket is a path there
    where nothing listens, so a builder in it takes no builds, unless `greet`
    puts a greeter there."""
    own = tempfile.mkdtemp(dir=tmp)
    log = os.path.join(own, "daemon.log")
    if greet:
        greeter(os.path.join(own, "nix-daemon"))
    argv = [*wrap, daemon, "--proxy-socket", os.path.join(own, "nix-daemon"), *args]
    with open(log, "w") as out:
        return subprocess.Popen(argv, stdout=out, stderr=subprocess.STDOUT, **popen), log


def asleep(pid):
    """Every thread of `pid` asleep, state S in /proc (none, once it is gone).
    A task in a frozen cgroup reads S as well, so a daemon frozen without the
    test counts as asleep. Without /proc (not Linux) this is never true, and
    startup waits for the line or the daemon's exit only."""
    try:
        names = os.listdir(f"/proc/{pid}/task")
    except OSError:
        return False
    states = []
    for name in names:
        try:
            with open(f"/proc/{pid}/task/{name}/stat") as f:
                line = f.readline()
        except OSError:
            continue
        states.append(line[line.rfind(")") + 2])
    return bool(states) and all(s == "S" for s in states)


def startup(proc, log):
    """The fields of the daemon's startup line. None if it exits without one,
    or once every thread of it is found asleep with its log unchanged
    IDLE_READINGS readings running: a daemon that will not log the line. A
    daemon hung otherwise (running, in D or T, or logging other lines) is
    waited for PATIENCE, counted in steps of at most TICK_S."""
    idle = 0
    seen = -1
    steps = Steps(PATIENCE)
    while True:
        gone = proc.poll() is not None
        with open(log) as f:
            text = f.read()
        for line in text.splitlines(keepends=True):
            if " event=startup " in line and line.endswith("\n"):
                return dict(re.findall(r'(\w+)=("[^"]*"|\S*)', line))
        if gone:
            return None
        idle = idle + 1 if len(text) == seen and asleep(proc.pid) else 0
        if idle >= IDLE_READINGS:
            return None
        seen = len(text)
        time.sleep(0.1)
        if steps.over():
            print(f"startup: no startup line within {PATIENCE} s")
            return None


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
