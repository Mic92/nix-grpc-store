#!/usr/bin/env python3
"""The daemon with its stderr a full pipe that nobody reads.

Told to stop, it logs "draining" and "signal_exit" from its main thread on
the way to STOPPING=1. Those lines go to the log writer: the daemon must say
STOPPING=1 while its stderr is still full. The pipe then stays unread until
the shutdown watchdog has acted: it waits for the queued lines too, so the
daemon is still there. Once the pipe is read it exits 0, and its lines are
on it in the order it logged them.

usage: stalled-stderr-test.py <nix-grpc-daemon>
"""

import os
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time

# Seconds. Only a daemon that is held up is waited for this long.
HELD_UP = 60
# Seconds the pipe stays unread once the daemon said STOPPING=1. The shutdown
# watchdog acts after six; a slower one can only let a daemon pass that
# leaves without its lines.
UNREAD = 20


def told(notify, state):
    """Whether the daemon notifies `state` within HELD_UP seconds."""
    deadline = time.monotonic() + HELD_UP
    try:
        while (wait := deadline - time.monotonic()) > 0:
            notify.settimeout(wait)
            if notify.recv(64) == state:
                return True
    except TimeoutError:
        pass
    return False


def main(daemon):
    notify = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    notify.bind("notify")
    err_read, err_write = os.pipe()
    proc = subprocess.Popen(
        [daemon, "--listen", "127.0.0.1:0", "--proxy-socket", "nix-daemon"],
        stderr=err_write,
        env={**os.environ, "NOTIFY_SOCKET": "./notify"},
    )
    ready = told(notify, b"READY=1")
    if not ready:
        proc.kill()
    # Full to the last byte: any write to it now sleeps until it is read.
    os.set_blocking(err_write, False)
    try:
        while True:
            os.write(err_write, bytes(65536))
    except BlockingIOError:
        pass
    os.set_blocking(err_write, True)
    proc.send_signal(signal.SIGTERM)
    stopping = ready and told(notify, b"STOPPING=1")
    left_unread = False
    if stopping:
        try:
            proc.wait(timeout=UNREAD)
            left_unread = True
        except subprocess.TimeoutExpired:
            pass
    os.close(err_write)
    # Its stderr is read now, to its end: a daemon that is still there
    # HELD_UP seconds later is killed, which ends the read and the wait.
    log = b""
    left = True
    deadline = time.monotonic() + HELD_UP
    while True:
        wait = deadline - time.monotonic()
        if left and (wait <= 0 or not select.select([err_read], [], [], wait)[0]):
            left = False
            proc.kill()
        chunk = os.read(err_read, 65536)
        if not chunk:
            break
        log += chunk
    try:
        code = proc.wait(timeout=max(deadline - time.monotonic(), 0))
    except subprocess.TimeoutExpired:
        left = False
        proc.kill()
        code = proc.wait()
    log = log.replace(b"\0", b"")
    draining = log.find(b" event=draining\n")
    signal_exit = log.find(b" event=signal_exit\n")
    if not ready:
        fail = "SETUP FAIL: the daemon did not say READY=1"
    elif not stopping:
        fail = "FAIL: told to stop with its stderr a full pipe, the daemon did not say STOPPING=1"
    elif left_unread:
        fail = "FAIL: the daemon left while its stderr was still a full pipe"
    elif not left:
        fail = "FAIL: the daemon did not leave once its stderr was read"
    elif (
        code != 0
        or draining < 0
        or signal_exit < draining
        # Logged after signal_exit, where a scheduler runs: whichever line
        # the writer held in its write, a later one must not pass an earlier.
        or -1 < log.find(b" event=scheduler_restarting\n") < signal_exit
    ):
        fail = f"FAIL: the daemon's lines are not on its stderr in order, or it exited {code}"
    else:
        return
    sys.exit(f"{fail}\n--- the daemon's stderr ---\n{log.decode(errors='replace')}")


if __name__ == "__main__":
    exe = os.path.abspath(sys.argv[1])
    # Relative names from here: a socket's path has to be short.
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        main(exe)
