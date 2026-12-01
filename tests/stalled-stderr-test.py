#!/usr/bin/env python3
"""The daemon with its stderr a full pipe that nobody reads.

A FetchNars call must be answered first: its access line (Rpc::done) goes
to the log writer, and no daemon thread but the writer may be found asleep
writing to stderr (the writer holds no lock while it writes, so a thread
waiting for stderr sleeps in a write of its own). Readings, not a clock,
bound that wait.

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
import struct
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
# Readings of the daemon's threads while the call is unanswered.
STEPS = 1_000_000
# write(2)'s number where /proc tells a task's syscall; elsewhere no thread is
# found writing, and only the answer and the access line are checked.
SYS_WRITE = {"x86_64": 1, "aarch64": 64}.get(os.uname().machine)
DATA, HEADERS, RST_STREAM, SETTINGS, PING = 0x0, 0x1, 0x3, 0x4, 0x6
END_STREAM, ACK, END_HEADERS = 0x1, 0x1, 0x4


def frame(kind, flags, stream, payload=b""):
    return struct.pack(">I", len(payload))[1:] + bytes([kind, flags]) + struct.pack(">I", stream) + payload


def literal(name, value):
    # HPACK literal header field without indexing, new name, no Huffman.
    name, value = name.encode(), value.encode()
    return b"\x00" + bytes([len(name)]) + name + bytes([len(value)]) + value


def first_line(path):
    try:
        with open(path) as f:
            return f.readline()
    except OSError:
        return ""


def held_writer(pid):
    """A thread of the daemon's other than its log writer, asleep writing to stderr."""
    try:
        names = os.listdir(f"/proc/{pid}/task")
    except OSError:
        return False
    for name in names:
        task = f"/proc/{pid}/task/{name}"
        stat = first_line(f"{task}/stat")
        fields = first_line(f"{task}/syscall").split()
        asleep = stat[stat.rfind(")") + 2 : stat.rfind(")") + 3] == "S"
        writes = asleep and len(fields) > 1 and fields[0] == str(SYS_WRITE) and int(fields[1], 16) == 2
        if writes and first_line(f"{task}/comm").strip() != "log-writer":
            return True
    return False


def call_while_stalled(path, pid):
    """An empty FetchNars call over HTTP/2 on the unix socket `path`: (answered, held)."""
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(path)
    sock.setblocking(False)
    block = b"".join(
        literal(k, v)
        for k, v in [
            (":method", "POST"),
            (":scheme", "http"),
            (":path", "/nix.remote.NixRemote/FetchNars"),
            (":authority", "localhost"),
            ("content-type", "application/grpc"),
            ("te", "trailers"),
        ]
    )
    sock.sendall(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + frame(SETTINGS, 0, 0))
    sock.sendall(frame(HEADERS, END_HEADERS, 1, block))
    sock.sendall(frame(DATA, END_STREAM, 1, b"\x00\x00\x00\x00\x00"))
    buf = b""
    answered = held = False
    for _ in range(STEPS):
        held = held_writer(pid)
        try:
            buf += sock.recv(65536)
        except BlockingIOError:
            pass
        while len(buf) >= 9 and len(buf) >= 9 + int.from_bytes(buf[:3], "big"):
            length = int.from_bytes(buf[:3], "big")
            kind, flags = buf[3], buf[4]
            stream = struct.unpack(">I", buf[5:9])[0] & 0x7FFFFFFF
            payload, buf = buf[9 : 9 + length], buf[9 + length :]
            if kind == SETTINGS and not flags & ACK:
                sock.sendall(frame(SETTINGS, ACK, 0))
            elif kind == PING and not flags & ACK:
                sock.sendall(frame(PING, ACK, 0, payload))
            elif stream == 1 and (kind == RST_STREAM or (kind == HEADERS and flags & END_STREAM)):
                answered = True
        if answered or held:
            break
    sock.close()
    return answered, held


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
    listen = os.path.abspath("grpc")
    proc = subprocess.Popen(
        [daemon, "--listen", f"unix:{listen}", "--proxy-socket", "nix-daemon", "--proxy-store", f"local?root={os.path.abspath('root')}"],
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
    answered, held = call_while_stalled(listen, proc.pid) if ready else (False, False)
    print(f"stalled-stderr: answered={answered} held={held}")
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
    elif held or not answered:
        fail = "FAIL: a call waited for the daemon's stderr (Rpc::done)"
    elif b" event=rpc method=FetchNars " not in log:
        fail = "FAIL: the call's access line is missing"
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
