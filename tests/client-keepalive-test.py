#!/usr/bin/env python3
# A client waiting on its Schedule stream with nothing to send must notice by
# itself that the daemon is gone when no FIN reaches it. After a partition, or
# with the daemon's host gone, the daemon pings its end of the connection
# closed and lets the client's builds go (client-gone-test.py), but its FIN is
# lost: without pings of its own the client would wait forever for builds
# nobody runs (a daemon silent from the start is keepalive-test.py's case
# "client"). Its pings must not get it thrown out either (GOAWAY
# too_many_pings), and a store query they cut off must be asked again.
#
# Runs two keepalive-clients (the channel arguments and the Schedule call the
# plugin uses) and a plugin-client (the plugin itself, as nix loads it)
# against a real nix-grpc-daemon, each through a TCP proxy here:
#   idle: IDLE_S after the client's Assigned, the proxy stops forwarding in
#     both directions but keeps both sockets open, and does not pass the
#     daemon's close on. By then the client has pinged twice without sending
#     data, and gRPC sends such a client one ping a minute
#     (ping_rate_policy.cc:72-81): its next ping comes up to a minute into
#     the partition, and gRPC drops the
#     connection when that ping has gone a minute unanswered. The client must
#     end its stream, UNAVAILABLE. The daemon closed its end long before,
#     which the proxy keeps from it.
#   healthy: forwarded throughout. The client wants a drv for a system no
#     worker offers, so after one Unplaceable neither end has anything to
#     send, as for a client waiting for a worker that has not come. (An
#     Assigned would not do: the builder gives an unclaimed drv back after a
#     minute and the daemon sends a new Assigned, which resets the strikes.)
#     The proxy counts the client's PINGs since the daemon last sent HEADERS,
#     DATA or WINDOW_UPDATE, which reset the daemon's ping strikes. Once
#     there were MAX_STRIKES + 2 of them, enough for a GOAWAY had the daemon
#     struck them, and one more (by then any GOAWAY came), no GOAWAY may have
#     come and the stream must still be open.
#   query: after one answered QueryValidPaths, the proxy stops forwarding the
#     connections it has and the client asks again. That query must be
#     answered, over a connection the proxy took after it stopped forwarding.
#
# usage: client-keepalive-test.py <nix-grpc-daemon> <keepalive-client> <plugin-client> <plugin>
# exit 0: pass, 1: fail, 2: the test never reached the state it tests.
import re
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

import testdaemon

IDLE_S = 44  # after the client's keepalive pings at +20 s and +40 s
PING_RATE_S = 60  # gRPC's one ping a minute for a client that sends no data (ping_rate_policy.cc:72-81)
MAX_STRIKES = 2  # gRPC's default GRPC_ARG_HTTP2_MAX_PING_STRIKES; the daemon sets none
UNAVAILABLE = 14

DATA, HEADERS, SETTINGS, PING, GOAWAY, WINDOW_UPDATE = 0x0, 0x1, 0x4, 0x6, 0x7, 0x8
ACK = 0x1
PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
DRV_HEALTHY = "/nix/store/" + "1" * 32 + "-client-keepalive-healthy.drv"
DRV_IDLE = "/nix/store/" + "2" * 32 + "-client-keepalive-idle.drv"
SYSTEM_NOWHERE = "client-keepalive-nowhere"  # no worker offers it


class Frames:
    """One direction of an HTTP/2 connection, split into frames."""

    def __init__(self, from_client):
        self.skip = len(PREFACE) if from_client else 0
        self.buf = b""

    def feed(self, chunk):
        self.buf += chunk
        if self.skip:
            n = min(self.skip, len(self.buf))
            self.buf = self.buf[n:]
            self.skip -= n
        out = []
        while len(self.buf) >= 9:
            length = int.from_bytes(self.buf[:3], "big")
            if len(self.buf) < 9 + length:
                break
            out.append((self.buf[3], self.buf[4], self.buf[9 : 9 + length]))
            self.buf = self.buf[9 + length :]
        return out


class Link:
    """One connection through a Proxy: forwarded until hole(), its frames watched."""

    def __init__(self, down, up):
        self.lock = threading.Lock()
        self.holed = None  # when forwarding stopped
        self.pings = []  # when the client sent each PING
        self.run = 0  # the client's PINGs since the daemon last reset its strikes
        self.longest = 0
        self.goaway = None
        self.server_closed = None
        self.client_closed = None
        self.socks = [down, up]
        threading.Thread(target=self.pump, args=(down, up, True), daemon=True).start()
        threading.Thread(target=self.pump, args=(up, down, False), daemon=True).start()

    def hole(self, now):
        with self.lock:
            if self.holed is None:
                self.holed = now

    def pump(self, src, dst, from_client):
        frames = Frames(from_client)
        while True:
            try:
                chunk = src.recv(65536)
            except OSError:
                chunk = b""
            now = time.monotonic()
            with self.lock:
                holed = self.holed is not None
                if not chunk:
                    if from_client:
                        self.client_closed = now
                    else:
                        self.server_closed = now
                for kind, flags, payload in frames.feed(chunk):
                    self.saw(from_client, kind, flags, payload, now)
            if not chunk:
                if not holed:
                    try:
                        dst.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass
                return
            if not holed:
                try:
                    dst.sendall(chunk)
                except OSError:
                    pass

    # Under the lock.
    def saw(self, from_client, kind, flags, payload, now):
        if from_client:
            if kind == PING and not flags & ACK:
                self.pings.append(now)
                self.run += 1
                self.longest = max(self.longest, self.run)
        elif kind in (HEADERS, DATA, WINDOW_UPDATE):
            self.run = 0
        elif kind == GOAWAY and self.goaway is None:
            code = struct.unpack(">I", payload[4:8])[0] if len(payload) >= 8 else None
            self.goaway = (now, code, payload[8:].decode(errors="replace"))

    def state(self):
        with self.lock:
            return {
                "pings": list(self.pings),
                "longest": self.longest,
                "goaway": self.goaway,
                "server_closed": self.server_closed,
                "client_closed": self.client_closed,
            }

    def close(self):
        for sock in self.socks:
            try:
                sock.close()
            except OSError:
                pass


class Proxy:
    """Forwards each connection to the daemon; hole() stops those it has so far."""

    def __init__(self, upstream):
        self.upstream = upstream
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(8)
        self.port = self.listener.getsockname()[1]
        self.lock = threading.Lock()
        self.links = []
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            try:
                down, _ = self.listener.accept()
                up = socket.create_connection(("127.0.0.1", self.upstream))
            except OSError as err:
                print(f"proxy on {self.port}: {err}")
                return
            with self.lock:
                self.links.append(Link(down, up))

    def hole(self):
        now = time.monotonic()
        with self.lock:
            for link in self.links:
                link.hole(now)
        return now

    def link(self, i):
        with self.lock:
            return self.links[i] if i < len(self.links) else None

    def count(self):
        with self.lock:
            return len(self.links)

    def close(self):
        try:
            self.listener.close()
        except OSError:
            pass
        with self.lock:
            for link in self.links:
                link.close()


class Client:
    """A client process and the lines it printed, with when."""

    def __init__(self, argv):
        self.proc = subprocess.Popen(
            argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        self.lock = threading.Lock()
        self.lines = []
        self.done = False  # its output is over: it exited
        threading.Thread(target=self.read, daemon=True).start()

    def read(self):
        for line in self.proc.stdout:
            # nix colours its error messages.
            line = re.sub(r"\x1b\[[0-9;]*m", "", line.rstrip("\n"))
            with self.lock:
                self.lines.append((time.monotonic(), line))
        with self.lock:
            self.done = True

    # After all it printed was read.
    def exited(self):
        with self.lock:
            return self.done

    def starting(self, prefix):
        with self.lock:
            return [(at, line) for at, line in self.lines if line.startswith(prefix)]

    def first(self, prefix):
        found = self.starting(prefix)
        return found[0] if found else None

    def say(self, line):
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()

    def output(self):
        with self.lock:
            return "\n".join(line for _, line in self.lines)

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()


def scrape(port):
    try:
        # One step (testdaemon.TICK_S): an answer that does not come is asked
        # for again, as one that failed.
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=testdaemon.TICK_S) as resp:
            text = resp.read().decode()
    except OSError:
        return None
    vals = {}
    for line in text.splitlines():
        m = re.match(r'^(nix_grpc_sched)\{kind="([^"]+)"[^}]*\}\s+(\S+)$', line)
        if m:
            vals[(m.group(1), m.group(2))] = float(m.group(3))
    return vals


def since(times, origin):
    return ", ".join(f"+{t - origin:.1f}s" for t in times)


def main():
    daemon, client_exe, query_exe, plugin = sys.argv[1:5]
    tmp = tempfile.mkdtemp()
    # Store queries get an answer without a nix-daemon (nothing is valid); a
    # slot for each client's build, which a greeter lets the builder take.
    proc, log = testdaemon.start(
        daemon, tmp, "--listen", "127.0.0.1:0", "--metrics-listen", "127.0.0.1:0",
        "--proxy-store", "dummy://", "--max-jobs", "3", greet=True,
    )
    clients = {}
    proxies = []

    def daemon_log():
        with open(log) as f:
            return f"--- daemon log ---\n{f.read()}"

    def client_logs():
        return "\n".join(f"--- {name} client ---\n{c.output()}" for name, c in clients.items())

    def setup_fail(msg):
        print(f"SETUP FAIL: {msg}\n{client_logs()}\n{daemon_log()}")
        return 2

    try:
        # Its startup line names the ports it bound: wait for it, or its exit.
        fields = testdaemon.startup(proc, log) or {}
        port, mport = fields.get("port", ""), fields.get("metrics_port", "")
        if not port.isdigit() or not mport.isdigit():
            return setup_fail(f"no startup line with the bound ports; daemon exit {proc.poll()}")
        port, mport = int(port), int(mport)
        # The metrics say when the in-process worker is there, and nothing
        # tells of it: ask until they do, for testdaemon.PATIENCE.
        steps = testdaemon.Steps(testdaemon.PATIENCE)
        while True:
            if proc.poll() is not None:
                return setup_fail(f"daemon exited with {proc.returncode}")
            vals = scrape(mport)
            if vals and vals.get(("nix_grpc_sched", "workers"), 0) >= 1:
                break
            time.sleep(0.2)
            if steps.over():
                return setup_fail(f"no worker within {testdaemon.PATIENCE} s: {vals}")

        healthy, quiet, queried = Proxy(port), Proxy(port), Proxy(port)
        proxies += [healthy, quiet, queried]
        heal = clients["healthy"] = Client([client_exe, f"127.0.0.1:{healthy.port}", DRV_HEALTHY, SYSTEM_NOWHERE])
        idle = clients["idle"] = Client([client_exe, f"127.0.0.1:{quiet.port}", DRV_IDLE])
        query = clients["query"] = Client([query_exe, plugin, f"grpc://127.0.0.1:{queried.port}?insecure=true"])
        # The clients' lines are read on threads of their own: look until they
        # are there, for testdaemon.PATIENCE.
        steps = testdaemon.Steps(testdaemon.PATIENCE)
        while True:
            # Before the lines: a client seen gone has all its lines read.
            gone = {c: c.exited() for c in clients.values()}
            idle_assigned = idle.first("assigned ")
            heal_unplaced = heal.first("unplaceable ")
            answered = query.first("answered ")
            if heal_unplaced and idle_assigned and answered:
                break
            if any(c.first("ended ") or gone[c] for c in (heal, idle)):
                return setup_fail("a client's stream ended before its Assigned or Unplaceable")
            if query.first("failed ") or gone[query]:
                return setup_fail("the first store query was not answered")
            if proc.poll() is not None:
                return setup_fail(f"daemon exited with {proc.returncode}")
            time.sleep(0.1)
            if steps.over():
                return setup_fail(f"no Assigned, Unplaceable and first answer within {testdaemon.PATIENCE} s")
        heal_unplaced, idle_assigned = heal_unplaced[0], idle_assigned[0]
        print(f"one client has its Assigned, the other its Unplaceable; the first store query was {answered[1]!r}")

        query_holed = queried.hole()
        query_links = queried.count()
        query.say("again")
        print(f"query: the proxy stops forwarding its {query_links} connections; the client asks again")

        heal_verdict = idle_verdict = query_verdict = None
        idle_holed = None
        # Each verdict waits for its client's line, the proxy's frames or an
        # exit, read on threads of their own: look until all are in. The idle
        # client's ping comes up to PING_RATE_S into the partition and goes
        # unanswered as long: IDLE_S, two of those, and PATIENCE more.
        verdict_s = IDLE_S + 2 * PING_RATE_S + testdaemon.PATIENCE
        steps = testdaemon.Steps(verdict_s)
        while heal_verdict is None or idle_verdict is None or query_verdict is None:
            if steps.over():
                missing = [n for n, v in (("healthy", heal_verdict), ("idle", idle_verdict), ("query", query_verdict)) if v is None]
                print(f"FAIL: no verdict for {', '.join(missing)} within {verdict_s} s\n{client_logs()}\n{daemon_log()}")
                return 1
            now = time.monotonic()
            if proc.poll() is not None:
                print(f"FAIL: the daemon exited with {proc.returncode}\n{client_logs()}\n{daemon_log()}")
                return 1
            # Before the lines: a client seen gone has all its lines read.
            gone = {c: c.exited() for c in clients.values()}
            if idle_holed is None and idle_verdict is None:
                ended = idle.first("ended ")
                if ended is not None:
                    idle_verdict = (False, f"stream ended before the partition: {ended[1]!r}")
                    print(f"idle: FAIL: {idle_verdict[1]}")
                elif gone[idle]:
                    idle_verdict = (False, "exited before the partition without ending its stream")
                    print(f"idle: FAIL: {idle_verdict[1]}")
                elif now - idle_assigned >= IDLE_S:
                    st = quiet.link(0).state()
                    idle_holed = quiet.hole()
                    print(f"idle: the proxy stops forwarding; client pings so far at {since(st['pings'], idle_assigned)}")
            if idle_verdict is None and idle_holed is not None:
                st = quiet.link(0).state()
                ended = idle.first("ended ")
                if ended is not None:
                    at, line = ended
                    fields = line.split(" ", 2)
                    code = int(fields[1])
                    msg = fields[2] if len(fields) > 2 else ""
                    what = (
                        f"client ended its stream at +{at - idle_holed:.1f}s: code {code} {msg!r}; "
                        f"client pings at {since(st['pings'], idle_assigned)} after its Assigned"
                    )
                    if st["server_closed"] is not None:
                        what += f" (daemon closed at +{st['server_closed'] - idle_holed:.1f}s)"
                    ok = code == UNAVAILABLE
                    idle_verdict = (ok, what if ok else f"{what}: not UNAVAILABLE")
                elif gone[idle]:
                    idle_verdict = (
                        False,
                        f"client exited without ending its stream; client pings at {since(st['pings'], idle_assigned)} after its Assigned",
                    )
                if idle_verdict is not None:
                    print(f"idle: {'PASS' if idle_verdict[0] else 'FAIL'}: {idle_verdict[1]}")
            if heal_verdict is None:
                st = healthy.link(0).state()
                pings = st["pings"]
                ended = heal.first("ended ")
                if st["goaway"] is not None:
                    at, code, debug = st["goaway"]
                    heal_verdict = (
                        False,
                        f"GOAWAY at +{at - heal_unplaced:.1f}s, code {code} {debug!r}, after client pings at {since(pings, heal_unplaced)}",
                    )
                elif ended is not None:
                    heal_verdict = (False, f"stream ended: {ended[1]!r}, client pings at {since(pings, heal_unplaced)}")
                # One ping past the strikes: a GOAWAY for the last of them
                # would have come before the client's next ping.
                elif st["longest"] >= MAX_STRIKES + 3:
                    heal_verdict = (
                        True,
                        f"{st['longest']} client pings in a row with nothing from the daemon that resets its strikes, "
                        f"no GOAWAY, stream open; client pings at {since(pings, heal_unplaced)}",
                    )
                elif gone[heal]:
                    heal_verdict = (False, f"client exited without ending its stream, client pings at {since(pings, heal_unplaced)}")
                if heal_verdict is not None:
                    print(f"healthy: {'PASS' if heal_verdict[0] else 'FAIL'}: {heal_verdict[1]}")
            if query_verdict is None:
                answers = query.starting("answered ")
                failed = query.first("failed ")
                # GrpcStore::retrying says so before each retry.
                retried = sum(1 for _, line in query.starting("") if line.endswith(", retrying"))
                if len(answers) >= 2:
                    at, line = answers[1]
                    links = queried.count()
                    what = (
                        f"second query {line!r} at +{at - query_holed:.1f}s, after {retried} retry lines, "
                        f"over {links - query_links} connection(s) the proxy took after it stopped forwarding"
                    )
                    query_verdict = (links > query_links, what if links > query_links else f"{what}: not a new one")
                elif failed is not None:
                    query_verdict = (False, f"second query {failed[1]!r} at +{failed[0] - query_holed:.1f}s")
                elif gone[query]:
                    query_verdict = (False, "the client exited without answering the second query")
                if query_verdict is not None:
                    print(f"query: {'PASS' if query_verdict[0] else 'FAIL'}: {query_verdict[1]}")
            time.sleep(0.2)
        if proc.poll() is not None:
            print(f"FAIL: the daemon exited with {proc.returncode}\n{daemon_log()}")
            return 1
        if heal_verdict[0] and idle_verdict[0] and query_verdict[0]:
            print("PASS")
            return 0
        print(f"FAIL\n{client_logs()}\n{daemon_log()}")
        return 1
    finally:
        for c in clients.values():
            c.stop()
        for p in proxies:
            p.close()
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    sys.exit(main())
