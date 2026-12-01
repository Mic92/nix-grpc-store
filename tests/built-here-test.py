#!/usr/bin/env python3
# A placement nobody claims, whose outputs the node's store has, all of them,
# is settled from that store: once it went unclaimed for the builder's wait
# for a call, a tick asks it off the serve loop (Builder::checkBuiltWith,
# LocalStore::builtHereIn), and a later tick finishes the placement as built,
# which frees its slot. After a takeover such placements
# are the builds a client runs through the predecessor and never claims here.
#
# The daemon's store is a real one (--proxy-store local?root=...) that holds a
# drv and its output (local-store-test --built-drv); its nix-daemon is a
# greeter, so the builder takes builds. A client sends one Want for the drv,
# reads the Assigned, and then stays connected and quiet: it never calls the
# builder. It passes only if the daemon counts expect_built_here and holds
# nothing while that client is still connected, so the placement ended by the
# store check, not by the client leaving. The HTTP/2 and metrics helpers are
# client-gone-test.py's.
#
# usage: built-here-test.py <nix-grpc-daemon> <local-store-test>
# exit 0: pass, 1: fail, 2: the test never reached the state it tests.
import importlib.util
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time

import testdaemon

spec = importlib.util.spec_from_file_location("gone", os.path.join(os.path.dirname(__file__), "client-gone-test.py"))
h2 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(h2)

# Named here as the other tests here name the daemon's times (client-keepalive-
# test.py's IDLE_S): Builder::expectTimeout, and serve()'s tick, at most 1 s.
EXPECT_TIMEOUT_S = 60
TICK_S = 1
# Counted in the loops' own steps, each at most TICK_S: a pause of the whole
# sandbox pauses the daemon too, and spends none of it.
# The tick that asks the store and the one that reads its answer, both past
# the wait for a call, and one more for this loop to see it.
SETTLE_S = EXPECT_TIMEOUT_S + 3 * TICK_S


def main(daemon, local_store_test, tmp):
    root = os.path.join(tmp, "root")
    drv = subprocess.run([local_store_test, "--built-drv", root], check=True, capture_output=True, text=True).stdout.strip()
    proc, log = testdaemon.start(
        daemon, tmp, "--listen", "127.0.0.1:0", "--metrics-listen", "127.0.0.1:0", "--proxy-store", f"local?root={root}", greet=True
    )

    def daemon_log():
        with open(log) as f:
            return f"--- daemon log ---\n{f.read()}"

    def setup_fail(msg):
        print(f"SETUP FAIL: {msg}\n{daemon_log()}")
        return 2

    def fail(msg):
        print(f"FAIL: {msg}\n{daemon_log()}")
        return 1

    try:
        fields = testdaemon.startup(proc, log) or {}
        port, mport = fields.get("port", ""), fields.get("metrics_port", "")
        if not port.isdigit() or not mport.isdigit():
            return setup_fail(f"no startup line with the bound ports; daemon exit {proc.poll()}")
        port, mport = int(port), int(mport)
        # Each wait before the settle has SETTLE_S of its own, in the same
        # steps: the package's meson runs with --timeout-multiplier=0.
        waited = 0.0
        last = time.monotonic()
        while True:
            if proc.poll() is not None:
                return setup_fail(f"daemon exited with {proc.returncode}")
            vals = h2.scrape(mport)
            if vals and vals.get(("nix_grpc_sched", "workers"), 0) >= 1:
                break
            time.sleep(0.2)
            now = time.monotonic()
            waited += min(now - last, TICK_S)
            last = now
            if waited > SETTLE_S:
                return setup_fail(f"no worker within {SETTLE_S} s: {h2.show(vals)}")

        sock = socket.create_connection(("127.0.0.1", port))
        conn = h2.Conn(sock)
        sock.sendall(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + h2.frame(h2.SETTINGS, 0, 0))
        block = b"".join(
            h2.literal(k, v)
            for k, v in [
                (":method", "POST"),
                (":scheme", "http"),
                (":path", "/nix.remote.Scheduler/Schedule"),
                (":authority", f"127.0.0.1:{port}"),
                ("content-type", "application/grpc"),
                ("te", "trailers"),
            ]
        )
        sock.sendall(h2.frame(h2.HEADERS, h2.END_HEADERS, 1, block))
        msgs = h2.field(1, h2.field(1, h2.field(1, drv.encode())))  # ClientMsgs{msgs{want{drv_path}}}
        sock.sendall(h2.frame(h2.DATA, 0, 1, b"\x00" + struct.pack(">I", len(msgs)) + msgs))  # stream stays open

        # A live client that never calls the builder: it acks, and that is all.
        assigned = False
        waited = spent = 0.0
        last = time.monotonic()
        while True:
            try:
                got = conn.next_frame(0.5)
            except EOFError:
                return fail("the daemon closed the client's connection")
            if got is not None:
                kind, flags, stream, payload = got
                if kind == h2.SETTINGS and not flags & h2.ACK:
                    sock.sendall(h2.frame(h2.SETTINGS, h2.ACK, 0))
                elif kind == h2.PING and not flags & h2.ACK:
                    sock.sendall(h2.frame(h2.PING, h2.ACK, 0, payload))
                elif kind == h2.RST_STREAM and stream == 1:
                    return setup_fail("Schedule stream reset")
                elif kind == h2.DATA and stream == 1:
                    conn.data[1] = conn.data.get(1, b"") + payload
                    kinds, used = h2.sched_msg_kinds(conn.data[1])
                    conn.data[1] = conn.data[1][used:]
                    for what, name in kinds:
                        print(f"scheduler: {what} {name.decode(errors='replace')}")
                        if what == "assigned" and name == drv.encode():
                            assigned = True
                        elif what != "assigned":
                            return setup_fail(f"the drv was {what}, not placed")
            if proc.poll() is not None:
                return fail(f"the daemon exited with {proc.returncode}")
            now = time.monotonic()
            step = min(now - last, TICK_S)
            last = now
            if not assigned:
                waited += step
                if waited > SETTLE_S:
                    return setup_fail(f"not assigned within {SETTLE_S} s")
                continue
            spent += step
            vals = h2.scrape(mport)
            settled = vals.get(("nix_grpc_events_total", "expect_built_here"), 0) if vals else 0
            if settled >= 1 and h2.holding(vals) == 0:
                break
            if spent > SETTLE_S:
                return fail(f"not settled from the store within {SETTLE_S} s: expect_built_here={settled} {h2.show(vals)}")
        print(f"settled: expect_built_here={settled} {h2.show(vals)}")
        if h2.clients(vals) != 1:
            return fail(f"the client was gone when the placement ended: {h2.show(vals)}")
        if settled != 1:
            return fail(f"one placement, settled {settled} times")
        print("PASS: the placement nobody claimed was settled from the node's store")
        return 0
    finally:
        testdaemon.stop(proc)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        sys.exit(main(sys.argv[1], sys.argv[2], tmp))
