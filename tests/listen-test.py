#!/usr/bin/env python3
"""A daemon's --listen port is its alone: a second daemon asked for a port in
use does not start. With SO_REUSEPORT, gRPC's default, it started too and the
kernel gave each of the two some of the connections.

usage: listen-test.py <nix-grpc-daemon>
"""

import subprocess
import sys
import tempfile

import testdaemon

CONNECTIONS = 32


def closed(sock):
    """Whether the peer closed `sock`, given half a second to say so."""
    sock.settimeout(0.5)
    try:
        while sock.recv(65536):
            pass
    except TimeoutError:
        return False
    except ConnectionError:
        pass
    return True


def main(daemon, tmp):
    first, log = testdaemon.start(daemon, tmp, "--listen", "127.0.0.1:0")
    second = None
    try:
        port = (testdaemon.startup(first, log) or {}).get("port", "")
        if not port.isdigit():
            print("FAIL: no startup line with a port from the first daemon")
            return 1
        second, second_log = testdaemon.start(daemon, tmp, "--listen", f"127.0.0.1:{port}")
        if testdaemon.startup(second, second_log) is not None:
            # Whose connection it is shows when the second daemon is killed.
            socks = [testdaemon.connect(int(port)) for _ in range(CONNECTIONS)]
            second.kill()
            second.wait()
            taken = sum(1 for sock in socks if sock is not None and closed(sock))
            print(f"FAIL: a second daemon started on port {port} as well and took {taken} of {len(socks) - socks.count(None)} connections")
            return 1
        try:
            code = second.wait(timeout=testdaemon.PATIENCE)
        except subprocess.TimeoutExpired:
            print("FAIL: the second daemon neither started nor exited")
            return 1
        with open(second_log) as f:
            said = f.read()
        if code == 0 or "failed to start gRPC server" not in said:
            print(f"FAIL: the second daemon exited {code}, not for its listener\n--- its log ---\n{said}")
            return 1
        print(f"PASS: the second daemon on port {port} exited {code}: failed to start gRPC server")
        return 0
    finally:
        testdaemon.stop(first)
        if second is not None:
            testdaemon.stop(second)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        sys.exit(main(sys.argv[1], tmp))
