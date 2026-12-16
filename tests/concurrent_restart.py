# SPDX-License-Identifier: BUSL-1.1
"""Check durable version bounds and atomic pairs after a kill under TCP load."""
from concurrent.futures import ThreadPoolExecutor
import sys
import tempfile
import threading
from network import Client, serve


def run(root, cached):
    path = root + ("/hot" if cached else "/cold")
    direct = "--direct" in sys.argv
    writers = 3
    readers = 4
    issued = [0] * writers
    confirmed = [0] * writers
    seen = [[0] * writers for _ in range(readers)]
    start = threading.Barrier(writers + readers, timeout=10)
    enough = threading.Event()
    observed = threading.Event()
    stopping = threading.Event()
    marker = bytes(range(256)) * 32

    def request(c, *args):
        try:
            return c(*args)
        except (ConnectionError, AssertionError, OSError):
            # A kill can interrupt an individual RESP frame. Only complete
            # replies contribute to the oracle. Validate those outside here.
            if not stopping.is_set():
                raise
            return None

    def write(i):
        c = Client(port)
        try:
            start.wait()
            for v in range(1, 257):
                if stopping.is_set():
                    break
                issued[i] = v
                result = request(c, "MSET", f"k{i}", v, f"pair{i}", v)
                if result is None and stopping.is_set():
                    break
                assert result == b"+OK", result
                confirmed[i] = v
                if v == 96:
                    enough.set()
        finally:
            c.close()

    def read(i):
        c = Client(port)
        try:
            start.wait()
            j = i
            while not stopping.is_set():
                key = j % writers
                value = request(c, "GET", f"k{key}")
                if value is None and stopping.is_set():
                    break
                assert value is not None
                version = int(value)
                assert seen[i][key] <= version <= issued[key]
                seen[i][key] = version
                if version:
                    observed.set()
                stable = request(c, "GET", "marker")
                if stable is None and stopping.is_set():
                    break
                assert stable == marker
                j += 1
        finally:
            c.close()

    reactor = "--reactor" in sys.argv
    with serve(path, direct=direct, overlap=not reactor, reactor=reactor, prefill=True,
               cache_mib=1 if cached else 0) as (port, server):
        c = Client(port)
        for i in range(writers):
            assert c("MSET", f"k{i}", 0, f"pair{i}", 0) == b"+OK"
        assert c("SET", "marker", marker) == b"+OK"
        assert (b"reactor:1\r\n" if reactor else b"overlap_reads:1\r\n") in c("INFO")
        c.close()
        with ThreadPoolExecutor(writers + readers) as pool:
            tasks = [pool.submit(write, i) for i in range(writers)]
            tasks += [pool.submit(read, i) for i in range(readers)]
            try:
                assert enough.wait(30), "write timeout"
                assert observed.wait(5), "reader made no progress"
            finally:
                stopping.set()
                server.kill()
                assert server.wait(10) == -9
            for task in tasks:
                task.result()
    assert sum(confirmed) >= 96 and any(max(values) for values in seen)
    # Reopen through the default path without cached pages or the helper.
    with serve(path, direct=direct) as (port, _):
        c = Client(port)
        assert c("GET", "marker") == marker
        for i in range(writers):
            value, pair = c("MGET", f"k{i}", f"pair{i}")
            assert value == pair
            lower = max(confirmed[i], *(reader[i] for reader in seen))
            assert lower <= int(value) <= issued[i], (lower, value, issued[i])
        c.close()
    print(f"cached={cached} verified {sum(confirmed)} acknowledged pairs and read bounds")


with tempfile.TemporaryDirectory() as root:
    run(root, False)
    run(root, True)
