# SPDX-License-Identifier: BUSL-1.1
"""Kill one runtime after wrap and reopen its file cold on the other."""
import signal
import sys
import tempfile
import time

from network import Client, serve


def fields(client):
    return {k: int(v) for line in client("INFO").splitlines()
            for k, _, v in [line.partition(b":")] if v.isdigit()}


native, seastar = sys.argv[1:]
key = bytes(range(256))
for writer, reader in ((native, seastar), (seastar, native)):
    with tempfile.TemporaryDirectory() as d:
        # A 265-page ring and a 256-page cache. Leave the automatic
        # cleaner time to make space even on a memory-backed file.
        opts = dict(path=d+"/log", pages=267, ring=True, reactor=True)
        with serve(**opts, executable=writer, cache_mib=1, ring_cache=True) as (port, p):
            c = Client(port)
            m = fields(c)
            assert m.get(b"seastar", 0) == (writer == seastar) and m[b"ring_cache"] == 1
            assert c("SET", "anchor", key) == b"+OK"
            for i in range(208):
                if i % 8 == 0:
                    until = time.monotonic() + 5
                    while fields(c)[b"checkpoint_active_pages"] > 205:
                        assert time.monotonic() < until
                        time.sleep(.005)
                value = bytes([i]) * 8192
                assert c("SET", key, value) == b"+OK"
                assert c("MGET", key, "anchor") == [value, key]
            m = fields(c)
            assert m[b"ring_wraps"] >= 2 and m[b"checkpoint_retired_pages"] > 265
            assert m[b"cache_page_hits"] and m[b"cache_page_misses"] == 0
            p.kill()
            assert p.wait(10) == -signal.SIGKILL
            c.close()
        with serve(**opts, executable=reader) as (port, _):
            c = Client(port)
            m = fields(c)
            assert m.get(b"seastar", 0) == (reader == seastar)
            assert m[b"ring_cache"] == m[b"cache_mib"] == 0 and m[b"keys"] == 2
            assert c("MGET", key, "anchor") == [value, key]
            c.close()
        print(writer, "wrap and process loss passed, verified cold on", reader)
