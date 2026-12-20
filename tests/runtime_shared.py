# SPDX-License-Identifier: BUSL-1.1
"""Hold real reads on the disposable target while other sockets detach or mutate."""
import argparse
import json
import os
from pathlib import Path
import secrets
import signal
import sys
import time

from network import Client, encode, reply

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from runtime_trial import serve
from shared_get_trial import media


def connect():
    peer = Client(6380)
    assert peer("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
    return peer


def await_submissions(admin, initial, expected, enabled):
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        info = admin.info()
        issued = info["async_gets"] - initial["async_gets"]
        saved = info.get("shared_gets", 0) - initial.get("shared_gets", 0)
        if issued + saved == expected:
            assert issued == (1 if enabled else expected)
            return
    raise AssertionError("pending GETs did not reach the owner")


cli = argparse.ArgumentParser(description=__doc__)
cli.add_argument("--sector-gets", action="store_true")
sectors = cli.parse_args().sector_gets
env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
key, value = bytes(range(256)), bytes(range(256))*32
options = ["--cache-mib", "0", "--async-probes", "--work-budgets", "--ring"]
with serve("native", env, True, options) as (_, client):
    assert client.set(key, value)
    if sectors:
        # The second record shares a page with the first. Its 16-byte
        # header starts at offset 3827, well beyond its first sector.
        prefix, packed = b"a"*3800, b"b"*8192
        start = media()
        assert client.mset({b"prefill": prefix, b"packed": packed})
        end = media()
        packed_write = end["bytes_written"] - start["bytes_written"]
        # Three data pages plus a descriptor, with no intervening seal.
        assert packed_write == 4 * 4096 and end["num_write_ops"] - start["num_write_ops"] == 2
if sectors:
    options.append("--sector-gets")
for arm, enabled in enumerate((False, True, True, False)):
    for runtime in ("native", "seastar"):
        flags = options + (["--share-gets"] if enabled else [])
        with serve(runtime, env, False, flags, killed=True) as (proc, admin):
            assert admin.get(key) == value
            before = admin.info()
            assert before["share_gets"] == enabled
            assert ("shared_gets" in before) == ("shared_get_pages" in before) == enabled
            extra = {}
            if sectors:
                assert before["sector_gets"] and before["get_sector_bytes"] == 512
                assert before["trimmed_gets"] == 1 and before["get_bytes_saved"] == 3584
                start = media()
            readers = [connect() for _ in range(8)]
            writer = connect()
            readers[0].socket.sendall(encode("GET", key))
            await_submissions(admin, before, 1, enabled)
            for peer in readers[1:]:
                peer.socket.sendall(encode("GET", key))
            await_submissions(admin, before, 8, enabled)
            # The target holds completions for 250 ms. Disconnect both
            # the submitting socket and another reader before delivery.
            readers[0].close()
            readers[3].close()
            update = bytes([arm, len(runtime), 254, 0])*2048
            writer.socket.sendall(encode("SET", key, update) + encode("GET", key))
            for i, peer in enumerate(readers):
                if i not in (0, 3):
                    assert reply(peer.stream) == value
                    peer.close()
            assert reply(writer.stream) == b"+OK"
            assert reply(writer.stream) == update
            after = admin.info()
            assert after["async_gets"] - before["async_gets"] == (2 if enabled else 9)
            assert after.get("shared_gets", 0) == 7*enabled
            assert after.get("shared_get_pages", 0) == 21*enabled
            assert after["probe_reads"] == after["async_commits"] == 1
            assert after["pages_read"] - before["pages_read"] == (9 if enabled else 30)
            if sectors:
                end = media()
                sent = 2 if enabled else 9
                assert after["trimmed_gets"] - before["trimmed_gets"] == sent
                assert after["get_bytes_saved"] - before["get_bytes_saved"] == 3584 * sent
                assert end["num_read_ops"] - start["num_read_ops"] == sent + 1
                read_bytes = end["bytes_read"] - start["bytes_read"]
                assert read_bytes == 8704 * sent + 12288  # also one full overwrite probe
                extra.update(trimmed=sent, bytes_read=read_bytes)
            writer.close()
            proc.kill()
            assert proc.wait(12) == -signal.SIGKILL
            value = update
        other = "seastar" if runtime == "native" else "native"
        with serve(other, env, False, options) as (_, client):
            if sectors:
                start = media()
            assert client.get(key) == value
            if sectors:
                assert client.get(b"prefill") == prefix and client.get(b"packed") == packed
                cold = client.info()
                end = media()
                assert cold["sector_gets"] and not cold["share_gets"] and cold["trimmed_gets"] == 2
                assert cold["get_bytes_saved"] == 7168 and end["num_read_ops"] - start["num_read_ops"] == 3
                read_bytes = end["bytes_read"] - start["bytes_read"]
                assert read_bytes == 8704 * 2 + 4096
                extra.update(cold_bytes=read_bytes, packed_write=packed_write, packed=1)
        print(json.dumps(dict(runtime=runtime, enabled=enabled, followers=after.get("shared_gets", 0),
                              pages=after["pages_read"]-before["pages_read"], reopened=other,
                              verified=1, old_replies=6, new_replies=1, detached=2, **extra)), flush=True)
