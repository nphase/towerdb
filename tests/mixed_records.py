# SPDX-License-Identifier: BUSL-1.1
"""Inspect every request independently of TowerDB and the result parser."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import socket
import subprocess
import sys

from network import reply

latency = sys.argv[1]
args = [latency, "--mixed-records", "--windows"]
for bad in (["19", "200", "1", "32"], ["0", "200", "1", "32"], ["20", "199", "1", "32"],
            ["20", "200", "1", "18"], ["20", "200", "1", "32", "8192"]):
    assert subprocess.run([*args, "1", *bad], timeout=5).returncode == 2
assert subprocess.run([latency, "--mixed-records", "1", "20", "200", "1", "32"],
                      timeout=5).returncode == 2


def record(i, version):
    k, v = (256, 8192) if i < 16 else ((8, 1024), (64, 4096), (256, 8192))[(i - 16) % 3]
    ident = i.to_bytes(8, "little")
    return ident + bytes(range(k-8)), ident + version.to_bytes(8, "little") + b"x" * (v-16)


def exercise(*opts):
    # Reject the final write on two lanes and both updates to hot key 2.
    refused = {14, 114, 180, 187}
    latest = {f"k{i}": 0 for i in range(16)}
    writers = {0: range(0, 16, 3), 7: range(1, 16, 3), 14: range(2, 16, 3)}

    def serve_lane(lane, sock):
        sizes = Counter()
        sock.settimeout(8)
        with sock, sock.makefile("rb") as stream:
            for n in range(10):
                packet = reply(stream)
                if lane in writers:
                    hot = writers[lane]
                    i = hot[n % len(hot)]
                    slot = n * 20 + lane
                    assert packet == [b"SET", *record(i, slot+1)]
                    if slot in refused:
                        sock.sendall(b"-OOM storage capacity reached\r\n")
                    else:
                        latest[f"k{i}"] = slot + 1
                        sock.sendall(b"+OK\r\n")
                else:
                    i = int.from_bytes(packet[1][:8], "little")
                    assert 16 <= i < 32
                    key, value = record(i, 0)
                    assert packet == [b"GET", key]
                    sizes[len(value)] += 1
                    sock.sendall(b"$%d\r\n" % len(value) + value + b"\r\n")
        return sizes

    with socket.create_server(("127.0.0.1", 0), backlog=24) as listener:
        listener.settimeout(10)
        cmd = [*args, *opts, str(listener.getsockname()[1]), "20", "200", "1", "32"]
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as proc:
            with listener.accept()[0] as preload, preload.makefile("rb") as stream:
                preload.settimeout(8)
                for i in range(32):
                    assert reply(stream) == [b"SET", *record(i, 0)]
                    preload.sendall(b"+OK\r\n")
            with ThreadPoolExecutor(20) as pool:
                tasks = [pool.submit(serve_lane, i, listener.accept()[0]) for i in range(20)]
                sizes = sum((t.result(timeout=10) for t in tasks), Counter())
            text, _ = proc.communicate(timeout=10)
            assert proc.returncode == 3, text
    row = {name: {k: int(v) for k, v in (part.split("=") for part in fields)}
           for name, *fields in map(str.split, text.splitlines()[1:])}
    assert row["VERSIONS"] == latest and latest["k2"] == 0
    assert row["REFUSED_SLOTS"] == {f"s{s}": 1 for s in refused}
    assert row["SET"]["samples"] == 26 and row["CAPACITY"]["refused"] == 4
    assert row["GET"]["samples"] == 170 and not row["DISPATCH"]["after_set"]
    assert set(sizes) == {1024, 4096, 8192}
    for size, n in sizes.items():
        assert row[f"GET_{size}"]["samples"] == n
    for field, value in row["GET_SUM"].items():
        assert value == sum(row[f"GET_{size}_SUM"][field] for size in sizes)
    return sizes


assert exercise() == exercise("--poll-workers", "2")
