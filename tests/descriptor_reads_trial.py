# SPDX-License-Identifier: BUSL-1.1
"""Measure a descriptor on an isolated delayed target with and without independent reads."""
import json
import os
from pathlib import Path
import select
import sys
import time

repo = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(repo/"tools"), str(repo/"ci")]
from write_progress import summarize
from network import Client, encode, reply
from spdk_group import env, serve
from shared_get_trial import media
from wide_trial import groups, key


def run(folder):
    _, runtime, mode = folder.name.split("-")
    n = 4 if runtime == "four" else 1
    assert runtime in ("native", "seastar", "four") and mode in ("read", "off")
    active = mode == "read"
    targets = [(key(ids[0]), key(ids[1])) for ids in groups(n, 256)]
    old, new, other = (bytes([i])*8192 for i in range(1, 4))
    with serve(n, "--initialize", "--ring") as (_, client):
        for a, b in targets:
            assert client.mset({a: old, b: other})
    log = folder/"server"
    with log.open("x") as out, serve(n, "--trace-progress", "--cache-mib", "0", "--ring",
                                     "--async-probes", "--work-budgets", "--async-reclaim",
                                     "--resume-gets", "queued", stdout=out,
                                     seastar=runtime == "seastar") as (_, client):
        writer = Client(6380)
        try:
            assert writer("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
            before = media()
            for a, b in targets:
                start = time.monotonic()
                writer.socket.sendall(encode("SET", a, new))
                # Both the data extent and descriptor are held for 100 ms.
                # Rely on actual callbacks, not these offsets, to score the run.
                if active:
                    for delay in (.115, .127, .139, .151, .163, .175):
                        time.sleep(max(0, start+delay-time.monotonic()))
                        assert client.get(b) == other
                        assert not select.select([writer.socket], [], [], 0)[0]
                assert reply(writer.stream) == b"+OK"
                assert client.get(a) == new
            end = media()
        finally:
            writer.close()
    readings = summarize(log.read_text().splitlines(), n, require_reads=True)
    records = []
    for row in readings:
        data, desc = row["data"], row["descriptor"]
        assert desc["count"] == data["count"] == desc["late"] == data["late"] == 1
        first = desc["first"]
        expected = 6 if active else 0
        assert first["reads"] == desc["completions"] == expected
        assert desc["with_reads"] == active
        duration = first["end_ns"]-first["start_ns"]
        records.append(dict(reads=expected, dense=desc["dense"], duration_ns=duration,
                            silence_ns=first["silence_ns"], gap_ns=first["gap_ns"], checks=first["checks"]))
    device = {k: end[k]-before[k] for k in before}
    reads = n*(8 if active else 2)  # probe, independent GETs and the verified update
    assert device == dict(num_read_ops=reads, bytes_read=reads*12288, num_write_ops=2*n, bytes_written=16384*n)
    with serve(n, "--ring", seastar=runtime == "native") as (_, client):
        for a, b in targets:
            assert client.get(a) == new and client.get(b) == other
    return dict(case=folder.name, checked=2*n, owners=records, device=device)


if __name__ == "__main__":
    os.sched_setaffinity(0, {9})
    folder = Path(sys.argv[1])
    row = run(folder)
    (folder/"result").write_text(json.dumps(row, separators=(",", ":"))+"\n")
    print("verified", row["case"], row["checked"], flush=True)
