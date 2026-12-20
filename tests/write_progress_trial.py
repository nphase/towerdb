# SPDX-License-Identifier: BUSL-1.1
"""Check progress output on isolated SPDK data writes and descriptor publications."""
import json
import os
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(repo/"tools"), str(repo/"ci")]
from write_progress import summarize
from spdk_group import serve
from shared_get_trial import media
from wide_trial import groups, key


def run(folder):
    _, runtime, delay = folder.name.split("-")
    n = 4 if runtime == "four" else 1
    assert runtime in ("native", "seastar", "four") and delay in ("0", "2000")
    ids = [part[:16] for part in groups(n, 256)]
    assert all(len(part) == 16 for part in ids)
    log = folder/"server"
    with log.open("x") as out, serve(n, "--initialize", "--trace-progress", "--ring",
                                        "--async-probes", "--work-budgets", stdout=out,
                                        seastar=runtime == "seastar") as (_, client):
        base = client.info()
        before = media()
        for version in (1, 2):
            for part in ids:
                for i in part:
                    assert client.set(key(i), bytes((version, i))*4096)
        end = media()
        info = client.info()
        assert info["commit_generations"]-base["commit_generations"] == n*32
        assert info["pages_written"]-base["pages_written"] == n*128
        assert end["num_write_ops"]-before["num_write_ops"] == n*64
        assert end["bytes_written"]-before["bytes_written"] == n*128*4096
    logs = log.read_text().splitlines()
    result = summarize(logs, n)
    for row in result:
        for record in row.values():
            assert record["count"] == 32
            if int(delay):
                assert record["late"] == 32 and record["first"]
    with serve(n, "--ring", seastar=runtime == "native") as (_, client):
        for part in ids:
            for i in part:
                assert client.get(key(i)) == bytes((2, i))*4096
    # Retain only per-owner counters and clock differences.
    for row in result:
        for record in row.values():
            first = record.pop("first")
            if first:
                record.update(first_ns=first["end_ns"]-first["start_ns"],
                              checks=first["checks"], gap_ns=first["gap_ns"])
    return dict(case=folder.name, checked=16*n, device_writes=64*n, owners=result)


if __name__ == "__main__":
    os.sched_setaffinity(0, {9})
    folder = Path(sys.argv[1])
    row = run(folder)
    (folder/"result").write_text(json.dumps(row, separators=(",", ":"))+"\n")
    print("verified", row["case"], row["checked"], flush=True)
