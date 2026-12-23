# SPDX-License-Identifier: BUSL-1.1
"""Four-owner mixed workload on a disposable loopback SPDK target."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from resume_capacity import HOST, env, kill, serve, target
from allocator_trial import OPTIONS
from cycle_ledger import replay
from cycle_trial import verify_versions
from durable_report import check
from fill_report import read
from tls import certificates


def trial(root, path, combine, epoch):
    path.mkdir(parents=True)
    images = {root / f"disk{epoch}-{i}": uuid.uuid4() for i in range(4)}
    for i, file in enumerate(images):
        with file.open("xb") as f:
            f.truncate((96 << 20) if i == 0 else 64 * 4096)
    options = [*OPTIONS, "--pack-reclaim", "--scale-reclaim", "--cache-mib", "0"]
    if combine:
        options.append("--coalesce-sets")
    cmd = ["taskset", "-c", "10,11", "./latency", "--churn-ms", "100", "--windows-local",
           "--poll-workers", "2", "--tls", HOST, root / "server-ca.crt", root / "client.crt",
           root / "client.key", "6502", "20", "16000", "6", "4600"]
    with target(root, images, epoch, pollers=1) as counters:
        with serve(4, "--initialize", *options, mtls=(HOST, root)) as (proc, client):
            data = subprocess.check_output(cmd, env=env, timeout=180)
            info = client.info()
            kill(proc)
        io = counters()
        check(all(not n for n in io["num_write_ops"][1:]), "unexpected target writes")
        (path / "client").write_bytes(data)
        (path / "result").write_text(json.dumps(dict(case=path.name)))
        row = read(path)
        events, versions, digest = replay(row)
        check(row["VERSIONS"] == {f"k{i}": v for i, v in enumerate(versions)}, "ledger mismatch")
        check(info["coalesce_sets"] == int(combine) and info["storage_refusals"] == 0
              and row["CAPACITY"]["refused"] == 0, "wrong arm or refusal")
        fields = ("joined_sets", "group_extents", "group_commands", "async_commits", "ring_async_commits")
        owners = [{k: info[f"reactor_{i}_{k}"] for k in fields} for i in range(4)]
        for o, e in zip(owners, events, strict=True):
            check(o["joined_sets"] + o["async_commits"] == e["initial"] + e["writes"], "wrong SET count")
        time.sleep(.12)
        with serve(4, "--ring", "--cache-mib", "0", mtls=(HOST, root)) as (_, client):
            checked = verify_versions(client, versions, True)
    report = dict(combine=combine, owners=owners, checked=checked, digest=digest,
                  writes=io["num_write_ops"][0], bytes=io["bytes_written"][0],
                  **{k: row[k] for k in ("plan", "GET", "SET", "CAPACITY")})
    (path / "verified").write_text(json.dumps(report) + "\n")
    print(path.name, report["GET"]["p99_ns"], "ns", checked, flush=True)
    return report


def run(output):
    os.sched_setaffinity(0, {9})
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        certificates(root)
        result = [trial(root, output / f"cycle-sets-{i}", combine, i)
                  for i, combine in enumerate((False, True, True, False), 1)]
        check(len({r["digest"] for r in result}) == 1, "different final ledgers")
        with (output / "set-runs.jsonl").open("x") as f:
            for r in result:
                f.write(json.dumps(r, sort_keys=True) + "\n")


if __name__ == "__main__":
    run(Path(sys.argv[1]))
