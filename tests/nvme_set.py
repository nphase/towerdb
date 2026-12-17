# SPDX-License-Identifier: BUSL-1.1
"""Only run on the private loopback RAM subsystems created by ci/stall.sh."""
import json
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from spdk_group import TRANSPORT, command, env, serve

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from stream_check import verify

output, layout = Path(sys.argv[1]), sys.argv[2]
assert layout in ("ring", "banks")
mode = ["--ring", "--async-reclaim"] if layout == "ring" else ["--async-checkpoint", "--defer-mirrors"]
opts = [*mode, "--async-probes", "--work-budgets"]
nqn = TRANSPORT.split("subnqn:")[1]
token = "01" * 16


def rpc(*args):
    return subprocess.check_output(["rpc.py", *args], timeout=15)


def writes():
    rows = json.loads(rpc("bdev_get_iostat"))["bdevs"]
    return {r["name"]: r["bytes_written"] + r["bytes_unmapped"] for r in rows}


def route(i):
    return TRANSPORT + (f".{i}" if i > 1 else "")


def snapshot(action, src, dest, *args, error=None):
    cmd = [sys.executable, "-B", "/src/tools/snapshot.py", action, src, dest, "--towerctl",
           "./towerctl", "--keys", "2048", "--shards", "4", *args]
    p = subprocess.run(cmd, capture_output=True, timeout=90, text=True)
    if error:
        assert p.returncode and error in p.stderr, (error, p.stderr)
    else:
        assert not p.returncode and "verified 4 shards" in p.stdout, (p.stdout, p.stderr)


def deny(path, error, *flags, legacy=None):
    target = dict(transport=route(legacy)) if legacy else dict(nvme_set=path)
    cmd = command(4, *opts, *flags, **target)
    p = subprocess.run(cmd, env=env, capture_output=True, timeout=20, text=True)
    assert p.returncode and error in p.stderr, (cmd, error, p.stderr)


def kill(p):
    p.kill()
    assert p.wait(12) == -signal.SIGKILL


for i in range(2, 8):
    # Drive 7 has the same size as 1 and 2, for cross-set tests.
    size = "32" if i in (2, 7) else "16"
    rpc("bdev_malloc_create", "-b", f"disk{i}", size, "4096")
    rpc("nvmf_create_subsystem", f"{nqn}.{i}", "-a", "-s", f"TOWER000{i}")
    uuid = ["-u", "b7795397-0374-46c0-aee0-b1a17f0cc17a"] if i in (2, 7) else []
    rpc("nvmf_subsystem_add_ns", f"{nqn}.{i}", f"disk{i}", *uuid)
    rpc("nvmf_subsystem_add_listener", f"{nqn}.{i}", "-t", "tcp", "-a", "127.0.0.1", "-s", "4420")


with tempfile.TemporaryDirectory() as work:
    root = Path(work)

    def manifest(name, ids, addresses=None, identity=token):
        path = root / name
        rows = [f"tcp {identity} 4 {len(ids)}\n"]
        for sn, endpoint in zip(ids, addresses or ids):
            rows.append(f"TOWER000{sn}\t{route(endpoint)}\n")
        path.write_text("".join(rows))
        return path

    src = manifest("src", [1, 2])
    dest = manifest("dest", [3, 4, 5, 6], identity="02" * 16)
    initial = writes()
    deny(manifest("repeat", [1, 1]), "duplicate", "--initialize")
    deny(manifest("alias", [1, 2], [1, 1]), "duplicate", "--initialize")
    deny(manifest("wrong", [1, 2], [2, 1]), "serial mismatch", "--initialize")
    deny(manifest("same-uuid", [2, 7]), "duplicate NVMe namespace identifier", "--initialize")
    deny(manifest("smaller", [1, 3]), "unequal", "--initialize")
    assert initial == writes() and not any(initial.values())
    log = output / "client"
    with serve(4, "--initialize", *opts, nvme_set=src) as (p, client):
        base = client.info()
        assert base["nvme_set_members"] == 2 and base["nvme_shard_pages"] == 4096
        with log.open("x") as f:
            subprocess.run(["taskset", "-c", "10-11", "./latency", "--churn-ms", "100",
                            "--windows-stream", "--poll-workers", "2", "--auth", "6380",
                            "20", "16000", "6", "2400"], check=True, timeout=45, env=env, stdout=f)
        # Let the final expiry deadlines pass and any triggered cleanup drain.
        time.sleep(.35)
        info = client.info()
        assert not info["storage_refusals"] and not info["rejected_commands"]
        assert info["checkpoints"] and all(info[f"reactor_{i}_async_commits"] for i in range(4))
        kill(p)
    after = writes()
    assert after["scratch"] and after["disk2"] and sum(after.values()) == info["pages_written"] * 4096
    deny(src, "blank commit pages", "--initialize")
    deny(manifest("ordered", [2, 1]), "identity mismatch")
    deny(manifest("wrong-id", [1, 2], identity="03" * 16), "identity mismatch")
    deny(manifest("partial", [7, 1]), "blank commit pages", "--initialize")
    deny(manifest("mixed", [1, 7]), "identity mismatch")
    for i in (1, 2):
        deny(src, "identity mismatch", legacy=i)
    assert writes() == after
    saved = root / "backup"
    snapshot("backup-set", root / "ordered", root / "wrong-backup", error="identity mismatch")
    snapshot("backup-set", src, saved)
    assert writes() == after, ("export changed media", after, writes())
    # An online restart can do background maintenance. Keep it outside
    # both the export and the invalid-layout write-counter comparisons.
    with serve(4, *opts, nvme_set=src) as (_, client):
        before = verify(log, client)
        serving = client.info()
    reopened = writes()
    assert sum(reopened.values()) - sum(after.values()) == serving["pages_written"] * 4096
    rpc("nvmf_delete_subsystem", f"{nqn}.2")
    deny(src, "connect failed")
    serials = ",".join(f"TOWER000{i}" for i in (3, 4, 5, 6))
    snapshot("restore-set", saved, dest, "--expect-serial", "TOWER0001,TOWER0002",
             error="serial mismatch")
    assert writes() == reopened
    snapshot("restore-set", saved, dest, "--expect-serial", serials)
    installed = writes()
    assert all(installed[f"disk{i}"] for i in (3, 4, 5, 6))
    snapshot("restore-set", saved, dest, "--expect-serial", serials, error="not entirely zero")
    snapshot("backup-set", dest, root / "roundtrip")
    assert (root / "roundtrip/data/manifest.json").read_bytes() == (saved / "data/manifest.json").read_bytes()
    assert installed == writes()
    with serve(4, *opts, nvme_set=dest) as (p, client):
        meta = client.info()
        assert meta["nvme_set_members"] == 4 and meta["nvme_shard_pages"] == 4096
        assert meta["commit_generations"] >= info["commit_generations"]
        restored = verify(log, client)
        assert before == restored and before["checked"] == 2400
        assert client.set(b"after-restore", b"v" * 8192)
        kill(p)
    with serve(4, *opts, nvme_set=dest) as (_, client):
        assert client.get(b"after-restore") == b"v" * 8192
    result = dict(layout=layout, **before, writes=after, reopened=reopened, installed=installed,
                  reopen_pages=serving["pages_written"],
                  checkpoints=info["checkpoints"], commits=info["commit_generations"],
                  pages_written=info["pages_written"], restored=restored["checked"])
    (output / "result").write_text(json.dumps(result) + "\n")
    print("verified two to four controllers", result, flush=True)
