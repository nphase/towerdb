# SPDX-License-Identifier: BUSL-1.1
"""Independently replay the checked-in verifier comparisons and reject incomplete native reports."""
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import patch

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"tools"))
from live_schedule import Versions, writes
import native_scan
from stream_check import fields, verify
from reactor_group import shard
sys.path.insert(0, str(root/"ci"))
from verification_trial import cases
from reclaim_reads_report import control_trigger
import recovery_audit


def replay(folder):
    row = json.loads((folder/"verified.json").read_bytes())
    result = row["recovered"]
    stream = verify(folder/"stream.txt", deadlines=True)
    assert stream.pop("checked") == 0  # No database attached for offline replay.
    assert all(result[k] == v for k, v in stream.items())
    plan = stream["live"]
    n = plan["count"]
    assert plan["first"] + n == 10**11 and plan["owners"] == 4 and plan["ttl_ms"] == 100
    assert plan["sockets"] == 500 and result["checked"] == row["load"]["written"] == n
    assert plan["commands"] == result["commands"] == 24000
    history = Versions(n, plan["commands"])
    prefix = [writes(i % 20, r) for i, r in enumerate(result["last_round_per_socket"])]
    counts = {k: [0]*4 for k in ("keys", "sets", "sets_in_window", "expired", "changed")}
    for i in range(n):
        owner = shard((plan["first"] + i).to_bytes(8, "little"), 4)
        version, sets, within = history.history(i, prefix)
        counts["keys"][owner] += 1
        counts["sets"][owner] += sets
        counts["sets_in_window"][owner] += within
        counts["expired"][owner] += bool(version and (version-1)//20 % 16 == 0)
        counts["changed"][owner] += bool(sets)
    surviving = [k-e for k, e in zip(counts["keys"], counts["expired"])]
    assert dict(counts, persistent=surviving, observed_keys=surviving) == result["owner_counts"]
    assert sum(surviving) == result["persistent"] == n-result["expired"]
    assert counts["keys"] == row["load"]["routing"]["observed_keys"]
    return row


def compare(folder):
    row = replay(folder)
    surviving = row["recovered"]["owner_counts"]["persistent"]
    scans = row["scans"]
    assert [s["engine"] for s in scans] == ["python", "native", "paired", "paired", "native", "python"]
    for s in scans:
        assert 0 < s["scan_ns"] < s["elapsed_ns"]
        # On these exact images there were no extra probes for fingerprint collisions.
        copies = 1 if s["engine"] == "paired" else 2
        assert s["read_bytes"] == [copies * 3 * 4096 * k for k in surviving]
    print(row["load"]["written"], "verified", sum(surviving), "survivors across six repeat scans")


def controls(folder):
    identities = set()
    for case in cases():
        path = folder/case.name
        row = replay(path)
        r = row["recovered"]
        assert r["live"]["count"] == 200000 and r["live"]["paired_pttl"] is True
        assert len(row["hashes"]) == len(set(row["hashes"])) == 4
        identities.add((tuple(row["hashes"]), r["digest"], r["live"]["seed_sha256"]))
        routes = row["load"]["routing"]
        assert row["pages_per_owner"] == routes["pages_per_shard"] == 201180
        assert row["recording"] == "plain" and not row["coalesce_sets"] and row["reopen_pct"] == 95
        assert row["before"]["storage_refusals"] == row["before"]["cache_mib"] == 0
        threshold = control_trigger(r["live"], routes, case.rate)
        assert row["trial_pct"] == (threshold if case.no_clean else 75)
        assert bool(row["before"]["checkpoints"]) != case.no_clean
        assert any(o["ring_async_commits"] for o in row["owners"]) != case.no_clean
        recovery_audit.validate(row["audit"], row["recovery_bytes"], r["owner_counts"])
        lines = (path/"stream.txt").read_text().splitlines()
        plan = fields(lines[0].split())
        assert plan["owner_window"] == 16 and plan["poll_workers"] == 2 and plan["rate"] == case.rate
        load, = [fields(line.split()[1:]) for line in lines if line.startswith("LOAD ")]
        assert load["completed"] == 24000 and len(row["controller_bytes"]) == 4
        print(case.name, "GET p99 ms", round(r["get_p99_ns"]/1e6, 3),
              "outstanding", 24000-load["in_window"], "written", sum(row["controller_bytes"]))
    assert len(identities) == 1


def trial(stdout, code=0):
    args = SimpleNamespace(port=6502, host="localhost", certs=Path("."), native_verifier="live_verify",
                           paired_pttl=True)
    seed = bytes(range(32))
    with patch.object(native_scan.subprocess, "run", return_value=SimpleNamespace(
            returncode=code, stdout=stdout)) as run:
        report = native_scan.scan(args, 10**11-20, 20, seed, 2, 4, commands=400, ttl_ms=100,
                                  prefix=[2]*20, cut={"pending": {19: 3}})
        assert seed.hex() not in str(run.call_args.args)
        return report


good = b"0 10 4 4 1 4 0\n1 9 5 5 0 5 1\n"
assert trial(good)["skipped"] == [0, 1]
for data, code in ((good, 1), (b"", 0), (good[:-4], 0), (good.replace(b"1 9", b"0 9"), 0),
                   (good.replace(b"1 9", b"1 8"), 0), (good[:-2]+b"0\n", 0),
                   (good.replace(b"4 1", b"4 5"), 0), (good.replace(b" 9 ", b" -1 "), 0)):
    try:
        trial(data, code)
    except ValueError:
        continue
    raise AssertionError("accepted invalid native result")

archive = root/"docs/results/verification"
for count in (80000, 200000):
    compare(archive/str(count))
controls(archive/"controls")
