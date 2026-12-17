# SPDX-License-Identifier: BUSL-1.1
"""Check the retained SPDK owner comparison and print the measurements."""
import json
from pathlib import Path
import sys


def report(rows):
    order = [(mix, n, rep) for mix in ("uniform", "hot") for rep, widths in
             ((1, [1, 2, 4]), (2, [4, 2, 1])) for n in widths]
    assert len(rows) == len(order)
    for (mix, n, rep), row in zip(order, rows):
        meta, load = row["info"], row["LOAD"]
        assert (row["mix"], meta["shards"], row["repeat"]) == (mix, n, rep)
        plan = dict(keys=4096, value_bytes=8192, clients=16, rate=32000, seconds=6)
        if mix == "hot":
            plan.update(hot_keys=128, hot_percent=90)
            assert row["GET_HOT"]["samples"] + row["GET_COLD"]["samples"] == row["GET"]["samples"]
        assert row["plan"] == plan and row["checked"] == meta["keys"] == 4096
        assert meta["durability"] == "durable" and meta["read_depth"] == meta["group_sets"] == 8
        assert all(meta[k] == 1 for k in ("async_writes", "async_checkpoint",
                                          "defer_mirrors", "work_budgets"))
        assert meta["cache_mib"] == meta["rejected_commands"] == 0
        assert 0 < load["in_window"] <= load["completed"] == 192000 and load["drain_ns"] >= 0
        assert row["GET"]["samples"] + row["SET"]["samples"] == load["completed"]
        assert 0.84 < row["GET"]["samples"] / load["completed"] < 0.86
        assert (meta["forwarded"] > 0) == (n > 1)
        owners = meta["owners"]
        assert len(owners) == n and sum(o["keys"] for o in owners) == 4096
        assert all(min(o["keys"], o["async_gets"], o["async_commits"]) > 0 for o in owners)
        assert sum(o["async_gets"] for o in owners) == row["GET"]["samples"]
        commits = sum(o["async_commits"] for o in owners)
        assert meta["checkpoints"] >= n and commits + meta["checkpoints"] == meta["commit_generations"]
        for op in ("GET", "SET"):
            total = row[op + "_SUM"]
            if op == "GET":
                waiting = row["DISPATCH"]
                assert waiting["blocked_ns"] + waiting["other_ns"] == total["dispatch_ns"]
            assert total["elapsed_ns"] == total["dispatch_ns"] + total["rtt_ns"]
            s = row[op]
            assert 0 < s["p50_ns"] <= s["p99_ns"] <= s["p999_ns"] <= s["p9999_ns"]
        cpu = row["ticks"] * 1e6 / row["hz"] / (load["completed"] + plan["keys"])
        vals = [row["GET"][key + "_ns"] / 1000 for key in ("p50", "p99", "p999", "dispatch_p99", "rtt_p99")]
        vals.append(row["SET"]["p99_ns"] / 1000)
        print(f"| {mix} | {n} | {rep} | " + " | ".join(f"{v:,.1f}" for v in vals) +
              f" | {load['in_window']:,} | {meta['forwarded']:,} | {meta['checkpoints']} | {cpu:.2f} |")


if __name__ == "__main__":
    results = Path(__file__).resolve().parents[1] / "docs/results"
    paths = [Path(p) for p in sys.argv[1:]] or [results / name for name in
             ("docker-owners.jsonl", "docker-owners-repeat.jsonl")]
    for path in paths:
        report([json.loads(line) for line in path.read_text().splitlines()])
