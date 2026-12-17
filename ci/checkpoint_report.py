# SPDX-License-Identifier: BUSL-1.1
"""Check sparse index reset measurements and the mixed SPDK workload."""
from pathlib import Path
import argparse
import json
from durable_report import check
from yield_report import measure

ORDER = ("default-1", "reserved-1", "reserved-2", "default-2")


def sparse(text):
    rows = []
    for line in text.splitlines():
        if line.startswith("SWITCH "):
            rows.append({k: int(v) for k, v in (f.split("=") for f in line.split()[1:])})
    check(len(rows) == 12, "switch count")
    print("| Policy | Startup ms | Begin µs | Longest step µs | Longest reset step µs | Total ms |")
    print("|---|---:|---:|---:|---:|---:|")
    for group, mode in enumerate(ORDER):
        run = rows[group * 3:group * 3 + 3]
        for i, row in enumerate(run):
            reserved = mode.startswith("reserved")
            check(row["round"] == i + 1 and row["keys"] == 10000000 and row["reserved"] == reserved,
                  "sparse geometry")
            resets = 6104 if reserved and i else 0
            check(row["steps"] == 1562500 + resets and row["reset_steps"] == resets, "reset budget")
            check(row["startup_ns"] == run[0]["startup_ns"] > 0 and
                  0 < row["begin_ns"] < row["total_ns"] and
                  0 <= row["max_reset_ns"] <= row["max_step_ns"] < row["total_ns"] and
                  bool(resets) == bool(row["max_reset_ns"]) and
                  bool(row["steps_ge250us"]) == (row["max_step_ns"] >= 250000), "sparse timing")
        def limits(k, scale):
            data = [r[k] / scale for r in run]
            return f"{min(data):,.3f}–{max(data):,.3f}"
        reset = max(r["max_reset_ns"] for r in run)
        cells = [mode, f"{run[0]['startup_ns']/1e6:.3f}", limits("begin_ns", 1000),
                 f"{max(r['max_step_ns'] for r in run)/1000:,.3f}",
                 f"{reset/1000:.3f}" if reset else "—", limits("total_ns", 1e6)]
        print("| " + " | ".join(cells) + " |")


def capture(path):
    for name in ORDER:
        trial = path / ("plain-clean-bank-" + name)
        data = measure(trial, "plain", "clean")
        info = dict(line.split(":", 1) for line in (trial / "info").read_text().splitlines() if ":" in line)
        yield dict(case=name, reserved=int(info["reserve_checkpoint"]), **data)


def traffic(rows):
    check(len(rows) == 4, "incomplete comparison")
    print("| Policy | GET P99 | P99.9 | Max GET | SET P99 | In window | Switches | Server vCPU |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for row, name in zip(rows, ORDER):
        check(row["case"] == name and row["reserved"] == name.startswith("reserved"), "wrong option")
        check(row["async_commits"] == 9457 and row["keys"] == 4096 and
              row["reactor_queue_depth"] == row["rejected_commands"] == row["yield_reads"] == 0 and
              row["checkpoints"] == 2 and row["server_millicpu"] > 0, "server totals")
        check(row["GET"]["samples"] == 30639 and row["SET"]["samples"] == 5361 and
              row["load"]["completed"] == 36000 and 0 <= row["load"]["in_window"] <= 36000,
              "client totals")
        times = [row["GET"][key] for key in ("p99_ns", "p999_ns", "max_ns")]
        check(0 < times[0] <= times[1] <= times[2] and row["SET"]["p99_ns"] > 0, "timings")
        cells = [name, *(f"{v/1000:,.1f}" for v in times + [row["SET"]["p99_ns"]]),
                 f"{row['load']['in_window']:,}", str(row["checkpoints"]), f"{row['server_millicpu']/1000:.3f}"]
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("sparse", type=Path)
    cli.add_argument("network", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    sparse(args.sparse.read_text())
    rows = (list(capture(args.network)) if args.network.is_dir() else
            [json.loads(s) for s in args.network.read_text().splitlines()])
    print()
    traffic(rows)
    if args.save:
        args.save.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows))
