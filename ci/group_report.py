# SPDX-License-Identifier: BUSL-1.1
"""Compare individual and bounded SET publication for the same open-loop traffic."""
import argparse
import json
from pathlib import Path
from durable_report import check
from yield_report import measure

ORDER = [(dist, rate, policy) for dist, rate in [("uniform", 4500), ("uniform", 12000), ("hot", 12000)]
         for policy in ("single-1", "eight-1", "eight-2", "single-2")]


def capture(root):
    for dist, rate, policy in ORDER:
        name = f"plain-group-{dist}-{rate}-{policy}"
        path = root / name
        info = dict(line.split(":", 1) for line in (path / "info").read_text().splitlines() if ":" in line)
        group = {k: int(info[k]) for k in ("group_sets", "shared_commits", "joined_sets", "largest_shared_commit")}
        yield dict(case=name, **group, **measure(path, "plain", dist, rate))


def report(rows):
    check(len(rows) == len(ORDER), "missing trial")
    print("| Mix | Ops/s | Policy | GET P99 | P99.9 | SET P99 | In window | Groups | Saved commits | Largest |")
    print("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for row, (dist, rate, policy) in zip(rows, ORDER):
        bound = 8 if policy.startswith("eight") else 1
        check(row["case"] == f"plain-group-{dist}-{rate}-{policy}" and row["group_sets"] == bound, "case")
        check(row["keys"] == 4096 and row["yield_reads"] == row["rejected_commands"] ==
              row["reactor_queue_depth"] == row["checkpoints"] == 0, "server totals")
        check(0 < row["async_gets"] <= row["GET"]["samples"] and row["server_millicpu"] > 0,
              "server activity")
        get, put, load = row["GET"], row["SET"], row["load"]
        check(get["samples"] + put["samples"] == load["completed"] == rate * 8 and
              0 <= load["in_window"] <= load["completed"] and
              (load["in_window"] == load["completed"]) == (load["drain_ns"] == 0), "client totals")
        check(put["samples"] == next(r["SET"]["samples"] for r in rows if r["load"]["completed"] == rate * 8),
              "different schedules")
        groups, joined, peak = row["shared_commits"], row["joined_sets"], row["largest_shared_commit"]
        check(row["async_commits"] + joined == 4096 + put["samples"], "missing publication")
        check(0 <= groups <= joined <= groups * (bound - 1) and joined + groups <= put["samples"] and
              (groups == 0 and peak == 0 or groups > 0 and 2 <= peak <= bound and
               groups + peak - 2 <= joined <= groups * (peak - 1)), "group counters")
        for op in ("GET", "SET"):
            data, sums = row[op], row[op + "_SUM"]
            check(0 < data["p50_ns"] <= data["p99_ns"] <= data["p999_ns"] <= data["p9999_ns"]
                  <= data["max_ns"] and sums["elapsed_ns"] == sums["dispatch_ns"] + sums["rtt_ns"], "client timing")
        times = [get["p99_ns"], get["p999_ns"], put["p99_ns"]]
        cells = [dist, f"{rate:,}", policy, *(f"{v/1000:,.1f}" for v in times), f"{load['in_window']:,}",
                 str(groups), str(joined), str(peak) if peak else "—"]
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = (list(capture(args.input)) if args.input.is_dir() else
            [json.loads(line) for line in args.input.read_text().splitlines()])
    report(rows)
    if args.save:
        args.save.write_text("".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows))
