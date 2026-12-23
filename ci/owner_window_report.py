# SPDX-License-Identifier: BUSL-1.1
"""Check the fixed-order TLS workload and report on-time and drained work separately."""
import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"tools"))
from durable_report import check
from stream_check import fields, verify

ORDER = (20, 60, 128, 16, 16, 128, 60, 20)


def timings(folder, label, archived):
    path = folder / label
    with (path.with_suffix(".txt") if archived else path/"stream.txt").open() as stream:
        line, = [line for line in stream if line.startswith("GET samples=")]
    return fields(line.split()[1:])


def load(folder, label, archived):
    config = int(label.split("-")[-1])
    cap = config if config in (16, 128) else None
    sockets = 500 if cap else config
    path = folder / label
    stream = verify(path.with_suffix(".txt") if archived else path/"stream.txt", deadlines=True)
    trial = json.loads((path.with_suffix(".json") if archived else path/"verified.json").read_text())
    row = trial["recovered"]
    check(stream.pop("checked") == 0 and all(row[k] == value for k, value in stream.items()),
          "stream differs from cold verification")
    plan = stream["live"]
    check(stream["commands"] == 160000 and stream["seconds"] == 10 and plan["first"] == 99999984000
          and plan["owners"] == 4 and plan["ttl_ms"] == 100 and plan.get("sockets", 20) == sockets
          and plan["count"] == row["checked"] == trial["load"]["written"] == 16000
          and trial["reopen_pct"] == 95 and trial["before"]["storage_refusals"] == 0
          and trial["before"]["checkpoints"] > 0 and trial["before"]["cache_mib"] == 0,
          "unexpected live trial")
    counts = row["owner_counts"]
    check(sum(counts["sets"]) == 24000 and counts["persistent"] == counts["observed_keys"]
          and sum(counts["persistent"]) + row["expired"] == 16000 and trial["pages_per_owner"] == 16516,
          "recovery or controller layout")
    check(row["turnover"] == dict(pages_per_owner=16516, sets_required_per_owner=5505,
                                  in_window=min(counts["sets_in_window"]) >= 5505,
                                  after_drain=min(counts["sets"]) >= 5505), "wrong turnover decision")
    check(("owner_window" in row) == ("owner_window" in stream) == bool(cap), "wrong window control")
    if cap:
        gate = row["owner_window"]
        check(gate["limit"] == cap and [o["sets"] for o in gate["owners"]] == counts["sets"],
              "wrong admission counts")
    return row


def report(folder, archived=False):
    rows = [load(folder, f"{i}-{arm}", archived) for i, arm in enumerate(ORDER, 1)]
    for key in ("keys", "sets", "expired", "changed"):
        check(all(r["owner_counts"][key] == rows[0]["owner_counts"][key] for r in rows),
              "different final populations or schedules")
    print("| Run | Sockets | Cap | Completed by 10 s | SETs by 10 s | Drain s | GET p99 s | "
          "GET RTT p99 ms | Deferred | Peak per owner | Client MiB |")
    print("|" + "---:|"*10)
    for i, (row, arm) in enumerate(zip(rows, ORDER), 1):
        gate = row.get("owner_window")
        cap = gate["limit"] if gate else "–"
        deferred = f'{sum(o["deferred"] for o in gate["owners"]):,}' if gate else "–"
        peak = max(o["peak"] for o in gate["owners"]) if gate else "–"
        timers = row["deadlines"]
        rtt = timings(folder, f"{i}-{arm}", archived)["rtt_p99_ns"]
        stem = f"results/wide-live/{i}-{arm}"
        print(f'| [{i}]({stem}.txt) | {row["live"].get("sockets", 20)} | {cap} | '
              f'{row["commands"] - timers["final_backlog"]:,} | '
              f'[{sum(row["owner_counts"]["sets_in_window"]):,}]({stem}.json) | '
              f'{timers["drain_ns"]/1e9:.2f} | {row["get_p99_ns"]/1e9:.3f} | '
              f'{rtt/1e6:.2f} | {deferred} | {peak} | {row["client_peak_kib"]/1024:.1f} |')
    return rows


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--trials", type=Path, help="directory of fresh trials, default to the checked-in series")
    args = cli.parse_args()
    report(args.trials or ROOT/"docs/results/wide-live", args.trials is None)
