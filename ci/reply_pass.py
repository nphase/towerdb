# SPDX-License-Identifier: BUSL-1.1
"""Compare checking, collecting and sending replies before poll with native TLS."""
import argparse
import json
from pathlib import Path

from durable_report import check

TRACED = ("control", "scan", "collect", "send")
MODES = ("plain", *TRACED, "early")
FIELDS = ("turns", "visits", "checks", "local", "remote", "deferred", "sends", "partial",
          "failed", "pass_ns", "ready_ns", "send_ns", "max_ns", "gap_ns", "slow", "depth")


def _cases(prefix):
    return {f"{prefix}{mode}-7820-packed-{rep}": mode
            for rep, modes in enumerate((MODES, reversed(MODES)), 1) for mode in modes}


FULL, LIGHT = _cases("cycle-pass"), _cases("cycle-mild")
CASES = {**FULL, **LIGHT}


def pass_order(light=False):
    return list(LIGHT if light else FULL)


def snapshot(info):
    mode = info.get("trace_reply_pass", 0)
    owners = []
    for i in range(4):
        prefix = f"reactor_{i}_reply_"
        fields = {k[len(prefix):]: v for k, v in info.items() if k.startswith(prefix)}
        check(set(fields) == (set(FIELDS) if mode else set()), "wrong reply instrumentation")
        if mode:
            owners.append(fields)
    return dict(mode=mode, owners=owners, slots=info["reply_slots"], reuse=info["reuse_replies"])


def validate_pass(row, mode):
    trace = row["reply_pass"]
    expected = TRACED.index(mode)+1 if mode in TRACED else 0
    check(set(trace) == {"mode", "slots", "reuse", "owners"} and
          all(type(trace[k]) is int for k in ("mode", "slots", "reuse")) and
          trace["mode"] == expected and trace["reuse"] == trace["slots"] == 0 and
          type(row["reopened_trace"]) is int and row["reopened_trace"] == 0,
          "unexpected reply policy")
    owners = trace["owners"]
    check(isinstance(owners, list) and len(owners) == (4 if expected else 0), "reply trace coverage")
    for i, t in enumerate(owners):
        check(set(t) == set(FIELDS) and all(type(x) is int and x >= 0 for x in t.values()),
              "invalid reply measurements")
        n, ready = t["turns"], t["remote"] + t["local"]
        check(t["slow"] < n and bool(t["slow"]) == (t["gap_ns"] >= 250000)
              and 0 < t["gap_ns"] and t["depth"] <= 256 and
              0 < t["max_ns"] <= t["pass_ns"] <= t["max_ns"]*n and
              t["send_ns"] <= t["ready_ns"] <= t["pass_ns"], "invalid poll or reply times")
        check(t["remote"] <= t["checks"] <= t["visits"] <= 16*n and
              t["local"] <= t["visits"] - t["checks"] and ready <= 4*n and
              t["failed"] == t["deferred"] == 0 and t["partial"] <= t["sends"] and
              t["sends"] == (ready if mode == "send" else 0) and
              bool(t["send_ns"]) == bool(t["sends"]) and bool(t["ready_ns"]) == bool(ready),
              "invalid pre-poll reply accounting")
        if mode == "control":
            check(not t["visits"], "control performed a scan")
        else:
            check(min(t["remote"], t["local"]) > 0, "no ready replies")
        if mode == "send":
            o = row["info"]["owners"][i]
            check(o["early_local"] <= t["local"] and o["early_forwarded"] <= t["remote"] and
                  t["partial"] == o["early_partial"] and
                  o["early_local"] + o["early_forwarded"] + t["partial"] == ready,
                  "early counters disagree")


def collect(folder, light):
    for case in pass_order(light):
        row = json.loads((folder/case/"verified").read_text())
        check(row["case"] == case, "wrong reply trial path")
        yield row


def validate_series(rows):
    from admission_report import exact_deadlines
    from cycle_report import validate
    cases = [r["case"] for r in rows]
    check(cases in (pass_order(), pass_order(True)), "incomplete or reordered reply trials")
    check(len({r["digest"] for r in rows}) == 1, "different final versions")
    for r in rows:
        validate(r)
        exact_deadlines(r)
        check(r["LOAD"]["completed"] == r["plan"]["rate"] * 6 and not r["CAPACITY"]["refused"]
              and r["info"]["checkpoints"] > 0, "incomplete workload")


def report(rows):
    from admission_report import exact_deadlines
    validate_series(rows)
    print("| Run | Mode | GET p99 ms | Dispatch p99 ms | GET RTT p99 ms | SET p99 ms | "
          "Prior reply share | Late GETs | Missed seconds | Peak backlog |")
    print("|---:|---|"+"---:|"*8)
    for i, r in enumerate(rows, 1):
        counts = exact_deadlines(r)
        blocked = r["DISPATCH"]["blocked_ns"]
        total = blocked + r["DISPATCH"]["other_ns"]
        share = f"{blocked/total:.2%}" if total else "–"
        print(f'| {i} | {CASES[r["case"]]} | {r["GET"]["p99_ns"]/1e6:.3f} | '
              f'{r["GET"]["dispatch_p99_ns"]/1e6:.3f} | {r["GET"]["rtt_p99_ns"]/1e6:.3f} | '
              f'{r["SET"]["p99_ns"]/1e6:.3f} | {share} | '
              f'{counts["late"]:,} | {counts["missed_seconds"]} | '
              f'{max(w["backlog"] for w in r["windows"]):,} |')
    print()
    print("| Run | Mode | Future checks | Local ready | Remote ready | ns/turn | ns/ready | ns/send | "
          "Max pass µs | Max gap ms | Gaps ≥250 µs | Peak inbox |")
    print("|---:|---|"+"---:|"*10)
    for i, r in enumerate(rows, 1):
        owners = r["reply_pass"]["owners"]
        if not owners:
            continue
        totals = {k: sum(t[k] for t in owners) for k in FIELDS}
        ready = totals["local"] + totals["remote"]
        per_ready = f'{totals["ready_ns"]/ready:.0f}' if ready else "–"
        per_send = f'{totals["send_ns"]/totals["sends"]:.0f}' if totals["sends"] else "–"
        print(f'| {i} | {CASES[r["case"]]} | {totals["checks"]:,} | {totals["local"]:,} | '
              f'{totals["remote"]:,} | {totals["pass_ns"]/totals["turns"]:.0f} | '
              f'{per_ready} | {per_send} | {max(t["max_ns"] for t in owners)/1e3:.1f} | '
              f'{max(t["gap_ns"] for t in owners)/1e6:.3f} | {totals["slow"]:,} | '
              f'{max(t["depth"] for t in owners)} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--collect", type=Path)
    mode.add_argument("--results", type=Path)
    cli.add_argument("--light", action="store_true", help="collect the 4,000/s comparison")
    args = cli.parse_args()
    if args.collect:
        rows = list(collect(args.collect, args.light))
        validate_series(rows)
        for row in rows:
            print(json.dumps(row, separators=(",", ":")))
    else:
        if args.light:
            cli.error("--light requires --collect")
        report(list(map(json.loads, args.results.read_text().splitlines())))
