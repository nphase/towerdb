# SPDX-License-Identifier: BUSL-1.1
"""Recompute serial client backlog when a recorded stage is shortened."""
import argparse
from array import array
from hashlib import sha256
import json
from pathlib import Path

from cycle_ledger import layout, stream
from dispatch_report import percentile, TARGET
from durable_report import check
from pcie_trace import REQUEST, durations
from read_path_budget import recordings

SCENARIOS = ("observed", "cap_descriptor", "instant_set", "no_get_io",
             "no_queue", "no_handoff", "no_queue_handoff", "no_queue_handoff_get_io")
METRICS = ("elapsed_ns", "blocked_ns", "late", "p99_ns", "p999_ns", "max_ns")


def savings(write, rtt, spans):
    """Distinguish a SET descriptor stage from data, flushes and owner wait."""
    check(len(spans) == 13 and min(spans) >= 0 and sum(spans) <= rtt,
          "server outside client interval")
    queue = spans[2]
    handoff = spans[0]+spans[1]+spans[10]+spans[11]
    io = 0 if write else spans[5]
    return (0, max(0, spans[7]-TARGET) if write else 0, rtt if write else 0, io,
            queue, handoff, queue+handoff, queue+handoff+io)


class Lane:
    """One outstanding exchange. Keep the original nonblocking dispatch cost."""
    def __init__(self, scenarios=SCENARIOS):
        self.ready = [0]*len(scenarios)

    def advance(self, due, sent, finish, write, spans):
        return self.advance_by(due, sent, finish, savings(write, finish-sent, spans))

    def advance_by(self, due, sent, finish, reductions):
        other = sent-max(self.ready[0], due)
        check(due >= 0 and other >= 0 and finish > sent, "invalid client order")
        cost = finish-sent
        delays = []
        check(len(reductions) == len(self.ready) and reductions[0] == 0, "missing baseline")
        for i, saving in enumerate(reductions):
            check(0 <= saving <= cost, "invalid service reduction")
            wait = max(0, self.ready[i]-due)
            duration = wait+other+cost-saving
            self.ready[i] = due+duration
            delays.append((duration, wait))
        check(self.ready[0] == finish, "unmodified exchange differs")
        return delays


def replay(folder, item, scenarios, discount, *, observe=None):
    """Apply per-request savings on a fixed client schedule, then rebuild each backlog."""
    row, trace = item["row"], item["trace"]
    path = folder / row["case"]
    raw, client = (path/"requests.bin").read_bytes(), (path/"client").read_bytes()
    check(sha256(raw).hexdigest() == trace["trace_sha256"] and
          sha256(client).hexdigest() == trace["client_sha256"], "recording mismatch")
    ops = row["LOAD"]["completed"]
    check(row["plan"]["keys"] == 58000 and row["plan"]["rate"] == 16000 and
          ops == 960000 and len(raw) == ops * REQUEST.size and row["plan"]["clients"] == 20
          and not row["CAPACITY"]["refused"], "incomplete trial")
    offsets = [-1]*ops
    for i, (lane, seq, *_) in enumerate(REQUEST.iter_unpack(raw)):
        slot = 20*seq+lane-1
        check(1 <= lane <= 20 and slot < ops and offsets[slot] < 0, "server order")
        offsets[slot] = i * REQUEST.size
    check(min(offsets) >= 0, "missing requests")
    lanes = [Lane(scenarios) for _ in range(20)]
    owners = layout(58000)
    lines = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    reads = [array("Q") for _ in scenarios]
    blocked = [0]*len(scenarios)
    for slot, ((key, write), parts) in enumerate(zip(stream(58000, ops), lines, strict=True)):
        _, lane, seq, kind, due, sent, finish = parts
        due, sent, finish = map(int, (due, sent, finish))
        x = REQUEST.unpack_from(raw, offsets[slot])
        check((int(lane), int(seq), kind, due) ==
              (slot%20+1, slot//20, b"SET" if write else b"GET", slot*62500)
              and x[2] == 1+write and x[4] == owners[key], "request mismatch")
        spans = durations(x)
        check(sum(spans) <= finish-sent, "server outside client interval")
        times = lanes[slot%20].advance_by(due, sent, finish, discount(x, finish-sent, spans))
        if observe is not None:
            observe(slot, write, times[0][1])
        if not write:
            for i, (elapsed, wait) in enumerate(times):
                reads[i].append(elapsed)
                blocked[i] += wait
    result = {k: trace[k] for k in ("case", "trace_sha256", "client_sha256")}
    result["scenarios"] = {}
    for name, samples, wait in zip(scenarios, reads, blocked, strict=True):
        check(len(samples) == 816000, "read count")
        values = sorted(samples)
        result["scenarios"][name] = dict(elapsed_ns=sum(values), blocked_ns=wait,
            late=sum(v >= TARGET for v in values), p99_ns=percentile(values, 9900),
            p999_ns=percentile(values, 9990), max_ns=values[-1])
    return result


def analyze(folder, item):
    result = replay(folder, item, SCENARIOS, lambda r, cost, spans: savings(r[2] == 2, cost, spans))
    verify(result, item)
    return result


def verify_metrics(result, item, scenarios, writes_only):
    row, trace = item["row"], item["trace"]
    check(all(result[key] == trace[key] for key in ("case", "trace_sha256", "client_sha256")),
          "wrong replay source")
    tests = result["scenarios"]
    check(set(tests) == set(scenarios), "missing or extra replay cases")
    baseline = tests["observed"]
    check(baseline["elapsed_ns"] == row["GET_SUM"]["elapsed_ns"] and
          baseline["blocked_ns"] == row["DISPATCH"]["blocked_ns"] and
          baseline["late"] == sum(w["late"] for w in row["windows"]) and
          all(baseline[k] == row["GET"][k] for k in ("p99_ns", "p999_ns", "max_ns")),
          "observed schedule did not replay")
    for name, r in tests.items():
        check(set(r) == set(METRICS) and
              all(type(r[k]) is int and 0 <= r[k] <= baseline[k] for k in METRICS) and
              r["p99_ns"] <= r["p999_ns"] <= r["max_ns"] and
              0 <= r["blocked_ns"] <= r["elapsed_ns"] and
              r["elapsed_ns"]-r["blocked_ns"] <= baseline["elapsed_ns"]-baseline["blocked_ns"],
              "invalid replay totals")
        if name in writes_only:
            check(baseline["elapsed_ns"]-r["elapsed_ns"] == baseline["blocked_ns"]-r["blocked_ns"],
                  "SET change affected GET service time")


def verify(result, item):
    verify_metrics(result, item, SCENARIOS, ("cap_descriptor", "instant_set"))
    row = item["row"]
    tests = result["scenarios"]
    baseline = tests["observed"]
    for high, low in (("cap_descriptor", "instant_set"), ("no_queue", "no_queue_handoff"),
                      ("no_handoff", "no_queue_handoff"), ("no_get_io", "no_queue_handoff_get_io"),
                      ("no_queue_handoff", "no_queue_handoff_get_io")):
        check(all(tests[high][k] >= tests[low][k] for k in METRICS), "nonmonotone replay")
    if row["info"]["cache_mib"]:
        check(tests["no_get_io"] == baseline and
              tests["no_queue_handoff_get_io"] == tests["no_queue_handoff"], "resident GET I/O")


def report(items):
    print("| Trace | Observed | Cap descriptor | Instant SET | No GET I/O | No queue | No handoff | "
          "No queue or handoff | Also no GET I/O |")
    print("|---|" + "---:|"*len(SCENARIOS))
    for item in items:
        label = item["case"].split("-")[1].removeprefix("nativeinline").removesuffix("trace")
        cols = [item["scenarios"][s]["p99_ns"]/1000 for s in SCENARIOS]
        print(f'| {label} {item["case"][-1]} | ' + ' | '.join(f'{v:,.1f}' for v in cols) + ' |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("suite", choices=["commands", "rotation", "cache"])
    src = cli.add_mutually_exclusive_group(required=True)
    src.add_argument("--collect", type=Path)
    src.add_argument("--results", type=Path)
    args = cli.parse_args()
    trials = recordings(rotation=args.suite == "rotation", cache=args.suite == "cache")
    if args.collect:
        for item in trials:
            print(json.dumps(analyze(args.collect, item), separators=(",", ":"), sort_keys=True), flush=True)
    else:
        results = list(map(json.loads, args.results.read_text().splitlines()))
        for result, item in zip(results, trials, strict=True):
            verify(result, item)
        report(results)
