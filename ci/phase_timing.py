# SPDX-License-Identifier: BUSL-1.1
"""Compare queues on one Linux VM clock with subsequent four-CPU controls."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
import host_progress as host

NS = 10**9
BASE = 1172916*NS
MS = 10**6
ROOT = Path(__file__).resolve().parents[1]/"docs/results"
LABELS = ("", "-repeat", "-host")


def common(row):
    # Intersect the uninterrupted busy period ending at each owner's
    # slowest completion. A busy owner can wait on storage or CPU.
    a = max((4*c["initial"]+o)*row["interval"]//4 for o, c in enumerate(row["chains"]))
    b = min((4*c["final"]+o)*row["interval"]//4+c["peak"] for o, c in enumerate(row["chains"]))
    return row["start"]+a, row["start"]+b


def overlap(gaps):
    events = sorted((t, delta) for cpu in gaps for a, b in cpu for t, delta in ((a, 1), (b, -1)))
    start = end = last = active = 0
    for at, delta in events:
        if active == 4 and at-last > end-start:
            start, end = last, at
        active += delta
        last = at
    return start, end


def series(root=ROOT):
    return [[json.loads(line) for line in (root/f"docker-write-phase{suffix}.jsonl").read_text().splitlines()]
            for suffix in LABELS]


def check_echo(data, a, b, digest):
    check(len(data["events"]) == 1 and data["worker_sha256"] == digest and
          len(bytes.fromhex(data["sha256"])) == 32, "wrong echo source")
    e = data["events"][0]
    check(0 <= e["first"] <= data["exchanges"]-len(e["samples"]) and
          e["stats"] == host.measure(a, b, e["samples"], e["ticks"]), "wrong echo bounds")
    return e["stats"]


def observe(raw, a, b, digest):
    return host.join_intervals([(a, b)], 0, raw, digest, a, b)


def collect(runs, observed, control, base=BASE):
    raw = (observed/"host.json").read_bytes()
    storage = [observe(raw, *common(r), r["sha256"]) for r in runs[-1] if r["pair"]["p99"] >= NS//10]
    clocks = []
    for i in range(3):
        center = base+(6+i)*60*NS
        d = control/f"clock{i+1}"
        rows = []
        for cpu in (2, 4, 6, 8):
            buf = (d/f"cpu-{cpu}.json").read_bytes()
            r = json.loads(buf)
            r["sha256"] = sha256(buf).hexdigest()
            r["gaps"] = [[a, b] for a, b in r["gaps"] if b-a >= MS]
            rows.append(r)
        item = dict(center=center, rows=rows)
        if (d/"host.json").exists():
            digest = sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()
            item["echo"] = observe((d/"host.json").read_bytes(), center-NS//2, center+NS//2, digest)
        clocks.append(item)
    return dict(base=base, storage=storage, clocks=clocks)


def analyze(runs, details):
    events, windows, queues, clocks = [], [], [], []
    base = details['base']
    check(len(runs) == 3 and all(len(run) == 16 for run in runs), "missing phase series")
    end = 0
    for experiment, run in enumerate(runs):
        for r in run:
            check(end < r["start"] < r["end"], "inconsistent run order")
            end = r["end"]
            for i in range(-1, 6):
                at = base+i*60*NS
                if r["start"] < at+NS//2 and r["end"] > at-NS//2:
                    windows.append((i, experiment+1, r["trial"]))
            if r["pair"]["p99"] < NS//10:
                continue
            a, b = common(r)
            check(a < b, "no common busy interval")
            events.append((experiment+1, r["trial"], a, b))
            if experiment == 2:
                queues.append(check_echo(details["storage"][len(queues)], a, b, r["sha256"]))
    check(len(queues) == len(details["storage"]) and len(details["clocks"]) == 3, "missing controls")
    for i, item in enumerate(details["clocks"]):
        center = item["center"]
        check(center == base+(6+i)*60*NS and ("echo" in item) == (i < 2), "different prediction")
        left, right = center-NS//2, center+NS//2
        rows = item["rows"]
        check([r["cpu"] for r in rows] == [2, 4, 6, 8], "different CPU placement")
        peaks = []
        for r in rows:
            check(center-10*NS <= r["first"] < center-9*NS and
                  center+10*NS <= r["last"] < center+11*NS and
                  len(bytes.fromhex(r["sha256"])) == 32 and r["samples"] >= len(r["gaps"]),
                  "invalid clock coverage")
            prev = r["first"]
            inside = outside = 0
            for a, b in r["gaps"]:
                check(prev <= a <= b-MS and b <= r["last"], "invalid sampled interval")
                prev = b
                if left <= a and b <= right:
                    inside = max(inside, b-a)
                else:
                    outside = max(outside, b-a)
            peaks.append((inside, outside))
        a, b = overlap([r["gaps"] for r in rows])
        stats = None
        if "echo" in item:
            digest = sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()
            stats = check_echo(item["echo"], left, right, digest)
        clocks.append((center, peaks, a, b, stats))
    return windows, events, queues, clocks


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--summaries", type=Path, default=ROOT)
    cli.add_argument("--base", type=int, default=BASE, help="first predicted center in guest ns")
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, nargs=2, metavar=("OBSERVED", "CONTROLS"))
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    runs = series(args.summaries)
    details = collect(runs, *args.collect, args.base) if args.collect else json.loads(args.results.read_text())
    output = analyze(runs, details)
    if args.collect:
        print(json.dumps(details, separators=(",", ":")))
    else:
        for part in output:
            print(part)
