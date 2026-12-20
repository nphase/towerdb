# SPDX-License-Identifier: BUSL-1.1
"""Use adjacent GETs on either side of dated SETs to detect repeated slowdowns."""
import argparse
import json
from pathlib import Path

from durable_report import check
import pcie_progress as progress
import pcie_progress_replay as replay
import pcie_staging as p

LANES = 20
CONTRASTS = ((1, 0), (1, 2), (3, 2))
STRIDE = 1600  # 100 ms of arrivals
STEP = 320     # PX writes are scheduled every 20 ms on three connections
FIRST = 57580 * 16


def swings(start, marks, error):
    """For each high GET minus its adjacent low, lower-bound both wait and latency."""
    check(0 <= error < 100 and start >= LANES, "invalid clock or position")
    put = [start + STRIDE*i for i in range(4)]
    get = [i + (LANES if j%2 else -LANES) for j, i in enumerate(put)]
    check(all(s in marks and p.is_set(s) and p.expires(s+1) for s in put)
          and all(not p.is_set(s) for s in get), "invalid marker sequence")
    check(all(marks[a] <= marks[b] for a, b in zip(put, put[1:])), "clock reversal")
    # Low: the GET before this SET already has a verified reply by staging.
    # High: the GET after this SET cannot be sent before staging.
    # High wait minus low elapsed bounds both differences from below.
    limits = tuple(p.difference(marks[put[h]], marks[put[l]], error) - (get[h]-get[l])*p.NS
                   for h, l in CONTRASTS)
    return get, limits


def group(marks, begin, error):
    slots = sorted(s for s in marks if begin <= s < begin + STRIDE)
    check(len(slots) == len({s % LANES for s in slots}) == 15, "missing or repeated connection")
    return {s % LANES: (s, *swings(s, marks, error)) for s in slots}


def tally(rows):
    weakest = [min(values) for _, _, values in rows.values()]
    return tuple(sum(v >= limit for v in weakest) for limit in (1, 5_000_000, 10_000_000, 20_000_000))


def original(row, data):
    progress.windows(row)
    marks, _ = p.validate(row, data)
    check(row["plan"]["poll_workers"] == 2 and
          set(marks) == {s for s in range(p.BEGIN, p.END) if p.is_set(s) and p.expires(s+1)},
          "wrong timed write schedule")
    return marks


def compare(begin, end, samples, client):
    """Compare every available quadruple in a two-second slice with client verifications."""
    marks = {i: wall for i, (_, _, wall) in samples.items()}
    minima = []
    observed = predicted = 0
    check(end-begin == 2*p.RATE and begin % p.RATE == 0 and len(marks) == 300, "bad slice")
    for start in sorted(marks):
        if start-2*LANES < begin or start+3*STRIDE+LANES >= end:
            continue
        get, limits = swings(start, marks, 5)
        wait = [max(0, client[i-LANES][1]-i*p.NS) for i in get]
        elapsed = [client[i][1]-i*p.NS for i in get]
        check(all(0 <= a <= b for a, b in zip(wait, elapsed)), "invalid client times")
        actual = []
        for (h, l), bound in zip(CONTRASTS, limits, strict=True):
            delta = wait[h] - elapsed[l]
            minima.append(delta-bound)
            actual.append(delta)
        predicted += min(limits) >= 20_000_000
        observed += min(actual) >= 20_000_000
    check(minima and min(minima) >= 0, "clock assumption or GET bound failed")
    return dict(triples=len(minima)//3, slack_ns=min(minima), predicted=predicted, observed=observed)


def collect(directory):
    for folder, r in replay.inputs():
        slot, begin, end, selected, exchanges = replay.measurements(directory/folder/r["case"], r)
        yield dict(case=r["case"], client=r["sha256"]["client"], server=r["sha256"]["expiry.bin"],
                   slot=slot, begin=begin, **compare(begin, end, selected, exchanges))


def verify(rows):
    prior = list(map(json.loads, (p.SOURCE.parent/"docker-pcie-progress.jsonl").read_text().splitlines()))
    check(len(prior) == len(rows) == 12, "incomplete controls")
    for item, ref in zip(rows, prior):
        check(all(item[k] == ref[k] for k in ("case", "server", "client", "slot"))
              and item["begin"] == max(0, min(58, (item["slot"]+p.RATE//2)//p.RATE-1))*p.RATE,
              "different control or selection")
        check(item["triples"] == 252 and 0 <= item["predicted"] <= item["observed"] <= item["triples"]
              and 0 <= item["slack_ns"], "bad GET comparison")


def report(marks):
    rows = group(marks, FIRST, 5)
    yield "| Connection | First SET slot | Marker gaps ms | First rise ms | Drop ms | Second rise ms |"
    yield "|---:|---:|---|---:|---:|---:|"
    for lane, (s, _, limits) in sorted(rows.items()):
        times = [marks[s+j*STRIDE] for j in range(4)]
        gaps = " / ".join(str(b-a) for a, b in zip(times, times[1:]))
        values = " | ".join(f"{n/1e6:.3f}" for n in limits)
        yield f"| {lane} | {s:,} | {gaps} | {values} |"
    yield ""
    yield "| Clock allowance | All three positive | ≥5 ms | ≥10 ms | ≥20 ms |"
    yield "|---:|---:|---:|---:|---:|"
    for error in (0, 1, 5, 10, 15, 20):
        counts = " | ".join(map(str, tally(group(marks, FIRST, error))))
        yield f"| {error}% | {counts} |"
    yield ""
    yield "| Start s | All three positive | ≥5 ms | ≥10 ms | ≥20 ms |"
    yield "|---:|---:|---:|---:|---:|"
    for start in range(p.BEGIN+STEP, p.END-4*STRIDE+1, STEP):
        counts = tally(group(marks, start, 5))
        if counts[0]:
            yield f"| {start/p.RATE:.3f} | " + " | ".join(map(str, counts)) + " |"


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--collect", type=Path)
    args = cli.parse_args()
    if args.collect:
        for entry in collect(args.collect):
            print(json.dumps(entry, separators=(",", ":")), flush=True)
    else:
        marks = original(json.loads(p.SOURCE.read_text()),
                         json.loads(p.SOURCE.with_name("gce-pcie-staging.json").read_text()))
        print("\n".join(report(marks)))
        controls = list(map(json.loads, p.SOURCE.with_name("docker-pcie-waves.jsonl").read_text().splitlines()))
        verify(controls)
        print("\nControls", {k: sum(r[k] for r in controls) for k in ("triples", "predicted", "observed")},
              "minimum slack ns", min(r["slack_ns"] for r in controls))
