# SPDX-License-Identifier: BUSL-1.1
"""Reconstruct the slowest scheduled GET, including prior verified exchanges on its connection."""
import argparse
from collections import deque
from hashlib import sha256
import json
from pathlib import Path

from cache_paths import path as read_path, tagged
from cycle_ledger import layout, key_id
from durable_report import check
from owner_watch import snapshot
from pcie_trace import REQUEST, STAGES, durations
from pulse_report import THRESHOLD, intersect

# Lower edge of the 47.25 ms histogram bin in the original failed SSD trial.
FLOOR = 47_185_920
PERIOD = 62_500


def chain(client):
    """Retain the commands whose completions come after each new due time."""
    pending = [deque() for _ in range(20)]
    worst = cutoff = dominated = 0
    lanes = set()
    witness = []
    peaks = [(0, 0, 0, 0)]*60
    lines = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    for slot, parts in zip(range(960000), lines, strict=True):
        _, lane, seq, op, due, sent, end = parts
        idx = slot % 20
        previous = pending[idx]
        write = (idx + slot//20) % 20 in (0, 7, 14)
        at, a, b = map(int, (due, sent, end))
        check((int(lane), int(seq), op, at) == (idx+1, slot//20, b"SET" if write else b"GET", slot*PERIOD)
              and at <= a < b and (not previous or previous[-1][2] <= a), "incorrect client order")
        # Match PollWindow::add, including the earliest slot on an exact tie.
        if not write and b-a > peaks[slot//16000][1]:
            _, sent_before, done_before = previous[-1] if previous else (0, 0, 0)
            peaks[slot//16000] = slot, b-a, done_before-sent_before, a-sent_before
        while previous and previous[0][2] <= at:
            previous.popleft()
        if not write and b-at >= FLOOR:
            cutoff += 1
            lanes.add(idx)
            dominated += bool(previous and 5*(previous[-1][2]-at) >= 4*(b-at))
        previous.append((slot, a, b))
        if not write and b-at > worst:
            worst = b-at
            witness = list(previous)
    return witness, dict(reads=cutoff, lanes=len(lanes), dominated=dominated), peaks


def shared(records, duration):
    """Intersect long owner phases on the server clock. Ignore I/O lifetimes."""
    match = [(0, duration)]
    for record in records:
        match = intersect(match, [(a, b) for _, a, b, _ in record["phases"]])
    return match


def analyze(folder, item):
    row, trace = item["row"], item["trace"]
    root = folder / row["case"]
    raw = (root/"requests.bin").read_bytes()
    client = (root/"client").read_bytes()
    check(len(raw) == 960000*REQUEST.size and sha256(raw).hexdigest() == trace["trace_sha256"] and
          sha256(client).hexdigest() == trace["client_sha256"], "wrong request recording")
    sequence, counts, peaks = chain(client)
    selected = {i for i, _, _ in sequence} | {k for i, *_ in peaks for k in (i, i-20) if k >= 0}
    requests = {}
    start, stop = 1 << 64, 0
    for x in REQUEST.iter_unpack(raw):
        start, stop = min(start, x[5]), max(stop, x[12])
        slot = 20*x[1] + x[0]-1
        if slot in selected:
            check(1 <= x[0] <= 20 and slot not in requests, "duplicate exchange")
            requests[slot] = x
    check(selected == set(requests), "missing exchange")
    with (root/"observers.bin").open("rb") as f:
        check(sha256(f.read()).hexdigest() == item["observer_sha256"], "wrong owner recording")
        records = snapshot(f.fileno(), 4, start, stop-start, timing=True)
    common = shared(records, stop-start)
    maxima, references = [], []
    for slot, rtt, prev_rtt, spacing in peaks:
        x = requests[slot]
        if slot >= 20:
            prev = requests[slot-20]
            check(prev[3] == x[3] and 0 < prev[5] <= prev[11] <= x[5], "peak predecessor order")
            references.append([prev_rtt, spacing, x[5]-prev[5], x[12]-prev[11]])
        else:
            references.append(None)
        if tagged(row):
            read_path(x[2], x[7])
            x = (*x[:2], 1, *x[3:])
        check(x[2] == 1, "wrong window operation")
        maxima.append([slot, rtt, sum(durations(x)), row["windows"][slot//16000]["max_rtt_gap_ns"]])
    at = sequence[-1][0]*PERIOD
    entries = []
    for slot, sent, end in sequence:
        x = requests[slot]
        if x[2] == 2:
            op = "SET"
        elif tagged(row):
            op = read_path(x[2], x[7])
            x = (*x[:2], 1, *x[3:])
        else:
            op = "storage" if x[7] else "inline"
        overlap = sum(max(0, min(b, x[12]-start) - max(a, x[5]-start)) for a, b in common)
        entries.append(dict(slot=slot, op=op, sent=sent-at, end=end-at, origin=x[3], owner=x[4],
                            spans=durations(x), common_ns=overlap))
    result = dict(case=row["case"], cache_trial=row.get("cache_trial"), trace_sha256=trace["trace_sha256"],
                  client_sha256=trace["client_sha256"], observer_sha256=item["observer_sha256"],
                  above=counts, maxima=maxima, references=references,
                  shared_ns=[b-a for a, b in common], chain=entries)
    if "cache_trial" in row and row["info"]["cache_mib"] == 512:
        result["peers"] = peer_progress(result, client, raw, requests)
    verify(result, item)
    return result


def breakdown(entries):
    """Charge only the portions of prior exchanges after the victim became due."""
    totals = dict(SET=0, storage=0, inline=0, cached=0, unplanned=0, gaps=0)
    prior = 0
    for e in entries[:-1]:
        a, b = max(0, e["sent"]), e["end"]
        check(prior <= a < b, "negative or overlapping charge")
        totals["gaps"] += a-prior
        totals[e["op"]] += b-a
        prior = b
    last = entries[-1]
    totals["dispatch"] = last["sent"]-prior
    totals["rtt"] = last["end"]-last["sent"]
    check(min(totals.values()) >= 0 and sum(totals.values()) == last["end"], "unbalanced request")
    return totals


def verify(result, item):
    row, trace = item["row"], item["trace"]
    check(row["plan"]["keys"] == 58000 and row["plan"]["clients"] == 20 and
          row["plan"]["rate"] == 16000 and row["LOAD"]["completed"] == 960000 and
          row["CAPACITY"]["refused"] == 0 and row["checked"] == 58000, "wrong workload")
    check(result["case"] == row["case"] and result["cache_trial"] == row.get("cache_trial")
          and result["observer_sha256"] == item["observer_sha256"] and
          all(result[k] == trace[k] for k in ("trace_sha256", "client_sha256")), "wrong trial")
    check(len(result["references"]) == len(result["maxima"]) == len(row["windows"]) == 60, "missing window")
    for j, ((slot, rtt, server, gap), w) in enumerate(zip(result["maxima"], row["windows"], strict=True)):
        check(slot//16000 == j and (slot%20 + slot//20) % 20 not in (0, 7, 14) and
              0 < server and rtt == w["max_rtt_ns"] and 0 < gap == w["max_rtt_gap_ns"] <= rtt,
              "incorrect window timing")
        if slot < 20:
            check(result["references"][j] is None, "unexpected reference for first request")
            continue
        prev_rtt, spacing, admissions, since_ready = result["references"][j]
        check(slot >= 20 and 0 < prev_rtt <= spacing and since_ready >= server and
              admissions >= since_ready-server, "incorrect reference timing")
    verify_peers(result, item)
    entries = result["chain"]
    check(entries and entries[-1]["op"] != "SET" and entries[-1]["end"] == row["GET"]["max_ns"],
          "wrong maximum")
    shared_ns = result["shared_ns"]
    check(all(THRESHOLD <= n <= row["elapsed_ns"] for n in shared_ns), "invalid common interval")
    counts = result["above"]
    check(0 <= counts["dominated"] <= counts["reads"] <= row["GET"]["samples"] and
          0 <= counts["lanes"] <= min(20, counts["reads"]) and
          bool(counts["lanes"]) == bool(counts["reads"]) == (entries[-1]["end"] >= FLOOR),
          "threshold counts")
    mapping = layout(58000)
    first, last = entries[0]["slot"], entries[-1]["slot"]
    check(0 <= first <= last < 960000 and last-first == 20*(len(entries)-1), "chain length")
    for j, e in enumerate(entries):
        slot = first+20*j
        write = (slot%20 + slot//20) % 20 in (0, 7, 14)
        kinds = ("cached", "storage", "unplanned") if tagged(row) else ("inline", "storage")
        check(e["slot"] == slot and (e["op"] == "SET" if write else e["op"] in kinds) and
              e["origin"] == entries[0]["origin"] < 4 and e["origin"] >= 0 and
              e["owner"] == mapping[key_id(slot, 58000)], "incorrect chain route")
        spans = e["spans"]
        check(len(spans) == len(STAGES) and min(spans) >= 0 and
              (e["op"] in ("storage", "SET") or not spans[5]) and
              0 <= e["common_ns"] <= min(sum(shared_ns), sum(spans)) and
              (slot-last)*PERIOD <= e["sent"] < e["end"] and
              0 < e["end"]-(slot-last)*PERIOD <= row["SET" if write else "GET"]["max_ns"],
              "incorrect chain timing")
    slot, rtt, server, _ = result["maxima"][last//16000]
    check(entries[-1]["end"]-entries[-1]["sent"] <= rtt and (slot != last or
          (entries[-1]["end"]-entries[-1]["sent"] == rtt and sum(entries[-1]["spans"]) == server)),
          "inconsistent round trip")
    totals = breakdown(entries)
    check(totals["SET"] <= trace["behind"]["SET"] and totals["gaps"] <= trace["gaps"] and
          sum(totals[k] for k in ("inline", "cached", "storage", "unplanned")) <= trace["behind"]["GET"],
          "chain exceeds aggregate waits")


def outside_bounds(peak, reference, tolerance):
    """Lower bounds in client ns, with a stated error allowance on server durations.

    Client A is the last verified exchange before B on one connection.
    A was admitted after its client started sending it. A's result was
    ready before the client finished reading it. Neither claim requires
    send() to have returned on the server before client completion.
    """
    _, rtt, server, _ = peak
    prev_rtt, spacing, admissions, since_ready = reference
    check(type(tolerance) is int and 0 <= tolerance < 100 and
          0 < prev_rtt <= spacing and since_ready >= server > 0 and
          admissions >= since_ready-server, "invalid reference or clock allowance")
    low = lambda n: n*(100-tolerance)//100
    high = lambda n: (n*(100+tolerance)+99)//100
    # Compare elapsed times, with each difference taken on one host.
    before = max(0, low(admissions) - spacing)
    after = max(0, spacing+rtt-prev_rtt - high(since_ready))
    prev_service = admissions + server - since_ready
    check(low(prev_service) <= prev_rtt and before+after <= rtt,
          "inconsistent elapsed times for the requested allowance")
    return before, after


def peer_windows(result):
    """Client interval guaranteed to precede admission or follow send, at 5%."""
    for peak, ref in zip(result["maxima"], result["references"], strict=True):
        if peak[1] < 1_000_000 or ref is None:
            continue
        before, after = outside_bounds(peak, ref, 5)
        if max(before, after)*2 > peak[1]:
            yield peak[0], "before" if before > after else "after", max(before, after)


def peer_progress(result, client, raw, selected):
    """Count work from other lanes strictly inside each endpoint's own interval."""
    from array import array
    from bisect import bisect_left, bisect_right
    starts = [array("Q") for _ in range(20)]
    stops = [array("Q") for _ in range(20)]
    for line in client.splitlines():
        if line.startswith(b"CLIENT "):
            _, lane, _, _, _, sent, end = line.split()
            starts[int(lane)-1].append(int(sent))
            stops[int(lane)-1].append(int(end))
    # Client order was checked in chain(). Server rows are in reservation
    # order, so sort admission and send timestamps before counting events.
    admissions = sorted(x[5] for x in REQUEST.iter_unpack(raw))
    sends = sorted(x[12] for x in REQUEST.iter_unpack(raw))
    observations = []
    for slot, direction, length in peer_windows(result):
        lane, seq = slot%20, slot//20
        server = selected[slot]
        # A lower bound in client ns needs a second conversion to bound
        # a *server* duration. Anchor both intervals on the side in question.
        span = length*100//105
        if direction == "before":
            lo = starts[lane][seq]
            hi = lo + length
            x, y = server[5]-span, server[5]
        else:
            hi = stops[lane][seq]
            lo = hi - length
            x, y = server[12], server[12]+span
        issued = finished = complete = 0
        for other in range(20):
            if other == lane:
                continue
            a, b = starts[other], stops[other]
            first = bisect_right(a, lo)
            issued += bisect_left(a, hi)-first
            finished += bisect_left(b, hi)-bisect_right(b, lo)
            complete += first < len(b) and b[first] < hi
        observations.append(dict(slot=slot, direction=direction, length=length, issued=issued,
            finished=finished, complete=complete, admissions=bisect_left(admissions, y)-bisect_right(admissions, x),
            sends=bisect_left(sends, y)-bisect_right(sends, x)))
    return observations


def verify_peers(result, item):
    active = "cache_trial" in item["row"] and item["row"]["info"]["cache_mib"] == 512
    check(("peers" in result) == active, "unexpected peer fixture")
    if not active:
        return
    for sample, (slot, direction, length) in zip(result["peers"], peer_windows(result), strict=True):
        check((sample["slot"], sample["direction"], sample["length"]) == (slot, direction, length)
              and 0 <= sample["complete"] <= min(19, sample["finished"], sample["issued"]) and
              0 <= min(sample["admissions"], sample["sends"]), "peer interval counters")


def allocation(results, tolerance):
    counts = [0, 0, 0]
    for result in results:
        for peak, ref in zip(result["maxima"], result["references"], strict=True):
            rtt = peak[1]
            if rtt < 1_000_000:
                continue
            if ref is None:
                counts[2] += 1
                continue
            before, after = outside_bounds(peak, ref, tolerance)
            counts[0 if 2*before > rtt else 1 if 2*after > rtt else 2] += 1
    return counts


def report(results, items):
    print("| Run | Longest GET ms | Earlier requests | GETs ms | SETs ms | Gaps ms | Dispatch ms | "
          "RTT ms | Longest shared interval ms | GETs ≥47.186 ms |")
    print("|---|" + "---:|"*9)
    for result, item in zip(results, items, strict=True):
        verify(result, item)
        entries = result["chain"]
        times = breakdown(entries)
        reads = sum(times[k] for k in ("inline", "cached", "unplanned", "storage"))
        values = (reads, times["SET"], times["gaps"], times["dispatch"], times["rtt"],
                  max(result["shared_ns"], default=0))
        name = f'local {result["cache_trial"]}' if item["row"].get("fixture") else item["run"]
        print(f'| {name} | {entries[-1]["end"]/1e6:.3f} | {len(entries)-1} | ' +
              ' | '.join(f'{v/1e6:.3f}' for v in values) + f' | {result["above"]["reads"]} |')

    if all(not item["row"].get("fixture") for item in items):
        print()
        print("| Cache MiB | Allowance | Peaks ≥1 ms | Majority before admission | "
              "Majority after send | Neither established |")
        print("|---:|---:|---:|---:|---:|---:|")
        for size in sorted({i["row"]["info"]["cache_mib"] for i in items}):
            group = [r for r, i in zip(results, items, strict=True) if i["row"]["info"]["cache_mib"] == size]
            for allowance in (1, 5, 10):
                a, b, c = allocation(group, allowance)
                print(f"| {size} | {allowance}% | {a+b+c} | {a} | {b} | {c} |")


def read(file):
    return [json.loads(line) for line in file.read_text().splitlines()]


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("inputs", nargs="+", type=Path)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, help="directory containing the recorded cases")
    source.add_argument("--report", type=Path, help="saved chains")
    args = cli.parse_args()
    traced = [i for f in args.inputs for i in read(f) if "trace" in i]
    check(traced, "no traced trials")
    if args.collect:
        for i in traced:
            print(json.dumps(analyze(args.collect, i), separators=(",", ":")), flush=True)
    else:
        report(read(args.report), traced)
