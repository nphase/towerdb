# SPDX-License-Identifier: BUSL-1.1
"""Locate four-owner write bursts and check a placement hypothesis against the original SSD capture."""
import argparse
from bisect import bisect_left, bisect_right
import json
from pathlib import Path

from durable_report import check
import pcie_staging as incident
import write_order as probe

SOURCE = incident.SOURCE.with_name("gce-write-order.jsonl")
GAPS = (5, 10, 20, 40)
MIXED = (1, 2, 7, 10, 15, 16)


def due(owner, seq, interval=probe.PERIOD):
    return seq*interval + owner*interval//4


def delay(write, interval=probe.PERIOD):
    _, end, owner, seq, _ = write
    return end-due(owner, seq, interval)


def groups(writes, gap):
    """Join overlapping intervals or those separated by at most gap ns on the same host."""
    batch, end = [], 0
    for cmd in writes:
        if batch and cmd[0] > end + gap:
            yield batch
            batch = []
        end = max(end, cmd[1])
        batch.append(cmd)
    if batch:
        yield batch


def bursts(writes, completions, gap, interval=probe.PERIOD):
    for batch in groups(writes, gap*1_000_000):
        if len(batch) < 16:
            continue
        counts = [0]*4
        for cmd in batch:
            counts[cmd[2]] += 1
        if not min(counts):
            continue
        a = batch[0][0]
        # All wide writes are one page, strictly serial per owner. The next
        # address is given by the number completed at the first late submission.
        pages = [bisect_right(ends, a) for ends in completions]
        yield [batch[0], max(batch, key=lambda cmd: delay(cmd, interval)), max(c[1] for c in batch), counts, pages]


def totals(samples):
    close = exact = large = both = 0
    for _, peak, _, _, pages in samples:
        near = bool(pages) and all(min(p % 256, -p % 256) <= 4 for p in pages)
        late = delay(peak) >= probe.ORIGINAL
        close += near
        exact += near and all(p % 256 == 2 for p in pages)
        large += late
        both += near and late
    return [len(samples), close, exact, large, both]


def collect(root, source):
    trial, first, second = (source[k] for k in ("trial", "first", "second"))
    raw = (root/f"probe-{trial:02}.bin").read_bytes()
    check(probe.analyze(raw, trial) == {k: v for k, v in source.items() if k != "verified_pages"},
          "different write trace")
    stage = 0 if first == 8192 else 2 if second == 8192 else None
    completions = [[] for _ in range(4)] if stage is not None else []
    writes = []
    start = source["start"]
    stream = probe.COMMAND.iter_unpack(memoryview(raw)[probe.HEADER.size:])
    for index, (address, a, b, _, _) in enumerate(stream):
        if address == probe.FLUSH:
            continue
        owner, seq = divmod(index//4, probe.PAIRS)
        if index % 4 == stage:
            completions[owner].append(b-start)
        if b-a >= probe.BUDGET:
            writes.append([a-start, b-start, owner, seq, index % 4])
    writes.sort()
    saved = dict(trial=trial, sha256=source["sha256"], sensitivity={})
    for gap in GAPS:
        samples = list(bursts(writes, completions, gap))
        saved["sensitivity"][str(gap)] = totals(samples)
        if gap == 20:
            saved["bursts"] = samples
    return saved


def verify(row, source):
    check(row["trial"] == source["trial"] and row["sha256"] == source["sha256"], "wrong probe")
    check(set(row["sensitivity"]) == set(map(str, GAPS)), "missing gap")
    stages = source["stages"]
    available = sum(stages[s]["late"] for s in ("first", "second"))
    for n, close, exact, large, both in row["sensitivity"].values():
        check(available >= 16*n and 0 <= exact <= close <= n and 0 <= both <= min(close, large)
              and 0 <= large <= n and close + large - both <= n, "bad sensitivity")
    prev, count = -20_000_001, 0
    wide = 0 if source["first"] == 8192 else 2 if source["second"] == 8192 else None
    prior = [0]*4
    for first, peak, end, counts, pages in row["bursts"]:
        check(first[0] > prev+20_000_000 and end <= source["end"]-source["start"] and
              len(counts) == 4 and min(counts) > 0 and sum(counts) >= 16, "invalid group")
        for a, b, o, s, k in (first, peak):
            check(0 <= o < 4 and 0 <= s < probe.PAIRS and k in (0, 2) and
                  due(o, s) <= a and first[0] <= a < b <= end and
                  probe.BUDGET <= b-a <= stages[probe.STAGES[k]]["maximum"], "invalid write")
        check(delay(first) <= delay(peak) <= source["pair"]["maximum"], "invalid write peak")
        check(len(pages) == (0 if wide is None else 4), "missing wide progress")
        if pages:
            check(pages[first[2]] == first[3]+(first[4] > wide), "wrong local page")
            for o, p in enumerate(pages):
                check(prior[o] <= p <= probe.PAIRS and (not p or due(o, p-1) < first[0]),
                      "impossible completion count")
            prior = pages
        prev, count = end, count + sum(counts)
    check(count <= available and totals(row["bursts"]) == row["sensitivity"]["20"],
          "inconsistent onsets")


def prefixes(sequences, edges):
    """For each completed SET, required lengths of the completed prefix on every owner."""
    required = {}
    for o, seq in enumerate(sequences):
        for n, slot in enumerate(seq, 1):
            required[slot] = [0]*len(sequences)
            required[slot][o] = n
    for i, j in edges:  # edges are in topological order
        required[j] = list(map(max, required[i], required[j]))
    return required


def candidates(seq, pages, radius, required, earliest, latest, begin, end, period=256):
    # The frontier is the next page after the last completed append.
    # Require records starting before the lower edge. Exclude every
    # record whose final page reaches or passes the upper edge.
    starts = [pages[i][0] for i in seq]
    ends = [pages[i][1] for i in seq]
    check(starts == sorted(starts) and ends == sorted(ends), "non-monotone placement")
    for boundary in range(0, ends[-1]+radius+period+1, period):
        needed = bisect_left(starts, boundary-radius)
        limit = bisect_left(ends, boundary+radius)
        if needed > limit:
            continue
        lo = max(begin, earliest[seq[needed-1]]) if needed else begin
        hi = min(end, latest[seq[limit]]) if limit < len(seq) else end
        if lo <= hi:
            prefix = required[seq[needed-1]] if needed else [0]*len(required[seq[0]])
            yield lo, hi, prefix, limit, boundary


def simultaneous(options):
    """Intersect intervals and discard combinations violating a connection or owner prefix."""
    def extend(chosen, lo, hi):
        if len(chosen) == len(options):
            yield lo, hi, tuple(x[4] for x in chosen)
            return
        i = len(chosen)
        for candidate in options[i]:
            a, b, deps, limit, _ = candidate
            left, right = max(lo, a), min(hi, b)
            if left <= right and all(deps[j] <= other[3] and other[2][i] <= limit
                                     for j, other in enumerate(chosen)):
                yield from extend(chosen+[candidate], left, right)
    return list(extend([], 0, 2**64-1))


def placement():
    row = json.loads(incident.SOURCE.read_text())
    data = json.loads(incident.SOURCE.with_name("gce-pcie-staging.json").read_text())
    _, sequences = incident.validate(row, data)
    slots = sorted(s for seq in sequences for s in seq)
    edges = incident.precedence(slots, sequences)
    required = prefixes(sequences, edges)
    # No mapping between client and server clocks. A SET has committed by
    # the reply to its next GET on the same connection.
    check(all(not incident.is_set(s+20) for s in slots), "different arrival order")
    earliest = {s: s*incident.NS for s in slots}
    latest = {s: (s+20)*incident.NS+row["windows"][(s+20)//incident.RATE]["max_ns"] for s in slots}
    incident.propagate(earliest, edges)
    for i, j in reversed(edges):
        latest[i] = min(latest[i], latest[j])
    check(all(earliest[i] <= latest[i] for i in slots), "impossible completion interval")
    # Stay strictly between the first and last observed append on every owner.
    begin = max(latest[seq[0]] for seq in sequences)+1
    end = min(earliest[seq[-1]] for seq in sequences)-1
    check(begin < end, "no common interval")
    pages = {}
    for s, pos, deadline, _ in data["records"]:
        if incident.BEGIN <= s < incident.END:
            offset = pos % incident.SLICE
            last = offset + len(incident.original(s, deadline)) + 4 - 1
            pages[s] = (offset//incident.PAGE, last//incident.PAGE)
    span = incident.SLICE//incident.PAGE
    check(span % 256 == 0, "owner alignment")
    for seq in sequences:
        wraps = [j for j in range(1, len(seq)) if pages[seq[j]][0] < pages[seq[j-1]][0]]
        check(len(wraps) <= 1, "multiple wraps")
        if wraps:
            for s in seq[wraps[0]:]:
                pages[s] = tuple(p+span for p in pages[s])
    results = {}
    for radius in (0, 2, 4, 8, 16, 32):
        options = [list(candidates(seq, pages, radius, required, earliest, latest, begin, end))
                   for seq in sequences]
        results[radius] = sorted(simultaneous(options))
    return begin, end, results


def report(rows):
    for row in rows:
        print(row["trial"], *totals(row["bursts"]))
    for gap in GAPS:
        samples = [r["sensitivity"][str(gap)] for r in rows if r["trial"] in MIXED]
        print("gap_ms", gap, *map(sum, zip(*samples)))
    for row in rows:
        if row["trial"] not in MIXED:
            continue
        for first, peak, end, counts, pages in row["bursts"]:
            if delay(peak) >= probe.ORIGINAL:
                print("long", row["trial"], first[0], end-first[0], sum(counts),
                      [p % 256 for p in pages], delay(peak), peak[1]-peak[0])
    begin, end, windows = placement()
    print("original_ns", begin, end)
    for radius, matches in windows.items():
        print("radius", radius, len(matches), "candidates", matches)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    refs = [json.loads(line) for line in SOURCE.read_text().splitlines()]
    probe.verify(refs)
    rows = ([collect(args.collect, r) for r in refs] if args.collect else
            [json.loads(line) for line in args.results.read_text().splitlines()])
    for row, ref in zip(rows, refs, strict=True):
        verify(row, ref)
    if args.collect:
        for row in rows:
            print(json.dumps(row, separators=(",", ":")))
    else:
        report(rows)
