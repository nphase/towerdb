# SPDX-License-Identifier: BUSL-1.1
"""Measure how late descriptor callbacks affect other commands on the owner and client."""
import argparse
from bisect import bisect_right
from hashlib import sha256
import json
from pathlib import Path

from dispatch_report import TARGET
from durable_report import check
from lane_replay import METRICS, replay, verify_metrics
from pcie_trace import REQUEST
from owner_watch import NS
from queue_writes import KINDS, callbacks
from ssd_priority import recordings

CASES = ("observed", *KINDS, "queued", "set_all", "first", "frequent", "all")
ZERO = (0,)*len(CASES)


def sources():
    return [item for suite in ("commands", "rotation", "cache") for item in recordings(suite)]


def index(path, item):
    raw = (path/"requests.bin").read_bytes()
    check(sha256(raw).hexdigest() == item["trace"]["trace_sha256"], "wrong server trace")
    first, last = 1 << 64, 0
    groups = [set() for _ in range(4)]
    for x in REQUEST.iter_unpack(raw):
        first, last = min(first, x[5]), max(last, x[12])
        if x[2] == 2:
            groups[x[4]].add(x[9:12])
    origin = (first+NS-1)//NS*NS
    limit = item["trace"]["storage"]["seconds"]*NS
    commands = callbacks(path, item, first, last, groups)
    for (events, _), measured in zip(commands, item["commands"], strict=True):
        check([[a-origin, b-origin] for a, b, *_ in events if 0 <= b-origin < limit] == measured["intervals"],
              "descriptor timeline differs from archived intervals")
    return commands, origin


class Impact:
    def __init__(self, commands):
        self.commands = commands
        for entries, ends in commands:
            check(ends == [x[1] for x in entries] and all(
                b-a >= TARGET and 0 <= gap <= b-a and (i == 0 or a >= ends[i-1])
                and kind in KINDS[1:] and ((kind == "previous") == (group is not None))
                for i, (a, b, gap, kind, group) in enumerate(entries)), "invalid descriptor order")
        self.read_ns = dict.fromkeys(KINDS, 0)
        self.write_ns = dict.fromkeys(KINDS, 0)
        self.wait_ns = dict.fromkeys((*KINDS, "other"), 0)
        self.affected = {}
        self.heads = [None]*20
        self.remaining = [0]*20
        self.saved_ns = dict.fromkeys(KINDS, 0)
        self.first = None

    def savings(self, x, rtt, spans):
        self.first = None
        owner = x[4]
        entries, ends = self.commands[owner]
        enter, issue, ready = x[16] or x[5], x[6], x[11]
        j = bisect_right(ends, enter)
        if j == len(entries) or entries[j][0] >= ready:
            return ZERO
        write = x[2] == 2
        parts = dict.fromkeys(KINDS, 0)
        tight = earliest = 0
        while j < len(entries) and entries[j][0] < ready:
            a, b, gap, kind, group = entries[j]
            # The first flush boundary is stamped just after descriptor
            # submission. Preserve that boundary and the entire final flush.
            if write and group == ready:
                check(a <= x[9] <= b <= x[10], "wrong publication group")
                n = max(0, b-max(a+TARGET, x[9]))
                kind = "own"
            else:
                # The command may have passed 250 us before this request
                # entered the owner. Never include a cross-core transfer.
                n = max(0, min(b, issue)-max(a+TARGET, enter))
            if n:
                if not earliest:
                    earliest = n
                    self.first = (owner, j, kind, n)
                parts[kind] += n
                if gap < 50_000:
                    tight += n
                (self.write_ns if write else self.read_ns)[kind] += n
            j += 1
        total = sum(parts.values())
        queued = total-parts["own"]
        check(queued <= spans[2] and parts["own"] <= spans[7] and total <= rtt,
              "callback outside the matching owner stage")
        return (0, *parts.values(), queued, total if write else 0, earliest, tight, total)

    def observe(self, slot, write, wait):
        # Record the earliest excess interval on the first exchange of
        # each queue. Once a lane catches up it gets a fresh starting point.
        k = slot%20
        if not wait:
            self.heads[k] = (slot, self.first)
            self.remaining[k] = self.first[3] if self.first else 0
            return
        # A shorter first exchange can only recover the smallest
        # backlog since that point. Include intervening SETs as well.
        self.remaining[k] = min(self.remaining[k], wait)
        if not write:
            starter, head = self.heads[k]
            if head:
                owner, j, kind, exposure = head
                lanes = self.affected.setdefault((owner, j), {})
                entry = lanes.setdefault(k, [starter, slot, 0, exposure, kind, 0, 0, 0])
                check(entry[0] == starter, "a callback spans two queues on one connection")
                if wait > entry[2]:
                    entry[1], entry[2], entry[5] = slot, wait, self.remaining[k]
                entry[6] += wait
                entry[7] += self.remaining[k]
                self.wait_ns[kind] += wait
                self.saved_ns[kind] += self.remaining[k]
            else:
                self.wait_ns["other"] += wait

    def summary(self, origin):
        spread = [0]*21
        spread[0] = sum(len(events) for events, _ in self.commands) - len(self.affected)
        for lanes in self.affected.values():
            spread[len(lanes)] += 1
        witness = None
        if self.affected:
            # Favor the largest connection count, then earliest submission.
            owner, j = min(self.affected, key=lambda x: (-len(self.affected[x]),
                           self.commands[x[0]][0][x[1]][0], x))
            a, b, gap, kind, _ = self.commands[owner][0][j]
            lanes = self.affected[owner, j]
            witness = dict(owner=owner, begin=a-origin, end=b-origin, gap=gap, kind=kind,
                           lanes=[lanes[k] for k in sorted(lanes)])
        return dict(read_ns=self.read_ns, write_ns=self.write_ns, wait_ns=self.wait_ns, spread=spread,
                    saved_ns=self.saved_ns, witness=witness)


def analyze(path, item):
    root = path.resolve()
    check(root.name == item["row"]["case"], "wrong trace folder")
    commands, origin = index(root, item)
    impact = Impact(commands)
    result = replay(root.parent, item, CASES, impact.savings, observe=impact.observe)
    result.update(observer_sha256=item["observer_sha256"], **impact.summary(origin))
    return result


def verify(r, item):
    from cycle_ledger import key_id, layout
    from queue_origins import is_write
    verify_metrics(r, item, CASES, ("own", "set_all"))
    check(r["observer_sha256"] == item["observer_sha256"], "wrong command recording")
    s = r["scenarios"]
    base = s["observed"]
    for before, after in (("own", "set_all"), ("set_all", "all"), ("first", "all"),
                          ("frequent", "all"), ("queued", "all"),
                          *((k, "queued") for k in KINDS[1:])):
        check(all(s[before][k] >= s[after][k] for k in METRICS), "non-monotone replay")
    reads, writes, waits, saved = (r[name] for name in ("read_ns", "write_ns", "wait_ns", "saved_ns"))
    for d, names in ((reads, KINDS), (writes, KINDS), (waits, (*KINDS, "other")), (saved, KINDS)):
        check(set(d) == set(names) and all(type(v) is int and v >= 0 for v in d.values()), "invalid split")
    check(reads["own"] == 0 and sum(waits.values()) == base["blocked_ns"]
          and all(saved[k] <= waits[k] for k in KINDS)
          and sum(saved.values()) <= base["blocked_ns"]-s["first"]["blocked_ns"]
          and sum(writes.values()) <= item["row"]["SET_SUM"]["rtt_ns"], "wrong overlap totals")
    for mode in (*KINDS, "queued", "all"):
        ns = reads[mode] if mode in KINDS else sum(reads.values())
        check(base["elapsed_ns"]-base["blocked_ns"]-s[mode]["elapsed_ns"]+s[mode]["blocked_ns"] == ns,
              "GET reduction and service time disagree")
    counts = r["spread"]
    check(len(counts) == 21 and all(type(n) is int and n >= 0 for n in counts)
          and sum(counts) >= sum(c["descriptor"][0] for c in item["commands"]), "wrong callback count")
    width = max((i for i, n in enumerate(counts) if n), default=0)
    w = r["witness"]
    check(bool(width) == bool(w) == bool(sum(saved.values())), "missing overlap example")
    if not width:
        return
    a, b, owner = w["begin"], w["end"], w["owner"]
    check(0 <= owner < 4 and len(w["lanes"]) == width and 0 <= w["gap"] <= b-a
          and b-a > TARGET and w["kind"] in KINDS[1:], "wrong descriptor")
    if 0 <= b < item["trace"]["storage"]["seconds"]*NS:
        check([a, b] in item["commands"][owner]["intervals"], "unmatched archived callback")
    prior = -1
    for start, peak, wait, exposure, kind, cut, amount, avoided in w["lanes"]:
        check(0 <= start < peak < 960000 and prior < start%20 == peak%20 and not is_write(peak)
              and layout(58000)[key_id(start, 58000)] == owner
              and (kind == w["kind"] or (kind == "own" and w["kind"] == "previous" and is_write(start)))
              and 0 < exposure <= b-a-TARGET and 0 < cut <= min(wait, exposure)
              and cut <= avoided <= min(amount, saved[kind]) and wait <= amount <= waits[kind],
              "bad client evidence")
        prior = start%20


def load(path):
    results = list(map(json.loads, path.read_text().splitlines()))
    check(len(results) == 10, "missing virtual SSD recordings")
    for r, item in zip(results, sources(), strict=True):
        verify(r, item)
    return results


def table(rows):
    yield "| Run | Observed | Own | Prior SET | Cleanup | Expiry | Queue | SET only | First | Frequent | All |"
    yield "|---:|" + "---:|"*len(CASES)
    for i, r in enumerate(rows, 5):
        times = [r["scenarios"][k]["p99_ns"]/1000 for k in CASES]
        yield f"| {i} | " + " | ".join(f"{p:,.1f}" for p in times) + " |"
    yield ""
    yield "| Run | Late writes | ≥2 connections | Most connections | GET wait s | First per queue saved s | All saved s | GETs still late |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i, r in enumerate(rows, 5):
        spread = r["spread"]
        width = max((n for n, k in enumerate(spread) if k), default=0)
        base = r["scenarios"]["observed"]["blocked_ns"]
        all_caps = r["scenarios"]["all"]
        yield (f"| {i} | {sum(spread):,} | {sum(spread[2:]):,} | {width} | {base/1e9:.4f} | "
               f"{sum(r['saved_ns'].values())/1e9:.4f} | {(base-all_caps['blocked_ns'])/1e9:.4f} | "
               f"{all_caps['late']:,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, help="numbered trace directories 5 to 14")
    source.add_argument("--results", type=Path)
    opt = cli.parse_args()
    if opt.collect:
        for i, item in enumerate(sources(), 5):
            r = analyze(opt.collect/str(i), item)
            verify(r, item)
            print(json.dumps(r, separators=(",", ":")), flush=True)
    else:
        print("\n".join(table(load(opt.results))))
