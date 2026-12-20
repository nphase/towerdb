# SPDX-License-Identifier: BUSL-1.1
"""Check which reads and durable write stages progressed during slow descriptors."""
import argparse
from bisect import bisect_right
from hashlib import sha256
import json
from pathlib import Path

from pcie_progress import gap_limit
from cycle_ledger import key_id, layout
from descriptor_impact import Impact, index, load, sources
from lane_replay import replay
from durable_report import check
from owner_watch import BUDGET, NS
from pcie_commands import components, concurrent
from pcie_trace import REQUEST
from queue_origins import is_write


def groups(item):
    """The same strict four-owner groups with clustered callbacks as pcie_commands."""
    result = []
    for group in components(item["commands"]):
        if len(group) != 4 or len({o for _, _, o in group}) != 4:
            continue
        a, b, _ = zip(*group)
        if max(a) < min(b) and max(a)-min(a) >= BUDGET and max(b)-min(b) < 50000:
            result.append(group)
    check(len(result) == concurrent(item["commands"])["aligned"], "different descriptor population")
    return result


IMPACT = Path(__file__).resolve().parents[1]/"docs/results/gce-descriptor-impact.jsonl"


def queued(path, item, commands, origin, reference):
    """Reuse the original first-overlap rule. Confirm the full replay totals."""
    impact = Impact(commands)

    def discount(x, rtt, spans):
        impact.savings(x, rtt, spans)
        return (0,)

    measured = replay(path.resolve().parent, item, ("observed",), discount, observe=impact.observe)
    check(measured["scenarios"]["observed"] == reference["scenarios"]["observed"]
          and all(reference[k] == v for k, v in impact.summary(origin).items()),
          "queue replay differs from published totals")
    observed = {}
    for (owner, j), lanes in impact.affected.items():
        a, b = commands[owner][0][j][:2]
        observed[a-origin, b-origin, owner] = [len(lanes), sum(r[6] for r in lanes.values()),
                                               sum(r[7] for r in lanes.values())]
    return observed


def group_data(path, item, reference):
    check(path.resolve().name == item["row"]["case"], "incorrect recording")
    commands, origin = index(path, item)
    selected = groups(item)
    queues = queued(path, item, commands, origin, reference)
    starts = [g[0][0] for g in selected]
    # Preserve the event labels from the independently checked callback timeline.
    timing = {(a-origin, b-origin, owner): (kind, gap, ready)
              for owner, (events, _) in enumerate(commands) for a, b, gap, kind, ready in events}
    data, publications = [], {}
    for i, g in enumerate(selected):
        reads, writes = [], []
        details = []
        for j, event in enumerate(g):
            kind, gap, ready = timing[event]
            details.append([kind, gap])
            if ready is not None:
                publications[event[2], ready] = (i, j)
        data.append(dict(details=details, reads=reads, writes=writes,
                         queues=[queues.get(e, [0, 0, 0]) for e in g]))
    raw = (path/"requests.bin").read_bytes()
    check(len(raw) == 960000*REQUEST.size and sha256(raw).hexdigest() == item["trace"]["trace_sha256"],
          "wrong request recording")
    issued = [0]*4
    for x in REQUEST.iter_unpack(raw):
        slot = 20*x[1] + x[0]-1
        owner = x[4]
        if x[2] == 2:
            # Grouped SETs share data/flush stamps. The earliest issue is
            # before any submission for this publication. Keep the whole group.
            place = publications.get((owner, x[11]))
            if place is not None:
                i, j = place
                a, b, _ = selected[i][j]
                check(x[7] < x[8] and a <= x[9]-origin <= b <= x[10]-origin,
                      "missing data stage or wrong publication")
                data[i]["writes"].append([j, slot, x[6]-origin, x[8]-origin, x[9]-origin])
        elif x[7]:
            check(x[2] == 1 and x[6] <= x[7] <= x[8] <= x[11], "invalid submitted GET")
            issued[owner] += 1
            lo, hi = x[6]-origin, x[8]-origin
            i = bisect_right(starts, lo)-1
            if i >= 0 and lo > starts[i] and hi < selected[i][0][1]:
                data[i]["reads"].append([slot, owner, lo, hi])
    check(issued == [o["async_gets"] for o in item["row"]["info"]["owners"]], "GET I/O counts")
    for d in data:
        d["reads"].sort()
        d["writes"].sort()
    return dict(case=item["row"]["case"], trace_sha256=item["trace"]["trace_sha256"],
                client_sha256=item["trace"]["client_sha256"],
                observer_sha256=item["observer_sha256"], groups=data)


def measure(g, d):
    first, end, leader = g[0]
    last, stop = g[-1][0], min(b for a, b, o in g)
    brackets = [(a, b) for _, _, a, b in d["reads"]]
    common = [(a, b) for a, b in brackets if last < a and b < stop]
    same = sum(o == leader for _, o, a, b in d["reads"])
    shared = len({o for _, o, a, b in d["reads"] if last < a and b < stop})
    foreground = []
    for j in range(1, 4):
        rows = [r for r in d["writes"] if r[0] == j]
        if rows and first < min(r[2] for r in rows) and max(r[4] for r in rows) < end:
            foreground.append(j)
    middle = sum(4*(a-first) > end-first and 4*(end-b) > end-first for a, b in brackets)
    return dict(first=end-first, common=stop-last, reads=len(brackets), same=same,
                shared=shared, inside=len(common), publishers=len(foreground),
                gap=gap_limit(first, end, brackets), middle=middle,
                frequent=max(pair[1] for pair in d["details"]) < 50000)


def verify(row, item, reference):
    check(row["case"] == item["row"]["case"] and row["observer_sha256"] == item["observer_sha256"]
          and all(row[k] == item["trace"][k] for k in ("trace_sha256", "client_sha256")),
          "different recording")
    expected = groups(item)
    check(len(expected) == len(row["groups"]), "missing aligned group")
    owners = layout(58000)
    slots = set()
    counts = [0]*21
    kinds = dict(previous=0, cleaning=0, expiry=0)
    wait = saved = 0

    def request(slot, owner, write):
        check(type(slot) is int and 0 <= slot < 960000 and slot not in slots and
              is_write(slot) == write and owner == owners[key_id(slot, 58000)], "wrong slot or owner")
        slots.add(slot)

    for g, d in zip(expected, row["groups"], strict=True):
        check(d["reads"] == sorted(d["reads"]) and d["writes"] == sorted(d["writes"]),
              "out of order request evidence")
        check(g[0][0] < g[1][0] and len(d["details"]) == len(d["queues"]) == 4,
              "ambiguous first descriptor")
        for slot, owner, a, b in d["reads"]:
            request(slot, owner, False)
            check(g[0][0] < a <= b < g[0][1], "GET outside first descriptor")
        seen = {}
        for j, slot, issue, data, flush in d["writes"]:
            check(0 <= j < 4, "invalid publication")
            a, b, owner = g[j]
            request(slot, owner, True)
            # Data completion precedes the descriptor's submission. The
            # first flush stamp is made just after that submission.
            check(issue <= data <= a <= flush <= b and seen.setdefault(j, (data, flush)) == (data, flush),
                  "invalid SET publication times")
        for j, ((a, b, _), (role, gap), (n, ns, cut)) in enumerate(
                zip(g, d["details"], d["queues"], strict=True)):
            check(role in kinds and 0 < gap <= b-a and (role == "previous") == (j in seen),
                  "wrong descriptor type or gap")
            kinds[role] += 1
            check(0 <= n <= 20 and 0 <= cut <= ns and bool(n) == bool(ns) == bool(cut),
                  "invalid queue contribution")
            counts[n] += 1
            wait += ns
            saved += cut
    for role, count in kinds.items():
        field = "foreground" if role == "previous" else role
        check(count <= sum(o[field] for o in item["commands"]), "unexpected descriptor classes")
    check(all(n <= all_n for n, all_n in zip(counts, reference["spread"], strict=True))
          and wait <= sum(v for k, v in reference["wait_ns"].items() if k != "other")
          and saved <= sum(reference["saved_ns"].values()), "queue exposure exceeds full recording")


def stats(row, item, reference):
    verify(row, item, reference)
    data = row["groups"]
    events = [measure(g, d) for g, d in zip(groups(item), data, strict=True)]
    queues = [q for d in data for q in d["queues"]]
    return dict(count=len(events), cleaner=sum(d["details"][0][0] == "cleaning" for d in data),
                expiry=sum(d["details"][0][0] == "expiry" for d in data),
                reads=sum(m["reads"] for m in events), same=sum(m["same"] > 0 for m in events),
                middle=sum(m["middle"] > 0 for m in events),
                continuous=sum(2*m["gap"] < m["first"] for m in events),
                frequent=sum(m["frequent"] for m in events),
                overlap=sum(m["inside"] > 0 for m in events), inside=sum(m["inside"] for m in events),
                every=sum(m["shared"] == 4 for m in events),
                write=sum(m["publishers"] > 0 for m in events), all_three=sum(m["publishers"] == 3 for m in events),
                cleaner_first_wait=sum(q[1] for d in data if d["details"][0][0] == "cleaning" for q in d["queues"]),
                cleaner_own_wait=sum(q[1] for d in data for detail, q in zip(d["details"], d["queues"], strict=True)
                                     if detail[0] == "cleaning"),
                queues=sum(q[0] for q in queues), wait=sum(q[1] for q in queues),
                saved=sum(q[2] for q in queues), total=reference["scenarios"]["observed"]["blocked_ns"])


def table(stats):
    yield "| Run | Groups | SET first | Cleaner first | Expiry first | GETs inside first | Same owner | Later SET progressed | GETs inside all four | All owners read |"
    yield "|---:|" + "---:|"*9
    for i, s in enumerate(stats, 5):
        n = s["count"]
        yield (f"| {i} | {n:,} | {n-s['cleaner']-s['expiry']:,} | {s['cleaner']:,} | {s['expiry']:,} | "
               f"{s['reads']:,} | {s['same']:,} | {s['write']:,} | {s['inside']:,} | {s['every']:,} |")
    yield ""
    yield "| Run | Client queues | GET waiting in those queues (s) | All GET waiting (s) | Share | Saved in replay (s) |"
    yield "|---:|---:|---:|---:|---:|---:|"
    for i, s in enumerate(stats, 5):
        if s["count"]:
            yield (f"| {i} | {s['queues']:,} | {s['wait']/1e9:.3f} | {s['total']/1e9:.3f} | "
                   f"{s['wait']/s['total']:.1%} | {s['saved']/1e9:.3f} |")


def compact(row):
    # One line per group keeps changes to individual timing witnesses reviewable.
    head = {k: v for k, v in row.items() if k != "groups"}
    return (json.dumps(head)[:-1] + ', "groups": [\n' +
            ",\n".join(json.dumps(g, separators=(",", ":")) for g in row["groups"]) + "\n]}")


def report(rows):
    return [stats(r, item, baseline) for r, item, baseline in zip(rows, sources(), load(IMPACT), strict=True)]


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, help="directory with trace folders 5 to 14")
    source.add_argument("--results", type=Path)
    opt = cli.parse_args()
    if opt.collect:
        rows = [group_data(opt.collect/str(i), item, ref)
                for i, (item, ref) in enumerate(zip(sources(), load(IMPACT), strict=True), 5)]
        report(rows)
        print("[\n" + ",\n".join(map(compact, rows)) + "\n]")
    else:
        print("\n".join(table(report(json.loads(opt.results.read_text())))))
