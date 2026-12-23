# SPDX-License-Identifier: BUSL-1.1
"""Reconcile the split client and the local reactor recorder in original arrival order."""
import argparse
from bisect import bisect_right
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import struct

from cycle_ledger import key_id, shard
from durable_report import check
from live_stages import REQUEST, SOCKET, NS, spans
from live_schedule import Versions
from live_cut import prefixes
from stream_check import check_send_policy, fields, verify

LIMIT = 262144


def read(folder, name, size):
    with gzip.open(folder/name, "rb") as f:
        data = f.read(size+1)
    check(len(data) == size, "truncated or extra timing records")
    return data


def receipt(folder):
    """Check the cold scan against the workload and any sealed stopping points."""
    path = folder/"stream.txt"
    lines = path.read_text(encoding="ascii").splitlines()
    plan = fields(lines[0].split())
    check_send_policy(plan)
    count = plan["rate"] * plan["seconds"]
    sockets, owners = plan["clients"], plan["preload_owners"]
    check(plan["live_format"] in (3, 5) and 20 < sockets <= min(500, plan["keys"]) and not sockets % 20 and
          1 <= owners <= 64 and 0 < count <= LIMIT and plan["rate"] % 20 == 0,
          "expected a bounded split workload")
    cut = (folder/"interrupted.json").is_file()
    check(cut != (folder/"verified.json").is_file(), "expected exactly one cold receipt")
    filename = "interrupted.json" if cut else "verified.json"
    trial = json.loads((folder/filename).read_text())
    recovered = trial["recovered"]
    live = recovered["live"]
    check(recovered["checked"] == live["count"] == plan["keys"] and
          live["format"] == plan["live_format"] and live["sockets"] == sockets and live["owners"] == owners and live["commands"] == count and
          live["first"] == plan["live_first"] and live["ttl_ms"] == plan["churn_ms"],
          "cold scan belongs to a different workload")
    if cut:
        body, digest = path.read_bytes().rsplit(b"CUT_SHA256 ", 1)
        check(hashlib.sha256(body).hexdigest() == recovered["witness_sha256"] and
              digest == (recovered["witness_sha256"]+"\n").encode() and lines[-2].startswith("INTERRUPTED_END ") and
              recovered["complete"] is False and live.get("owner_window") == plan.get("owner_window"),
              "invalid interrupted stream")
        fingerprint = fields(lines[-2].split()[1:])
        check(b"".join(fingerprint[f"seed{i}"].to_bytes(8, "little") for i in range(4)).hex() == live["seed_sha256"],
              "different preload journal")
        sockets_at_stop = [fields(s.split()[1:]) for s in lines if s.startswith("INTERRUPTED ")]
        result = prefixes(plan, sockets_at_stop, sum(s.startswith("WINDOW ") for s in lines))
        check(json.loads(json.dumps(result)) == recovered["interrupted"], "recovery prefix mismatch")
        for i, row in enumerate(result["by_owner"]):
            check(row["pending_sets"] == sum(recovered["owner_counts"]["pending_" + k][i]
                                             for k in ("previous", "attempted", "indistinguishable")),
                  "unresolved writes differ from cold scan")
    else:
        stream = verify(path, deadlines=True)
        check(stream.pop("checked") == 0 and all(recovered[k] == v for k, v in stream.items()),
              "stream differs from cold scan")
        sockets_at_stop = None
    return plan, recovered, sockets_at_stop


def schedule(plan):
    """Forward enumeration independent of the client's per-socket seek loop."""
    count = plan["seconds"] * plan["rate"]
    model = Versions(plan["keys"], count)
    issued, seq = [0]*20, [0]*plan["clients"]
    for slot in range(count):
        r, lane = divmod(slot, 20)
        write = (r+lane) % 20 in (0, 7, 14)
        pos = issued[lane] % model.width if write else key_id(slot, plan["keys"]) // 20
        issued[lane] += write
        sock = lane + 20 * (pos % (plan["clients"]//20))
        key = plan["live_first"] + (model.stride*pos + 31337*lane) % model.width * 20 + lane
        owner = shard(key.to_bytes(8, "little"), plan["preload_owners"])
        if plan.get("live_format") == 5:
            owners = plan["preload_owners"]
            sock = lane + 20 * (owner + owners * (pos % (plan["clients"] // (20 * owners))))
        yield sock, seq[sock], owner, write
        seq[sock] += 1
    check(issued == model.counts, "rotation disagrees with schedule")


def states(stop, socket, slot):
    if stop is None or slot//20 < stop[socket]["round"]:
        return 1
    if slot//20 == stop[socket]["round"]:
        row = stop[socket]
        if row.get("refusal"):
            return 3
        if row["pending"]:
            return 2
    return 0


def pressure(events, last, origin, owner):
    """Outstanding on the client at server admission of the first observed refusal."""
    active = writes = forwarded = unknown = issued = 0
    result = dict(peak=0, first={}, peak_ns=0, peak_sets=0, first_forwarded_256_ns=None)
    for when, delta, write, socket in sorted(events):
        if when > last:
            break
        active += delta
        writes += write * delta
        issued += delta > 0
        if origin[socket] is None:
            unknown += delta
        elif origin[socket] != owner:
            forwarded += delta
        if forwarded >= 256 and result["first_forwarded_256_ns"] is None:
            result["first_forwarded_256_ns"] = when
        check(0 <= writes <= active, "invalid client overlap")
        if active > result["peak"]:
            result.update(peak=active, peak_ns=when, peak_sets=writes)
            if active in (16, 64, 128, 192, 256, 320):
                result["first"][str(active)] = when
    result.update(end=active, end_sets=writes, end_forwarded=forwarded, end_unknown=unknown, issued=issued)
    return result


def publications(records, queues):
    """Count a shared durable interval once. Each member has its own submission stamp."""
    groups = {}
    for submit, data, flush, descriptor, ready in records:
        check(0 < submit <= data <= flush <= descriptor <= ready, "unordered publication")
        if ready not in groups:
            groups[ready] = [submit, data, flush, descriptor, 1]
        else:
            row = groups[ready]
            check(row[1:4] == [data, flush, descriptor] and row[4] < 8, "inconsistent shared group")
            row[0] = max(submit, row[0])
            row[4] += 1
    # From the last member stamped to final flush, time belongs to every
    # member. A group may be partially visible at an interrupted shutdown.
    ends, starts, prefix = [], [], [0]
    totals = dict.fromkeys(("data", "flush", "descriptor", "final_flush"), 0)
    sizes = [0]*8
    for end, (begin, data, flush, descriptor, size) in sorted(groups.items()):
        check(not ends or begin >= ends[-1], "overlapping publications on one owner")
        ends.append(end)
        starts.append(begin)
        prefix.append(prefix[-1] + end-begin)
        sizes[size-1] += 1
        for k, ns in zip(totals, (data-begin, flush-data, descriptor-flush, end-descriptor)):
            totals[k] += ns

    def through(t):
        n = bisect_right(ends, t)
        return prefix[n] + (max(0, t-starts[n]) if n < len(starts) else 0)

    overlap = sum(through(b) - through(a) for a, b in queues)
    return dict(groups=len(groups), sizes=sizes, ns=prefix[-1], phases=totals, queued_ns=overlap)


def analyze(folder, observe=None):
    plan, recovered, stop = receipt(folder)
    count, sockets = plan["rate"]*plan["seconds"], plan["clients"]
    server = read(folder, "requests.bin.gz", REQUEST.size*count)
    client = read(folder, "sockets.bin.gz", 8+SOCKET.size*count)
    start, = struct.unpack_from("<q", client)
    check(start > 0, "missing socket clock")
    offsets = {}
    for i, row in enumerate(REQUEST.iter_unpack(server)):
        lane, seq = row[:2]
        if not any(row):
            check(stop is not None, "missing server response")
            continue
        check(1 <= lane <= sockets and (lane-1, seq) not in offsets, "invalid or duplicate server row")
        offsets[lane-1, seq] = i*REQUEST.size

    replies, puts, previous, origin = [0]*sockets, [0]*sockets, [0]*sockets, [None]*sockets
    owners = [dict(stages=[Counter(), Counter()], offered=0, offered_sets=0, issued=0, issued_sets=0,
                   replies=0, sets=0, forwarded=0, wait_ns=0, deferred=0, longest_queue=None)
              for _ in range(plan["preload_owners"])]
    overlap = [[] for _ in owners]
    writes, waits = [[] for _ in owners], [[] for _ in owners]
    refused, blocked, latest = [], 0, 0
    rows = SOCKET.iter_unpack(memoryview(client)[8:])
    for slot, ((sock, seq, owner, write), sample) in enumerate(zip(schedule(plan), rows, strict=True)):
        o = owners[owner]
        o["offered"] += 1
        o["offered_sets"] += write
        eligible, sent, finish, gap_end, gap, state = sample
        check(state == states(stop, sock, slot), "timing contradicts socket prefix")
        pos = offsets.pop((sock, seq), None)
        if not state:
            check(not any(sample) and pos is None, "unissued request was recorded")
            continue
        due = slot*NS//plan["rate"]
        check(max(due, previous[sock]) <= eligible <= sent and
              ("owner_window" in plan or eligible == sent), "invalid admission time")
        if pos is not None:
            row = REQUEST.unpack_from(server, pos)
            if origin[sock] is None:
                origin[sock] = row[3]
            check((row[2] == 1+write or (write and state != 1 and row[2] == 3)) and
                  row[3] == origin[sock] < len(owners) and
                  row[4] == owner and start+sent <= row[5] <= row[12], "wrong owner, operation or timing")
        o["issued"] += 1
        o["issued_sets"] += write
        overlap[owner].append((sent, 1, write, sock))
        o["wait_ns"] += sent-eligible
        o["deferred"] += sent > eligible
        latest = max(latest, finish, sent)
        if state == 2:
            check(not (finish or gap or gap_end), "unconfirmed reply has a completion")
            continue
        check(pos is not None and sent < finish, "missing verified timing")
        if state == 3:
            check(not (gap or gap_end) and row[5] <= start+finish, "invalid refusal timing")
            if stop[sock]["refusal"] == 1:
                check(row[3] != owner and not any(row[6:12]+row[13:]), "refused inbox request progressed")
            refused.append(dict(slot=slot, socket=sock, owner=owner, sent=sent, finish=finish,
                                admitted=row[5]-start, origin=row[3]))
            continue

        check(0 < gap <= gap_end - sent and gap_end <= finish, "invalid socket progress interval")
        if write:
            writes[owner].append(row[7:12])
        waits[owner].append((row[16] or row[5], row[6]))
        overlap[owner].append((finish, -1, write, sock))
        totals = o["stages"][int(write)]
        elapsed = 0
        intervals = [] if observe is not None else None
        for name, a, b in spans(row, due, sent, finish, start, previous[sock]):
            if name == "pacing":
                check(a <= eligible <= b and b == sent, "invalid pacing interval")
                continue
            check(sent <= a <= b <= finish, "stage outside exchange")
            if intervals is not None:
                intervals.append((name, a, b))
            totals[name] += b-a
            elapsed += b-a
            if name == "queue" and (o["longest_queue"] is None or b-a > o["longest_queue"]["ns"]):
                o["longest_queue"] = dict(slot=slot, socket=sock, write=write, ns=b-a, begin=a, end=b)
        check(elapsed == finish-sent, "exchange stage mismatch")
        if observe is not None:
            observe(slot, sock, owner, write, due, previous[sock], eligible, sent, row[6]-start, finish, intervals)
        if not write:
            blocked += max(previous[sock]-due, 0)
        previous[sock] = finish
        replies[sock] += 1
        puts[sock] += write
        o["replies"] += 1
        o["sets"] += write
        o["forwarded"] += row[3] != owner
    check(not offsets and [o["sets"] for o in owners] == recovered["owner_counts"]["sets"],
          "unmatched server row or SET count")
    last = min((item["admitted"] for item in refused), default=latest)
    for i, o in enumerate(owners):
        o["pressure"] = pressure(overlap[i], last, origin, i)
        o["publication"] = publications(writes[i], waits[i])
    if stop:
        check(replies == [s["replies"] for s in stop] and puts == [s["sets"] for s in stop],
              "socket counts differ from verified prefix")
    else:
        totals = {s.split()[0]: fields(s.split()[1:]) for s in (folder/"stream.txt").read_text().splitlines()
                  if s.startswith(("GET_SUM ", "SET_SUM ", "DISPATCH "))}
        check(blocked == totals["DISPATCH"]["blocked_ns"] and
              all(sum(sum(o["stages"][w].values()) for o in owners) == totals[k]["rtt_ns"]
                  for w, k in enumerate(("GET_SUM", "SET_SUM"))), "client totals differ from measured intervals")
        if "owner_window" in plan:
            for o, observed in zip(owners, recovered["owner_window"]["owners"], strict=True):
                check((o["issued"], o["sets"], o["deferred"], o["wait_ns"]) ==
                      tuple(observed[k] for k in ("commands", "sets", "deferred", "wait_ns")),
                      "ticket totals differ from timing")
    digest = recovered.get("digest") or recovered["witness_sha256"]
    return dict(digest=digest, clock_ns=start, through_ns=last, refusals=refused, owners=owners,
                blocked_ns=blocked, server_sha256=hashlib.sha256(server).hexdigest(),
                client_sha256=hashlib.sha256(client).hexdigest())


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    args = cli.parse_args()
    print(json.dumps(analyze(args.folder), sort_keys=True))
