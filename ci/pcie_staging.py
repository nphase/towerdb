# SPDX-License-Identifier: BUSL-1.1
"""Use surviving SET PX deadlines from the failed SSD run as sparse server timestamps."""
import argparse
from collections import defaultdict, deque
from hashlib import sha256
import json
import mmap
from pathlib import Path
import struct

from cycle_ledger import expires, key, key_id, value, shard
from durable_report import check
from pcie_tail import bound

PAGE = 4096
SLICE = 32768*PAGE
RATE = 16000
NS = 62500
BEGIN, END = 57*RATE, 59*RATE
HEADER = struct.Struct("<4sHHQ")
DESCRIPTOR = struct.Struct("<8s8Q")
SOURCE = Path(__file__).resolve().parents[1]/"docs/results/gce-pcie-failure.json"


def entry(v):
    for _ in range(8):
        v = (v >> 1) ^ (0x82f63b78 if v & 1 else 0)
    return v


TABLE = tuple(map(entry, range(256)))


def crc32c(raw):
    c = 0xffffffff
    for byte in raw:
        c = TABLE[(c ^ byte) & 255] ^ (c >> 8)
    return c ^ 0xffffffff


def is_set(slot):
    return (slot%20 + slot//20) % 20 in (0, 7, 14)


def original(slot, deadline):
    i = key_id(slot, 58000)
    k, v = key(i), value(i, slot+1)
    return HEADER.pack(b"TDR1", len(k), len(v), deadline)+k+v


def extract(path, row):
    """Scan all bytes, independent of the damaged log walk. Never reopen the database."""
    failure = row["failure"]
    with path.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as data:
        check(len(data) == 4*SLICE and sha256(data).hexdigest() == failure["region_sha256"],
              "requires the original archived capture")
        heads = []
        for o, owner in enumerate(failure["owners"]):
            descriptors = [data[o*SLICE+i*PAGE:o*SLICE+(i+1)*PAGE] for i in (0, 1)]
            check([DESCRIPTOR.unpack_from(d)[1] for d in descriptors] == owner["generations"],
                  "descriptor generations")
            latest = max(descriptors, key=lambda d: DESCRIPTOR.unpack_from(d)[1])
            check(sha256(latest).hexdigest() == owner["descriptor_sha256"], "descriptor identity")
            heads.append(list(DESCRIPTOR.unpack_from(latest)[2:4]))
        raw = []
        pos = -1
        while (pos := data.find(b"TDR1", pos+1)) >= 0:
            _, k, v, deadline = HEADER.unpack_from(data, pos)
            if k not in (8, 64, 256) or v not in (1024, 4096, 8192):
                continue
            version, = struct.unpack_from("<Q", data, pos+16+k+8)
            slot = version-1
            if not deadline and not BEGIN <= slot < END:
                continue
            check(0 <= slot < RATE*60 and is_set(slot), "unexpected scheduled write")
            body = original(slot, deadline)
            check(data[pos:pos+len(body)] == body, "different key or value")
            checksum, = struct.unpack_from("<I", data, pos+len(body))
            raw.append([slot, pos, deadline, checksum])
    return dict(region_sha256=failure["region_sha256"], heads=heads, records=sorted(raw))


def validate(row, data):
    failure = row["failure"]
    check(failure["error"] == "reactor fenced: invalid record" and
          data["region_sha256"] == failure["region_sha256"] and row["plan"]["keys"] == 58000 and
          row["plan"]["clients"] == 20 and row["plan"]["rate"] == RATE and
          row["plan"]["poll_workers"] == 2 and "key_lanes" not in row["plan"] and
          row["plan"]["churn_ms"] == 100 and row["CAPACITY"]["refused"] == 0,
          "requires the failed 58,000-key minute")
    check(len(data["heads"]) == len(failure["owners"]) == 4, "missing owner")
    for o, (head, used) in enumerate(data["heads"]):
        owner = failure["owners"][o]
        check(0 <= head < 32766 and 0 < used <= 32766, "log geometry")
        packed = DESCRIPTOR.pack(b"TOWERRS2", max(owner["generations"]), head, used, 32768, 131072, 4, o, 0)
        prefix = packed.ljust(PAGE-4, b"\0")
        check(sha256(prefix+struct.pack("<I", crc32c(prefix))).hexdigest() == owner["descriptor_sha256"],
              "different descriptor or nonzero wrap gap")
    check(sum(bool(record[2]) for record in data["records"]) == 1394,
          "incomplete set of surviving expiry timestamps")
    last = -1
    positions = [[] for _ in range(4)]
    times = {}
    seen = []
    for slot, pos, deadline, checksum in data["records"]:
        check(last < slot < RATE*60 and is_set(slot) and bool(deadline) == expires(slot+1)
              and (deadline or BEGIN <= slot < END), "different arrival stream")
        last = slot
        o, offset = divmod(pos, SLICE)
        check(o == shard(key(key_id(slot, 58000)), 4) and offset >= 2*PAGE, "wrong record location")
        body = original(slot, deadline)
        check(crc32c(body) == checksum and offset+len(body)+4 <= SLICE, "record integrity")
        seen.append((pos, pos+len(body)+4))
        if BEGIN <= slot < END:
            head, used = data["heads"][o]
            relative = (offset-(head+2)*PAGE) % (SLICE-2*PAGE)
            check(relative+len(body)+4 <= used*PAGE, "outside final arc")
            positions[o].append((relative, slot))
            if deadline:
                times[slot] = deadline-100
    ranges = sorted(seen)
    check(all(a[1] <= b[0] for a, b in zip(ranges, ranges[1:])), "overlapping records")
    sequences = [[slot for _, slot in sorted(p)] for p in positions]
    check(sorted(s for seq in sequences for s in seq) == [s for s in range(BEGIN, END) if is_set(s)]
          and len(times) == 300, "incomplete two-second window")
    return times, sequences


def precedence(slots, sequences):
    """Conditional model. Require both the original connection order and the physical order."""
    edges = defaultdict(list)
    degree = dict.fromkeys(slots, 0)
    for seq in [*sequences, *[[i for i in slots if i%20 == c] for c in range(20)]]:
        for i, j in zip(seq, seq[1:]):
            edges[i].append(j)
            degree[j] += 1
    ready = deque(i for i in slots if not degree[i])
    order = []
    while ready:
        i = ready.popleft()
        order.append(i)
        for j in edges[i]:
            degree[j] -= 1
            if not degree[j]:
                ready.append(j)
    check(len(order) == len(slots), "physical order contradicts lane order")
    return [(i, j) for i in order for j in edges[i]]


def propagate(times, edges):
    for i, j in edges:
        times[j] = max(times[j], times[i])


def difference(t, reference, error):
    """Conservative client nanoseconds between server samples, including ms truncation."""
    delta = t-reference-1
    return delta*100_000_000 // (100+error if delta >= 0 else 100-error)


def earliest(slots, times, error, edges=()):
    # A timestamp j can bound i from either direction. A later j bounds
    # how early i could have happened because j cannot precede its own due time.
    result = {i: i*NS for i in slots}
    propagate(result, edges)
    prior = result.copy()
    for i, t in times.items():
        if error is None:
            result[i] = max(result[i], max((prior[j] for j, r in times.items() if r < t), default=0))
        else:
            result[i] = max(result[i], max(prior[j]+difference(t, r, error) for j, r in times.items()))
    propagate(result, edges)
    return result


def waiting(staged):
    """Count each later GET only once, through the latest required earlier stage."""
    costs = {}
    for i, at in staged.items():
        for j in range(i+20, min(END, (at+NS-1)//NS), 20):
            if not is_set(j):
                costs[j] = max(costs.get(j, 0), at-j*NS)
    return costs


def concurrent(waits, age):
    """Lower bound on simultaneous, already-aged GETs waiting for earlier SETs."""
    check(age >= 0, "negative queue age")
    events = defaultdict(list)
    for slot, length in waits.items():
        check(length > 0 and not is_set(slot), "invalid GET wait")
        if length > age:
            events[slot*NS + age].append((slot % 20, 1))
            events[slot*NS + length].append((slot % 20, -1))
    # Use half-open intervals. At coincident endpoints apply every change
    # before measuring. A read waiting for several SETs still counts once.
    counts = [0]*20
    peak = instant = longest = 0
    start = None
    lanes = (0, 0)
    for at, changes in sorted(events.items()):
        for lane, delta in changes:
            counts[lane] += delta
        if sum(counts) > peak:
            peak, instant = sum(counts), at
            lanes = tuple(sum(n > 0 for n in counts[w::2]) for w in range(2))
        if all(counts):
            if start is None:
                start = at
        elif start is not None:
            longest = max(longest, at-start)
            start = None
    return peak, instant, lanes, longest


def summary(staged, row, floor):
    waits = waiting(staged)
    late = {i: t-i*NS for i, t in staged.items()}
    for w in row["windows"][57:59]:
        in_second = [cost for i, cost in waits.items() if i//RATE+1 == w["second"]]
        check(sum(in_second) <= w["blocked_ns"] and max(in_second, default=0) <= w["max_ns"],
              "more waiting than measured")
    check(0 <= min(late.values()) <= max(late.values()) <= row["SET"]["max_ns"], "impossible SET delay")
    return (max(late.values()), sum(v >= floor for v in late.values()), len(waits),
            sum(v >= floor for v in waits.values()), sum(waits.values()))


def max_gap(times, error):
    """Upper bound on a staging-free interval bracketed by the first and last samples."""
    marks = sorted(times.values())
    widest = max(b-a for a, b in zip(marks, marks[1:]))
    return widest, ((widest+1)*100_000_000 + 99-error)//(100-error)


def placement_interval(row, data, sequences):
    """Bound the final unwrapped run on each owner, conditional on original locations."""
    positions = {s: pos % SLICE for s, pos, *_ in data["records"]}
    starts, ends, crossings = [], [], []
    for owner, seq in enumerate(sequences):
        changes = [n for n in range(1, len(seq)) if positions[seq[n]] < positions[seq[n-1]]]
        check(len(changes) <= 1, "more than one wrap in the retained arc")
        cut = changes[0] if changes else 0
        # The SET has committed by the next GET reply on its connection.
        # The per-second GET maximum puts a ceiling on that reply.
        ceilings = []
        for slot in seq[cut:]:
            follow = slot+20
            check(not is_set(follow), "unexpected successive writes")
            ceilings.append(follow*NS + row["windows"][follow//RATE]["max_ns"])
        start, end = min(ceilings), max(seq[cut:])*NS
        check(start < end, "no common placement interval on owner")
        starts.append(start)
        ends.append(end)
        if cut:
            before, after = seq[cut-1], seq[cut]
            check(max(seq[:cut])*NS <= start, "wrap outside timing bounds")
            crossings.append((owner, before, after, max(seq[:cut])*NS, start))
    check(max(starts) < min(ends), "no common placement interval")
    return crossings, max(starts), min(ends)


def record_owner(slot):
    return shard(key(key_id(slot, 58000)), 4)


def before_owner(staged, sequences, markers=None):
    """Lower bounds on client dispatch and entry to the storage owner's reactor."""
    # The client cannot send another SET while a previous SET on its
    # connection is still waiting to stage. Ignore all intervening GETs.
    sent = {}
    lanes = [0]*20
    for s in sorted(staged):
        sent[s] = max(s*NS, lanes[s%20])
        lanes[s%20] = max(lanes[s%20], staged[s])
    admitted = sent.copy()
    # SETs enter and stage in FIFO order on the owner. Never propagate
    # staging time along this edge: a SET can queue while its predecessor
    # is still waiting to stage. Only its earlier entry is required.
    for seq in sequences:
        if markers is None:
            for i, j in zip(seq, seq[1:]):
                admitted[j] = max(admitted[j], admitted[i])
        else:
            # Trust only strict clock order, even if a cleaner moved a record.
            stamped = [i for i in seq if i in markers]
            for j in stamped:
                prior = (sent[i] for i in stamped if markers[i] < markers[j])
                admitted[j] = max(sent[j], max(prior, default=0))
    return sent, admitted


def report_admission(row, slots, times, sequences, edges, floor, blocked):
    print()
    print("| Evidence | Earlier SET milestone | Longest lower bound ms | SETs ≥47.186 ms | "
          "Blocked GETs | GETs blocked ≥47.186 ms | Wait s | Share of wait |")
    print("|---|---|" + "---:|"*6)
    for label, marks, constraints in (("Expiry only, 5%", times, ()),
                                      ("Append order, no timestamps", {}, edges),
                                      ("Append order, 5%", times, edges)):
        staged = earliest(slots, marks, 5, constraints)
        sent, admitted = before_owner(staged, sequences, None if constraints else marks)
        for milestone, events in (("Client dispatch", sent), ("Owner entry", admitted)):
            for s, low in events.items():
                follow = s+20
                check(not is_set(follow) and low <= follow*NS+row["windows"][follow//RATE]["max_ns"],
                      "entry later than following GET reply")
            peak, late, n, tail, cost = summary(events, row, floor)
            print(f"| {label} | {milestone} | {peak/1e6:.4f} | {late:,} | {n:,} | {tail:,} | "
                  f"{cost/1e9:.3f} | {100*cost/blocked:.1f}% |")
    print()
    print("| SET slot | Connection | Owner | Scheduled later but staged first | Other connection | "
          "Minimum delay before owner entry, ms | Next GET | Minimum wait, ms |")
    print("|---:|" + "---:|"*7)
    for o, seq in enumerate(sequences):
        latest_due = 0
        for s in seq:
            latest_due = max(latest_due, s)
            delay = (latest_due-s)*NS
            if delay >= floor:
                print(f"| {s:,} | {s%20} | {o} | {latest_due:,} | {latest_due%20} | "
                      f"{delay/1e6:.4f} | {s+20:,} | {(delay-20*NS)/1e6:.4f} |")


def report(row, data):
    times, sequences = validate(row, data)
    slots = sorted(s for seq in sequences for s in seq)
    floor, *_ = bound(row)
    check(floor == 47_185_920, "different histogram edge")
    edges = precedence(slots, sequences)
    ordered = {i: times.get(i, 0) for i in slots}
    propagate(ordered, edges)
    check(all(ordered[i] == t for i, t in times.items()), "physical order conflicts with timestamps")
    blocked = sum(w["blocked_ns"] for w in row["windows"][57:59])
    print("| Evidence | Rate allowance | Longest lower bound ms | SETs ≥47.186 ms | "
          "Blocked GETs | GETs blocked ≥47.186 ms | Wait s | Share of wait |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for mode, constraints in (("Expiry only", ()), ("With append order", edges)):
        for error in (None, 5, 1, 0):
            staged = earliest(slots, times, error, constraints)
            peak, late, n, tail, cost = summary(staged, row, floor)
            label = "Order only" if error is None else f"{error}%"
            print(f"| {mode} | {label} | {peak/1e6:.3f} | {late:,} | {n:,} | {tail:,} | "
                  f"{cost/1e9:.3f} | {100*cost/blocked:.1f}% |")
    staged = earliest(slots, times, 5)
    print()
    print("| SET slot | Due s | Lane | Owner | Reference slot | Stage difference ms | "
          "Minimum delay ms | Later slots staged first | Owners progressing |")
    print("|---:|" + "---:|"*8)
    for i, t in times.items():
        if staged[i]-i*NS < floor:
            continue
        j = max(times, key=lambda k: k*NS+difference(t, times[k], 5))
        earlier = [k for k, r in times.items() if k > i and r < t]
        print(f"| {i:,} | {i/RATE:.7f} | {i%20} | {record_owner(i)} | {j:,} | {t-times[j]} | "
              f"{(staged[i]-i*NS)/1e6:.3f} | {len(earlier)} | {len(set(map(record_owner, earlier)))} |")
    print()
    print("| Due from s | Latest scheduled slot in group | Timestamped SETs | "
          "Minimum delays ≥20 ms | Largest minimum ms |")
    print("|---:|" + "---:|"*4)
    # Each 40 ms group includes two rounds of three SET PX commands.
    for j in range(BEGIN + 640*16, 58*RATE+160*16, 640):
        group = [i for i in times if j <= i < j+640]
        delays = [staged[i]-i*NS for i in group]
        print(f"| {j/RATE:.3f} | {max(group):,} | {len(group)} | "
              f"{sum(x >= 20_000_000 for x in delays)} | {max(delays)/1e6:.3f} |")

    print()
    peak = max(times, key=lambda i: staged[i]-i*NS)
    print(f"| Later slot staged before {peak:,} | Due s | Lane | Owner | Server clock lead ms |")
    print("|---:|" + "---:|"*4)
    for i, t in times.items():
        if i > peak and t < times[peak]:
            print(f"| {i:,} | {i/RATE:.7f} | {i%20} | {record_owner(i)} | {times[peak]-t} |")
    print()
    print("| Rate allowance | Largest recorded gap ms | Upper bound on continuous gap ms |")
    print("|---:|---:|---:|")
    for error in (5, 1, 0):
        width, upper = max_gap(times, error)
        print(f"| {error}% | {width} | {(upper+999)//1000/1000:.3f} |")
    print()
    print("| Evidence | Wait threshold ms | Simultaneous GETs | Client time s | "
          "Worker 0 lanes | Worker 1 lanes | Longest overlap on all 20 lanes ms |")
    print("|---|" + "---:|"*6)
    for label, constraints in (("Expiry only", ()), ("With append order", edges)):
        waits = waiting(earliest(slots, times, 5, constraints))
        for age in (250_000, 20_000_000, 40_000_000, floor):
            peak, instant, (even, odd), longest = concurrent(waits, age)
            print(f"| {label} | {age/1e6:.6f} | {peak} | {instant/1e9:.9f} | "
                  f"{even} | {odd} | {longest//1000/1000:.3f} |")

    crossings, start, end = placement_interval(row, data, sequences)
    print()
    print("| Owner | Last SET slot before wrap | First SET slot after wrap | "
          "Earliest possible wrap s | Latest possible wrap s |")
    print("|---:|" + "---:|"*4)
    for o, before, after, low, high in crossings:
        print(f"| {o} | {before:,} | {after:,} | {low/1e9:.9f} | {high/1e9:.9f} |")
    print()
    print(f"Conditional interval without an append wrap on any owner, "
          f"from {start/1e9:.9f} to {end/1e9:.9f} seconds.")
    report_admission(row, slots, times, sequences, edges, floor, blocked)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--capture", type=Path)
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    row = json.loads(SOURCE.read_text())
    if args.capture:
        data = extract(args.capture, row)
        validate(row, data)
        print(json.dumps(data, separators=(",", ":")))
    else:
        report(row, json.loads(args.results.read_text()))
