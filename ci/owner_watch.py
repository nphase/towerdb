# SPDX-License-Identifier: BUSL-1.1
"""One writer per owner. Read the shared recording only after waitpid."""
from contextlib import contextmanager
import fcntl
import hashlib
import os
from pathlib import Path
import struct

from durable_report import check
from pulse_report import THRESHOLD as LIMIT

STRIDE = (64 if os.environ.get("TOWER_LARGE_OWNER_WATCH") == "1" else 4) << 20
HEADER = struct.Struct("=8Q")
EVENT = struct.Struct("=6Q")
SECOND = struct.Struct("=13Q4IQ")
HISTORY = 512
NS = 10**9
BUDGET = 250_000
PUBLICATION_HEADER = struct.Struct("=2Q")
PUBLICATION_LIMIT = 1 << 19
PUBLICATION_STRIDE = PUBLICATION_HEADER.size + EVENT.size * PUBLICATION_LIMIT


def clock_domain():
    # Docker can assign distinct time namespace inodes with identical
    # monotonic offsets on one kernel. Also bracket a live client sample.
    return hashlib.sha256(b"\0".join((
        Path("/proc/sys/kernel/random/boot_id").read_bytes(),
        Path("/proc/self/timens_offsets").read_bytes()))).hexdigest()


def check_clock(local, remote, before, sample, after):
    check(local == remote, "different Linux boot or time offsets")
    check(before <= sample <= after, "client monotonic sample outside server exchange")


@contextmanager
def sealed_recording(size):
    fd = os.memfd_create("tower-pauses", os.MFD_ALLOW_SEALING | os.MFD_CLOEXEC)
    try:
        os.posix_fallocate(fd, 0, size)
        fcntl.fcntl(fd, fcntl.F_ADD_SEALS,
                    fcntl.F_SEAL_GROW | fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_SEAL)
        yield fd
    finally:
        os.close(fd)


def recording_size(owners, timing, publications=False):
    check(not publications or timing, "publication recording needs a timeline")
    extra = HISTORY * SECOND.size if timing else 0
    return (STRIDE + extra + (PUBLICATION_STRIDE if publications else 0)) * owners


def recorder(owners, *, timing=False, publications=False):
    return sealed_recording(recording_size(owners, timing, publications))


def extract_origin(data):
    lines = data.splitlines(keepends=True)
    tag = b"WATCH_ORIGIN "
    found = [line for line in lines if line.startswith(tag)]
    check(len(found) == 1 and found[0].endswith(b"\n") and found[0][len(tag):-1].isdigit(), "invalid schedule origin")
    return int(found[0][len(tag):]), b"".join(line for line in lines if not line.startswith(tag))


def validate(records, owners, duration):
    check(len(records) == owners and duration > 0, "missing owner")
    for i, record in enumerate(records):
        check(set(record) == {"owner", "first", "last", "marks", "phases", "io"} and
              record["owner"] == i and record["first"] <= 0 and record["last"] >= duration and
              record["marks"] > len(record["phases"]),
              f"incomplete owner recording {i}: first={record.get('first')} last={record.get('last')} "
              f"duration={duration} marks={record.get('marks')}")
        check((len(record["phases"]) + len(record["io"])) * EVENT.size <= STRIDE - HEADER.size,
              "owner recording too long")
        for group in ("phases", "io"):
            previous = record["first"]
            for event in record[group]:
                code, start, end, value, *extra = event
                check(record["first"] <= start < duration and 0 < end <= record["last"] and
                      end - start >= LIMIT and value >= 0, "event outside recording")
                if group == "io":
                    check(code in ("R", "W", "F") and len(extra) == 2 and end >= previous,
                          "invalid storage command")
                    gap_end, gap = extra
                    check(start <= gap_end-gap < gap_end <= end and
                          end-start <= gap * (value+1), "invalid completion checks")
                else:
                    check(code in ("A", "I", "P", "S") and not extra and start >= previous,
                          "overlapping or unknown phase")
                previous = end


def snapshot(fd, owners, origin, duration, *, timing=False, slices=None, writes=None, reservations=None):
    records = []
    check(slices is None or (timing and not slices), "invalid maintenance recording request")
    check(writes is None or (timing and not writes), "invalid write timing request")
    check(reservations is None or (slices is not None and not reservations), "invalid reservation request")
    versions = {4} if writes is not None else {3, 4} if slices is not None else {2, 3, 4} if timing else {1}
    encoding = None
    for i in range(owners):
        offset = i * STRIDE
        raw = os.pread(fd, HEADER.size, offset)
        check(len(raw) == HEADER.size, "short owner header")
        version, owner, first, last, count, lost, marks, threshold = HEADER.unpack(raw)
        if encoding is None:
            encoding = version
        check(version in versions and version == encoding and
              (owner, lost, threshold) == (i, 0, LIMIT) and first > 0 and
              count * EVENT.size <= STRIDE - HEADER.size,
              f"invalid or overflowed owner watch {i} version={version} count={count} lost={lost} stride={STRIDE}")
        raw = os.pread(fd, count * EVENT.size, offset + HEADER.size)
        check(len(raw) == count * EVENT.size, "truncated owner recording")
        phases, io, maintenance = [], [], []
        previous = first
        commands = []
        grants = []
        for kind, a, b, value, gap_end, gap in EVENT.iter_unpack(raw):
            if version == 4 and kind in b"LTU":
                # The fourth field is sampled thread CPU time. The last
                # two count failed attempts and the longest retry gap.
                check(first <= a <= b and (not grants or grants[-1][2] <= a) and
                      ((gap_end > 0 and gap <= b-a <= gap*gap_end) or
                       (kind == ord("U") and a == b and value == gap_end == gap == 0)),
                      "invalid cleaner reservation")
                grants.append((chr(kind),a,b,value,gap_end,gap))
                continue
            if version == 4 and kind in b"BD":
                check(first <= a and b-a >= BUDGET and
                      a <= gap_end-gap < gap_end <= b and b-a <= gap*(value+1) and
                      (not commands or commands[-1][2] <= a), "invalid write completion")
                commands.append((chr(kind), a, b, value, gap_end, gap))
                continue
            if version >= 3 and kind in b"CEX":
                check(previous <= a, "overlapping maintenance")
                if not b:
                    # An unfinished interval can only be ignored if the
                    # process was killed after the last measured exchange.
                    check(a >= origin + duration, "incomplete maintenance")
                    previous = 1 << 64
                    continue
                check(a <= value <= gap_end <= gap <= b and (kind != ord("X") or gap == b),
                      "invalid maintenance stages")
                previous = b
                if slices is not None:
                    maintenance.append((chr(kind), (a, value, gap_end, gap, b)))
                continue
            check(kind < 128 and a >= first and b-a >= LIMIT, "malformed owner event")
            if b <= origin or a >= origin + duration:
                continue
            code = chr(kind)
            event = [code, a-origin, b-origin, value]
            if code in ("R", "W", "F"):
                io.append(event + [gap_end-origin, gap])
            else:
                check(not gap_end and not gap, "unexpected phase fields")
                phases.append(event)
        if writes is not None:
            writes.append(commands)
        if reservations is not None:
            reservations.append(grants)
        if slices is not None:
            slices.append(maintenance)
        records.append(dict(owner=i, first=first-origin, last=last-origin, marks=marks,
                            phases=phases, io=io))
    validate(records, owners, duration)
    return records


def validate_timing(series, records, origin, duration):
    """Match the 5 ms subset against independent events by end time."""
    offset = -origin % NS
    count = (duration - offset) // NS
    check(0 < count < HISTORY and len(series) == len(records), "invalid timing coverage")
    for record, bins in zip(records, series):
        check(len(bins) == count and (record["last"] - offset) // NS < HISTORY,
              "owner timing history expired or incomplete")
        exact = [[0]*10 for _ in bins]
        for kind, _, end, _, _, gap in record["io"]:
            i = (end - offset) // NS
            if 0 <= i < count:
                j = "RWF".index(kind)
                exact[i][j] += 1
                exact[i][3+j] += gap >= BUDGET
        for kind, _, end, _ in record["phases"]:
            i = (end - offset) // NS
            if 0 <= i < count:
                exact[i][6+"AIPS".index(kind)] += 1
        for row, slow in zip(bins, exact):
            check(len(row) == 17 and all(type(v) is int and v >= 0 for v in row),
                  "invalid owner counters")
            for j in range(3):
                total, late, gap, long = row[4*j:4*j+4]
                check(total >= late >= long == slow[j] and
                      0 <= gap - slow[3+j] <= late - long,
                      "inconsistent storage timings")
            # Serial phases ending in one second can include one started earlier.
            check(sum(slow[6:]) == row[16] and sum(row[12:16]) <= NS // BUDGET + 1 and
                  all(a <= b for a, b in zip(slow[6:], row[12:16])),
                  "inconsistent phase timings")


def read_timing(fd, owners, origin, duration, records, *, publications=False):
    """Read only complete seconds in the arrival interval, after process exit."""
    size = HISTORY * SECOND.size
    check(os.fstat(fd).st_size == recording_size(owners, True, publications), "owner timing size")
    validate(records, owners, duration)
    begin = (origin + NS - 1) // NS
    stop = (origin + duration) // NS
    check(0 < stop - begin < HISTORY, "no complete seconds or expired timing history")
    series = []
    for i in range(owners):
        raw = os.pread(fd, size, owners * STRIDE + i * size)
        check(len(raw) == size, "short timing history")
        bins = []
        for tick in range(begin, stop):
            tag, *counts = SECOND.unpack_from(raw, tick % HISTORY * SECOND.size)
            # No completions or long phases may have ended in this second.
            # An untouched or stale slot is empty. A newer slot means loss.
            check(tag <= tick and (tag % HISTORY == tick % HISTORY or
                                    (tag == 0 and not any(counts))), "overwritten timing history")
            bins.append(counts if tag == tick else [0]*17)
        series.append(bins)
    validate_timing(series, records, origin, duration)
    return series


def merged(intervals):
    """Deduplicate overlapping poll gaps for commands in flight together."""
    result = []
    for a, b in sorted(intervals):
        if b-a < LIMIT:
            continue
        if result and result[-1][1] >= a:
            result[-1] = (result[-1][0], max(result[-1][1], b))
        else:
            result.append((a, b))
    return result


def compare(records, client, exchanges, duration):
    from pulse_report import intersect, overlaps
    schedule = [(0, duration)]
    phases, io_gaps = [], []
    common = schedule
    for owner in records:
        phases.append(intersect(schedule, [(a, b) for _, a, b, _ in owner["phases"]]))
        common = intersect(common, phases[-1])
        io_gaps.append(intersect(schedule, merged(
            (end-gap, end) for *_, end, gap in owner["io"])))
    both = intersect(common, client)
    # First match wins. A common gap must be simultaneous on every thread
    # involved. Several sequential stalls inside one request do not qualify.
    groups = [both, common, *phases, client, *io_gaps]
    starts = [[a for a, _ in group] for group in groups]
    bins = {name: [0, 0, 0, 0] for name in
            ("All seven", "All owners", "Any owner", "Client only", "No match")}
    for _, ready, _, end, _, reads, wait in exchanges:
        hits = [overlaps(idx, gaps, ready, end) for idx, gaps in zip(starts, groups)]
        client_idx = 2 + len(records)
        name = ("All seven" if hits[0] else "All owners" if hits[1] else
                "Any owner" if any(hits[2:client_idx]) else
                "Client only" if hits[client_idx] else "No match")
        totals = bins[name]
        totals[0] += 1
        totals[1] += reads
        totals[2] += wait
        totals[3] += any(hits[client_idx+1:])
    return common, both, bins


def storage_overlap(records, exchanges, duration, max_gap=None):
    """Count each exchange once per scope, even with concurrent commands."""
    from pulse_report import intersect, overlaps
    per_owner = [merged((e[1], e[2]) for e in record["io"]
                        if max_gap is None or e[-1] < max_gap) for record in records]
    common = [(0, duration)]
    for intervals in per_owner:
        common = intersect(common, intervals)
    union = intersect([(0, duration)], merged(p for group in per_owner for p in group))
    for group in (union, common):
        starts = [a for a, _ in group]
        hits = [e for e in exchanges if overlaps(starts, group, e[2], e[3])]
        yield (len(group), sum(b-a for a, b in group), len(hits), sum(e[5] for e in hits))


def report(row):
    from pulse_report import analyze, SECOND
    records = row["owner_watch"]
    _, _, client, _ = analyze(row)
    common, both, bins = compare(records, client, row["WATCH"]["exchanges"],
                                 row["plan"]["seconds"] * SECOND)
    print()
    print("| Owner | Advance | Inbox | Poll | Service | Low CPU | Slow R / W / F | With long check gap | Longest check gap (ms) |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for record in records:
        phases, commands = record["phases"], record["io"]
        counts = " | ".join(f"{sum(e[0] == k for e in phases):,}" for k in "AIPS")
        low = sum(cpu * 10 <= b-a for _, a, b, cpu in phases)
        ops = " / ".join(f"{sum(e[0] == k for e in commands):,}" for k in "RWF")
        gap = max((e[-1] for e in commands), default=0)
        print(f'| {record["owner"]} | {counts} | {low:,} | {ops} | '
              f'{sum(e[-1] >= LIMIT for e in commands):,} | {gap/1e6:,.3f} |')
    print()
    print("| Common interval | Count | Total ms | Longest ms |")
    print("|---|---:|---:|---:|")
    for label, group in [("Four owners", common), ("Both workers and observer", client), ("All seven", both)]:
        lengths = [b-a for a, b in group]
        print(f"| {label} | {len(group):,} | {sum(lengths)/1e6:,.3f} | {max(lengths, default=0)/1e6:,.3f} |")
    print()
    print("| First overlap | Slow exchanges | Late GETs behind them | Wait (s) | Exchanges with a check gap |")
    print("|---|---:|---:|---:|---:|")
    for label, (count, reads, wait, gaps) in bins.items():
        print(f"| {label} | {count:,} | {reads:,} | {wait/1e9:,.3f} | {gaps:,} |")
    print()
    print("| Slow commands in flight | Owners | Intervals | Total ms | Slow exchanges after send | Late GETs behind them |")
    print("|---|---|---:|---:|---:|---:|")
    for mode, bound in (("All", None), ("Check gaps below 5 ms", LIMIT)):
        counts = storage_overlap(records, row["WATCH"]["exchanges"], row["plan"]["seconds"] * SECOND, bound)
        for label, (n, ns, heads, reads) in zip(("Any", "All four"), counts):
            print(f"| {mode} | {label} | {n:,} | {ns/1e6:,.3f} | {heads:,} | {reads:,} |")
