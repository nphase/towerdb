# SPDX-License-Identifier: BUSL-1.1
"""Compare the inverse schedule with ordered SETs and check the saved client logs."""
from contextlib import redirect_stdout
import hashlib
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"tools"))
from live_cut import classify, prefixes
import live_writes
from live_schedule import SOCKET_COUNTS, Versions, turnover, writes as lane_writes
from stream_check import fields, split_live, verify
from cycle_ledger import expires, key_id, requests, shard
sys.path.insert(0, str(root/"ci"))
from insert_report import churn_traffic
from owner_window_report import ORDER, load, report


def engine_accounting():
    # A read-only interval, followed by drain, must not add mutations.
    result = dict(live=dict(commands=1600, ttl_ms=100), commands=2400, deadlines=dict(gets=2160))
    info = dict(durability="durable", ring=1, shards=4, pages_written=100, logical_bytes=8220,
                commit_generations=40, checkpoints=5, storage_refusals=0, key_limit_refusals=0)
    before = live_writes.sample(info, 4)
    end = dict(before, pages_written=1100, logical_bytes=8220 * 241 + 28 * 15,
               commit_generations=300, checkpoints=10)
    checked = live_writes.measure(before, end, result)
    assert checked["expiry_records"] == 15 and checked["sets"] == 240
    assert checked["engine_per_payload"] == 4096000 / (240 * 8200)
    disabled = dict(result, live=dict(commands=1600, ttl_ms=0))
    no_expiry = dict(end, logical_bytes=8220 * 241)
    assert live_writes.measure(before, no_expiry, disabled)["expiry_records"] == 0
    for bad in (dict(info, durability="periodic"), dict(info, shards=1), dict(info, ring=0),
                dict(info, pages_written=None), dict(info, logical_bytes=True)):
        try:
            live_writes.sample(bad, 4)
        except ValueError:
            continue
        raise AssertionError("accepted bad baseline")
    for bad, run in ((end, disabled), (end, dict(result, commands=2401)),
                     (dict(end, logical_bytes=end["logical_bytes"] + 1), result),
                     (dict(end, logical_bytes=end["logical_bytes"] + 28), result),
                     (dict(end, logical_bytes=8220 * 240), result),
                     (dict(end, pages_written=800), result), (dict(end, checkpoints=4), result),
                     (dict(end, storage_refusals=1), result), (dict(end, commit_generations=40), result)):
        try:
            live_writes.measure(before, bad, run)
        except ValueError:
            continue
        raise AssertionError("accepted incorrect write totals")


engine_accounting()


def compare(count, commands):
    expected = [0] * count
    writes = [0] * 20
    # Visit keys by repeated addition, independent of the inverse and last-cycle calculation.
    positions = [i * 31337 % (count // 20) for i in range(20)]
    for slot in range(commands):
        r, lane = divmod(slot, 20)
        if (r + lane) % 20 not in (0, 7, 14):
            continue
        expected[positions[lane] * 20 + lane] = slot + 1
        positions[lane] = (positions[lane] + 1000003) % (count // 20)
        writes[lane] += 1
    schedule = Versions(count, commands)
    assert schedule.counts == writes
    assert [schedule.version(i) for i in range(count)] == expected
    for ttl in (0, 100):
        expired = sum(1 for v in expected if ttl and v and (v-1)//20 % 16 == 0)
        changed = sum(v > 0 for v in expected)
        assert schedule.coverage(ttl) == dict(keys=count, gets=commands - sum(writes),
                                              sets=sum(writes), changed=changed,
                                              untouched=count-changed, repeated_sets=sum(writes)-changed,
                                              persistent=count-expired, expired=expired)


for n in (20, 40, 100, 7820):
    for commands in (20, 320, 400, 460, n * 19):
        compare(n, commands)

def split_prefix(keys, sockets, owners=0):
    # Forward simulation of uneven, truncated socket streams. Give each
    # socket an independent completion cutoff, including an empty prefix.
    commands = keys * 30
    rounds = commands // 20
    first = 100_000_000_000 - keys
    schedule = Versions(keys, commands, first=first, owner_lanes=owners)
    ledger = {f"{k}{i}": 0 for k in "carw" for i in range(sockets)}
    stream = {f"{k}{i}": 0 for k in ("gets", "sets") for i in range(sockets)}
    seen = [0] * 20
    expected = [0] * keys
    for slot, (key, writing) in enumerate(requests(keys, commands)):
        r, lane = divmod(slot, 20)
        ordinal = (seen[lane] % (keys//20)) if writing else key//20
        group = ordinal % (sockets//20)
        if owners:
            offset = (ordinal * 1000003 + lane * 31337) % (keys//20) * 20 + lane
            group = ordinal % (sockets//(20*owners)) * owners + shard((first+offset).to_bytes(8, "little"), owners)
        sock = lane + 20 * group
        stream[("sets" if writing else "gets") + str(sock)] += 1
        if writing:
            seen[lane] += 1
            ledger[f"w{sock}"] += 1
        if r < sock * rounds // (sockets - 1):
            ledger[f"c{sock}"] += 1
            ledger[f"r{sock}"] = r+1
            if writing:
                ledger[f"a{sock}"] += 1
                expected[(ordinal * 1000003 + lane * 31337) % (keys//20) * 20 + lane] += 1
    rows = dict(STREAM=stream, LOAD=dict(in_window=sum(ledger[f"c{i}"] for i in range(sockets))))
    plan = dict(rate=commands, keys=keys, seconds=1, clients=sockets)
    result = split_live(plan, rows, ledger.copy(), schedule)
    prefix = [lane_writes(i % 20, n) for i, n in enumerate(result["last_round_per_socket"])]
    assert [schedule.history(i, prefix)[2] for i in range(keys)] == expected
    assert schedule.confirmed_counts(prefix) == [ledger[f"a{i}"] for i in range(sockets)]
    assert sum(result["sets_in_window_per_socket"]) == sum(expected)
    for field in ("c0", "w0", "a0", "r0"):
        bad = ledger.copy()
        bad[field] += 1
        try:
            split_live(plan, rows, bad, schedule)
        except ValueError:
            continue
        raise AssertionError(f"accepted corrupted split prefix {field}")


for sockets in (40, 60):
    for n in (60, 140, 320, 7820):
        split_prefix(n, sockets)

for sockets in (80, 140, 260, 500):
    split_prefix(sockets, sockets)
    split_prefix(3*sockets+20, sockets)


for owners, sockets, count in ((2, 40, 60), (3, 180, 320), (4, 480, 500), (4, 480, 4000)):
    split_prefix(count, sockets, owners)


def early_interruption():
    # All 100B positions would be touched by the planned stream. Only
    # 670 can have been touched by these 480 independent cutoffs.
    schedule = Versions(10**11, 10**12, owner_lanes=4)
    prefix = [i % 20 + i // 20 + 1 for i in range(480)]
    routed = []

    def track(key, owners):
        assert len(routed) < 670, "hashed an unsent suffix"
        routed.append(key)
        return shard(key, owners)

    schedule.shard = track
    counts = schedule.confirmed_counts(prefix)
    assert len(set(routed)) == len(routed) == 670
    # Compare with a short drained schedule covering every possible cutoff.
    short = Versions(10**11, 6000, owner_lanes=4)
    assert counts == [n for _, n in short.split_counts(prefix)]


early_interruption()


def interrupted(sockets, pause, separate=False):
    """Forward ledger with uneven partitions, independent cuts and repeated wraps."""
    keys, rate, seconds = max(140, sockets+20), 1580, 6
    first = 100_000_000_000 - keys
    plan = dict(keys=keys, clients=sockets, rate=rate, seconds=seconds, read_seconds=pause,
                live_first=first, preload_owners=4)
    if separate:
        plan.update(live_format=5, owner_lanes=1)
    outstanding = [dict(pending_gets=0, pending_sets=0, refusals=0) for _ in range(4)]
    rounds = rate * seconds // 20
    gap = rate * pause // 20
    half = (rounds - gap) // 2
    rows = [dict(lane=i, round=rounds, replies=0, sets=0, pending=0, attempted=0)
            for i in range(sockets)]
    latest, visits = [0]*keys, [0]*keys
    pending, seen = {}, [0]*20
    # Each socket stops just before the first request it owns at or
    # beyond its chosen round. Include one exhausted socket.
    for r in range(rounds):
        logical = r if r < half + gap else r - gap
        for lane in range(20):
            slot = logical*20 + lane
            writing = not half <= r < half+gap and (logical + lane) % 20 in (0, 7, 14)
            if writing:
                position = seen[lane] % (keys//20)
                seen[lane] += 1
            else:
                draw = slot + half*20 if half <= r < half+gap else slot
                position = key_id(draw, keys) // 20
            offset = (position * 1000003 + 31337 * lane) % (keys//20) * 20 + lane
            group = position % (sockets//20)
            if separate:
                group = position % (sockets//80) * 4 + shard((first+offset).to_bytes(8, "little"), 4)
            socket = lane + 20 * group
            row = rows[socket]
            if r >= (socket+1) * rounds // sockets:
                if row["round"] == rounds:
                    row.update(round=r, pending=int(socket % 4 != 1))
                    if row["pending"]:
                        owner = shard((first + offset).to_bytes(8, "little"), 4)
                        outstanding[owner]["pending_sets" if writing else "pending_gets"] += 1
                    if row["pending"] and writing:
                        row["attempted"] = pending[offset] = slot+1
                continue
            row["replies"] += 1
            if writing:
                latest[offset] = slot + 1
                visits[offset] += 1
                row["sets"] += 1
    schedule = Versions.from_header(plan, (seconds-pause)*rate)
    cut = prefixes(plan, rows, 0)
    assert cut["by_owner"] == outstanding
    if not pause:
        peak = max(sum(o.values()) for o in outstanding)
        assert 1 < peak <= 256 and prefixes(dict(plan, owner_window=peak), rows, 0) == cut
        try:
            prefixes(dict(plan, owner_window=peak-1), rows, 0)
        except ValueError as error:
            assert "exceeds owner window" in str(error)
        else:
            raise AssertionError("accepted too many outstanding commands on one owner")
    assert pending and cut["pending"] == pending and sum(visits) == cut["acknowledged_sets"]
    for i in range(keys):
        assert schedule.history(i, cut["prefix"], interrupted=True) == (latest[i], visits[i], visits[i])
    # A definite refusal is never an attempted mutation in the recovery
    # ledger, even when every other connection has a confirmed reply.
    failed = [dict(row, attempted=0, pending=0) for row in rows]
    index = next(i for i, row in enumerate(rows) if row["attempted"])
    failed[index]["refusal"] = 1
    stopped = prefixes(plan, failed, 0)
    assert not stopped["pending"] and not stopped["unresolved_commands"]
    assert sum(o["refusals"] for o in stopped["by_owner"]) == 1
    assert all(not o["pending_sets"] for o in stopped["by_owner"])
    assert stopped["refusals"] == [dict(socket=index, slot=failed[index]["round"]*20+index%20,
                                        operation="SET", reason="inbox_full")]
    for change in (dict(refusal=4), dict(refusal=0), dict(pending=1), dict(attempted=1)):
        broken = failed.copy()
        broken[index] = dict(failed[index], **change)
        try:
            prefixes(plan, broken, 0)
        except ValueError:
            continue
        raise AssertionError(f"accepted invalid refusal {change}")
    for field in ("attempted", "round", "sets", "pending", "lane"):
        bad = [dict(row) for row in rows]
        row = next(row for row in bad if row["attempted"])
        row[field] += 1
        try:
            prefixes(plan, bad, 0)
        except ValueError:
            continue
        raise AssertionError(f"accepted corrupted interrupted {field}")


for previous, attempted in ((b"old", b"new"), (None, b"new"), (b"old", None)):
    assert classify(previous, previous, attempted) == "previous"
    assert classify(attempted, previous, attempted) == "attempted"
    assert classify(b"stale", previous, attempted) is None
assert classify(None, b"old", b"new") is None
assert classify(None, None, None) == "indistinguishable"
assert classify(b"old", None, None) is None

for sockets, pause in ((20, 0), (20, 2), (40, 0), (60, 0), (80, 0), (500, 0)):
    interrupted(sockets, pause)
for sockets in (80, 480):
    interrupted(sockets, 0, True)

limit = 100_000_000_000
for commands in (16_000 * 72 * 3600, 3_429_800 * 72 * 3600, 10_000_000 * 604800):
    schedule = Versions(limit, commands)
    assert sum(schedule.counts) == 3 * commands // 20
    coverage = schedule.coverage(100)
    for sockets in SOCKET_COUNTS:
        assert sum(schedule.socket_sets(i, sockets, schedule.counts[i%20])
                   for i in range(sockets)) == coverage["sets"]
    if commands < limit:
        assert coverage["changed"] == 622080000 and coverage["expired"] == 38880000
    else:
        assert coverage["changed"] == limit and coverage["untouched"] == 0
    for lane, total in enumerate(schedule.counts):
        # The final SET on each connection must be in its last seven rounds.
        slot = commands - 20 + lane
        while (slot // 20 + lane) % 20 not in (0, 7, 14):
            slot -= 20
        position = ((total - 1) * 1000003 + lane * 31337) % (limit // 20)
        assert schedule.version(20 * position + lane) == slot + 1
        if commands < limit:
            untouched = (total * 1000003 + lane * 31337) % (limit // 20)
            assert schedule.version(20 * untouched + lane) == 0

routes = (root/"docs/results/routes-100b.json").read_bytes()
soak = turnover(limit, 16_000, 259_200, routes, 4)
assert soak["status"] == "impossible" and soak["pages_per_owner"] == 100_000_332_136
assert soak["sets_required_per_owner"] == 33_333_444_045
assert soak["rate_floor"] == 3_429_380 and soak["seconds_floor"] == 55_555_741
assert soak["set_page_bytes_floor"] == 1_638_405_441_699_840
assert turnover(limit, soak["rate_floor"] - 20, 259_200, routes, 4)["status"] == "impossible"
assert turnover(limit, soak["rate_floor"], 259_200, routes, 4)["status"] == "requires_routing_replay"
assert turnover(limit, 10_000_000, 259_200, routes, 4)["status"] == "guaranteed_if_accepted"
for kwargs in (dict(count=limit-20), dict(owners=0), dict(percent=96),
               dict(pages=soak["pages_per_owner"]-1), dict(pages=1 << 40)):
    args = dict(count=limit, rate=16_000, seconds=259_200, routes=routes, owners=4)
    try:
        turnover(**{**args, **kwargs})
    except ValueError:
        continue
    raise AssertionError("invalid turnover sizing accepted")

# Rebuild the smaller live fixture using the independent Python hash.
# Check the bounds against every scheduled SET for partial and complete rotations.
first, count = limit - 16000, 16000
bins = [0] * 65536
destinations = []
for i in range(first, limit):
    p = shard(i.to_bytes(8, "little"), 65536)
    bins[p] += 1
    destinations.append(p % 4)
routing = json.dumps(dict(first=first, count=count, workers=1, id_sum=sum(range(first, limit)),
                          hash_sum=0, bins=bins))
for seconds, expected in ((3, "impossible"), (60, "requires_routing_replay"), (120, "guaranteed_if_accepted")):
    sizing = turnover(count, 3000, seconds, routing, 4, pages=16516)
    assert sizing["status"] == expected and sizing["sets_required_per_owner"] == 5505
    totals, visits = [0]*4, [0]*20
    for block in range(seconds * 150):
        for j in (0, 7, 14):
            lane = (j - block) % 20
            position = (31337 * lane + visits[lane] * 1000003) % 800
            visits[lane] += 1
            totals[destinations[position * 20 + lane]] += 1
    assert all(lo <= n <= hi for lo, n, hi in zip(sizing["scheduled_sets_min"], totals,
                                                    sizing["scheduled_sets_max"]))
    assert (min(totals) >= 5505) == (seconds >= 60)

# If stride and lane size share a factor, the next coprime must be used.
assert Versions(20 * 1000003, 160).version(20) == 141


def owners(row, stream):
    # Enumerate by scheduled request rather than inverting the permutation.
    plan, recovered = stream["live"], row["recovered"]
    count = plan["count"]
    width = count // 20
    positions = [31337 * i % width for i in range(20)]
    written, on_time = [0]*4, [0]*4
    deadlines = set()
    completed = stream.get("completed_per_lane", stream.get("last_round_per_socket"))
    groups = plan.get("sockets", 20) // 20
    visits = [0] * 20
    for r in range(stream["commands"] // 20):
        for j in (0, 7, 14):
            lane = (j-r) % 20
            key = plan["first"] + positions[lane] * 20 + lane
            positions[lane] = (positions[lane] + 1000003) % width
            owner = shard(key.to_bytes(8, "little"), 4)
            written[owner] += 1
            socket = lane + 20 * (visits[lane] % width % groups)
            visits[lane] += 1
            if completed and r < completed[socket]:
                on_time[owner] += 1
            if r % 16:
                deadlines.discard(key)
            else:
                deadlines.add(key)
    expired = [0]*4
    for key in deadlines:
        expired[shard(key.to_bytes(8, "little"), 4)] += 1
    counts = recovered["owner_counts"]
    keys = row["load"]["routing"]["observed_keys"]
    assert counts["keys"] == counts["changed"] == keys
    assert counts["sets"] == written and counts["expired"] == expired
    assert counts["observed_keys"] == counts["persistent"] == [k-e for k, e in zip(keys, expired)]
    if completed is None:
        assert plan["format"] == 1 and "turnover" not in recovered and "sets_in_window" not in counts
        return
    assert counts["sets_in_window"] == on_time
    pages = row["pages_per_owner"]
    assert recovered["turnover"] == dict(pages_per_owner=pages, sets_required_per_owner=pages//3,
                                         in_window=3*min(on_time) >= pages-2,
                                         after_drain=3*min(written) >= pages-2)
    initial = row["traffic"]["load_bytes"]
    assert row["traffic"] == churn_traffic(row["load"], recovered, initial, row["controller_bytes"])
    # Keep the total fixed while moving a page to the wrong controller.
    minimum = [a+b for a, b in zip(initial, row["traffic"]["set_data_bytes"])]
    for phase in ("load", "run"):
        before, after = list(initial), list(minimum)
        damaged = before if phase == "load" else after
        damaged[1] -= 4096
        damaged[2] += 4096
        try:
            churn_traffic(row["load"], recovered, before, after)
        except ValueError:
            continue
        raise AssertionError("accepted a missing controller page")


def saved(stem, rate=3000, seconds=60, sockets=20):
    folder = root/"docs/results"
    path = folder/(stem + ".txt")
    row = json.loads((folder/(stem + ".json")).read_text())
    stream = verify(path, deadlines=True)
    recovery = row["recovered"]
    assert stream.pop("checked") == 0
    assert all(recovery[k] == v for k, v in stream.items())
    plan = stream["live"]
    count = plan["count"]
    assert plan["first"] + count == limit and plan["owners"] == 4 and plan["ttl_ms"] == 100
    assert recovery["checked"] == row["load"]["written"] == count
    population = row["load"]["routing"]["observed_keys"]
    assert population == row["load"]["routing"]["expected_keys"] and sum(population) == count
    assert row["load"]["first"] == plan["first"] and row["load"]["payload_bytes"] == 8192 * count
    assert row["before"]["cache_mib"] == 0
    assert row["pages_per_owner"] == row["load"]["routing"]["pages_per_shard"]
    assert row["reopen_ns"] > 0 and recovery["recovery_scan_ns"] > 0
    assert len(row["recovery_bytes"]) == len(row["controller_bytes"]) == 4
    assert all(n >= 0 and n % 4096 == 0 for n in row["controller_bytes"] + row["recovery_bytes"])
    # The cleaner can publish again between INFO and process loss.
    assert sum(row["controller_bytes"]) >= 4096 * row["before"]["pages_written"]
    for i, size in enumerate(row["controller_bytes"]):
        assert size >= 4096 * (1 + 3 * population[i] + row["load"]["msetnx_by_owner"][i])
    assert row["before"]["checkpoints"] > 0 and row["before"]["storage_refusals"] == 0
    assert stream["commands"] == rate * seconds and stream["deadlines"]["gets"] == rate * seconds * 17 // 20
    assert plan.get("sockets", 20) == sockets
    wide = stem.startswith("wide-live/")
    if stem == "docker-mset-churn":
        assert plan["format"] == 2 and count == 16000
        owners(row, stream)
    if wide:
        assert plan["format"] == (2 if sockets == 20 else 3) and count == 16000
        owners(row, stream)
    if stem.startswith("split-"):
        assert plan["format"] == (2 if sockets == 20 else 3) and count == 800
        assert recovery["turnover"]["after_drain"] and not recovery["turnover"]["in_window"]
        assert stream["deadlines"]["missed_seconds"] == seconds
        owners(row, stream)
    if stem.startswith("turnover-"):
        assert plan["format"] == (2 if stem.startswith("turnover-prefix-") else 1)
        assert count == (800 if rate == 200 else 16000)
        owners(row, stream)
    versions = Versions(count, stream["commands"])
    expired = sum(bool(v and (v-1)//20 % 16 == 0) for v in map(versions.version, range(count)))
    assert expired == recovery["expired"] and count - expired == recovery["persistent"]
    assert expired == versions.coverage(plan["ttl_ms"])["expired"]
    text = path.read_text()
    # Independent forward replay in permutation order for these short traces.
    # This intentionally uses a sparse map in tests only.
    row = fields(next(line for line in text.splitlines() if line.startswith("CHURN ")).split()[1:])
    last = {}
    next_write = list(range(20))
    updated = deadlines = 0
    completes = [0] * sockets
    acknowledgments = [0] * sockets
    per_owner = [0]*4
    for slot, (key, write) in enumerate(requests(count, stream["commands"])):
        lane = slot % 20
        ordinal = (next_write[lane] if write else key) // 20
        if wide and "owner_window" in stream:
            offset = (1000003*ordinal + 31337*lane) % (count // 20)*20 + lane
            per_owner[shard((plan["first"]+offset).to_bytes(8, "little"), 4)] += 1
        if sockets > 20:
            sock = lane + 20 * (ordinal % (sockets // 20))
            if slot // 20 < stream["last_round_per_socket"][sock]:
                completes[sock] += 1
                acknowledgments[sock] += int(write)
        if write:
            last[next_write[lane]] = slot + 1
            next_write[lane] = (next_write[lane] + 20) % count
        else:
            updated += key in last
            deadlines += expires(last.get(key, 0))
    if wide and "owner_window" in stream:
        gates = stream["owner_window"]["owners"]
        assert per_owner == [g["commands"] for g in gates]
        assert recovery["owner_counts"]["sets"] == [g["sets"] for g in gates]
    if sockets > 20:
        assert completes == stream["completed_per_socket"]
        assert acknowledgments == stream["sets_in_window_per_socket"]
    assert updated == row["updated_reads"] and deadlines == row["ttl_reads"]
    assert sum(map(expires, last.values())) == expired
    with tempfile.TemporaryDirectory() as d:
        bad = Path(d)/"changed.txt"
        for before, after in ((f"live_format={plan['format']}", f"live_format={3 if sockets == 20 else 2}"), (" w0=", " missing="),
                              ("LIVE ", "VERSIONS "), ("max_key_bytes=8", "max_key_bytes=256"),
                              ("verify_preload=1", "verify_preload=0"), ("live_first=", "live_first=1")):
            assert before in text
            bad.write_text(text.replace(before, after, 1))
            try:
                verify(bad)
            except (KeyError, ValueError):
                continue
            raise AssertionError(f"accepted altered ledger {before}")
    return recovery


saved("docker-live-churn")
saved("docker-mset-churn")
saved("docker-live-million")
saved("turnover-baseline-2500", 2500)
saved("turnover-baseline-2520", 2520)
saved("turnover-prefix-200", 200)
saved("turnover-prefix-2520", 2520)
saved("turnover-prefix-2500", 2500)
split_runs = []
article = (root/"docs/turnover.md").read_text()
for i, sockets in enumerate((20, 40, 60, 60, 40, 20), 1):
    stem = f"split-{i}-{sockets}"
    result = saved(stem, 600, 20, sockets)
    split_runs.append(result)
    d = result["deadlines"]
    in_time = result["commands"] - d["final_backlog"]
    drain = d["drain_ns"] / 1e9
    sets = result["owner_counts"]["sets_in_window"]
    assert max(sets) < 388 and result["expired"] == 51
    line = (f'| [{i}](results/{stem}.txt) | {sockets} | {in_time:,} | {drain:.2f} | '
            f'{result["commands"]/(result["seconds"] + drain):.1f} | {result["get_p99_ns"]/1e9:.3f} | '
            f'{result["client_peak_kib"]/1024:.1f} | [{sum(sets):,}](results/{stem}.json) | '
            + ' / '.join(map(str, sets)) + ' |')
    assert line in article
assert sum(sum(r["owner_counts"]["sets_in_window"]) for r in split_runs) == 6580
assert sum(r["deadlines"]["gets"] - r["late_gets"] for r in split_runs) == 11

# A complete server refusal preserves a cold-recovery witness. The earlier
# unclassified byte mismatch cannot be used to claim a successful reopen.
folder = root/"docs/results/wide-live"
for label, rejections in (("unexpected", 2), ("busy", 1)):
    failure = list(map(json.loads, (folder/f"{label}-failure.jsonl").read_text().splitlines()))
    assert failure[1]["storage_refusals"] == 0 and failure[1]["rejected_commands"] == rejections
    try:
        verify(folder/f"{label}.txt", deadlines=True)
    except ValueError:
        pass
    else:
        raise AssertionError("interrupted workload qualified")

raw = (folder/"busy.txt").read_bytes()
body, end = raw.rsplit(b"CUT_SHA256 ", 1)
witness = json.loads((folder/"busy.json").read_text())["recovered"]
assert hashlib.sha256(body).hexdigest() == end.decode().strip() == witness["witness_sha256"]
lines = body.decode().splitlines()
plan = fields(lines[0].split())
evidence = [fields(line.split()[1:]) for line in lines if line.startswith("INTERRUPTED ")]
fingerprint = fields(lines[-1].split()[1:])
assert b"".join(fingerprint[f"seed{i}"].to_bytes(8, "little") for i in range(4)).hex() == witness["live"]["seed_sha256"]
assert (plan["clients"], plan["keys"], plan["live_first"]) == (500, 16000, limit - 16000)
cut = prefixes(plan, evidence, sum(line.startswith("WINDOW ") for line in lines))
outstanding = cut.pop("by_owner")  # The archived receipt predates owner attribution.
assert outstanding == [dict(pending_gets=g, pending_sets=s, refusals=f)
                       for g, s, f in ((2, 2, 0), (3, 0, 0), (76, 73, 0), (162, 181, 1))]
for i, row in enumerate(outstanding):
    assert row["pending_sets"] == sum(witness["owner_counts"]["pending_" + k][i]
                                      for k in ("previous", "attempted", "indistinguishable"))
assert cut["pending"] == {int(k): v for k, v in witness["interrupted"]["pending"].items()}
cut["pending"] = {str(k): v for k, v in cut["pending"].items()}
assert cut == witness["interrupted"] and not witness["complete"] and witness["checked"] == 16000
assert cut["refusals"] == [dict(socket=225, slot=89225, operation="GET", reason="inbox_full")]
assert cut["acknowledged_sets"] == 12115 and cut["replies"] == 81359 and cut["unresolved_commands"] == 499
assert witness["pending_attempted"] == 30 and witness["pending_previous"] == 226 and len(cut["pending"]) == 256
# Check every socket's verified prefix by forward enumeration, independent
# of the inverse schedule and the reported GET and SET totals.
visits = [0]*20
replies, writes = [0]*500, [0]*500
by_owner = [0]*4
expected_stop = [dict(pending_gets=0, pending_sets=0, refusals=0) for _ in by_owner]
waiting_set = {}
for slot, (key, writing) in enumerate(requests(16000, 160000)):
    lane, sequence = slot%20, slot//20
    ordinal = visits[lane]%800 if writing else key//20
    sock = lane + 20*(ordinal%25)
    visits[lane] += writing
    if sequence > evidence[sock]["round"]:
        continue
    absolute = limit-16000 + ((1000003*ordinal + 31337*lane)%800)*20 + lane
    owner = shard(absolute.to_bytes(8, "little"), 4)
    if slot == 89225:
        assert (absolute, owner, sock, writing) == (99999989365, 3, 225, False)
    if sequence < evidence[sock]["round"]:
        replies[sock] += 1
        writes[sock] += writing
        by_owner[owner] += writing
    elif slot == 89225:
        expected_stop[owner]["refusals"] += 1
    else:
        expected_stop[owner]["pending_sets" if writing else "pending_gets"] += 1
        if writing:
            waiting_set[owner] = sock
assert expected_stop == outstanding
assert replies == [r["replies"] for r in evidence] and writes == [r["sets"] for r in evidence]
assert by_owner == witness["owner_counts"]["sets"]

# A refusal still occupies a permit at shutdown. Two tickets can fit
# under a limit of one per owner only when the destinations differ.
for owner in (2, 3):
    reduced = [dict(row, pending=0, attempted=0) for row in evidence]
    reduced[waiting_set[owner]] = evidence[waiting_set[owner]]
    try:
        checked = prefixes(dict(plan, owner_window=1), reduced, 0)
    except ValueError as error:
        assert owner == 3 and "exceeds owner window" in str(error)
    else:
        assert owner == 2 and len(checked["pending"]) == 1
        assert checked["by_owner"][2]["pending_sets"] == checked["by_owner"][3]["refusals"] == 1

for pilot in (20, 60, 128):
    row = load(folder, f"pilot-{pilot}", True)
    assert row == saved(f"wide-live/pilot-{pilot}", 16000, 10, 500 if pilot == 128 else pilot)

with redirect_stdout(StringIO()) as rendered:
    rows = report(folder, archived=True)
assert rendered.getvalue().strip() in (root/"docs/owner-window.md").read_text()
for i, (arm, row) in enumerate(zip(ORDER, rows), 1):
    assert row == saved(f"wide-live/{i}-{arm}", 16000, 10, arm if arm in (20, 60) else 500)
    assert row["turnover"]["after_drain"] and not row["turnover"]["in_window"]
    assert row["deadlines"]["missed_seconds"] == 10

# Keep the client count valid for these corruptions so a forged window
# cannot pass solely because the schedule itself replays.
with tempfile.TemporaryDirectory() as scratch:
    out = Path(scratch)/"changed.txt"
    raw = (folder/"3-128.txt").read_text()
    counters = next(line for line in raw.splitlines() if line.startswith("OWNER_WINDOW "))
    record = fields(counters.split()[1:])
    for field, value in (("peak3", 129), ("deferred2", 160001), ("commands0", 0),
                         ("sets3", 100000), ("wait_ns2", 10**19)):
        bad = dict(record, **{field: value})
        out.write_text(raw.replace(counters, "OWNER_WINDOW " + " ".join(f"{k}={v}" for k, v in bad.items())))
        try:
            verify(out)
        except ValueError:
            continue
        raise AssertionError(f"accepted forged owner window counter {field}")
