# SPDX-License-Identifier: BUSL-1.1
"""Compare the inverse schedule with ordered SETs and check the saved client logs."""
import json
from pathlib import Path
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"tools"))
from live_cut import classify, prefixes
from live_schedule import Versions, turnover, writes as lane_writes
from stream_check import fields, split_live, verify
from cycle_ledger import expires, key_id, requests, shard
sys.path.insert(0, str(root/"ci"))
from insert_report import churn_traffic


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

def split_prefix(keys, sockets):
    # Forward simulation of uneven, truncated socket streams. Give each
    # socket an independent completion cutoff, including an empty prefix.
    commands = keys * 30
    rounds = commands // 20
    schedule = Versions(keys, commands)
    ledger = {f"{k}{i}": 0 for k in "carw" for i in range(sockets)}
    stream = {f"{k}{i}": 0 for k in ("gets", "sets") for i in range(sockets)}
    seen = [0] * 20
    expected = [0] * keys
    for slot, (key, writing) in enumerate(requests(keys, commands)):
        r, lane = divmod(slot, 20)
        ordinal = (seen[lane] % (keys//20)) if writing else key//20
        sock = lane + 20 * (ordinal % (sockets//20))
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

def interrupted(sockets, pause):
    """Forward ledger with uneven partitions, independent cuts and repeated wraps."""
    keys, rate, seconds = 140, 1580, 6
    plan = dict(keys=keys, clients=sockets, rate=rate, seconds=seconds, read_seconds=pause)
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
                position = seen[lane] % 7
                seen[lane] += 1
            else:
                position = key_id(slot, keys) // 20
            socket = lane + 20 * (position % (sockets//20))
            row = rows[socket]
            offset = (position * 1000003 + 31337 * lane) % 7 * 20 + lane
            if r >= (socket+1) * rounds // sockets:
                if row["round"] == rounds:
                    row.update(round=r, pending=int(socket % 4 != 1))
                    if row["pending"] and writing:
                        row["attempted"] = pending[offset] = slot+1
                continue
            row["replies"] += 1
            if writing:
                latest[offset] = slot + 1
                visits[offset] += 1
                row["sets"] += 1
    schedule = Versions(keys, (seconds-pause)*rate)
    cut = prefixes(plan, rows, 0)
    assert pending and cut["pending"] == pending and sum(visits) == cut["acknowledged_sets"]
    for i in range(keys):
        assert schedule.history(i, cut["prefix"], interrupted=True) == (latest[i], visits[i], visits[i])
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

for sockets, pause in ((20, 0), (20, 2), (40, 0), (60, 0)):
    interrupted(sockets, pause)

limit = 100_000_000_000
for commands in (16_000 * 72 * 3600, 10_000_000 * 604800):
    schedule = Versions(limit, commands)
    assert sum(schedule.counts) == 3 * commands // 20
    coverage = schedule.coverage(100)
    for sockets in (40, 60):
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
    for slot, (key, write) in enumerate(requests(count, stream["commands"])):
        lane = slot % 20
        if sockets > 20:
            ordinal = (next_write[lane] if write else key) // 20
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
