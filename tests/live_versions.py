# SPDX-License-Identifier: BUSL-1.1
"""Compare the inverse schedule with ordered SETs and check the saved client logs."""
import json
from pathlib import Path
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"tools"))
from live_schedule import Versions, turnover
from stream_check import fields, verify
from cycle_ledger import expires, requests, shard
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

limit = 100_000_000_000
for commands in (16_000 * 72 * 3600, 10_000_000 * 604800):
    schedule = Versions(limit, commands)
    assert sum(schedule.counts) == 3 * commands // 20
    coverage = schedule.coverage(100)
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
    completed = stream.get("completed_per_lane")
    for r in range(stream["commands"] // 20):
        for j in (0, 7, 14):
            lane = (j-r) % 20
            key = plan["first"] + positions[lane] * 20 + lane
            positions[lane] = (positions[lane] + 1000003) % width
            owner = shard(key.to_bytes(8, "little"), 4)
            written[owner] += 1
            if completed and r < completed[lane]:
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


def saved(stem, rate=3000):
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
    assert stream["commands"] == rate * 60 and stream["deadlines"]["gets"] == rate * 51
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
    for slot, (key, write) in enumerate(requests(count, stream["commands"])):
        if write:
            lane = slot % 20
            last[next_write[lane]] = slot + 1
            next_write[lane] = (next_write[lane] + 20) % count
        else:
            updated += key in last
            deadlines += expires(last.get(key, 0))
    assert updated == row["updated_reads"] and deadlines == row["ttl_reads"]
    assert sum(map(expires, last.values())) == expired
    with tempfile.TemporaryDirectory() as d:
        bad = Path(d)/"changed.txt"
        for before, after in ((f"live_format={plan['format']}", "live_format=3"), (" w0=", " missing="),
                              ("LIVE ", "VERSIONS "), ("max_key_bytes=8", "max_key_bytes=256"),
                              ("verify_preload=1", "verify_preload=0"), ("live_first=", "live_first=1")):
            assert before in text
            bad.write_text(text.replace(before, after, 1))
            try:
                verify(bad)
            except (KeyError, ValueError):
                continue
            raise AssertionError(f"accepted altered ledger {before}")


saved("docker-live-churn")
saved("docker-live-million")
saved("turnover-baseline-2500", 2500)
saved("turnover-baseline-2520", 2520)
saved("turnover-prefix-200", 200)
saved("turnover-prefix-2520", 2520)
saved("turnover-prefix-2500", 2500)
