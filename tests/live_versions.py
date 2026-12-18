# SPDX-License-Identifier: BUSL-1.1
"""Compare the inverse schedule with ordered SETs and check the saved client logs."""
import json
from pathlib import Path
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"tools"))
from live_schedule import Versions
from stream_check import verify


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


for n in (20, 40, 100, 7820):
    for commands in (20, 320, 400, 460, n * 19):
        compare(n, commands)

limit = 100_000_000_000
for commands in (16_000 * 72 * 3600, 10_000_000 * 604800):
    schedule = Versions(limit, commands)
    assert sum(schedule.counts) == 3 * commands // 20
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

# If stride and lane size share a factor, the next coprime must be used.
assert Versions(20 * 1000003, 160).version(20) == 141


def saved(stem):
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
    assert row["load"]["routing"]["observed_keys"] == row["load"]["routing"]["expected_keys"]
    assert row["before"]["checkpoints"] > 0 and row["before"]["storage_refusals"] == 0
    assert stream["commands"] == 180000 and stream["deadlines"]["gets"] == 153000
    versions = Versions(count, stream["commands"])
    expired = sum(bool(v and (v-1)//20 % 16 == 0) for v in map(versions.version, range(count)))
    assert expired == recovery["expired"] and count - expired == recovery["persistent"]
    text = path.read_text()
    with tempfile.TemporaryDirectory() as d:
        bad = Path(d)/"changed.txt"
        for before, after in (("live_format=1", "live_format=2"), (" w0=", " missing="),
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
