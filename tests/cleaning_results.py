# SPDX-License-Identifier: BUSL-1.1
"""Check all restored images, the measured counters and the two runtime idle checks."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from cleaning_report import earliest_cleaning, report, validate
from command_timing import report as commands, totals


def read(name):
    return [json.loads(line) for line in (repo/"docs/results"/name).read_text().splitlines()]


def reject(row, data, name, wrong):
    prior = data[name]
    data[name] = wrong
    try:
        validate(row)
    except ValueError:
        pass
    else:
        raise AssertionError(f"invalid {name} accepted")
    finally:
        data[name] = prior


idle = read("docker-cleaning-idle.jsonl")
assert [r["runtime"] for r in idle] == ["native", "seastar"]
for r in idle:
    assert r["verified"] == 1023 and r["commits"] == 256 and r["observed_ns"] > 0
    assert r["pages"] == 1 + 146 + 1 + r["commits"] + 6*r["verified"]

data = read("docker-cleaning.jsonl")
assert [r["case"] for r in data] == ["cycle-match-" + arm for arm in
                                       ("s75", "s95", "m75a", "m95a", "m95b", "m75b")]
assert earliest_cleaning(data[0]) == 764333333
assert earliest_cleaning(data[2]) == 22203333333
assert earliest_cleaning(data[3]) is None
doc = (repo/"docs/cleaning.md").read_text()
with redirect_stdout(StringIO()) as table:
    report(data)
assert table.getvalue().strip() in doc
for group in (data[:2], data[2:]):
    assert all(r["status"] == 0 and not any(r["verify_writes"]) for r in group)
    assert len({r["digest"] for r in group}) == 1
    assert len({r["before"]["pages_read"] for r in group}) == 1

paced = read("docker-cleaning-pause.jsonl")
assert [r["case"] for r in paced] == ["cycle-match-" + arm for arm in
                                       ("free1", "pause1", "pause2", "free2")]
with redirect_stdout(StringIO()) as table:
    report(paced, pacing=True)
assert table.getvalue().strip() in doc
for r in paced:
    assert r["status"] == 0 and not any(r["verify_writes"])
    assert r["seed"] == data[2]["seed"] and r["digest"] == data[2]["digest"]
    assert r["opening"] == data[2]["opening"]
    assert r["before"]["pages_read"] == data[2]["before"]["pages_read"]
reject(paced[1], paced[1]["end"], "reclaim_pause_us", 0)

r = data[0]
for item, key in [(r["before"], "pages_written"), (r["end"], "checkpoints"),
                  (r["seed"]["written"], 0), (r["seed"]["initial"][0], "groups"),
                  (r["opening"]["bytes_written"], 0), (r["closed"]["bytes_written"], 2),
                  (r["checked"], 3), (r["model"][1], "writes"), (r["windows"][0], "blocked_ns"),
                  (r["end"]["owners"][2], "expiry_commits"), (r["plan"], "verify_preload")]:
    reject(r, item, key, item[key] + 1)
reject(r, r["owner_watch"][0], "last", 0)
reject(r, r["LOAD"], "drain_ns", 0)
reject(r, r["restored"], 0, r["restored"][1])
reject(r, r["seed"]["uuids"], 1, r["seed"]["uuids"][0])
reject(r, r["opening"]["bytes_read"], 1, r["closed"]["bytes_read"][1])
reject(r, r, "digest", "0"*64)
# A control where the cleaner did run cannot stand in for one where it did not.
for row, wrong in ((data[0], 95), (data[1], 75)):
    row["before"]["ring_start_pct"] = wrong
    reject(row, row["end"], "ring_start_pct", wrong)


timed = read("docker-command-timing.jsonl")
assert [r["case"] for r in timed] == ["cycle-match-time75", "cycle-match-time95"]
with redirect_stdout(StringIO()) as table:
    commands(timed)
assert table.getvalue().strip() in doc
for r, baseline in zip(timed, (data[0], data[3])):
    assert r["status"] == 0 and r["digest"] == baseline["digest"]
    assert r["seed"] == baseline["seed"] and r["opening"] == baseline["opening"]
    assert r["before"]["pages_read"] == baseline["before"]["pages_read"]
    assert totals(r, r["plan"]["seconds"] * 10**9)[0] == r["plan"]["seconds"] - 1
assert totals(timed[1], 20*10**9)[0] == 19
# One owner in the pilot still had a pending expiration at the last INFO.
pilot = timed[0]
assert [o["keys"] - (m["initial"] - m["expired"]) for o, m in
        zip(pilot["end"]["owners"], pilot["model"])] == [0, 0, 1, 0]
assert pilot["verify_writes"] == [0, 0, 8192, 0]
assert not any(timed[1]["verify_writes"])
assert totals(timed[1], 60*10**9)[1][:3] == [178130, 135181, 211]
reject(pilot, pilot["owner_timing"], 1, [])
reject(pilot, pilot["owner_timing"][0][0], 3, 10**9)
