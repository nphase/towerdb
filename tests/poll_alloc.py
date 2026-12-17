# SPDX-License-Identifier: BUSL-1.1
"""Count C++ allocations across eight sequential GETs with 50 ms delayed SPDK reads."""
import argparse
import json
from pathlib import Path
import time

from spdk_group import serve, value
from progress_report import parse

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("output", type=Path)
parser.add_argument("--measure-only", action="store_true")
args = parser.parse_args()
log = args.output / "server"
key = bytes(range(256))
with log.open("x") as f, serve(1, "--initialize", "--trace-progress", "--ring",
                              limit=32, meter=True, stdout=f) as (_, client):
    assert client.set(key, value)
    before = client.info()
    assert before["cache_mib"] == before["meter_mimalloc"] == 0
    elapsed = []
    for _ in range(8):
        start = time.monotonic_ns()
        assert client.get(key) == value
        elapsed.append(time.monotonic_ns() - start)
    after = client.info()
    assert after["async_gets"] - before["async_gets"] == len(elapsed)

trace = parse(log.read_text().splitlines(), 1)
turns = sum(row["turns"] for row in trace)
calls = after["meter_calls"] - before["meter_calls"]
result = dict(get_ns=elapsed, turns=turns, calls=calls,
              requested=after["meter_bytes"]-before["meter_bytes"],
              free_calls=after["meter_frees"]-before["meter_frees"])
print("poll allocation check", result, flush=True)
(args.output / "result").write_text(json.dumps(result) + "\n")
# Allow for the device and client reading different clocks.
assert min(elapsed) >= 45_000_000 and 0 < calls and turns > 0
if not args.measure_only:
    # One allocation per busy turn would swamp the requests and INFO.
    assert calls < turns, "poll loop allocated on every turn"
