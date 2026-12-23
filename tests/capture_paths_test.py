# SPDX-License-Identifier: BUSL-1.1
"""Check interval clipping, FIFO carry-in and a failed comparison with two complete traces."""
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from capture_paths import Gaps, Row, inspect, replay, stopped, tables
from read_interval_report import capture_tables, compare


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent evidence")


gaps = Gaps([(5, 10), (1, 3), (12, 20)])
assert [gaps.until(i) for i in (0, 1, 2, 3, 5, 7, 10, 11, 12, 21)] == [0, 0, 1, 2, 2, 4, 7, 7, 7, 15]
assert gaps.elapsed(2, 13) == 7 and gaps.elapsed(3, 5) == 0
reject(Gaps, [(1, 5), (4, 8)])

# Two consecutive GETs on a busy lane, 1 ms apart. Both start late.
# A measured 500 us gap in the first shifts the second by 500 us too.
first = Row(20, 1, 1200000, 0, 1200000, 0, 1300000, 1400000, 2600000, 2,
            1400000, 2500000, 1300000, 1400000, 1700000, 2200000)
second = Row(40, 1, 2600000, 0, 2700000, 0, 2800000, 2900000, 3700000, 2,
             2900000, 3600000, 2800000, 2900000, 0, 0)
test = replay([first, second], 20000)
assert test["peak"]["commands"] == 2 and test["peak"]["carry"] == 200000
assert test["actual"]["p99"] == 1700000 and test["without_wait"]["p99"] == 1400000
assert test["without_gaps"]["p99"] == 1200000 and test["no_dispatch"]["p99"] == 1500000
reject(replay, [first, second._replace(previous=2500000)], 20000)
reject(replay, [first._replace(get=0)], 20000)

folder = root/"docs/results/reclaim-reads/live-capture"
# Dropping the failed trial must not turn a late controller sample into a pass.
reject(compare, folder, "FGGF")
trials = stopped(folder)
assert [t["missed"] for t in trials] == [37, 64, 124, 150]
assert [t["late"] for t in trials] == [70597, 122490, 629864, 1443417]
assert trials[2]["rpc_end_ns"] == 90671451083
results = [inspect(folder/t["trial"]/"stream.txt") for t in trials if "capture" in t]
prepared, inline = results
assert prepared["actual"]["late"] == 847 and prepared["long"] == 0
assert inline["long"] == 27967 and inline["inherited"] == 27922 and inline["direct"] == 313
assert inline["peak"]["commands"] == 633 and inline["peak"]["elapsed"] == 3326441824
doc = (root/"docs/live-capture.md").read_text()
for lines in (capture_tables(trials), tables(results)):
    for table in "\n".join(lines).split("\n\n"):
        assert table in doc

short = folder.with_name("live-capture-short")
reject(compare, short, "FGGFGFFG")
trials = stopped(short)
assert len(trials) == 6 and all(t["missed"] == 16 for t in trials)
assert sum(t["overrun_ns"] > 0 for t in trials) == 5
assert sum(t["late"] for t in trials) == 210106
short_results = [inspect(short/t["trial"]/"stream.txt") for t in trials if "capture" in t]
assert short_results[1]["peak"]["carry"] > 0
assert "\n".join(tables(short_results)) in doc
