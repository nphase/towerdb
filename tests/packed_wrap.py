# SPDX-License-Identifier: BUSL-1.1
"""Require a balanced wrapped log, split replay and checked latency bounds."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys
from unittest.mock import Mock, patch

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from packed_wrap import audit, boundaries, replay_windows, report
from packed_capacity_trial import settle
from settle_cleaning import HOLD_NS

# A two-page end gap can be skipped only when a three-page extent
# has crossed it. A replay window cannot read across that gap.
assert replay_windows(100,68,35,1)=={2}
assert replay_windows(100,30,32,1)==set()
assert replay_windows(100,103,64,1)=={2}
assert replay_windows(100,168,35,2)=={2}
assert replay_windows(100,168,35,3)==set()
assert replay_windows(100,66,35,1)=={2,3}
assert replay_windows(100,66,32,1)==set()

with redirect_stdout(StringIO()) as tables:
    original,expected,log,ledger,series = report(sys.argv[1])
doc = (root/"docs/packed-wrap.md").read_text()
parts = tables.getvalue().strip().split("\n\n")
assert len(parts)==4 and all(t in doc for t in parts)


def reject(label,fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"accepted invalid {label}")


# Two idle samples with different counters cannot count as settled.
quiet = {f"reactor_{i}_{k}":v for i,owner in enumerate(original["settlement"]["quiet"])
         for k,v in owner.items()}
quiet.update(scale_reclaim=1,pack_reclaim=1,ring_start_pct=95)
busy = dict(quiet,reactor_0_ring_cleanup_pending=1)
prior = dict(quiet)
prior["reactor_0_pages_written"] -= 1
client = Mock()
client.info.side_effect = (prior,quiet,quiet)
with patch("packed_capacity_trial.time") as timer:
    timer.monotonic_ns.side_effect = (0,0,50_000_000,50_000_000+HOLD_NS,50_000_000+2*HOLD_NS)
    final,q = settle(client,original["keys"],busy)
    assert final==quiet and q["quiet"]==q["confirmed"]==original["settlement"]["quiet"]
    assert q["stop"][0]["ring_cleanup_pending"]==1 and client.info.call_count==3
    assert [call.args[0] for call in timer.sleep.call_args_list]==[.05,HOLD_NS/1e9,HOLD_NS/1e9]
    timer.monotonic_ns.side_effect = (0,600*10**9)
    reject("drain timeout",settle,client,original["keys"],busy)
reject("unpacked cleanup",settle,client,original["keys"],dict(quiet,pack_reclaim=0))


for path,delta in (
    (("pages",),1),(("verified","get_p99_ns"),1),(("verified","checked"),-1),
    (("load_io","bytes_written",0),-4096),(("open_io","bytes_read",3),1),
    (("final_io","bytes_written",2),4096),(("final_io","num_read_ops",1),-1),
    (("loaded",2,"ring_retired_pages"),1),(("reopened",0,"keys"),-1),
    (("reopened",0,"commit_generations"),-1),(("replay",0,"windows"),3),
    (("settlement","stop",2,"pages_written"),10000000),(("settlement","quiet",1,"inflight"),1),
    (("settlement","confirmed",0,"ring_data_pages"),1),(("settlement","elapsed_ns"),-10**12),
    (("cleaning",3,"ring_async_commits"),1),(("cleaning",1,"ring_packed_pages_saved"),10**7),
    (("cleaning",0,"ring_limit_hits"),1),(("cleaning",3,"ring_async_extents"),10**7)
):
    bad = deepcopy(original)
    obj = bad
    for key in path[:-1]:
        obj = obj[key]
    obj[path[-1]] += delta
    reject(path,audit,bad,expected,log)

# A mutually consistent pair of end snapshots still has to conserve pages.
for key in ("ring_wraps","ring_relocated_pages","ring_retired_pages"):
    bad = deepcopy(original)
    for group in (bad["loaded"],bad["settlement"]["quiet"],bad["settlement"]["confirmed"]):
        group[0][key] += 100000
    reject(key,audit,bad,expected,log)

upper,windows = deepcopy(series)
first,last = boundaries(expected,ledger,upper,windows)
windows[first-1]["backlog"] = 1
windows[last-1]["backlog"] = 10000
new_first,new_last = boundaries(expected,ledger,upper,windows)
assert new_first<first and new_last>last
upper[0][0] += 1
reject("scheduled page count",boundaries,expected,ledger,upper,windows)
