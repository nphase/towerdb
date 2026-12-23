# SPDX-License-Identifier: BUSL-1.1
"""Reject impossible send priority counts and check both sides of a socket visit."""
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from due_sends_report import Progress, report, table
from live_capture import Row
from stream_check import check_send_policy, fields, verify


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent priority evidence")


base = root/"docs/results/reclaim-reads"
failed = base/"due-timeout"
pair = report(failed, "GT")
doc = (root/"docs/due-sends.md").read_text()
assert "\n".join(table(pair)) in doc
assert all(t["sets"] == 5400 and t["keys"] == 16000 and t["missed"] == 16 for t in pair)
assert "moved" not in pair[0] and pair[1]["moved"] == dict(turns=2116, doubles=457, gets=2248, sets=325)
reject(report, failed, "GF")

source = (failed/"2-T/stream.txt").read_text()
plan = fields(source.splitlines()[0].split())
for change in (dict(poll_workers=1), dict(clients=40), dict(prepare_depth=15),
               dict(live_format=3), dict(owner_sockets=1), dict(due_sends=1)):
    reject(check_send_policy, dict(plan, **change))
line, = [s for s in source.splitlines() if s.startswith("DUE_SENDS ")]
with TemporaryDirectory() as tmp:
    log = Path(tmp)/"stream.txt"
    for old, new in [(" due_sends=2", ""), (line+"\n", ""), (line, line+"\n"+line),
                     ("gets0=1123", "gets0=1122"), ("turns1=1060", "turns1=1060 turns1=1060"),
                     ("sets1=158", "sets2=158"), ("doubles0=234", "doubles0=-1"),
                     # Preserve the sum but exceed one worker's scheduled mix or cap.
                     (line, line.replace("turns0=1056 doubles0=234", "turns0=644 doubles0=646")),
                     (line, line.replace("turns0=1056", "turns0=3590").replace("sets0=167", "sets0=2701")),
                     (line, line.replace("turns0=1056", "turns0=21234").replace("gets0=1123", "gets0=21301"))]:
        assert old in source
        log.write_text(source.replace(old, new, 1))
        reject(verify, log)
    # Both workers can legitimately complete without ever reordering.
    log.write_text(source.replace(line, "DUE_SENDS " + " ".join(f"{k}=0" for k in fields(line.split()[1:]))))
    assert not any(verify(log)["due_sends"].values())

progress = Progress(10000)
get = Row(0, 1, 0, 0, 50000, 0, 300000, 301000, 620000, 3,
          301000, 551000, 551000, 620000, 0, 0)
progress.observe(get, None, dict(data=100))
# Gap of the same length, but before completion of the request write.
put = get._replace(slot=1, get=0, written=600000)
progress.observe(put, None, {})
assert progress.totals() == dict(gets=1, sets=1, ready=1, ready_ns=250000, blocked=0,
                                 get_ns=319000, set_ns=20000, get_gaps=1, set_gaps=0,
                                 long=0, inherited=0, reads=0)
reject(progress.observe, get._replace(written=400000), None, {})
