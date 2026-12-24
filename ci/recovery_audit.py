# SPDX-License-Identifier: BUSL-1.1
"""Account for expiry deletions across an otherwise idle four-controller cold scan."""
import json
import re
import subprocess

from durable_report import check

LINE = re.compile(rb"owner=(\d+) format=TOWERR02 generation=(\d+) pages=(\d+) indexed=(\d+)")


def inspect(opts, counters):
    """Called only while the service is stopped on the disposable target."""
    before = counters()["bytes_written"]
    raw = subprocess.check_output(["taskset", "-c", "2", "./towerctl", "verify-set",
                                   opts["nvme_set"], "4", str(opts["limit"])], timeout=90)
    rows = []
    for i, line in enumerate(raw.splitlines()):
        m = LINE.fullmatch(line)
        check(m and int(m[1]) == i, "wrong owner or format in offline replay")
        rows.append(dict(generation=int(m[2]), pages=int(m[3]), indexed=int(m[4])))
    check(len(rows) == 4 and counters()["bytes_written"] == before, "missing owner or offline write")
    return rows


def snapshot(info):
    return {k: info[k] for k in ("keys", "pages_written", "checkpoints", "commit_generations",
                                 "expiry_budget", "storage_refusals", "ring_start_pct")}


def record(folder, audit, written, stopped, recovered, **context):
    # A failed audit must survive destruction of the private controllers.
    # Never promote the failed scan to a verified result.
    try:
        check(stopped == written, "late recovery writes")
        validate(audit, written, recovered["owner_counts"])
    except ValueError as error:
        failure = dict(error=str(error), audit=audit, recovery_bytes=written,
                       stopped_bytes=stopped, recovered=recovered, **context)
        (folder/"audit-failure.json").write_text(json.dumps(failure, sort_keys=True)+"\n")
        raise


def validate(audit, written, counts):
    start, end, state = audit["start"], audit["end"], audit["state"]
    check(len(start) == len(end) == len(written) == 4 and state["ring_start_pct"] == 95 and
          state["expiry_budget"] == 1, "unexpected recovery configuration")
    check(state["checkpoints"] == 0, "cleaning during cold verification")
    check(state["storage_refusals"] == 0, "recovery storage refusal")
    check(state["keys"] == sum(counts["persistent"]), "recovery key count at INFO")
    check(state["commit_generations"] == sum(o["generation"] for o in end), "late recovery commit")
    check(state["pages_written"] * 4096 == sum(written), "recovery page count at INFO")
    for i, (a, b) in enumerate(zip(start, end)):
        deleted = a["indexed"] - b["indexed"]
        # One candidate per synchronous expiry turn, one tombstone page
        # and one commit descriptor. No writer or cleaning in this phase.
        check(0 <= deleted <= counts["expired"][i] and b["indexed"] == counts["persistent"][i]
              and b["generation"] - a["generation"] == b["pages"] - a["pages"] == deleted
              and written[i] == 8192*deleted, "unexplained change on owner " + str(i))
