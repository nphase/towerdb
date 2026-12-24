# SPDX-License-Identifier: BUSL-1.1
"""Account for expiry deletions across an otherwise idle four-controller cold scan."""
import json
import re
import subprocess
import time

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


def live_start(folder, witness, opts, counters, result):
    """Verify the actual values before any process can clean or expire them."""
    import offline_live
    before = counters()
    started = time.monotonic_ns()
    report = offline_live.scan(witness, folder/"stream.txt", kind="set", source=opts["nvme_set"],
                               shards=4, keys=opts["limit"], prefix=("taskset", "-c", "2"))
    elapsed = time.monotonic_ns()-started
    after = counters()
    check(before["bytes_written"] == after["bytes_written"] == [0]*4 and report["digest"] == result["digest"],
          "unexpected offline writes or different workload")
    # Keep the receipt even if the subsequent online restart or its audit fails.
    report.update(target_writes=after["bytes_written"], elapsed_ns=elapsed,
                  read_bytes=[b-a for a, b in zip(before["bytes_read"], after["bytes_read"])],
                  read_ops=[b-a for a, b in zip(before["num_read_ops"], after["num_read_ops"])])
    (folder/"offline.json").write_text(json.dumps(report, sort_keys=True)+"\n")
    return dict(start=[{k: row[k] for k in ("generation", "pages", "indexed")}
                       for row in report["owners"]], offline=report)


def cut_start(folder, witness, counters, kind, source, owners, keys, *, replacement=False):
    """Save the stopped receipt even if restart or comparison subsequently fails."""
    import offline_live
    before = counters()
    report = offline_live.scan(witness, cut=folder/"stream.txt", kind=kind, source=source,
                               shards=owners, keys=keys, index="dense", prefix=("taskset", "-c", "2"))
    after = counters()
    check(before["bytes_written"] == after["bytes_written"] == [0]*4, "unexpected offline write")
    report.update(target_writes=after["bytes_written"],
                  read_bytes=[b-a for a, b in zip(before["bytes_read"], after["bytes_read"])],
                  read_ops=[b-a for a, b in zip(before["num_read_ops"], after["num_read_ops"])])
    name = "offline-replacement.json" if replacement else "offline-cut.json"
    with (folder/name).open("x") as out:
        print(json.dumps(report, sort_keys=True), file=out)
    return report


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
    if "offline" in audit:
        import offline_live
        receipt = audit["offline"]
        rows = receipt["owners"]
        offline_live.validate(rows, 4, receipt["checked"], receipt["commands"], receipt["ttl_ms"])
        check(receipt["target_writes"] == [0]*4 and
              [r["persistent"] for r in rows] == counts["persistent"] and
              [r["retained"] + r["absent"] for r in rows] == counts["expired"] and
              all(all(r[k] == a[k] for k in ("generation", "pages", "indexed"))
                  for r, a in zip(rows, start)), "offline and online recovery disagree")
    for i, (a, b) in enumerate(zip(start, end)):
        deleted = a["indexed"] - b["indexed"]
        # One candidate per synchronous expiry turn, one tombstone page
        # and one commit descriptor. No writer or cleaning in this phase.
        check(0 <= deleted <= counts["expired"][i] and b["indexed"] == counts["persistent"][i]
              and b["generation"] - a["generation"] == b["pages"] - a["pages"] == deleted
              and written[i] == 8192*deleted, "unexplained change on owner " + str(i))
