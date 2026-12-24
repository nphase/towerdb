# SPDX-License-Identifier: BUSL-1.1
"""Compare the original and two replacement sets after the same acknowledged traffic."""
import json
from pathlib import Path
import re
import sys

from durable_report import check
from insert_report import churn_traffic
from recovery_audit import validate as validate_writes
from route_capacity import LIMIT
from stream_check import verify


def validate(rows, stream):
    check(len(rows) == 3, "expected the source and both replacement sets")
    source, ordinary, rotated = rows
    check("replacement" not in source, "missing source")
    pages = source["pages_per_owner"]
    seen = set()
    replay = {k: v for k, v in stream.items() if k != "checked"}
    keys = source["load"]["routing"]["observed_keys"]
    for i, row in enumerate(rows):
        state, audit = row["recovered"], row["audit"]
        check(row["load"] == source["load"] and row["before"] == source["before"]
              and row["controller_bytes"] == source["controller_bytes"]
              and row.get("mset_load") == source.get("mset_load")
              and row["load"]["first"] + sum(keys) == LIMIT, "different timed workload")
        check(all(state[k] == v for k, v in replay.items()) and state["checked"] == sum(keys)
              and state["owner_counts"]["keys"] == keys and state["recovery_scan_ns"] > 0 and
              row["reopen_ns"] > 0, "wrong client or incomplete recovery")
        check(state == dict(source["recovered"], recovery_scan_ns=state["recovery_scan_ns"])
              and row["reopen_pct"] == 95 and audit == source["audit"], "recovery changed")
        check(row["traffic"] == churn_traffic(row["load"], state, row["traffic"]["load_bytes"],
                                              row["controller_bytes"]), "traffic mismatch")
        validate_writes(audit, row["recovery_bytes"], state["owner_counts"])
        reserved = 512 if i == 2 else 0
        check(row["pages_per_owner"] == pages and row["geometry"] == dict(
              nvme_set_members=4, nvme_shard_pages=pages, nvme_namespace_pages=pages+reserved,
              nvme_set_pages=4*(pages+reserved), reserved=reserved), "namespace size")
        if i == 0:
            continue
        target = row["replacement"]
        ids = [target["id"], *target["members"]]
        check(len(ids) == len(set(ids)) == 5 and not seen.intersection(ids)
              and all(re.fullmatch("[0-9a-f]{32}", uid) and int(uid, 16) for uid in ids),
              "replacement reused an identity")
        seen.update(ids)
        files = target["files"]
        check(files == ordinary["replacement"]["files"] and len(files) == 4 and
              len(target["installed"]) == 4 and target["reserved"] == reserved, "image mismatch")
        for j, (image, before) in enumerate(zip(files, audit["start"])):
            commit = "format=TOWERR02 generation={generation} pages={pages} indexed={indexed}".format(**before)
            check(image["commit"] == commit and image["id"] == j and image["bytes"] == pages * 4096
                  and re.fullmatch("[0-9a-f]{64}", image["sha256"]), "manifest mismatch")
            # At most two pages of wrap padding can be skipped on a ring.
            data = target["installed"][j] - (3 if reserved else 2) * 4096
            check(data % 4096 == 0 and 0 <= before["pages"] - data//4096 <= 2,
                  "invalid restored data length")
    check(all(b-a == 4096 for a, b in zip(ordinary["replacement"]["installed"],
                                         rotated["replacement"]["installed"])), "guard page count")


def load(directory):
    stream = directory/"stream.txt"
    rows = []
    for name in ("", "O", "R"):
        path = directory/name
        if (path/"stream.txt").exists():
            check((path/"stream.txt").read_bytes() == stream.read_bytes(), "workload changed")
        rows.append(json.loads((path/"verified.json").read_text()))
    return rows, verify(stream, deadlines=True)


def report(rows, stream):
    validate(rows, stream)
    print("| Layout | Installed bytes | Index entries before expiry | Entries after | Bytes on reopen |")
    print("|---|---:|---:|---:|---:|")
    for name, row in zip(("Source", "Ordinary", "Rotated"), rows):
        installed = sum(row["replacement"]["installed"]) if "replacement" in row else 0
        before, after = [sum(s["indexed"] for s in row["audit"][k]) for k in ("start", "end")]
        print(f'| {name} | {installed:,} | {before:,} | {after:,} | {sum(row["recovery_bytes"]):,} |')


if __name__ == "__main__":
    folder = Path(sys.argv[1]) if len(sys.argv) > 1 else (
        Path(__file__).resolve().parents[1]/"docs/results/mset-restore")
    report(*load(folder))
