# SPDX-License-Identifier: BUSL-1.1
"""Export a stopped scratch schedule and check its cold backups on another kernel."""
import argparse
from contextlib import closing, redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import time

from cycle_ledger import expires, key, layout, replay, value
from cycle_report import WIRE_SUITES, space_arm
from durable_report import check
from network import Client, serve
from wire_hosts import marker, same_pair
from wire_report import report as verify_schedule

SNAPSHOT = Path(__file__).resolve().parents[1] / "tools/snapshot.py"
KEYS = 16384
PAGES = 32768


def transfer(operation, src, dst, ctl, env=None):
    begin = time.monotonic_ns()
    subprocess.run([sys.executable, "-B", SNAPSHOT, operation, src, dst, "--towerctl", ctl,
                    "--keys", str(KEYS), "--shards", "4"], env=env, check=True, timeout=180,
                   stdout=sys.stderr)
    return time.monotonic_ns() - begin


def describe(folder, row):
    body = (folder/"data/manifest.json").read_bytes()
    m = json.loads(body)
    check(m["shards"] == 4 and m["keys"] == KEYS and len(m["files"]) == 4, "backup layout")
    generations = []
    for i, f in enumerate(m["files"]):
        check(f["id"] == i and f["bytes"] == PAGES * 4096 and
              f["commit"].startswith("format=TOWERR02 generation="), "unexpected shard")
        generations.append(int(f["commit"].split()[1].split("=")[1]))
    check(min(generations) > 0 and sum(generations) >= row["reopened"], "stale backup")
    return dict(case=row["case"], slot=row["info"]["scratch_slot"],
                generations=generations, manifest=hashlib.sha256(body).hexdigest())


def selection(row):
    # The scratch binary maps an explicit region name to each slot.
    # Do not let a large-control image silently select a narrow backup.
    suite = WIRE_SUITES[row["case"]]
    slot = row["info"]["scratch_slot"]
    if suite == "pcie":
        check(1 <= slot <= 8, "wrong base trial slot")
        return str(slot)
    check(suite == "pcie-maintenance", "wrong cold restore schedule")
    arm = space_arm(row["case"])
    check(arm["slot"] == slot and arm["pages"] == PAGES*4, "wrong maintenance image")
    return arm["region"]


def export(rows, args):
    check(re.fullmatch(r"[a-f0-9]{4}:[a-f0-9]{2}:[a-f0-9]{2}\.[0-7]", args.pci or "")
          and os.environ.get("TOWER_SCRATCH_SERIAL"), "dedicated test controller required")
    root = args.bundle
    root.mkdir(mode=0o700)
    salt = secrets.token_bytes(32)
    records = []
    for row in rows:
        slot = str(row["info"]["scratch_slot"])
        elapsed = transfer("backup-pcie", "trtype:PCIe traddr:" + args.pci, root/slot,
                           args.ctl, dict(os.environ, TOWER_SCRATCH_SLOT=selection(row)))
        records.append(dict(describe(root/slot, row), export_ns=elapsed))
    receipt = json.dumps(dict(salt=salt.hex(), server=marker(salt).hex(), records=records),
                         sort_keys=True).encode()
    (root/"receipt.json").write_bytes(receipt)
    print(hashlib.sha256(receipt).hexdigest())


def replay_files(row, db):
    _, versions, digest = replay(row)
    check(digest == row["digest"], "client ledger")
    by_owner = layout(len(versions))
    lanes = [[k for k, s in enumerate(by_owner) if s == owner] for owner in range(4)]
    check(list(map(len, lanes)) == row["verified_by_owner"], "owner counts")
    # Use one existing key per owner. Only change the restored files.
    edits = {ids[0]: b"post-restore-" + secrets.token_bytes(32) for ids in lanes}
    for attempt in range(2):
        with serve(str(db), shards=4, keys=KEYS, pages=PAGES, reactor=True, ring=True) as (port, proc), \
                closing(Client(port)) as client:
            for lane in lanes:
                for start in range(0, len(lane), 32):
                    ids = lane[start:start+32]
                    got = client("MGET", *(key(k) for k in ids))
                    wanted = [edits[k] if attempt and k in edits else
                              None if expires(versions[k]) else value(k, versions[k]) for k in ids]
                    check(got == wanted, "restored value or expiry mismatch")
            if not attempt:
                for k, data in edits.items():
                    check(client("SET", key(k), data) == b"+OK", "restore mutation failed")
                proc.kill()
                check(proc.wait(15) == -signal.SIGKILL, "expected file server loss")
    return dict(checked_per_open=len(versions), expired=sum(map(expires, versions)), changes=len(edits),
                digest=digest)


def restore(rows, args):
    receipt = (args.bundle/"receipt.json").read_bytes()
    check(hashlib.sha256(receipt).hexdigest() == args.expected, "unexpected receipt")
    source = json.loads(receipt)
    pair = dict(server=source["server"], client=marker(bytes.fromhex(source["salt"])).hex())
    same_pair([dict(kernels=pair)], required=True)
    for row, record in zip(rows, source["records"], strict=True):
        folder = args.bundle/str(row["info"]["scratch_slot"])
        check(record == dict(describe(folder, row), export_ns=record["export_ns"]), "wrong image")
        with tempfile.TemporaryDirectory() as name:
            dest = Path(name)/"restore"
            duration = transfer("restore", folder, dest, args.ctl)
            result = replay_files(row, dest/"data/db")
            print(json.dumps(dict(record, **result, kernels=pair, receipt=args.expected, restore_ns=duration),
                             separators=(",", ":")), flush=True)


def validate(rows, receipts):
    same_pair(receipts, required=True)
    check(len(rows) == len(receipts) == 8 and len({r["manifest"] for r in receipts}) == 8 and
          len({r["receipt"] for r in receipts}) == 1, "incomplete cold backup schedule")
    for row, r in zip(rows, receipts):
        check(r["case"] == row["case"] and r["slot"] == row["info"]["scratch_slot"]
              and r["digest"] == row["digest"] and r["checked_per_open"] == row["checked"]
              and r["expired"] == sum(e["expired"] for e in row["model"]) and r["changes"] == 4
              and min(r["export_ns"], r["restore_ns"]) > 0 and len(r["generations"]) == 4
              and min(r["generations"]) > 0 and sum(r["generations"]) >= row["reopened"]
              and all(re.fullmatch("[0-9a-f]{64}", r[k]) for k in ("receipt", "manifest")),
              "inconsistent cold restore")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("towerd", help="file server used by the restore test")
    cli.add_argument("ctl")
    cli.add_argument("schedule", type=Path)
    cli.add_argument("bundle", type=Path)
    cli.add_argument("--pcie-maintenance", action="store_true")
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--pci")
    mode.add_argument("--expected")
    args = cli.parse_args()
    check(__debug__, "test requires assertions")
    rows = list(map(json.loads, args.schedule.read_text().splitlines()))
    with redirect_stdout(io.StringIO()):
        verify_schedule(rows, "pcie-maintenance" if args.pcie_maintenance else "pcie", separate=True)
    (export if args.pci else restore)(rows, args)
