# SPDX-License-Identifier: BUSL-1.1
"""Reopen completed PCIe trials and check bytes and PTTL against their original client ledgers."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import time

from cycle_ledger import replay
from cycle_report import space_arm, wire_order
from durable_report import check
from wire_hosts import same_pair
from wire_report import verify


def validate(rows, results):
    check([r["case"] for r in rows] == wire_order("pcie-ahead") and len(results) == len(rows),
          "incomplete recovery schedule")
    same_pair(rows, required=True)
    for row, observed in zip(rows, results, strict=True):
        verify(row)
        model, _, digest = replay(row)
        count = row["plan"]["keys"]
        expired = sum(m["expired"] for m in model)
        check(not row["CAPACITY"]["refused"] and row["digest"] == digest and row["model"] == model,
              "wrong recovery ledger")
        check(observed["case"] == row["case"] and observed["slot"] == row["info"]["scratch_slot"]
              and observed["digest"] == digest and observed["reopened"] >= row["reopened"]
              and observed["checked_by_owner"] == [m["initial"] for m in model]
              and observed["absent"] == expired and observed["persistent"] == count-expired
              and observed["scan_ns"] > 0 and observed["rebind_ns"] > 0,
              "wrong recovered state")


def recheck(rows, args):
    from cycle_trial import verify_versions
    from spdk_group import env, serve
    pci, reset = args.scratch_pci, args.scratch_rebind
    check(pci and re.fullmatch(r"[a-f0-9]{4}:[a-f0-9]{2}:[a-f0-9]{2}\.[0-7]", pci)
          and reset and reset.is_absolute() and reset.is_file() and os.access(reset, os.X_OK)
          and os.environ.get("TOWER_SCRATCH_SERIAL") and args.certs, "missing isolated PCIe fixture")
    env["TOWER_PASSWORD"] = os.environ["TOWER_PASSWORD"]
    check([r["case"] for r in rows] == wire_order("pcie-ahead"), "unexpected slot order")
    same_pair(rows, required=True)
    for row in rows:
        verify(row)
        check(row["CAPACITY"]["refused"] == 0, "refused writes")
        events, versions, digest = replay(row)
        check(digest == row["digest"] and events == row["model"], "changed client ledger")
        arm = space_arm(row["case"])
        scratch = dict(arm, pci=pci, serial=os.environ["TOWER_SCRATCH_SERIAL"])
        # No initialization or foreground writes. The ordinary ring server
        # may still perform maintenance. Fence every new attachment.
        begin = time.monotonic_ns()
        subprocess.run([reset, pci], check=True, timeout=60, stdout=subprocess.DEVNULL)
        reset_ns = time.monotonic_ns()-begin
        with serve(4, "--ring", limit=16384, startup=180, scratch=scratch,
                   mtls=("127.0.0.1", args.certs)) as (_, client):
            info = client.info()
            check(info["scratch_descriptor_pages"] == arm["rotation"] and not info["cache_mib"] and
                  info["scratch_device_pages"] == row["info"]["scratch_device_pages"] and
                  info["commit_generations"] >= row["reopened"] and not info["reclaim_probes"],
                  "unexpected reopen settings or generation")
            start = time.monotonic_ns()
            counts = verify_versions(client, versions, True)
            scan_ns = time.monotonic_ns()-start
            expired = sum(m["expired"] for m in events)
            check(counts == row["verified_by_owner"], "missing owner")
        yield dict(case=row["case"], slot=arm["slot"], digest=digest,
                   reopened=info["commit_generations"], checked_by_owner=counts,
                   persistent=len(versions)-expired, absent=expired, scan_ns=scan_ns, rebind_ns=reset_ns)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("schedule", type=Path)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--results", type=Path)
    mode.add_argument("--scratch-pci")
    cli.add_argument("--scratch-rebind", type=Path)
    cli.add_argument("--certs", type=Path)
    args = cli.parse_args()
    rows = [json.loads(line) for line in args.schedule.read_text().splitlines()]
    if args.results:
        results = [json.loads(line) for line in args.results.read_text().splitlines()]
        validate(rows, results)
        print(f'{len(results)} cold reopens, {sum(r["persistent"] for r in results):,} persistent, '
              f'{sum(r["absent"] for r in results):,} absent')
    else:
        results = []
        for result in recheck(rows, args):
            print(json.dumps(result, separators=(",", ":")), flush=True)
            results.append(result)
        validate(rows, results)
