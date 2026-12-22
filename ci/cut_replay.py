# SPDX-License-Identifier: BUSL-1.1
"""Reconstruct every durable SET from a partial 20-connection client run."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import struct

import relocation
from cycle_ledger import expires, key_id, layout, value
from durable_report import check

KEYS = 58000
TOTAL = 960000
EARLY, LATE = 37143, 959988
STEPS = ("Data submitted", "First flush submitted", "Descriptor submitted",
         "Final flush submitted", "Final flush complete")
RESULTS = Path(__file__).resolve().parents[1]/"docs/results"


def cases(moves=False):
    if moves:
        for i in range(1,6):
            for pages in ((2,512) if i%2 else (512,2)):
                yield relocation.SLOT, i, pages
        return
    # Alternate which layout goes first. Every case gets a fresh target.
    for slot, points in ((EARLY, range(1,6)), (LATE, (3,5))):
        for point in points:
            two_first = point%2 == 1 if slot == EARLY else point == 5
            for pages in ((2,512) if two_first else (512,2)):
                yield slot, point, pages
    # Repeat the late final-flush pair. Keep the original runs even if
    # other connections had not yet verified all 15 reference writes.
    for pages in (2,512):
        yield LATE, 5, pages


def fingerprint(versions):
    return sha256(struct.pack(f"<{len(versions)}q", *versions)).hexdigest()


def ledger(lanes):
    check(len(lanes) == 20, "missing lane")
    versions = [0]*KEYS
    pending = {}
    for i, row in enumerate(lanes):
        lane, count, puts, active, sent, last = row
        j = i+count*20
        check(all(type(x) is int for x in row) and i == lane and 0 < count <= TOTAL//20
              and last >= (j-20)*62500 and active in (0,1)
              and (not active and sent == 0 or active and j < TOTAL and sent >= max(j*62500,last)),
              "invalid verified prefix")
        # Each block of 20 per-lane sequences contains exactly three
        # writes. Generate them in order so the final overwrite wins.
        offsets = sorted((k-i)%20 for k in (0,7,14))
        expected = 0
        for base in range(0,count,20):
            for d in offsets:
                if base+d < count:
                    slot = i+20*(base+d)
                    versions[key_id(slot,KEYS)] = slot+1
                    expected += 1
        check(expected == puts, "inconsistent SET count")
        if active and count%20 in offsets:
            pending[key_id(j,KEYS)] = j+1
    return versions, pending


def read_client(data):
    lines = data.splitlines()
    lanes = [list(map(int,line.split()[1:])) for line in lines if line.startswith(b"CUT_LANE ")]
    rows = [line.split()[1:] for line in lines if line.startswith(b"CUT_VERSIONS ")]
    versions, pending = ledger(lanes)
    check(len(rows) == 1 and list(map(int,rows[0])) == versions, "client version replay mismatch")
    return lanes, versions, pending


def visible(version):
    return -1 if expires(version) else version


def allowed(i, versions, pending):
    old = visible(versions[i])
    return {old, visible(pending[i])} if i in pending else {old}


def compare(i, got, versions, pending):
    for version in allowed(i, versions, pending):
        if got == (None if version == -1 else value(i,version)):
            return version
    raise ValueError(f"unmatched recovered value at key {i}")


def missing():
    d = json.loads((RESULTS/"gce-pcie-image.json").read_text())
    versions = {i:v for i,v,locations in d["exceptions"] if not locations}
    check(len(versions) == 15 and all(key_id(v-1,KEYS) == i and not expires(v)
                                      for i,v in versions.items()), "bad original loss set")
    return versions


def selection(versions, pending, recovered):
    check(len(recovered) == KEYS and all(x in allowed(i,versions,pending)
                                        for i,x in enumerate(recovered)), "invalid recovered state")
    changes = [[i, v, recovered[i]] for i,v in sorted(pending.items())]
    return dict(versions=fingerprint(versions), recovered=fingerprint(recovered), pending=changes,
                absent=recovered.count(-1), missing_checked=sum(versions[i] == recovered[i] == v
                for i,v in missing().items()))


def outcome(slot, point, versions, pending, recovered):
    i = key_id(slot,KEYS)
    check(pending.get(i) == slot+1 and not expires(slot+1) and not expires(versions[i]),
          "cut SET was acknowledged, missing or expiring")
    old = versions[i]
    check((recovered[i] == old and 1 <= point <= 3) or (recovered[i] == slot+1 and 3 <= point <= 5),
          "target value contradicts the recorded publication point")
    return "new" if recovered[i] == slot+1 else "previous"


def verify(row, case):
    slot, point, pages = case
    check((row["slot"],row["point"],row["pages"]) == case, "wrong case or order")
    owners = layout(KEYS)
    if slot != relocation.SLOT:
        marker = row["marker"]
        times = marker[2:4+point]
        check(len(marker) == 9 and all(type(x) is int for x in marker)
              and 0 <= marker[0] < 4 and marker[1] == owners[key_id(slot,KEYS)]
              and 0 < times[0] and sorted(times) == times and marker[4+point:] == [0]*(5-point),
              "unexpected publication boundary")
    check(row["checked"] == [owners.count(i) for i in range(4)]
          and row["reopen_ns"] > 0 and row["generations"] >= KEYS, "incomplete reopen")
    check(set(row["logs"]) == {"server.log","client","client.log"} and
          all(re.fullmatch("[0-9a-f]{64}",h) for h in row["logs"].values()), "invalid log hashes")
    versions, pending = ledger(row["lanes"])
    recovered = list(map(visible,versions))
    for i, attempted, result in row["state"]["pending"]:
        check(i in pending and pending[i] == attempted and type(result) is int, "wrong pending request")
        recovered[i] = result
    check(row["state"] == selection(versions,pending,recovered), "recovery replay mismatch")
    expected = (relocation.verify(row,versions,pending,recovered) if slot == relocation.SLOT
                else outcome(slot,point,versions,pending,recovered))
    check(row["target"] == expected, "wrong target outcome")


def collect(folder, moves=False):
    for n, case in enumerate(cases(moves),1):
        slot, point, pages = case
        d = folder/f"{n:02d}-{slot}-{point}-{pages}"
        row = json.loads((d/"verified").read_text())
        verify(row,case)
        files = {name:(d/name).read_bytes() for name in row["logs"]}
        check(all(sha256(data).hexdigest() == row["logs"][name] for name,data in files.items()),
              "log hash mismatch")
        markers = [list(map(int,line.split()[1:])) for line in files["server.log"].splitlines()
                   if line.startswith(b"CUT ")]
        check(markers == [[slot,point,*row["marker"]]], "interruption marker mismatch")
        check(read_client(files["client"])[0] == row["lanes"] and
              b"benchmark request failed" in files["client.log"] and
              b"TLS " in files["client.log"], "client witness mismatch")
        if moves:
            check(relocation.inspect(d,pages,row["marker"]) == row["media"], "snapshot changed")
        yield row


def report(rows, moves=False):
    if moves:
        lines = ["| Stop after | Pages | SET replies | Unresolved SETs | Source offset | Destination offset | Reopened from |",
                 "|---|---:|---:|---:|---:|---:|---|"]
    else:
        lines = ["| SET slot | Stop after | Pages | SET replies | Unresolved SETs | Selected value | Original 15 verified |",
                 "|---:|---|---:|---:|---:|---|---:|"]
    logs = set()
    for row, case in zip(rows,cases(moves),strict=True):
        verify(row,case)
        marker = row["logs"]["server.log"]
        check(marker not in logs, "repeated interruption")
        logs.add(marker)
        slot, point, pages = case
        state = row["state"]
        count = sum(lane[2] for lane in row["lanes"])
        if moves:
            info = row["media"]
            dest = row["marker"][6]
            old = info["prior"][0]
            src, = relocation.locations(info,old,row["marker"][3],info["prior"][2])
            copied = f"{dest:,}" if dest in info["copies"] else "—"
            lines.append(f"| {STEPS[point-1]} | {pages} | {count:,} | {len(state['pending'])} | "
                         f"{src:,} | {copied} | {row['target']} |")
            continue
        lines.append(f"| {slot:,} | {STEPS[point-1]} | {pages} | {count:,} | {len(state['pending'])} | "
                     f"{row['target']} | {state['missing_checked']} |")
    return "\n".join(lines)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--relocation", action="store_true", help="check the relocation cases")
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, help="check the original logs and print compact results")
    source.add_argument("--results", type=Path, help="check the saved rows and print a Markdown table")
    args = cli.parse_args()
    if args.collect:
        for record in collect(args.collect,args.relocation):
            print(json.dumps(record,separators=(",",":")))
    else:
        print(report([json.loads(line) for line in args.results.read_text().splitlines()],args.relocation))
