# SPDX-License-Identifier: BUSL-1.1
"""Measure continuous schedule preparation on a scratch filesystem without connecting to a server."""
import argparse
from dataclasses import asdict
import json
from pathlib import Path
import tempfile

from sparse_epoch_report import Plan, ROOT, check, table
from continuous import prepare
from sparse_epochs import receipt

PLAN = Plan(100_000_000_000,8,90)
ARCHIVE = ROOT/"docs/results/continuous/preparation.json"


def run(scratch):
    with tempfile.TemporaryDirectory(dir=scratch) as folder:
        path = Path(folder)/"predictions"
        with path.open("x+b") as out,tempfile.TemporaryFile("w+",dir=folder) as journal:
            prepare(PLAN,out,journal,scratch=folder)
            journal.seek(0)
            rows = [json.loads(line) for line in journal]
        return dict(plan=asdict(PLAN),bytes=path.stat().st_size,sha256=receipt(path,0,0)["sha256"],
                    intervals=rows)


def report(result):
    p = PLAN
    check(result["plan"]==asdict(p) and len(result["intervals"])==p.epochs
          and result["bytes"]==80+8*p.epochs*p.operations and len(bytes.fromhex(result["sha256"]))==32,
          "inconsistent preparation plan")
    previous = 0
    summary = []
    for i,r in enumerate(result["intervals"]):
        check(r["epoch"]==i and 0<r["changed"]<p.operations and previous<r["index_bytes"]
              and 0<=r["hits"]<=r["queries"]<=p.operations-r["changed"]
              and (r["queries"]>0)==(r["lookup_ns"]>0)==bool(i)
              and 0<=r["lookup_ns"]<r["prepare_ns"],"inconsistent preparation sample")
        previous = r["index_bytes"]
        cost = f'{r["lookup_ns"]/r["queries"]/1e3:.3f}' if i else "–"
        summary.append([i,r["changed"],previous,r["queries"],r["hits"],cost,f'{r["prepare_ns"]/1e9:.3f}'])
    check(summary[0][2]<8*1024**2<previous,"index did not cross configured cache size")
    table(["Interval","Projected changed IDs","Index B","Lookups","Hits","Mean lookup µs","Preparation s"],
          summary)


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--scratch",type=Path,help="generate a fresh plan here and print its JSON measurements")
    args = cli.parse_args()
    if args.scratch:
        print(json.dumps(run(args.scratch),sort_keys=True,indent=2))
    else:
        report(json.loads(ARCHIVE.read_text()))
