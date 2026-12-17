# SPDX-License-Identifier: BUSL-1.1
"""Verify the saved multi-controller workloads and device write totals."""
import json
from pathlib import Path
import sys
import tempfile

from durable_report import check
repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "tools"))
from stream_check import fields, verify


def validate(row):
    case, layout, run = row["case"].split("-")
    check(case == "set" and layout in ("ring", "banks"), "case")
    with tempfile.TemporaryDirectory() as work:
        log = Path(work) / "client"
        log.write_text(row["client"])
        summary = verify(log)
    lines = row["client"].splitlines()
    plan = fields(lines[0].split())
    check(plan["seconds"] == 6 and plan["rate"] == 16000 and plan["keys"] == 2400
          and plan["churn_ms"] == 100 and plan["poll_workers"] == 2, "set plan")
    result = row["result"]
    if result is None:
        check(row["case"] == "set-banks-0", "incomplete restore")
    else:
        check(result["layout"] == layout and result["checked"] == result["restored"] == plan["keys"]
              and all(result[k] == v for k, v in summary.items() if k != "checked"),
              "replay evidence")
        a, b, c = (result[k] for k in ("writes", "reopened", "installed"))
        src, dst = ["scratch", "disk2"], [f"disk{i}" for i in range(3, 7)]
        names = set(src + dst + ["disk7"])
        for stage in (a, b, c):
            check(set(stage) == names and stage["disk7"] == 0 and
                  all(n >= 0 and n % 4096 == 0 for n in stage.values()), "device accounting")
        check(all(0 < a[k] <= b[k] == c[k] for k in src) and
              all(a[k] == b[k] == 0 < c[k] for k in dst), "unexpected device writes")
        check(sum(a.values()) == 4096 * result["pages_written"] and
              sum(b.values()) - sum(a.values()) == 4096 * result["reopen_pages"]
              and 0 < result["checkpoints"] < result["commits"] <= result["pages_written"],
              "server accounting")
    parsed = dict(case=row["case"], plan=plan, checked=result["checked"] if result else 0)
    for name in ("GET", "SET", "CAPACITY", "LOAD"):
        parsed[name] = fields(next(line.split()[1:] for line in lines if line.startswith(name + " ")))
    return parsed


def table(rows):
    print("| Run | Format | GET p99 µs | GET p99.9 ms | SET p99 µs | Late GETs | Reopened | Restored |")
    print("|---|---|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        t = validate(row)
        _, layout, run = row["case"].split("-")
        count = "—" if row["result"] is None else f'{t["checked"]:,}'
        late = sum(fields(line.split()[1:])["late"] for line in row["client"].splitlines()
                   if line.startswith("WINDOW "))
        print(f'| {run} | {layout} | {t["GET"]["p99_ns"]/1000:,.1f} | {t["GET"]["p999_ns"]/1e6:,.3f} | '
              f'{t["SET"]["p99_ns"]/1000:,.1f} | {late:,} | {count} | {count} |')


if __name__ == "__main__":
    table(map(json.loads, (repo / "docs/results/docker-nvme-set.jsonl").read_text().splitlines()))
