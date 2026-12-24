# SPDX-License-Identifier: BUSL-1.1
"""Check bounded batch admission against the committed generation and controller totals."""
from pathlib import Path
import sys

from compact_report import check, rows, table
from capacity_plan import trigger

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/batch-pressure.jsonl"


def verify(records):
    expected = [(pct, concurrent, runtime, pace)
                for concurrent in (False, True) for pct in (95, 75)
                for runtime in (False, True) for pace in (runtime, not runtime)]
    check([(r["pct"], r["gets"] > 0, r["seastar"], r["pace"]) for r in records] == expected,
          "wrong set of batch trials")
    for r in records:
        check(all(type(r[k]) is bool for k in ("trim", "pace", "seastar")) and
              all(type(v) is int and v >= 0 for k, v in r.items()
                  if k not in ("versions", "trimmed", "trim", "pace", "seastar")), "invalid counter")
        groups, refused, versions = r["batches"], r["refused"], r["versions"]
        check(r["trim"] is False and r["trimmed"] == [0, 0, 0] and r["checked"] == 120 and
              groups + refused == 200 and len(versions) == 20 and
              all(type(v) is int and 0 <= v <= 10 for v in versions) and
              sum(v > 0 for v in versions) <= groups <= sum(versions),
              "batch replies inconsistent with recovered versions")
        c, runs, extra = r["cleanings"], r["runs"], r["extra"]
        check(r["commits"] == groups + c and r["limit"] <= runs <= extra <= min(16*runs, c)
              and bool(r["max_extra_ns"]) == bool(runs) and (r["pace"] or not extra),
              "inconsistent cleanup work")
        check(r["written"] % 4096 == 0 and r["reads"] >= 1200 + r["gets"],
              "inconsistent target counters")
        data = r["written"]//4096 - r["commits"]
        retired = 360 + data - r["pages"]
        # Only 3-page records. The 510-page span needs no wrap padding.
        check(data >= 18*groups and data % 3 == retired % 3 == 0 and
              360 <= r["pages"] < trigger(512, r["pct"]) and
              3*c <= retired <= 12*c and (360+data)//510 == r["wraps"],
              "cannot account for committed pages")
        check(r["ns"] > 0 and ((r["gets"] and 0 < r["p99_ns"] <= r["max_ns"]) or
                               r["gets"] == r["p99_ns"] == r["max_ns"] == 0), "invalid reader timings")


def report(path=ARCHIVE):
    records = rows(path)
    verify(records)
    for concurrent in (False, True):
        table(["Owner", "Start", "Pacing", "ACKs", "Refused", "Extra slices", "Longest extra µs",
               "Writer ms", "GETs", "GET p99 µs", "Recovered"],
              [("Seastar" if r["seastar"] else "Native", f'{r["pct"]}%', "on" if r["pace"] else "off",
                r["batches"], r["refused"], r["extra"], f'{r["max_extra_ns"]/1000:.1f}',
                f'{r["ns"]/1e6:.2f}', r["gets"], f'{r["p99_ns"]/1000:.1f}' if concurrent else "—",
                r["checked"]) for r in records if bool(r["gets"]) == concurrent])


if __name__ == "__main__":
    report(Path(sys.argv[1]) if len(sys.argv) > 1 else ARCHIVE)
