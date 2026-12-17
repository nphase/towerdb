# SPDX-License-Identifier: BUSL-1.1
"""Reconcile accepted versions, cleaner moves, publication counts and page writes."""
import argparse
from pathlib import Path

from durable_report import check


def parse(lines):
    expected = [f"export-queue-{runtime}-{policy}-paced-{trigger}"
                for runtime in ("native-4", "native-1", "seastar-1")
                for policy, trigger in (("clean", 94), ("clean", 90), ("commit", 90), ("commit", 94))]
    fields = {"layout", "runtime", "owners", "checked", "resumed", "before_clean", "trigger",
              "pages", "generations", "cleanings", "relocated", "paced", "acked", "refused",
              "joined", "older", "final_ack", "unresolved", "survived", "verified", "restored",
              "export_writes", "export_unmaps"}
    rows, name, reserve = [], None, None
    for line in lines:
        if line.startswith("RUN "):
            check(name is None and len(rows) < len(expected), "extra run or missing result")
            _, name, rate, workload = line.split()
            check(name == expected[len(rows)] and (rate, workload) == ("0", "recovery"), "run order")
            continue
        if not line.startswith(("RESERVE ", "DENSE ")):
            continue
        check(name is not None, "result outside run")
        kind, *items = line.split()
        row = {}
        for item in items:
            key, value = item.split("=")
            check(key not in row, "duplicate counter")
            row[key] = value if key in ("runtime", "layout") else int(value)
        if kind == "RESERVE":
            check(reserve is None and set(row) == {"runtime", "layout", "extra", "early", "limit"},
                  "reserve counters")
            reserve = row
            continue
        check(set(row) == fields, "missing or unknown counters")
        owner = row["owners"]
        mode, engine, trigger = row["layout"], row["runtime"], row["trigger"]
        check(name == f"export-queue-{engine}-{owner}-{mode}-paced-{trigger}", "wrong configuration")
        check((reserve is not None) == (owner == 1), "missing or unexpected reserve")
        if reserve is not None:
            check(reserve["runtime"] == engine and reserve["layout"] == mode and
                  0 <= reserve["early"] <= reserve["extra"] and
                  0 <= reserve["limit"] <= reserve["extra"] // 16, "cleaner bounds")
            row.update(reserve)
        check(row["acked"] + row["refused"] == 33280 and 0 <= row["refused"] < 28672 and
              0 <= row["older"] <= row["refused"] and 0 < row["joined"] < row["acked"] and
              0 <= row["paced"] <= row["acked"] - row["joined"], "write accounting")
        check(row["checked"] == 162475 and 0 < row["resumed"] <= 162475 - row["before_clean"]
              and row["before_clean"] >= 0 and bool(row["before_clean"]) == (mode == "commit"),
              "read accounting")
        writes = row["acked"] - 4608
        check(0 < row["relocated"] <= 4 * row["cleanings"] and
              (writes + 7) // 8 <= row["generations"] - row["cleanings"] <= writes and
              row["pages"] == row["generations"] + 3 * (writes + row["relocated"]),
              "write amplification")
        check(row["verified"] == row["restored"] == 4608 and
              row["export_writes"] == row["export_unmaps"] == 0 and row["final_ack"] in (0, 1)
              and 0 <= row["survived"] <= row["unresolved"] == 15, "crash outcome")
        rows.append(row)
        name = reserve = None
    check(len(rows) == len(expected) and name is None, "incomplete comparison")
    return rows


def report(rows):
    print("| Runtime | Owners | Reads | Trigger | Refused | Relocated | Cleaner commits | Pages written | Engine WA |")
    print("|---|---:|---|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        ratio = row["pages"] * 4096 / ((row["acked"] - 4608) * 8468)
        print(f"| {row['runtime']} | {row['owners']} | {row['layout']} | {row['trigger']}% | "
              f"{row['refused']} | {row['relocated']:,} | {row['cleanings']:,} | "
              f"{row['pages']:,} | {ratio:.2f}× |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("log", type=Path)
    report(parse(cli.parse_args().log.read_text().splitlines()))
