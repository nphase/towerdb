# SPDX-License-Identifier: BUSL-1.1
"""Check two disjoint resident index runs before reporting simultaneous population."""
import argparse
from pathlib import Path
import re
from durable_report import check

HALF = 50_000_000_000
PHASES = ("start", "populated", "verified", "release")
FIELDS = ("epoch_ms", "first", "keys", "partitions", "workers", "bytes", "rss_kib",
          "anon_kib", "swap_kib", "checked", "misses", "checksum")


def parse(text, first):
    times, exported = [], []
    for line in text.splitlines():
        if line.startswith("RESIDENT "):
            _, name, *metrics = line.split()
            check(len(times) < 4 and name == PHASES[len(times)], "wrong phase")
            check(len(metrics) == len(FIELDS) and
                  all(re.fullmatch(field + "=[0-9]+", value) for field, value in zip(FIELDS, metrics)),
                  "unexpected counters")
            row = {k: int(v) for k, v in (f.split("=") for f in metrics)}
            check(row["first"] == first and row["keys"] == HALF and row["partitions"] == 50000
                  and row["workers"] == 16, "range or topology")
            check(row["bytes"] == (0 if name == "start" else 15 * HALF), "slot bytes")
            check(row["rss_kib"] >= row["anon_kib"] > 0 and not row["swap_kib"], "residency")
            check(row["anon_kib"] * 1024 >= row["bytes"], "insufficient anonymous RSS")
            if name in ("verified", "release"):
                check(row["checked"] == HALF and row["misses"] == 50000, "incomplete lookup")
                # Sum the three-page, alternating-TTL packed offsets independently.
                total_ids = HALF * (2 * first + HALF - 1) // 2
                expected = total_ids * 12288 + HALF * (2 + (2 << 52)) + (HALF // 2) * (1 << 54)
                check(row["checksum"] == expected % (1 << 64), "address checksum")
            else:
                check(row["checked"] == row["misses"] == row["checksum"] == 0, "early counters")
            check(not times or row["epoch_ms"] > times[-1], "non-monotone phase clock")
            times.append(row["epoch_ms"])
            exported.append(line)
    check(len(times) == 4 and times[-1] - times[-2] >= 119000, "incomplete resident hold")
    check([x for x in text.splitlines() if x.startswith("RESIDENT_EXIT_")] == ["RESIDENT_EXIT_0"],
          "worker failed")
    return times, exported + ["RESIDENT_EXIT_0"]


def report(a, b):
    results = [parse(data, first) for data, first in [(a, 0), (b, HALF)]]
    overlap = min(t[3] for t, _ in results) - max(t[1] for t, _ in results)
    check(overlap > 0, "no overlap between fully populated ranges")
    print(f"Population overlap from guest wall clocks: {overlap / 1000:.3f} seconds")
    return [lines for _, lines in results]


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("a", type=Path)
    cli.add_argument("b", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    outputs = report(args.a.read_text(), args.b.read_text())
    if args.save:
        for i, lines in enumerate(outputs):
            (args.save / f"resident-100b-{i}.txt").write_text("\n".join(lines) + "\n")
