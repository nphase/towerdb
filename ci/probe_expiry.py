# SPDX-License-Identifier: BUSL-1.1
"""Retain the failing PX request and bracket clock changes within its client interval."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re

from clock_bounds import bounds
from cycle_ledger import expires, key_id, requests
from cycle_report import probe_queue_order
from durable_report import check

MS = 1_000_000


def collect(folder, log):
    path = folder/probe_queue_order(True)[0]
    errors = [l for l in log.read_text().splitlines() if l.startswith("latency: ")]
    check(len(errors) == 1 and "GET premature expiry" in errors[0], "wrong client failure")
    data = {k: int(v) for k, v in re.findall(r"(\w+)=([0-9]+)", errors[0])}
    end = data.pop("client_end_ns")
    start = end-data["set_to_reply_ns"]
    samples = json.loads((path/"clocks").read_text())
    bounds(samples)
    base = samples[0][1]//MS*MS
    # Retain phase within a millisecond and remove absolute wall times.
    near = [[a-start, t-base, b-start] for a, t, b in samples
            if start-15*MS <= a <= end+15*MS]
    origin = int((path/"client").read_text().split("SCHEDULE_NS ")[1])
    return dict(case=path.name, failure="premature expiry", request=data, samples=near,
                set_ns=start-origin, checked=0, sha256={k: sha256((path/k).read_bytes()).hexdigest()
                                                    for k in ("client", "clocks")})


def inspect(row):
    d = row["request"]
    check(row["case"] == probe_queue_order(True)[0] and row["failure"] == "premature expiry"
          and row["checked"] == 0 and d["ttl_ms"] == 100 and not d["prior_miss"],
          "wrong expiry capture")
    check(set(row["sha256"]) == {"client", "clocks"} and
          all(re.fullmatch(r"[a-f0-9]{64}", s) for s in row["sha256"].values()), "invalid hashes")
    put, get = d["version"]-1, 20*d["seq"]+d["lane"]-1
    check(0 <= put < get < 960000 and 1 <= d["lane"] <= 20 and expires(put+1)
          and key_id(put, 7820) == d["key_id"] == key_id(get, 7820), "wrong request schedule")
    matches = [(s, w) for s, (k, w) in enumerate(requests(7820, get+1)) if s >= put and k == d["key_id"]]
    check(matches[0] == (put, True) and matches[-1] == (get, False) and
          not any(w for _, w in matches[1:]), "wrong version")
    span, inner = d["set_to_reply_ns"], d["ack_to_get_ns"]
    check(0 < inner <= span < 99*MS and d["client_wall_ms"] >= 100
          and row["set_ns"] >= put*62500 and row["set_ns"]+span >= get*62500, "invalid client intervals")
    samples = row["samples"]
    check(all(a <= b and b <= c for (a, _, b), (c, _, _) in zip(samples, samples[1:]))
          and samples[0][2] < 0 and samples[-1][0] > span, "wrong sample order")
    # SET reply can be no later than end-inner. GET send can be no earlier
    # than start+inner. Use only samples strictly inside both limits.
    inside = [(a, t, b) for a, t, b in samples if span-inner < a <= b < inner]
    jump = bounds(inside)["forward_ns"]
    check(jump > 0 and span+jump >= 100*MS, "no matching clock movement")
    # For illustration project the last pre-send sample to the send time
    # with a constant clock offset. This phase is an assumption.
    a, t, b = [s for s in samples if s[2] <= 0][-1]
    phase = (t-b) % MS
    return phase, span, inner, jump


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, nargs=2, metavar=("DIRECTORY", "LOG"))
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    row = collect(*args.collect) if args.collect else json.loads(args.results.read_text())
    result = inspect(row)
    if args.collect:
        print(json.dumps(row, indent=2))
    else:
        print("phase_ns=%d outer_ns=%d inner_ns=%d forward_ns=%d" % result)
