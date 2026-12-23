# SPDX-License-Identifier: BUSL-1.1
"""Count deadline misses expected if one measured interval were randomly reassigned."""
from bisect import bisect_left
from collections import defaultdict
from fractions import Fraction
import gzip
from hashlib import sha256
import json
from pathlib import Path
import sys

from durable_report import check
from live_stages import REQUEST, ordered
from live_stalls import ORIGIN, ROW, NS
from stream_check import TARGET_NS, verify

PARTS = ("admit", "read", "other", "delivery", "server")


def pairs(groups):
    """For each group size, count all threshold-crossing ordered pairs, including self."""
    sizes = {}
    for group in groups:
        n = len(group)
        check(n > 0, "empty permutation group")
        bucket = sizes.setdefault(str(n), [0, 0, *([0] * len(PARTS))])
        bucket[0] += 1
        bucket[1] += sum(row[0] >= TARGET_NS for row in group)
        for i in range(1, len(PARTS) + 1):
            times = sorted(r[i] for r in group)
            # Fix the remainder of each exchange and count all possible
            # interval assignments that reach the inclusive threshold.
            bucket[i+1] += sum(n - bisect_left(times, TARGET_NS - (r[0] - r[i])) for r in group)
    return sizes


def expectation(sizes, gets, late):
    rows = missed = 0
    values = [Fraction(0) for _ in PARTS]
    for label, bucket in sizes.items():
        n = int(label)
        check(str(n) == label and n > 0 and len(bucket) == 2 + len(PARTS)
              and all(type(k) is int and k >= 0 for k in bucket), "invalid pair counts")
        groups, observed, *counts = bucket
        check(groups and observed <= n*groups, "invalid group population")
        rows += n*groups
        missed += observed
        for i, count in enumerate(counts):
            # Every observed miss is on the diagonal and every observed
            # success excludes at least its own pairing.
            check(observed <= count <= observed + groups*n*(n-1), "invalid pair total")
            values[i] += Fraction(count, n)
    check((rows, missed) == (gets, late), "missing or repeated GETs")
    return values


def record(folder, archived):
    """Use original binary captures. Require the matching published stream and raw hashes."""
    stream = verify(folder/"stream.txt", deadlines=True, timing=True)
    n = stream["commands"]
    check(n <= 262144 and (folder/"stream.txt").read_bytes() == (archived/"stream.txt").read_bytes(),
          "wrong stream for alignment")
    timing = json.loads((archived/"timing.json").read_text())
    tail = timing["tail"]
    check(timing["trial"] == folder.name and tail["digest"] == stream["digest"], "wrong trial")
    with gzip.open(folder/"client.bin.gz", "rb") as f:
        client = f.read(ORIGIN.size + n*ROW.size + 1)
    with gzip.open(folder/"requests.bin.gz", "rb") as f:
        requests = f.read(n*REQUEST.size + 1)
    check(len(client) == ORIGIN.size + n*ROW.size and sha256(client).hexdigest() == tail["client_sha256"]
          and sha256(requests).hexdigest() == tail["requests_sha256"], "different raw timings")
    start, = ORIGIN.unpack_from(client)
    rate = n // stream["seconds"]
    rows = ROW.iter_unpack(memoryview(client)[ORIGIN.size:])
    full, local = defaultdict(list), defaultdict(list)
    totals = [0]*len(PARTS)
    for slot, (r, (sent, end, _, _)) in enumerate(zip(ordered(requests, stream["live"]), rows, strict=True)):
        if r[2] != 1:
            continue
        owner, admitted, issued, submitted, data, _, _, ready = r[4:12]
        due = slot*NS//rate
        check(due <= sent and start+sent <= admitted <= issued <= ready <= start+end
              and ((submitted == data == 0) or issued <= submitted <= data <= ready), "invalid GET timing")
        server, read = ready - admitted, data - submitted
        sample = (end-due, admitted-start-sent, read, server-read, start+end-ready, server)
        for i, value in enumerate(sample[1:]):
            totals[i] += value
        group = slot % 20, owner, bool(submitted)
        full[group].append(sample)
        local[group + (slot//rate,)].append(sample)
    result = dict(trial=folder.name, client_sha256=tail["client_sha256"],
                  requests_sha256=tail["requests_sha256"], totals=totals,
                  minute=pairs(full.values()), second=pairs(local.values()))
    validate(result, timing)
    return result


def validate(result, timing):
    tail = timing["tail"]
    check(result["trial"] == timing["trial"] and all(result[k] == tail[k] for k in
          ("client_sha256", "requests_sha256")), "misidentified alignment")
    obs = tail["observations"]
    admit, read, other, delivery, server = result["totals"]
    check(admit == timing["stages"]["stages"]["GET"]["admit"]["ns"]
          and read == obs["read"]["ns"] and read + other == server == obs["server"]["ns"]
          and admit + delivery == obs["outside"]["ns"], "inconsistent stage totals")
    scheduled = obs["scheduled"]
    return [expectation(result[scope], scheduled["n"], scheduled["late"]) for scope in ("minute", "second")]


def table(paths):
    yield "| Run | Actual late | Admission | Read | Other server | Delivery | All server |"
    yield "|---|---:|---:|---:|---:|---:|---:|"
    for path in paths:
        result = json.loads((path/"alignment.json").read_text())
        timing = json.loads((path/"timing.json").read_text())
        check(result["trial"] == path.name, "different directory")
        full, local = validate(result, timing)
        late = timing["tail"]["observations"]["scheduled"]["late"]
        values = " | ".join(f"{float(m):,.1f} / {float(s):,.1f}" for m, s in zip(full, local, strict=True))
        yield f"| {path.name} | {late:,} | {values} |"


if __name__ == "__main__":
    if sys.argv[1:2] == ["--results"]:
        print("\n".join(table(map(Path, sys.argv[2:]))))
    else:
        _, raw, saved = sys.argv
        print(json.dumps(record(Path(raw), Path(saved)), sort_keys=True))
