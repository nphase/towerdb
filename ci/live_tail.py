# SPDX-License-Identifier: BUSL-1.1
"""Rank individual latency components without adding or subtracting percentiles."""
from collections import defaultdict
import gzip
from hashlib import sha256
import json
from pathlib import Path
import sys

from durable_report import check
import live_stages
from live_misses import OUTSIDE, verify_misses
from live_stalls import ORIGIN, ROW, NS
from owner_watch import EVENT, HEADER
from slow_chain import FLOOR
from stream_check import TARGET_NS, verify


def stats(samples):
    samples.sort()
    size = len(samples)
    check(size > 0 and samples[0] >= 0, "missing or negative component")
    return dict(n=size, ns=sum(samples), p99=samples[size-1-size//100], maximum=samples[-1],
                late=sum(t >= TARGET_NS for t in samples), long=sum(t >= FLOOR for t in samples))


def rank(stream, client, requests, misses=None):
    plan = stream["live"]
    count = plan["commands"]
    check(count == stream["commands"] <= 262144 and len(client) == ORIGIN.size + count * ROW.size,
          "wrong client recording")
    rate = count // stream["seconds"]
    start, = ORIGIN.unpack_from(client)
    samples = defaultdict(list)
    previous = [0]*20
    behind = 0
    publications = {}
    client_rows = ROW.iter_unpack(memoryview(client)[ORIGIN.size:])
    for j, (r, (sent, end, _, _)) in enumerate(zip(live_stages.ordered(requests, plan),
                                                  client_rows, strict=True)):
        lane = j % 20
        due = j * NS // rate
        last = previous[lane]
        prior = max(0, last - due)
        previous[lane] = end
        owner, admitted, issued, submitted, data, flush, desc, ready = r[4:12]
        check(due + prior <= sent and start + sent <= admitted <= issued <= ready <= start + end,
              "client and owner clocks disagree")
        if r[2] == 2:
            # All members share the same data, flush and descriptor completions.
            # Count the publication once even if it serves eight SETs.
            check(issued <= submitted <= data <= flush <= desc <= ready, "invalid SET boundaries")
            key = owner, ready
            before, *stages = publications.get(key, r[7:11])
            check(tuple(stages) == r[8:11], "mismatched shared publication")
            publications[key] = min(before, submitted), data, flush, desc
            continue
        check(not (flush or desc) and (not (submitted or data) or issued <= submitted <= data <= ready),
              "invalid GET boundaries")
        scheduled, rtt, server = end-due, end-sent, ready-admitted
        queue = issued - (r[16] or admitted)
        read = data-submitted
        check(0 <= queue <= server-read, "overlapping queue and read")
        if misses is not None and scheduled >= TARGET_NS:
            spans = {k: b-a for k, a, b in live_stages.spans(r, due, sent, end, start, last)}
            outside = [spans.get(k, 0) for k in OUTSIDE]
            check(sum(outside) == rtt-server, "unbalanced late reply")
            misses.append([j, prior, sent-due-prior, queue, read, server-queue-read, *outside])
        behind += scheduled >= FLOOR and 5*prior >= 4*scheduled
        for name, duration in (("scheduled", scheduled), ("prior", prior), ("dispatch", sent-due),
                               ("rtt", rtt), ("server", server), ("queue", queue),
                               ("outside", rtt-server), ("read", read), ("other_server", server-queue-read)):
            samples[name].append(duration)
        if submitted:
            samples["submitted_read"].append(read)
    for (_, ready), (submit, data, flush, desc) in publications.items():
        samples["set_data"].append(data-submit)
        samples["set_flush"].append(flush-data)
        samples["descriptor"].append(desc-flush)
        samples["final_flush"].append(ready-desc)
    return dict(digest=stream["digest"], prior_dominated=behind,
                observations={k: stats(v) for k, v in samples.items()})


def validate(stream, stages, result):
    if "event_counts" in result:
        counts, size = result["event_counts"], result["stride"]
        check(len(counts) == stream["live"]["owners"] and size in (4 << 20, 64 << 20)
              and all(type(n) is int and 0 <= n <= (size-HEADER.size)//EVENT.size for n in counts),
              "invalid owner event totals")
    obs = result["observations"]
    check(stages["digest"] == stream["digest"] == result["digest"], "different workload")
    gets, sets = stages["commands"]["GET"], stages["commands"]["SET"]
    check(gets == stream["deadlines"]["gets"] and gets+sets == stream["commands"],
          "missing recorded requests")
    publications = obs["set_data"]["n"]
    check(0 < publications <= sets <= 8*publications, "invalid group count")
    for k in ("set_data", "set_flush", "descriptor", "final_flush"):
        check(obs[k]["n"] == publications, "incomplete publication")
        phase = {"set_data": "data", "set_flush": "flush"}.get(k, k)
        check(obs[k]["ns"] <= stages["stages"]["SET"][phase]["ns"] <= 8*obs[k]["ns"],
              "publication duration disagrees with SET members")
    for k in ("scheduled", "prior", "dispatch", "rtt", "server", "queue", "outside", "read", "other_server"):
        check(obs[k]["n"] == gets, "incomplete read population")
    if "submitted_read" in obs:
        check(0 < obs["submitted_read"]["n"] <= gets and
              all(obs["submitted_read"][k] == obs["read"][k] for k in ("ns", "late", "long", "maximum")),
              "read submissions disagree with GET data intervals")
    for row in obs.values():
        n, late = row["n"], row["late"]
        check(0 <= row["long"] <= late <= n and 0 <= row["p99"] <= row["maximum"] <= row["ns"]
              and row["ns"] <= n*row["maximum"] and row["long"]*FLOOR <= row["ns"]
              and late*TARGET_NS <= row["ns"] and (late <= n//100) == (row["p99"] < TARGET_NS),
              "inconsistent percentile or deadline")
    times = {k: v["ns"] for k, v in obs.items()}
    timing, reads = stream["timing"], stages["stages"]["GET"]
    gaps = stages["target_gap_ns"]
    check(0 <= gaps <= stages["duration_ns"] and (gaps == 0) == (stages["target_gaps"] == 0),
          "inconsistent storage target gaps")
    counters = [v for phases in stages["stages"].values() for v in phases.values()]
    check(all(0 <= c["wait_target"] <= c["wait"] and 0 <= c["target"] <= c["ns"] for c in counters)
          and sum(c["wait"] for c in counters) == stages["blocked_ns"], "unbalanced prior reply waits")
    check(times["scheduled"] == times["dispatch"] + times["rtt"]
          and times["prior"] == timing["blocked_ns"] == stages["blocked_ns"]
          and times["dispatch"] == timing["dispatch_ns"]
          and times["rtt"] == sum(v["ns"] for k, v in reads.items() if k != "pacing")
          and times["rtt"] == times["server"] + times["outside"]
          and times["server"] == times["queue"] + times["read"] + times["other_server"]
          and times["read"] == reads["data"]["ns"] == times.get("submitted_read", 0)
          and times["queue"] == reads["queue"]["ns"], "unbalanced GET latency")
    # Match each exact nearest rank to the client's independently
    # generated histogram, which clips the bin edge at the observed max.
    for k, edge in (("scheduled", stream["get_p99_ns"]), ("dispatch", timing["dispatch_p99_ns"]),
                    ("rtt", timing["rtt_p99_ns"])):
        rank_ns = obs[k]["p99"]
        shift = max(0, rank_ns.bit_length()-10)
        upper = (((rank_ns >> shift) + 1) << shift) - 1
        check(edge == min(upper, obs[k]["maximum"]), "different latency histogram")
    check(0 <= result["prior_dominated"] <= obs["scheduled"]["long"]
          and obs["scheduled"]["late"] == stream["late_gets"], "wrong scheduled tails")


def analyze(path, stages, *, include_misses=False):
    stream = verify(path / "stream.txt", deadlines=True, timing=True)
    check(stream["commands"] <= 262144, "oversized trace")
    n = stream["commands"]
    with gzip.open(path / "client.bin.gz", "rb") as f:
        client = f.read(ORIGIN.size + n*ROW.size + 1)
    with gzip.open(path / "requests.bin.gz", "rb") as f:
        requests = f.read(n*live_stages.REQUEST.size + 1)
    misses = [] if include_misses else None
    result = rank(stream, client, requests, misses)
    if include_misses:
        result["misses"] = misses
        verify_misses(path, stream, stages, result)
    with gzip.open(path / "owners.json.gz", "rt", encoding="ascii") as f:
        owners = json.load(f)
    if "event_counts" in owners:
        result.update(event_counts=owners["event_counts"], stride=owners["stride"])
    validate(stream, stages, result)
    return dict(result, client_sha256=sha256(client).hexdigest(), requests_sha256=sha256(requests).hexdigest())


def results(folder, order):
    from reclaim_reads_report import compare

    seen = set()
    recorded = None
    for trial in compare(folder, order):
        path = folder / trial["trial"]
        timing = json.loads((path / "timing.json").read_text())
        check(timing["trial"] == path.name, "different trial")
        for key in ("client_sha256", "requests_sha256"):
            digest = timing["tail"][key]
            check(len(digest) == 64 and bytes.fromhex(digest).hex() == digest and digest not in seen,
                  "invalid or duplicate trace")
            seen.add(digest)
        stream = verify(path / "stream.txt", deadlines=True, timing=True)
        validate(stream, timing["stages"], timing["tail"])
        recovered = json.loads((path / "verified.json").read_text())
        if recorded is None:
            recorded = "misses" in timing["tail"]
        check(("misses" in timing["tail"]) == recorded, "inconsistent deadline capture")
        if recorded:
            trial["largest"] = verify_misses(path, stream, timing["stages"], timing["tail"])
        yield dict(trial, observations=timing["tail"]["observations"],
                   prior_dominated=timing["tail"]["prior_dominated"],
                   target_gaps=timing["stages"]["target_gaps"],
                   event_counts=timing["tail"].get("event_counts"),
                   stride=timing["tail"].get("stride"),
                   reopen_ns=recovered["reopen_ns"],
                   scan_ns=recovered["recovered"]["recovery_scan_ns"])


def tables(trials):
    yield "| Run | Trigger | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Failing seconds | Peak backlog |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        o = t["observations"]
        yield (f'| {t["trial"]} | {t["trial_pct"]}% | {o["scheduled"]["p99"]/1e3:,.1f} | '
               f'{o["rtt"]["p99"]/1e3:,.1f} | {t["set_p99_ms"]*1e3:,.1f} | {t["late"]:,} | '
               f'{t["missed"]} | {t["peak_backlog"]:,} |')
    yield ""
    yield "| Run | Prior µs | Owner queue µs | Read µs | Outside µs | SET data µs | Descriptor µs | Target gaps |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        phases = ("prior", "queue", "read", "outside", "set_data", "descriptor")
        values = " | ".join(f'{t["observations"][k]["p99"]/1e3:,.1f}' for k in phases)
        yield f'| {t["trial"]} | {values} | {t["target_gaps"]:,} |'
    yield ""
    yield "| Run | Cleanups | Source reads | Reads saved | Bytes written | Write ratio | Open s | Scan s |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        yield (f'| {t["trial"]} | {t["commits"]:,} | {t["reads"]:,} | {t["reads_saved"]:,} | '
               f'{t["write_bytes"]:,} | {t["controller_write_ratio"]:.3f} | '
               f'{t["reopen_ns"]/NS:.2f} | {t["scan_ns"]/NS:.2f} |')

    if trials and "largest" in trials[0]:
        yield ""
        yield ("| Run | Prior reply | Other dispatch | Owner queue | Read | Other server | "
               "Admission | Release | Return | Send | Client | Tie |")
        yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
        for t in trials:
            yield f'| {t["trial"]} | ' + " | ".join(f"{n:,}" for n in t["largest"].values()) + " |"

    if trials and "at_stop" in trials[0]:
        yield ""
        yield "| Run | Pending owners | Data pages | Pages to release | Retired pages | Relocated pages | Growth | Timer | Pressure |"
        yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|"
        for t in trials:
            stop = t["at_stop"]
            counts = " | ".join(f'{stop[k]:,}' for k in
                                ("pending", "data_pages", "excess_pages", "retired", "relocated"))
            starts = "— | — | —"
            if "pacing" in t:
                starts = " | ".join(f'{t["pacing"][k]:,}' for k in ("growth", "timer", "pressure"))
            yield f'| {t["trial"]} | {counts} | {starts} |'


if __name__ == "__main__":
    if sys.argv[1:2] == ["--results"]:
        _, _, directory, order = sys.argv
        print("\n".join(tables(list(results(Path(directory), order)))))
        sys.exit()
    include = sys.argv[1:2] == ["--misses"]
    for name in sys.argv[2 if include else 1:]:
        folder = Path(name)
        stages = live_stages.analyze(folder)
        tail = analyze(folder, stages, include_misses=include)
        print(json.dumps(dict(trial=folder.name, stages=stages, tail=tail), sort_keys=True), flush=True)
