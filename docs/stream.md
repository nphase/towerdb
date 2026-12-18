# Five minutes of encrypted updates and expiry

**Neither five-minute run met the 250 µs GET p99 goal.** Short runs with one dedicated proxy worker had reached [121.5–126.3 µs GET p99](proxy.md). At the same rate the longer run reached 374.34 ms. Most of the slow reads came in its final minute. Ordinary waiting measured 646.1 µs over five minutes.

The [retained runs](results/docker-cycle-stream.jsonl) use the same 85/15 schedule, 20 connections, two client workers, four native SPDK owners and 7,820 mixed-width records as the [proxy comparison](proxy.md). Each run starts with a fresh 64 MiB RAM-backed NVMe/TCP namespace. One dedicated HAProxy worker handles mutual TLS 1.3 and forwards to loopback. The polling proxy ran first. Both client and server containers share an ARM64 Linux VM. Each 300-second schedule issues 16,000 commands per second. The server uses durable acknowledgment mode.

The [file-backed trials](file-cycle.md) use the same streaming client with the optional `--preload-msetnx OWNERS` flag after `--churn-ms N`. The header includes `preload_owners` and the next line gives `PRELOAD groups=N elapsed_ns=N`. This time ends before the scheduled phase begins. The normal streaming verifier accepts both log formats.

## Results

A late GET takes at least 250 µs from scheduled arrival to verified reply. A slow second has GET p99 at least 250 µs. Peak backlog counts scheduled commands still outstanding at the worst second boundary. Peak queue counts completed samples waiting for the reporter on its busiest connection. The two counts measure different queues. Waiting time sums the portion of GET dispatch delay occupied by earlier responses on the same connection. It can exceed wall time because many scheduled requests wait together.

| Worker | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Peak backlog | Peak queue | Client peak KiB, first → last | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Poll | 374,341.6 | 814.74 | 374,341.6 | 66 | 219,622 | 10,931 | 199 | 68,584 → 68,584 | 0 |
| Wait | 646.1 | 93.19 | 824.3 | 124 | 107,535 | 1,121 | 46 | 68,580 → 68,580 | 0 |

| Worker | Minute | Slow seconds | Late GETs | Worst second | GET p99 then (ms) | Peak backlog | Waiting for prior replies (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Poll | 1 | 9 | 9,359 | 59 | 201.327 | 278 | 651.81 |
| Poll | 2 | 8 | 8,631 | 119 | 177.996 | 81 | 506.07 |
| Poll | 3 | 7 | 5,256 | 179 | 14.860 | 61 | 7.63 |
| Poll | 4 | 6 | 9,319 | 239 | 23.364 | 118 | 22.01 |
| Poll | 5 | 36 | 187,057 | 267 | 886.047 | 10,931 | 32,137.01 |
| Wait | 1 | 43 | 55,013 | 47 | 149.684 | 1,121 | 636.83 |
| Wait | 2 | 18 | 14,375 | 106 | 53.805 | 3 | 116.11 |
| Wait | 3 | 19 | 11,961 | 166 | 31.621 | 2 | 36.45 |
| Wait | 4 | 24 | 14,513 | 226 | 30.409 | 3 | 42.77 |
| Wait | 5 | 20 | 11,673 | 286 | 58.130 | 2 | 65.34 |

All 9,600,000 commands completed, including 1,440,000 accepted SETs. Of those SETs, 90,000 had a 100 ms TTL. One command in the polling run and two in the waiting run finished after the scheduled end. The longest drain took 43.428 µs. After each schedule drained, the runner killed the server process, left the RAM target running, reopened the namespace and checked all 7,820 values or expected absences. Both independent reconstructions produced the same final versions. This covers process loss with a surviving target. Physical power loss remains untested.

### Where time went

In the polling run, the worst second in each of the first four minutes was second 59, 119, 179 or 239. The fifth minute had a longer burst. It contributed 187,057 of 219,622 late GETs. Second 268 ended with 10,931 requests outstanding. GET dispatch p99 was 373.29 ms and send-to-reply p99 was 1.14 ms. Percentiles do not add. Waiting on earlier replies accounted for 33,325 of 33,739 aggregate seconds across GETs. This identifies how a delay propagated. The first stalled exchange remains unexplained.

Ordinary waiting missed the target in more one-second intervals but had fewer late reads overall. Its worst seconds were 47, 106, 166, 226 and 286. GET dispatch p99 was 11.7 µs and send-to-reply p99 was 483.8 µs. Waiting on prior replies accounted for 898 of 1,374 aggregate GET seconds.

Earlier [clock controls](client-pacing.md#timing-without-towerdb) saw recurring pauses even without the database running. These new runs did not sample independent CPU clocks or correlate absolute timestamps. The fixed order and shared VM limit the proxy comparison. Keep both policies available for dedicated-host measurements.

The [next comparison](pulse.md) checks both polling workers against a continuously sampling observer on another client CPU. It reverses the order of the two proxy policies and checks the recurring interval against earlier timing controls.

## What the client retains

The existing `--windows` report stores every request until the end of the run. Its 4,194,304-request limit allows 262 complete seconds at 16,000 commands/s. [The client](../tools/latency.cpp) accepts `--churn-ms N --windows-stream --poll-workers W` for schedules up to seven days. It can use the same plaintext loopback or authenticated TLS connections. This mode excludes request traces and poll gap history.

Each connection has one producer and [16,384 fixed sample slots](../tools/sample_queue.hpp). The main thread consumes completed samples in scheduled order while polling workers keep advancing their own sockets. It calculates the same scheduled-window histograms used by the shorter runs. For each GET it remembers the preceding completion on that socket, including across seconds. Replies affect backlog in the second they complete. Latency stays with the scheduled second. The reporter flushes each second once every request due that second has a verified reply. A backlog can delay that output.

On these builds a sample occupies 32 bytes. All 20 queues together hold 10 MiB of sample data. Completion counts occupy eight bytes per scheduled second, at most 4,838,400 bytes for seven days. The client also keeps per-key versions, connection buffers and latency histograms. Peak resident memory is sampled with getrusage after each scheduled second is summarized. It excludes any later work after the final window. The reporter shares the two client CPUs. That adds some work during the timed load.

Workers fail on queue overflow. A socket failure, invalid reply, premature expiry, output error or overflowing latency sum also invalidates the run. A refused write produces its own REFUSED_SLOT record, leaves the previous version intact and yields exit code 3 after drain. Treat partial windows alone as diagnostic output. Require a zero client exit and a complete summary for qualification.

## Verification

The [full replay](../ci/cycle_ledger.py) generates the schedule one operation at a time for streaming logs. It checks refusal positions, versions, widths, timed writes, updated reads and owner activity. The [faster offline check](../tools/stream_check.py) requires a refusal-free log. It walks SETs backward from the final round until every key has a last scheduled write or it reaches preload. Each key has a single ordered connection. The last scheduled SET therefore gives its final version when every SET succeeded. Untouched keys retain version zero. This verifier holds the final versions and summary counters without saving every one-second record. It checks the aggregate counters and final ledger. It cannot recompute percentiles without raw request timings.

[Socket tests](../tests/stream_client.py) delay a reply past two deadlines, refuse four updates and block the last response until a prior window has been flushed. They also begin a seven-day schedule and inject an invalid reply immediately. That case tests startup and failure handling only. [File-backed tests](../tests/churn_client.py) check reopened values and deliberately alter one. The [TLS test](../tests/tls.py) runs the recovery checker over an authenticated connection.

See the [72-hour procedure](operations.md#versioned-72-hour-workload) for a longer hardware campaign.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least twelve guest CPUs. From the repository root run the following commands. Allow about eleven minutes for load, plus build, recovery and replay time.

```sh
set -eu
out=$(mktemp -d)
bash ci/cycle_wire.sh "$out" cycle-stream
for log in "$out"/cycle-stream*/client
do
    python3 -B tools/stream_check.py "$log"
done
python3 -B ci/wire_report.py --stream --results "$out/cycle-stream.jsonl"
```

To regenerate the tables from the committed results, run `python3 -B ci/wire_report.py --stream`.
