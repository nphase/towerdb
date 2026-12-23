# Reusable replies on a separate client and virtual NVMe

**Keep `--reply-slots` off by default.** Of four matched pairs, scheduled GET p99 rose in three and fell in one. All eight runs missed 250 µs, including the four with the entire log cached. All 1,152,000 durable writes succeeded with zero refusals and all 464,000 value and expiry checks passed after process loss.

## How the comparison works

We ran [e53bc27](https://github.com/nphase/towerdb/commit/e53bc272b9c47c7b9113b2560e039d4f7b1ea35c) on December 23, 2026. Two Linux VMs in the same zone used private TCP with native mutual TLS. The server had 16 vCPUs and used four native storage owners on CPUs 2, 4, 6 and 8, with SPDK v25.05 on a dedicated virtual NVMe controller. The 8-vCPU client used two polling workers. A [challenge at the start of each run](../ci/wire_hosts.py) checked for distinct guest kernels. Physical host placement was unknown.

The [local comparison](reply-slots.md) forced every request through another owner at 16,000/s. Here each of 20 persistent sockets handled one serial stream of mixed reads and writes. The server rotated socket acceptance across the four owners. A separate preload connection set the initial values. The [routing replay](../ci/pcie_routes.py) uses the owner that accepted six sockets to reconstruct all 960,000 timed destinations. It checks the resulting forwarded counts against the server, including preload.

Each minute used owner 2 for preload. During the schedule the server forwarded 612,526 GETs and 108,151 SETs. The other 203,474 GETs and 35,849 SETs ran on the socket owner. Each restart check covered 54,714 persistent keys and 3,286 expected absences.

Each minute scheduled 816,000 GETs and 144,000 durable SETs at 16,000 commands/s. The mix used 8, 64 and 256 byte keys and 1, 4 and 8 KiB values. Every sixteenth write used a 100 ms TTL. Each owner had a 128 MiB log and 512 rotating descriptor pages. Packed cleaning started at 93% occupancy. Adaptive wakeups and 250 µs polling stayed enabled. Reply buffer lending, early sends, connection churn and request tracing stayed off. The two cache settings covered zero or all 512 MiB of log data.

## Client latency

Latency starts at scheduled arrival. RTT starts when the client dispatches the request. Both stop after reply verification. Histogram percentiles are bin ceilings capped at the maximum. A GET is late at 250,000 ns or more. The exact nearest-rank p99 allows 8,160 late GETs per minute and 136 per second. The RTT column of late counts includes all GETs whose round trip alone reached the threshold, even when dispatch was also late.

| Run | Cache MiB | Slots | GET p99 µs | RTT p99 µs | 8 KiB GET p99 µs | SET p99 µs | Late GETs | Late on RTT alone | Missed seconds |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 | off | 678.9 | 631.8 | 716.8 | 1,693.7 | 728,535 | 720,759 | 60 |
| 2 | 512 | on | 278.5 | 275.5 | 287.7 | 490.0 | 14,394 | 13,663 | 60 |
| 3 | 512 | off | 271.4 | 269.3 | 281.1 | 484.4 | 12,323 | 11,714 | 59 |
| 4 | 0 | on | 690.2 | 644.1 | 728.1 | 1,701.9 | 744,806 | 737,423 | 60 |
| 5 | 512 | off | 275.5 | 273.4 | 284.2 | 517.6 | 14,688 | 13,985 | 58 |
| 6 | 0 | on | 697.3 | 645.1 | 733.2 | 1,718.3 | 729,173 | 721,686 | 60 |
| 7 | 0 | off | 688.1 | 641.0 | 719.9 | 1,708.0 | 728,781 | 720,989 | 60 |
| 8 | 512 | on | 269.8 | 267.3 | 280.6 | 754.7 | 11,624 | 11,046 | 51 |

The uncached runs each had at least 720,759 GET round trips at or above 250 µs. Even assigning a miss to every forwarded GET leaves at least 108,233 such misses among the 203,474 GETs handled on the socket owner.

At least 53% of those local GETs missed on RTT alone. Making only forwarded GETs instantaneous would still leave more than 13 times the minute's allowance if every local RTT stayed fixed. A scheduling change might affect both paths. These counters cannot measure that effect. Across the four cached runs, the lowest RTT miss count was 11,046, still well above 8,160.

## Matched changes

Each row subtracts the ordinary promise result from the slot result at the same cache size in the same half of the schedule. The two halves reverse which reply path goes first for each cache setting. Prior wait sums time spent behind earlier replies across all GETs. Several connections can wait at once.

| Cache MiB | Off run | On run | GET p99 change µs | Late GET change | Server CPU change s | Prior wait change s |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1 | 4 | +11.3 | +16,271 | +0.42 | +0.053 |
| 0 | 7 | 6 | +9.2 | +392 | +0.00 | +0.215 |
| 512 | 3 | 2 | +7.2 | +2,071 | -0.08 | +16.896 |
| 512 | 5 | 8 | -5.6 | -3,064 | -0.35 | +0.079 |

Both uncached pairs cost roughly 10 µs more at GET p99 with slots. The cached pairs moved in opposite directions. The sole improvement in GET p99 coincided with a 237.1 µs increase in SET p99. CPU varied by at most 0.42 seconds within each pair. Two comparisons per cache size on one VM pair give little confidence in differences this small. This test gives no reason to change the default or move the multicore server to a new runtime.

## Checking the original 47 ms tail

The [original failed restart](remote-ssd.md#what-caused-the-47-ms-tail) followed a minute with 47.25 ms scheduled GET p99. The column headed “Seconds reaching 47.186 ms” counts seconds with at least one scheduled GET at or above the original bin floor of 47,185,920 ns. Even a single request can put a second in that column. A slow individual GET and a sustained rise in the minute's p99 answer different questions.

| Run | GET p99.9 µs | Max GET ms | Seconds reaching 47.186 ms | Worst second p99 µs | Prior wait s |
|---:|---:|---:|---:|---:|---:|
| 1 | 1,331.2 | 5.413 | 0 | 1,079.3 | 2.534 |
| 2 | 450.6 | 205.865 | 1 | 33,882.1 | 16.953 |
| 3 | 435.7 | 5.810 | 0 | 314.9 | 0.057 |
| 4 | 1,333.2 | 5.615 | 0 | 880.6 | 2.587 |
| 5 | 421.9 | 5.285 | 0 | 309.2 | 0.039 |
| 6 | 1,413.1 | 5.180 | 0 | 1,015.8 | 2.948 |
| 7 | 1,353.7 | 6.408 | 0 | 1,067.0 | 2.733 |
| 8 | 449.0 | 5.249 | 0 | 308.7 | 0.118 |

In run 2 the slowest SET took 206.936412 ms from scheduled arrival. At least 141 later GETs on its connection fell due before the acknowledgment. At least 108 had already waited 47.185920 ms or more. Together those followers accumulated at least 14.549284 seconds before that reply, 85.82% of the minute’s cumulative prior wait.

Only second 38 of run 2 reached the original bin. Its GET p99 was 33.882 ms, dispatch p99 was 33.751 ms and RTT p99 was 273.4 µs. Each percentile ranks a different quantity. The slowest GET took 205.865247 ms. Only two commands were outstanding at the end of that second. Looking only at second boundaries would hide the queue.

**How the lower bound works.** One request was outstanding at a time per connection. Arrivals on a given connection were 1.25 ms apart. A GET due `d` slots after the slowest SET waited at least `206.936412 − 1.25 × d` milliseconds for earlier replies before it could be sent. The final drain took less than 0.1 ms, so even the 165th following slot fell inside the schedule. Try each possible SET position in the repeating 20-request pattern, 0, 7 and 14. Skip later writes and take the smallest count and sum across the three possibilities. The immediately following GET alone had already waited at least 205.686412 ms, leaving at most 178.835 µs of its total latency for dispatch after that reply and its own round trip.

The SET's elapsed time includes waiting behind earlier requests. One client-side TCP retransmission and zero server-side retransmissions were counted across the full measurement interval. The counters cover the guest network stack and lack per-socket timestamps. They cannot explain this event or connect it to the [seven original bursts](remote-ssd.md#did-tcp-retransmit-during-the-seven-bursts), where both counts were zero. Capture the first delayed request and socket-specific retransmission timing on both hosts in a repeat.

## Capacity to drain and CPU cost

Server CPU includes user and kernel ticks for the entire server process, including preload, polling, work on the socket owner and time spent polling during transfer of the client summary. Dividing that total by the number of forwarded commands gives a comparison at fixed routing. It cannot isolate the CPU cost of completing one forwarded request. Mean server cores divides the same CPU time by the server's elapsed time.

Peak unfinished is the largest count of scheduled commands still awaiting verification at a one-second boundary. Drain ends at the final verified reply after the 60-second deadline. The last column [bounds the possible p99](../ci/pcie_wait.py) if the client could remove all prior-reply waits and hold the other recorded times fixed. The lower bound uses the RTT histogram. The upper bound uses per-second latency ranks and the remaining delay before dispatch. Changing the server could also change these timings.

| Run | CPU µs per forwarded command | Mean server cores | Peak unfinished | Unfinished at 60 s | Drain ms | GET p99 without prior waits µs |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 351.50 | 3.39 | 9 | 5 | 0.283 | 630.784–678.911 |
| 2 | 349.75 | 3.35 | 5 | 3 | 0.087 | 274.944–278.527 |
| 3 | 349.85 | 3.35 | 5 | 2 | 0.094 | 268.800–271.359 |
| 4 | 352.05 | 3.37 | 8 | 5 | 0.379 | 643.072–690.175 |
| 5 | 351.07 | 3.33 | 4 | 1 | 0.091 | 272.896–275.455 |
| 6 | 352.59 | 3.36 | 9 | 6 | 0.503 | 644.096–697.343 |
| 7 | 352.59 | 3.36 | 9 | 6 | 0.783 | 640.000–688.127 |
| 8 | 350.61 | 3.33 | 5 | 2 | 0.097 | 266.752–269.823 |

All 7,680,000 commands finished. Each run drained in under 0.8 ms after the scheduled end. Only 12 of 480 seconds met the deadline. The interval bounds rule out a pass from removing prior waits alone in every run.

## Recovery and storage cost

After draining requests, the driver killed the server, returned the dedicated controller to the Linux NVMe driver, verified its identity and rebound it to UIO. The [restart check](../ci/cycle_trial.py) disabled the cache and reply slots. It compared all final values and absences with an independent schedule replay and verified PTTL and the exact surviving population. Reset includes the controller handoff. Reopen includes startup, attachment, reconstruction and initial status checks. Both exclude the full key comparison.

| Run | Forwarded | Slots allocated | Server CPU s | Page reads | Cleaner commits | Written MiB | Write ratio | Reset ms | Reopen ms | Checked |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 764,238 | 0 | 268.63 | 3,102,330 | 103,176 | 5,182.27 | 5.91 | 265.8 | 1,126.9 | 58,000 |
| 2 | 764,238 | 21 | 267.29 | 0 | 104,973 | 5,276.83 | 6.02 | 277.6 | 1,127.3 | 58,000 |
| 3 | 764,238 | 0 | 267.37 | 0 | 105,023 | 5,278.54 | 6.02 | 226.9 | 1,126.9 | 58,000 |
| 4 | 764,238 | 21 | 269.05 | 3,100,464 | 103,019 | 5,176.18 | 5.91 | 239.5 | 1,126.9 | 58,000 |
| 5 | 764,238 | 0 | 268.30 | 0 | 104,888 | 5,273.94 | 6.02 | 227.4 | 1,126.8 | 58,000 |
| 6 | 764,238 | 21 | 269.46 | 3,100,345 | 103,009 | 5,175.95 | 5.91 | 227.3 | 1,127.1 | 58,000 |
| 7 | 764,238 | 0 | 269.46 | 3,102,632 | 103,202 | 5,182.32 | 5.91 | 227.9 | 1,127.2 | 58,000 |
| 8 | 764,238 | 21 | 267.95 | 0 | 104,759 | 5,269.33 | 6.01 | 279.7 | 1,127.1 | 58,000 |

Forwarded and slot totals include the preload connection. Written MiB counts engine pages at 4 KiB per page. The ratio divides that volume by accepted key and value bytes including preload. Device-internal writes and wear are unmeasured. These are repeated checks on a small live population with storage still powered.

## Reproduce the comparison

Regenerate the tables from the [eight archived summaries](results/gce-reply-slots.jsonl) with the [report](../ci/remote_slots.py). The [regression test](../tests/remote_slot_results.py) checks table contents, pairing, owner counts and recovery settings.

```bash
python3 -B ci/wire_report.py --pcie-slots --separate-kernels --results docs/results/gce-reply-slots.jsonl
python3 -B ci/remote_slots.py docs/results/gce-reply-slots.jsonl
```

**Running a fresh trial writes raw blocks.** Follow the [private two-host procedure](remote-ssd.md#procedure) including controller isolation, serial checks, credentials and the absolute path to a trusted reset hook. Use a disposable blank controller. The [test-only selector](../tests/scratch.hpp) assigns `replies-1` through `replies-8` to regions 114–121, starting at 218 GiB and stepping by 2 GiB. The last region needs 514 MiB at 232 GiB. Build `latency_scratch` on the client and `towerd_scratch` on the server. Run from each build directory. Start the client once.

```bash
python3 -B "$ROOT/ci/cycle_wire.py" client "$SERVER" "$PKI" --pcie-slots --separate-kernels
```

On the server, retain all the original client logs and verification records. The optional `--clients` check reads the original ledger for every key and compares the client metrics with the compact archive.

```bash
set -eu
export TOWER_SCRATCH_SERIAL="${SERIAL:?}"
out=$(mktemp -d)
order=$(python3 -B "$ROOT/ci/cycle_wire.py" order --pcie-slots)
for trial in $order; do
    mkdir "$out/$trial"
    python3 -B "$ROOT/ci/cycle_wire.py" server "$SERVER" "$PKI" "$out/$trial" \
        --pcie-slots --separate-kernels --scratch-pci "${BDF:?}" --scratch-rebind "${REBIND:?}"
done
python3 -B "$ROOT/ci/wire_report.py" --pcie-slots --separate-kernels --collect "$out" > "$out/slots.jsonl"
python3 -B "$ROOT/ci/remote_slots.py" "$out/slots.jsonl" --clients "$out"
```
