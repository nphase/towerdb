# Where the uncached GET delays came from

**Rotating the commit descriptor through 512 pages reduced scheduled GET p99 by 68.1–69.8% in all four matched pairs.** It cut waiting for earlier replies by 96.5%. Even the fastest run reached 552 µs, more than twice the 250 µs target. A different delay preceded the single worst GET. At least 14.59 ms passed before the server admitted that command.

The [original 47.25 ms run](remote-ssd.md#what-caused-the-47-ms-tail) recorded neither individual server requests nor client polling gaps. These eight minutes isolate two ways queues can start on a similar virtual device. The longest GET was 14.93 ms. None reproduced the original seven bursts.

## Matched live trials

The [server and client](https://github.com/nphase/towerdb/commit/f5b5c8c759af6be76f81dd24075428a523e445f1) ran on separate N2 standard Linux VMs with 16 and 8 vCPUs in us-central1-a. Each used Ubuntu 24.04 with kernel 7.0.0-1022-gcp. SPDK v25.05 attached to a disposable virtual PCIe controller on the server. Four owners shared one namespace. Both scratch layouts reserved the same log and metadata space. No read cache was enabled. Both flushes remained enabled.

Every minute used 20 persistent mutual TLS connections, 16,000 scheduled commands/s, 85% GET and 15% SET, 58,000 mixed-width keys, expiry and automatic cleaning. Recorded trials captured each request, each write and flush, and the longest client polling gap per request. The other four trials retained the ordinary aggregate client measurements. The second pass reversed the layout order for each treatment. Each exposure used a fresh test region.

| Trial | Pages | Recorded | GET p99 µs | RTT p99 µs | Worst second p99 µs | GETs ≥250 µs |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2 | yes | 1,919.0 | 650.2 | 2,449.4 | 773,575 |
| 2 | 512 | yes | 611.3 | 578.6 | 767.0 | 782,014 |
| 3 | 512 | no | 576.5 | 556.0 | 681.0 | 773,938 |
| 4 | 2 | no | 1,910.8 | 645.1 | 2,699.3 | 776,885 |
| 5 | 512 | yes | 584.7 | 560.1 | 805.9 | 772,644 |
| 6 | 2 | yes | 1,857.5 | 622.6 | 2,539.5 | 768,751 |
| 7 | 2 | no | 1,814.5 | 618.5 | 2,539.5 | 765,047 |
| 8 | 512 | no | 551.9 | 535.6 | 655.4 | 764,804 |

Pair trials 1 and 2, 4 and 3, 6 and 5, then 7 and 8. The two-page case comes first in each comparison. The respective p99 reductions were 68.1%, 69.8%, 68.5% and 69.6%. The comparison changes the location of the metadata write used to publish a commit. Timing varies with the machine and load. The [earlier matched experiment](descriptor-rotation.md) found reductions of 47–50%.

- **Queueing.** Across four minutes per layout, summing the client time each GET spent waiting for an earlier reply on its connection gives 124.886 s with two pages and 4.411 s with rotation. Multiple connections can wait simultaneously.
- **Deadline.** Of 3,264,000 GETs per layout, 3,084,258 (94.49%) missed the deadline with two pages and 3,093,400 (94.77%) with rotation. Round trips alone reached 250 µs on 3,084,175 rotated reads. Adding per-stage percentiles would misstate total latency.
- **Recovery.** All 7,680,000 commands completed with 1,152,000 durable SETs and zero refusals. Each server was killed after replies drained. The [reset procedure](remote-ssd.md#failed-recovery-on-direct-reattachment) ran before SPDK reattached. All eight cold reopens matched the client ledger for 464,000 checks. The virtual device retained power. This is one key population repeated eight times.

## Which step holds up a reply?

A descriptor records which pages are live after a restart. Repeatedly publishing to the same two addresses exposed thousands of long writes. Over the 59 complete server seconds in each traced trial, [callback attribution](../ci/pcie_commands.py) found the following.

| Count over two recorded trials per layout | 2 pages | 512 pages |
|---|---:|---:|
| Descriptor writes taking at least 250 µs | 13,390 | 59 |
| Data writes taking at least 250 µs | 71 | 93 |
| Foreground descriptor stages taking at least 1 ms | 6,919 | 1 |
| Of those, every check gap below 50 µs | 6,887 | 1 |
| Overlapping delayed descriptors on four owners, starts ≥250 µs apart and callbacks <50 µs apart | 2,281 | 0 |

Counting preload and partial seconds too, the recordings contain 4,898,457 storage callbacks and 1,218,947 completed publications. Each publication had a first flush, a descriptor write and a final flush. No individual recorded write or flush took 5 ms. Several shorter waits can still hold up a single request.

The next table gives scheduled GET p99 in µs. **Observed** is the live run. The other columns replay one change at a time. For each command, take only the portion beyond 250 µs overlapping the same owner's queue before issue or the SET's own publication. Subtract 95% of this overlap from the round trip. Keep the schedule and dispatch cost fixed, then recalculate waiting after each earlier reply on that connection. A request can overlap a write without depending on it. The replay tests sensitivity. It leaves grouping, cleaning and device behavior fixed.

| Trial | Observed | Data | First flush | Descriptor | Final flush | All four | Frequent | After ready |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1,919.0 | 1,919.0 | 1,919.0 | 776.2 | 1,919.0 | 776.2 | 782.3 | 1,894.4 |
| 2 | 611.3 | 611.3 | 611.3 | 611.3 | 611.3 | 611.3 | 611.3 | 599.0 |
| 5 | 584.7 | 584.7 | 584.7 | 584.7 | 584.7 | 584.7 | 584.7 | 574.5 |
| 6 | 1,857.5 | 1,857.5 | 1,857.5 | 716.8 | 1,857.5 | 716.8 | 719.9 | 1,835.0 |

**Frequent** includes only commands checked at intervals below 50 µs. **After ready** gives back the largest part of the longest client polling gap that could follow server reply readiness under the [two-clock model](reply-gaps.md). It may include transmission time. Shortening data writes or either flush separately left all four p99 histogram bins unchanged. Shortening descriptor writes alone produced the same p99 as shortening all four stages together. The measured placement change helped more than that replay, which retains 250 µs on each slow write and does not change other work on the same owner.

## The largest individual delays

For the most blocked GET in each recorded trial, follow earlier replies on that connection to the first exchange that started with no backlog. Times are in µs. **Before admission** uses a lower bound derived from the observed request order across hosts. The last two columns count other exchanges fully inside conservative intervals on the same client polling thread and on the server thread owning that socket. The two counts can include the same operations.

| Trial | First slot | Command | Waiting GET | Wait | Round trip | Before admission ≥ | Client peers | Server peers |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 570,350 | SET | 570,370 | 6,455.3 | 7,691.7 | 26.3 | 0 | 0 |
| 2 | 306,261 | SET | 306,281 | 1,885.9 | 3,132.8 | 17.2 | 0 | 0 |
| 5 | 290,111 | GET | 290,131 | 5,692.4 | 6,941.8 | 6,662.4 | 45 | 20 |
| 6 | 712,232 | GET | 712,252 | 13,678.0 | 14,927.7 | 14,589.9 | 102 | 44 |

In trial 1, SET 570,350 took 7.692 ms from dispatch through reply verification. The next GET on that connection waited 6.455 ms for it. The replay reduced that wait to 2.231 ms by shortening only the excess descriptor intervals. All 4.224 ms removed came from commands checked at intervals below 50 µs. In trials 2, 5 and 6, the first exchange in the most blocked queue had zero such descriptor overlap.

For GET 712,232 in trial 6, the server spent 165.852 µs from admission to completion of its send, including 130.028 µs waiting for the read. The longest client polling gap was 40.851 µs. A later request on another connection, slot 712,469, started 14.812517 ms after the selected GET but entered the server only 212.052 µs after it. At a maximum clock-rate difference of 5%, the selected GET had to spend at least 14.589862 ms before admission. GET 712,252, due next on its connection, waited 13.677981 ms for that earlier reply.

For a peer selected from the 1,000 slots on either side, let Δ be the selected admission time minus the peer admission time, using the server clock. The peer cannot arrive before dispatch. A lower bound on the selected delay is the peer's dispatch time minus the selected dispatch time on the client, plus Δ minus 5% of |Δ|. Round the allowance up and take the strongest nonnegative bound. Count client exchanges within that prefix. Count server exchanges in the interval ending at the selected admission and lasting the bound divided by 1.05, rounded down. The [saved rows](results/gce-reply-gaps.jsonl) include the peer timestamps, connection assignments and the individual exchanges counted.

The two GET starters in trials 5 and 6 show that neither entire polling thread was stopped for the duration. Admission follows client transmission, network delivery, server socket processing, TLS input and parsing. The recordings do not separate those steps. Trial 6 recorded a single client TCP retransmission across the whole measurement, including preload. The counter cannot identify the affected socket. The original 47 ms run [recorded zero retransmissions](remote-ssd.md#did-tcp-retransmit-during-the-seven-bursts).

## Decision and reproduction

Keep rotation opt-in on the guarded layout. Test the uncached read path and the delay before admission independently. The next separate-host run needs [per-connection send and receive timing at both ends](request-delivery.md), plus a response-only control on the same pair. Keep the current runtime and both durability barriers for those comparisons.

Run the [two-host capture procedure](reply-gaps.md#reproduction) with the [rotation schedule](descriptor-rotation.md) and the reset hook. Retain `client` and `verified` for all eight trial directories, plus `requests.bin`, `observers.bin`, `publications.bin` and corresponding client gap files for trials 1, 2, 5 and 6. With those inputs, reproduce the reports from the repository root.

```sh
python3 -B ci/wire_report.py --pcie-rotation --separate-kernels --collect "$SERVER" > schedule.jsonl
python3 -B ci/reply_gaps.py --pcie "$SERVER" "$CLIENT_GAPS" > joined.jsonl
python3 -B ci/reply_gaps.py --results joined.jsonl --schedule schedule.jsonl
```

To verify the retained [eight-run schedule](results/gce-paired-rotation.jsonl) and [four joined recordings](results/gce-reply-gaps.jsonl) without the raw files, run `python3 -B tests/reply_gaps_results.py`. The full binary recordings stay outside the repository.
