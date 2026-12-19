# Which requests held up the slowest GET?

The [original 47.25 ms p99](remote-ssd.md#what-caused-the-47-ms-tail) came mostly from waiting for earlier replies. That run lacked a full request trace. The [surviving expiry timestamps](ssd-staging.md) locate individual SETs during its final burst. We can reconstruct later stalls and test which explanations fit them. A single slow GET and a minute at 47 ms p99 are very different outcomes. At 816,000 reads a minute, more than eight thousand reads would need to reach that range to move p99 there.

The [full exchange analysis](exchange-bounds.md) extends the per-second checks below to every request. It also checks each time bound against four recordings with a shared clock.

## Remote results

The [fourteen recordings](results/gce-stall-chains.jsonl) cover 13,440,000 operations on virtual PCIe under mutual TLS. **No GET reached the original p99 bin** and no interval of at least 5 ms spanned slow reactor phases on all four owners. These are the previously recorded [maintenance](results/gce-pcie-maintenance.jsonl), [write timing](results/gce-pcie-commands.jsonl), [descriptor rotation](results/gce-rotation.jsonl) and [cache](results/gce-cache.jsonl) trials with tracing enabled. Each counts once in the [57 restarts](remote-ssd.md#recovery-coverage).

- In seven minutes the longest scheduled GET waited behind at least one SET. In the second two-page rotation run the preceding SET spent 7.84 ms in the owner queue. The following GET spent 7.89 ms waiting for that SET after its own due time and just 0.417 ms on the round trip. Some owner queue time may precede the GET's due time.
- In the other seven minutes the longest scheduled GET had no earlier request outstanding. The round trips were 3.30–9.00 ms and the measured server intervals were 14.7–212 µs. A client backlog cannot explain those individual maxima.

Each row describes **one GET**, the longest from scheduled arrival. GETs and SETs measure portions of preceding exchanges after that arrival. Gaps include time before earlier sends and between replies and subsequent sends. Dispatch is the remaining time until this GET was sent after the connection was free. RTT runs from dispatch until the client verified this reply. These five columns add to the longest GET before rounding. The last two columns characterize the entire minute. The cutoff is 47,185,920 ns, the lower edge of the original p99 histogram bin.

| Run | Longest GET ms | Earlier requests | GETs ms | SETs ms | Gaps ms | Dispatch ms | RTT ms | Longest shared interval ms | GETs ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| trace1 | 7.103 | 1 | 0.000 | 3.238 | 0.000 | 0.006 | 3.859 | 0.000 | 0 |
| pacetrace1 | 9.005 | 0 | 0.000 | 0.000 | 0.000 | 0.000 | 9.005 | 0.000 | 0 |
| pacetrace2 | 6.983 | 1 | 0.000 | 5.913 | 0.000 | 0.005 | 1.065 | 0.000 | 0 |
| trace2 | 6.996 | 1 | 0.000 | 2.371 | 0.000 | 0.011 | 4.614 | 0.000 | 0 |
| writetrace1 | 7.902 | 2 | 2.990 | 4.521 | 0.009 | 0.006 | 0.375 | 0.000 | 0 |
| writetrace2 | 8.324 | 1 | 0.000 | 7.989 | 0.000 | 0.014 | 0.321 | 0.000 | 0 |
| rotate2trace1 | 7.281 | 1 | 0.000 | 4.817 | 0.000 | 0.008 | 2.456 | 0.000 | 0 |
| rotate512trace1 | 4.928 | 0 | 0.000 | 0.000 | 0.000 | 0.002 | 4.927 | 0.000 | 0 |
| rotate512trace2 | 6.362 | 0 | 0.000 | 0.000 | 0.000 | 0.000 | 6.361 | 0.000 | 0 |
| rotate2trace2 | 8.317 | 1 | 0.000 | 7.890 | 0.000 | 0.010 | 0.417 | 0.000 | 0 |
| cache0trace1 | 5.643 | 0 | 0.000 | 0.000 | 0.000 | 0.000 | 5.643 | 0.000 | 0 |
| cache128trace1 | 5.831 | 0 | 0.000 | 0.000 | 0.000 | 0.001 | 5.830 | 0.000 | 0 |
| cache128trace2 | 3.297 | 0 | 0.000 | 0.000 | 0.000 | 0.001 | 3.297 | 0.000 | 0 |
| cache0trace2 | 3.708 | 0 | 0.000 | 0.000 | 0.000 | 0.001 | 3.707 | 0.000 | 0 |

| Cache MiB | Allowance | Peaks ≥1 ms | Majority before admission | Majority after send | Neither established |
|---:|---:|---:|---:|---:|---:|
| 0 | 1% | 720 | 17 | 13 | 690 |
| 0 | 5% | 720 | 17 | 13 | 690 |
| 0 | 10% | 720 | 17 | 12 | 691 |
| 512 | 1% | 23 | 15 | 7 | 1 |
| 512 | 5% | 23 | 15 | 7 | 1 |
| 512 | 10% | 23 | 15 | 7 | 1 |

### Where round trips stalled

For every second we selected the GET with the longest **round trip**, using the same tie rule as the [poll recorder](../tools/poll_gaps.hpp). This can be a different GET from the one with the longest scheduled latency. The [analyzer](../ci/slow_chain.py) matches its slot to the server and checks its RTT and largest gap between client socket checks against the saved one-second window. There are 840 such selections. These maxima diagnose rare stalls and cannot estimate p99.

| Remote trials | Seconds | Maximum RTT ≥1 ms | Of those, server over half of RTT | Of those, server and longest client gap both below 250 µs |
|---|---:|---:|---:|---:|
| Cache off | 720 | 720 | 688 | 21 |
| Fully resident | 120 | 23 | 0 | 23 |

With the full cache, all 23 millisecond peaks spent at most 119.4 µs between server admission and send completion. In each, the longest client interval between socket checks was at most 100.1 µs. **At least 918 µs per peak** remained outside the measured server interval. The longest RTT was 5.83 ms with 15.9 µs in the server and a maximum client gap of 20.7 µs. The client checked often throughout these stalls. The timestamps leave room for traffic to wait before server admission, during TLS work, in either host's network stack or on the route between hosts. Client gaps and server work may overlap.

### Did the delay precede admission or follow send completion?

**For 15 of the 23 cached peaks above 1 ms, more than half of the round trip preceded admission. For seven it followed send completion.** One remains unresolved. The second table above shows how the counts change under different allowances for relative clock rate. A peak in the last column can include substantial recorded server work. All 23 cached classifications held across the three allowances. The rate allowances are sensitivity checks. We did not independently measure clock rate.

For example, the client started the slowest cached GET 1.251 ms after starting the previous operation on that connection. Server admissions were 6.869 ms apart. Even shortening that server interval by 5% leaves at least 5.274 ms before admission in a round trip of 5.830 ms. In the other cached minute the longest GET took 3.297 ms, with at least 3.043 ms after send completion under the same allowance.

Let A be the previous exchange and B the chosen GET. The client cannot start B before finishing A. Admission of A follows client dispatch of A. The result of A is ready before the client verifies it. Use those orderings to bound two intervals of B, with each timestamp difference taken on one host.

```text
before admission ≥ shorter(server admission B − server admission A)
                   − (client dispatch B − client dispatch A)

after send       ≥ (client finish B − client finish A)
                   − longer(server send completion B − server result ready A)
```

Shorter and longer scale the server duration down and up by the stated allowance. Clamp each lower bound at zero and round down to whole nanoseconds. The last step avoids assuming that send completion on the server must precede receipt on the client. A missing predecessor gives no attribution. These bounds cannot separate a TLS delay, time in a socket buffer, time on the network and time waiting for the reactor or the client.

### Did other connections make progress during the same delay?

**All 19 other connections completed an entire exchange during the slowest cached GET's wait for server admission.** In the second full-cache trace, 18 of 19 did so during the longest GET's delay after send completion. In both cases the client and the server were making progress on many connections. A continuous pause of the entire VM cannot explain the whole delay in either case.

The shorter stalls varied. Of the 22 millisecond peaks with a majority on one side at a 5% allowance, eight saw no other verified reply inside the bounded client interval. The client dispatched requests on other connections in all 22. In one interval, the server also recorded zero admissions and zero sends. A lack of observed replies in such a short interval cannot on its own establish a common outage.

| Delayed request slot | Side | Client interval ms | Other dispatches | Other finishes | Other sockets completing an exchange | Server admissions | Server sends |
|---:|---|---:|---:|---:|---:|---:|---:|
| 835228 | Before admission | 5.275 | 80 | 79 | 19 | 77 | 76 |
| 133232 | After send | 3.044 | 44 | 45 | 18 | 43 | 41 |

Count only events strictly inside the relevant interval. For the client, take the lower bound above and anchor it at dispatch for a delay before admission, or at reply verification for a delay after send. A socket counts once if both dispatch and completion of an exchange fit inside that interval. Individual dispatch and completion counts can differ because some requests cross the interval boundaries.

On the server clock use a duration of at most the lower bound divided by 1.05, rounding down to allow for clock rate in the opposite direction. Count all admissions in that interval and all sends that finished in it. The interval ends at the delayed request's admission or begins at its send completion. The two endpoints can observe different portions of the delay. The counts measure progress, so they need not match. The [saved observations](results/gce-stall-chains.jsonl) cover both fully resident traces, including the intervals in which no other reply finished.

The [same-kernel follow-up](socket-endpoints.md) measured socket readiness and TLS read and write calls with a response-only control on the same persistent connections. The two-host test still needs endpoint-local timing and bounds on the remaining transport delay. Compare the native and Seastar reactors only with the same client, transport and storage workload. Switching the reactor alone leaves the unmeasured part of these round trips unexplained.

## A local stall with a complete record

Four new local minutes used a file-backed SPDK NVMe/TCP target inside one Linux VM. Each minute scheduled 960,000 commands at 16,000/s over 20 persistent mutual TLS connections, with 85% reads and 15% durable writes. The server used four owners, 512 rotating descriptor pages per owner and the two publication barriers. All 576,000 SETs were accepted. After each forced process stop, the client checked 58,000 states with the cache disabled on reopen. These four runs provide no additional physical drive or power-loss evidence.

In [local trial 10](results/docker-stall-chains.jsonl), **45 GETs on nine connections reached the original p99 bin**. Of these, 42 spent at least 80% of their elapsed time behind earlier replies. The full minute's GET p99 was 186.9 µs. In second 42 alone it was 41.22 ms. By the end of that second the backlog had fallen to zero.

| Run | Longest GET ms | Earlier requests | GETs ms | SETs ms | Gaps ms | Dispatch ms | RTT ms | Longest shared interval ms | GETs ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| local 10 | 55.495 | 12 | 23.894 | 24.150 | 7.033 | 0.011 | 0.406 | 14.493 | 45 |
| local 9 | 40.234 | 8 | 24.353 | 7.836 | 0.399 | 0.041 | 7.604 | 11.574 | 0 |

The slowest GET was cached. Its connection had 12 earlier exchanges finishing after its due time. Of the 55.495 ms, 55.077 ms elapsed before the preceding SET finished. An earlier cached GET took 22.552 ms round trip, of which 14.544 ms elapsed between releasing the result on its owner and receiving it on the socket core. A 14.493 ms interval inside that earlier exchange intersected long reactor phases on all four owners. A later SET spent 12.654 ms waiting for admission on its owner. The 22.552 ms includes time before the final GET became due.

A shared interval requires at least 5 ms of continuous overlap between phases measured on every owner. Those phases can include intentional socket waits. This identifies simultaneous long intervals without establishing whether the VM, a poll, scheduling or other work caused them. The original seven remote bursts lacked this instrumentation.

### Which GETs missed the deadline?

These [four runs](results/docker-cache-paths.jsonl) reverse the order of tracing within each budget comparison. In the runs marked no, per-request recording and poll gap timing were off. The 10-second SIZ control preceded each run, using the same sockets to return replies of matching sizes. It reached 18.28 ms p99 before trial 9 with tracing. The uninstrumented 256 MiB run reached 95.68 ms GET p99.9. This variability limits any estimate of recorder overhead or relative speed.

| MiB | Trace | GET p99 µs | GET p99.9 ms | 8 KiB p99 µs | SET p99 µs | SIZ p99 µs | Late GETs | Prior replies s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 496 | yes | 186.9 | 20.414 | 196.9 | 388.6 | 107.6 | 5,945 | 34.764 |
| 496 | no | 149.5 | 33.686 | 160.8 | 331.3 | 96.8 | 4,552 | 55.086 |
| 256 | no | 253.7 | 95.683 | 269.8 | 426.0 | 84.4 | 8,282 | 243.277 |
| 256 | yes | 218.6 | 19.759 | 230.4 | 394.8 | 18,284.5 | 6,988 | 33.210 |

| MiB | Path | GETs | GET p99 µs | RTT p99 µs | I/O p99 µs | Late | Late RTT | Late due to wait | Waiting s | Later GETs waiting s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 496 | cached | 758,197 | 182.8 | 129.9 | 0.0 | 5,401 | 3,065 | 1,523 | 32.455 | 14.699 |
| 496 | storage | 26,237 | 273.9 | 230.7 | 78.1 | 293 | 231 | 29 | 1.110 | 0.938 |
| 496 | unplanned | 31,566 | 194.6 | 124.5 | 0.0 | 251 | 148 | 63 | 1.199 | 1.161 |
| 256 | cached | 374,475 | 166.7 | 113.2 | 0.0 | 2,528 | 1,281 | 896 | 14.793 | 7.385 |
| 256 | storage | 409,956 | 256.0 | 204.5 | 65.5 | 4,217 | 3,031 | 776 | 16.993 | 14.322 |
| 256 | unplanned | 31,569 | 185.3 | 112.9 | 0.0 | 243 | 132 | 80 | 1.425 | 0.861 |

The [path report](../ci/cache_paths.py) assigns each of the 1,632,000 traced GETs to one decision. Cached means the owner found all pages for a planned read. Storage means the owner submitted a read. Unplanned includes missing keys and reads that needed no extent lookup. Both the path totals for each owner and all deadline categories must reconcile with the server and client records. The test binary uses operation 4 for a cached GET only on scratch slots 70–73. Existing recordings and production binaries retain their operation codes.

- **Late** counts scheduled times at or above 250 µs. **Late RTT** counts reads whose round trip alone reached that threshold. **Late due to wait** counts reads falling below the threshold after subtracting their time blocked behind previous replies, with all other timing held fixed. Other dispatch delays can also tip a read over the threshold.
- **Waiting** sums the time these reads spent awaiting earlier replies. **Later GETs waiting** sums the time later GETs spent waiting during exchanges of this type. Both totals can include many concurrent waits. The latter excludes SETs and dispatch gaps. All exchanges plus gaps reconcile to total wait.
- Storage GETs exceeded 250 µs at p99 in both tagged local runs. At 496 MiB, cached reads accounted for 5,401 of 5,945 misses because they were by far the most frequent. The [untraced remote partial-cache trials](resident-reads.md#when-the-cache-is-smaller-than-the-log) lack individual path tags. These local fractions cannot be transferred to the remote SSD.

## Reproduction

Run these checks at the repository root with Python 3.10 or later.

```sh
python3 -B ci/cache_paths.py docs/results/docker-cache-paths.jsonl
python3 -B ci/slow_chain.py docs/results/docker-cache-paths.jsonl --report docs/results/docker-stall-chains.jsonl
python3 -B ci/slow_chain.py docs/results/gce-pcie-maintenance.jsonl docs/results/gce-pcie-commands.jsonl docs/results/gce-rotation.jsonl docs/results/gce-cache.jsonl --report docs/results/gce-stall-chains.jsonl
python3 -B tests/cache_paths_results.py
```

For fresh recordings use the [local SPDK fixture](resident-reads.md#reproduction) with four fresh output directories. Run `ci/maintenance_trial.py` in order with `--cache 10 --trace`, `--cache 10`, `--cache 9` and `--cache 9 --trace`. Use `ci/maintenance_report.py --collect DIRECTORY` to produce each JSONL row. For each traced row run `python3 -B ci/slow_chain.py ROW.jsonl --collect DIRECTORY` and concatenate those outputs in trial order. The cloud analysis uses the same command once per schedule against its original recording directory.

The [tests](../tests/cache_paths_results.py) check the summary tables, input digests, wait totals, paths, local and remote controls, missed deadlines and one-second peaks. Rebuilding the summaries requires the original binary recordings. Each client and server duration is computed on its own clock. Matching uses a connection number and sequence. No clock synchronization is assumed.
