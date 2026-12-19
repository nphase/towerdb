# Which clock decided whether the record was live?

**All 571,956 reads of timed versions agreed with the owner’s sampled clock in 12 local runs.** The client could not decide 98 cases from its own timings alone. The server returned 38 live values and 60 misses in those cases. All 19 reads sampled at the exact deadline returned nil. All 203 sampled one millisecond earlier returned the value.

The [original interruption](probe-queue.md#an-interrupted-control-and-a-clock-change) is still unexplained. A separate observer measured a clock adjustment of at least 2.945 ms during the failing request. The original server wall times were lost. The largest observed forward shift lower bound was 0.771389 ms in the delayed series. In the grouped comparison the observer recorded a [larger change](#grouped-overwrites) away from the deadline. We did not reproduce the original failure. The steady-clock client checks still reject a missing PX 100 value before 99 ms from SET send or a hit at least 101 ms after acknowledgment.

## What the server recorded

The separate `towerd_expiry` target uses the [ordinary reactor](../src/reactor.hpp) with [test instrumentation](../tests/expiry_watch.hpp). It runs only in the local test procedure below. The release executable and PCIe experiment keep the existing 19-word request format.

- The storage owner brackets the wall-clock sample with two steady timestamps. The timed SET uses the sample at staging, after any asynchronous overwrite check. The trace derives the expected deadline from the successful SET arguments and this sample.
- A planned GET uses the wall time at lookup, including when its device read completes later. After checksum and exact-key validation the recorder reads the absolute expiry from the record header before cache eviction. A synchronous fallback uses its own execution sample. A collision, a missing index entry or a read answered inline cannot provide the same header evidence. The recorder distinguishes those paths.
- The socket owner writes the completed [request sample](../src/request_trace.hpp) to a size-sealed anonymous file. Each row appends the two steady timestamps in nanoseconds, wall time and deadline in whole milliseconds, outcome code and a completion marker stored last. The harness reads the file only after the server exits. At 960,000 rows it occupies 192,000,000 bytes. It contains no keys or payloads. The offline join uses connection number and sequence.
- The [checker](../ci/expiry_decisions.py) maps each command back to the original schedule. Every key belongs to a single serial client connection. The checker verifies owner, staging and GET timestamps, previous version, observed outcome and any available stored deadline. In these local tests the client and server share a Linux clock domain. The checker also compares each decision with the client’s earliest and latest possible expiry. Do not compare absolute steady timestamps this way across machines.

The instrumented [replay](../tests/expiry_replay.cpp) verifies that an overwrite probe can delay TTL start by 4 ms and that a live GET can finish after the deadline. A separate GET issued at the deadline gets nil. The tests also check the recorded deadline against the cold image, a disconnected reader, a missing key, a full recording and both possible chronologies of the original request.

## Timed reads under load

We repeated the [delayed queue comparison](probe-queue.md#scheduled-8515-workload) on a private 64 MiB SPDK NVMe/TCP RAM target. Each minute scheduled 16,000 commands per second, 85% GET and 15% SET, over 20 persistent mutual TLS connections to four owners. Storage reads had 120 µs of extra delay. Cleaning, active expiry and durable grouped writes were enabled. The cache was off. The order was queued, probes, probes, queued. These are diagnostic runs in a shared VM. The offline checker ran on the host during part of the series.

| Run | Policy | GET p99 ms | Timed GETs | Live | Expired on page | Other misses | At deadline | Uncertain live | Uncertain nil | Key 1,504 age ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Queued | 1,088.422 | 47,663 | 1,560 | 48 | 46,055 | 4 | 4 | 12 | 52 |
| 2 | Probes | 823.132 | 47,663 | 1,592 | 49 | 46,022 | 1 | 9 | 7 | 96 |
| 3 | Probes | 25.723 | 47,663 | 1,504 | 53 | 46,106 | 3 | 8 | 7 | 97 |
| 4 | Queued | 42.205 | 47,663 | 1,508 | 46 | 46,109 | 3 | 3 | 14 | 97 |

“Timed GETs” counts reads for which the latest SET requested PX 100. “Expired on page” means the header was present and the owner classified the record as expired. All other misses here were inline. An absent key with a passed deadline is consistent with earlier removal. The recorder cannot prove when removal happened. Uncertain reads straddle the client's timing bounds. They are a subset of the live and missing totals.

The [four summaries](results/docker-expiry-decisions.jsonl) cover 36,000 timed writes, 6,164 live timed GETs and 184,488 timed misses. All 6,360 planned reads of timed versions had exactly the expected stored deadline. The remaining 184,292 misses lacked a planned record. The largest steady bracket around a timed GET clock sample was 73.292 µs.

For key 1,504, version 280,325 and GET sequence 14,094 on connection 5, all four runs returned the expected 1 KiB value from owner 3. In run 3, 97.362958–97.363042 ms elapsed from staging to lookup and the wall-clock samples differed by 97 ms. The same schedule can produce a different interval when earlier requests delay the SET, as in run 1.

For [key 3,351](group-probes.md#interrupted-comparison), version 865,932 and GET sequence 43,373 on connection 12, the server ages were 96, 97, 96 and 97 ms. Every GET returned the expected value with its stored deadline intact. This is the schedule of another earlier client warning. These four runs had grouped probes disabled, so they check the timing of the pair without reproducing the earlier configuration.

All 3,840,000 commands completed. After each server kill the regular server checked every final key against the client ledger, for 31,280 checks. All 240 seconds missed the scheduled 250 µs GET target. Use these runs for ordering and deadline evidence. The instrumentation, shared host and artificial delay limit performance comparisons.

## Grouped overwrites

We then repeated the [grouped overwrite comparison](group-probes.md#workload-and-checks) with the same recorder and binaries. These tests use the regular target with no added read delay. The serial runs verify one overwrite at a time. The parallel option lets additional requests check their prior versions before the leader finishes. The two parallel trials recorded 2,326 and 240 follower joins. They also used the same PX 100 schedule as the original interruption on key 3,351.

| Run | Policy | GET p99 ms | Timed GETs | Live | Expired on page | Other misses | At deadline | Uncertain live | Uncertain nil | Key 3,351 age ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Serial | 64.094 | 47,663 | 1,534 | 45 | 46,084 | 3 | 5 | 9 | 96 |
| 2 | Parallel | 45.810 | 47,663 | 1,506 | 32 | 46,125 | 3 | 4 | 3 | 97 |
| 3 | Parallel | 0.440 | 47,663 | 1,505 | 22 | 46,136 | 0 | 0 | 0 | 96 |
| 4 | Serial | 0.990 | 47,663 | 1,511 | 29 | 46,123 | 0 | 2 | 0 | 96 |

All four GETs on key 3,351 returned the expected 8 KiB value from owner 3. The four wall-clock ages of key 1,504 were 98, 96, 97 and 97 ms. In these [four recordings](results/docker-expiry-groups.jsonl) every one of the 6,184 planned reads of a timed version matched the deadline recorded at staging.

In serial run 1 the observer measured a forward offset change of at least **3.739444 ms** between consecutive samples. The two samples fit inside a 5.676917 ms interval on the steady clock. An interval from SET staging to GET lookup might overlap if the earliest staging sample is at or before the right edge and the latest lookup sample is at or after the left edge. There were 2,646 such reads of timed versions. Of those, 2,622 spanned the entire interval even after allowing for sampling uncertainty. The shortest possible age at lookup among all 2,646 was **104.305 ms**. Every one could already have expired on steady time alone. The observer saw a step large enough to matter to a younger record, but this run did not test that coincidence.

The launcher file changed during this series. The shell reported a parsing error after it had saved all four verification receipts. The offline checks independently read every server decision and client timing record and verified their digests. We kept these four trials and ran the complete launcher again with an unchanged script and [live queue recording](queue-origins.md#recording-and-checking-a-run).

### Repeat with the queue recorder

| Run | Policy | GET p99 ms | Timed GETs | Live | Expired on page | Other misses | At deadline | Uncertain live | Uncertain nil | Key 3,351 age ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Serial | 0.600 | 47,663 | 1,511 | 22 | 46,130 | 0 | 1 | 0 | 96 |
| 2 | Parallel | 1.151 | 47,663 | 1,504 | 18 | 46,141 | 1 | 2 | 3 | 96 |
| 3 | Parallel | 0.453 | 47,663 | 1,504 | 22 | 46,137 | 0 | 0 | 2 | 96 |
| 4 | Serial | 0.501 | 47,663 | 1,508 | 24 | 46,131 | 1 | 0 | 3 | 96 |

The repeat completed with identical launcher hashes at start and finish. Its [four live reports](results/docker-expiry-origins.jsonl) each matched a fresh replay of the client recording byte for byte. All four GETs on key 3,351 again returned the expected value. This comparison reversed direction between pairs, so there is no consistent case for turning on parallel checks by default.

Across the three series the same test server and client binaries completed **11,520,000 commands**, including 1,728,000 durable SETs. All 93,840 final key checks agreed after server process loss. These checks cover 7,820 distinct keys reused across runs. All 720 one-second windows missed the scheduled 250 µs target. We used the recordings to check correctness and to separate sources of delay on a shared machine.

## Checking the original queue calculations

For the [original cloud incident](remote-ssd.md#how-much-waiting-had-accumulated-before-a-set-reply), we only have aggregate client counters. The [direct checker](../ci/set_waits.py) applies that same method to the four delayed runs with known individual timestamps. For each of the first five GETs following a SET on a connection, it checks four bounds independently. They cover time already waiting by SET send, time by SET reply, the number of reads over the estimated pre-send threshold and the number already beyond the run’s own GET p99 bin ceiling by SET reply. All 80 comparisons held.

| Run | Beyond p99 by SET reply, minimum | Observed | Tail before SET send | Tail during SET | Tail after SET | Tail outside earlier waits |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 725 | 6,957 | 99.431% | 0.252% | 0.225% | 0.092% |
| 2 | 825 | 7,140 | 99.091% | 0.545% | 0.270% | 0.095% |
| 3 | 850 | 6,536 | 84.547% | 6.580% | 6.306% | 2.567% |
| 4 | 1,300 | 6,739 | 91.191% | 4.016% | 3.468% | 1.325% |

The two count columns cover only positions one through five after each SET. The first is a minimum inferred from aggregate counters. The second counts the actual cases. Both use a strict comparison with that run's p99 ceiling.

The last four columns partition the cumulative scheduled latency of the slowest 8,160 GETs in each minute. This includes sixth GETs. Equal latencies favor the earlier scheduled slot. Count only time after the GET was due. Split time waiting for the preceding reply at the most recent SET send and verified reply. If there was no prior SET, all waiting falls into the third bucket. The remainder includes client dispatch and the GET's own round trip. Shares use time rather than request counts and are rounded independently.

In these runs, 84.5–99.4% of tail time had elapsed before the most recent SET was dispatched. That time may include replies to still earlier writes. These results validate the direction of the bounds on separate recordings. They cannot identify what triggered the seven original bursts or establish that the cloud had the same proportions.

The grouped comparison follows. A dash means the aggregate method cannot give the same guarantees. In runs 3 and 4 even the SET dispatch p99 was below the 6.25 ms separating a SET from its fifth following GET. Direct measurements still apply.

| Run | Beyond p99 by SET reply, minimum | Observed | Tail before SET send | Tail during SET | Tail after SET | Tail outside earlier waits |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 850 | 7,057 | 97.182% | 1.472% | 0.951% | 0.396% |
| 2 | 1,275 | 6,483 | 89.062% | 4.522% | 4.719% | 1.697% |
| 3 | – | 636 | 35.527% | 10.085% | 14.965% | 39.424% |
| 4 | – | 5,767 | 83.248% | 8.006% | 5.670% | 3.076% |

In the repeat all four SET dispatch p99s were below 0.44 ms. Across the six runs that met the assumptions above, all 120 applicable comparisons held.

| Run | Beyond p99 by SET reply, minimum | Observed | Tail before SET send | Tail during SET | Tail after SET | Tail outside earlier waits |
|---|---:|---:|---:|---:|---:|---:|
| 1 | – | 4,661 | 88.740% | 5.229% | 3.672% | 2.359% |
| 2 | – | 5,282 | 81.669% | 7.760% | 6.545% | 4.026% |
| 3 | – | 1,349 | 57.499% | 10.591% | 12.862% | 19.049% |
| 4 | – | 3,598 | 91.136% | 3.826% | 2.941% | 2.097% |

### Counting earlier slow reads

The [aggregate calculation](remote-ssd.md#how-many-slow-gets-were-already-ahead) bounds how many of the 8,160 slowest GETs in a minute were already behind other reads from that same set at their scheduled arrival. The [direct check](../ci/set_waits.py) sorts those 8,160 reads by scheduled slot on each connection. It counts previous tail reads within the stated distance and separately counts those whose actual replies were still outstanding by the required time. For each of the 60 applicable combinations of minute, distance and number of earlier reads, the first count met the minimum and the second met or exceeded the first. Six minutes were too fast to apply even the nine-slot bound.

For example, the parallel run at 45.810 ms p99 had a bin floor of 45.744128 ms. Use a distance of 20 slots and require two previous tail reads. The minimum is 5,470 reads. We found 7,824 with two earlier tail reads in range, also 7,824 with two earlier replies at least 20.744128 ms away. This tests the inference on a different run. Its measured counts cannot be assigned to the original cloud incident.

## Where the queue began

The latest SET can itself be behind earlier commands. To find the first one, [replay each connection](queue-origins.md#what-changes-in-replay) until a new request was due after the previous reply had finished. Count all GET waiting in that queue by its first command. Give just the first exchange zero service time for its followers, then separately remove all waiting on previous replies. Keep every other measured service time fixed. The resulting p99s describe the replay. A different schedule could change the service times.

The first two columns after the run number use total GET waiting across the minute. The last four describe the single GET with the most time waiting on its connection. Service runs from the later of scheduled arrival or the previous reply to verified completion, including client dispatch.

### With delayed reads

| Run | Wait in SET queues | Wait left after first removed | First removed p99 ms | No prior wait p99 ms | Peak wait ms | Earlier count | First service ms | Longest earlier service ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 10.90% | 93.12% | 1,041.236 | 2.245 | 1,256.785 | 824 | GET 48.340 | SET 73.392 |
| 2 | 15.45% | 82.77% | 766.509 | 1.700 | 1,076.281 | 162 | GET 101.184 | GET 517.450 |
| 3 | 22.82% | 69.45% | 17.433 | 1.337 | 83.925 | 158 | GET 6.823 | GET 41.785 |
| 4 | 20.42% | 86.17% | 35.521 | 1.587 | 161.970 | 162 | SET 5.348 | GET 60.460 |

### With grouped overwrites

| Run | Wait in SET queues | Wait left after first removed | First removed p99 ms | No prior wait p99 ms | Peak wait ms | Earlier count | First service ms | Longest earlier service ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 15.69% | 83.60% | 56.623 | 2.548 | 387.142 | 71 | GET 22.664 | SET 98.672 |
| 2 | 16.23% | 81.54% | 39.715 | 1.380 | 132.679 | 50 | GET 14.504 | GET 49.210 |
| 3 | 17.21% | 74.39% | 0.432 | 0.422 | 27.927 | 5 | GET 4.670 | SET 15.246 |
| 4 | 19.92% | 88.88% | 0.606 | 0.465 | 129.180 | 104 | GET 5.617 | SET 33.003 |

### With live queue recording

| Run | Wait in SET queues | Wait left after first removed | First removed p99 ms | No prior wait p99 ms | Peak wait ms | Earlier count | First service ms | Longest earlier service ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 32.60% | 92.54% | 0.562 | 0.460 | 160.772 | 24 | GET 1.258 | GET 66.826 |
| 2 | 31.90% | 77.42% | 0.677 | 0.539 | 102.487 | 47 | GET 2.911 | SET 33.021 |
| 3 | 19.64% | 67.55% | 0.441 | 0.421 | 44.910 | 6 | GET 1.446 | GET 38.348 |
| 4 | 14.66% | 74.75% | 0.483 | 0.426 | 146.102 | 22 | SET 18.319 | GET 36.603 |

In **each of the 12 minutes** the longest earlier exchange for the peak wait came after the first command in the queue. In live run 1 a GET waited 160.772 ms behind 24 commands. Its queue started with a 1.258 ms GET. A later GET took 66.826 ms. Removing the first exchange in replay would have left over 160 ms of that particular wait.

The first exchange alone explains much less of the delay on this shared host than in the [12 later uncached cloud recordings](queue-origins.md#what-changes-in-replay). Here 67.55–93.12% of waiting remained in each replay. On those remote clients just 1.39% remained across the 12 minutes combined. The local runs demonstrate how several delays can accumulate on one connection. They do not establish which mechanism predominated in the original cloud incident. Preserve individual exchanges, owner timings and controller completion records together on the next independent host test.

## Recovery without a final client ledger

We deliberately stopped the client after 35 seconds including preload. The harness killed the writer, recorded the stop time, exported the committed pages of all four owners, and verified each image with `towerctl`. It retained the server trace after process loss. The first attempt produced all artifacts but the harness rejected its own timeout because Python reported a remaining wait fractionally below 35 seconds. The corrected harness checks the timed-out process and verified artifacts. We inspected both the first capture and an independent repeat.

| Stop | Replies sent | SET replies | Values matched | Timed among matched | Absent after deadline | Unresolved keys | Key 1,504 age ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 542,806 | 81,421 | 7,350 | 14 | 468 | 2 | 98 |
| 2 | 542,007 | 81,301 | 7,353 | 14 | 464 | 3 | 98 |

The [stopped-image checker](../ci/expiry_stopped.py) verifies contiguous completed replies on each connection. It reconstructs the latest SET version and deadline for every key. The [inventory reader](../tests/expiry_replay.cpp) opens the four files without initializing or running maintenance. It checks placement, binary key and every value byte before reporting a version and stored deadline. An absent confirmed version is allowed only if its recorded deadline had passed by the time the harness observed the stop. This bounds the state at inspection and cannot date the deletion. Six matched records were still present with passed deadlines.

Each lane could also have one request with no recorded reply. If its next scheduled command is a SET, the checker allows the previous version, that specific next version or an absence consistent with expiry. It rejects unrelated versions. Across [both stops](results/docker-expiry-stopped.jsonl), four uncertain keys retained the previous version and one was absent. All five are excluded from the 14,703 exact matches and 932 expected absences. No other discrepancies were found. The 162,722 SET replies are server observations. We lack a final client ledger and exclude both stops from the completed-run totals. The storage target stayed powered throughout.

## Reproduction

Use the [local SPDK Docker setup](allocator.md#reproduce) with 12 logical CPUs, isolated loopback and no host devices. Use a fresh writable output mount at `/out` for each of the following five invocations, with the same build directory. The interruption command runs only the first delayed control.

```sh
TOWER_EXPIRY_WATCH=1 bash /src/ci/stall.sh probe-queue-delay
TOWER_EXPIRY_WATCH=1 bash /src/ci/stall.sh group-probes
TOWER_EXPIRY_WATCH=1 TOWER_QUEUE_ORIGINS=1 bash /src/ci/stall.sh group-probes
bash /src/ci/stall.sh expiry-interrupt
bash /src/ci/stall.sh expiry-interrupt
```

From the repository root, build the reader and check the published summaries.

```sh
cmake --build build --target expiry_replay queue_replay
./build/expiry_replay decisions
python3 -B ci/expiry_decisions.py --results docs/results/docker-expiry-decisions.jsonl
python3 -B ci/expiry_decisions.py --grouped --results docs/results/docker-expiry-groups.jsonl
python3 -B ci/expiry_decisions.py --grouped --results docs/results/docker-expiry-origins.jsonl
python3 -B ci/expiry_stopped.py --results docs/results/docker-expiry-stopped.jsonl
python3 -B tests/expiry_decision_results.py
```

With the five output directories saved as `$SERIES`, `$GROUPED`, `$LIVE`, `$FIRST` and `$SECOND`, regenerate the summaries. Raw shared-memory files and images stay local. The repository retains digests, counts, timing summaries, both watched pairs and the boundary cases.

```sh
case_name=cycle-nativepostcheckdelay-16000-mtls-7820-packed-1
python3 -B ci/expiry_decisions.py --collect "$SERIES" > decisions.jsonl
python3 -B ci/expiry_decisions.py --grouped --collect "$GROUPED" > groups.jsonl
python3 -B ci/expiry_decisions.py --grouped --collect "$LIVE" > origins.jsonl
python3 -B ci/expiry_stopped.py --collect "$FIRST/$case_name" "$SECOND/$case_name" > stops.jsonl
python3 -B ci/expiry_decisions.py --lookup "$FIRST/$case_name/expiry.bin" --version 280325 --lane 5 --seq 14094
```

For a new client warning, substitute its version, lane and sequence in the last command. A missing completion marker, wrong version or intervening write prevents that lookup from being used as evidence. A valid trace reports both the wall-clock decision and a time interval on the steady clock. The full stopped-image comparison also requires a complete prefix per lane and the watched pair. Earlier interruptions can still be inspected individually.
