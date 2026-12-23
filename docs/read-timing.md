# Following a GET through the NVMe/TCP target

**The largest source of queueing in these local spikes was time a SET waited on its owner before issue.** In the most affected recorded run, scheduled GET p99 was 136.58 ms. In a serial connection replay, removing only the owner wait for SETs left 69.34 ms. Removing every SET's entire commit interval instead left 99.61 ms. Removing only GET processing inside the storage target left 128.45 ms. These are sensitivity tests with the original service times frozen. They give no reason to weaken the durable write barrier.

The test uses Linux on Docker Desktop, with a RAM target, an authenticated client and TowerDB sharing a kernel. The [original virtual SSD incident](remote-ssd.md#what-caused-the-47-ms-tail) was on two cloud hosts. At least [8,039 reads there waited 40 ms](ssd-waits.md#before-the-client-sent-the-get) just for preceding replies. The original recording lacks the command identities and independent timestamps needed to assign that delay to one trigger.

The [four-controller extension](controller-reads.md) uses a file-backed target and checks command reuse across controllers, including overlap with another controller's file flush.

## Timing the repeats

Each trial starts with an empty 64 MiB NVMe/TCP namespace. SPDK runs on CPU 1, native owners on 2, 4, 6 and 8, and two Linux client workers on 10 and 11. The [driver](../ci/endpoint_trial.py) uses mutual TLS and AUTH on loopback. It preloads 7,820 mixed-width records with keys up to 256 bytes and values up to 8 KiB. It schedules 16,000 commands/s for 12 seconds on 20 serial connections with the 85/15 mix, 100 ms expiry on every sixteenth write group, a 93% reclamation threshold, packed and scaled cleaning, and durable groups of up to eight SETs. Both flushes stay enabled. Read depth is eight per owner. The cache and shared reads are off.

**Plain** uses the regular binaries. **Timed** adds command, poll, expiry and per-request recording. The main runs have no injected delays. GET and SET p99 include time from scheduled arrival to client verification. RTT starts at dispatch. A late GET takes at least 250 µs. Peak backlog is sampled only at one-second boundaries. A burst can clear between samples.

### First eight trials

| Run | Build | Center s | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Peak backlog |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | plain | — | 564.2 | 459.8 | 720.9 | 4,221 | 0 |
| 2 | timed | — | 592.9 | 473.1 | 768.0 | 4,548 | 0 |
| 3 | timed | — | 573.4 | 461.8 | 709.6 | 4,257 | 8 |
| 4 | plain | — | 93,192.2 | 730.1 | 94,371.8 | 9,913 | 1,178 |
| 5 | plain | — | 579.6 | 450.0 | 725.0 | 4,340 | 3 |
| 6 | timed | — | 585.7 | 469.0 | 740.4 | 4,318 | 1 |
| 7 | timed | — | 649.2 | 494.6 | 802.8 | 4,881 | 0 |
| 8 | plain | — | 260,309.0 | 764.9 | 261,881.9 | 14,286 | 3 |

In [this series](results/docker-read-timing.jsonl), runs 4 and 8 reached 93.19 and 260.31 ms. Both used the ordinary binaries. The four measured schedules all missed the [predicted minute windows](guest-period.md#two-timing-predictions). Plain runs in this series lack absolute origins. This order cannot establish that instrumentation improved latency.

### Compare the same two timings on each build

For the [paired series](results/docker-read-timing-paired.jsonl), pick the next eligible minute on the earlier guest clock and then a center every 30 seconds. Start preload and the client 6.5 seconds before the center. Check that the actual schedule starts four to eight seconds before it. Every odd run spans a predicted minute and every even run starts between them. The plain runs also announce the origin. Both builds run at both timings.

| Run | Build | Center s | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Peak backlog |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | timed | 1223016 | 31,326.2 | 621.6 | 32,407.6 | 8,871 | 1,160 |
| 2 | plain | 1223046 | 562.2 | 451.6 | 719.9 | 4,144 | 0 |
| 3 | timed | 1223076 | 86,245.4 | 799.7 | 88,080.4 | 12,402 | 24 |
| 4 | timed | 1223106 | 563.2 | 449.0 | 711.7 | 4,178 | 12 |
| 5 | plain | 1223136 | 103,415.8 | 733.2 | 104,726.5 | 12,734 | 603 |
| 6 | timed | 1223166 | 575.5 | 467.5 | 728.1 | 4,236 | 2 |
| 7 | timed | 1223196 | 136,577.0 | 819.2 | 137,625.6 | 13,676 | 167 |
| 8 | timed | 1223226 | 559.1 | 458.2 | 703.5 | 4,101 | 0 |

All four odd runs reached **31.33–136.58 ms** p99. All four even runs were between **559.1 and 575.5 µs**. Neither build met the goal. The minute association held across builds. The earlier [CPU-only experiment](guest-period.md#two-timing-predictions) also found gaps without a database. We cannot identify a host scheduling cause from the guest clocks.

## Matching commands and polls

The test-only [target](../ci/read_target.c) wraps SPDK's request execution and completion entry points on one CPU. It records the queue ID, command ID, first sector, block count and the two monotonic timestamps. The [initiator](../src/nvme.cpp) records these identities with the actual foreground GET, from immediately before submission through the callback. Each owner keeps a [poll history](../tests/read_clock.hpp) for intervals when a measured read is outstanding. The command's offset and poll count select its exact slice. Requests can share a poll.

The [decoder](../ci/read_timing.py) matches the client lane and sequence to the request and its owner. It then requires the same queue, command ID, sector and length within the command lifetime. A command ID can recur after completion. No target execution may serve as evidence twice. The decoder checks poll order and the enclosing samples, rejects lost owner records and cross-checks each command of at least 250 µs against the independent owner log. No key, value or credential enters the timing fields.

Of 1,632,000 GETs across ten timed schedules, **1,558,824** matched a foreground storage command. The rest were inline, including misses. All GETs count for acceptance. The target recorded 3,241,481 completed reads including background work, preload and restart. In the [separate positive control](results/docker-read-timing-pilot.jsonl) the target spent at least 350 µs inside every 256th read. All 619 of those matched to a measured GET lasted at least 350 µs. A [fresh build of the runner](results/docker-read-timing-repeat.jsonl) repeated the control and matched 633 injected delays. The shortest measured service among them was 350,458 ns in each run.

The following p99s in µs use the same storage-backed GET population within each row. Percentiles do not add.

- **Issue to target** ends when the target starts execution. It includes submission, transport and any processing before that marker.
- **Target** ends when the target hands the completed request back to its transport.
- **Next poll** ends at the initiator's first completion poll starting at or after that marker. If the callback runs in a poll that started earlier, this wait is zero. This clock measures the gap until a poll. Response bytes may still be in transit.
- **Delivery** covers the remaining interval to the NVMe callback, including any further polling or transport work. **Consume** runs from callback to the owner beginning to process the result.
- **Command** spans issue to callback, excluding consume.

### First series

| Run | Reads | Issue to target | Target | Next poll | Delivery | Consume | Command |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 | 155,884 | 47.5 | 8.0 | 6.0 | 16.5 | 6.2 | 75.6 |
| 3 | 155,878 | 44.0 | 6.5 | 5.9 | 16.4 | 6.2 | 71.8 |
| 6 | 155,884 | 45.0 | 6.4 | 6.1 | 17.5 | 6.3 | 73.0 |
| 7 | 155,882 | 52.8 | 8.1 | 6.5 | 20.5 | 6.8 | 84.5 |

### Paired series

| Run | Reads | Issue to target | Target | Next poll | Delivery | Consume | Command |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 155,888 | 86.9 | 13.2 | 11.3 | 28.7 | 7.9 | 164.1 |
| 3 | 155,874 | 145.9 | 21.8 | 17.8 | 43.1 | 11.4 | 246.3 |
| 4 | 155,883 | 43.4 | 7.5 | 5.8 | 16.5 | 6.2 | 72.2 |
| 6 | 155,887 | 42.3 | 7.8 | 6.0 | 18.7 | 6.2 | 73.2 |
| 7 | 155,881 | 155.9 | 24.1 | 23.1 | 51.1 | 13.0 | 267.3 |
| 8 | 155,883 | 42.2 | 7.6 | 5.5 | 16.9 | 6.2 | 68.0 |

Of the matched reads, 20,859 completed inside an earlier poll, 94,793 had one poll starting at or after target completion and 1,443,172 had at least two. The time to the next poll alone is a poor estimate of how long it takes to see the response.

## When the deadline passed

For each storage-backed GET, count the first stage to reach 250 µs. Prior covers the previous reply, dispatch the remaining client wait, admission the time from dispatch until server admission, and owner the time through issue of the storage command. The next five stages are defined above. Result runs from consumption to reply readiness. Reply ends with client verification.

| Run | Prior | Dispatch | Admission | Owner | Outbound | Target | Poll | Delivery | Consume | Result | Reply |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3,657 | 653 | 1,781 | 855 | 566 | 74 | 85 | 193 | 44 | 40 | 542 |
| 3 | 6,457 | 1,015 | 1,892 | 794 | 654 | 78 | 77 | 216 | 42 | 27 | 602 |
| 4 | 22 | 609 | 1,643 | 694 | 393 | 54 | 59 | 164 | 26 | 17 | 340 |
| 6 | 100 | 582 | 1,661 | 698 | 436 | 50 | 59 | 140 | 26 | 22 | 314 |
| 7 | 6,940 | 1,316 | 1,817 | 749 | 711 | 123 | 113 | 291 | 71 | 39 | 925 |
| 8 | 1 | 541 | 1,682 | 717 | 418 | 49 | 43 | 124 | 20 | 20 | 352 |

Across both series, 62,843 storage-backed GETs missed the deadline. Of these, 632 first crossed the deadline during target execution and 633 during the wait for the next poll. The individual target interval alone reached 250 µs in 192 cases. The next-poll interval alone did so in 511. A request can reach its deadline partway through a much shorter interval.

### Testing the earlier predictions

Apply the two windows to **scheduled arrivals** on the Linux guest. Assign the minute first, then the short window, then all remaining reads. Counts give late GETs / all GETs in each category. The last three columns are p99 in µs among the remaining reads. Target and next-poll timings cover the subset with storage commands.

| Run | Minute misses | Short misses | Other misses | Other p99 µs | Other target µs | Other next poll µs |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5,312 / 27,200 | 3,352 / 12,757 | 207 / 123,243 | 71.7 | 3.5 | 4.5 |
| 3 | 8,366 / 27,200 | 3,777 / 12,756 | 259 / 123,244 | 76.0 | 3.5 | 4.5 |
| 4 | 0 / 0 | 4,058 / 15,306 | 120 / 147,894 | 66.6 | 3.5 | 4.3 |
| 6 | 0 / 0 | 3,999 / 15,302 | 237 / 147,898 | 68.1 | 3.6 | 4.4 |
| 7 | 8,596 / 27,200 | 4,196 / 12,728 | 884 / 123,272 | 205.3 | 7.7 | 5.9 |
| 8 | 0 / 0 | 4,025 / 15,286 | 76 / 147,914 | 64.6 | 3.4 | 4.2 |

Across all ten timed schedules, the two predicted windows contained 62,549 of 65,468 misses. Outside both windows, 2,919 of 1,405,044 GETs were late. Among the 1,342,524 storage-backed reads outside, only two had at least 250 µs of target execution and 15 had at least 250 µs until the next poll. This comparison never removes a sample from the reported latency.

## Replaying shorter stages

For each command in its recorded order, subtract the later of scheduled arrival or previous verified completion from its finish. This gives service including any dispatch work still needed. Remove only the indicated interval, then add the shortened service to the later of arrival or previous **replayed** finish. The unmodified replay must recover each completion exactly. Preserve the measured work on other requests and retain all arrival times, group membership and expiry outcomes. Earlier commands can delay later reads, so rerank all GETs after each change.

Each time column is scheduled GET p99 in µs. Remove only the named interval. Zero command covers a GET from NVMe issue to callback. Zero SET RTT removes an entire SET exchange while keeping client dispatch overhead. The last columns count actual GETs reaching the original 47.185920 ms bin floor and the subset already over that threshold waiting for the prior reply.

| Run | Observed | Zero target | Zero poll wait | Zero command | Zero SET RTT | ≥47.186 ms | Prior ≥47.186 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 31,326.2 | 30,801.9 | 29,786.1 | 15,089.7 | 5,562.4 | 1,016 | 993 |
| 3 | 86,245.4 | 78,643.2 | 81,526.8 | 56,361.0 | 7,725.1 | 3,886 | 3,845 |
| 4 | 563.2 | 557.1 | 557.1 | 485.9 | 563.2 | 0 | 0 |
| 6 | 575.5 | 568.3 | 568.3 | 503.8 | 573.4 | 0 | 0 |
| 7 | 136,577.0 | 128,450.6 | 128,188.4 | 83,492.9 | 21,954.6 | 5,305 | 5,265 |
| 8 | 559.1 | 554.0 | 553.0 | 488.4 | 559.1 | 0 | 0 |

All 10,207 measured GETs this slow were due in the three instrumented minute windows. **10,103 had already waited that long for the previous reply.**

### Which part of a SET?

Each column after Observed removes one interval from SETs only. Admission ends at server admission. Inbound covers forwarding through dequeue. Queue ends when the owner issues the SET. Prepare ends at the publication submission marker. The next four intervals end at data completion, the first flush, descriptor completion and the final flush. Reply ends at client verification. Commit combines the four publication intervals. Grouped SETs can share publication work, and these elapsed times include software progress.

| Run | Observed | Admission | Inbound | Queue | Prepare | Data | Flush | Descriptor | Final | Reply | Commit |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 31,326.2 | 29,851.6 | 30,441.5 | 19,955.7 | 27,918.3 | 26,083.3 | 30,736.4 | 30,834.7 | 30,539.8 | 26,738.7 | 24,018.9 |
| 3 | 86,245.4 | 81,657.9 | 84,017.2 | 30,933.0 | 77,332.5 | 71,696.4 | 81,788.9 | 80,478.2 | 83,099.6 | 80,085.0 | 64,028.7 |
| 4 | 563.2 | 563.2 | 563.2 | 563.2 | 563.2 | 563.2 | 563.2 | 563.2 | 563.2 | 563.2 | 563.2 |
| 6 | 575.5 | 575.5 | 575.5 | 575.5 | 575.5 | 575.5 | 575.5 | 575.5 | 575.5 | 575.5 | 574.5 |
| 7 | 136,577.0 | 129,105.9 | 133,824.5 | 69,337.1 | 127,926.3 | 115,605.5 | 131,989.5 | 131,989.5 | 130,678.8 | 122,159.1 | 99,614.7 |
| 8 | 559.1 | 559.1 | 559.1 | 559.1 | 559.1 | 559.1 | 559.1 | 559.1 | 559.1 | 559.1 | 559.1 |

For all three timed minute windows, removing queue time helped more than removing the entire commit interval. In the other three timed runs the same queue change had little effect. The replay holds competition for the owner and drive fixed.

### What overlapped the SET queue?

For each SET, start at dequeue on the storage owner, or at admission on a local connection. End at issue. Across this interval, intersect two sets of timestamps on the same owner.

- Union the publication intervals of all other foreground SETs, from submission through the final flush. This counts a group of shared publications just once. The queued SET's own publication cannot precede its issue.
- Union [owner phases](owner-watch.md#reading-the-owner-data) of at least 250 µs. A phase can include active work, a scheduling delay or an intentional socket wait.

Total wait sums all SETs in milliseconds. Concurrent SETs can wait through the same interval. The next four percentages partition this total. Each of the last three columns reports replayed GET p99 in µs after removing one type of SET wait. Commit overlap includes Both, other wait excludes all foreground commit overlap, and phase overlap includes Both.

| Run | Total wait ms | Commit only | Phase only | Both | Neither | Remove commit overlap | Remove other wait | Remove phase overlap |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 928.6 | 14.5% | 30.3% | 2.9% | 52.3% | 29,294.6 | 21,561.3 | 25,362.4 |
| 3 | 2,609.6 | 13.5% | 32.2% | 8.9% | 45.3% | 70,778.9 | 40,828.9 | 51,314.7 |
| 4 | 97.3 | 8.9% | 1.0% | 0.0% | 90.0% | 563.2 | 563.2 | 563.2 |
| 6 | 103.0 | 7.5% | 2.2% | 0.0% | 90.3% | 575.5 | 575.5 | 575.5 |
| 7 | 2,457.7 | 15.1% | 30.1% | 6.5% | 48.4% | 119,799.8 | 82,968.6 | 98,828.3 |
| 8 | 85.2 | 7.8% | 0.0% | 0.0% | 92.2% | 559.1 | 559.1 | 559.1 |

Only 17–23% of SET wait overlapped an earlier foreground commit in the three affected runs. In run 7, removing those intervals left 119.80 ms. Removing the complementary wait left 82.97 ms. Nearly half the time in these three runs had neither marker. These intervals include normal short owner turns. They can also contain cleaning, expiry and overwrite probes. This test cannot attribute the unmarked portion to any one of them. The [follow-up queue clock](queue-clock.md) measures these states on short and long turns, then tests wider batches with the ordinary binaries.

## Recovery

Every trial force-stopped the database after the load, left the RAM target powered, waited for the short expiries and reopened using the ordinary native server. The two main series completed 3,072,000 commands including 460,800 durable writes with no refusals. All 125,120 expected values and absences matched the client ledger. Including both positive controls gives 140,760 restart checks. The command traces also checked 75,820 GETs after timed SETs in the main series. These checks cover process loss in this fixture. See the [separate virtual SSD results](remote-ssd.md#recovery-coverage) for the reset requirement. Hardware power interruption remains open.

## Reproduce

From the repository root, validate the retained rows and regenerate the tables.

```sh
python3 -B tests/read_timing_results.py
python3 -B ci/read_timing.py --results docs/results/docker-read-timing-pilot.jsonl --pilot
python3 -B ci/read_timing.py --results docs/results/docker-read-timing.jsonl
python3 -B ci/read_timing.py --results docs/results/docker-read-timing-paired.jsonl --paired
```

For new recordings use the [allocator image](allocator.md#reproduce) with guest CPUs 1 through 11 available. The [runner](../ci/read_timing.sh) builds the test binaries and uses a new private directory inside the output mount. Docker must have networking disabled. No device passthrough is needed. The test target opens one loopback NVMe/TCP listener. Keep raw logs private. The phase reference is specific to this guest session. A new machine needs independent calibration before using that reference to predict delays.

```sh
out=$(mktemp -d)
docker run --rm --init --network none --shm-size=1g \
  -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash /src/ci/read_timing.sh
```

For just the positive control, append `--pilot` to the runner command. Use `--collect` with a raw trial directory in place of `--results` with a summary file. Compact results retain hashes of the recordings. Reproducing individual time joins requires the raw files.
