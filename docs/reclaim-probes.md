# Checking a queued SET during a cleaner flush

**Experimental and off by default.** The [previous remote test](cleaner-duty.md#two-host-results) found that SETs still waited for the cleaner even when it ran less often. An uncached overwrite normally has to read the old record to check the full key. The shared [native and Seastar reactor](../src/reactor.hpp) can submit that read while the cleaner is publishing the relocated records.

## Ordering

Enable `--reclaim-probes` with `--async-reclaim --async-probes --work-budgets` on a durable ring. The existing SPDK overlap and asynchronous write requirements apply.

1. Finish reading the cleaner's sources, drain prior GETs and stage relocation. Only during publication can the first queued SET or a new arrival at the head start its check. It must be unconditional. An expiring SET needs the existing TTL probe option. Expiry and source selection do not open this window.
2. Skip unsealed, cached or newly relocated records. Check the projected space after relocation, including the early cleaning allowance. If the SET could require more cleaning, leave it in the queue. Otherwise, charge one group credit, reserve the last foreground slot and account for all GET submissions since the last drain. Optional follower probes keep their usual depth and key checks.
3. Hold subsequent reads of the changing key. Validate the record and release the read buffer as soon as it completes. If the cleaner finishes first, wait for the read. If verification finishes first, wait for the cleaner's final flush. No other relocation can run underneath the pending SET. A collision uses the ordinary full-key lookup.
4. Recheck the address at staging. Start any TTL at this point. The existing rules for independent GETs, grouping, data publication and both flushes still apply. A disconnect detaches the reply and leaves the accepted write pending. No disk layout or protocol changes are required.

INFO reports `reclaim_probes`. With the flag set, `reclaim_probe_reads` counts leader reads started during publication, a subset of `probe_reads`. `reclaim_probe_ready` counts those already observed complete when the cleaner's final flush returns. A read completing on the same poll after that observation only increments the first counter. Use `reactor_I_` on multiple owners. The [earlier GET overlap](early-probes.md) has separate counters.

## Recovery and ordering checks

The [reactor tests](../tests/reactor.cpp) exercise both completion orders, arrivals before and after staging, full-size binary keys and values, TTL, a detached writer, storage pressure, group checks, a short DMA transfer, a read error and a failed final cleaner barrier. The [fault model](../tests/crash.cpp) checks 1,240 histories across both completion orders with separate and coalesced relocation writes. It interrupts reads, writes and barriers, varies the persisted prefix and reopens stable bytes on a new device. All **150 histories with an acknowledgment** recovered the replacement. The rest recovered a complete old or new record. Five unrelated records survived each history.

The [socket test](../tests/runtime_reclaim.py) uses a new SPDK NVMe/TCP RAM target each time. It delays reads by 45 ms and writes by 30 ms. The client queues SET and GET of the same 256-byte key during a six-record checkpoint. It verifies the 8 KiB update, kills the process and checks all six records on the other runtime. All eight reopens passed. The device stayed powered.

| Runtime | Policy | SET acknowledgment, ms | Through GET reply, ms |
|---|---|---:|---:|
| Native | Default | 201.3–213.1 | 248.6–259.3 |
| Native | Overlap | 166.2–180.5 | 211.4–225.7 |
| Seastar | Default | 214.6–232.0 | 257.5–278.2 |
| Seastar | Overlap | 166.8–171.1 | 212.3–216.4 |

The [eight observations](results/docker-reclaim-probes.txt) give runtime, flag, nanoseconds to acknowledgment and nanoseconds through the following GET. Each overlap run completed exactly one verification read before the cleaner returned. These injected delays establish the ordering effect. Two samples per configuration cannot estimate p99.

## Two-host results

**Keep overlap off by default.** Scheduled GET p99 fell by 71%, 65% and 62% in the first three pairs, then rose from 33.686 to 253.755 ms. The fourth pair had a lower round-trip p99 with overlap enabled even as the scheduled tail grew. None of the 480 one-second windows met the 250 µs target. The share of late GETs fell only from 98.74% to 98.39% across the four pairs.

On December 23, 2026, [59acc32](https://github.com/nphase/towerdb/commit/59acc327c0eadc6aae08519d079f72172586abb6) ran on a new pair of N2 machines in us-central1-a. Four native owners on the 16-vCPU server used SPDK on a virtual PCIe Local SSD. An eight-vCPU client connected over private TCP with mutual TLS. Each minute used the same 58,000 mixed records with the cache off, 20 ordered connections and 16,000 scheduled operations/s. Each pair compares adjacent runs with equal instrumentation and opposite settings. The [eight ledgers](results/gce-reclaim-probes.jsonl) cover 6,528,000 GETs and 1,152,000 acknowledged durable SETs with zero refusals. Every run passed the initial cold open after draining replies, SIGKILL and a controlled reset.

The first table measures scheduled latency and round-trip time (RTT) at the client. A late GET took at least 250 µs from scheduled arrival through verification. The second table sums the [time per SET](results/gce-reclaim-probes-timing.jsonl) on each storage owner. Queue time starts at local admission or remote dequeue and ends when the owner starts work. Preparation continues through data submission. These sums can exceed elapsed wall time because multiple requests wait together.

| Run | Overlap | Trace | GET p99 ms | GET RTT p99 ms | SET p99 ms | Late GETs | Checks started early | Ready before flush | Min free pages |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | no | yes | 411.566 | 4.850 | 412.615 | 804,701 | 0 | 0 | 1,779 |
| 2 | yes | yes | 119.538 | 4.391 | 120.717 | 802,894 | 53,685 | 16,619 | 1,930 |
| 3 | yes | no | 198.181 | 4.174 | 198.967 | 802,344 | 54,113 | 12,734 | 1,509 |
| 4 | no | no | 566.231 | 5.595 | 567.280 | 810,014 | 0 | 0 | 1,657 |
| 5 | yes | yes | 200.278 | 4.760 | 201.589 | 805,108 | 55,651 | 26,473 | 934 |
| 6 | no | yes | 520.618 | 4.719 | 521.667 | 804,255 | 0 | 0 | 2,008 |
| 7 | no | no | 33.686 | 4.489 | 34.734 | 803,988 | 0 | 0 | 1,856 |
| 8 | yes | no | 253.755 | 4.211 | 254.804 | 800,977 | 55,150 | 16,106 | 1,972 |

| Run | SET queue s | Preparation s | Through submission s | Through submission p99 µs | At least 1 ms | Overlapping verification s |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 198.160 | 52.295 | 250.455 | 8,196.9 | 79,545 | 0.000 |
| 2 | 160.643 | 55.233 | 215.875 | 7,494.1 | 67,371 | 9.243 |
| 5 | 199.538 | 63.988 | 263.526 | 8,306.9 | 82,290 | 11.129 |
| 6 | 190.892 | 51.189 | 242.081 | 7,798.9 | 77,464 | 0.000 |

The owner counters show 218,599 checks started early, of which 71,932 (32.9%) completed before the final cleaner flush returned. Intersecting the independent probe and cleaner timestamps reproduced every traced owner's counts. The first traced pair saved 34.580 cumulative seconds through data submission. The other traced pair spent **21.445 seconds more** despite sharing 11.129 seconds of read time with the cleaner. Starting the read earlier changes which phase accounts for a wait. It does not guarantee a faster write.

## How the backlog grew

In the [four full traces](results/gce-reclaim-probes-backlog.jsonl), **394,680 of 397,719 GETs (99.24%)** at or above the original 47.186 ms threshold had already waited that long for the previous reply. No GET took that long after removing its prior wait. The remaining 3,039 crossed the threshold only when both parts were combined. The exact lower edge of the [original histogram bin](remote-ssd.md#what-caused-the-47-ms-tail) is 47,185,920 ns.

The [connection replay](../ci/serial_backlog.py) matches all 960,000 commands per trace by socket and sequence. Each socket has a 1.25 ms interval between scheduled arrivals. For the GET with the longest wait, walk back to the last exchange that started without waiting for a prior reply. Charge each preceding command from the later of its due time and the previous reply through verification. Subtract 1.25 ms for each command. The signed GET and SET totals sum to the observed wait, to the nanosecond. A negative value means that class of commands helped the socket catch up.

| Run | GET p99 ms | Without prior waits ms | Longest GET wait ms | Earlier commands | Slowest service ms | GET excess ms | SET excess ms |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 411.566 | 4.866 | 532.610 | 1,574 | 18.298 | -29.094 | +561.704 |
| 2 | 119.538 | 4.399 | 258.700 | 2,334 | 15.492 | -465.982 | +724.682 |
| 5 | 200.278 | 4.776 | 333.441 | 2,795 | 19.769 | -671.083 | +1004.524 |
| 6 | 520.618 | 4.735 | 642.467 | 3,142 | 18.198 | -385.173 | +1027.640 |

| Run | GETs ≥47.186 ms | Prior wait ≥47.186 ms | Remaining ≥47.186 ms | Both | Only the sum | GETs still late at 250 µs after removing prior waits |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 143,273 | 142,305 | 0 | 0 | 968 | 793,097 |
| 2 | 32,709 | 32,264 | 0 | 0 | 445 | 792,529 |
| 5 | 95,473 | 94,320 | 0 | 0 | 1,153 | 792,487 |
| 6 | 126,264 | 125,791 | 0 | 0 | 473 | 792,550 |

In run 6 the socket completed 472 SETs at an average cost of 3.427 ms each. Waiting on the storage owner accounted for 2.459 ms per SET. The 2,670 earlier GETs averaged 1.106 ms each. The largest single exchange in that sequence was 18.198 ms. The resulting 642.467 ms wait accumulated across the entire sequence. In all four traces, deleting only the first exchange of each busy period in replay left GET p99 at 408.945, 116.392, 198.705 and 518.521 ms respectively. Even removing every prior wait left 3,170,663 of 3,264,000 GETs (97.14%) missing 250 µs. The remaining time includes dispatch once the socket becomes available.

### Which delays mattered

The [stage replay](../ci/backlog_budget.py) starts with the exact arrivals and service times. It caps one measured interval per command at 250 µs unless labeled otherwise and recomputes each subsequent wait on that socket. It keeps dispatch after the previous reply and all unrelated costs. “Outside” includes transport, client work and delays before server admission. The final column removes the owner waits of both GETs and SETs plus GET data I/O entirely. All entries are scheduled GET p99 in milliseconds.

| Run | Observed | Descriptor | GET I/O | Outside | SET queue | GET queue | Both queues at 1.25 ms | Both queues | Both queues and GET I/O | Remove both queues and GET I/O |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 411.566 | 411.566 | 272.630 | 392.692 | 20.120 | 10.633 | 3.826 | 2.515 | 1.786 | 1.290 |
| 2 | 119.538 | 119.276 | 50.266 | 103.416 | 11.420 | 8.978 | 3.875 | 2.757 | 2.005 | 1.499 |
| 5 | 200.278 | 191.889 | 77.726 | 167.772 | 11.862 | 10.306 | 4.022 | 2.716 | 2.163 | 1.640 |
| 6 | 520.618 | 520.618 | 329.777 | 487.588 | 15.745 | 8.880 | 3.723 | 2.564 | 1.827 | 1.329 |

Capping **only the owner queue**, even at the much looser per-socket spacing of 1.25 ms, brought all four replays below 4.1 ms. Capping descriptor writes alone left p99 above 119 ms. Shortening only the time outside the server left it above 103 ms. The [replay records](results/gce-reclaim-probes-budgets.jsonl) include the observed baseline, late counts and total wait for every case. This isolates sensitivity to each stage. A real scheduler change would also change how requests collide, group and share the drive.

### Why compare host pairs

The unpaced traced controls here and in the [previous experiment](results/gce-duty.jsonl) used the same schedule. For each pair, runs 1 and 6 supply 59 complete seconds each. Of 2,600,888 NVMe reads on the new pair, 791,913 (30.45%) took at least 250 µs through callback, up from 339,401 of 2,647,729 (12.82%). Only 19 of those delayed reads on the new pair included a poll gap of at least 250 µs. There were 161 reads lasting at least 5 ms compared with zero previously. These counts include foreground, verification and maintenance reads.

The measured GET owner queue p99 rose from 266–287 µs to 4.19–4.31 ms across those controls. Their GET data p99 rose from 293–307 µs to 1.57–1.61 ms. A callback includes the guest and virtual storage path. The hosts and software revision changed together. The [first 47 ms run](remote-ssd.md#what-caused-the-47-ms-tail) has no per-command recording, so the initiating event in that run remains unknown.

## What occupied the storage owners

**Test cleaner source reads first.** Across the four traces, 458.992 seconds of cumulative GET and SET waiting overlapped the cleaner planning and reading the records it would move. That represents 57.27% of the 801.435 seconds overlapping any maintenance. In every trace, removing just the queue time that overlapped this stage in a fixed replay lowered GET p99 more than doing the same for any other single maintenance stage. Even this optimistic replay missed 250 µs.

The [activity calculation](../ci/queue_exposure.py) divides each command’s owner wait into disjoint intervals. Foreground work spans issue through reply readiness. Maintenance spans the entire cleaning or expiry slice. A later GET reached that same owner strictly after the waiting request. “Other GETs alone” includes earlier and simultaneous GETs, with or without later GETs, as long as no SET or maintenance was active. “Mixed” means two or more classes of work among GET, SET and maintenance. The unclassified time can include other work on the owner.

The first table sums seconds across requests. The second gives scheduled GET p99 in milliseconds after deleting the specified part of each command’s owner wait and rebuilding all 20 socket queues. “Any” includes overlapping classes, so those columns cannot be added. In the third table each pair gives **cumulative seconds of queue overlap / replayed GET p99 in milliseconds** for that single stage. Source reads include planning. Read drain runs from the last source completion until all prior GETs have drained. Staging ends when publication starts.

| Run | Waiting | Total s | Later GETs alone s | Other GETs alone s | SETs alone s | Maintenance alone s | Mixed s | Uncovered s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | GET | 205.989 | 8.574 | 40.783 | 51.648 | 43.345 | 60.393 | 1.246 |
| 1 | SET | 198.160 | 14.725 | 17.688 | 28.808 | 56.770 | 79.019 | 1.150 |
| 2 | GET | 168.437 | 3.076 | 38.609 | 26.996 | 31.726 | 67.178 | 0.851 |
| 2 | SET | 160.643 | 5.645 | 16.596 | 15.631 | 41.725 | 80.368 | 0.678 |
| 5 | GET | 186.032 | 4.622 | 34.895 | 32.182 | 32.442 | 81.001 | 0.889 |
| 5 | SET | 199.538 | 8.794 | 14.694 | 23.071 | 46.040 | 106.179 | 0.759 |
| 6 | GET | 199.821 | 8.126 | 40.970 | 49.135 | 42.092 | 58.255 | 1.243 |
| 6 | SET | 190.892 | 13.905 | 17.384 | 26.820 | 55.410 | 76.226 | 1.147 |

| Run | Observed | Later GETs alone | GETs alone | SETs alone | Maintenance alone | Any GET | Any SET | Any maintenance | All owner waits removed |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 411.566 | 307.233 | 103.285 | 112.329 | 85.197 | 7.643 | 60.948 | 7.938 | 2.380 |
| 2 | 119.538 | 89.784 | 34.800 | 38.273 | 22.708 | 5.530 | 12.501 | 5.186 | 2.626 |
| 5 | 200.278 | 131.858 | 49.283 | 32.113 | 31.818 | 5.857 | 10.568 | 6.021 | 2.564 |
| 6 | 520.618 | 389.022 | 82.706 | 123.470 | 50.135 | 6.423 | 50.790 | 8.405 | 2.433 |

| Run | Source reads | Read drain | Staging | Publication | All expiry |
|---:|---:|---:|---:|---:|---:|
| 1 | 118.324 / 70.779 | 34.740 / 225.706 | 6.308 / 386.925 | 36.645 / 262.144 | 9.918 / 373.293 |
| 2 | 110.006 / 11.764 | 33.304 / 43.319 | 5.702 / 105.513 | 23.771 / 54.985 | 9.086 / 86.770 |
| 5 | 115.525 / 18.252 | 39.011 / 62.587 | 6.537 / 173.539 | 41.747 / 40.698 | 12.098 / 138.936 |
| 6 | 115.137 / 27.460 | 33.310 / 294.126 | 6.330 / 483.918 | 34.914 / 315.097 | 9.022 / 460.849 |

Later GETs alone account for 67.468 of 1,509.512 seconds (4.47%). The [recorded overlaps and replays](results/gce-reclaim-probes-exposure.jsonl) reconcile every owner wait to the earlier independent foreground and maintenance counts. The analysis uses each storage owner's own clock. Overlap shows when different work was active. It cannot establish that the other work blocked a request or that moving a GET past a pending write would be safe.

### Could the slowest reads explain the queues?

The [owner records](results/gce-reclaim-probes-slow-reads.jsonl) identify **291 read commands lasting at least 5 ms** in complete server seconds. The longest lasted 14.572 ms. The largest gap between completion checks was 168.3 µs. Taking the union of these intervals per owner and intersecting it with each waiting request covers 17.033 seconds, **1.13% of total owner waiting**. This comparison includes all measured owner waits in the denominator. It excludes slow commands ending in partial seconds and it cannot count a backlog that persists after a callback.

| Run | ≥5 ms reads | GET only | Probe only | SET staging only | Cleaner only | Expiry only | Multiple | Max poll gap µs | Owner wait during slow reads s | All owner wait s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 71 | 42 | 2 | 1 | 24 | 1 | 1 | 142.1 | 4.012 | 404.149 |
| 2 | 53 | 27 | 2 | 2 | 21 | 0 | 1 | 85.5 | 3.161 | 329.080 |
| 5 | 77 | 42 | 7 | 2 | 24 | 2 | 0 | 79.3 | 3.529 | 385.570 |
| 6 | 90 | 48 | 6 | 2 | 30 | 3 | 1 | 168.3 | 6.331 | 390.712 |

The [read analysis](../ci/slow_read_windows.py) checks the independent per-second counts and matches each read to candidate time intervals on the same owner. For a GET the command must start between issue and the post-submission timestamp and finish by data completion. Other candidates are an old-value probe, SET preparation after any probe, cleaner planning through source completion and expiry source reads. “Only” means a single matching class. Three commands fit both a GET and a cleaner window. These intervals lack an explicit command-to-request identifier.

The next comparison should change just [combining adjacent cleaner source reads](reclaim-reads.md), leaving the commit layout, packing and durability barriers fixed. Retain both traced and plain runs. Compare source bytes, command counts, drain time, GET and SET latency, acceptance and cold recovery. Shorter queues can still leave the read service time above the client budget.

## Second recovery scan

The initial post-kill scan verified bytes and expected absences after the controller reset. A value can still match its expected bytes while carrying an unexpected expiration time. A local negative control reproduced that blind spot with a 60-second TTL.

After all eight trials, the [updated verifier](https://github.com/nphase/towerdb/commit/edd06839dda392eb16caca7715ecbcdf6bbd0e7c) replayed each recorded client ledger. The operator reset the disposable controller before each attachment. The same benchmark binary reopened each slot with no initialization, cache or overlap and no new client writes. The server could still run its ordinary maintenance. The [scan](../ci/recheck_recovery.py) used owner-local MGET batches of up to 32 and a PTTL for every key. All **437,712** surviving values matched and had PTTL `-1`. All **26,288** expected absences had PTTL `-2`. The [results](results/gce-reclaim-probes-recheck.jsonl) retain the slot, ledger digest, generation, counts by owner and scan times.

This second check covers the same 464,000 key states after another cold open. It does not establish their exact expiration times during the first restart. Count the eight SIGKILL trials once in the [recovery totals](remote-ssd.md#recovery-coverage). Neither scan tests sudden physical power loss.

## Reproduction

From the [isolated SPDK and Seastar setup](allocator.md#reproduce), use a new writable build directory, private loopback and no host devices.

```sh
bash /src/ci/stall.sh runtime-reclaim > /out/reclaim.log
grep '^RECLAIM_PROBE ' /out/reclaim.log
```

For a separate-host comparison the [wire driver](../ci/cycle_wire.py) accepts `--pcie-ahead`. Run the eight cases in its printed order on a disposable controller using the [guarded restart procedure](remote-ssd.md). The test binary reserves distinct slots 98–105 and 512 descriptor pages per owner. Keep the client schedule fixed at 16,000 requests/s, 20 connections, 58,000 keys, a 93% trigger and no cache or cleaner pacing. Record requests, socket polls and publications only on the four traced cases. Compare scheduled GET latency, deadline misses and SET latency together. Moving issue time earlier can make a queue counter look better even if the client sees no gain.

From the repository root, reproduce the tables and recovery checks from the compact records.

```sh
base=docs/results/gce-reclaim-probes
python3 -B ci/reclaim_probe_report.py "$base.jsonl" --details "$base-timing.jsonl"
python3 -B ci/serial_backlog.py "$base.jsonl" --chains "$base-backlog.jsonl"
python3 -B ci/backlog_budget.py "$base.jsonl" --budgets "$base-budgets.jsonl"
python3 -B ci/queue_exposure.py "$base.jsonl" --exposure "$base-exposure.jsonl"
python3 -B ci/slow_read_windows.py "$base.jsonl" --windows "$base-slow-reads.jsonl"
python3 -B -c 'import json,sys
for line in sys.stdin:
    print(json.dumps(json.loads(line)["row"]))' < "$base.jsonl" > schedule.jsonl
python3 -B ci/recheck_recovery.py schedule.jsonl --results "$base-recheck.jsonl"
```

With the original or a fresh recording directory in `$raw`, use the commands below to rebuild the summaries. Keep the raw timestamps from each host separate. The per-request recordings are local artifacts. The repository includes the checksums, version digests and aggregate measurements.

```sh
cmake -S . -B build
cmake --build build --target queue_replay
python3 -B ci/maintenance_report.py --ahead "$raw" > intervals.jsonl
python3 -B ci/reclaim_probe_report.py intervals.jsonl --recordings "$raw" > timing.jsonl
python3 -B ci/serial_backlog.py intervals.jsonl --recordings "$raw" > backlog.jsonl
python3 -B ci/backlog_budget.py intervals.jsonl --recordings "$raw" > budgets.jsonl
python3 -B ci/queue_exposure.py intervals.jsonl --recordings "$raw" > exposure.jsonl
python3 -B ci/slow_read_windows.py intervals.jsonl --recordings "$raw" > slow-reads.jsonl
```
