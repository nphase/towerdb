# Maximum records on four owners

**Eight of sixteen low-occupancy runs achieved GET P99 below 250 µs with every write accepted.** Increasing occupancy removed that margin. Across 24 denser 85/15 runs the circular log accepted every scheduled write, while the two-bank layout refused 6,354. All 24 missed the latency target. A separate [write-only test](#versioned-crash-and-restore) found refusals on both layouts and tested an optional limit on SET grouping.

The practical tradeoff is CPU versus latency. A quarter millisecond of polling after activity roughly doubled server CPU in the first comparison. Reducing cross-thread pipe traffic in the second comparison did little to lower that cost. Keep polling and adaptive notification off by default. Measure both under sustained cleaning on separate client and server hosts before choosing a production configuration.

The [follow-up queue experiments](read-queue.md) trace requests and cleaner activity together at 84.4% occupancy and measure two ways of admitting independent reads.

## Setup

Each [trial](../ci/wide_trial.py) used a fresh RAM-backed SPDK NVMe/TCP namespace in one isolated Linux ARM64 Docker VM. CPU 1 served the target. CPUs 2, 4, 6 and 8 ran the four native owners. Sixteen authenticated TCP connections shared CPUs 10 and 11. The server used durable replies, asynchronous writes and overwrite probes, groups of up to eight SETs, read overlap at depth eight, work budgets and no value cache. Each shard had a 2,048-key limit. The listener was shared. No physical device or external network was involved.

Each six-second schedule offered 32,000 operations/s, comprising 163,122 GETs and 28,878 SETs. Keys contain a little-endian 64-bit ID followed by bytes 0 through 247. Every value is 8,192 bytes. Each record occupies three 4 KiB pages. The [client](../tools/latency.cpp) verifies the replies and counts explicit storage refusals separately. Hot directs 90% of operations to 128 keys. The second pass reverses the order within each mix. Runs are short and the load generator shares the VM with the server.

GET and successful SET latency start at scheduled arrival. Dispatch ends when the client begins the request. RTT starts there. Percentiles of separate intervals do not add. Blocked GETs waited for the preceding reply on the same connection. In window counts successful operations within six seconds. Good ops/s includes drain time and rounds to the nearest operation. A run can catch up after a long pause and still have poor P99. CPU figures include preload, client startup and the timed workload. They exclude marker writes and recovery. Engine write amplification (WA) divides bytes written by logical record bytes, including preload, and excludes device-internal amplification.

## Polling

The [first eight trials](results/docker-wide.jsonl) used 4,096 live records on a 512 MiB namespace with asynchronous two-bank checkpoints, deferred mirrors and asynchronous destination writes. That is 18.8% of one bank on average. The sleep control uses the ordinary idle poll. The spin setting uses `--poll-us 250` after activity. Both poll outstanding SPDK work.

In the first uniform polling run, scheduled GET P99 reached 256 ms. Dispatch P99 was 255.9 ms and GET RTT P99 was 556 µs. A total of 18,961 GETs had to wait for the preceding reply. This identifies where much of the delay accrued. The trigger for the backlog remains unknown. The repeat reached 214 µs and the two hot polling runs reached 205 and 232 µs.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-sleep-1 | 267.3 | 972.8 | 447.0 | 99.2 | 227.8 | 0 | 191,996 | 31,999 |
| uniform-spin-1 | 256,114.7 | 281,018.4 | 259,260.4 | 255,852.5 | 556.0 | 0 | 191,998 | 32,000 |
| uniform-spin-2 | 214.0 | 623.6 | 363.0 | 99.3 | 160.8 | 0 | 191,997 | 32,000 |
| uniform-sleep-2 | 288.8 | 2,994.2 | 460.3 | 105.6 | 228.6 | 0 | 191,995 | 32,000 |
| hot-sleep-1 | 257.0 | 449.5 | 405.0 | 98.0 | 218.9 | 0 | 191,996 | 32,000 |
| hot-spin-1 | 205.1 | 418.3 | 361.0 | 98.2 | 161.8 | 0 | 191,998 | 32,000 |
| hot-spin-2 | 231.9 | 3,235.8 | 376.8 | 101.8 | 167.2 | 0 | 191,999 | 32,000 |
| hot-sleep-2 | 305.7 | 2,609.2 | 490.0 | 105.1 | 247.0 | 0 | 191,996 | 31,999 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-sleep-1 | 11.23 | 5.17 | 425 | 146,894 | 293,788 | 8 | 2.29× |
| uniform-spin-1 | 24.32 | 4.89 | 18,961 | 147,163 | 294,326 | 8 | 2.29× |
| uniform-spin-2 | 24.35 | 4.99 | 240 | 146,271 | 292,542 | 8 | 2.30× |
| uniform-sleep-2 | 11.30 | 5.26 | 764 | 146,840 | 293,680 | 8 | 2.29× |
| hot-sleep-1 | 10.90 | 5.16 | 169 | 146,502 | 293,004 | 8 | 2.29× |
| hot-spin-1 | 23.78 | 5.00 | 123 | 147,740 | 295,480 | 8 | 2.30× |
| hot-spin-2 | 24.39 | 5.01 | 497 | 147,103 | 294,206 | 8 | 2.30× |
| hot-sleep-2 | 11.12 | 5.17 | 825 | 148,477 | 296,954 | 8 | 2.29× |

## Adaptive wakeups

The [next eight trials](results/docker-wake.jsonl) held polling at 250 µs. The pipe control writes a byte for each forwarded command and another for its reply. The new `--adaptive-wake` option is available to native reactor groups. It applies the idea of an active owner checking work locally to the existing [inbox](../src/reactor_group.hpp). The [Seastar experiment](runtime.md) still runs a single shard.

1. An active owner polls for work. A sender publishes its job, reply or listener transfer, then changes the state to pending.
2. Before blocking, the owner can arm its poll only from active. Pending work forces a nonblocking pass. A sender that sees an armed poll writes to the pipe. Other senders can share that notification.
3. After a successful poll the owner returns to active. It checks every outstanding client reply in this pass and checks the inbox and listener before the next poll. An interrupted poll leaves the notification intact. A delayed pipe byte can cause an extra pass.
4. The [reactor tests](../tests/reactor.cpp) cover notifications around arming, interruption and drain. [Socket tests](../tests/reactor_group.py) exercise forwarding, pipelining, disconnect and restart. [Listener tests](../tests/accept_rotation.py) check rotation and saturation.

Pipe signals count attempts to notify the owner. For the control, the [report](../ci/wide_report.py) derives two signals per forwarded request, including preload. Adaptive runs measure the count directly. For the same 586,707 forwarded commands in the four adaptive trials, the normal policy would attempt 1,173,414 signals. The new policy attempted 44,862, a 96.2% reduction. Adaptive GET P99 improved in three matched pairs and regressed in the second uniform pair. GET P99.9 improved in all four. Absolute CPU time stayed near four busy cores during the schedule.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-pipe-1 | 311.8 | 9,977.9 | 564.2 | 108.7 | 196.1 | 0 | 191,997 | 32,000 |
| uniform-adaptive-1 | 208.4 | 486.9 | 378.4 | 98.3 | 162.6 | 0 | 191,998 | 32,000 |
| uniform-adaptive-2 | 264.7 | 1,452.0 | 444.4 | 106.8 | 193.5 | 0 | 191,998 | 32,000 |
| uniform-pipe-2 | 222.0 | 2,220.0 | 384.5 | 100.5 | 165.6 | 0 | 191,998 | 32,000 |
| hot-pipe-1 | 526.3 | 2,388.0 | 743.4 | 228.6 | 316.9 | 0 | 191,997 | 32,000 |
| hot-adaptive-1 | 206.3 | 505.3 | 351.2 | 99.6 | 155.9 | 0 | 191,999 | 32,000 |
| hot-adaptive-2 | 205.6 | 432.1 | 356.9 | 99.7 | 160.8 | 0 | 191,999 | 32,000 |
| hot-pipe-2 | 225.5 | 4,816.9 | 373.2 | 100.2 | 162.0 | 0 | 191,998 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-pipe-1 | 23.66 | 4.95 | 1,127 | 146,946 | 293,892 | 8 | 2.30× |
| uniform-adaptive-1 | 23.69 | 4.92 | 208 | 146,895 | 12,514 | 8 | 2.30× |
| uniform-adaptive-2 | 23.63 | 5.01 | 518 | 146,407 | 12,665 | 8 | 2.30× |
| uniform-pipe-2 | 23.68 | 4.97 | 390 | 146,092 | 292,184 | 8 | 2.30× |
| hot-pipe-1 | 25.07 | 5.12 | 2,063 | 146,998 | 293,996 | 8 | 2.30× |
| hot-adaptive-1 | 24.44 | 5.01 | 211 | 147,572 | 6,891 | 8 | 2.30× |
| hot-adaptive-2 | 23.64 | 5.05 | 123 | 145,833 | 12,792 | 8 | 2.30× |
| hot-pipe-2 | 23.75 | 4.98 | 445 | 148,333 | 296,666 | 8 | 2.30× |

## Occupancy and cleaning

The [twelve density trials](results/docker-density.jsonl) used 4,608 live records, 250 µs polling and adaptive wakeups. The four owners held 1,121, 1,149, 1,197 and 1,141 records. All three configurations used the same key population. Two pages per owner are reserved for descriptors.

| Case | Namespace | Usable pages per owner for one copy | Mean live occupancy | Densest owner |
|---|---:|---:|---:|---:|
| banks | 128 MiB | 4,095 | 84.4% | 87.7% |
| ring | 128 MiB | 8,190 | 42.2% | 43.8% |
| compact | 64 MiB | 4,094 | 84.4% | 87.7% |

Banks retains the previous bank policy. Both [circular log](ring.md) cases use a 94% cleaning trigger, asynchronous reclamation and [combined relocation writes](coalesce.md). Ring and banks share the same physical capacity. Compact gives the circular log roughly the same usable pages as one bank. Maintenance commits count bank switches or cleaner publications. Their work per commit differs.

Banks refused 6,354 of 115,512 timed SETs (5.5%). The busiest storage slice by live pages accounted for 4,649 refusals (73.2%). The other three slices recorded 9, 1,024 and 672. Average occupancy alone hides how much space each owner has available. Both circular configurations accepted all 231,024 timed SETs. At 84.4% live occupancy, hot traffic cost 11.18–11.19× engine WA and GET P99 reached 443–480 µs. At 42.2%, hot WA fell to 2.83× and GET P99 was 268–424 µs. Sustained media wear remains unmeasured.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-banks-1 | 384.0 | 929.8 | 630.8 | 103.6 | 328.2 | 1,583 | 190,413 | 31,736 |
| uniform-ring-1 | 262.7 | 2,760.7 | 381.4 | 101.5 | 222.5 | 0 | 191,999 | 32,000 |
| uniform-compact-1 | 405.5 | 1,212.4 | 639.0 | 105.3 | 353.3 | 0 | 191,996 | 31,999 |
| uniform-compact-2 | 458.8 | 1,321.0 | 694.3 | 124.5 | 388.1 | 0 | 191,996 | 32,000 |
| uniform-ring-2 | 342.5 | 5,701.6 | 493.1 | 129.0 | 247.3 | 0 | 191,868 | 31,985 |
| uniform-banks-2 | 389.1 | 1,710.1 | 635.9 | 106.1 | 332.3 | 1,415 | 190,582 | 31,764 |
| hot-banks-1 | 383.0 | 717.8 | 644.1 | 102.1 | 339.5 | 1,507 | 190,489 | 31,748 |
| hot-ring-1 | 267.8 | 1,002.5 | 384.0 | 100.1 | 238.6 | 0 | 191,998 | 31,999 |
| hot-compact-1 | 480.3 | 1,144.8 | 757.8 | 124.9 | 418.8 | 0 | 191,998 | 31,999 |
| hot-compact-2 | 442.9 | 794.6 | 716.8 | 107.9 | 395.3 | 0 | 191,998 | 32,000 |
| hot-ring-2 | 424.4 | 1,497.1 | 653.3 | 162.6 | 299.5 | 0 | 191,998 | 32,000 |
| hot-banks-2 | 414.7 | 820.2 | 668.7 | 114.8 | 359.9 | 1,849 | 190,148 | 31,692 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-banks-1 | 24.63 | 4.89 | 1,204 | 146,831 | 8,214 | 170 | 11.08× |
| uniform-ring-1 | 23.83 | 5.01 | 413 | 147,832 | 12,860 | 6,894 | 2.21× |
| uniform-compact-1 | 23.86 | 4.95 | 1,368 | 146,816 | 12,058 | 38,734 | 7.96× |
| uniform-compact-2 | 23.90 | 4.95 | 1,912 | 146,513 | 12,000 | 38,765 | 7.96× |
| uniform-ring-2 | 24.43 | 4.96 | 1,092 | 147,562 | 7,494 | 6,894 | 2.22× |
| uniform-banks-2 | 24.93 | 4.98 | 1,273 | 146,814 | 5,415 | 170 | 11.05× |
| hot-banks-1 | 24.79 | 4.92 | 1,217 | 148,165 | 7,758 | 170 | 11.07× |
| hot-ring-1 | 23.76 | 4.97 | 322 | 146,567 | 12,945 | 10,189 | 2.83× |
| hot-compact-1 | 24.06 | 4.93 | 2,452 | 147,008 | 10,559 | 55,923 | 11.18× |
| hot-compact-2 | 24.23 | 4.95 | 2,022 | 146,654 | 9,467 | 55,967 | 11.19× |
| hot-ring-2 | 24.50 | 5.04 | 1,429 | 148,161 | 7,111 | 10,189 | 2.83× |
| hot-banks-2 | 24.65 | 4.95 | 1,553 | 146,875 | 8,081 | 167 | 11.00× |

## Recovery and scope

After each of the initial 28 schedules the harness took a counter snapshot, wrote a distinct acknowledged marker on each owner and killed the server with SIGKILL. It reopened the namespace without initialization, checked the generation count and compared every value. All 120,832 value checks passed, including 112 markers. No marker needed a retry. The timed overwrites use the original payload, so this test can detect missing keys and bad bytes but cannot distinguish every earlier version. See the [version-changing recovery test](coalesce.md#recovery) and the [independent acknowledgment ledger](operations.md#independent-acknowledgment-ledger). The storage target stayed powered throughout.

At 4,608 keys these runs show how four owners interact with a busy cleaner. They give no evidence of capacity at 100 billion records. The [qualification register](validation.md) lists the outstanding hardware and remote tests.

## Group size under storage pressure

A separate write-only stress test found that a large group of queued SETs could consume space faster than the cleaner replenished it. One cleaner publication can retire up to four extents. A group can append eight maximum records. During long runs of live records, reclamation can retire four extents and free no space.

The experimental `--pace-groups` setting stops joining queued SETs when the circular log is cleaning or due to clean and the next SET would enter the [early cleaning window](async-reclaim.md#cleaning-through-live-records). The window is the smaller of 192 pages and one thirty-second of the data span. The follower stays at the head of the queue. The scheduler has another chance to clean after the leader publishes. No extra storage is reserved and the bound on consecutive cleaning slices stays the same. INFO counts early group endings. The [deterministic test](../tests/reactor.cpp) checks the same two queued records with and without pacing, a dependent read and recovery. The policy requires `--async-reclaim` and a group bound of at least two.

The [first four repeats](results/docker-headroom.jsonl) used the same 64 MiB four-owner setup as compact above, with pacing enabled before its counter was added. None refused a write. All four had worse GET P99 than their respective earlier compact runs, including a 4.4 ms uniform result. The earlier series ran separately, so a change in conditions between series could affect all four comparisons.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-compact-1 | 481.3 | 992.3 | 762.9 | 131.8 | 416.3 | 0 | 191,996 | 31,999 |
| uniform-compact-2 | 4,399.1 | 13,418.5 | 4,923.4 | 3,960.8 | 463.9 | 0 | 191,995 | 31,999 |
| hot-compact-1 | 480.8 | 2,334.7 | 775.2 | 135.9 | 403.5 | 0 | 191,998 | 32,000 |
| hot-compact-2 | 488.4 | 2,478.1 | 771.1 | 133.6 | 414.7 | 0 | 191,998 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-compact-1 | 23.28 | 4.95 | 2,511 | 145,791 | 16,920 | 38,746 | 7.96× |
| uniform-compact-2 | 24.47 | 5.02 | 4,474 | 147,377 | 7,199 | 38,775 | 7.96× |
| hot-compact-1 | 24.57 | 4.98 | 2,355 | 146,387 | 6,335 | 55,965 | 11.19× |
| hot-compact-2 | 24.28 | 4.95 | 2,508 | 148,370 | 8,953 | 55,981 | 11.19× |

The [eight alternating trials](results/docker-pace.jsonl) added the counter and compared both policies in one binary. The two uniform paced trials never limited a group. The two hot trials limited 12 and 143 groups. The longest delays occurred with both policies. Dispatch P99 reached 70.4 ms in one control and 125.7 ms with pacing. Neither policy demonstrated stable latency. All twelve additional schedules completed without a refusal and passed 55,296 value checks after restart.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-normal-1 | 70,778.9 | 80,609.3 | 71,434.2 | 70,385.7 | 1,017.9 | 0 | 191,997 | 32,000 |
| uniform-paced-1 | 441.9 | 7,274.5 | 646.1 | 122.0 | 353.3 | 0 | 191,998 | 32,000 |
| uniform-paced-2 | 434.2 | 4,341.8 | 664.6 | 107.8 | 376.8 | 0 | 191,996 | 32,000 |
| uniform-normal-2 | 382.0 | 636.9 | 602.1 | 101.0 | 348.7 | 0 | 191,998 | 32,000 |
| hot-normal-1 | 496.1 | 1,228.8 | 785.4 | 133.1 | 428.5 | 0 | 191,997 | 31,998 |
| hot-paced-1 | 532.5 | 4,431.9 | 809.0 | 168.4 | 417.8 | 0 | 191,998 | 31,999 |
| hot-paced-2 | 126,091.3 | 136,839.2 | 127,008.8 | 125,698.0 | 1,012.7 | 0 | 191,993 | 31,997 |
| hot-normal-2 | 541.7 | 2,727.9 | 830.5 | 168.2 | 432.6 | 0 | 191,997 | 31,999 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA | Joined SETs | Groups limited |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-normal-1 | 23.86 | 4.99 | 18,725 | 146,869 | 11,622 | 38,548 | 7.91× | 2,302 | 0 |
| uniform-paced-1 | 24.57 | 4.99 | 1,646 | 147,088 | 6,859 | 38,737 | 7.96× | 1,418 | 0 |
| uniform-paced-2 | 23.48 | 4.94 | 1,674 | 148,620 | 15,617 | 38,753 | 7.96× | 1,474 | 0 |
| uniform-normal-2 | 23.87 | 4.98 | 963 | 146,609 | 12,051 | 38,771 | 7.97× | 1,445 | 0 |
| hot-normal-1 | 24.13 | 4.94 | 2,656 | 148,156 | 10,031 | 55,924 | 11.18× | 1,993 | 0 |
| hot-paced-1 | 24.63 | 4.97 | 2,811 | 148,316 | 6,104 | 55,944 | 11.18× | 1,882 | 12 |
| hot-paced-2 | 24.05 | 4.82 | 20,632 | 146,919 | 9,996 | 55,437 | 11.08× | 2,450 | 143 |
| hot-normal-2 | 24.04 | 4.93 | 3,076 | 146,863 | 10,401 | 55,922 | 11.18× | 2,069 | 0 |

## Versioned crash and restore

The [stress drill](../tests/dense_recovery.py) uses 16 authenticated connections with pipelines of 32 writes each and no arrival pacing. One connection writes each key within a round. A round ends only after all replies arrive. The 4,608 initial values use maximum record sizes. The first 512 stay unchanged. Seven rounds replace the other 4,096 values with distinct bytes computed from the key ID and version. Every acknowledged write advances the client's expectation. An explicit storage refusal leaves the previous expectation unchanged. There are no retries. This workload is separate from the 85/15 schedules above.

The client then sends four more SETs per owner, observes exactly one reply and kills the server. An acknowledged final SET must survive, and a refused SET must leave the preceding version intact. For each of the 15 unread replies the checker accepts either the preceding value or the complete final value. It rejects missing values, stale versions, mixed payloads and substitutions between keys. The [negative tests](../tests/wide_results.py) exercise those checks.

The harness first exports the stopped namespace, checks that the target saw reads without writes or unmaps and restores the snapshot into new files. It then reopens the original namespace and the restored files. Both must match the client's expectations **and each other** on all 4,608 keys, including the unresolved writes. All twelve drills passed, for 55,296 original and 55,296 restored value checks. The client tracked versions in memory and stayed alive. The target stayed powered.

The [results](results/docker-dense-recovery.txt) list two initial pairs of banks and ring, two more pairs after adding pacing to the ring, then four alternating ring runs with the counter. Only the last four rows distinguish the policies in the layout name. The first eight predate the switch. Each row includes 4,608 preload acknowledgments and 28,672 overwrite attempts. The final partial wave is counted separately. In the first two runs of the bank control, 21,181 and 21,768 overwrites were refused. The two initial ring controls refused 53 and 23. The first two ring repeats with pacing refused zero. An earlier setup attempt allocated only 64 MiB for the two-bank case and failed during preload. The harness now verifies geometry before inserting the first record.

| Final comparison | Refused overwrites | Joined SETs | Groups limited | Unread SETs recovered out of 15 |
|---|---:|---:|---:|---:|
| Normal 1 | 23 | 15,601 | 0 | 7 |
| Paced 1 | 0 | 11,523 | 4,465 | 6 |
| Paced 2 | 0 | 11,231 | 4,350 | 8 |
| Normal 2 | 12 | 16,444 | 0 | 11 |

All four final runs acknowledged the one observed SET in the last wave. Across all four circular controls, 111 of 114,688 overwrite attempts were refused. The four paced runs accepted all 114,688. Pacing reduced the number of SETs sharing a publication. The burst drill does not measure throughput or latency, and the 85/15 trials did not show a reliable read benefit. Keep this option off by default.

## Reproduce

Run the isolated [SPDK fixture](ring.md#reproduce) by itself with at least twelve logical CPUs visible to Docker. Use a fresh directory for each rerun.

```sh
out=$(mktemp -d)
for series in wide wake density headroom pace; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh "$series"
    python3 -B ci/wide_report.py "$series" "$out" --save "$out/$series.jsonl"
    python3 -B ci/wide_report.py "$series" "docs/results/docker-$series.jsonl"
done
for series in dense-recovery paced-recovery; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh "$series"
done
python3 -B tests/wide_results.py
```
