# Foreground writes and queued GETs

In the client placement comparison, **four of eight untraced runs with two client CPUs reached scheduled GET P99 below 250 µs at 84.4% live occupancy.** The same setting also produced a 28.9 ms outlier. Giving the client eight CPUs missed the goal in all eight runs. These are short, variable loopback tests on a RAM target. They establish that the latency goal is reachable in individual dense trials. Reliability over time and remote performance are still open.

## Workload

The [four-owner fixture](read-queue.md#conditions) runs a RAM-backed SPDK NVMe/TCP target on CPU 1 in an isolated Linux ARM64 Docker VM. CPUs 2, 4, 6 and 8 serve four native owners. Each six-second schedule offers 32,000 requests/s over 16 authenticated connections, with 163,122 GETs and 28,878 SETs. Hot directs 90% of operations to 128 keys. Uniform covers 4,608 keys. Each key is 256 bytes with an 8 KiB value. The densest owner starts at 87.7% live occupancy. The 64 MiB namespace is recreated before each run.

The circular cleaner starts at 94% and uses asynchronous reads and combined relocation writes. The server uses durable ACKs, depth eight, asynchronous overwrite probes, write groups up to eight, work budgets, adaptive wakeups, 250 µs of polling after activity and no cache. Group pacing stays off except in the final client timer comparison. Each run reverses the order within its mix on the second pass.

Latency starts at scheduled arrival. Dispatch P99 ends at client send start. Round-trip time (RTT) starts there. Percentiles do not add. In window counts requests completed by the six-second deadline. Good ops/s includes drain. CPU and engine write amplification (WA) include preload. On restart the [runner](../ci/wide_trial.py) verifies every value including a marker per owner. The untraced runs kill the server and the traced runs drain it to emit logs. The storage target stays powered.

## Client placement

The [first series](results/docker-spread.jsonl) and [repeat](results/docker-spread-repeat.jsonl) keep `--resume-gets commit` fixed. Two assigns the latency client to CPUs 10 and 11. Eight permits CPUs 3, 5, 7, 9, 10, 11, 12 and 13. These are logical CPUs in one VM. Their physical placement and exclusive access are unknown. Both settings use the same 16 client threads and arrival sequence.

The two-CPU client had lower scheduled GET P99, dispatch P99 and RTT P99 in seven of eight matched pairs. Three of four uniform runs and one of four hot runs passed with two CPUs. The slowest hot run had 13,700 GETs waiting behind previous replies. Dispatch P99 reached 28.6 ms and RTT P99 reached 551 µs. More available client CPUs did not consistently relieve backlog. We kept two CPUs for the server comparisons below.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-two-1 | 226.0 | 1,031.2 | 480.3 | 101.0 | 169.0 | 0 | 191,996 | 32,000 |
| uniform-eight-1 | 298.5 | 607.2 | 558.1 | 183.8 | 191.2 | 0 | 191,995 | 31,999 |
| uniform-eight-2 | 384.5 | 4,628.5 | 763.9 | 198.4 | 254.5 | 0 | 191,995 | 31,999 |
| uniform-two-2 | 234.5 | 482.8 | 503.3 | 99.1 | 180.0 | 0 | 191,998 | 32,000 |
| hot-two-1 | 28,868.6 | 40,763.4 | 30,310.4 | 28,573.7 | 550.9 | 0 | 191,996 | 31,999 |
| hot-eight-1 | 360.4 | 1,083.4 | 733.2 | 194.6 | 241.9 | 0 | 191,995 | 31,999 |
| hot-eight-2 | 480.8 | 3,477.5 | 1,044.5 | 243.5 | 261.4 | 0 | 191,995 | 31,999 |
| hot-two-2 | 263.7 | 3,280.9 | 570.4 | 102.8 | 202.5 | 0 | 191,997 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-two-1 | 24.57 | 5.01 | 435 | 147,544 | 6,778 | 38,834 | 7.98× |
| uniform-eight-1 | 24.52 | 5.34 | 720 | 147,268 | 6,960 | 38,730 | 7.96× |
| uniform-eight-2 | 23.20 | 5.40 | 2,367 | 145,791 | 17,476 | 38,589 | 7.92× |
| uniform-two-2 | 24.55 | 4.92 | 388 | 146,753 | 6,903 | 38,755 | 7.96× |
| hot-two-1 | 24.33 | 4.96 | 13,700 | 148,187 | 8,384 | 55,031 | 11.00× |
| hot-eight-1 | 24.02 | 5.54 | 1,897 | 146,855 | 10,866 | 55,741 | 11.14× |
| hot-eight-2 | 24.64 | 5.62 | 2,985 | 147,700 | 6,249 | 55,672 | 11.13× |
| hot-two-2 | 24.62 | 4.95 | 823 | 147,802 | 6,022 | 55,922 | 11.18× |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning |
|---|---:|---:|---:|---:|
| uniform-two-1 | 719 | 33,046 | 71 | 11,357 |
| uniform-eight-1 | 1,050 | 35,144 | 87 | 11,818 |
| uniform-eight-2 | 1,446 | 38,722 | 103 | 12,786 |
| uniform-two-2 | 804 | 33,830 | 80 | 11,635 |
| hot-two-1 | 2,880 | 56,109 | 32 | 14,773 |
| hot-eight-1 | 2,332 | 55,052 | 29 | 13,584 |
| hot-eight-2 | 2,419 | 55,065 | 22 | 13,946 |
| hot-two-2 | 1,775 | 50,843 | 21 | 12,942 |

### Client placement repeat

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-two-1 | 215.8 | 399.9 | 475.6 | 98.7 | 168.4 | 0 | 191,992 | 31,999 |
| uniform-eight-1 | 295.4 | 505.9 | 574.5 | 183.8 | 186.4 | 0 | 191,997 | 31,999 |
| uniform-eight-2 | 449.0 | 9,994.2 | 761.9 | 256.3 | 211.2 | 0 | 191,997 | 32,000 |
| uniform-two-2 | 349.7 | 1,167.4 | 758.8 | 135.4 | 239.6 | 0 | 191,995 | 31,999 |
| hot-two-1 | 242.7 | 502.3 | 554.0 | 99.7 | 197.9 | 0 | 191,998 | 32,000 |
| hot-eight-1 | 536.6 | 3,547.1 | 959.5 | 274.9 | 271.9 | 0 | 191,996 | 31,999 |
| hot-eight-2 | 364.5 | 768.0 | 687.1 | 194.0 | 246.0 | 0 | 191,996 | 31,999 |
| hot-two-2 | 255.2 | 492.0 | 556.0 | 99.8 | 201.7 | 0 | 191,999 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-two-1 | 24.50 | 4.95 | 240 | 147,275 | 7,189 | 38,811 | 7.98× |
| uniform-eight-1 | 25.01 | 5.40 | 701 | 147,155 | 3,090 | 38,752 | 7.96× |
| uniform-eight-2 | 25.15 | 5.32 | 2,031 | 147,642 | 2,461 | 38,743 | 7.96× |
| uniform-two-2 | 23.92 | 5.05 | 1,472 | 146,774 | 11,867 | 38,770 | 7.96× |
| hot-two-1 | 24.05 | 5.01 | 556 | 146,906 | 10,469 | 55,925 | 11.18× |
| hot-eight-1 | 24.64 | 5.51 | 2,942 | 148,022 | 6,323 | 55,849 | 11.16× |
| hot-eight-2 | 24.16 | 5.53 | 1,819 | 148,338 | 10,458 | 55,809 | 11.16× |
| hot-two-2 | 24.30 | 4.94 | 578 | 148,001 | 8,912 | 55,958 | 11.19× |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning |
|---|---:|---:|---:|---:|
| uniform-two-1 | 742 | 32,726 | 79 | 11,276 |
| uniform-eight-1 | 948 | 34,803 | 80 | 11,765 |
| uniform-eight-2 | 1,045 | 35,285 | 91 | 11,626 |
| uniform-two-2 | 991 | 35,806 | 88 | 12,712 |
| hot-two-1 | 1,887 | 51,215 | 32 | 13,087 |
| hot-eight-1 | 2,282 | 54,600 | 16 | 13,828 |
| hot-eight-2 | 2,385 | 55,001 | 31 | 13,639 |
| hot-two-2 | 1,836 | 50,036 | 25 | 13,280 |

## When reads entered the queue

The [first paired traces](results/docker-hold.jsonl) compare the [clean and commit settings](read-queue.md#reading-before-cleaning) with the same client placement. The server uses `--trace-owners --trace-capacity` and the client uses `--trace-capacity`. The [analyzer](../ci/path_report.py) matches each request by connection and sequence. See the [queue definitions](read-queue.md#where-reads-wait) for the backlog and owner tables. Only GETs taking at least 250 µs from scheduled arrival contribute to the overlap analysis.

The last table counts request time in an owner's queue that coincided with a SET on that owner. Two concurrent waits contribute separately. SETs grouped behind the leader share one publication. The analyzer checks their common completion timestamps and counts that time once for each waiting GET. It checks the sum independently against the integral of the number of queued late GETs over all SET intervals.

The first five percentages split that overlap by foreground stage. Prepare runs from issue until data submission and includes the overwrite probe. Data, first flush, descriptor and final flush run between observed completions. Those intervals include time spent on other work. The last three percentages split the same overlap by when a GET reached that owner. Already queued means before SET issue. During prepare means before the first data submission. During publication means at or after submission. One GET can overlap several publications and be classified separately for each. Coincidence alone does not establish a dependency on the written key.

Commit reduced SET overlap in all four comparisons. Of the remaining overlap, **92.0–98.8% came from GETs queued before data submission**. The admission rule helped independent arrivals while a write was in progress. GETs already waiting could still sit through both durability barriers. That observation motivated the next experiment.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-clean-1 | 381.4 | 3,350.5 | 611.3 | 130.3 | 263.7 | 0 | 191,997 | 31,999 |
| uniform-commit-1 | 238.1 | 3,301.4 | 495.1 | 101.1 | 176.9 | 0 | 191,998 | 32,000 |
| uniform-commit-2 | 257.8 | 920.6 | 531.5 | 100.9 | 196.6 | 0 | 191,997 | 32,000 |
| uniform-clean-2 | 645.1 | 9,306.1 | 1,189.9 | 320.5 | 272.9 | 0 | 191,997 | 32,000 |
| hot-clean-1 | 5,201.9 | 24,281.1 | 2,633.7 | 4,825.1 | 340.5 | 0 | 191,996 | 31,999 |
| hot-commit-1 | 261.9 | 584.7 | 561.2 | 101.4 | 206.6 | 0 | 191,997 | 31,999 |
| hot-commit-2 | 257.8 | 563.2 | 580.6 | 100.4 | 205.8 | 0 | 191,996 | 32,000 |
| hot-clean-2 | 589.8 | 5,480.4 | 875.5 | 262.7 | 302.6 | 0 | 191,998 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-clean-1 | 24.69 | 5.10 | 1,266 | 147,848 | 5,849 | 38,721 | 7.96× |
| uniform-commit-1 | 24.52 | 5.03 | 642 | 147,583 | 6,821 | 38,746 | 7.96× |
| uniform-commit-2 | 23.90 | 4.97 | 586 | 147,049 | 11,903 | 38,719 | 7.96× |
| uniform-clean-2 | 23.86 | 5.05 | 1,988 | 146,835 | 11,989 | 38,864 | 7.98× |
| hot-clean-1 | 23.70 | 5.01 | 3,104 | 146,319 | 13,272 | 55,871 | 11.17× |
| hot-commit-1 | 24.32 | 4.98 | 664 | 146,664 | 9,539 | 55,937 | 11.18× |
| hot-commit-2 | 24.31 | 5.02 | 707 | 148,116 | 8,840 | 55,943 | 11.19× |
| hot-clean-2 | 24.53 | 5.03 | 2,183 | 146,212 | 6,272 | 55,927 | 11.18× |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning |
|---|---:|---:|---:|---:|
| uniform-clean-1 | 11,842 | 45,087 | 77 | 0 |
| uniform-commit-1 | 763 | 33,232 | 85 | 11,495 |
| uniform-commit-2 | 818 | 34,780 | 80 | 12,278 |
| uniform-clean-2 | 12,242 | 46,701 | 91 | 0 |
| hot-clean-1 | 15,180 | 65,576 | 17 | 0 |
| hot-commit-1 | 1,859 | 50,941 | 24 | 13,461 |
| hot-commit-2 | 1,951 | 51,005 | 24 | 13,256 |
| hot-clean-2 | 14,637 | 64,588 | 25 | 0 |

| Case | Late GETs | Blocked | After SET | First client delay | Later owner queue | Peak starts with SET |
|---|---:|---:|---:|---:|---:|---:|
| uniform-clean-1 | 3,600 | 917 | 238 | 16 | 6 | 3 |
| uniform-commit-1 | 1,478 | 478 | 100 | 16 | 2 | 5 |
| uniform-commit-2 | 1,761 | 338 | 128 | 16 | 1 | 3 |
| uniform-clean-2 | 4,110 | 1,742 | 328 | 16 | 3 | 4 |
| hot-clean-1 | 6,158 | 2,463 | 536 | 9 | 10 | 5 |
| hot-commit-1 | 1,916 | 254 | 118 | 16 | 7 | 11 |
| hot-commit-2 | 1,770 | 309 | 181 | 13 | 5 | 13 |
| hot-clean-2 | 4,641 | 1,739 | 348 | 16 | 11 | 3 |

| Case | Waiting for reply | Other dispatch | Transfers | Queue | Queue ms | Cleaning | Foreground SET | Other queue |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-clean-1 | 48.0% | 11.1% | 3.8% | 12.2% | 306.3 | 35.7% | 61.3% | 3.0% |
| uniform-commit-1 | 65.8% | 9.3% | 3.3% | 2.5% | 38.2 | 7.1% | 82.2% | 10.8% |
| uniform-commit-2 | 39.1% | 16.5% | 5.9% | 6.0% | 56.1 | 13.1% | 76.4% | 10.5% |
| uniform-clean-2 | 81.4% | 2.9% | 2.1% | 4.5% | 367.1 | 33.9% | 64.3% | 1.9% |
| hot-clean-1 | 92.1% | 0.7% | 0.8% | 2.3% | 663.6 | 34.7% | 63.5% | 1.8% |
| hot-commit-1 | 13.1% | 20.3% | 7.4% | 15.1% | 106.6 | 24.0% | 71.7% | 4.3% |
| hot-commit-2 | 21.2% | 15.0% | 6.5% | 16.1% | 111.2 | 22.9% | 72.5% | 4.6% |
| hot-clean-2 | 68.4% | 3.9% | 3.9% | 9.2% | 493.3 | 33.3% | 64.3% | 2.4% |

| Case | SET overlap ms | Prepare | Data | First flush | Descriptor | Final flush | Already queued | During prepare | During publication |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-clean-1 | 187.7 | 13.3% | 33.2% | 16.1% | 18.4% | 19.0% | 41.7% | 7.5% | 50.9% |
| uniform-commit-1 | 31.4 | 20.2% | 38.0% | 13.7% | 16.7% | 11.3% | 57.6% | 41.2% | 1.2% |
| uniform-commit-2 | 42.8 | 22.6% | 38.1% | 12.9% | 13.6% | 12.9% | 55.8% | 42.8% | 1.4% |
| uniform-clean-2 | 235.9 | 11.5% | 37.8% | 14.7% | 17.5% | 18.4% | 36.9% | 7.9% | 55.2% |
| hot-clean-1 | 421.2 | 12.1% | 34.7% | 15.2% | 18.6% | 19.4% | 40.2% | 12.5% | 47.3% |
| hot-commit-1 | 76.5 | 19.9% | 35.6% | 13.9% | 15.6% | 15.1% | 47.1% | 45.2% | 7.8% |
| hot-commit-2 | 80.6 | 19.3% | 36.4% | 14.8% | 14.7% | 14.7% | 45.5% | 46.4% | 8.0% |
| hot-clean-2 | 317.0 | 12.0% | 34.7% | 16.2% | 18.3% | 18.8% | 41.1% | 10.8% | 48.1% |

## Serving independent queued GETs

The experimental `--resume-gets queued` policy includes commit mode. When a foreground write is publishing, the owner examines only consecutive GETs at the front of the queue. It stops before any mutation, query or GET that might refer to a key in the pending group. The conservative dependency check includes followers whose clients disconnected. A hash collision can delay an independent read. The rule never changes the final flush required for a durable ACK.

The new window opens after the overwrite probe and closes when publication completes. Queued admissions and fresh reads admitted while maintenance is due share a single depth allowance per publication. Inline replies count, including cache hits and misses. A separate four-read budget still applies per pass. The [deterministic test](../tests/reactor.cpp) queues a pair of writes behind a pending read, detaches a writer and a reader, exhausts the allowance, checks a dependent read and verifies both values after reopen. A cached 10,000-operation history also checks intermediate versions.

## Untraced comparison

The [first comparison](results/docker-admit.jsonl) used CPUs 10 and 11 for the client and the same workload with tracing off. Queued during commit counts the new admissions. It ranges from 603 to 973 out of 163,122 GETs. In the first pair for each mix, scheduled GET P99 rose. In the second pair for each it fell. GET P99.9 worsened in three pairs. A 3.69 ms uniform pass had 3.34 ms dispatch P99. The queued policy reached 237.3 µs uniform and 231.9 µs hot on the two faster runs.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-commit-1 | 338.4 | 4,292.6 | 764.9 | 131.6 | 222.0 | 0 | 191,998 | 32,000 |
| uniform-queued-1 | 3,686.4 | 15,056.9 | 3,829.8 | 3,338.2 | 276.0 | 0 | 191,996 | 31,999 |
| uniform-queued-2 | 237.3 | 2,129.9 | 522.8 | 101.6 | 173.8 | 0 | 191,985 | 31,994 |
| uniform-commit-2 | 269.8 | 1,462.3 | 544.8 | 106.5 | 198.7 | 0 | 191,998 | 32,000 |
| hot-commit-1 | 241.9 | 568.3 | 548.9 | 98.8 | 197.4 | 0 | 191,998 | 32,000 |
| hot-queued-1 | 383.5 | 2,342.9 | 732.2 | 146.9 | 233.5 | 0 | 191,998 | 32,000 |
| hot-queued-2 | 231.9 | 581.6 | 548.9 | 99.6 | 174.6 | 0 | 191,999 | 32,000 |
| hot-commit-2 | 266.8 | 1,351.7 | 557.1 | 103.6 | 207.4 | 0 | 191,998 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-commit-1 | 24.05 | 5.04 | 1,666 | 147,098 | 11,574 | 38,682 | 7.95× |
| uniform-queued-1 | 23.93 | 4.99 | 3,080 | 147,523 | 11,561 | 38,732 | 7.96× |
| uniform-queued-2 | 23.87 | 4.94 | 647 | 146,602 | 12,057 | 38,741 | 7.96× |
| uniform-commit-2 | 23.88 | 4.97 | 822 | 146,904 | 12,132 | 38,746 | 7.96× |
| hot-commit-1 | 24.27 | 4.99 | 562 | 148,628 | 9,245 | 55,949 | 11.19× |
| hot-queued-1 | 24.19 | 4.97 | 1,707 | 146,773 | 9,456 | 55,947 | 11.19× |
| hot-queued-2 | 24.14 | 4.93 | 584 | 147,899 | 10,116 | 55,913 | 11.18× |
| hot-commit-2 | 24.05 | 4.97 | 820 | 146,015 | 10,446 | 55,955 | 11.19× |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning | Queued during commit |
|---|---:|---:|---:|---:|---:|
| uniform-commit-1 | 1,031 | 36,033 | 83 | 12,780 | 0 |
| uniform-queued-1 | 312 | 34,276 | 67 | 12,235 | 777 |
| uniform-queued-2 | 303 | 33,614 | 82 | 11,731 | 603 |
| uniform-commit-2 | 768 | 33,562 | 75 | 11,603 | 0 |
| hot-commit-1 | 1,765 | 49,920 | 16 | 12,778 | 0 |
| hot-queued-1 | 969 | 49,954 | 17 | 13,191 | 973 |
| hot-queued-2 | 1,018 | 50,119 | 24 | 13,349 | 863 |
| hot-commit-2 | 1,862 | 50,372 | 29 | 13,027 | 0 |

### Repeat without tracing

The [repeat](results/docker-admit-repeat.jsonl) reached 208.9 and 228.9 µs in the two queued uniform trials. Neither queued hot run met the target. Commit controls included 70.0 and 100.8 ms scheduled GET P99, dominated by dispatch delay. In total four of eight untraced queued runs passed compared with two of eight commit controls. All sixteen accepted every write. Across the eight pairs, the queued policy reduced scheduled P99 in five and P99.9 in four. The response time variation is too large to change defaults.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-commit-1 | 69,992.4 | 79,953.9 | 71,434.2 | 69,599.2 | 559.1 | 0 | 191,996 | 31,999 |
| uniform-queued-1 | 208.9 | 570.4 | 481.8 | 98.6 | 162.0 | 0 | 191,997 | 32,000 |
| uniform-queued-2 | 228.9 | 1,409.0 | 493.1 | 101.1 | 167.9 | 0 | 191,998 | 32,000 |
| uniform-commit-2 | 231.2 | 3,506.2 | 498.2 | 100.6 | 169.7 | 0 | 191,998 | 32,000 |
| hot-commit-1 | 267.3 | 914.4 | 606.2 | 102.1 | 210.9 | 0 | 191,998 | 32,000 |
| hot-queued-1 | 320.5 | 3,190.8 | 698.4 | 121.6 | 220.9 | 0 | 191,997 | 32,000 |
| hot-queued-2 | 1,376.3 | 12,173.3 | 2,334.7 | 1,024.0 | 329.7 | 0 | 191,997 | 32,000 |
| hot-commit-2 | 100,794.4 | 122,421.2 | 103,284.7 | 100,401.2 | 478.7 | 0 | 191,997 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-commit-1 | 24.05 | 4.94 | 14,202 | 147,443 | 11,119 | 38,226 | 7.85× |
| uniform-queued-1 | 24.00 | 4.95 | 341 | 147,620 | 11,785 | 38,744 | 7.96× |
| uniform-queued-2 | 23.94 | 4.96 | 583 | 147,117 | 11,796 | 38,743 | 7.96× |
| uniform-commit-2 | 24.52 | 4.96 | 610 | 147,032 | 6,825 | 38,724 | 7.96× |
| hot-commit-1 | 24.46 | 5.01 | 791 | 148,171 | 7,641 | 55,927 | 11.18× |
| hot-queued-1 | 23.66 | 5.00 | 1,679 | 147,181 | 13,569 | 55,882 | 11.17× |
| hot-queued-2 | 24.51 | 5.07 | 4,055 | 146,638 | 6,318 | 55,825 | 11.16× |
| hot-commit-2 | 24.04 | 4.85 | 13,927 | 146,558 | 10,345 | 55,352 | 11.07× |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning | Queued during commit |
|---|---:|---:|---:|---:|---:|
| uniform-commit-1 | 1,670 | 39,208 | 82 | 14,173 | 0 |
| uniform-queued-1 | 254 | 32,602 | 88 | 11,505 | 546 |
| uniform-queued-2 | 257 | 32,602 | 78 | 11,637 | 547 |
| uniform-commit-2 | 740 | 33,311 | 76 | 11,352 | 0 |
| hot-commit-1 | 1,866 | 51,554 | 18 | 13,085 | 0 |
| hot-queued-1 | 1,104 | 51,637 | 33 | 13,939 | 1,072 |
| hot-queued-2 | 1,153 | 51,325 | 15 | 13,628 | 1,103 |
| hot-commit-2 | 2,850 | 55,098 | 15 | 14,760 | 0 |

## Queue overlap after the change

The [paired traces](results/docker-issued.jsonl) repeat the same policy comparison with the two-client-CPU setup. SET overlap fell in all four traced pairs, from 22.9–216.1 ms to 2.2–37.4 ms per trial. Scheduled GET P99 improved in three pairs. Three of four queued runs passed the joint latency and acceptance criterion.

The hot commit control refused four SETs. All four reached owner 1 with 15 free pages. Before each issue the owner had made 16 extra cleaning slices. Its last slice moved all 12 pages and freed none. No rejected request submitted a data write. The analyzer cross-checks each client refusal against its server trace, routing record and owner counters. This is a reason to test [group pacing](queue-recovery.md#gets-queued-during-publication) under sustained pressure.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-commit-1 | 335.4 | 8,962.0 | 605.2 | 139.5 | 197.6 | 0 | 191,997 | 32,000 |
| uniform-queued-1 | 214.3 | 399.4 | 480.8 | 98.9 | 163.3 | 0 | 191,994 | 31,999 |
| uniform-queued-2 | 239.1 | 1,441.8 | 569.3 | 102.3 | 179.2 | 0 | 191,997 | 32,000 |
| uniform-commit-2 | 231.2 | 5,865.5 | 486.4 | 101.5 | 166.9 | 0 | 191,997 | 32,000 |
| hot-commit-1 | 10,420.2 | 21,135.4 | 11,714.6 | 10,043.4 | 291.8 | 4 | 191,994 | 31,999 |
| hot-queued-1 | 267.3 | 1,067.0 | 582.7 | 104.6 | 197.4 | 0 | 191,994 | 31,999 |
| hot-queued-2 | 229.4 | 729.1 | 549.9 | 100.0 | 173.1 | 0 | 191,997 | 32,000 |
| hot-commit-2 | 267.3 | 754.7 | 571.4 | 102.7 | 213.8 | 0 | 191,998 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-commit-1 | 23.91 | 5.04 | 1,538 | 147,304 | 11,685 | 38,729 | 7.96× |
| uniform-queued-1 | 24.55 | 5.03 | 210 | 147,325 | 6,863 | 38,760 | 7.97× |
| uniform-queued-2 | 24.05 | 5.07 | 718 | 147,706 | 11,063 | 38,749 | 7.96× |
| uniform-commit-2 | 25.00 | 5.02 | 593 | 147,728 | 2,802 | 38,728 | 7.96× |
| hot-commit-1 | 24.57 | 5.03 | 4,319 | 146,677 | 6,396 | 55,787 | 11.16× |
| hot-queued-1 | 24.05 | 5.10 | 858 | 146,749 | 10,557 | 55,925 | 11.18× |
| hot-queued-2 | 24.15 | 5.03 | 578 | 146,303 | 10,476 | 55,937 | 11.19× |
| hot-commit-2 | 24.09 | 5.07 | 685 | 146,230 | 10,263 | 55,913 | 11.18× |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning | Queued during commit |
|---|---:|---:|---:|---:|---:|
| uniform-commit-1 | 871 | 33,854 | 63 | 11,938 | 0 |
| uniform-queued-1 | 244 | 33,057 | 78 | 11,440 | 501 |
| uniform-queued-2 | 240 | 33,003 | 78 | 11,924 | 524 |
| uniform-commit-2 | 743 | 33,056 | 74 | 11,285 | 0 |
| hot-commit-1 | 1,938 | 50,854 | 15 | 13,557 | 0 |
| hot-queued-1 | 1,032 | 50,485 | 23 | 13,482 | 891 |
| hot-queued-2 | 980 | 49,761 | 10 | 13,346 | 817 |
| hot-commit-2 | 1,950 | 51,504 | 21 | 13,395 | 0 |

| Case | Late GETs | Blocked | After SET | First client delay | Later owner queue | Peak starts with SET |
|---|---:|---:|---:|---:|---:|---:|
| uniform-commit-1 | 2,377 | 1,364 | 230 | 16 | 5 | 2 |
| uniform-queued-1 | 1,002 | 54 | 36 | 12 | 0 | 11 |
| uniform-queued-2 | 1,507 | 474 | 176 | 16 | 0 | 3 |
| uniform-commit-2 | 1,367 | 448 | 84 | 16 | 0 | 3 |
| hot-commit-1 | 5,971 | 3,893 | 768 | 16 | 9 | 2 |
| hot-queued-1 | 1,974 | 391 | 159 | 16 | 1 | 3 |
| hot-queued-2 | 1,277 | 259 | 116 | 10 | 4 | 4 |
| hot-commit-2 | 2,077 | 348 | 159 | 16 | 6 | 3 |

| Case | Waiting for reply | Other dispatch | Transfers | Queue | Queue ms | Cleaning | Foreground SET | Other queue |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-commit-1 | 89.0% | 2.5% | 1.2% | 0.9% | 72.9 | 14.9% | 71.8% | 13.3% |
| uniform-queued-1 | 3.0% | 30.3% | 9.2% | 1.4% | 4.7 | 33.1% | 46.0% | 20.9% |
| uniform-queued-2 | 45.3% | 11.8% | 7.4% | 1.1% | 9.7 | 22.6% | 49.1% | 28.3% |
| uniform-commit-2 | 79.2% | 9.1% | 1.2% | 1.3% | 29.4 | 10.0% | 77.9% | 12.1% |
| hot-commit-1 | 94.2% | 0.6% | 0.6% | 1.4% | 474.9 | 50.8% | 45.5% | 3.6% |
| hot-queued-1 | 41.0% | 17.6% | 5.0% | 5.5% | 61.0 | 33.6% | 61.3% | 5.2% |
| hot-queued-2 | 46.4% | 10.2% | 4.2% | 8.0% | 60.2 | 33.3% | 57.4% | 9.3% |
| hot-commit-2 | 33.2% | 17.3% | 5.5% | 12.1% | 123.0 | 21.9% | 73.9% | 4.1% |

| Case | SET overlap ms | Prepare | Data | First flush | Descriptor | Final flush | Already queued | During prepare | During publication |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-commit-1 | 52.4 | 25.3% | 37.5% | 11.2% | 13.6% | 12.4% | 50.5% | 47.4% | 2.1% |
| uniform-queued-1 | 2.2 | 55.4% | 19.1% | 7.4% | 9.2% | 8.8% | 65.0% | 26.3% | 8.7% |
| uniform-queued-2 | 4.8 | 54.4% | 29.7% | 4.4% | 5.9% | 5.5% | 71.4% | 17.6% | 11.0% |
| uniform-commit-2 | 22.9 | 23.5% | 37.5% | 12.8% | 12.4% | 13.8% | 49.5% | 48.6% | 1.8% |
| hot-commit-1 | 216.1 | 22.6% | 37.4% | 15.0% | 11.5% | 13.5% | 60.1% | 33.0% | 6.9% |
| hot-queued-1 | 37.4 | 25.5% | 34.9% | 12.4% | 13.7% | 13.5% | 68.0% | 14.4% | 17.6% |
| hot-queued-2 | 34.6 | 22.6% | 35.8% | 14.0% | 14.5% | 13.1% | 62.7% | 13.2% | 24.1% |
| hot-commit-2 | 90.9 | 20.5% | 35.2% | 14.0% | 14.9% | 15.4% | 46.2% | 47.4% | 6.4% |

## Client timer margin

The [timer trials](results/docker-margin.jsonl) use `--resume-gets queued --pace-groups` throughout. Pacing limits SET group growth near the reserved space. The trigger remains 94%. The client runs on CPUs 10 and 11. Only the [client timer](../tools/latency.cpp) differs within each pair. With `--spin-us 60` the thread asks to wake up 60 µs before each absolute arrival, then polls the clock until due. With `--spin-us 90` it asks to wake up 30 µs earlier. A thread still waiting for the previous response may have already missed either deadline. The schedule and latency origin are unchanged.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-60us-1 | 235.0 | 879.6 | 537.6 | 101.6 | 175.4 | 0 | 191,999 | 32,000 |
| uniform-90us-1 | 261.1 | 456.2 | 488.4 | 107.1 | 213.8 | 0 | 191,998 | 32,000 |
| uniform-90us-2 | 23,461.9 | 36,044.8 | 25,657.3 | 23,003.1 | 353.3 | 0 | 191,998 | 32,000 |
| uniform-60us-2 | 203.8 | 369.2 | 476.7 | 98.2 | 158.2 | 0 | 191,998 | 32,000 |
| hot-60us-1 | 281.1 | 906.2 | 642.0 | 106.6 | 200.7 | 0 | 191,996 | 31,999 |
| hot-90us-1 | 300.0 | 2,514.9 | 614.4 | 130.9 | 228.6 | 0 | 191,996 | 31,999 |
| hot-90us-2 | 323.6 | 4,083.7 | 611.3 | 138.2 | 230.7 | 0 | 191,997 | 32,000 |
| hot-60us-2 | 230.9 | 732.2 | 548.9 | 100.5 | 173.3 | 0 | 191,999 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA | Joined SETs | Groups limited |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-60us-1 | 23.87 | 4.93 | 552 | 146,660 | 11,987 | 38,737 | 7.96× | 1,376 | 0 |
| uniform-90us-1 | 23.91 | 7.90 | 302 | 146,968 | 12,006 | 38,744 | 7.96× | 1,235 | 0 |
| uniform-90us-2 | 23.93 | 7.80 | 5,697 | 147,295 | 11,405 | 38,739 | 7.96× | 1,522 | 64 |
| uniform-60us-2 | 24.53 | 4.97 | 229 | 147,373 | 6,861 | 38,752 | 7.96× | 1,230 | 0 |
| hot-60us-1 | 24.20 | 5.00 | 949 | 147,996 | 10,174 | 55,882 | 11.17× | 1,744 | 12 |
| hot-90us-1 | 24.08 | 7.93 | 1,087 | 146,326 | 10,292 | 55,920 | 11.18× | 1,664 | 15 |
| hot-90us-2 | 24.76 | 7.97 | 1,214 | 148,218 | 5,084 | 55,957 | 11.19× | 1,536 | 19 |
| hot-60us-2 | 24.07 | 4.98 | 606 | 146,313 | 10,373 | 55,925 | 11.18× | 1,648 | 22 |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning | Queued during commit |
|---|---:|---:|---:|---:|---:|
| uniform-60us-1 | 282 | 33,819 | 91 | 11,979 | 600 |
| uniform-90us-1 | 235 | 32,279 | 97 | 11,567 | 542 |
| uniform-90us-2 | 302 | 33,870 | 89 | 12,443 | 804 |
| uniform-60us-2 | 238 | 32,181 | 78 | 11,336 | 447 |
| hot-60us-1 | 1,049 | 50,245 | 16 | 13,234 | 951 |
| hot-90us-1 | 989 | 49,622 | 12 | 13,165 | 935 |
| hot-90us-2 | 947 | 47,639 | 20 | 12,702 | 816 |
| hot-60us-2 | 1,011 | 49,924 | 31 | 13,016 | 876 |

### Client timer repeat

Across the first trial and [repeat](results/docker-margin-repeat.jsonl), the 60 µs setting had lower dispatch, RTT and scheduled GET P99 in all eight pairs. Four of its eight runs passed, including 203.8 µs uniform and 230.9 µs hot. None passed at 90 µs. The longer margin raised client CPU time from 4.91–5.00 to 7.77–7.97 seconds. Its two worst uniform runs reached 23.5 and 72.0 ms scheduled GET P99. Neither setting refused a write. Asking to wake earlier made this two-CPU client slower. The [client timing comparison](client-pacing.md#client-timing) separates timer wakeups from previous replies. Keep the 60 µs default.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-60us-1 | 238.3 | 646.1 | 582.7 | 100.1 | 183.3 | 0 | 191,997 | 32,000 |
| uniform-90us-1 | 71,958.5 | 92,930.0 | 72,613.9 | 71,565.3 | 384.0 | 0 | 191,994 | 31,999 |
| uniform-90us-2 | 280.6 | 606.2 | 487.9 | 114.4 | 223.5 | 0 | 191,997 | 31,999 |
| uniform-60us-2 | 257.8 | 869.4 | 549.9 | 104.7 | 179.7 | 0 | 191,998 | 32,000 |
| hot-60us-1 | 273.4 | 3,670.0 | 653.3 | 107.1 | 185.3 | 0 | 191,997 | 32,000 |
| hot-90us-1 | 361.0 | 2,736.1 | 696.3 | 145.7 | 245.2 | 0 | 191,996 | 31,999 |
| hot-90us-2 | 274.9 | 2,170.9 | 582.7 | 114.9 | 220.9 | 0 | 191,997 | 32,000 |
| hot-60us-2 | 256.8 | 1,943.6 | 584.7 | 101.4 | 185.3 | 0 | 191,997 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA | Joined SETs | Groups limited |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-60us-1 | 23.36 | 4.93 | 753 | 145,847 | 17,129 | 38,664 | 7.94× | 1,582 | 0 |
| uniform-90us-1 | 24.75 | 7.77 | 9,525 | 147,426 | 4,056 | 38,538 | 7.92× | 1,591 | 127 |
| uniform-90us-2 | 24.52 | 7.93 | 445 | 147,683 | 6,779 | 38,767 | 7.97× | 1,160 | 0 |
| uniform-60us-2 | 25.18 | 4.95 | 642 | 147,493 | 2,108 | 38,733 | 7.96× | 1,264 | 0 |
| hot-60us-1 | 23.78 | 4.92 | 1,471 | 150,113 | 13,288 | 55,942 | 11.19× | 1,750 | 24 |
| hot-90us-1 | 24.07 | 7.87 | 1,516 | 146,269 | 10,396 | 55,933 | 11.19× | 1,646 | 16 |
| hot-90us-2 | 24.16 | 7.90 | 816 | 146,654 | 9,459 | 55,939 | 11.19× | 1,643 | 25 |
| hot-60us-2 | 24.24 | 4.91 | 826 | 146,682 | 9,406 | 55,929 | 11.18× | 1,708 | 22 |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning | Queued during commit |
|---|---:|---:|---:|---:|---:|
| uniform-60us-1 | 377 | 34,616 | 109 | 12,496 | 721 |
| uniform-90us-1 | 317 | 34,567 | 91 | 12,633 | 951 |
| uniform-90us-2 | 226 | 31,280 | 73 | 11,089 | 474 |
| uniform-60us-2 | 287 | 32,610 | 82 | 11,327 | 533 |
| hot-60us-1 | 1,016 | 49,587 | 17 | 13,384 | 936 |
| hot-90us-1 | 971 | 49,218 | 21 | 13,156 | 882 |
| hot-90us-2 | 898 | 48,172 | 18 | 12,892 | 825 |
| hot-60us-2 | 973 | 49,903 | 14 | 13,327 | 852 |

## Checks and limitations

Across these 64 trials, 19 met the scheduled GET P99 target with every write accepted. The client scheduled 12,288,000 operations and observed four storage refusals. All 294,912 post-restart value checks passed. The timed client writes the same value for each key. These checks detect incorrect values and missing markers, but cannot distinguish successive versions of the same payload. The [six versioned crash and restore runs](queue-recovery.md#gets-queued-during-publication) separately exercise native and Seastar owners with changing values.

The [reactor test](../tests/reactor.cpp) injects submission and completion errors into two data writes, two flushes and the descriptor write. At all ten points, neither SET acknowledges and a GET of the follower key remains blocked. An unrelated GET can complete. Reopening the simulated medium recovers both old values or both new ones according to whether the descriptor write completed. This medium applies writes at completion. Testing the durability contract across power loss still requires a physical controller and an independent ledger.

The runs share one VM and a small working set. Six-second samples cannot establish sustained remote performance, full-device capacity or NAND endurance. The new server policy remains opt-in.

## Reproduce

Run the [isolated fixture](ring.md#reproduce) by itself with at least fourteen logical CPUs visible to Docker. Each series has a separate output directory. Raw traces are large. The saved JSONL files contain counts, phase totals and selected connection histories.

```sh
for series in spread spread-repeat hold admit admit-repeat issued margin margin-repeat; do
    out=$(mktemp -d)
    suite=${series%-repeat}
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh "$suite"
    python3 -B ci/path_report.py "$suite" "$out" --save "$out/$series.jsonl"
    python3 -B ci/path_report.py "$suite" "docs/results/docker-$series.jsonl"
done
python3 -B tests/path_results.py
```
