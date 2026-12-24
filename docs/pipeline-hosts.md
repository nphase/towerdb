# Pipelining between two Linux hosts

The [driver](../ci/pipe_pair.py) compares serial dispatch and a four-command window on the [versioned 85/15 workload](cycle.md). It uses two independent kernels and client-local arrival times. It tests whether the [single-machine result](pipeline.md) carries over to a separate client through a direct private IPv4 connection. The [scratch server](../tests/scratch.hpp) is for a blank disposable PCIe device only. Each trial writes a fresh region. Never use a controller holding data.

## Four-minute results without tracing

**All 960 individual seconds passed the 250 µs GET p99 target.** The [four untraced runs](results/pipeline/sustain.jsonl) used the compact pair, 20 persistent mutual TLS connections, 16,000 commands/s and the same executable digests as the one-minute comparison. The cache covered the entire 512 MiB log. No GET or prior-value check issued an asynchronous storage read. Each four-minute run began on a fresh region and ended with a restart. This is four separate runs with the same client and server VMs.

| Trial | Window | GET p99 µs | GET p99.9 µs | Max GET ms | SET p99 µs | Late GETs | Worst second p99 µs | Seconds passed | Drain µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 121.9 | 196.9 | 4.949 | 388.1 | 1,429 | 150.0 | 240 | 0.0 |
| 2 | 4 | 121.1 | 198.1 | 4.493 | 383.5 | 1,479 | 154.9 | 240 | 9.0 |
| 3 | 4 | 120.1 | 196.1 | 10.558 | 384.5 | 1,531 | 165.4 | 240 | 0.0 |
| 4 | 1 | 121.0 | 195.6 | 4.155 | 377.3 | 1,339 | 209.7 | 240 | 0.0 |

Across 13,056,000 GETs, 5,778 took at least 250 µs. The slowest second had 52 such reads out of 13,600, with a p99 of 209.7 µs. A single GET took 10.558 ms. A window of four improved p99 by less than 1 µs in each pair and increased the count of late GETs both times. Keep serial dispatch as the default.

The server accepted all 2,304,000 durable SETs, including 144,000 with a 100 ms expiry. One command in trial 2 finished 9 µs beyond the scheduled end. Fourteen reads overlapped the expiry uncertainty interval. After the reply drain the harness killed the process, reset the dedicated controller and checked all 58,000 keys with the cache off. All 232,000 key checks passed.

This result depends on a small resident log and a fast client path. All uncached one-minute tests still missed. The next deployment test should vary the working set independently of memory and measure SSD reads and owner queueing together on dedicated hardware. Keep the native and Seastar comparisons on equal hardware and retain the reset guard.

## Compact placement

**GET p99 reached 121–125 µs in all four fully cached one-minute trials at 16,000 commands/s.** All 240 individual seconds passed. The slowest second had a p99 of 160.8 µs. The four minutes completed 3,264,000 GETs with 1,702 taking at least 250 µs. All 576,000 SETs were accepted. One reply per run drained after the scheduled minute. A single GET took 15.0 ms. The cache covered the entire 512 MiB log, and GETs issued no asynchronous storage reads in these trials. **All 16 uncached minutes missed**, even at 4,000/s.

On December 24, 2026 we repeated the schedule in us-central1-a with a new pair of the same N2 machine types and a shared [compact placement policy](https://docs.cloud.google.com/compute/docs/instances/placement-policies-overview). The server and client binaries matched the [first pair](#first-pair-without-a-placement-policy) byte for byte. Both pairs used Linux 7.0.0-1022-gcp, native mutual TLS, four storage owners, two client polling workers and the same version sequence. We ran the pairs sequentially. Different VMs, devices, network paths and times of day limit what we can attribute to placement. Neither pair established physical distance.

| Scheduled GET p99 | First pair | Compact pair |
|---|---:|---:|
| 4,000/s, uncached | 1,063–1,110 µs | 345–354 µs |
| 8,000/s, uncached | 1,077–1,114 µs | 353–367 µs |
| 16,000/s, uncached | 1,298–1,985 µs | 527–608 µs |
| 16,000/s, full cache | 894–912 µs | 121–125 µs |

In the [20 compact trials](results/pipeline/compact.jsonl), the server accepted all 2,160,000 durable SETs. Among 14.4 million scheduled commands, 40 replies arrived after cutoff. The longest drain was 278 µs. Seventeen GETs overlapped the expiry uncertainty interval. The verifier checked all 58,000 final key states after every forced stop with the cache off. This is evidence for process recovery with a controller reset. Power loss and 100 billion live records remain untested.

### What changed

- **Client path.** At 4,000/s, all 816,000 GETs on the compact pair arrived on free connections. Only 313 had an outside interval of at least 250 µs. On the first pair, 815,951 arrived on free connections and every one had an outside interval that long. Check mutual TLS PING from the intended client network early in a deployment trial.
- **Overlapping commands.** At 16,000/s without cache, four commands per connection improved scheduled p99 in all four compact comparisons by 0.7–8.6%. The smaller benefit than on the first pair is consistent with less queueing behind prior replies. Serial won both full-cache comparisons. Keep serial as the baseline.
- **Storage path.** At 4,000/s the 8 KiB class contributed 165,777 of 248,194 late reads. In uncached 16,000/s runs, removing only GET read time left 18,002–25,228 misses per trace against a budget of 8,160. The cache also changed the work required to check and replace old values.
- **Measurement.** Two free-connection GETs had a negative outside interval. The two kernels can stamp the server's send completion and the client's receipt at slightly different points. The tables retain these signed differences.

### Compact results by trial

Windows of one and four allow one and four outstanding commands per connection respectively. Each [recorded exchange](#joining-two-clocks) is matched to the same command on the other host. The second table considers free connections only.

| Trial | Rate/s | Window | Cache MiB | Trace | GET p99 µs | RTT p99 µs | SET p99 µs | Queued GETs | Max ahead |
|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| 1 | 4,000 | 1 | 0 | Yes | 347.6 | 347.1 | 640.0 | 0 | 0 |
| 2 | 4,000 | 4 | 0 | Yes | 345.1 | 344.6 | 654.3 | 0 | 0 |
| 3 | 8,000 | 4 | 0 | Yes | 366.6 | 365.6 | 892.9 | 5 | 1 |
| 4 | 8,000 | 1 | 0 | Yes | 352.8 | 352.3 | 884.7 | 3 | 1 |
| 5 | 16,000 | 1 | 0 | Yes | 564.2 | 528.4 | 1,595.4 | 6,938 | 3 |
| 6 | 16,000 | 4 | 0 | Yes | 547.8 | 545.8 | 1,560.6 | 6,365 | 3 |
| 7 | 16,000 | 4 | 0 | No | 527.4 | 526.3 | 1,501.2 | 5,092 | 5 |
| 8 | 16,000 | 1 | 0 | No | 536.6 | 512.0 | 1,511.4 | 5,202 | 4 |
| 9 | 16,000 | 1 | 512 | Yes | 121.3 | 120.6 | 388.6 | 16 | 3 |
| 10 | 16,000 | 4 | 512 | Yes | 122.8 | 122.0 | 393.7 | 34 | 12 |
| 11 | 16,000 | 4 | 512 | Yes | 124.9 | 124.0 | 391.2 | 25 | 3 |
| 12 | 16,000 | 1 | 512 | Yes | 124.8 | 124.2 | 387.1 | 60 | 7 |
| 13 | 16,000 | 1 | 0 | No | 561.2 | 528.4 | 1,572.9 | 6,496 | 4 |
| 14 | 16,000 | 4 | 0 | No | 557.1 | 556.0 | 1,570.8 | 6,772 | 3 |
| 15 | 16,000 | 4 | 0 | Yes | 556.0 | 555.0 | 1,591.3 | 6,904 | 4 |
| 16 | 16,000 | 1 | 0 | Yes | 608.3 | 559.1 | 1,708.0 | 9,550 | 5 |
| 17 | 8,000 | 1 | 0 | Yes | 360.4 | 359.4 | 896.0 | 7 | 2 |
| 18 | 8,000 | 4 | 0 | Yes | 357.9 | 357.4 | 894.0 | 3 | 1 |
| 19 | 4,000 | 4 | 0 | Yes | 353.8 | 353.3 | 672.8 | 0 | 0 |
| 20 | 4,000 | 1 | 0 | Yes | 347.1 | 347.1 | 669.7 | 0 | 0 |

| Trial | Free GETs | RTT ≥250 µs | Server only | Outside only | Both | Neither alone | Late excluding read | Late excluding server |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 204,000 | 62,177 | 2,162 | 80 | 1 | 59,934 | 117 | 83 |
| 2 | 204,000 | 59,555 | 2,164 | 72 | 2 | 57,317 | 111 | 77 |
| 3 | 407,995 | 100,061 | 8,329 | 142 | 5 | 91,585 | 638 | 154 |
| 4 | 407,997 | 83,980 | 7,699 | 114 | 1 | 76,166 | 472 | 116 |
| 5 | 809,062 | 237,242 | 57,148 | 741 | 64 | 179,289 | 16,710 | 834 |
| 6 | 809,635 | 211,756 | 53,624 | 687 | 41 | 157,404 | 15,366 | 756 |
| 9 | 815,984 | 330 | 9 | 268 | 0 | 53 | 335 | 269 |
| 10 | 815,966 | 328 | 4 | 278 | 0 | 46 | 334 | 284 |
| 11 | 815,975 | 434 | 6 | 371 | 2 | 55 | 451 | 389 |
| 12 | 815,940 | 459 | 17 | 365 | 0 | 77 | 461 | 367 |
| 15 | 809,096 | 232,176 | 57,593 | 848 | 71 | 173,664 | 16,789 | 963 |
| 16 | 806,450 | 254,679 | 68,990 | 1,013 | 78 | 184,598 | 19,991 | 1,118 |
| 17 | 407,993 | 93,811 | 8,130 | 111 | 9 | 85,561 | 534 | 127 |
| 18 | 407,997 | 92,554 | 7,737 | 162 | 9 | 84,646 | 589 | 180 |
| 19 | 204,000 | 63,085 | 2,390 | 96 | 3 | 60,596 | 173 | 103 |
| 20 | 204,000 | 62,597 | 2,269 | 57 | 2 | 60,269 | 102 | 59 |

Mean intervals for free GETs, weighted by the number of requests in each trial, are in microseconds.

| Cache MiB | Value KiB | Free GETs | Dispatch µs | Read µs | Handoff µs | Queue µs | Other server µs | Outside µs | Scheduled µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1 | 1,892,106 | 0.79 | 116.79 | 4.21 | 5.89 | 13.08 | 57.13 | 197.88 |
| 0 | 4 | 1,893,954 | 0.79 | 137.77 | 4.25 | 5.93 | 15.46 | 63.72 | 227.91 |
| 0 | 8 | 1,896,165 | 0.78 | 158.71 | 4.27 | 5.93 | 18.30 | 70.35 | 258.34 |
| 512 | 1 | 1,087,016 | 0.38 | 0.00 | 2.15 | 0.28 | 6.97 | 54.17 | 63.95 |
| 512 | 4 | 1,088,129 | 0.38 | 0.00 | 2.14 | 0.29 | 9.28 | 60.38 | 72.47 |
| 512 | 8 | 1,088,720 | 0.37 | 0.00 | 2.11 | 0.31 | 12.18 | 66.92 | 81.89 |

### How fast would the read need to be?

The limits in this table are an accounting experiment. For every GET, including requests on busy connections, shorten its storage read to at most the indicated duration. Leave shorter reads, dispatch waits, all other work and subsequent requests unchanged. Count each adjusted scheduled time at or above 250 µs. For a late GET, the smallest cap that leaves it late is 250 µs minus its observed time outside that read. Sorting those thresholds yields the largest whole-nanosecond cap meeting the miss budget. “None” means even zero read time misses. A faster device can also change queueing, which this calculation holds fixed.

| Trial | Allowed | Observed | 0 µs | 50 µs | 75 µs | 100 µs | 125 µs | 150 µs | 200 µs | Largest cap µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,040 | 62,351 | 117 | 299 | 748 | 3,018 | 17,079 | 48,142 | 62,349 | 94.073 |
| 2 | 2,040 | 59,732 | 111 | 323 | 743 | 2,500 | 12,825 | 42,823 | 59,732 | 96.108 |
| 3 | 4,080 | 101,277 | 641 | 1,688 | 2,895 | 5,371 | 13,125 | 42,483 | 101,276 | 90.116 |
| 4 | 4,080 | 85,097 | 475 | 1,172 | 1,982 | 3,619 | 7,785 | 23,373 | 85,055 | 104.319 |
| 5 | 8,160 | 248,085 | 20,330 | 32,660 | 40,642 | 51,645 | 68,263 | 119,679 | 248,054 | None |
| 6 | 8,160 | 220,214 | 18,002 | 28,995 | 36,416 | 46,365 | 60,150 | 93,812 | 220,068 | None |
| 9 | 8,160 | 351 | 351 | 351 | 351 | 351 | 351 | 351 | 351 | Already passes |
| 10 | 8,160 | 365 | 365 | 365 | 365 | 365 | 365 | 365 | 365 | Already passes |
| 11 | 8,160 | 472 | 472 | 472 | 472 | 472 | 472 | 472 | 472 | Already passes |
| 12 | 8,160 | 514 | 514 | 514 | 514 | 514 | 514 | 514 | 514 | Already passes |
| 15 | 8,160 | 241,881 | 19,758 | 31,787 | 39,729 | 50,481 | 66,051 | 110,369 | 241,864 | None |
| 16 | 8,160 | 267,886 | 25,228 | 39,621 | 48,295 | 59,421 | 76,190 | 129,869 | 267,742 | None |
| 17 | 4,080 | 94,928 | 541 | 1,359 | 2,282 | 4,260 | 9,787 | 34,487 | 94,915 | 98.541 |
| 18 | 4,080 | 93,686 | 591 | 1,327 | 2,228 | 3,951 | 8,834 | 29,408 | 93,680 | 101.230 |
| 19 | 2,040 | 63,327 | 173 | 414 | 933 | 3,574 | 17,666 | 48,997 | 63,327 | 90.440 |
| 20 | 2,040 | 62,784 | 102 | 283 | 723 | 2,884 | 16,349 | 47,749 | 62,784 | 94.854 |

### GET queue time during writes

The [overlap analysis](../ci/pipe_overlap.py) intersects the interval between a GET reaching its owner and starting execution with foreground SETs on that same owner. Publication covers the earliest submission in a group through final completion, including both flushes. Probe covers checks for prior values. Full SET covers issue through completion, including those checks and publication. Form the union within each category to count shared work once. The three percentages share a denominator and must not be added.

The [last five columns](results/pipeline/compact-overlap.jsonl) count late GETs after subtracting the indicated intervals. The first subtracts only that GET's read. The next three also remove queue time overlapping the named work. The last subtracts read time and the entire owner queue. Every column keeps all other measured time fixed. Simultaneous activity does not establish why the request waited.

| Trial | Publication | Probe | Full SET | Read only | Read and publication | Read and probe | Read and full SET | Read and whole queue |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5 | 2.3% | 32.4% | 61.1% | 20,330 | 20,221 | 12,895 | 9,734 | 6,790 |
| 6 | 2.2% | 32.1% | 60.2% | 18,002 | 17,892 | 11,132 | 8,255 | 5,219 |
| 9 | 16.6% | 0.0% | 16.6% | 351 | 348 | 351 | 348 | 347 |
| 10 | 17.3% | 0.0% | 17.3% | 365 | 362 | 365 | 362 | 359 |
| 11 | 16.8% | 0.0% | 16.8% | 472 | 469 | 472 | 469 | 468 |
| 12 | 20.4% | 0.0% | 20.4% | 514 | 502 | 514 | 502 | 499 |
| 15 | 2.1% | 32.4% | 60.6% | 19,758 | 19,644 | 12,434 | 9,257 | 6,254 |
| 16 | 2.3% | 32.0% | 60.5% | 25,228 | 25,100 | 16,924 | 12,959 | 9,340 |

The uncached comparisons show a consistent difference. Removing queue time overlapping publication in addition to the GET read changed only 109–128 misses per trial. Doing the same for the probe changed 6,870–8,304. Even removing the entire queue and read missed the 8,160 budget in trial 16. Test bounded progress on independent GETs during overwrite checks and verify same-key ordering. Keep the two durability barriers.

### Compact PING and read controls

The [short controls](results/pipeline/compact-controls.jsonl) used the same setup as the [first controls](#ping-and-fixed-size-reads). Remote PING p99 was 97–123 µs. The same-host comparison includes a different client build. The peer's executable matched across the two pairs.

| Operation | Rate/s | Client | Scheduled p99 µs | RTT p99 µs | Mean RTT µs |
|---|---:|---|---:|---:|---:|
| PING | 4,000 | Local | 59.0 / 54.2 | 58.4 / 53.8 | 35.1 / 33.9 |
| PING | 4,000 | Remote | 122.5 / 118.0 | 122.2 / 117.8 | 75.3 / 75.8 |
| PING | 16,000 | Remote | 97.4 / 97.4 | 97.0 / 97.2 | 55.2 / 54.0 |
| PING | 16,000 | Local | 22.7 / 24.4 | 22.0 / 24.2 | 14.8 / 14.9 |
| GET 1 KiB | 4,000 | Remote | 132.6 / 142.6 | 132.6 / 142.3 | 84.6 / 85.8 |
| GET 1 KiB | 4,000 | Local | 83.8 / 72.4 | 83.7 / 72.2 | 45.5 / 43.6 |
| GET 8 KiB | 4,000 | Local | 84.5 / 82.4 | 84.4 / 82.3 | 53.4 / 52.2 |
| GET 8 KiB | 4,000 | Remote | 154.6 / 159.7 | 154.1 / 159.2 | 100.7 / 99.7 |

## First pair without a placement policy

**Four commands per connection improved scheduled GET p99 in all four uncached 16,000/s comparisons.** The reductions were 13.4–32.6%, including two comparisons without tracing. Serial dispatch p99 was 849–954 µs. With a window of four it fell to 21–23 µs. Round-trip p99 and SET p99 each increased in several comparisons. At 8,000/s serial won twice. At 4,000/s and with the 512 MiB cache, the winner changed between repeats. Keep the window optional.

On December 24, 2026 we ran [4f2d0eb](https://github.com/nphase/towerdb/commit/4f2d0eb1bddb58d91a200dac2c13bb793e8e092f) on a 16-vCPU N2 server and 8-vCPU N2 client in us-central1-a. The Ubuntu guests used Linux 7.0.0-1022-gcp. The server used SPDK 25.05 and two disposable Local SSDs on one virtual NVMe controller. A fresh private network carried the traffic. Physical distance was unknown.

The [20 runs](results/pipeline/hosts.jsonl) completed 14.4 million scheduled commands. All 2,160,000 durable SETs were accepted. Across all commands, 226 replies arrived after the scheduled minute ended. The longest drain took 1.56 ms. There were 63 reads close enough to a TTL deadline to admit either outcome under the [expiry rule](cycle.md). After each forced stop, reset and cold restart, the verifier checked 58,000 values or expected absences and their expiry state. All 1,160,000 checks passed.

### Deadlines and queueing

Every one of the 12,240,000 GETs took at least 250 µs from dispatch to verification. All 1,200 one-second windows failed. At 4,000/s only 49 of 816,000 GETs arrived behind another command. The 16 recorded runs had 8,566,300 GETs due on free connections. For **every one** of those GETs, the time outside the measured server interval alone reached 250 µs. Even the cached runs, which issued zero asynchronous GET reads, missed. Removing read time from each recorded GET still leaves the deadline out of reach.

The window column gives the allowed commands per connection. Queued GETs had at least one earlier unfinished command at scheduled arrival. Max ahead counts earlier commands at the most congested GET arrival.

| Trial | Rate/s | Window | Cache MiB | Trace | GET p99 µs | RTT p99 µs | SET p99 µs | Queued GETs | Max ahead |
|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| 1 | 4,000 | 1 | 0 | Yes | 1,095.7 | 1,093.6 | 1,396.7 | 3 | 1 |
| 2 | 4,000 | 4 | 0 | Yes | 1,110.0 | 1,108.0 | 1,423.4 | 2 | 1 |
| 3 | 8,000 | 4 | 0 | Yes | 1,114.1 | 1,112.1 | 1,601.5 | 7 | 2 |
| 4 | 8,000 | 1 | 0 | Yes | 1,077.2 | 1,073.2 | 1,632.3 | 19 | 2 |
| 5 | 16,000 | 1 | 0 | Yes | 1,925.1 | 1,267.7 | 2,437.1 | 137,099 | 5 |
| 6 | 16,000 | 4 | 0 | Yes | 1,298.4 | 1,292.3 | 2,433.0 | 72,047 | 5 |
| 7 | 16,000 | 4 | 0 | No | 1,718.3 | 1,695.7 | 3,235.8 | 93,043 | 10 |
| 8 | 16,000 | 1 | 0 | No | 1,984.5 | 1,282.0 | 2,482.2 | 153,671 | 5 |
| 9 | 16,000 | 1 | 512 | Yes | 910.3 | 905.2 | 1,179.6 | 737 | 2 |
| 10 | 16,000 | 4 | 512 | Yes | 894.0 | 886.8 | 1,155.1 | 367 | 5 |
| 11 | 16,000 | 4 | 512 | Yes | 912.4 | 907.3 | 1,169.4 | 493 | 5 |
| 12 | 16,000 | 1 | 512 | Yes | 899.1 | 894.0 | 1,157.1 | 428 | 10 |
| 13 | 16,000 | 1 | 0 | No | 1,900.5 | 1,267.7 | 2,420.7 | 131,965 | 6 |
| 14 | 16,000 | 4 | 0 | No | 1,314.8 | 1,310.7 | 2,437.1 | 75,905 | 6 |
| 15 | 16,000 | 4 | 0 | Yes | 1,343.5 | 1,337.3 | 2,494.5 | 82,042 | 5 |
| 16 | 16,000 | 1 | 0 | Yes | 1,839.1 | 1,230.8 | 2,400.3 | 116,394 | 5 |
| 17 | 8,000 | 1 | 0 | Yes | 1,077.2 | 1,075.2 | 1,615.9 | 7 | 3 |
| 18 | 8,000 | 4 | 0 | Yes | 1,087.5 | 1,083.4 | 1,620.0 | 11 | 2 |
| 19 | 4,000 | 4 | 0 | Yes | 1,062.9 | 1,062.9 | 1,364.0 | 2 | 1 |
| 20 | 4,000 | 1 | 0 | Yes | 1,081.3 | 1,079.3 | 1,394.7 | 42 | 41 |

| Trial | Free GETs | RTT ≥250 µs | Server only | Outside only | Both | Neither alone | Late excluding read | Late excluding server |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 203,997 | 203,997 | 0 | 193,276 | 10,721 | 0 | 203,997 | 203,997 |
| 2 | 203,998 | 203,998 | 0 | 192,215 | 11,783 | 0 | 203,998 | 203,998 |
| 3 | 407,993 | 407,993 | 0 | 388,360 | 19,633 | 0 | 407,993 | 407,993 |
| 4 | 407,981 | 407,981 | 0 | 385,253 | 22,728 | 0 | 407,981 | 407,981 |
| 5 | 678,901 | 678,901 | 0 | 600,557 | 78,344 | 0 | 678,901 | 678,901 |
| 6 | 743,953 | 743,953 | 0 | 654,450 | 89,503 | 0 | 743,953 | 743,953 |
| 9 | 815,263 | 815,263 | 0 | 815,258 | 5 | 0 | 815,263 | 815,263 |
| 10 | 815,633 | 815,633 | 0 | 815,632 | 1 | 0 | 815,633 | 815,633 |
| 11 | 815,507 | 815,507 | 0 | 815,505 | 2 | 0 | 815,507 | 815,507 |
| 12 | 815,572 | 815,572 | 0 | 815,569 | 3 | 0 | 815,572 | 815,572 |
| 15 | 733,958 | 733,958 | 0 | 641,372 | 92,586 | 0 | 733,958 | 733,958 |
| 16 | 699,606 | 699,606 | 0 | 624,123 | 75,483 | 0 | 699,606 | 699,606 |
| 17 | 407,993 | 407,993 | 0 | 388,938 | 19,055 | 0 | 407,993 | 407,993 |
| 18 | 407,989 | 407,989 | 0 | 387,932 | 20,057 | 0 | 407,989 | 407,989 |
| 19 | 203,998 | 203,998 | 0 | 193,775 | 10,223 | 0 | 203,998 | 203,998 |
| 20 | 203,958 | 203,958 | 0 | 193,129 | 10,829 | 0 | 203,958 | 203,958 |

Mean intervals for free GETs, weighted by the number of requests in each trial, are in microseconds.

| Cache MiB | Value KiB | Free GETs | Dispatch µs | Read µs | Handoff µs | Queue µs | Other server µs | Outside µs | Scheduled µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1 | 1,765,688 | 3.39 | 125.11 | 6.06 | 7.07 | 16.60 | 715.93 | 874.17 |
| 0 | 4 | 1,767,924 | 3.39 | 147.12 | 6.19 | 7.13 | 19.71 | 727.27 | 910.80 |
| 0 | 8 | 1,770,713 | 3.39 | 168.65 | 6.39 | 7.03 | 23.51 | 741.11 | 950.08 |
| 512 | 1 | 1,086,393 | 4.11 | 0.00 | 4.30 | 0.42 | 9.86 | 735.87 | 754.56 |
| 512 | 4 | 1,087,489 | 4.11 | 0.00 | 4.23 | 0.43 | 12.87 | 747.16 | 768.81 |
| 512 | 8 | 1,088,093 | 4.11 | 0.00 | 4.17 | 0.46 | 16.76 | 761.02 | 786.51 |

### One connection stalled for 208 ms

In trial 20, a GET on connection 6 was due 37.231250 seconds into the run. This connection was free. Dispatch took 617 ns, the round trip took 207.743 ms and the server took 146.346 µs including a 127.227 µs storage read.

The [recorded sequence](results/pipeline/hosts-stall.json) places **at least 206.805 ms after the server cleared its TLS output buffer** to the precision shown. On the client, 211.966326 ms passed between verification of the preceding reply and this one. On the server, 5.161381 ms passed between the preceding admission and [clearing the current reply](../src/server.cpp). The preceding admission had to happen before the preceding verification. The difference gives a lower bound of 206.804945 ms when the two clocks advance at the same rate. No clock offset is assumed. Clock drift and timestamp error affect the bound.

While this request was outstanding, all 19 other connections completed 786 entire exchanges. Of these, 372 ran on the same polling worker. A pause affecting the whole worker cannot have lasted that entire interval. The server timestamp records a local send, with no evidence of when TCP delivered the bytes. Each kernel counted one retransmission during the trial, including preload. The counters lack connection IDs and event times. They cannot establish packet loss on connection 6.

The queue reached 41 earlier commands at GET arrival. In this sequence 34 GETs and six SETs reached the [old 47.186 ms threshold](remote-ssd.md#what-caused-the-47-ms-tail). The other 39 commands had each waited at least that long for a prior reply before dispatch. This explains a new burst. The first delayed exchange in the original 47 ms p99 minute remains unknown.

### PING and fixed-size reads

The [controls](results/pipeline/hosts-controls.jsonl) ran after the mixed trials. The first and second values are the forward and reverse passes. Remote PING alone exceeded 250 µs at both rates. At 4,000/s the mean remote RTT increased by roughly 40 µs between PING and an 8 KiB GET. The client executable on the peer matched the mixed run byte for byte. The server-local client came from the SPDK-enabled build of the same source and had a different binary digest. Machine, build and network path changed together.

| Operation | Rate/s | Client | Scheduled p99 µs | RTT p99 µs | Mean RTT µs |
|---|---:|---|---:|---:|---:|
| PING | 4,000 | Local | 71.6 / 89.6 | 70.0 / 89.1 | 43.1 / 47.2 |
| PING | 4,000 | Remote | 798.7 / 799.7 | 789.5 / 798.7 | 717.4 / 713.4 |
| PING | 16,000 | Remote | 783.4 / 789.5 | 780.3 / 786.4 | 692.7 / 688.3 |
| PING | 16,000 | Local | 35.5 / 39.0 | 34.9 / 38.0 | 21.9 / 22.8 |
| GET 1 KiB | 4,000 | Remote | 825.3 / 829.4 | 825.3 / 827.4 | 733.8 / 737.6 |
| GET 1 KiB | 4,000 | Local | 100.7 / 102.7 | 99.8 / 102.5 | 60.5 / 58.1 |
| GET 8 KiB | 4,000 | Local | 119.2 / 117.1 | 118.9 / 116.7 | 72.1 / 72.3 |
| GET 8 KiB | 4,000 | Remote | 865.3 / 884.7 | 865.3 / 883.7 | 758.7 / 759.5 |

## Protocol

Run two halves in reverse order. Compare each adjacent pair within its own half. Each trial has a 58,000-key preload and a one-minute schedule over 20 persistent mutual TLS connections. Two polling workers run on client CPUs 0 and 1. Keys are 8, 64 or 256 bytes with 1, 4 or 8 KiB values. A subset of the writes sets a 100 ms expiry. Four server owners run on CPUs 2, 4, 6 and 8 with one SPDK queue pair each. The log is 512 MiB, the cleaning threshold is 93%, and both publication barriers are enabled. The test rotates commit metadata through 512 pages per owner.

| Rate per second | Cache MiB | Per-request recording | First window in half one |
|---:|---:|---|---|
| 4,000 | 0 | Yes | Serial |
| 8,000 | 0 | Yes | Four |
| 16,000 | 0 | Yes | Serial |
| 16,000 | 0 | No | Four |
| 16,000 | 512 | Yes | Serial |

Both settings report [arrival backlog](pipeline.md#counting-commands-ahead-at-arrival). The unrecorded pair omits per-request client output and server tracing. Each recorded command uses the same connection number and sequence on the two machines. Only compare durations computed within one kernel. Under pipelining some of the client's round trip can overlap earlier replies.

After the last reply, the runner kills the server, invokes the [controller reset procedure](remote-ssd.md#failed-recovery-on-direct-reattachment) and reopens the same region with an empty cache. It verifies all keys, values and expirations against an independently regenerated ledger. A process restart on a virtual controller cannot establish power-loss safety.

## Run on disposable hardware

Use the [PCIe fixture](remote-ssd.md) with a private link, control channel on TCP 6590, database on TCP 6502, and fresh test certificates and password. Build `towerd_scratch` with SPDK on the server and `latency_scratch` with OpenSSL on the client. Set `TOWER_PASSWORD` on both machines. On the server supply the verified serial in `TOWER_SCRATCH_SERIAL`, the controller address in `BDF` and an absolute executable reset hook in `REBIND`. The operator must verify the entire controller is disposable. The last reservation ends at page 71,436,288 exclusive. Keep the source in `/src` and run from each machine's build directory.

```sh
set -eu
# Server, once per fresh controller
mkdir "$OUT"
for trial in $(python3 -B /src/ci/pipe_pair.py order); do
    python3 -B /src/ci/pipe_pair.py server "$HOST" "$CERTS" "$OUT/$trial" \
        --scratch-pci "$BDF" --scratch-rebind "$REBIND"
done
```

```sh
# Client, once for the complete sequence
python3 -B /src/ci/pipe_pair.py client "$HOST" "$CERTS"
```

### Four-minute controls

For longer tests on an otherwise unused controller, add `--sustain` to all three `pipe_pair.py` invocations above. This schedule reserves `cache-1` through `cache-4` (slots 62–65). Those regions are disjoint from the twenty pipeline trials. Never run it on a device used for the earlier cache experiment. Each 240-second run schedules 3,840,000 commands at 16,000/s without individual traces. The bounded arrival history holds at most 4,194,304 commands. The order is serial, four, four, serial. Keep 128 MiB of cache on each of the four owners. Use a different output directory and pass `--sustain` to both collector and report.

### Reproducing the published results

```sh
dir=docs/results/pipeline
for name in hosts compact; do
    python3 -B ci/pipe_report.py --results "$dir/$name.jsonl"
    python3 -B ci/pipe_controls.py "$dir/$name-controls.jsonl"
done
python3 -B ci/pipe_report.py --sustain --results "$dir/sustain.jsonl"
python3 -B ci/pipe_overlap.py "$dir/compact.jsonl" "$dir/compact-overlap.jsonl"
python3 -B tests/pipe_replay.py
```

To reconstruct the queue analysis, supply a fresh output filename to `ci/pipe_overlap.py` and append `--collect "$OUT"` for the one-minute run directory. It checks the hashes of the recordings and compares publication counts with each owner's ledger.

## Joining two clocks

The [collector](../ci/pipe_report.py) pairs a verified client reply and the [server record](../ci/pipe_timing.py) by connection and sequence. It checks command type and owning shard against the independent workload, replays the per-connection send credit, and checks reply order, histograms, overlap, outstanding commands at each second boundary and the final drain. The only timestamps subtracted from each other come from the same host.

- **Scheduled time** runs from planned arrival through client verification. Dispatch ends when the client starts the exchange. Round trip covers the rest.
- **Server time** covers admission through sending the reply. It includes the read between submission and observed completion, the two inter-owner message waits, queueing before execution, and all other work in that interval.
- **Outside time** is round trip minus server time for the same command. It includes client work, both network directions, and server time before admission. A pipelined command can also wait for an earlier reply there. Keep negative observations so that measurement error remains visible.
- A **free GET** had no earlier unverified command on its connection when due. This is independent of when the client actually sent it. Classify free round trips reaching 250 µs by which interval alone reached 250 µs. When both intervals were shorter, their sum crossed the threshold.
- Subtracting a read or the full server interval from scheduled time holds every other observed interval fixed. This accounts for observed time. A faster path could also change subsequent queueing.

A stage summary stores total nanoseconds, the exact nearest-rank p99 in nanoseconds and the count at or above 250 µs. Client p99 uses the existing bounded histogram. The width breakdown uses the scheduled value size, including reads of expired records. Pool sums and counts to compute means. Percentiles are never added.

Keep each server directory with its client log and optional binary trace until collection finishes. The archive contains digests and aggregated measurements. Replay the recording on the analysis host as follows.

```sh
set -eu
for trial in $(python3 -B ci/pipe_pair.py order); do
    python3 -B ci/pipe_report.py --collect "$OUT/$trial"
done > "$OUT/comparison.jsonl"
python3 -B ci/pipe_report.py --results "$OUT/comparison.jsonl"
```

Replay the [long exchange](#one-connection-stalled-for-208-ms) from the archived excerpt or rebuild it from the original recordings. The extractor checks both digests before selecting the longest GET, its preceding command and all subsequent commands through the next free arrival. It also preserves the client timestamps for exchanges on other connections that started and finished during the long round trip.

```sh
python3 -B ci/pipe_stall.py docs/results/pipeline/hosts.jsonl docs/results/pipeline/hosts-stall.json
python3 -B ci/pipe_stall.py "$OUT/comparison.jsonl" "$OUT/excerpt.json" \
    --capture "$OUT/cycle-nativeinlinepipe-4000-1-0-0-58000-packed-2"
```

## Controls without mixed SSD traffic

After the last SSD check, [compare](../ci/pipe_ping.py) an identical client workload on the server machine and the other machine. The endpoint is the server's private IPv4 address in both cases. Use the same private certificates and password. The local client also needs the test client certificate and key. Build the ordinary `towerd` and `latency_scratch` targets on the server, and `latency_scratch` on the peer. The server uses a temporary file and a 16 MiB cache per owner. No PCIe controller is accessed during this comparison.

Run the following commands in their respective build directories, starting the server first.

```sh
# Server
python3 -B /src/ci/pipe_ping.py server "$HOST" "$CERTS" > "$OUT/controls.jsonl"
# Peer
python3 -B /src/ci/pipe_ping.py client "$HOST" "$CERTS"
# Analysis host
python3 -B ci/pipe_controls.py "$OUT/controls.jsonl"
```

Each trial uses 20 persistent connections and two polling workers for five seconds. PING skips key lookup and storage. GET uses 128 preloaded keys with a fixed value size. Each placement and workload runs twice, reversing order in the second half. These controls exercise authentication and TCP with different client CPUs and kernel paths. They cannot isolate the network link or establish performance on the mixed workload.
