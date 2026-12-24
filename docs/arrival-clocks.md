# Where GETs missed the deadline before admission

**Keep the polling setting unchanged.** On this Linux guest, extending active socket polling from 250 µs to 10 ms after an event almost eliminated GETs reaching a poll that allowed sleep. Away from the predicted minute slowdown, round-trip p99 improved in all four comparisons. Scheduled GET p99 got worse in all four. Server CPU use rose in every pair.

The [original cloud SSD recording](remote-ssd.md#what-caused-the-47-ms-tail) showed how a delayed reply held up later reads. Those hosts lacked the clocks used here. These results explain a local tradeoff. The trigger for each of the seven original bursts remains unknown.

## Workload and controls

The [SET wait analysis](queue-clock.md#which-stage-crossed-250-µs-after-replay) found 18,809 first deadline crossings between dispatch and admission after removing long gaps and SET queue waits. To split that interval, the [test binaries](../CMakeLists.txt) collect socket events alongside the same owner clocks in a new series. No new polling option or production recorder is required.

- Native Linux ARM64 on Docker Desktop with only loopback networking. A fresh 64 MiB SPDK NVMe/TCP RAM target on guest CPU 1, storage owners on 2, 4, 6 and 8, client workers restricted to 10 and 11, and an independent busy observer on 12. Client and server latency timestamps share the guest monotonic clock.
- Native mutual TLS with AUTH, 20 persistent connections and one command in flight per connection. Each 12-second schedule offers 16,000 commands/s, 85% GET and 15% SET. Keys and values use 8 B/1 KiB, 64 B/4 KiB and 256 B/8 KiB pairs. Among the 7,820 keys, writes change values and every sixteenth round of writes carries a 100 ms expiry.
- No page cache. Durable groups of up to eight, both flushes, asynchronous expiry and four-extent cleanup at 93% occupancy. Adaptive wake and listener rotation stay on. The [driver](../ci/arrival_trial.py) varies only the existing `--poll-us` within each build and phase. A positive timeout permits waiting. A zero timeout also occurs when an owner has outstanding work, even after its spin window closes.
- A center run spans a [predicted minute event](guest-period.md#two-timing-predictions). An offset run starts 30 seconds later relative to that event. Compare runs 1 and 3, 5 and 7, 2 and 4, 6 and 8. Repeat the pairs eight runs later on the ordinary binaries with the setting order reversed. Compare like phases within a build. Individual pauses varied considerably in size.

### Pilot

[Two timed runs](results/docker-arrival-clocks-pilot.jsonl) checked the socket clocks at 250 µs before varying the setting. The CPU meter was added for the main series.

| Run | Build | Phase | Spin µs | CPU cores | Spare gaps ms | GET p99 ms | RTT p99 µs | SET p99 ms | Late GETs |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | timed | center | 250 | — | 164.5 | 105.382 | 811.0 | 105.644 | 11,895 |
| 2 | timed | offset | 250 | — | 1.0 | 0.685 | 497.7 | 0.833 | 5,265 |

### Main series

[All 16 runs](results/docker-arrival-clocks.jsonl) measured GET and SET p99 from scheduled arrival to verified reply. RTT starts at GET dispatch. A late GET takes at least 250 µs. Spare gaps sum intervals of at least 1 ms between readings on the independent CPU during the schedule. CPU cores are server process user plus system time divided by wall time around the client invocation and observer. This includes preload and reporting, excludes server startup and recovery, and omits the client and target CPU costs.

| Run | Build | Phase | Spin µs | CPU cores | Spare gaps ms | GET p99 ms | RTT p99 µs | SET p99 ms | Late GETs |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | timed | center | 250 | 3.65 | 149.1 | 109.183 | 717.8 | 109.969 | 10,656 |
| 2 | timed | offset | 10,000 | 3.79 | 7.4 | 0.679 | 398.3 | 0.829 | 5,118 |
| 3 | timed | center | 10,000 | 3.81 | 82.0 | 25.526 | 655.4 | 26.411 | 9,197 |
| 4 | timed | offset | 250 | 3.68 | 0.0 | 0.613 | 493.1 | 0.771 | 4,645 |
| 5 | timed | center | 10,000 | 3.82 | 78.3 | 33.161 | 681.0 | 34.341 | 9,253 |
| 6 | timed | offset | 250 | 3.66 | 0.0 | 0.612 | 502.3 | 0.778 | 4,695 |
| 7 | timed | center | 250 | 3.66 | 64.0 | 31.752 | 688.1 | 32.342 | 9,032 |
| 8 | timed | offset | 10,000 | 3.82 | 0.0 | 0.624 | 410.6 | 0.809 | 4,765 |
| 9 | plain | center | 10,000 | 3.88 | 72.0 | 11.977 | 686.1 | 11.829 | 9,627 |
| 10 | plain | offset | 250 | 3.75 | 2.3 | 0.608 | 487.4 | 0.760 | 4,566 |
| 11 | plain | center | 250 | 3.73 | 103.6 | 79.692 | 752.6 | 80.347 | 10,187 |
| 12 | plain | offset | 10,000 | 3.89 | 3.3 | 0.679 | 453.6 | 0.820 | 5,171 |
| 13 | plain | center | 250 | 3.72 | 25.7 | 1.298 | 644.1 | 1.956 | 8,058 |
| 14 | plain | offset | 10,000 | 3.88 | 9.5 | 0.659 | 394.8 | 0.813 | 5,098 |
| 15 | plain | center | 10,000 | 3.89 | 92.9 | 17.302 | 629.8 | 17.564 | 8,874 |
| 16 | plain | offset | 250 | 3.75 | 0.0 | 0.624 | 501.8 | 0.779 | 4,767 |

## Why faster round trips were insufficient

For offset runs only, each setting received 652,800 GETs. At 10 ms, 11,971 round trips took at least 250 µs, down from 15,829. But 7,890 GETs were already late at dispatch, up from 3,500. Total late GETs rose from 18,673 to 20,152. On the ordinary binaries dispatch p99 moved from 104–106 µs to 322–330 µs.

The dispatch and RTT counts include **Both**. Add those counts, subtract Both once and add **Sum only** to recover total late GETs. The last column independently counts late GETs that spent any time behind an earlier reply. The marginal percentiles cannot be added.

| Run | Spin µs | Dispatch p99 µs | Late by dispatch | Late RTT | Both | Sum only | Waited for reply |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 | 10,000 | 357.9 | 2,154 | 2,841 | 389 | 512 | 230 |
| 4 | 250 | 102.7 | 872 | 3,953 | 445 | 265 | 5 |
| 6 | 250 | 93.8 | 845 | 3,988 | 393 | 255 | 11 |
| 8 | 10,000 | 272.4 | 1,728 | 2,915 | 339 | 461 | 26 |
| 10 | 250 | 104.2 | 872 | 3,882 | 446 | 258 | 19 |
| 12 | 10,000 | 322.0 | 1,967 | 3,232 | 435 | 407 | 308 |
| 14 | 10,000 | 330.2 | 2,041 | 2,983 | 444 | 518 | 145 |
| 16 | 250 | 105.7 | 911 | 4,006 | 426 | 276 | 87 |

### When the client could already send

The two timed offset runs with 250 µs polling had 1,705 GETs first reach the budget after their connection was free but before dispatch. At 10 ms there were 3,634. For 1,579 and 3,447 respectively, at least 80% of this interval coincided with long gaps between progress marks on that GET's client worker.

**Earlier reply** means the GET waited at least 250 µs for the previous reply. **Free to send** counts all other GETs already late by dispatch. For the latter, intersect each interval from the later of due time and prior reply until dispatch with that worker's recorded gaps of at least 250 µs. **Worker gap** counts intervals with at least 80% coverage. **Also spare** requires the same coverage by the intersection with independent CPU gaps. Milliseconds sum the corresponding intervals over all free-to-send cases. Several GETs can overlap a gap.

| Run | Earlier reply | Free to send | Worker gap | Also spare | Free ms | Worker ms | Shared ms |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5,340 | 1,003 | 898 | 261 | 509.85 | 435.10 | 199.73 |
| 2 | 224 | 1,930 | 1,803 | 655 | 1003.43 | 853.06 | 417.79 |
| 3 | 3,027 | 2,049 | 1,895 | 665 | 1089.90 | 1024.50 | 531.31 |
| 4 | 4 | 868 | 799 | 157 | 360.52 | 336.22 | 102.81 |
| 5 | 3,909 | 1,827 | 1,727 | 547 | 882.74 | 834.56 | 356.04 |
| 6 | 8 | 837 | 780 | 155 | 344.71 | 323.28 | 97.90 |
| 7 | 3,530 | 1,000 | 891 | 230 | 464.52 | 412.64 | 171.07 |
| 8 | 24 | 1,704 | 1,644 | 551 | 793.13 | 724.68 | 325.46 |

The independent thread shared some of these gaps. It never uses a database socket. A gap can contain unobserved work and scheduling delays. These observations cannot establish that the additional server CPU directly delayed the client. A separate client host is the next control.

## Splitting admission

The [decoder](../ci/arrival_clocks.py) checks every worker record, lane, sequence, command, byte count and ordered TLS interval against the request records. All 1,305,600 timed GETs observed socket readability and used a single server TLS read. In 1,101,251 cases the server observed readability before the client write returned. Charge this overlap once.

- **setup** ends at the first client TLS write. **write** ends when that transfer returns or the receiving poll returns, whichever comes first.
- From there, **earlier** ends at the preceding poll start, **previous** is that poll, **between** ends at the start of the poll leading to the first read attempt, and **poll** ends at its return. Clip each boundary to the write endpoint. Poll calls can repeat inside a single owner turn. These wall-clock brackets include possible scheduling delays.
- **service** ends at entry to the TLS receive call. **tls** ends when the server has read the request. **buffer** lasts until the final parse starts. **parse** covers the successful RESP parse. **route** covers consuming the frame and classifying the command through admission on the socket owner. The storage owner can be different.

### First crossing of 250 µs

Classify a late GET once at the stage where cumulative time first reached 250 µs. A crossing does not by itself show that the stage spent 250 µs. Each setting has four timed trials of 163,200 GETs. The rows use three different estimates of elapsed time.

- **observed** uses measured scheduled latency, including earlier replies.
- **coarse** repeats the [most generous replay](queue-clock.md#how-much-depends-on-the-pause-definition). Remove every gap of at least 250 µs between consecutive request milestones across all connections. Remove the remaining owner wait before SET issue. Replay each connection independently with the original due times and request order.
- **refined** adds observations from both endpoints, including those of SETs. Split each gap at the new timestamps and only remove the parts still at least 250 µs long. Neither replay recomputes server behavior, ordering across connections, or TTL decisions.

| Spin µs | Replay | setup | write | earlier | previous | between | poll | service | tls | buffer | parse | route |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 250 | observed | 19 | 441 | 0 | 975 | 1,326 | 4,608 | 345 | 213 | 11 | 21 | 11 |
| 250 | coarse | 17 | 398 | 0 | 970 | 1,528 | 4,780 | 399 | 259 | 15 | 27 | 15 |
| 250 | refined | 23 | 455 | 0 | 976 | 1,519 | 4,709 | 414 | 272 | 18 | 26 | 15 |
| 10,000 | observed | 23 | 347 | 0 | 904 | 1,498 | 1,748 | 213 | 252 | 6 | 17 | 19 |
| 10,000 | coarse | 15 | 299 | 0 | 889 | 1,667 | 1,782 | 291 | 324 | 10 | 25 | 28 |
| 10,000 | refined | 13 | 308 | 0 | 893 | 1,675 | 1,791 | 287 | 329 | 10 | 24 | 29 |

With the original measured clocks, 4,608 GETs crossed during the observing poll with the shorter spin and 1,748 with the longer spin. Across both settings, 38 first crossed while parsing. Polling, TLS and parsing describe where wall time passed. A long call can include time the process was unable to run.

### Comparison with the earlier accounting

For the coarse replay, **Before** counts GETs already late at dispatch. **During** sums first crossings in the eleven admission stages. **After** counts the rest of the late GETs. The first count after the run number covers all GETs reaching a poll allowed to wait, regardless of latency. The two columns after **In poll** split only those crossing inside that poll.

| Run | GETs allowed to wait | Before | During | After | In poll | Poll with wait | Zero timeout | TLS receive | Parse |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,320 | 2,026 | 2,241 | 3,768 | 1,181 | 729 | 452 | 97 | 9 |
| 2 | 2 | 1,106 | 1,219 | 2,234 | 459 | 0 | 459 | 80 | 5 |
| 3 | 3 | 1,842 | 1,485 | 4,118 | 442 | 0 | 442 | 95 | 7 |
| 4 | 2,284 | 713 | 2,015 | 1,874 | 1,212 | 772 | 440 | 39 | 6 |
| 5 | 3 | 2,085 | 1,462 | 3,995 | 431 | 0 | 431 | 93 | 9 |
| 6 | 2,155 | 741 | 1,973 | 1,945 | 1,147 | 723 | 424 | 63 | 4 |
| 7 | 2,563 | 2,090 | 2,179 | 3,532 | 1,240 | 766 | 474 | 60 | 8 |
| 8 | 2 | 979 | 1,164 | 2,240 | 450 | 0 | 450 | 56 | 4 |

The extra clocks found 3,615 distinct timestamps inside the original gaps, summed by run. Removing less time left 49,291 late GETs instead of 49,026. Neither replay left a GET at or above the 47.186 ms threshold. The raw traces had 6,261 such GETs, of which 6,075 were already that late waiting for an earlier reply. No replay met the scheduled 250 µs goal.

| Run | Original gaps ms | Split gaps ms | Earlier late GETs | Revised late GETs | Revised p99 ms | During admission | In poll | Wait allowed |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 211.24 | 191.10 | 8,035 | 8,101 | 0.977 | 2,240 | 1,148 | 698 |
| 2 | 105.32 | 101.44 | 4,559 | 4,588 | 0.561 | 1,226 | 465 | 0 |
| 3 | 181.02 | 176.54 | 7,445 | 7,462 | 0.790 | 1,501 | 446 | 0 |
| 4 | 23.39 | 9.28 | 4,602 | 4,625 | 0.603 | 2,031 | 1,201 | 764 |
| 5 | 181.93 | 177.05 | 7,542 | 7,575 | 0.847 | 1,458 | 430 | 0 |
| 6 | 15.74 | 7.50 | 4,659 | 4,677 | 0.604 | 1,980 | 1,135 | 709 |
| 7 | 114.19 | 99.45 | 7,801 | 7,868 | 0.959 | 2,176 | 1,225 | 746 |
| 8 | 79.72 | 76.71 | 4,383 | 4,395 | 0.549 | 1,174 | 450 | 0 |

## What the poll timeout tells us

The 10 ms setting reduced GETs whose first receive followed a poll allowed to wait from 9,322 to ten. In the refined replay, first crossings there fell from 2,917 to zero. Crossings during zero-timeout polls were almost identical at 1,792 and 1,791.

Count a poll shared by several GETs once per socket owner. Only calls followed by a GET receive are included. Match each call of at least 250 µs to its enclosing poll phase on that owner. The phase log omits phases beginning before the first admission. **Low CPU** requires the [enclosing thread CPU interval](../src/owner_watch.hpp) to use at most one fifth of the call duration. That interval can span several polls and earlier work. A larger value cannot establish that a thread ran continuously. **Spare gap** requires at least 250 µs of continuous overlap with gaps on the observer CPU.

| Spin µs | Timeout | Calls | GETs | ≥250 µs | Matched | Low CPU | Spare gap | Minute | Short | Other | Longest ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 250 | zero | 638,763 | 643,478 | 1,947 | 1,947 | 0 | 853 | 176 | 0 | 1,771 | 14.723 |
| 250 | wait | 4,839 | 9,322 | 2,718 | 2,713 | 126 | 613 | 237 | 5 | 2,476 | 20.943 |
| 10,000 | zero | 646,214 | 652,790 | 1,859 | 1,859 | 0 | 975 | 191 | 0 | 1,668 | 17.301 |
| 10,000 | wait | 9 | 10 | 9 | 1 | 1 | 1 | 1 | 1 | 7 | 23.716 |

Of the 3,806 long zero-timeout calls, 1,828 overlapped an independent gap by at least 250 µs. None cleared the conservative low-CPU test. Spinning does not bound wall time on a virtual CPU. The next table counts GETs whose first crossing fell inside the observing poll after refinement. **Full budget** means even the unshared, retained part of that poll took at least 250 µs. CPU and spare flags refer to the original call.

| Spin µs | Timeout | In poll | Full budget | Low CPU | Spare gap | Minute | Short | Other |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 250 | zero | 1,792 | 1,420 | 0 | 777 | 181 | 0 | 1,611 |
| 250 | wait | 2,917 | 2,046 | 110 | 682 | 223 | 9 | 2,685 |
| 10,000 | zero | 1,791 | 1,397 | 0 | 909 | 185 | 0 | 1,606 |
| 10,000 | wait | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

### A prediction that drifted

**Minute**, **Short** and **Other** classify the original poll start against the previously fixed [guest timing windows](../ci/guest_period.py), giving the minute precedence. Across all 16 schedules the short window captured only **7 of 4,622** observer gap starts outside the minute window. The earlier alignment no longer applied.

The pilots placed the median gap about 9.54 ms later within the 64/3 ms cycle. Shifting that window by 9.54 ms covered 4,560 of the same 4,622 starts. This exploratory adjustment followed inspection of the data. It was never used to delete time or select trials. Guest CPU throttling counters stayed unchanged.

The [Linux receive clock comparison](receive-clock.md) places the kernel software timestamp inside the earlier dispatch-to-admission interval. In four new timed runs, 2,227 GETs spent at least 250 µs between the timestamp and entry into the poll that returned their socket. Neither timestamp establishes exactly when the socket became readable.

## Recovery and reproduction

Every trial completed 192,000 commands, including 28,800 durable SETs, with no refusals. The harness killed the server with the target still running, waited for the short expiries and reopened on the ordinary native server without initializing it. It checked every expected value and absence. All 125,120 checks in the main series and 15,640 pilot checks passed. This exercises process loss with power maintained. See [virtual SSD recovery](remote-ssd.md#recovery-coverage) for the separate guarded controller reset procedure. Physical power loss remains untested.

Recheck the retained results from the repository root.

```sh
python3 -B tests/arrival_clock_results.py
python3 -B ci/arrival_clocks.py --results docs/results/docker-arrival-clocks-pilot.jsonl --pilot
python3 -B ci/arrival_clocks.py --results docs/results/docker-arrival-clocks.jsonl
```

For new recordings use the [allocator image](allocator.md#reproduce) with guest CPUs 1 through 12 available. Keep networking disabled and omit host device mounts. The [runner](../ci/arrival_clocks.sh) creates a private directory. Append `--pilot` for the two initial controls. The timing references belong to this guest session.

```sh
out=$(mktemp -d)
docker run --rm --init --network none --shm-size=1g \
  -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash /src/ci/arrival_clocks.sh
```

Retain raw logs privately. Replace `--results FILE` with `--collect TRIAL_DIRECTORY` to repeat the joins and compare with the retained hashes.
