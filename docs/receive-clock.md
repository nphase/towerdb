# From the Linux receive timestamp to GET completion

**Most of the 47 ms waits in these traces were already present before the GET could start.** Of 43,192 traced GETs reaching 47,185,920 ns, 43,138 waited at least that long for an earlier reply on their connection. Earlier GET reads and SET queueing each accounted for roughly 17% of cumulative prior wait. The interval between the request's software receive timestamp and the server poll return accounted for about 7–8%.

These are new Docker Desktop measurements at the lower edge of the [original virtual SSD p99 bucket](remote-ssd.md#what-caused-the-47-ms-tail). The old recording lacks these timestamps. Neither the absolute times nor the shares transfer to that incident. This experiment supports measuring both endpoints and the storage owner on separate hosts before changing the networking stack.

## Eight matched runs

The [driver](../ci/rx_trial.py) alternated 12-second runs centered around a [previously predicted guest slowdown](guest-period.md) with runs offset by 30 seconds. Each build ran twice in each position. RX records both ends of the exchange and the kernel timestamp. Plain uses ordinary server and client binaries. An independent busy observer on guest CPU 12 recorded its own progress in both builds.

Each run used a fresh 64 MiB SPDK RAM namespace behind NVMe/TCP on CPU 1 in an ARM64 Linux guest. Four native storage owners ran on CPUs 2, 4, 6 and 8. Two client workers shared CPUs 10 and 11 and drove 20 persistent mutual TLS connections, with one request outstanding per connection. The [workload](arrival-clocks.md#workload-and-controls) scheduled 16,000 commands/s with 85% GETs, 15% durable SETs, 100 ms expiry on selected writes, keys up to 256 bytes and values up to 8 KiB. Each owner used a 250 µs active poll setting, a 93% circular cleanup threshold, grouped writes, both storage barriers and no value cache.

| Run | Build | Phase | Spare gaps ms | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Backlog | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | RX | Center | 552.039 | 516.424 | 2.025 | 517.472 | 23,160 | 0 | 7,820 |
| 2 | Plain | Offset | 81.744 | 5.620 | 1.257 | 5.906 | 10,938 | 1 | 7,820 |
| 3 | Plain | Center | 756.385 | 785.383 | 2.724 | 785.383 | 27,371 | 0 | 7,820 |
| 4 | RX | Offset | 15.965 | 0.797 | 0.434 | 1.362 | 5,132 | 0 | 7,820 |
| 5 | Plain | Center | 707.790 | 569.377 | 3.207 | 570.425 | 37,118 | 1 | 7,820 |
| 6 | RX | Offset | 18.783 | 1.550 | 0.421 | 2.228 | 4,350 | 0 | 7,820 |
| 7 | RX | Center | 647.520 | 654.311 | 2.601 | 655.360 | 28,453 | 1 | 7,820 |
| 8 | Plain | Offset | 69.010 | 3.125 | 1.126 | 3.617 | 8,592 | 0 | 7,820 |

GET and SET p99 start at scheduled arrival. GET RTT starts at dispatch. Late GETs took at least 250 µs. Backlog counts unfinished commands at 12 seconds. Spare gaps sum pauses of at least 1 ms on the independent guest thread. The client completed all 1,536,000 commands, including 230,400 accepted writes. After killing the server with the RAM target still running, the checker reopened and verified all 7,820 key states per run against the client ledger. This covers process loss only.

Even the plain builds reached 569–785 ms GET p99 in the center runs. The independent observer recorded over half a second of gaps in every center run and under 82 ms in every offset run. A pause on this thread can coincide with slow work on other cores without establishing why either stopped. The controls cannot quantify the cost of instrumentation in isolation.

## Which side of the poll was late?

The [diagnostic server](../src/server.cpp) enables `SO_TIMESTAMPNS` for [Linux receive timestamps](https://docs.kernel.org/networking/timestamping.html) only in the separate `towerd_rx` build. Before its first TLS read per measured request, [the recorder](../tests/socket_trace.hpp) calls `recvmsg` with [MSG_PEEK](https://man7.org/linux/man-pages/man2/recv.2.html) and [TCP MSG_TRUNC](https://man7.org/linux/man-pages/man7/tcp.7.html). The probe leaves the bytes in the socket for OpenSSL and stores only times and counts. It compares the queued length with the change in the [TLS read BIO](https://docs.openssl.org/3.0/man3/SSL_get_rbio/) byte count.

The [analysis](../ci/rx_report.py) requires a readable event, one successful TLS read, a nonzero timestamp and a matching length below the peek buffer limit. It joins requests by connection and sequence, checks byte counts on both endpoints and verifies admission, owner and reply ordering. All 768,000 traced commands matched. Missing or partial samples retain their full client latency. They receive zero credit in the short-gap replay and the full possible interval from the first write attempt to poll return in the long-gap replay.

For each run we intersected the realtime-minus-monotonic offset ranges from every request. Each realtime sample was bracketed by monotonic reads. The test rejects disjoint ranges or a common range wider than 1 µs. It widens the converted receive time by another 1 µs on either side and intersects that interval with the client write start and server poll return. The calculation assumes stable clock offset between samples. It only applies to this shared kernel. A TCP software timestamp can precede delivery to a socket. It cannot identify NIC arrival, TCP readiness or the instant a thread could have run.

| Run | Matched requests | Probe p99 µs | Gap p99 µs | Max gap ms | Gaps ≥250 µs | Before poll | In poll | No spare overlap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 192,000 | 4.58 | 165.89 | 70.242 | 1,144 | 847 | 284 | 582 |
| 4 | 192,000 | 4.80 | 75.52 | 5.439 | 394 | 181 | 205 | 298 |
| 6 | 192,000 | 4.29 | 53.76 | 5.715 | 310 | 181 | 127 | 210 |
| 7 | 192,000 | 4.75 | 200.45 | 45.089 | 1,358 | 1,018 | 313 | 736 |

The gap runs from the latest plausible receive time to poll return. Probe p99 includes the peek and clock sampling up to TLS read entry. Gap counts are for GETs. Before poll and In poll each require at least 250 µs in that portion alone. They may overlap, and a gap spanning the two portions may satisfy neither condition. No spare overlap counts gaps of at least 250 µs with no intersection with a recorded observer gap of at least 250 µs.

Of 3,206 GETs with a gap of at least 250 µs, **2,227 spent at least 250 µs before the poll began**. Another way to count is to deduplicate the calls that returned several ready sockets. The 929 GETs spending at least 250 µs inside the poll after the receive timestamp shared 509 poll calls. Of those, 178 used a zero timeout. For 78 of the 331 calls that allowed sleep, thread CPU for the entire enclosing poll phase was at most one fifth of the elapsed call time. This bounds time on CPU. It cannot separate sleeping from preemption or a pause of the guest.

## Where each GET first crossed its deadline

| Run | Threshold | Prior | Dispatch | To stamp | Before poll | In poll | Unknown | Service | Probe | TLS and parse | Owner | Reply |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 250 µs | 20,675 | 152 | 15 | 191 | 187 | 5 | 32 | 23 | 46 | 1,112 | 722 |
| 1 | 47.186 ms | 18,754 | 1 | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 6 | 7 |
| 4 | 250 µs | 1,112 | 251 | 34 | 204 | 264 | 4 | 64 | 23 | 84 | 1,847 | 1,245 |
| 4 | 47.186 ms | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 6 | 250 µs | 1,738 | 137 | 16 | 167 | 152 | 2 | 25 | 11 | 44 | 1,289 | 769 |
| 6 | 47.186 ms | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 7 | 250 µs | 26,006 | 132 | 15 | 193 | 133 | 3 | 24 | 11 | 39 | 1,115 | 782 |
| 7 | 47.186 ms | 24,384 | 2 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 24 | 9 |

- **Prior** means an earlier reply was still outstanding at the threshold. Dispatch continues from connection availability through entry into the first client write.
- **To stamp** ends at the earliest possible receive time. A deadline inside the clock uncertainty interval is unknown. Before poll and In poll begin only after the latest possible receive time.
- **Service** spans poll return to probe entry. Probe ends at TLS read entry. TLS and parse ends at server admission.
- **Owner** spans admission to result readiness and includes forwarding, queueing and I/O. Reply spans result readiness to verification on the client. Every late GET belongs to one column per threshold.

## What earlier requests were doing

| Run | GETs ≥47.186 ms | Prior wait s | Of elapsed | Spare overlap | Behind GET | Behind SET | RX gap | GET read | SET queue | Cleanup share of SET queue |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 18,770 | 6,283.329 | 99.73% | 41.99% | 63.02% | 36.98% | 7.79% | 16.69% | 17.27% | 56.48% to 56.76% |
| 7 | 24,422 | 9,423.063 | 99.75% | 40.03% | 65.32% | 34.68% | 6.92% | 17.64% | 17.07% | 52.52% to 52.88% |

For each GET reaching the 47.186 ms threshold, we counted the full time from its scheduled arrival to the end of any previous reply still in flight. We intersected this wait with the **disjoint** stages of each earlier exchange on that connection. Every blocked nanosecond is charged exactly once per waiting GET. Several later GETs can wait for the same earlier operation, so the accumulated time can exceed wall time by a large factor. The [underlying sums](results/docker-rx-clock.jsonl) reconcile exactly with the independent prior-wait total.

Of elapsed gives prior wait as a share of total GET latency in this group. Behind GET and Behind SET divide prior wait by command type. RX gap, GET read and SET queue show individual contributions to the same prior wait. GET read runs from read submission through completion as observed by the owner, including any delays in polling. Spare overlap counts time concurrent with independent observer gaps and can overlap any stage.

**The final column uses only the SET queue contribution as its denominator.** The [owner clock](queue-clock.md#counting-the-wait) reports total time by state within each queued SET. More GETs can become due during a SET but none on the same connection can advance. Placing all cleanup time at the beginning of the measured queue gives the smallest charge to later GETs. Placing it at the end gives the largest. The [tests](../tests/rx_clock.py) compare both bounds with exhaustive placements. These state samples can include periods in which the owner was off CPU.

## Replaying shorter requests

Each column after Observed shows scheduled GET p99 in milliseconds after removing just the named duration. The [replay](../ci/queue_clock.py) holds arrivals fixed. It starts each exchange at the later of its scheduled time and the previous simulated completion on its connection, then adds the remaining measured work. It preserves GET and SET ordering. The zero-removal replay matches recorded latency totals, exact deadline counts and histogram p99. Changes in grouping, contention or the ordering of work across connections cannot be predicted this way.

| Run | Observed | Short gap | Long gap | Admission | Owner | Reply | Admission and owner |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 516.424 | 459.801 | 458.752 | 438.829 | 33.194 | 327.156 | 8.602 |
| 4 | 0.797 | 0.628 | 0.626 | 0.570 | 0.301 | 0.556 | 0.176 |
| 6 | 1.550 | 1.096 | 1.083 | 0.970 | 0.238 | 0.861 | 0.140 |
| 7 | 654.311 | 574.620 | 573.571 | 549.454 | 85.197 | 408.420 | 38.928 |

Short gap removes the time from the latest plausible receive timestamp through poll return. Long gap starts at the earliest plausible timestamp. Admission removes all time from client dispatch to acceptance by the server. Owner and Reply use the intervals above. In both center runs even removing everything from dispatch through result readiness leaves p99 above 8 ms.

| Run | Inbound | GET queue | GET read | SET queue | Publication | GET read and SET queue | Cleanup in SET queue |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 404.750 | 438.829 | 372.769 | 380.633 | 438.305 | 226.755 | 439.878 |
| 4 | 0.603 | 0.744 | 0.500 | 0.720 | 0.743 | 0.455 | 0.755 |
| 6 | 1.081 | 1.100 | 0.597 | 0.912 | 1.081 | 0.416 | 1.176 |
| 7 | 525.861 | 566.231 | 442.499 | 475.005 | 557.842 | 306.184 | 552.600 |

Inbound covers admission to the key owner's dequeue. GET and SET queue run from dequeue to issue. GET read covers only the storage read interval. Publication removes the SET interval from data submission through result readiness. The last column removes only the measured cleanup component of SET queueing. None of these individual removals brings all runs under 250 µs.

## Longest receive gap in each run

| Run | Slot | Socket owner | Key owner | Prior to dispatch ms | To stamp ms | Before poll ms | In poll ms | To admission ms | Owner ms | Reply ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 128,023 | 2 | 0 | 398.006 | 1.055 | 70.235 | 0.007 | 0.794 | 5.560 | 0.089 |
| 4 | 104,763 | 2 | 0 | 0.276 | 0.008 | 0.000 | 5.439 | 0.153 | 0.070 | 0.185 |
| 6 | 29,942 | 1 | 1 | 0.174 | 0.041 | 5.712 | 0.003 | 0.006 | 0.129 | 0.022 |
| 7 | 127,688 | 3 | 0 | 353.597 | 0.020 | 45.077 | 0.012 | 0.106 | 0.043 | 1.252 |

Slot is the zero-based request number. Prior to dispatch includes previous replies and client work. To stamp uses the latest plausible timestamp. The remaining columns split the measured gap at poll entry and follow the request through server admission, owner readiness and client verification. The two largest gaps began on GETs already more than 350 ms behind schedule. They enlarged an existing backlog.

## Reproduce

Validate the archived evidence and regenerate the tables with the following commands.

```sh
python3 -B ci/rx_report.py
python3 -B tests/rx_clock.py
```

For a fresh run use the [allocator image](allocator.md#reproduce) with at least 13 guest CPUs and room for the raw traces. The [Linux socket test](../tests/rx_socket.cpp) first checks an empty socket, 64-byte messages and 8,500-byte messages, including a normal read and exact byte comparison after each probe. The output directory keeps per-request data locally. The archive contains the aggregate checks, raw file hashes and the longest gap in each traced run.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/rx_clock.sh
```
