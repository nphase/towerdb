# TCP segment size and uncached GET latency

In the [previous three-host test](isolated-hosts.md), the 1 KiB class passed the 250 µs GET deadline in all eight runs. The 8 KiB class missed it in all eight. Test whether changing the client socket's maximum segment size helps at the same offered load. The key widths change with value widths, so compare the same record class between paired trials.

## Results

**Keep the existing TCP defaults.** The larger maximum segment size (MSS) reduced deadline misses in every pair. The total fell from 38,263 to 26,849 across 1,632,000 GETs per setting, a 29.8% reduction in these samples. GET p99 improved in three pairs. The two comparisons without probes disagreed on p99. **All eight minutes missed 250 µs**, as did 479 of 480 individual seconds. Keep testing the uncached read path before changing the networking stack.

A separate client sent 8,000 commands/s over 20 persistent mutual TLS connections. Four owners served a mixed 58,000-key population with an independent SPDK NVMe/TCP target in RAM. Each minute included 408,000 GETs and 72,000 durable SETs, including 4,500 with a 100 ms expiry. All SETs succeeded. The workload used both flushes. The data below come from a new group of three VMs. Compare settings **within this group**. Host placement and the storage network differ from the earlier experiment.

| Trial | MSS | Traced | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Passing seconds | Worst second µs |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | 1,408 | yes | 294.4 | 292.9 | 1,220.6 | 8,964 | 0 | 314.9 |
| 2 | 8,844 | yes | 280.6 | 279.6 | 1,045.5 | 7,107 | 0 | 317.4 |
| 3 | 8,844 | no | 285.2 | 284.2 | 1,189.9 | 7,693 | 0 | 412.2 |
| 4 | 1,408 | no | 283.6 | 283.6 | 1,136.6 | 8,316 | 0 | 309.2 |
| 5 | 1,408 | no | 304.1 | 303.1 | 1,325.1 | 14,581 | 0 | 358.9 |
| 6 | 8,844 | no | 274.9 | 274.4 | 1,028.1 | 6,328 | 0 | 296.4 |
| 7 | 8,844 | yes | 267.3 | 266.2 | 986.1 | 5,721 | 0 | 292.4 |
| 8 | 1,408 | yes | 270.8 | 270.3 | 1,103.9 | 6,402 | 1 | 291.3 |

GET and SET include the wait from scheduled arrival to dispatch, then the round trip through reply verification. RTT covers only the GET round trip. These p99 values use histogram upper edges. A minute allows 4,080 GETs taking 250 µs or more, a second allows 68.

### Record widths

| Trial | 1 KiB µs | Late | 4 KiB µs | Late | 8 KiB µs | Late | Received segments | Sent segments | Client socket retransmits |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 282.42 | 2,544 | 293.26 | 2,824 | 305.39 | 3,596 | 480,255 | 673,911 | 0 |
| 2 | 271.21 | 2,026 | 278.61 | 2,232 | 291.69 | 2,849 | 480,000 | 480,000 | 0 |
| 3 | 274.08 | 2,228 | 282.31 | 2,478 | 296.00 | 2,987 | 480,000 | 480,000 | 0 |
| 4 | 271.44 | 2,067 | 281.61 | 2,596 | 295.19 | 3,653 | 480,251 | 673,911 | 0 |
| 5 | 289.91 | 3,356 | 300.09 | 4,567 | 317.24 | 6,658 | 480,428 | 673,911 | 0 |
| 6 | 265.69 | 1,868 | 273.06 | 2,044 | 287.26 | 2,416 | 480,000 | 480,000 | 0 |
| 7 | 258.98 | 1,566 | 264.10 | 1,754 | 277.56 | 2,401 | 480,000 | 480,000 | 0 |
| 8 | 260.39 | 1,623 | 269.38 | 2,038 | 282.74 | 2,741 | 480,239 | 673,911 | 0 |

These are exact scheduled p99 ranks by value size. The respective keys are 8, 64 and 256 bytes. The largest record class had fewer late GETs in every large-MSS trial than its matched control. The 1 KiB class also missed 250 µs in every minute, unlike the previous group.

Linux reported 1,408 or 8,844 bytes for both send MSS and advertised MSS on every timed client socket at both samples. The client sent 193,911 fewer data segments per minute with the larger MSS. Received counts can include coalescing. These socket counters cannot establish physical packet counts. The retransmit column covers only outgoing data on the 20 client sockets. Server-wide counters include other traffic and cannot attribute a specific delay to a lost reply.

## How much faster do reads need to be?

In the four traces, 71 of 28,194 late GETs waited for a previous reply. **27,697 GET round trips alone reached 250 µs**. In 22,444 of them (81.0%), the server interval and the rest of the round trip were each under 250 µs.

| Trial | KiB | Free GETs | Late | Scheduled µs | Server µs | Outside µs | Read µs | Without read µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 135,725 | 2,540 | 282.3 | 209.4 | 106.2 | 196.7 | 128.5 |
| 1 | 4 | 135,975 | 2,823 | 293.2 | 212.3 | 113.9 | 196.9 | 138.7 |
| 1 | 8 | 136,292 | 3,593 | 305.3 | 217.5 | 123.2 | 199.8 | 150.7 |
| 2 | 1 | 135,713 | 2,010 | 270.8 | 200.0 | 104.5 | 186.8 | 125.4 |
| 2 | 4 | 135,964 | 2,221 | 278.2 | 201.7 | 109.5 | 187.0 | 132.6 |
| 2 | 8 | 136,287 | 2,841 | 291.5 | 209.4 | 117.6 | 192.1 | 143.7 |
| 7 | 1 | 135,720 | 1,557 | 258.6 | 186.6 | 102.3 | 164.7 | 122.8 |
| 7 | 4 | 135,967 | 1,745 | 263.7 | 187.3 | 106.6 | 159.1 | 129.4 |
| 7 | 8 | 136,286 | 2,393 | 277.4 | 194.7 | 114.2 | 163.6 | 140.1 |
| 8 | 1 | 135,729 | 1,623 | 260.4 | 190.2 | 101.3 | 172.0 | 123.0 |
| 8 | 4 | 135,975 | 2,037 | 269.4 | 193.2 | 110.1 | 173.0 | 133.7 |
| 8 | 8 | 136,294 | 2,740 | 282.7 | 198.5 | 118.2 | 171.8 | 144.6 |

Free means the preceding reply had already finished at the scheduled arrival. Each duration column is an independent p99 in that group. Server runs from admission to the send marker. Outside is the remaining round trip. The read interval starts on return from submission and ends at reactor handling of the completion. Without read subtracts each GET’s read interval before taking the rank. Never add these percentiles.

| Trial | Reads | Read p99 µs | Long | Empty ≥250 | Gap ≥250 | No peers | Peers | No read | No queue or read | No server |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 397,242 | 198.5 | 1,361 | 1,214 | 1 | 0.43% | 0.13% | 129 | 88 | 81 |
| 2 | 397,251 | 190.1 | 1,068 | 929 | 0 | 0.37% | 0.05% | 180 | 151 | 113 |
| 7 | 397,251 | 164.7 | 594 | 475 | 0 | 0.19% | 0.04% | 117 | 93 | 90 |
| 8 | 397,249 | 174.3 | 732 | 574 | 2 | 0.24% | 0.06% | 73 | 48 | 41 |

Of 1,588,993 asynchronous reads, 3,755 lasted at least 250 µs. On 3,192 of those, a poll beginning at or after 250 µs still found no completion. Only three had an interval of 250 µs between poll starts. The [matched comparison](isolated-hosts.md#from-submission-to-get-completion) compares long-read rates with and without cleaning on other owners. The final three columns count late GETs after subtracting the indicated intervals per request.

| Trial | Allowed | Observed | 0 µs | 50 µs | 75 µs | 100 µs | 125 µs | 150 µs | 200 µs | Largest cap µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4,080 | 8,964 | 129 | 191 | 353 | 850 | 2,197 | 4,818 | 8,963 | 144.394 |
| 2 | 4,080 | 7,107 | 180 | 229 | 328 | 618 | 1,412 | 3,042 | 7,101 | 158.968 |
| 7 | 4,080 | 5,721 | 117 | 164 | 241 | 490 | 1,300 | 2,789 | 5,713 | 164.537 |
| 8 | 4,080 | 6,402 | 73 | 122 | 231 | 609 | 1,574 | 3,170 | 6,402 | 159.411 |

The [sensitivity calculation](../ci/pipe_timing.py) shortens only read intervals above each column’s cap and counts the remaining late GETs. The last column is the loosest cap that would pass that minute if every other duration stayed fixed. **125 µs passes all four replays. 150 µs misses trial 1.** Neither is a measured improvement. A real change could affect queuing, foreground writes, cleaning and the next request on each socket.

## Where did the long waits begin?

Trace the largest wait behind a previous reply in each minute back to the first request of that busy period on that connection. The control minutes have full client arrival records and no server trace. A dash denotes missing evidence.

| Trial | Second | Lane | First slot | Op | RTT µs | Admission to send µs | After send ≥ µs | GET waited µs |
|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 1 | 5 | 3 | 32,402 | GET | 6,661.2 | 181.7 | 6,404.5 | 4,161.5 |
| 2 | 59 | 17 | 471,436 | SET | 11,550.2 | 11,474.8 | 0.0 | 9,051.4 |
| 3 | 21 | 6 | 167,905 | SET | 11,651.8 | — | — | 9,152.3 |
| 4 | 6 | 9 | 47,888 | GET | 6,755.6 | — | — | 4,255.8 |
| 5 | 57 | 2 | 450,161 | GET | 5,801.0 | — | — | 3,301.2 |
| 6 | 15 | 20 | 117,939 | GET | 5,094.6 | — | — | 2,594.8 |
| 7 | 41 | 8 | 326,707 | GET | 11,216.0 | 135.3 | 0.0 | 8,717.1 |
| 8 | 1 | 11 | 1,210 | GET | 3,917.8 | 115.5 | 0.0 | 1,417.9 |

| Trial | Slot | Before admission ≥ µs | At server µs | After send ≥ µs | Read attempts | Max gap µs |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 32,402 | 2.1 | 181.7 | 6,404.5 | 1,797 | 28.5 |
| 2 | 471,436 | 6.0 | 11,474.8 | 0.0 | 1,918 | 26.5 |
| 7 | 326,707 | 11,024.1 | 135.3 | 0.0 | 5,420 | 16.0 |
| 8 | 1,210 | 3,752.3 | 115.5 | 0.0 | 1,714 | 21.8 |

- In trial 1 the GET took at least **6.404 ms after** the server emptied its application output buffer. The next section follows that reply to the client.
- In trial 2 the SET spent **10.674 ms** in the overwrite check alone, before the data write and both flushes.
- In trials 7 and 8 the GETs took at least **11.024 and 3.752 ms before admission**. Trial 7 made 5,420 TLS read attempts. The server interval was only 135 µs. Time before admission can include the client write, transport, server scheduling, TLS and parsing.

The [clock bounds](../ci/reply_progress.py) allow arbitrary host offsets and 5% relative rate variation. Every dispatch precedes its admission. Every reply becomes ready before verification. Use all 480,000 exchanges to bound each admission from below and each send marker from above. Store the supporting exchange for each bound. Zero means no positive lower bound. The send marker can occur after verification. None of these samples identifies the initiating event in the [original 47 ms result](remote-ssd.md#what-caused-the-47-ms-tail).

### Did the client stop checking for replies?

| Trial | Op | RTT ≥250 | Gap ≥250 | Last incomplete ≥250 | Minus gap | Matched | Missing | Partial | Invalid | Before RX ≥250 | After RX ≥250 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | GET | 8,692 | 0 | 6,685 | 7,403 | 6,833 | 1,854 | 5 | 0 | 5,963 | 0 |
| 1 | SET | 71,894 | 0 | 71,663 | 71,787 | 52,139 | 19,755 | 0 | 0 | 52,099 | 0 |
| 2 | GET | 7,026 | 0 | 5,303 | 6,078 | 5,530 | 1,496 | 0 | 0 | 4,918 | 0 |
| 2 | SET | 71,908 | 0 | 71,731 | 71,844 | 51,358 | 20,550 | 0 | 0 | 51,327 | 0 |
| 7 | GET | 5,648 | 4 | 4,162 | 4,747 | 4,427 | 1,221 | 0 | 0 | 3,848 | 3 |
| 7 | SET | 71,851 | 0 | 71,645 | 71,760 | 50,716 | 21,135 | 0 | 0 | 50,666 | 0 |
| 8 | GET | 6,331 | 0 | 4,409 | 5,110 | 4,990 | 1,339 | 2 | 0 | 4,173 | 0 |
| 8 | SET | 71,785 | 0 | 71,436 | 71,624 | 51,649 | 20,136 | 0 | 0 | 51,572 | 0 |

These counts cover round trips of at least 250 µs. Gap measures the largest interval between checks, including dispatch and completion. Last incomplete counts operations still incomplete on an attempt starting at least 250 µs after dispatch. Minus gap counts those still over budget after removing the largest gap.

For 21,780 GETs the amount available at the peek matched the encrypted bytes consumed. In 18,902 cases at least 250 µs elapsed before the client kernel timestamp. Only three spent at least 250 µs from that timestamp to verification. There were 5,910 missing stamps and seven partial observations among slow GETs. A reply can arrive after an empty peek and before the TLS read. Bracket the local realtime clock sample by two monotonic readings and reject estimates outside the exchange. The conversion assumes a stable local clock over this short interval.

| Trial | Slot | Lane | Op | After send ≥ µs | Full exchanges | Same worker | Visits ≥ | Gap ≤ µs |
|---:|---:|---:|---|---:|---:|---:|---:|---:|
| 1 | 32,402 | 3 | GET | 6,404.5 | 42 | 17 | 18 | 923.4 |
| 1 | 32,406 | 7 | GET | 6,047.1 | 41 | 17 | 18 | 923.4 |
| 1 | 32,412 | 13 | GET | 5,307.1 | 36 | 15 | 16 | 736.3 |
| 2 | 202,077 | 18 | SET | 4,143.1 | 28 | 14 | 14 | 701.6 |
| 2 | 202,086 | 7 | GET | 3,186.4 | 21 | 11 | 10 | 627.9 |
| 7 | 57,328 | 9 | SET | 4,473.2 | 32 | 16 | 15 | 684.9 |
| 7 | 57,331 | 12 | GET | 4,351.0 | 31 | 16 | 14 | 763.2 |
| 7 | 436,760 | 1 | GET | 1,618.5 | 0 | 0 | 0 | 1,618.6 |
| 8 | 223,380 | 1 | GET | 2,117.0 | 14 | 7 | 7 | 548.7 |
| 8 | 223,382 | 3 | GET | 1,851.8 | 13 | 7 | 7 | 427.3 |

The [worker replay](isolated-hosts.md#was-the-client-worker-paused) bounds progress from complete peer exchanges. Direct measurements below cover all ten requests with at least 1 ms after the send marker. Attempts and maximum gaps cover the entire round trip. The last three columns use the latest possible send time or the earliest estimated receive time to round conservatively.

| Trial | Slot | After send ≥ µs | Read attempts | Max gap µs | Last incomplete after send ≥ µs | RX after send ≥ µs | RX to finish ≤ µs |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 32,402 | 6,404.5 | 1,797 | 28.4 | 6,384.2 | 6,384.3 | 20.2 |
| 1 | 32,406 | 6,047.1 | 1,521 | 28.6 | 6,023.5 | 6,021.7 | 25.5 |
| 1 | 32,412 | 5,307.1 | 1,267 | 27.2 | 5,280.6 | 5,276.8 | 30.3 |
| 2 | 202,077 | 4,143.1 | 2,294 | 31.3 | 4,136.3 | — | — |
| 2 | 202,086 | 3,186.4 | 1,526 | 14.1 | 3,177.0 | — | — |
| 7 | 57,328 | 4,473.2 | 2,504 | 29.6 | 4,465.6 | 4,465.5 | 7.8 |
| 7 | 57,331 | 4,351.0 | 2,324 | 16.0 | 4,342.5 | — | — |
| 7 | 436,760 | 1,618.5 | 553 | 16.5 | 1,599.2 | 1,601.8 | 16.8 |
| 8 | 223,380 | 2,117.0 | 829 | 16.0 | 2,104.3 | — | — |
| 8 | 223,382 | 1,851.8 | 645 | 15.9 | 1,833.1 | 1,832.4 | 19.4 |

In trial 1, all three replies had 1,055 encrypted bytes. Their Linux receive timestamps spanned **72 ns**. Each connection had more than 1,200 read attempts. Verification finished within 30.3 µs of the timestamps. The common delay occurred before that client-side observation. The trace cannot distinguish a server transmit delay from network or guest receive scheduling. The next useful measurement is the time each flow spent in the server’s transmit queue and the receiver’s network stack, alongside both hosts’ scheduling gaps.

## Write cost and cold recovery

| Trial | Key + value bytes | Target pages | INFO pages less init | Relocated | Generation pages less init | Target / payload | Reopen ms | Checked |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 591,480,184 | 790,312 | 790,312 | 335,824 | 189,950 | 5.473× | 725.93 | 58,000 |
| 2 | 591,480,184 | 790,223 | 790,223 | 335,668 | 190,002 | 5.472× | 826.92 | 58,000 |
| 3 | 591,480,184 | 790,773 | 790,773 | 336,228 | 190,010 | 5.476× | 724.44 | 58,000 |
| 4 | 591,480,184 | 790,096 | 790,096 | 335,616 | 189,941 | 5.471× | 825.98 | 58,000 |
| 5 | 591,480,184 | 790,718 | 790,718 | 336,262 | 189,938 | 5.476× | 825.96 | 58,000 |
| 6 | 591,480,184 | 790,402 | 790,402 | 335,826 | 190,022 | 5.474× | 741.47 | 58,000 |
| 7 | 591,480,184 | 790,331 | 790,331 | 335,782 | 190,001 | 5.473× | 825.03 | 58,000 |
| 8 | 591,480,184 | 790,428 | 790,428 | 335,882 | 189,997 | 5.474× | 824.83 | 58,000 |

The [write ledger](isolated-hosts.md#write-cost-and-restart) and target agreed to the page after subtracting the four initialization descriptors. The client sent 591,480,184 bytes of keys and values including preload per trial. The target received **5.471–5.476×** that amount in writes. The counts include relocation and publication. They measure a RAM-backed block device and cannot establish SSD wear.

After each drain the harness killed the database process, left the target running, reopened the same region and checked the full expected state including expiry. Reopen time runs through the first successful INFO request and excludes the verification scan. All **464,000 checks** passed. Keep these results separate from the [guarded virtual PCIe restarts](remote-ssd.md#recovery-coverage) and physical power-loss qualification.

## Protocol

Use the same [private three-host setup](isolated-hosts.md#protocol) with a fresh network supporting an 8,896-byte MTU, including the guest interfaces. Google documents [VPC MTU and TCP maximum segment size](https://docs.cloud.google.com/vpc/docs/mtu). Keep that MTU fixed throughout the comparison, including on the target path. Use one fresh target and disjoint regions for all eight minutes. A RAM target stays powered across process kills. There is no physical durability claim.

Build `latency_segments` on Linux for the client. Keep `towerd_polls` on the server. Append `--segments` to **every** invocation of `ci/isolated_hosts.py`, including `order`. The [client](../tools/latency.cpp) sets [TCP_MAXSEG](https://man7.org/linux/man-pages/man7/tcp.7.html) before connecting each of the 20 timed sockets. It leaves the preload connection alone. Keep both storage flushes, early overwrite verification, ordinary cleaning, expiry, 58,000 keys and 8,000 scheduled commands per second. Check all 58,000 expected states after each forced restart.

- Request 1,420 and 8,856 bytes in trials 1 and 2. Reverse that order in 3 and 4. Repeat both pairs in 5–8. Read the actual sender and advertised sizes at both ends of the measurement on each client socket. Check the received data segment counts to confirm the behavior changed.
- Capture full client and server timing in trials 1, 2, 7 and 8. Controls use the existing client samples exported after the timed run. The controls omit server traces and per-read probes.
- In traced runs, [peek without consuming](../tests/socket_trace.hpp) until a nonempty result and let OpenSSL perform every actual transfer. For round trips of at least 250 µs, save the largest gap between progress checks, TLS read attempt count, last incomplete read attempt, final attempt and a Linux software timestamp when available. Keep only counts and timing. Require the peeked byte count to match all encrypted bytes consumed for that response before using its timestamp for the whole response.

Treat the receive timestamp as a software observation inside the Linux network stack. It cannot prove NIC arrival, socket readiness or the instant that userspace could run. A TLS read that returns without completing the reply can have made partial progress. The probes themselves add work. Compare both uninstrumented server pairs before recommending a deployment change.

## Replay

Run `python3 -B ci/segment_report.py` to validate the [eight summaries](results/pipeline/segments.jsonl) and regenerate the tables. [Replay tests](../tests/pipe_replay.py) check the schedule, TCP counters, receive records, clock witnesses and recovery totals. Use `--previous` to check worker progress in the [earlier comparison](isolated-hosts.md#was-the-client-worker-paused).

Rebuilding the summaries requires the original trial directories. Each contains `verified` and `client`. Traced runs also need `requests.bin`, `polls.bin` and `observers.bin`. The summaries retain the source digests and selected timing records. Set `OUT` to the directory holding these trial directories.

```sh
set -eu
schedule=$(python3 -B ci/isolated_hosts.py order --segments)
for trial in $schedule
do
    python3 -B ci/segment_report.py --collect "$OUT/$trial"
done > "$OUT/segments.jsonl"
python3 -B ci/segment_report.py --results "$OUT/segments.jsonl"
cmp "$OUT/segments.jsonl" docs/results/pipeline/segments.jsonl
```
