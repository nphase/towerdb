# Remote GET latency with authenticated clients

**Use persistent connections. When new sessions are frequent, test a dedicated handshake CPU.** The worker held scheduled GET p99 at 231.4 and 236.0 µs in two one-minute runs with 100 new sessions per second. Inline handshakes in that comparison reached 643.1 and 632.8 µs. The worker uses one extra virtual CPU. This is a result for a small RAM target. The [PCIe experiment](remote-ssd.md) uses larger regions and the same handshake comparison.

In the proxy comparison, two one-minute trials of native TLS with the same 20 connections reached **236.3 and 239.4 µs GET p99** from scheduled arrival. The largest record class reached **250.4 and 254.2 µs**. Introducing 100 new mutually authenticated connections per second raised the overall result to **638.0 and 658.4 µs**. All writes completed.

## Test conditions

On December 18, 2026 two Compute Engine guests ran [revision 06f9285](https://github.com/nphase/towerdb/commit/06f9285a66ac88ef3283a1dd3f3db8a0a6559329) in `us-central1-a`. The server used an `n2-standard-16` and the client an `n2-standard-8`. Both ran Ubuntu 24.04 on x86-64, Linux `7.0.0-1021-gcp` and reported 2.80 GHz Intel Xeon CPUs with two threads per core. The binaries ran directly on the guests. SPDK v25.05 used an in-memory NVMe/TCP target on server loopback, without physical device access. HAProxy was 2.8.30. A first setup attempt ended before measurement. Both hosts restarted before the first schedule.

The four native storage owners ran on guest CPUs 2, 4, 6 and 8. The target used CPU 1. The polling proxy or handshake worker used CPU 5 when enabled. The two load workers shared CPUs 0 and 1 on the separate client and a serial connection probe used CPU 3. Virtual CPU numbers do not guarantee physical isolation.

- Each minute scheduled 816,000 GETs and 144,000 durable SETs, including 9,000 writes with a 100 ms expiry. Twenty persistent connections carried 16,000 commands per second. There were 7,820 mixed-width records, four owners, no value cache, packed reclamation and a 93% cleaning trigger. Each owner reclaimed space during every run.
- A separate client added either zero or 6,000 fresh TLS sessions in the minute. It performed Redis AUTH, PING and QUIT. These requests are outside the 85/15 workload. Timing includes time waiting for a prior reply on the same connection. Client and server timestamps are never subtracted from each other.
- Each schedule runs four configurations and then reverses the order. The [kernel check](admission.md#separate-linux-hosts) requires one stable pair of distinct salted boot hashes per schedule. Every trial includes a server kill, reopen and comparison of all 7,820 final values or expected absences. The target stays alive. This checks process recovery and leaves power-loss durability open.
- A pass requires scheduled GET p99 below 250 µs and every scheduled operation accepted. “Seconds over” counts one-second windows with a histogram upper bound reaching or exceeding 250 µs. The [exact deadline check](deadlines.md) allows up to 136 late GETs each second and 8,160 per minute. In the second persistent proxy run the histogram counted 17 misses, while the exact method counted 16. One histogram bin spans 249,856–250,111 ns. The class percentiles use upper bounds and the first native 8 KiB p99 was above that entire bin. The client includes late completions after the minute. The width tables group GETs by the requested record's expected value size, including misses. The 1, 4 and 8 KiB classes use 8, 64 and 256-byte keys respectively. Each minute contains 271,201, 271,865 and 272,934 GETs in those classes.
- The last table in each comparison adds counts across the two trials per setting. Dispatch and round trip (RTT) are measured separately against 250 µs. “Combined” counts requests whose sum reaches the deadline while each part stays below it. The final waiting column overlaps the other categories. All percentiles are per trial.

## Native TLS and a polling proxy

In [these eight trials](results/gce-cycle-turnover.jsonl) native TLS passed twice with persistent clients. The proxy passed once. The native path missed in 3 of 120 one-second windows with established clients, compared with 76 for the proxy by exact count. With new clients both missed in every second. All 24,000 probes authenticated within their scheduled minute.

During turnover, 83,898 of the 85,558 late native GETs exceeded the deadline on round trip alone. Only 336 late GETs waited for an earlier reply. This points to work between send and reply. It does not separate network latency, handshake processing, database work and client polling. Compare that with [full-value file-backed runs](live-stages.md), where waiting behind earlier replies dominated.

| TLS | New/s | Pass | GET p99 µs | GET p99.9 ms | Median second p99 µs | SET p99 µs | Late GETs | Seconds over | Refused | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 0 | 1 | 236.3 | 0.35 | 235.8 | 422.9 | 4,241 | 1 | 0 | 7,820 |
| Proxy | 0 | 1 | 267.3 | 0.79 | 265.5 | 452.1 | 15,103 | 60 | 0 | 7,820 |
| Proxy | 100 | 1 | 1,495.0 | 1.68 | 1,482.8 | 1,650.7 | 208,423 | 60 | 0 | 7,820 |
| Native | 100 | 1 | 638.0 | 0.84 | 629.8 | 889.9 | 41,149 | 60 | 0 | 7,820 |
| Native | 100 | 2 | 658.4 | 0.87 | 652.3 | 907.3 | 44,409 | 60 | 0 | 7,820 |
| Proxy | 100 | 2 | 1,579.0 | 1.77 | 1,565.7 | 1,755.1 | 243,664 | 60 | 0 | 7,820 |
| Proxy | 0 | 2 | 248.3 | 0.53 | 247.3 | 443.9 | 7,555 | 17 | 0 | 7,820 |
| Native | 0 | 2 | 239.4 | 0.32 | 239.2 | 451.1 | 4,812 | 2 | 0 | 7,820 |

| TLS | New/s | Pass | DB cores | Proxy cores | Polling client cores | Probe CPU s | Accepted | Peak proxy queue |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 0 | 1 | 3.83 | 0.00 | 1.93 | 0.00 | 21 | — |
| Proxy | 0 | 1 | 3.83 | 1.00 | 1.93 | 0.00 | 21 | 0 |
| Proxy | 100 | 1 | 3.38 | 1.00 | 1.93 | 9.16 | 6,021 | 0 |
| Native | 100 | 1 | 3.83 | 0.00 | 1.93 | 8.45 | 6,021 | — |
| Native | 100 | 2 | 3.83 | 0.00 | 1.93 | 8.78 | 6,021 | — |
| Proxy | 100 | 2 | 3.32 | 1.00 | 1.92 | 9.80 | 6,021 | 0 |
| Proxy | 0 | 2 | 3.83 | 1.00 | 1.93 | 0.00 | 21 | 0 |
| Native | 0 | 2 | 3.83 | 0.00 | 1.93 | 0.00 | 21 | — |

| TLS | Pass | New sessions | Dispatch p99 ms | Start to AUTH p99 ms | Scheduled to AUTH p99 ms | Worst ms | Over 10 ms | AUTH in window |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Proxy | 1 | 6,000 | 0.101 | 3.735 | 3.812 | 6.125 | 0 | 6,000 |
| Native | 1 | 6,000 | 0.100 | 2.673 | 2.757 | 3.909 | 0 | 6,000 |
| Native | 2 | 6,000 | 0.106 | 2.764 | 2.859 | 6.353 | 0 | 6,000 |
| Proxy | 2 | 6,000 | 0.110 | 3.990 | 4.081 | 7.521 | 0 | 6,000 |

| TLS | New/s | Pass | 1 KiB p99 µs | 4 KiB p99 µs | 8 KiB p99 µs | Hit p99 µs | Miss p99 µs | Worst second p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 0 | 1 | 207.4 | 225.8 | 250.4 | 237.3 | 168.2 | 264.7 |
| Proxy | 0 | 1 | 237.6 | 255.0 | 282.1 | 268.3 | 200.2 | 395.3 |
| Proxy | 100 | 1 | 1,478.7 | 1,488.9 | 1,517.6 | 1,499.1 | 1,452.0 | 1,620.0 |
| Native | 100 | 1 | 615.4 | 634.9 | 658.4 | 643.1 | 547.8 | 684.0 |
| Native | 100 | 2 | 639.0 | 658.4 | 682.0 | 664.6 | 568.3 | 746.5 |
| Proxy | 100 | 2 | 1,558.5 | 1,577.0 | 1,597.4 | 1,581.1 | 1,540.1 | 1,677.3 |
| Proxy | 0 | 2 | 221.2 | 237.3 | 265.7 | 249.3 | 180.5 | 490.5 |
| Native | 0 | 2 | 211.5 | 227.3 | 254.2 | 240.4 | 167.4 | 253.7 |

| TLS | New/s | Pass | Exact GET p99 met | Missed seconds | Longest streak (s) | Most late GETs in a second |
|---|---:|---:|---|---:|---:|---:|
| Native | 0 | 1 | Yes | 1 | 1 | 174 |
| Proxy | 0 | 1 | No | 60 | 60 | 470 |
| Proxy | 100 | 1 | No | 60 | 60 | 4,528 |
| Native | 100 | 1 | No | 60 | 60 | 775 |
| Native | 100 | 2 | No | 60 | 60 | 874 |
| Proxy | 100 | 2 | No | 60 | 60 | 4,942 |
| Proxy | 0 | 2 | Yes | 16 | 2 | 263 |
| Native | 0 | 2 | Yes | 2 | 1 | 145 |

| TLS | New/s | GETs | Dispatch only | RTT only | Both | Combined | Total late | Waited for prior reply | Exact missed seconds |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 0 | 1,632,000 | 157 | 7,966 | 105 | 825 | 9,053 | 340 | 3 |
| Proxy | 0 | 1,632,000 | 70 | 20,783 | 358 | 1,447 | 22,658 | 586 | 76 |
| Proxy | 100 | 1,632,000 | 6,190 | 403,292 | 28,308 | 14,297 | 452,087 | 88,748 | 120 |
| Native | 100 | 1,632,000 | 147 | 83,898 | 96 | 1,417 | 85,558 | 336 | 120 |

## Moving handshakes off the storage owners

The [native handshake worker](native-tls.md#dedicated-handshake-cpu) handles TLS negotiation. The original owner receives the socket back and handles AUTH and commands. The four owners, client placement, storage, request stream and verification are unchanged. The worker has one extra CPU. Use the inline trials from this schedule as its controls.

Across [these eight trials](results/gce-cycle-handoff.jsonl) every established-only run passed with either setting. The two inline trials with turnover missed all 120 one-second windows. With the worker, only two seconds missed. Those misses were isolated. **The proportion of late GETs fell from 4.90% to 0.47%** across 1,632,000 reads per setting with turnover. That is a 90.5% drop in the count. The 8 KiB class measured 245.0 and 251.1 µs with the worker. There is little headroom at the largest size.

The benefit was for established clients. New clients still took 2.89 and 2.96 ms from scheduled arrival to AUTH at p99 with the worker. All 24,000 probes authenticated within their minute. The worker used an additional guest CPU and the database consumed about 3.94 CPU-seconds per second during turnover, versus 3.83–3.84 inline. These totals exclude the storage target.

| TLS | New/s | Pass | GET p99 µs | GET p99.9 ms | Median second p99 µs | SET p99 µs | Late GETs | Seconds over | Refused | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1 | 238.6 | 0.33 | 238.0 | 439.3 | 4,786 | 3 | 0 | 7,820 |
| Worker | 0 | 1 | 235.5 | 0.32 | 235.0 | 443.9 | 3,984 | 0 | 0 | 7,820 |
| Worker | 100 | 1 | 231.4 | 0.32 | 231.4 | 426.5 | 3,307 | 0 | 0 | 7,820 |
| Inline | 100 | 1 | 643.1 | 0.87 | 638.5 | 872.4 | 39,391 | 60 | 0 | 7,820 |
| Inline | 100 | 2 | 632.8 | 0.83 | 627.7 | 879.6 | 40,623 | 60 | 0 | 7,820 |
| Worker | 100 | 2 | 236.0 | 0.38 | 235.8 | 438.8 | 4,295 | 2 | 0 | 7,820 |
| Worker | 0 | 2 | 233.2 | 0.31 | 231.9 | 436.2 | 3,675 | 2 | 0 | 7,820 |
| Inline | 0 | 2 | 220.4 | 0.32 | 219.9 | 398.3 | 2,319 | 1 | 0 | 7,820 |

| TLS | New/s | Pass | DB cores | Accepted | Handed back | Most late GETs in one second | Second | GET p99 then (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1 | 3.83 | 21 | 0 | 198 | 22 | 0.27 |
| Worker | 0 | 1 | 3.83 | 21 | 21 | 127 | 19 | 0.25 |
| Worker | 100 | 1 | 3.94 | 6,021 | 6,021 | 132 | 39 | 0.25 |
| Inline | 100 | 1 | 3.83 | 6,021 | 0 | 738 | 1 | 0.64 |
| Inline | 100 | 2 | 3.84 | 6,021 | 0 | 800 | 54 | 0.71 |
| Worker | 100 | 2 | 3.94 | 6,021 | 6,021 | 164 | 43 | 0.27 |
| Worker | 0 | 2 | 3.84 | 21 | 21 | 150 | 56 | 0.26 |
| Inline | 0 | 2 | 3.84 | 21 | 0 | 152 | 11 | 0.27 |

| TLS | Pass | New sessions | Dispatch p99 ms | Start to AUTH p99 ms | Scheduled to AUTH p99 ms | Worst ms | Over 10 ms | AUTH in window |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Worker | 1 | 6,000 | 0.099 | 2.799 | 2.890 | 4.439 | 0 | 6,000 |
| Inline | 1 | 6,000 | 0.099 | 2.856 | 2.943 | 7.288 | 0 | 6,000 |
| Inline | 2 | 6,000 | 0.104 | 2.588 | 2.675 | 4.530 | 0 | 6,000 |
| Worker | 2 | 6,000 | 0.118 | 2.861 | 2.958 | 5.438 | 0 | 6,000 |

| TLS | New/s | Pass | Start s | Widest sample µs | Clock change µs | Worst window overlaps | Late inside | Late outside | Outside as % of all GETs |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|
| Inline | 0 | 1 | 22.980 | 2.10 | 0.34 | No | 180 | 4,606 | 0.56% |
| Worker | 0 | 1 | 33.952 | 1.14 | 0.14 | No | 170 | 3,814 | 0.47% |
| Worker | 100 | 1 | 44.615 | 1.10 | 0.03 | No | 117 | 3,190 | 0.39% |
| Inline | 100 | 1 | 55.467 | 1.08 | 0.07 | No | 1,399 | 37,992 | 4.66% |
| Inline | 100 | 2 | 6.273 | 1.47 | 0.08 | No | 1,305 | 39,318 | 4.82% |
| Worker | 100 | 2 | 17.073 | 1.22 | 0.02 | No | 100 | 4,195 | 0.51% |
| Worker | 0 | 2 | 27.823 | 1.17 | 0.11 | No | 94 | 3,581 | 0.44% |
| Inline | 0 | 2 | 38.580 | 1.16 | 0.20 | No | 37 | 2,282 | 0.28% |

| TLS | New/s | Pass | 1 KiB p99 µs | 4 KiB p99 µs | 8 KiB p99 µs | Hit p99 µs | Miss p99 µs | Worst second p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1 | 211.2 | 227.1 | 253.7 | 239.9 | 167.9 | 267.3 |
| Worker | 0 | 1 | 207.6 | 223.5 | 249.3 | 236.5 | 163.1 | 247.3 |
| Worker | 100 | 1 | 204.5 | 220.2 | 245.0 | 232.4 | 160.3 | 247.8 |
| Inline | 100 | 1 | 622.6 | 640.0 | 663.6 | 648.2 | 543.7 | 709.6 |
| Inline | 100 | 2 | 615.4 | 628.7 | 655.4 | 640.0 | 538.6 | 719.9 |
| Worker | 100 | 2 | 207.1 | 223.2 | 251.1 | 237.1 | 169.7 | 267.3 |
| Worker | 0 | 2 | 205.3 | 221.7 | 247.8 | 234.5 | 167.7 | 256.5 |
| Inline | 0 | 2 | 193.8 | 208.6 | 235.0 | 221.4 | 156.9 | 268.3 |

| TLS | New/s | Pass | Exact GET p99 met | Missed seconds | Longest streak (s) | Most late GETs in a second |
|---|---:|---:|---|---:|---:|---:|
| Inline | 0 | 1 | Yes | 3 | 2 | 198 |
| Worker | 0 | 1 | Yes | 0 | 0 | 127 |
| Worker | 100 | 1 | Yes | 0 | 0 | 132 |
| Inline | 100 | 1 | No | 60 | 60 | 738 |
| Inline | 100 | 2 | No | 60 | 60 | 800 |
| Worker | 100 | 2 | Yes | 2 | 1 | 164 |
| Worker | 0 | 2 | Yes | 2 | 1 | 150 |
| Inline | 0 | 2 | Yes | 1 | 1 | 152 |

| TLS | New/s | GETs | Dispatch only | RTT only | Both | Combined | Total late | Waited for prior reply | Exact missed seconds |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1,632,000 | 94 | 6,280 | 87 | 644 | 7,105 | 239 | 4 |
| Worker | 0 | 1,632,000 | 86 | 6,985 | 70 | 518 | 7,659 | 202 | 2 |
| Worker | 100 | 1,632,000 | 151 | 6,743 | 121 | 587 | 7,602 | 339 | 2 |
| Inline | 100 | 1,632,000 | 71 | 78,824 | 64 | 1,055 | 80,014 | 231 | 120 |

## Decision

Use the [dedicated handshake CPU](native-tls.md#dedicated-handshake-cpu) for the next private evaluation with high connection turnover and a spare CPU. Preserve the inline default for now. The [shared-VM experiments](admission.md#timing-the-repeat) had less consistent results. The workload here was small and the two placements differed by one available virtual CPU. This test cannot establish sustained performance on SSDs or predict results for 100 billion records. Repeat with a larger working set, physical media and at least five minutes of traffic per setting.

## Reproduce

Use the [separate Linux host instructions](admission.md#separate-linux-hosts) for the private endpoints, test credentials, CPU placement and collection. The experiment ran the same commands directly on two freshly provisioned guests. The [report tool](../ci/wire_report.py) emits the tables above from the saved evidence.

```sh
python3 -B ci/wire_report.py --turnover --separate-kernels --results docs/results/gce-cycle-turnover.jsonl
python3 -B ci/wire_report.py --handoff --separate-kernels --results docs/results/gce-cycle-handoff.jsonl
```

[Regression tests](../tests/cycle_results.py) check the order, final version ledger, per-size counts, placement and complete report. They reject changed boot hashes, missing independent-host evidence and mismatched workloads.
