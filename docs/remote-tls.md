# Remote GET latency with authenticated clients

**Reuse established connections.** Two one-minute trials of native TLS with the same 20 connections reached **236.3 and 239.4 µs GET p99** from scheduled arrival. The largest record class reached **250.4 and 254.2 µs**. Introducing 100 new mutually authenticated connections per second raised the overall result to **638.0 and 658.4 µs**. All writes completed.

## Test conditions

On December 18, 2026 two Compute Engine guests ran [revision 06f9285](https://github.com/nphase/towerdb/commit/06f9285a66ac88ef3283a1dd3f3db8a0a6559329) in `us-central1-a`. The server used an `n2-standard-16` and the client an `n2-standard-8`. Both ran Ubuntu 24.04 on x86-64, Linux `7.0.0-1021-gcp` and reported 2.80 GHz Intel Xeon CPUs with two threads per core. The binaries ran directly on the guests. SPDK v25.05 used an in-memory NVMe/TCP target on server loopback, without physical device access. HAProxy was 2.8.30. A first setup attempt ended before measurement. Both hosts restarted before the first schedule.

The four native storage owners ran on guest CPUs 2, 4, 6 and 8. The target used CPU 1. The polling proxy or handshake worker used CPU 5 when enabled. The two load workers shared CPUs 0 and 1 on the separate client and a serial connection probe used CPU 3. Virtual CPU numbers do not guarantee physical isolation.

- Each minute scheduled 816,000 GETs and 144,000 durable SETs, including 9,000 writes with a 100 ms expiry. Twenty persistent connections carried 16,000 commands per second. There were 7,820 mixed-width records, four owners, no value cache, packed reclamation and a 93% cleaning trigger. Each owner reclaimed space during every run.
- A separate client added either zero or 6,000 fresh TLS sessions in the minute. It performed Redis AUTH, PING and QUIT. These requests are outside the 85/15 workload. Timing includes time waiting for a prior reply on the same connection. Client and server timestamps are never subtracted from each other.
- Each schedule runs four configurations and then reverses the order. The [kernel check](admission.md#separate-linux-hosts) requires one stable pair of distinct salted boot hashes per schedule. Every trial includes a server kill, reopen and comparison of all 7,820 final values or expected absences. The target stays alive. This checks process recovery and leaves power-loss durability open.
- A pass requires scheduled GET p99 below 250 µs and every scheduled operation accepted. “Seconds over” counts one-second windows reaching or exceeding 250 µs. The client includes late completions after the minute. The width tables group GETs by the requested record's expected value size, including misses. The 1, 4 and 8 KiB classes use 8, 64 and 256-byte keys respectively. Each minute contains 271,201, 271,865 and 272,934 GETs in those classes.
- The last table in each comparison adds counts across the two trials per setting. Dispatch and round trip (RTT) are measured separately against 250 µs. “Combined” counts requests whose sum reaches the deadline while each part stays below it. The final waiting column overlaps the other categories. All percentiles are per trial.

## Native TLS and a polling proxy

In [these eight trials](results/gce-cycle-turnover.jsonl) native TLS passed twice with persistent clients. The proxy passed once. The native path missed in 3 of 120 one-second windows with established clients, compared with 77 for the proxy. With new clients both missed in every second. All 24,000 probes authenticated within their scheduled minute.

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

| TLS | New/s | GETs | Dispatch only | RTT only | Both | Combined | Total late | Waited for prior reply | Seconds over |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 0 | 1,632,000 | 157 | 7,966 | 105 | 825 | 9,053 | 340 | 3 |
| Proxy | 0 | 1,632,000 | 70 | 20,783 | 358 | 1,447 | 22,658 | 586 | 77 |
| Proxy | 100 | 1,632,000 | 6,190 | 403,292 | 28,308 | 14,297 | 452,087 | 88,748 | 120 |
| Native | 100 | 1,632,000 | 147 | 83,898 | 96 | 1,417 | 85,558 | 336 | 120 |

## Reproduce

Use the [separate Linux host instructions](admission.md#separate-linux-hosts) for the private endpoints, test credentials, CPU placement and collection. The experiment ran the same commands directly on two freshly provisioned guests. The [report tool](../ci/wire_report.py) emits the tables above from the saved evidence.

```sh
python3 -B ci/wire_report.py --turnover --separate-kernels --results docs/results/gce-cycle-turnover.jsonl
```

[Regression tests](../tests/cycle_results.py) check the order, final version ledger, per-size counts, placement and complete report. They reject changed boot hashes, missing independent-host evidence and mismatched workloads.
