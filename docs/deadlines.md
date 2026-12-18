# How long do the latency misses last?

**Two of ten five-minute runs met the GET p99 goal over the whole run. Both had four consecutive seconds above budget.** Even in the strongest [native TLS run](native-tls.md), 2,411 of 13,600 reads missed the deadline in the worst second, or 17.7%. A five-minute percentile alone leaves this burst invisible.

These are existing local experiments. Each offered 16,000 commands per second with 85% reads and accepted all 720,000 durable writes. The first six used a small population. The last four used 300,000 records on four controllers. Changes in recording, scheduling, connections and population limit comparisons across rows. The [validation register](validation.md#recent-latency-and-capacity-checks) already counts these runs.

| Run | GET p99 µs | Late GETs | Exact p99 met | Missed seconds | Longest streak (s) | First start (s) | Most late GETs in a second |
|---|---:|---:|---|---:|---:|---:|---:|
| [Proxy polling](results/docker-cycle-stream.jsonl) | 374,341.631 | 219,622 | No | 66 | 22 | 254 | 13,600 |
| [Proxy waiting](results/docker-cycle-stream.jsonl) | 646.143 | 107,535 | No | 124 | 35 | 24 | 6,449 |
| [Observed waiting](results/docker-cycle-pulse.jsonl) | 394.751 | 80,717 | No | 145 | 10 | 36 | 5,328 |
| [Observed polling](results/docker-cycle-pulse.jsonl) | 312.319 | 47,416 | No | 48 | 6 | 23 | 6,342 |
| [Native TLS](results/docker-cycle-native.jsonl) | 114.943 | 20,971 | Yes | 19 | 4 | 209 | 2,411 |
| [Proxy control](results/docker-cycle-native.jsonl) | 226.303 | 37,274 | Yes | 42 | 4 | 81 | 2,799 |
| [Four controllers](results/docker-cycle-multidrive.jsonl) | 632.831 | 58,306 | No | 42 | 3 | 1 | 7,289 |
| [Owner timing](results/docker-cycle-ownerwatch.jsonl) | 267.775 | 42,429 | No | 42 | 4 | 55 | 5,725 |
| [Target timing](results/docker-cycle-targetwatch.jsonl) | 35,323.903 | 119,366 | No | 114 | 7 | 186 | 9,390 |
| [Separate reporter](results/docker-cycle-reportcpu.jsonl) | 3,911.679 | 102,531 | No | 150 | 5 | 117 | 7,231 |

A miss streak counts consecutive one-second windows that exceeded the exact allowed late count. Start times are one-based window numbers from the scheduled start. Ties use the first occurrence. The table counts a request in the window where it was due, including requests delayed behind previous replies.

## Exact deadline test

A GET is late at **250,000 ns or longer** from scheduled arrival to verified reply. With the nearest-rank definition of p99, at least `ceil(0.99 × reads)` replies must arrive earlier. Equivalently, at most `floor(reads / 100)` may be late. The [client](../tools/latency.cpp) counts those events before combining samples into bins. Every run here allowed 40,800 late reads. Each second allowed 136. A per-second miss helps diagnose instability and does not by itself fail the whole-run p99 criterion.

The [histogram](../src/histogram.hpp) reports the upper bound of a bin, capped at the observed maximum. The bin from 249,856 through 250,111 ns contains the deadline. At second 255 of the [owner timing run](owner-watch.md), 136 of 13,600 GETs were late. The exact p99 passed in that second, while its upper bound reached 250,111 ns. This explains the 42 exact misses here and the earlier 43 histogram misses. The whole-run result is unchanged. The late counts resolve the threshold test without claiming an exact p99 duration within the bin.

## Reproduce

```sh
python3 -B ci/deadline_report.py
python3 -B tools/stream_check.py --deadlines "$out/client"
```

The [report](../ci/deadline_report.py) uses the retained summaries. The [stream checker](../tools/stream_check.py) validates a completed, refusal-free versioned log, including the final ledger. Use `--deadlines` to add exact counts, the longest streak, worst second, SET p99 and the backlog and time to drain at the end of the schedule. It needs a fixed number of counters for this analysis regardless of duration. The existing `over_budget_seconds` field uses histogram bounds. The new `deadlines.missed_seconds` uses exact counts.

Require a successful client exit and checker exit, and inspect `deadlines.meets_get_p99`. A valid measurement can still miss the latency goal. Verify durable state separately with the [restart procedure](operations.md#versioned-72-hour-workload).
