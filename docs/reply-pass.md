# When should a socket owner collect replies?

**Leave the default socket order unchanged.** At 16,000 requests/s, collecting completed work before poll and sending during ordinary socket service gave the lowest scheduled GET p99 in both orders. At 4,000/s both collect runs missed the target. These are short, shared-host comparisons. They justify a longer test on independent hosts before changing the default.

All 24 runs accepted every write. Across 1,224,000 reads and 216,000 durable writes, seven runs met the 250 µs GET p99 target overall. Only three met it in every second. All 187,680 key checks matched after 24 process kills and cold restarts.

## What happened during long waits

At 16,000/s, run 10 reached 157.024 ms scheduled GET p99. Dispatch alone reached 155.976 ms p99. Once sent, GETs took 1.663 ms at p99. Waiting for earlier verified replies on the same connection accounted for 99.92% of total GET dispatch time. At one second boundary, 1,371 scheduled operations remained unfinished.

A readiness check in that run appeared cheap on average. A whole scan averaged 128 ns per turn, yet the longest took 35.293 ms. The largest gap between polls was 71.942 ms. These maxima may come from different owners or times. The counters cannot distinguish CPU preemption from time spent doing work or identify the exchange that started the queue. In the 4,000/s repeat, identical scan logic reached both 147.063 ms and 0.134 ms GET p99.

Collecting replies cost 69–131 ns per ready opportunity across the four runs. The early TLS write alone averaged 5.56–7.37 µs per attempt when measured. Moving those writes changes when other work can run. Neither the averages nor these short comparisons establish the cause of the [original SSD tail](ssd-waits.md). A useful follow-up would pair client and owner timestamps at the first delayed reply with separate clients and a physical drive. Keep the [Seastar comparison](desktop-path.md) separate because it uses a different single-shard event loop.

## What changes on the socket owner

The default native server collects and sends completed work in normal socket service. The older [early send comparison](socket-replies.md) changed when the server looked at a future, collected its result and sent it on the socket. Here we separate those steps. Each run uses one policy.

| Mode | Extra work before building the poll set | Flag |
|---|---|---|
| plain | None | None |
| control | Measure an empty pass and record progress | `--trace-reply-pass control` |
| scan | Look for completed work without consuming it | `--trace-reply-pass scan` |
| collect | Collect completed work and leave the bytes queued for normal service | `--trace-reply-pass collect` |
| send | Collect and try a nonblocking write | `--trace-reply-pass send` |
| early | Same early write policy with the trace off | `--early-replies` |

The [native server](../src/server.cpp) rotates through up to 16 sockets and stops after four eligible replies. A candidate must have had an outstanding request with no older bytes queued. The walk skips TLS retries. It never parses another command. A send can start with at most 8,208 bytes queued, enough for one 8 KiB value with framing. Larger arrays, partial writes and retries use ordinary service. A read-only scan can see that a future is ready before it knows the size. The workload here uses only individual GET and SET requests.

The [trace](../src/reply_pass.hpp) requires multiple native reactors. INFO exposes `trace_reply_pass` from 1 through 4 in table order for the traced modes. Each `reactor_I_reply_` prefix covers one socket owner since startup, including preload. Each owner publishes complete turns after poll. A snapshot can cover slightly different intervals on different owners.

- `turns`, `visits` and `checks` count turns, socket visits and checks for forwarded replies. `local` and `remote` count ready opportunities. `deferred` counts empty or oversized results skipped after collection. `sends`, `partial` and `failed` track early writes.
- `pass_ns` measures elapsed time around the whole pass including misses. `max_ns` is the longest pass. `ready_ns` accumulates time for eligible replies, including the readiness check and any collection or write. `send_ns` covers the write call inside that interval. The means divide summed durations by turns, ready opportunities and write attempts respectively. Elapsed time includes preemption and clock overhead. The control measures the outer clock pair but has no inner probes.
- `gap_ns` is the longest time from returning from one outer poll to starting the next. This excludes the poll wait and spin. `slow` counts those gaps of at least 250 µs. `depth` is the largest sampled inbox depth just before draining up to 16 messages. Transient peaks can go unseen.

## How to read the measurements

Each series runs six policies then reverses the order. Every trial starts with a fresh 64 MiB RAM-backed SPDK NVMe/TCP target. Four pinned native owners serve 20 mutual TLS connections from two polling workers on the same Linux ARM64 Docker guest. The [driver](../ci/cycle_trial.py) loads 7,820 records, then schedules six seconds of 85% GET and 15% durable SET traffic with 100 ms expiry on a subset of writes. Key lengths reach 256 bytes and values reach 8 KiB. Each connection waits for its prior verified reply before sending again. The schedule stays fixed even when the client falls behind.

GET and SET p99 run from scheduled arrival through verification. GET dispatch ends when the client sends the request. GET RTT starts there. Each percentile is computed separately. Prior reply share divides total GET dispatch time spent waiting for the preceding verified response by total GET dispatch time. Late GETs took at least 250 µs. A missed second had more than 1% late GETs. Peak backlog samples unfinished operations at second boundaries.

After a process kill the driver reopens the same namespace with ordinary replies, no instrumentation and no cache. It compares every key against the [independent version ledger](../ci/cycle_ledger.py), including expired records. This exercises process recovery on a target that stays powered. Physical SSD recovery and power loss require separate tests.

## At 16,000 requests per second

[Archived results](results/docker-reply-pass.jsonl)

| Run | Mode | GET p99 ms | Dispatch p99 ms | GET RTT p99 ms | SET p99 ms | Prior reply share | Late GETs | Missed seconds | Peak backlog |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | plain | 27.460 | 26.608 | 1.249 | 29.032 | 99.21% | 5,874 | 2 | 8 |
| 2 | control | 0.688 | 0.032 | 0.206 | 0.954 | 78.92% | 1,190 | 1 | 0 |
| 3 | scan | 64.815 | 64.029 | 0.568 | 66.257 | 99.85% | 3,288 | 1 | 1,107 |
| 4 | collect | 0.068 | 0.000 | 0.066 | 0.169 | 83.15% | 190 | 1 | 0 |
| 5 | send | 15.532 | 14.598 | 0.549 | 16.466 | 99.22% | 2,552 | 1 | 0 |
| 6 | early | 0.515 | 0.061 | 0.168 | 0.833 | 95.53% | 1,026 | 1 | 0 |
| 7 | early | 0.073 | 0.001 | 0.070 | 0.171 | 78.57% | 218 | 1 | 0 |
| 8 | send | 0.673 | 0.020 | 0.173 | 0.902 | 82.31% | 1,103 | 1 | 3 |
| 9 | collect | 0.070 | 0.016 | 0.067 | 0.161 | 5.17% | 72 | 0 | 0 |
| 10 | scan | 157.024 | 155.976 | 1.663 | 157.549 | 99.92% | 8,832 | 2 | 1,371 |
| 11 | control | 17.334 | 16.269 | 0.543 | 17.629 | 99.22% | 2,632 | 3 | 14 |
| 12 | plain | 7.340 | 6.357 | 0.468 | 7.856 | 98.45% | 2,481 | 1 | 1 |

| Run | Mode | Future checks | Local ready | Remote ready | ns/turn | ns/ready | ns/send | Max pass µs | Max gap ms | Gaps ≥250 µs | Peak inbox |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 | control | 0 | 0 | 0 | 26 | – | – | 414.3 | 1.793 | 66 | 10 |
| 3 | scan | 368,147 | 25,546 | 5,862 | 80 | 50 | – | 10497.5 | 14.273 | 420 | 7 |
| 4 | collect | 180,189 | 25,532 | 4,129 | 54 | 114 | – | 248.8 | 0.742 | 31 | 10 |
| 5 | send | 444,378 | 25,537 | 5,452 | 188 | 6977 | 6707 | 4972.1 | 10.826 | 238 | 13 |
| 8 | send | 257,514 | 25,535 | 4,490 | 162 | 5674 | 5563 | 1063.7 | 2.450 | 55 | 12 |
| 9 | collect | 130,690 | 25,534 | 3,942 | 51 | 103 | – | 30.0 | 0.397 | 25 | 3 |
| 10 | scan | 1,033,855 | 25,538 | 9,009 | 128 | 120 | – | 35293.4 | 71.942 | 745 | 15 |
| 11 | control | 0 | 0 | 0 | 26 | – | – | 924.5 | 9.121 | 110 | 13 |

## At 4,000 requests per second

[Archived results](results/docker-reply-mild.jsonl)

| Run | Mode | GET p99 ms | Dispatch p99 ms | GET RTT p99 ms | SET p99 ms | Prior reply share | Late GETs | Missed seconds | Peak backlog |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | plain | 0.248 | 0.000 | 0.242 | 0.410 | 0.00% | 202 | 1 | 0 |
| 2 | control | 1.880 | 0.013 | 0.655 | 2.093 | 68.49% | 469 | 4 | 0 |
| 3 | scan | 147.063 | 144.179 | 2.023 | 152.306 | 99.65% | 1,510 | 2 | 12 |
| 4 | collect | 1.958 | 0.073 | 1.159 | 2.089 | 44.97% | 545 | 3 | 0 |
| 5 | send | 0.130 | 0.000 | 0.126 | 0.218 | 35.11% | 93 | 1 | 0 |
| 6 | early | 2.417 | 0.190 | 0.967 | 3.465 | 89.04% | 488 | 2 | 1 |
| 7 | early | 0.428 | 0.001 | 0.350 | 0.672 | 23.46% | 263 | 1 | 0 |
| 8 | send | 0.771 | 0.017 | 0.393 | 0.694 | 75.44% | 395 | 3 | 1 |
| 9 | collect | 0.276 | 0.000 | 0.272 | 0.471 | 5.67% | 260 | 2 | 0 |
| 10 | scan | 0.134 | 0.012 | 0.128 | 0.192 | 4.69% | 39 | 0 | 0 |
| 11 | control | 0.136 | 0.000 | 0.135 | 0.206 | 5.06% | 52 | 0 | 0 |
| 12 | plain | 0.816 | 0.026 | 0.343 | 0.999 | 79.83% | 337 | 2 | 0 |

| Run | Mode | Future checks | Local ready | Remote ready | ns/turn | ns/ready | ns/send | Max pass µs | Max gap ms | Gaps ≥250 µs | Peak inbox |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 | control | 0 | 0 | 0 | 26 | – | – | 47.9 | 11.827 | 56 | 8 |
| 3 | scan | 180,061 | 7,859 | 931 | 163 | 870 | – | 26478.9 | 50.054 | 222 | 8 |
| 4 | collect | 98,585 | 7,861 | 457 | 62 | 131 | – | 2234.5 | 7.936 | 93 | 9 |
| 5 | send | 39,195 | 7,862 | 328 | 138 | 6291 | 6238 | 192.8 | 2.931 | 40 | 4 |
| 8 | send | 90,438 | 7,861 | 399 | 162 | 7439 | 7371 | 3211.7 | 8.134 | 56 | 5 |
| 9 | collect | 37,580 | 7,861 | 352 | 51 | 69 | – | 169.2 | 1.835 | 46 | 3 |
| 10 | scan | 34,159 | 7,862 | 286 | 49 | 38 | – | 24.1 | 0.377 | 28 | 4 |
| 11 | control | 0 | 0 | 0 | 25 | – | – | 45.4 | 0.900 | 29 | 2 |

## Reproduction and checks

Use the [allocator image](allocator.md#reproduce) with at least 12 guest CPUs. Both suites use loopback and disposable memory. Leave the test sources unchanged until both runs exit.

```sh
set -eu
out=$(mktemp -d)
for suite in socket-pass socket-mild reply-pass-disconnect
do
    docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
        towerdb-allocator bash /src/ci/stall.sh "$suite"
done
python3 -B ci/reply_pass.py --collect "$out" > "$out/pass.jsonl"
python3 -B ci/reply_pass.py --collect "$out" --light > "$out/mild.jsonl"
python3 -B ci/reply_pass.py --results "$out/pass.jsonl"
python3 -B ci/reply_pass.py --results "$out/mild.jsonl"
python3 -B tests/reply_pass_results.py
```

The [report](../ci/reply_pass.py) checks the order, workload, version digest, cold restart, phase timings, trace flags and bounds on work. The [archive tests](../tests/reply_pass_results.py) replay the tables and corrupt individual fields. The [TLS tests](../tests/native_tls.py) cover both futures and reusable slots, slow readers, ordered pipelines, large arrays, restarts and invalid flag combinations. The [slot tests](../tests/reply_slots.cpp) cover repeated readiness checks, publication and the 250 µs boundary.

The [disconnect test](../tests/reply_loans.py) pauses its private target during a forwarded GET. In each mode that scans sockets, the test observes the readiness count advance on the stalled connection before resetting that socket. A separate connection must still answer PING. The test resumes the target, checks that a new connection receives its own values and reopens the data with ordinary replies. It runs all four modes with both reply mechanisms.
