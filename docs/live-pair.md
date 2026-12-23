# Matching client latency to server work

A GET can miss its deadline before its socket is free. To find out what happened on that socket, the [client](../tools/latency.cpp) and [server](../src/request_trace.hpp) record the **same scheduled requests**. The [replay](../ci/live_pair_report.py) follows each queue back through GETs and SETs. It uses each machine's own elapsed time. This applies the [Redpanda review](redpanda.md) recommendation to bound diagnostic work and examine delay at each stage.

## Results on a shared Linux guest

The [direct comparison](results/reclaim-reads/live-pair) and the [loopback comparison](results/reclaim-reads/live-pair-loopback) each passed the schedule, storage accounting and restart checks. **All 64 one-second windows missed the 250 µs GET p99 target.** These four runs used four native owners with file-backed SPDK NVMe/TCP on tmpfs in a shared Linux guest. Both client arrangements used mutual TLS. The direct comparison ran the client as a local subprocess. Loopback used the new two-host protocol on the same kernel.

Each trial started with the last 16,000 eight-byte IDs below 100 billion. Each ran 3,000 commands/s on 20 connections for 16 seconds. The two six-second mixed periods used 85% GET and 15% SET. The middle four seconds used GET only. The server accepted all 5,400 durable SETs per trial. Each cold scan checked 15,661 present and 339 absent records after stopping both processes. This fixture tests full 8 KiB values, expiry and cleanup at small scale.

The tables cover **seconds 6 through 11**. That includes 17,100 GETs and 900 SETs per trial. G prepares values on another CPU and F prepares them inline. The second threshold is 47,185,920 ns, the bottom of the [original SSD p99 bin](ssd-waits.md).

* Prior wait counts GETs whose preceding reply on that connection had already consumed the threshold. Own time runs from the later of scheduled arrival and preceding completion through verification of this GET.
* Server counts admission through the return from sending the reply. Data counts submission through the read callback, including time waiting for polling. These columns refer to this GET, even if an earlier request held it up. They overlap and cannot be added.
* The last three columns partition late GETs by the first request in each unbroken queue. A clipped queue was already busy at the recording boundary. A GET that starts on a free lane heads its own queue.
* The second table shows the queue ending at the slowest captured GET. All durations are milliseconds. Carry plus dispatch plus round trips less the scheduled span reproduces the peak time before rounding. The last two columns separately sum server observations over those same requests, including any SETs.

* The third table counts distinct queues with a GET at or above the SSD threshold. It also shows the longest interval when all 20 lanes had simultaneous reads between submission and callback on the server. The last columns count long GETs in that group and on the same lanes behind them, stopping at the next free slot. This measures association with a stalled queue.

### Direct comparison

| Trial | Threshold | Late GETs | Prior wait | Own time | Server | Data | SET head | GET head | Clipped |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 250 µs | 2,433 | 147 | 2,369 | 971 | 260 | 9 | 2,424 | 0 |
| 1-G | 47.186 ms | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2-F | 250 µs | 8,604 | 2,141 | 8,399 | 4,992 | 2,234 | 42 | 8,562 | 0 |
| 2-F | 47.186 ms | 194 | 79 | 41 | 14 | 4 | 0 | 194 | 0 |

| Trial | Peak slot | Commands | SETs | Carry | Dispatch | Round trips | Span | Peak GET | Server | Data |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 25619 | 2 | 0 | 0.000 | 8.009 | 19.652 | 6.667 | 20.995 | 9.952 | 0.212 |
| 2-F | 24070 | 5 | 0 | 0.000 | 15.938 | 79.502 | 26.667 | 68.773 | 50.583 | 48.028 |

| Trial | Queues with a long GET | All 20 reads in flight (ms) | Reads per owner | Long at overlap | Long behind |
|---|---:|---:|---|---:|---:|
| 1-G | 0 | 0 | — | — | — |
| 2-F | 67 | 45.589 | 5, 5, 6, 4 | 20 | 78 |

The inline run had 194 GETs at or above the SSD threshold. They belonged to 67 queues, each starting with a GET. In one burst, all 20 sockets had an outstanding read for the same **45.589 ms** across all four owners. All 20 of those GETs and another 78 behind them reached the threshold. This one group includes 98 of the 194 long reads. None of the three other captures had a common interval across all 20 lanes.

Four of the 194 GETs reached that threshold in the data stage. The slowest GET was slot 24,070, the last of five GETs on its lane. Its own submission through callback took 46.837 ms. A delay at this point can include the owner, target and guest scheduler. This test cannot separate those causes or identify the trigger for the [seven earlier SSD bursts](remote-ssd.md#what-caused-the-47-ms-tail).

### Loopback protocol comparison

| Trial | Threshold | Late GETs | Prior wait | Own time | Server | Data | SET head | GET head | Clipped |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 250 µs | 7,995 | 417 | 7,859 | 4,028 | 1,222 | 12 | 7,983 | 0 |
| 1-G | 47.186 ms | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2-F | 250 µs | 2,804 | 97 | 2,795 | 1,175 | 338 | 3 | 2,801 | 0 |
| 2-F | 47.186 ms | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

| Trial | Peak slot | Commands | SETs | Carry | Dispatch | Round trips | Span | Peak GET | Server | Data |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 27544 | 1 | 0 | 0.000 | 0.001 | 22.949 | 0.000 | 22.950 | 18.002 | 9.851 |
| 2-F | 19609 | 2 | 0 | 0.000 | 1.520 | 37.277 | 6.667 | 32.130 | 27.704 | 0.221 |

| Trial | Queues with a long GET | All 20 reads in flight (ms) | Reads per owner | Long at overlap | Long behind |
|---|---:|---:|---|---:|---:|
| 1-G | 0 | 0 | — | — | — |
| 2-F | 0 | 0 | — | — | — |

The relative order of the prepared and inline clients reversed in this capture. Keep the existing defaults. These trials lack an uninstrumented control and share the host with other work.

### Rejected comparisons

Two additional protocol tests completed their restart scans but failed the timing checks. The first used the same GF window. At 6.030 s in F the observer counted only 1,062 of the 2,700 expected first-half SETs. The final first-half reply arrived at 9.541 s. A subsequent FG trial recorded all 16 seconds. Its F controller sample ended at 10.096 s, after both the 10 s cutoff and the final read-only reply. G had 2,311 SETs at its first sample. Neither pair qualifies. Only the two eligible comparisons have archived request files.

## Replay the checked-in evidence

Use Python 3.11 or later from the repository root.

```sh
python3 -B ci/live_pair_report.py docs/results/reclaim-reads/live-pair GF
python3 -B ci/live_pair_report.py docs/results/reclaim-reads/live-pair-loopback GF
python3 -B ci/live_pair.py docs/results/reclaim-reads/live-pair/2-F
python3 -B tests/live_pair_test.py
```

The comparison report checks every arm, including unrecorded controls, with the [read interval verifier](../ci/read_interval.py). Add `--json` for the longest server operation on each peak path. The single-directory command checks just the joined capture and returns the first late GET in schedule order and the slowest late GET in each selected second. It cannot establish comparison eligibility.

## Run the diagnostic

Use an isolated Linux [SPDK fixture](idle-drain.md#reproduce) in its build directory with fresh output paths and room for two image sets. For the direct run and loopback protocol test use

```sh
python3 -B /src/ci/live_churn_trial.py /out/direct --count 16000 \
  --seconds 16 --read-seconds 4 --rate 3000 --reopen-pct 95 \
  --compare-cleaning GF --settle-cleaning --capture-window 6 11 --capture-stages
python3 -B /src/ci/live_hosts.py loopback /out/loop --order GF --window 6 11
python3 -B /src/ci/live_pair_report.py /out/loop GF
```

For two Linux hosts, run the following commands from their respective build directories. Use the same revision and plan, a private IPv4 endpoint, disposable data and a dedicated test PKI. Permit only the client to reach server TCP ports 6502 and 6590. The client needs the TLS-enabled latency binary and Python dependencies. The server also runs its own loader and restart verifier. Each needs `server-ca.crt`, `client.crt`, `client.key` and the same fresh test-only `TOWER_PASSWORD` supplied privately. The server additionally needs `server.pem` and `client-ca.crt`. Keep signing keys off both hosts. The certificate must cover the name used on both machines. Here `tower-test` resolves to the server's private address.

```sh
# Server
python3 -B /src/ci/live_hosts.py server /out/paired --host tower-test \
  --certs /private/pki --fixture pilot --order GF --window 6 11
# Client
python3 -B /src/ci/live_hosts.py client /out/paired --host tower-test \
  --certs /private/pki --fixture pilot --order GF --window 6 11
# Server, after both roles finish
python3 -B /src/ci/live_pair_report.py /out/paired GF
```

The [coordinator](../ci/live_hosts.py) compares salted Linux boot identifiers to reject same-kernel peers and requires three separate client cores. It exchanges the disposable dataset seed over a separate mutual TLS control socket. The client keeps its own private fixture journal. Never publish that journal, the seed or credentials. The client timestamps INFO and bounds the controller query on its own monotonic clock. Transfer of the stream and capture starts after the measured run. A lost connection or missing receipt invalidates the pair. Check both outputs for failure evidence before discarding the private fixture.

For the [second 67 experiment](live-payloads.md#the-burst-in-second-67), use `--fixture million --order FGGFGFFG --window 66 68 --even-pairs` on both hosts. This runs at 16,000/s with a 30-second read-only pause. Only pairs two and four are recorded. Use `--fixture span --window 36 38` for a shorter 70-second trial at the same rate with 16,000 keys. Neither option establishes physical SSD performance.

## How request matching works

The existing [capture format](live-capture.md) supplies the client receipt. With `--capture-stages`, the client registers one-based lane IDs using the existing authenticated trace command before measurement. The Linux server takes `--request-watch-first-round` with `--trace-owners` and a separate sealed `--request-watch-fd`. Each round contains 20 requests. A window beginning at second S starts at round `(S - 1) * rate / 20`. File length determines the number of complete rounds. Each selected server row uses 152 bytes. The limit is 262,144 requests. No record is reserved outside the window.

[Replay](../ci/live_pair.py) derives the absolute zero-based slot from the sequence and lane, checks the owner against the workload permutation and validates all stage ordering, including both durable flushes. A per-lane predecessor can cross a second boundary. A queue that starts before the selected range retains its measured carry. The replay checks the hashes and per-second counts against the stored receipts. It never subtracts a timestamp on one host from a timestamp on another. The [regression test](../tests/live_pair_test.py) moves the server epoch by 100 million seconds, reverses the server rows and requires the same elapsed times.
