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

Two additional protocol tests completed their restart scans but failed the timing checks. The first used the same GF window. At 6.030 s in F the observer counted only 1,062 of the 2,700 expected first-half SETs. The final first-half reply arrived at 9.541 s. A subsequent FG trial recorded all 16 seconds. Its F controller sample ended at 10.096 s, after both the 10 s cutoff and the final read-only reply. G had 2,311 SETs at its first sample. Neither pair qualifies. Only eligible comparisons have archived request files.

### Recording target polling gaps

A [third pair](results/reclaim-reads/live-pair-target) used the loopback coordinator with a [single-core target monitor](../ci/target_watch.c) on CPU 1. These are separate runs from the two comparisons above. Both passed storage accounting and all 32,000 restart checks. All 32 seconds missed the GET p99 goal. Scheduled GET p99 for the full runs was 71.959 ms in G and 1,249.903 ms in F.

The target and server share a Linux monotonic clock. We can intersect intervals on that clock even when the client runs elsewhere. The monitor records gaps of at least 250 µs between its poll callbacks. A gap can include other work on the target core. It gives no direct measure of device service time. Thread CPU samples bracket each full gap. Subtract that upper bound from the overlap with a request, clamp each result at zero and sum. The result is a conservative lower bound on time off CPU as accounted by this guest. A zero bound is inconclusive.

The fourth table counts GET data stages lasting at least 250 µs. The next columns count how many overlapped at least 250 µs of target gaps or demonstrable time off CPU. The last four columns describe the longest such read per trial. The fifth table follows the longest server operation on the client queue ending at the peak scheduled GET. Queue time is the interval from local admission or inbox removal until the owner started the command. Active SET time counts the union of captured SET intervals on that owner from issue to result readiness. A grouped publication is counted once. These intervals can overlap target gaps.

| Trial | Threshold | Late GETs | Prior wait | Own time | Server | Data | SET head | GET head | Clipped |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 250 µs | 9,743 | 2,129 | 9,358 | 6,271 | 3,073 | 315 | 9,428 | 0 |
| 1-G | 47.186 ms | 410 | 326 | 6 | 2 | 1 | 78 | 332 | 0 |
| 2-F | 250 µs | 13,581 | 5,405 | 12,746 | 8,528 | 4,765 | 21 | 13,560 | 0 |
| 2-F | 47.186 ms | 4,337 | 4,291 | 154 | 116 | 65 | 0 | 4,337 | 0 |

| Trial | Peak slot | Commands | SETs | Carry | Dispatch | Round trips | Span | Peak GET | Server | Data |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 32111 | 10 | 2 | 0.000 | 33.939 | 122.966 | 60.000 | 96.905 | 114.928 | 77.768 |
| 2-F | 30287 | 19 | 3 | 0.000 | 5.959 | 1461.908 | 120.000 | 1347.867 | 1416.091 | 168.718 |

| Trial | Queues with a long GET | All 20 reads in flight (ms) | Reads per owner | Long at overlap | Long behind |
|---|---:|---:|---|---:|---:|
| 1-G | 38 | 0.117 | 7, 7, 4, 2 | 0 | 35 |
| 2-F | 40 | 2.771 | 4, 7, 3, 6 | 0 | 0 |

| Trial | Slow reads | Target gaps | Target off CPU | Peak slot | Data ms | Gaps ms | Off CPU ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 3,073 | 1,941 | 1 | 31940 | 63.359 | 62.890 | 0.000 |
| 2-F | 4,765 | 3,280 | 9 | 30170 | 418.946 | 418.896 | 158.915 |

| Trial | Request on peak path | Owner | Queue ms | Overlapping SETs | Active SET ms | Gaps ms | Off CPU ms |
|---|---|---:|---:|---:|---:|---:|---:|
| 1-G | GET 32011 | 2 | 0.002 | 1 | 0.002 | 0.002 | 0.000 |
| 2-F | GET 30087 | 1 | 963.056 | 2 | 636.288 | 948.447 | 158.955 |

In F, **4,291 of 4,337** long GETs had already waited at least 47.186 ms for the previous reply. The longest read, slot 30,170, took 418.946 ms from submission through callback. It overlapped 418.896 ms of target polling gaps, including a single overlap of 351.063 ms. At least 158.915 ms of the overlap accrued outside the target thread's recorded CPU time.

The peak scheduled GET was a different request, slot 30,287. Earlier on that connection, GET 30,087 waited **963.056 ms** for owner 1 to start it. Two SETs, 30,102 and 30,096, were active on that owner for a combined 636.288 ms of the wait. Target gaps overlapped 948.447 ms of the wait. This shows how the client queue grew during a server delay. It does not establish which work blocked the GET or explain the original PCIe run. The target here runs in software.

An earlier direct FG comparison with the monitor failed. F showed 1,364 of the required 2,700 SETs at the first sample. Both scans passed. The largest measured F read took 94.432 ms including 93.423 ms overlapping target gaps. Keep that observation outside the qualified pair. Only the qualified pair has archived polling data.

To replay the qualified pair use `python3 -B ci/live_pair_report.py docs/results/reclaim-reads/live-pair-target GF`. Use `--json` to see the individual slots. To run it in the isolated SPDK container, build the test target as in [the existing harness](../ci/stall.sh). Run from the TowerDB build directory with its own disposable scratch storage.

```sh
build_dir=$PWD
(
  cd /opt/spdk/app/nvmf_tgt &&
  cp /src/ci/target_watch.c . &&
  make APP=tower_target C_SRCS=target_watch.c -j2 &&
  cp tower_target "$build_dir/"
)
python3 -B /src/ci/live_hosts.py loopback /out/watched --order GF --window 6 11 --capture-target
python3 -B /src/ci/live_pair_report.py /out/watched GF
```

For two hosts, supply `--capture-target` to both roles. Only the server runs the monitor. The local subprocess runner accepts the same flag with `--capture-stages`. It writes a capped `poller.bin.gz` recording and a hash of its uncompressed content. Replay checks the target core and clock coverage, monotonic times, loss count and hash. An overflow or missing observation invalidates the comparison.

## How much can shorter queues recover?

**Queue scheduling alone has limited room in these recordings.** In the slowest monitored capture, 4,337 GETs reached the [original SSD threshold](remote-ssd.md#what-caused-the-47-ms-tail). An optimistic replay that erased every GET and SET wait on the owning reactor still left 3,549 there. Removing the part of each server request overlapping long target polling gaps instead left 360. Removing only client worker gaps left 3,308. The same pause can affect all three, so these reductions cannot be added.

Even making every round trip instantaneous left five of six captures above the 250 µs goal. The remaining delay came from client dispatch and the resulting backlog. Removing observed worker gaps from that dispatch cost too left three of six over budget. Separate the client and storage target before adjusting the server queue again. Repeat with uninstrumented controls and exclude shared CPU placement. These results apply to the shared Linux guest. The original PCIe incident lacks the timing needed for this test.

### What the replay changes

The [replay](../ci/live_queue_replay.py) keeps each request's original due time. A lane starts a command at the later of that time and the recomputed prior completion. It then pays the measured dispatch cost after the lane became free, plus the reduced round trip. The first command keeps the actual prior completion from outside the capture. All 120 lanes across these six captures started without a backlog. Every baseline completion must match the recording exactly. Both SETs and GETs contribute to the next command's wait.

Each row starts over from the original recording. Times and counts cover 17,100 GETs per arm in seconds 6 through 11, with 900 SETs in the same interval. The 47.186 ms heading abbreviates 47,185,920 ns. The p99 uses the client's histogram rounding. Deadline counts use unrounded durations.

- **Queue** runs from arrival at the owner through issue. It excludes time in the forwarding inbox. The probe case removes only the intersection with recorded overwrite checks on that owner. Overlapping checks count once. Even GETs that cannot safely move receive this reduction. Unrecorded work at the window edges gets no credit. The [live scheduling experiment](probe-scan.md) tests what the server can actually advance.
- **Service** runs from admission through reply readiness. It includes the queue, storage and forwarding to the owner. It excludes the return trip to the socket, the socket send and client verification. The target case removes only intersections of service with recorded target gaps of at least 250 µs. A target gap can include useful work. This measures overlap, irrespective of which operation was waiting for storage.
- **Client worker gaps** remove the recorded gaps of at least 250 µs on the responsible client poller, clipped to the command's dispatch and round trip. The client keeps only the longest gap per captured completion. The last row removes the entire round trip and clips worker gaps to dispatch alone.
- **Clock bounds** use [the existing constraints](../ci/get_bounds.py) from every request. A send must precede admission, and readiness must precede client completion. The clocks may differ in rate by 5%. For a server interval of length D the replay deducts at most 1.05 × D rounded up. The remaining round trip also has to cover the minimum time outside service plus 95% of the retained service rounded down. These favorable per-request bounds need not be attainable together.

A faster command can release every later command on its lane sooner. The model keeps the other observed costs fixed, including dispatch delays. A real change could alter batching, CPU scheduling, poll frequency and device contention. The numbers describe the sensitivity of these queues to the selected intervals.

### Replay with the target monitor

| Trial | Removed | GET p99 ms | ≥250 µs | ≥47.186 ms |
|---|---|---:|---:|---:|
| 1-G | None | 64.684 | 9,743 | 410 |
| 1-G | GET queue during probes | 63.177 | 9,739 | 380 |
| 1-G | All GET queues | 58.786 | 9,656 | 295 |
| 1-G | All GET and SET queues | 53.084 | 9,620 | 225 |
| 1-G | Target gaps during service | 14.729 | 9,329 | 0 |
| 1-G | Client worker gaps | 17.826 | 9,302 | 0 |
| 1-G | All service | 12.403 | 6,678 | 0 |
| 1-G | All round trips | 6.234 | 1,567 | 0 |
| 1-G | Round trips and dispatch gaps | 0.538 | 451 | 0 |
| 2-F | None | 1283.457 | 13,581 | 4,337 |
| 2-F | GET queue during probes | 1249.903 | 13,581 | 4,337 |
| 2-F | All GET queues | 1205.862 | 13,385 | 3,780 |
| 2-F | All GET and SET queues | 969.933 | 13,345 | 3,549 |
| 2-F | Target gaps during service | 76.677 | 12,453 | 360 |
| 2-F | Client worker gaps | 681.574 | 13,158 | 3,308 |
| 2-F | All service | 60.359 | 8,915 | 227 |
| 2-F | All round trips | 4.325 | 2,391 | 0 |
| 2-F | Round trips and dispatch gaps | 0.803 | 1,213 | 0 |

<details>
<summary>Direct and loopback replays without the target monitor</summary>

#### Direct

| Trial | Removed | GET p99 ms | ≥250 µs | ≥47.186 ms |
|---|---|---:|---:|---:|
| 1-G | None | 5.825 | 2,433 | 0 |
| 1-G | GET queue during probes | 5.825 | 2,433 | 0 |
| 1-G | All GET queues | 5.612 | 2,401 | 0 |
| 1-G | All GET and SET queues | 5.612 | 2,400 | 0 |
| 1-G | Client worker gaps | 2.232 | 2,352 | 0 |
| 1-G | All service | 3.031 | 983 | 0 |
| 1-G | All round trips | 0.225 | 166 | 0 |
| 1-G | Round trips and dispatch gaps | 0.069 | 50 | 0 |
| 2-F | None | 47.972 | 8,604 | 194 |
| 2-F | GET queue during probes | 47.972 | 8,600 | 194 |
| 2-F | All GET queues | 46.662 | 8,524 | 162 |
| 2-F | All GET and SET queues | 46.662 | 8,516 | 162 |
| 2-F | Client worker gaps | 19.857 | 8,326 | 0 |
| 2-F | All service | 23.265 | 5,579 | 13 |
| 2-F | All round trips | 7.873 | 1,400 | 0 |
| 2-F | Round trips and dispatch gaps | 0.480 | 689 | 0 |

#### Loopback

| Trial | Removed | GET p99 ms | ≥250 µs | ≥47.186 ms |
|---|---|---:|---:|---:|
| 1-G | None | 11.387 | 7,995 | 0 |
| 1-G | GET queue during probes | 11.256 | 7,994 | 0 |
| 1-G | All GET queues | 10.764 | 7,924 | 0 |
| 1-G | All GET and SET queues | 10.650 | 7,922 | 0 |
| 1-G | Client worker gaps | 5.489 | 7,698 | 0 |
| 1-G | All service | 6.660 | 4,515 | 0 |
| 1-G | All round trips | 2.417 | 682 | 0 |
| 1-G | Round trips and dispatch gaps | 0.240 | 161 | 0 |
| 2-F | None | 3.809 | 2,804 | 0 |
| 2-F | GET queue during probes | 3.809 | 2,804 | 0 |
| 2-F | All GET queues | 3.465 | 2,764 | 0 |
| 2-F | All GET and SET queues | 3.465 | 2,763 | 0 |
| 2-F | Client worker gaps | 2.335 | 2,761 | 0 |
| 2-F | All service | 1.907 | 1,234 | 0 |
| 2-F | All round trips | 0.276 | 184 | 0 |
| 2-F | Round trips and dispatch gaps | 0.115 | 52 | 0 |

</details>

The [dispatch report](client-cpu.md) separates a lane waiting for preparation from one waiting to send a ready command. New recordings can also bound client worker CPU time.

## Replay the checked-in evidence

Use Python 3.11 or later from the repository root.

```sh
python3 -B ci/live_pair_report.py docs/results/reclaim-reads/live-pair GF
python3 -B ci/live_pair_report.py docs/results/reclaim-reads/live-pair-loopback GF
python3 -B ci/live_pair.py docs/results/reclaim-reads/live-pair/2-F
python3 -B tests/live_pair_test.py
python3 -B ci/live_queue_replay.py docs/results/reclaim-reads/live-pair GF
python3 -B ci/live_queue_replay.py docs/results/reclaim-reads/live-pair-loopback GF
python3 -B ci/live_queue_replay.py docs/results/reclaim-reads/live-pair-target GF
python3 -B tests/live_queue_replay_test.py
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
