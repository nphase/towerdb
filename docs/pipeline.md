# Pipelining scheduled Redis commands on twenty connections

**Keep serial dispatch as the baseline.** On Linux, a window of four reduced the count of GETs taking at least 250 µs by 44.6% across four runs, from 69,705 to 38,640. It improved scheduled GET p99 in three of four comparisons. Its best p99 was 1.341 ms. A window of sixteen had more late GETs than four. Across the Docker Desktop port, the direction of the change reversed between runs.

All **5,184,000 commands** completed in the 32 mutual TLS trials, including **777,600 durable SETs**. All 250,240 checks of final key states passed after killing the server and reopening the target. None of the runs reached the 250 µs GET p99 target. The experiment changes client behavior only.

## What the client changes

The [latency client](../tools/latency.cpp) already schedules requests independently of the reply rate. The ordinary worker can only send a request when the last reply on its socket has been verified. When the workload falls behind, this serializes network round trips for unrelated keys.

With [bounded pipelining](../tools/request_pipeline.hpp), a worker can send another command as soon as it is due and the number of outstanding commands is below the configured depth. A visit performs at most one nonblocking I/O call. There is no timer to fill a batch. A socket with no command due keeps reading. Writes finish in order, and only the oldest exchange consumes a reply. A full window must release a slot before another send. Every command keeps its original arrival time.

The worker allocates one ring of request and reply buffers per socket, with 1–16 slots. The timed workload uses 20 sockets, so at depth 16 it has at most 320 outstanding commands. A slot owns its command bytes through a partial write or [TLS retry](https://docs.openssl.org/3.5/man3/SSL_get_error/). The [reader](../tools/latency_connection.hpp) limits a possible expiry response to the shortest remaining RESP2 null frame until it can distinguish a hit. This prevents a short null reply from consuming the next response in the same TCP read.

Only an accepted SET changes the expected version. When a GET reaches the front, the worker updates its expected bytes if an earlier SET was acknowledged after preparation. It checks the full value or a valid miss under the [expiry rules](cycle.md). A refusal is recorded against its own slot and leaves the previous version in force. The [controlled peer test](../tests/request_pipeline.py) withholds every reply until the window fills, fragments null responses, combines replies and refuses four writes. It checks command bytes, credit limits, ledger versions and the client's nonzero exit on refusal.

## Comparison

Each primary [trial](../ci/pipeline_trial.py) used 20 persistent mutual TLS connections with AUTH and two polling workers. In 12 seconds it scheduled 163,200 GETs and 28,800 durable SETs at 16,000 operations/s. The [versioned workload](cycle.md) pairs 8, 64 and 256 byte keys with 1, 4 and 8 KiB values. Selected SETs use a 100 ms expiry. Every key stays on its original socket. No reads or writes are reordered by key, dropped on overload or removed from the tail.

Each run started with a fresh 64 MiB SPDK RAM target served over NVMe/TCP in an ARM64 Docker Desktop guest. Four native storage owners used asynchronous reads at depth eight, no value cache, a group limit of eight, both commit barriers, the 93% ring cleaning threshold and a 250 µs active poll window. The server processed commands in order on each connection with the extra [GET completion check](get-poll.md) disabled.

**Serial** is the unchanged one-at-a-time client path. **1** exercises the new ring with the same limit. **4** and **16** allow overlap. All runs recorded client timestamps after the timed workload. GET and SET p99 start at scheduled arrival. Send measures delay to first dispatch and RTT runs from dispatch to verification. Peak is the largest number of outstanding operations on one socket. Overlapped counts sends made before the preceding reply was verified. Late GETs took at least 250 µs. Backlog counts unfinished operations at 12 seconds and drain measures the additional time to complete them.

### Linux client in the server guest

The target used CPU 1, the owners used CPUs 2, 4, 6 and 8 and the client workers shared CPUs 10 and 11. CPU 12 recorded its own progress. Spare gaps sum pauses of at least 1 ms during each offered window. The driver alternated [two scheduled positions](guest-period.md) 30 seconds apart. The order of the settings reversed in the second half. Compare the same half and position, such as runs 1 and 5, or 8 and 4.

| Run | Window | Spare gaps ms | Peak | Overlapped | GET p99 ms | Send p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Backlog | Drain ms | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Serial | 335.911 | 1 | 0 | 162.791 | 161.219 | 3.518 | 162.791 | 31,439 | 2,455 | 211.910 | 7,820 |
| 2 | 16 | 234.996 | 16 | 8,643 | 41.157 | 24.412 | 11.944 | 42.074 | 15,230 | 4 | 0.161 | 7,820 |
| 3 | 1 | 106.795 | 1 | 0 | 36.766 | 35.717 | 1.477 | 37.159 | 15,182 | 1 | 0.004 | 7,820 |
| 4 | 4 | 149.561 | 4 | 8,012 | 18.481 | 13.713 | 4.383 | 19.399 | 12,777 | 144 | 10.659 | 7,820 |
| 5 | 4 | 33.265 | 4 | 2,210 | 1.341 | 0.113 | 1.120 | 1.917 | 6,808 | 24 | 1.036 | 7,820 |
| 6 | 1 | 201.038 | 1 | 0 | 72.745 | 71.827 | 1.163 | 73.794 | 13,861 | 1 | 0.168 | 7,820 |
| 7 | 16 | 111.391 | 16 | 7,894 | 6.693 | 0.422 | 6.111 | 7.217 | 13,190 | 61 | 5.644 | 7,820 |
| 8 | Serial | 125.821 | 1 | 0 | 43.909 | 42.926 | 0.842 | 44.761 | 10,312 | 0 | 0.000 | 7,820 |
| 9 | 16 | 69.756 | 16 | 2,958 | 2.216 | 0.115 | 1.812 | 2.609 | 6,882 | 1 | 0.047 | 7,820 |
| 10 | Serial | 322.257 | 1 | 0 | 71.434 | 70.386 | 2.458 | 72.090 | 21,967 | 3 | 0.451 | 7,820 |
| 11 | 4 | 88.458 | 4 | 5,309 | 18.121 | 13.533 | 3.170 | 18.809 | 8,935 | 1 | 0.007 | 7,820 |
| 12 | 1 | 287.411 | 1 | 0 | 62.915 | 62.063 | 2.109 | 63.570 | 22,940 | 0 | 0.000 | 7,820 |
| 13 | 1 | 129.738 | 1 | 0 | 6.849 | 5.890 | 1.608 | 7.545 | 14,114 | 0 | 0.000 | 7,820 |
| 14 | 4 | 156.094 | 4 | 6,560 | 66.650 | 61.997 | 2.949 | 68.551 | 10,120 | 0 | 0.000 | 7,820 |
| 15 | Serial | 36.483 | 1 | 0 | 1.849 | 0.970 | 0.529 | 2.404 | 5,987 | 0 | 0.000 | 7,820 |
| 16 | 16 | 347.314 | 16 | 14,958 | 78.512 | 58.589 | 18.776 | 78.774 | 19,513 | 85 | 1.603 | 7,820 |

The apparent improvement at depth four is sensitive to scheduling. For example, run 5 recorded only 33 ms of spare gaps against 336 ms in run 1. At the same position in the second half, run 11 lost to serial run 15. The guest provides no independent control over physical CPU availability.

### macOS client across the Docker Desktop port

The same Linux server binary served a native macOS client through a loopback-only port with mutual TLS. Each half ran the settings in opposite order. The client and server use separate kernels on one physical machine. All latency durations come from the client. This comparison also changes the socket path and client build. It cannot isolate a guest scheduling cost.

| Run | Window | By 12 s | Peak | Overlapped | GET p99 ms | Send p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Backlog | Drain ms | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Serial | 121,731 | 1 | 0 | 7650.410 | 7650.410 | 8.102 | 7650.410 | 163,200 | 70,269 | 7732.644 | 7,820 |
| 2 | 1 | 100,010 | 1 | 0 | 10636.755 | 10636.755 | 9.601 | 10636.755 | 163,200 | 91,990 | 10756.413 | 7,820 |
| 3 | 4 | 134,037 | 4 | 191,329 | 5200.937 | 5200.937 | 22.381 | 5200.937 | 163,200 | 57,963 | 5180.149 | 7,820 |
| 4 | 16 | 97,393 | 16 | 191,352 | 9311.355 | 9294.578 | 173.539 | 9311.355 | 163,200 | 94,607 | 9229.685 | 7,820 |
| 5 | 16 | 140,014 | 16 | 191,980 | 3972.006 | 3955.229 | 69.206 | 3972.006 | 163,200 | 51,986 | 3886.822 | 7,820 |
| 6 | 4 | 86,567 | 4 | 191,578 | 12901.679 | 12884.902 | 41.288 | 12901.679 | 163,200 | 105,433 | 12930.469 | 7,820 |
| 7 | 1 | 98,329 | 1 | 0 | 10317.988 | 10317.988 | 9.748 | 10317.988 | 163,200 | 93,671 | 10425.198 | 7,820 |
| 8 | Serial | 99,437 | 1 | 0 | 10150.216 | 10150.216 | 9.454 | 10150.216 | 163,200 | 92,563 | 10262.401 | 7,820 |

At 16,000 commands/s even the best run had 51,986 commands left after 12 seconds. The serial runs needed another 7.73 and 10.26 seconds to finish. Nearly every send at depths four and sixteen overlapped a previous reply. A deeper pipeline placed more of the delay inside the round trip. The 16-command window had GET RTT p99s of 173.54 and 69.21 ms.

### Lower arrival rates on macOS

These eight additional runs used the same builds, preload, 20 connections and 12-second duration. Each rate has two ordinary runs and two runs at depth four. Peak backlog is the largest count observed at a one-second boundary. A shorter pause within a second can escape this measure.

| Run | Rate | Window | GET p50 ms | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Overlapped | Peak backlog | End backlog | Drain ms | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4,000 | Serial | 0.778 | 73.531 | 8.962 | 72.745 | 40,800 | 0 | 3 | 3 | 0.475 | 7,820 |
| 2 | 8,000 | 4 | 2.048 | 65.208 | 19.464 | 66.650 | 81,600 | 43,677 | 549 | 105 | 5.316 | 7,820 |
| 3 | 4,000 | 4 | 0.821 | 858.784 | 53.150 | 858.784 | 40,800 | 11,231 | 3,307 | 6 | 2.354 | 7,820 |
| 4 | 8,000 | Serial | 44.761 | 1066.402 | 10.732 | 1066.402 | 81,600 | 0 | 8,004 | 6,041 | 687.602 | 7,820 |
| 5 | 8,000 | Serial | 3.772 | 96.207 | 8.454 | 97.124 | 81,600 | 0 | 302 | 6 | 0.416 | 7,820 |
| 6 | 4,000 | 4 | 0.844 | 940.573 | 83.886 | 941.621 | 40,800 | 9,737 | 3,768 | 1 | 0.341 | 7,820 |
| 7 | 8,000 | 4 | 2.851 | 245.891 | 23.724 | 247.464 | 81,600 | 50,736 | 1,366 | 37 | 1.434 | 7,820 |
| 8 | 4,000 | Serial | 0.787 | 70.648 | 10.338 | 71.434 | 40,800 | 0 | 210 | 1 | 0.210 | 7,820 |

At 4,000/s the median GET took 778–844 µs. Each run had at most six unfinished commands at the end. That misses important stalls. In run 6 the client had 3,768 commands queued at a second boundary and only one at 12 seconds. At 8,000/s the depth-four p99 was lower in the first comparison and higher in the second.

## What if the connection was free?

A GET enters this subset when the preceding reply on its connection was fully verified by its scheduled arrival. This condition uses the timestamp before any attempt to fill the pipeline. The subset can still include contention on other connections, late client dispatch, TLS overhead and storage delays. The setting itself affects membership.

| Client | Rate | Window | GETs | Free at arrival | Late when free | Late % when free |
|---|---:|---:|---:|---:|---:|---:|
| Linux | 16,000 | Serial | 652,800 | 611,717 | 29,505 | 4.82% |
| Linux | 16,000 | 1 | 652,800 | 616,656 | 30,781 | 4.99% |
| Linux | 16,000 | 4 | 652,800 | 633,701 | 20,232 | 3.19% |
| Linux | 16,000 | 16 | 652,800 | 623,056 | 26,015 | 4.18% |
| macOS | 4,000 | Serial | 81,600 | 73,662 | 73,662 | 100.00% |
| macOS | 4,000 | 4 | 81,600 | 63,757 | 63,757 | 100.00% |
| macOS | 8,000 | Serial | 163,200 | 52,501 | 52,501 | 100.00% |
| macOS | 8,000 | 4 | 163,200 | 82,626 | 82,626 | 100.00% |
| macOS | 16,000 | Serial | 326,400 | 34 | 34 | 100.00% |
| macOS | 16,000 | 1 | 326,400 | 113 | 113 | 100.00% |
| macOS | 16,000 | 4 | 326,400 | 916 | 916 | 100.00% |
| macOS | 16,000 | 16 | 326,400 | 558 | 558 | 100.00% |

Even with no earlier reply outstanding, 20,232 of 633,701 Linux GETs at depth four missed 250 µs. All 137,419 such GETs at 4,000/s on macOS missed the deadline. Queueing on the same socket is insufficient to explain these misses. The next comparison should use independent machines with a direct network route and physical storage. Start below saturation and compare serial with four at the same rate. Retain free-connection counts alongside the full scheduled p99.

## Where the time went

The [report generator](../ci/pipeline_report.py) checks all 20 connection sequences against the independent key and operation generator. It verifies the ordering of dispatches and finishes, the depth bound, start times, every second's backlog, end-of-run drain, client latency totals and histogram p99s. The deadline counts use individual timestamps.

For each GET let `D` be the scheduled arrival, `S` the first dispatch attempt, `F` the verified finish, `P` the previous reply's finish on the socket and `C` the finish one window back. Missing earlier finishes use zero.

| Interval | Duration |
|---|---|
| Full window | `max(D, C) − D` |
| Other dispatch | `S − max(D, C)` |
| Previous reply | `max(S, P) − S` |
| Remaining | `F − max(S, P)` |

The four intervals sum to the time from scheduled arrival through verification. At depth one, the send follows the previous reply. At higher depths, the previous reply can arrive after dispatch. This overlap is measured on the client. It cannot establish when the server began working on the next command. In the client log `DISPATCH blocked_ns` counts only time without a free slot. The threshold table counts where each late GET first reached the stated delay.

These two tables cover the 16,000/s trials. Wins count lower scheduled p99s than the ordinary serial path within the same half and, on Linux, the same timing position. Time shares use the sum of GET elapsed time in each group.

| Client | Window | Runs | GET wins | SET wins | Overlapped | Full window | Other dispatch | Previous reply | Remaining | Late GETs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Linux | Serial | 4 | — | — | 0 | 92.99% | 0.46% | 0.00% | 6.54% | 69,705 |
| Linux | 1 | 4 | 2 | 2 | 0 | 89.20% | 0.66% | 0.00% | 10.14% | 66,097 |
| Linux | 4 | 4 | 3 | 3 | 22,091 | 73.40% | 1.52% | 11.16% | 13.93% | 38,640 |
| Linux | 16 | 4 | 2 | 2 | 34,453 | 50.61% | 3.23% | 34.46% | 11.69% | 54,815 |
| macOS | Serial | 2 | — | — | 0 | 99.95% | 0.00% | 0.00% | 0.05% | 326,400 |
| macOS | 1 | 2 | 0 | 0 | 0 | 99.96% | 0.00% | 0.00% | 0.04% | 326,400 |
| macOS | 4 | 2 | 1 | 1 | 382,907 | 99.81% | 0.00% | 0.15% | 0.04% | 326,400 |
| macOS | 16 | 2 | 1 | 1 | 383,332 | 99.26% | 0.00% | 0.70% | 0.04% | 326,400 |

| Client | Window | Threshold | Full window | Other dispatch | Previous reply | Remaining | Total |
|---|---:|---:|---:|---:|---:|---:|---:|
| Linux | Serial | 250 µs | 38,620 | 2,958 | 0 | 28,127 | 69,705 |
| Linux | Serial | 47.186 ms | 9,594 | 9 | 0 | 187 | 9,790 |
| Linux | 1 | 250 µs | 33,614 | 2,979 | 0 | 29,504 | 66,097 |
| Linux | 1 | 47.186 ms | 6,602 | 4 | 0 | 150 | 6,756 |
| Linux | 4 | 250 µs | 10,919 | 3,506 | 5,045 | 19,170 | 38,640 |
| Linux | 4 | 47.186 ms | 2,556 | 8 | 377 | 89 | 3,030 |
| Linux | 16 | 250 µs | 8,058 | 8,088 | 14,057 | 24,612 | 54,815 |
| Linux | 16 | 47.186 ms | 3,520 | 34 | 1,350 | 59 | 4,963 |
| macOS | Serial | 250 µs | 326,366 | 34 | 0 | 0 | 326,400 |
| macOS | Serial | 47.186 ms | 322,644 | 1 | 0 | 51 | 322,696 |
| macOS | 1 | 250 µs | 326,274 | 31 | 0 | 95 | 326,400 |
| macOS | 1 | 47.186 ms | 322,647 | 1 | 0 | 108 | 322,756 |
| macOS | 4 | 250 µs | 322,452 | 127 | 2,608 | 1,213 | 326,400 |
| macOS | 4 | 47.186 ms | 317,429 | 2 | 273 | 75 | 317,779 |
| macOS | 16 | 250 µs | 322,565 | 343 | 2,833 | 659 | 326,400 |
| macOS | 16 | 47.186 ms | 321,364 | 0 | 1,054 | 61 | 322,479 |

In the [47.186 ms range](remote-ssd.md#what-caused-the-47-ms-tail), 9,594 of 9,790 late Linux GETs on serial sockets crossed the threshold waiting for the previous response. At depth four, 2,556 crossed while the window was full and another 377 crossed after dispatch while an earlier response was outstanding. This is a new workload on RAM. It does not reconstruct the original virtual SSD stall.

## Recovery across runtimes

For every mutual TLS run the [independent ledger](../ci/cycle_ledger.py) reconstructed versions, sizes and expiry from the schedule. The driver killed the server, retained the SPDK RAM target, waited for the 100 ms deadlines to pass and [verified](../ci/cycle_trial.py) each value or expected absence and the final population on reopen. At a given rate, all settings produced the same version digest.

Four [additional tests](../ci/pipeline_restart.py) used one owner, the dense index, a 512-page file-backed namespace and 120 keys. Each run used authenticated loopback TCP for 27,200 GETs and 4,800 durable SETs. The writer was killed and the target restarted before the other runtime reopened the files. Refreshed counts GETs whose expected version changed between preparation and reaching the front of the reply queue. This can happen even if the previous reply was verified before the GET was sent.

| Writer | Depth | Peak | Overlapped | Refreshed | Expired GETs | Wraps | Cleanups | Reopened | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 1 | 1 | 0 | 0 | 236 | 31 | 1,794 | Seastar | 120 |
| Native | 16 | 8 | 432 | 865 | 236 | 31 | 1,800 | Seastar | 120 |
| Seastar | 1 | 1 | 0 | 0 | 236 | 31 | 1,807 | Native | 120 |
| Seastar | 16 | 4 | 93 | 826 | 236 | 31 | 1,800 | Native | 120 |

All 19,200 writes were accepted, all 108,800 GETs matched the expected value or expiry, and all 480 cold checks passed. Both runtimes crossed 31 ring wraps in each run. These are correctness checks. The operating system and backing files survived throughout. A physical power interruption remains a separate test.

## Run it

Use a fresh, empty test database with enough index and log headroom. The client preloads every key. For example, with an existing authenticated mutual TLS server and `TOWER_PASSWORD` in the client environment, collect a four-command window with the following command.

```sh
./build/latency --trace-arrivals --churn-ms 100 --windows --pipeline-depth 4 \
  --poll-workers 2 --tls "$host" "$ca" "$cert" "$key" "$port" 20 16000 12 7820
```

Omit `--pipeline-depth 4` for the serial path. The opt-in mode supports the bounded mixed-size churn schedule with `--windows` and a maximum of 4,194,304 requests. Use `--trace-client` instead of `--trace-arrivals` only on loopback when the schedule origin is needed. The local harness logs both origin markers and checks that they match.

Regenerate the tables from the [Linux](results/pipeline/linux.jsonl), [macOS](results/pipeline/macos.jsonl), [lower rate](results/pipeline/lower.jsonl) and [restart](results/pipeline/restarts.jsonl) records with these commands.

```sh
python3 -B ci/pipeline_report.py
python3 -B tests/pipeline_report.py
```

Use the [allocator image](allocator.md#reproduce) with at least 13 guest CPUs and a macOS build with OpenSSL for the full comparison. The first stage has no external network. The second publishes only a temporary mutual TLS listener on host loopback. The controller and storage RPC sockets remain in the guest. Keep the two stages sequential.

```sh
set -eu
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target latency --parallel 3
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/pipeline.sh
run=$(find "$out" -maxdepth 1 -type d -name 'pipeline.*' -print)
python3 -B ci/pipeline_trial.py --desktop "$run/linux" "$run/desktop"
python3 -B ci/pipeline_report.py --collect-desktop "$run/desktop" > "$run/summary/macos.jsonl"
python3 -B ci/pipeline_trial.py --desktop "$run/linux" --lower-rates "$run/lower"
python3 -B ci/pipeline_report.py --collect-lower "$run/lower" > "$run/summary/lower.jsonl"
python3 -B ci/pipeline_report.py --results "$run/summary"
```
