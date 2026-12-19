# Does sending requests directly to their owner fix tail latency?

**Bypassing forwarding did not consistently improve GET p99.** At 3,000/s, direct routing beat the equal-socket mixed control in both mixed-size pairs. With full-size values and active cleaning, the opposite happened in both pairs. All 16 runs missed 250 µs. The [original SSD counters](ssd-routes.md) independently show long waits on local and forwarded reads. Keep routing optional in the benchmark and repeat on isolated hosts before changing client defaults.

A TowerDB connection is accepted by one reactor. That reactor also owns a fraction of the keys. When a request is for another reactor's key, it forwards the work and later returns the reply to the client. We tested how much this step matters by letting the client choose a connection for each request. The server and on-disk format are unchanged.

## Keep the arrival schedule and concurrency fixed

The [client](../tools/owner_sockets.hpp) still has 20 serial streams of requests, called lanes. All operations on a key belong to one lane. Each lane can have one request in progress even when it owns several connections. It waits for the entire verified reply before issuing the next request. This preserves the queue that [amplified the original 47.25 ms p99](ssd-waits.md). The [connection count experiment](socket-count.md) allowed independent keys to advance concurrently.

| Policy | Timed sockets on four owners | How the client chooses a socket |
| --- | ---: | --- |
| single | 20 | Always use this lane's one connection. Record which reactor accepted it. |
| mixed | 80 | Offset the key owner by the lane number plus the number of completed 400-slot blocks, modulo four. This forwards 75% of each operation type over a full cycle. |
| local | 80 | Send to the reactor that owns the key. |
| next | 80 | Send to the reactor after the key owner, wrapping at four. Every command is forwarded. |

All four policies hash the exact key bytes using the server's owner function in the timed path. The most useful comparison is mixed against local. It holds socket count, serial lanes, hash work, key order, durability and offered load fixed. Changing the origin also changes where TLS and response work happen. It cannot isolate the time inside a single forwarding operation.

Use a dedicated server running with `--rotate-accept`. The client authenticates and reads RESP2 `INFO` on each connection before timing. It checks the shard count, acceptance policy and owner ID. A duplicate owner in a lane fails discovery. An extra control connection samples each destination's forwarded counter before the schedule and after drain. Any disagreement with the client's prediction fails the run. The server counts transfers per destination. The client also reports the split by GET and SET. The [report](../ci/owner_socket_report.py) independently reconstructs these from the schedule and the recorded first owners. No other traffic should use the server during the test.

For an existing prepared mixed-size image, use the following argument order. The command modifies the test data.

```sh
./latency --churn-ms 100 --verify-mget 4 --windows-stream --owner-sockets local \
  --poll-workers 2 --tls "$host" "$ca" "$cert" "$key" "$port" 20 3000 60 58000
```

The option also works with `--preload-msetnx` on an empty test store or [full-size live traffic](live-churn.md). It requires 2–25 owners, 20 lanes and authentication. Use mutual TLS for remote hosts. The 512-connection client budget includes the control connection. Keep traces, queue origin recording, clock observation and 40 or 60 independent streams disabled. Omitting the option preserves ordinary connection handling.

## Mixed-size keys and values

These are local Linux VM experiments with the client, database and SPDK NVMe/TCP target on the same host. Four file-backed namespaces used one target polling core. The four native database reactors ran on CPUs 2, 4, 6 and 8. Two client threads shared CPUs 10 and 11. All trials used mutual TLS, durable acknowledgments, groups of up to eight SETs and no TowerDB cache. The target's host files and VM scheduling differ from the original separate virtual PCIe machine.

Each series prepared 58,000 keys once with grouped conditional inserts, sealed four 512 MiB files and restored hash-checked copies before each run. Each run verified the initial values, issued the same 85/15 mix with 8, 64 and 256 byte keys, 1, 4 and 8 KiB values and selected 100 ms expirations, then drained outstanding requests. Even allowing one expiry record per timed SET, all four logs stayed below the 95% cleaning trigger. There were no checkpoints.

GET and SET times start at scheduled arrival. RTT starts when sending begins. Both end after reply verification. Late GETs and RTT misses count times of at least 250 µs. Backlog counts scheduled requests still unfinished at the end of the arrival period. Drain is the extra time until completion. Peak backlog uses one-second boundaries. The target's mean read and write service times include the preflight, exclude opening and omit transport. Flush counts are inferred from completed NVMe commands after removing reads and writes. The [controller check](../ci/target_scaling.py) requires at least two flushes per observed publication.

### Eight seconds at 16,000 commands per second

| Run | Policy | Forwarded | GET p50 ms | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Backlog | Drain ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | single | 96,072 | 2,235.564 | 4,638.900 | 6.750 | 4,638.900 | 108,793 | 45,991 | 4,681.449 |
| 2 | mixed | 96,000 | 2,537.554 | 5,100.274 | 7.152 | 5,100.274 | 108,797 | 49,078 | 5,140.344 |
| 3 | local | 0 | 4,114.612 | 7,944.012 | 9.716 | 7,944.012 | 108,797 | 64,233 | 7,982.349 |
| 4 | next | 128,000 | 4,764.729 | 8,338.276 | 8.733 | 8,338.276 | 108,800 | 70,657 | 8,397.143 |

| Run | Prior wait | RTT misses | Median 1 s p99 ms | Worst 1 s p99 ms | Peak backlog | Mean read µs | Mean write µs | Flushes | Recovery pages written |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 99.95% | 83,640 | 2,621.440 | 4,756.341 | 45,991 | 185.1 | 358.1 | 24,776 | 2 |
| 2 | 99.96% | 85,736 | 2,948.596 | 5,226.103 | 49,078 | 187.5 | 365.7 | 25,012 | 0 |
| 3 | 99.97% | 82,854 | 5,075.108 | 8,103.395 | 64,233 | 219.0 | 468.1 | 24,857 | 0 |
| 4 | 99.97% | 91,330 | 5,318.377 | 8,438.940 | 70,657 | 236.4 | 474.5 | 24,980 | 0 |

All four runs finished the arrival period with 45,991–70,657 requests outstanding. Even the shortest drain took 4.68 seconds. Each policy ran once in this order. The ordering cannot establish a relative cost.

### One minute at 3,000 commands per second

| Run | Policy | Forwarded | GET p50 ms | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Backlog | Drain ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | single | 134,903 | 0.240 | 23.790 | 2.896 | 32.899 | 74,779 | 0 | 0.000 |
| 2 | mixed | 135,000 | 0.401 | 3,917.480 | 19.235 | 3,925.869 | 94,328 | 25 | 4.057 |
| 3 | local | 0 | 5.267 | 226.755 | 15.581 | 236.978 | 147,266 | 126 | 54.083 |
| 4 | next | 180,000 | 5.612 | 96.731 | 14.680 | 105.775 | 146,455 | 42 | 19.840 |
| 5 | next | 180,000 | 0.233 | 257.950 | 2.445 | 272.630 | 73,662 | 0 | 0.000 |
| 6 | local | 0 | 6.832 | 405.275 | 17.465 | 416.285 | 149,397 | 54 | 18.846 |
| 7 | mixed | 135,000 | 19.333 | 4,932.502 | 22.741 | 4,940.890 | 150,870 | 10,484 | 4,765.016 |
| 8 | single | 134,903 | 11.928 | 3,024.093 | 20.414 | 3,032.482 | 150,510 | 7,353 | 3,274.901 |

| Run | Prior wait | RTT misses | Median 1 s p99 ms | Worst 1 s p99 ms | Peak backlog | Mean read µs | Mean write µs | Flushes | Recovery pages written |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 59.13% | 73,920 | 2.097 | 142.082 | 333 | 122.6 | 146.0 | 56,870 | 0 |
| 2 | 99.77% | 86,444 | 2.398 | 4,303.356 | 12,076 | 222.0 | 317.2 | 51,700 | 0 |
| 3 | 87.26% | 128,256 | 44.073 | 364.904 | 587 | 484.1 | 1,097.2 | 40,310 | 0 |
| 4 | 80.40% | 131,384 | 47.055 | 187.171 | 143 | 495.4 | 1,051.4 | 40,939 | 4 |
| 5 | 90.95% | 73,114 | 1.959 | 483.394 | 469 | 109.9 | 136.4 | 56,904 | 4 |
| 6 | 92.19% | 129,305 | 49.480 | 553.648 | 916 | 502.7 | 1,134.5 | 39,878 | 0 |
| 7 | 99.47% | 131,117 | 127.533 | 5,586.813 | 10,484 | 586.4 | 1,278.9 | 38,838 | 2 |
| 8 | 99.15% | 129,752 | 57.639 | 3,426.746 | 7,353 | 567.8 | 1,255.7 | 38,776 | 0 |

Prior wait is the share of **total GET elapsed time** spent waiting for the preceding reply in the same lane. It comes from sums across all GETs. Percentiles of consecutive stages cannot be added or subtracted.

Both mixed runs had large queues. Their worst one-second scheduled p99s were 4.30 s and 5.59 s. For those same arrival windows, GET RTT p99 was 63.77 ms and 43.06 ms. Over the full minutes more than 99% of cumulative GET time was spent waiting for earlier replies. A separate short host socket test overlapped part of run 2. Run 7 had no such overlap. Both mixed runs had larger scheduled p99s than either local run. Both also had larger p99s than sending **every** command across reactors. Counting forwards alone does not explain the ranking. The one-second distributions and the two repeats of the same policy vary widely.

All 12 mixed-size runs accepted every command. After each run we killed the server, stopped the target, waited 120 ms for the last TTL and reopened both from the same files. We reconstructed the final version or expected absence for every key and checked it with MGET. That gives **696,000 checks across 12 restarts**. The target recorded some writes during reopening and verification. Each affected owner still had more reported keys in its final live snapshot than the eventual live total. The checker allows at most two pages for each such pending expiration, one tombstone and one publication. This is consistent with expiration work. The byte counts cannot establish what those writes contained. These checks cover process loss with files intact. Physical power loss remains a separate [hardware test](operations.md#independent-acknowledgment-ledger).

## Full 8 KiB values through log turnover

The [full-value workload](live-churn.md) used 16,000 keys with eight-byte IDs ending at 99,999,999,999. It ran for 60 seconds at 3,000/s with 153,000 GETs and 27,000 SETs per trial. Each trial changed all 16,000 keys and updated 11,000 of them again. Mixed and local used the same 80 sockets and 20 serial lanes. The ULLU order repeated the pair in reverse from the same sealed files. U is mixed and L is local.

The smaller logs had 16,516 pages per owner and a 75% cleaning trigger. Automatic cleaning ran during traffic. We waited for cleaning and expiry to settle after drain, killed the server and reopened at 95%. We checked every value and expiration state with GET and PTTL, including 999 expired keys and 15,001 live keys each time. There were no writes during those four verifications. Every owner received more than a full log of foreground writes by drain. The write ratio includes all controller bytes written from opening through settlement divided by accepted SET key and value bytes. It does not measure NAND wear.

| Run | Policy | Forwarded | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Backlog | Drain ms | Stale pages | Host writes / payload |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-U | mixed | 135,000 | 2,252.341 | 31.654 | 2,264.924 | 151,855 | 63 | 33.829 | 4,513 | 4.667 |
| 2-L | local | 0 | 4,152.361 | 21.955 | 4,164.944 | 129,803 | 1 | 0.085 | 4,512 | 5.362 |
| 3-L | local | 0 | 6,090.129 | 15.942 | 6,106.907 | 132,494 | 9 | 4.091 | 4,512 | 9.501 |
| 4-U | mixed | 135,000 | 4,630.512 | 20.611 | 4,647.289 | 117,121 | 4 | 0.474 | 4,514 | 6.056 |

All four trials accepted every command. With direct routing, RTT p99 was lower in each pair while scheduled GET p99 was higher. Every owner had taken at least one full log of foreground writes by second 52. All 35 subsequent complete one-second windows across the four runs missed the latency goal. Host write volume varied substantially even between repeats of the same policy. Separating storage work, client stalls and networking requires a repeat on independent hosts.

## Reproduce

From the repository root, use the [allocator image](allocator.md#reproduce) with at least twelve guest CPUs. Reserve room for two copies of the four namespaces, the build and results. The server and target run inside an isolated container. The scripts use new output directories and disposable test images.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target towerd latency route_counts
    python3 -B /src/ci/owner_socket_trial.py /out/pilot --seconds 8 --rate 16000
    python3 -B /src/ci/owner_socket_trial.py /out/minute --seconds 60 --rate 3000
    python3 -B /src/ci/live_churn_trial.py /out/upper --count 16000 --seconds 60 \
      --compare-sockets ULLU --reopen-pct 95 --settle-cleaning'
python3 -B ci/owner_socket_report.py "$out/pilot" --save "$out/pilot.jsonl"
python3 -B ci/owner_socket_report.py "$out/minute" --save "$out/minute.jsonl"
python3 -B ci/owner_socket_report.py "$out/upper" --live
```

The [pilot](results/docker-owner-sockets-pilot.jsonl), [minutes](results/docker-owner-sockets-minute.jsonl) and [full-value trials](results/reclaim-reads/socket-turnover) retain the measurements, identities of restored images and verification summaries. Replay them with `python3 -B tests/owner_socket_results.py`. The [socket integration test](../tests/owner_sockets.py) also exercises two owners, an incomplete rotation, invalid counters, missing authentication and a server with rotation disabled.
