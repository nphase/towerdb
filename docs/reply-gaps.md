# Did slow handoffs start the SSD queues?

**Worker handoffs accounted for at most 0.31% of waiting across the 97 GETs that waited at least 5 ms in the later cloud traces, under the replay assumptions below.** The longest transfer from posting to the destination picking up the first request in any of those queues took 168.710 µs. Shortening every such transfer ahead of each GET in replay still left **96 of 97** over 5 ms.

On a shared Linux VM the first requests in two of the largest queues spent 49.252 and 29.110 ms in transit between workers. A client polling gap coincided with that transfer in both cases. Treat this local observation separately from the cloud evidence.

The [subsequent paired cloud trial](paired-ssd.md) recorded client polling, server admission and both flushes simultaneously. It isolates descriptor delays from a separate wait before server admission.

## Replaying the cloud waits

The [ten archived two-host minutes](commit-chain.md) covered 9,600,000 operations, 7,206,770 of them forwarded to another worker. A queue starts with the first request whose connection was free when it came due. Follow each connection, starting at that request and stopping just before the waiting GET. The interval removed starts at [posting under the inbox lock](../src/reactor_group.hpp) and ends at dequeue on the destination worker. Local requests have a zero-length transfer. This excludes the return path and the wait to issue once dequeued.

Preserve each due time, residual dispatch delay and remaining round trip. Even allowing every removed interval to count for 5% more time on the client clock, capped at the round trip, total wait fell only **1.673 ms out of 547.777 ms** (0.31%). GET 329,057 was the sole crossing, from 5.128 to 4.950 ms. Max before GET includes the first request and any intervening exchanges. Longest inbox in run covers all timed requests.

| Run | Long waits | Longest inbox in run µs | Max at queue start µs | Max before GET µs | Still ≥5 ms |
|---:|---:|---:|---:|---:|---:|
| 5 | 33 | 724.890 | 1.608 | 15.215 | 33 |
| 6 | 31 | 1,165.471 | 44.124 | 451.734 | 31 |
| 7 | 11 | 789.173 | 4.019 | 4.019 | 11 |
| 8 | 0 | 998.902 | — | — | — |
| 9 | 0 | 664.665 | — | — | — |
| 10 | 22 | 2,475.691 | 168.710 | 168.710 | 21 |
| 11 | 0 | 614.160 | — | — | — |
| 12 | 0 | 272.566 | — | — | — |
| 13 | 0 | 150.443 | — | — | — |
| 14 | 0 | 584.846 | — | — | — |

The [original 47.25 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) lacks individual handoff times. The evidence against long handoffs applies to these ten **later** runs. In those recordings [multiple slow descriptor writes](commit-chain.md) overlapped the SET starting 71 of the 97 long waits. That remains the stronger lead for a new remote comparison.

## Pairing client gaps and server callbacks

Four independent local runs on an ARM64 Linux guest each used 20 persistent mutual TLS connections, 58,000 mixed-width keys and 16,000 scheduled operations/s for 60 seconds. SPDK v25.05 exposed a fresh, memory-backed file over loopback NVMe/TCP. The two descriptor layouts used equal log space, in both orders, with the read cache off and both flushes enabled. All 576,000 timed durable SETs were accepted. After each forced server exit the ordinary scratch process reopened from the same powered target. All 232,000 key checks matched.

The paired recordings cover **5,029,316 callbacks** for data, descriptor and flush commands, including preload and cleanup. Every one of the 1,256,971 completed publications had both flushes. We retained the client’s longest interval between checks for each of the 3,840,000 timed requests and matched all of them to the server by connection and sequence.

### What changes in replay

The first table gives scheduled GET p99 in milliseconds. The second counts GETs reaching the original 47.185920 ms histogram floor. In every replay the scheduled rate, connection assignment and dispatch cost after the earlier reply stay fixed. Shorter service can reduce subsequent waiting until the connection catches up. These are sensitivity calculations. None changes the database settings.

- **After ready** removes the maximum part of one recorded client gap that could follow server reply readiness. This includes time the server might still need to send the bytes. A check gap may include actual work.
- **Writes and flushes** removes time beyond 250 µs on each recorded data write, first flush, descriptor and final flush, clipped to the interval on that owner before issue or during the SET’s publication. Concurrent callbacks during GET service do not count. Overlap alone cannot prove that a write blocked the request.
- **Frequent** restricts this calculation to commands with every check gap below 50 µs.
- **Inbox** removes the post-to-dequeue transfer. **Combined** applies Inbox, Writes and flushes, and After ready to every command. These portions are disjoint. **First only** applies Combined only to requests that found their connection free on the original schedule.

| Trial | Pages | Observed | After ready | Frequent | Writes and flushes | Inbox | First only | Combined |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 4.891 | 1.147 | 4.456 | 0.670 | 0.921 | 2.339 | 0.247 |
| 2 | 512 | 8.520 | 3.867 | 8.348 | 3.232 | 3.330 | 6.111 | 0.625 |
| 5 | 512 | 308.806 | 101.974 | 304.087 | 177.734 | 246.153 | 306.708 | 15.286 |
| 6 | 2 | 132.907 | 90.964 | 131.465 | 23.626 | 108.003 | 127.533 | 3.293 |

| Trial | Pages | Observed | After ready | Frequent | Writes and flushes | Inbox | First only | Combined |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 5,935 | 4,560 | 5,859 | 3,792 | 4,541 | 5,313 | 917 |
| 2 | 512 | 4,817 | 3,758 | 4,808 | 3,473 | 3,926 | 4,538 | 1,524 |
| 5 | 512 | 17,843 | 11,261 | 17,538 | 12,353 | 15,341 | 17,467 | 4,592 |
| 6 | 2 | 10,684 | 9,198 | 10,623 | 7,345 | 9,845 | 10,559 | 4,202 |

| Trial | First slot | Command | GET slot | Wait ms | Inbox ms | Poll ms | CPU shortfall ms | Client gap ms | Gap in inbox ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 539,385 | SET | 540,205 | 200.996 | 49.252 | 49.177 | 48.911 | 40.865 | 40.865 |
| 2 | 270,040 | GET | 271,040 | 267.182 | 29.110 | 19.898 | 27.940 | 20.148 | 20.148 |
| 5 | 937,560 | GET | 942,020 | 509.418 | 0.002 | 0.000 | 0.000 | 0.254 | 0.000 |
| 6 | 631,867 | SET | 635,367 | 377.587 | 11.277 | 7.150 | 5.458 | 5.253 | 4.126 |

Only one of four **hypothetical** Combined cases fell below 250 µs. Every observed case missed. Both 512-page cases were slower than their two-page partners on this shared guest, and the same layout varied by more than 100 ms between runs. This does not establish a placement advantage here. Shortening only the first exchange left **37,877 of 39,279** GETs at or above the floor, versus 11,235 when applied to every exchange. These runs show a queue growing through additional slow commands. On this guest the repeated writes with frequent checks explain very little. Their replay left 38,828 GETs at or above the floor. The two remote [write timing runs](ssd-commands.md) instead showed frequent checks throughout most long descriptor writes.

The last table above chooses the largest prior-reply wait in each recording, breaking ties by earliest GET. It gives the first command in that queue, then the delayed GET. Inbox, Poll and Client gap describe the **first** command. Poll counts the overlap between its transfer and destination polling phases lasting at least 5 ms, including intentional sleeps. CPU shortfall adds the positive differences between each long destination phase’s overlap with the transfer and the upper bound on the thread CPU time for that whole phase. A phase may be polling, advancing storage, handling the inbox or servicing sockets. Thread CPU and elapsed time are those reported inside the guest.

In trial 1, all 40.865 ms of the longest client gap coincided with the 49.252 ms transfer. The destination’s polling phase accounted for 49.177 ms of that transfer, with at most 0.267 ms of CPU time during the phase. The data cannot distinguish a delayed notification, an intentional wait or a guest scheduling pause. In trial 5 the first GET took only 1.805 ms from schedule to verification. The GET 223 positions later on the same connection waited 509.418 ms. Its queue had to grow substantially after that first reply.

## Comparing the clocks

The client sidecar records a gap duration and end time relative to the client’s scheduled start. The server uses a separate steady clock. The [collector](../ci/reply_gaps.py) checks the client digest and regenerates the per-second gap counters. It checks every server request against its expected key owner and validates the [publication sequence](publication-trace.md) before joining.

Each request gives two clock constraints. Client dispatch precedes server admission. Server readiness precedes client verification. On a shared kernel a single offset must satisfy all 960,000 observations. On different kernels we allow the offset to vary by up to 5% of elapsed server time using the [clock bounds](exchange-bounds.md#clock-bounds-and-verification). No synchronized wall clocks are required.

For a guaranteed overlap use the **latest** possible start and **earliest** possible end of the server interval. For the maximum client gap after readiness use the **earliest** possible readiness. In the two-host replay use 95% of each server interval, rounding down to keep the three discounts disjoint. Rerunning the four local recordings with this wider clock allowance gave equal or weaker guarantees than the common-clock calculation. These controls do not establish clock stability on a new pair of hosts.

Across the four local minutes the longest client gap per request summed to 58.666 seconds. At least 18.806 seconds coincided with server admission through readiness, including 3.147 seconds during worker transfers and 3.948 seconds during the excess portions of writes or flushes. At most 21.337 seconds fell after readiness. These are sums across connections. They cannot be treated as elapsed wall time or independent stalls.

## Reproduction

The [cloud handoff evidence](results/gce-inbox-replay.jsonl) retains timestamps for the 132 distinct preceding exchanges used by the 97 waits. The [local results](results/docker-reply-gaps.jsonl) include the per-owner counters, restart ledger digests, independent timing summaries, both clock treatments and each selected queue. Run from the repository root.

```sh
python3 -B ci/inbox_replay.py --results docs/results/gce-inbox-replay.jsonl
python3 -B ci/reply_gaps.py --results docs/results/docker-reply-gaps.jsonl
python3 -B tests/reply_gaps_results.py
```

With the archived cloud traces, use `python3 -B ci/inbox_replay.py --collect "$COMMANDS" "$ROTATION" "$CACHE"`. For fresh local captures use the [isolated Linux setup](publication-cuts.md#repeating-the-live-test), with an empty output directory and no physical devices.

```sh
cd /out/linux
cmake --build . -j3 --target towerd_scratch latency_scratch
for i in 1 2 5 6
do
  python3 -B /src/ci/maintenance_trial.py "/out/paired/arm$i" --publications --request-gaps --rotation "$i"
done
python3 -B /src/ci/reply_gaps.py --local /out/paired > /out/paired.jsonl
```

For a new [two-host rotation comparison](descriptor-rotation.md), retain the full eight-case schedule and the controller reset between process loss and reopen. Add `--request-gaps "$CLIENT_GAPS"` on the client and `--publications` on the server only for the four traced cases. Collect the client sidecars and corresponding server directories together offline. Use `python3 -B ci/reply_gaps.py --pcie "$SERVER" "$CLIENT_GAPS"` for the four traced cases. Keep the untraced controls for the ordinary rotation comparison. The joined two-host analysis requires distinct kernel identities throughout the pair and rejects the local fixture.
