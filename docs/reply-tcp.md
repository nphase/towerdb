# Pairing TCP counters with an SSD request

A [206.9 ms SET](remote-reply-slots.md#checking-the-original-47-ms-tail) kept at least 108 later GETs waiting for 47.186 ms. One client host retransmission was reported in that minute. The counters cannot tell us whether it involved the slow socket. The [original 47.25 ms p99 incident](remote-ssd.md#what-caused-the-47-ms-tail) had seven bursts and no observed host retransmissions. Treat the two incidents separately.

## What we measure

Each of the 20 connections has at most one request in flight. The [offline report](../ci/reply_tcp.py) pairs the following intervals by lane and sequence number. All counter differences use the same connection on the same host.

| Field | Linux TCP_INFO samples | Interpretation |
|---|---|---|
| `during` | Client dispatch through verified reply | Client counter change during this exchange |
| `client_between` | Client reply check to next dispatch | Changes outside the client request windows, summed separately |
| `before_send` | Server's first positive TLS read to just before its first TLS write | Changes while the server prepared the response |
| `through_next_read` | Before that write through the next positive TLS read on the same connection | Includes the response, time after the write returned, client idle time and part of the next request |

The first sample on each connection establishes its baseline. The last response on each has no next read. Those 20 open intervals are counted separately, even when the client counter was unchanged. Among GETs or SETs with RTT of at least 250 µs, `no_change` and `changed` compare the client `during` and server `through_next_read` deltas. The counters describe time intervals. They cannot identify a lost packet, connect it to particular bytes or establish why a request was slow.

The report retains the first 20 slots with changes in any of the three request intervals, the slowest scheduled GET and SET, the longest RTT for each operation and the first exchange in the slowest GET's queue. It measures the largest gap in client polling, server processing stages and the time already spent waiting on the preceding reply. For each example, `followers_at_floor` counts later GETs on its socket that had already waited at least 47,185,920 ns by its completion. This includes inherited backlog. One follower can appear behind multiple exchanges. Do not add those counts.

For RTTs of at least 1 ms, [delivery bounds](request-delivery.md) assign a stage only when it accounts for a strict majority under every allowed clock offset and up to 5% relative clock-rate error. Otherwise the entry stays unresolved. No comparison assumes matching wall clocks.

## Linux restart checks

Two [local runs](results/docker-reply-tcp.jsonl) used 16,000 commands each with 13,600 GETs, 2,400 durable SETs, 800 keys and 100 ms expiry churn. Both killed the server, reopened the temporary file-backed SPDK target, checked all 800 values or absences against the replay and verified the population. The client and server shared a Linux VM.

| Run | Scheduled GET p99 | GET RTT ≥250 µs | Both measured deltas zero | Open server interval | Server probes ≥250 µs |
|---:|---:|---:|---:|---:|---:|
| 1 | 452.98 ms | 5,083 | 5,078 | 5 | 5 |
| 2 | 5,880.41 ms | 8,222 | 8,207 | 15 | 17 |

No measured counter advanced. In run 2, the slowest scheduled GET spent 5,968.13 ms waiting on earlier replies and 6.37 ms on its own round trip. The longest GET round trip was a different request at 292.66 ms. The one-second schedule continued draining after arrivals stopped. These are diagnostic checks on an overloaded VM. They give no estimate of latency on a dedicated host or survival of power loss.

## Reproduction

Build the Linux SPDK targets `towerd_scratch` and `latency_scratch` with CMake Release and `TOWER_SPDK=ON`. Run from the build directory with the [SPDK test dependencies](../tests/reply_tcp_linux.py), CPUs 0–11 available, and a fresh output path. Only scratch binaries can record these observations.

```sh
python3 -B /src/tests/reply_tcp_linux.py /out/local
case_dir=/out/local/cycle-replytcp-16000-mtls-800-packed-1
python3 -B /src/ci/reply_tcp.py --short "$case_dir" "$case_dir/requests.tcp" "$case_dir/gaps.bin"
```

For [separate hosts](delivery-cache.md), keep the full `--pcie-cache` schedule with the guarded controller reset on disposable storage. Add `--request-gaps "$CLIENT_GAPS" --request-tcp` on the client. On traced server cases only, use `--request-sockets --reply-tcp`. Retain all four untraced controls. A minute adds 46,080,000 bytes plus a header to the [server recording](request-delivery.md). The two server probes per request can perturb timing. They are disabled by default.

```sh
python3 -B ci/reply_tcp.py "$SERVER/$CASE" "$CLIENT_GAPS/$CASE.tcp" "$CLIENT_GAPS/$CASE.bin"
python3 -B tests/reply_tcp_results.py
```

Keep raw recordings private. Digests bind the two client files to the client log and the server counter file to the socket, storage and client logs. The decoder rejects mismatched or incomplete recordings, reversed timestamps, counter resets, swapped lanes and inconsistent routes.
