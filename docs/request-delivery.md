# Locating a late request on its connection

The [second two-host SSD comparison](paired-ssd.md#the-largest-individual-delays) recorded one TCP retransmission across the client machine. It cannot tell whether that retransmission occurred on the connection that waited almost 15 ms for GET 712,232. The original [47 ms incident](remote-ssd.md#did-tcp-retransmit-during-the-seven-bursts) had zero retransmissions on both hosts. Neither run recorded the per-request data described below.

## What the probes measure

On a traced Linux client, each of the 20 persistent TLS connections has one owner and at most one command awaiting its reply. For each slot, [the owner](../tools/latency.cpp) records the following events in order.

1. Start dispatch and read the socket’s cumulative `tcpi_total_retrans` through `TCP_INFO` before the first send attempt.
2. Record when the final successful TLS write returns to the polling loop. This includes any earlier retries. Data may already have reached the peer by then.
3. Verify the complete reply and stop the normal latency timer. Read the same socket counter again before reusing the connection.

[The reader](../ci/request_tcp.py) reports increments inside that bracket separately from increments between consecutive requests. It ignores the initial count from setup. A positive change narrows the observation to one socket and one interval. It does not identify the retransmitted bytes or establish causality. It cannot detect retransmissions by the other host. The initial probe adds work to dispatch and the last probe can delay other operations on the same thread. Retain uninstrumented controls.

On the server, the scratch build can record the poll preceding the first TLS receive attempt, whether it observed `POLLIN`, first and last TLS call times, and the response write. [The report](../ci/request_delivery.py) joins these to admission, reply readiness and send completion by connection and sequence number. It verifies the recording digests, slots, request types, routing, transfer counters and clock order. All times in the JSON are in nanoseconds.

## Time between hosts

Use the [clock bounds](exchange-bounds.md) with a maximum relative rate difference of 5%. Client dispatch precedes server admission. Server reply readiness precedes client verification. Propagate these constraints from all 960,000 requests to get the earliest possible client time of each server poll return. Subtract the recorded end of the client write and clip at zero. Never subtract absolute timestamps from different machines.

The result is a lower bound on elapsed time **after the client write and before the server observed the socket**. The interval can include network transit, time waiting for a server poll, and scheduling delays at either end. A poll can reflect partial input. The count `delayed` includes only observations with `POLLIN` and a bound of at least 250 µs. The report separately measures the time from poll return to the first TLS call, the span of all receive calls including retries, the remaining time to admission, and the interval from admission until the reply was ready. The last interval includes any queueing, forwarding and storage work.

### Classifying long round trips

For round trips of at least 1 ms, count an interval only if it must occupy more than half the round trip. The four candidates are the time between write completion and the poll returning with readable input, poll return to admission, admission to reply readiness, and reply readiness to client verification. For the two intervals entirely on the server, multiply elapsed time by 0.95 and round down. For the final interval, subtract the latest feasible reply readiness from client verification and clip at zero. If no interval clears half the round trip, the request stays unresolved. The partition excludes waiting behind prior replies before dispatch.

## Two local forced restarts

**All 288,000 timed SETs succeeded, and both cold reopens matched every one of the 58,000 expected keys and expirations.** The [two runs](results/docker-request-delivery.jsonl) used SPDK over NVMe/TCP on a temporary memory filesystem inside one shared Linux VM. They used 20 persistent mutual TLS connections, two polling workers and four storage owners. Each scheduled 16,000 commands per second for 60 seconds with 85% reads. After collecting the client log the driver killed the server, left the target powered and reopened the same data. These are process crashes on a local fixture. They do not increase the count of virtual PCIe restarts.

| Measurements | Client probes | Client probes and server sockets |
|---|---:|---:|
| Completed out of 960,000 in the scheduled minute | 805,217 | 585,302 |
| Additional time to drain | 26.319 s | 34.655 s |
| Scheduled GET p99 | 23.455 s | 36.306 s |
| GET round-trip p99 | 25.199 ms | 26.378 ms |
| Retransmitted segments in the test network namespace | 1,629 | 1,907 |
| Client counter increases during / between commands | 0 / 0 | 0 / 0 |
| Dispatch to first counter sample ≥250 µs | 113 | 102 |
| Reply verification to second counter sample ≥250 µs | 142 | 124 |

Both runs accumulated severe backlog. They validate the measurement path and recovery. They cannot establish the overhead of the probes or predict performance on dedicated hosts. The [namespace counter](../ci/network_trial.py) also includes setup, the server side of the connections and the NVMe/TCP target. It cannot attribute a delay to a particular client command.

In the second run all 960,000 exchanges matched the server recording. For **33,348 GETs and 5,690 SETs**, at least 250 µs passed between the client write returning and the server poll reporting readability. Two examples show why the largest delay at that boundary can differ from the largest round trip.

- **GET 555,883** took 145.918 ms round trip. After 9.5 µs the client had finished its TLS write. At least 126.577 ms then passed before the server poll returned. The poll itself took 5.541 µs, and another 20.709 µs elapsed before admission. This does not locate the packet on the wire or indicate when the server could first have read it.
- **GET 884,227** took 498.345 ms round trip. The server spent 491.717 ms from admission to reply readiness. Of that time, 490.159 ms was spent queued after the storage owner received the request. The read itself took 101.250 µs. This recording cannot distinguish a device pause from a delay in running the code that handles completion.

Of 197,643 GET round trips at or above 1 ms in the second local run, the time from admission to reply readiness dominated 115,165. Reply readiness to verification dominated 55,799, write completion to poll return dominated 11,117 and poll return to admission dominated 383. The remaining 15,179 had no proven majority.

The [next cloud comparison](delivery-cache.md) tested a new pair of hosts. Neither local trace measures the network path of the original incident.

## Reproduction

Run `python3 -B tests/request_tcp_results.py` to test the counter boundaries, recording identities and clock ordering. In the isolated Linux fixture from the [client polling experiment](socket-returns.md), build `latency_scratch` and `towerd_scratch`, mount a fresh 2 GiB tmpfs at `/tmp`, disable external networking and use a new output directory for each run. Start in the build directory with the SPDK scripts on `PATH` and the DPDK libraries on `LD_LIBRARY_PATH`.

```sh
python3 -B /src/tests/request_gaps_linux.py /out/client-only --request-tcp
python3 -B /src/tests/request_gaps_linux.py /out/both --request-tcp --request-sockets
case_name=cycle-nativeinlinewritetrace-16000-mtls-58000-packed-1
python3 -B /src/ci/request_tcp.py "/out/client-only/$case_name/requests.tcp" "/out/client-only/$case_name/client"
python3 -B /src/ci/request_delivery.py "/out/both/$case_name" "/out/both/$case_name/requests.tcp"
```

To [sample the server's retransmission counter](reply-tcp.md) before a response and again on the next request, also enable `--reply-tcp` on traced server cases. The additional samples use a separate file.

For [separate hosts](reply-gaps.md#reproduction), add `--request-tcp` alongside `--request-gaps "$CLIENT_GAPS"` on the client. Add `--request-sockets` on traced server cases. Keep the complete schedule and the guarded controller reset. Preserve the untraced comparisons. Use [the cache suite](resident-reads.md#response-control) to include a response-only control at the same offered rate. Transfer the recordings for offline processing after the run.

```sh
python3 -B ci/request_delivery.py "$SERVER/$CASE" "$CLIENT_GAPS/$CASE.tcp" --slot "$SLOT"
```

The slot is one-based and belongs to that trial alone. A minute adds 46,080,000 bytes of client samples and 138,240,000 bytes of server samples, plus headers. Recordings contain counters, sizes and timing information. Keep them private.
