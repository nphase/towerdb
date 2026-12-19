# What would remain if the writes stopped blocking GETs?

**The two recorded virtual SSD runs would still miss 250 µs with all dispatch, owner queue and cross-core handoff time removed.** The [paired recordings](results/gce-pcie-commands.jsonl) cover 1,632,000 GETs across two one-minute runs at 16,000 commands per second. The client and server used separate N2 hosts and 20 persistent mutual TLS connections. The 58,000-key working set included expiry, cleaning and a mix of 1, 4 and 8 KiB values. The [original burst](remote-ssd.md#what-caused-the-47-ms-tail) lacks the matching server trace needed for this calculation.

The [descriptor rotation follow-up](descriptor-rotation.md#what-keeps-gets-above-250-µs) ran on another pair of VMs. It shows why the timestamps must be compared within a matched experiment. The residual beyond the recorded server interval alone reached 289–293 µs at p99 in those two rotating traces.

## How much time can each change explain?

The [analyzer](../ci/read_path_budget.py) matches each GET by connection and sequence. It subtracts intervals from that request, then ranks the resulting durations. Every row below is computed independently from the same requests. Both columns of counts use the same 816,000 reads as their corresponding p99. A latency of exactly 250 µs misses the deadline.

| Time retained for each GET | First p99 µs | Repeat p99 µs | First misses | Repeat misses |
|---|---:|---:|---:|---:|
| Scheduled arrival through verified reply | 1,845.2 | 1,843.2 | 709,990 | 729,509 |
| Round trip only | 605.2 | 611.3 | 700,723 | 721,038 |
| Round trip less owner queue | 449.5 | 451.1 | 693,486 | 714,973 |
| Also subtract cross-core handoffs | 408.1 | 410.1 | 663,408 | 688,423 |
| Subtract owner queue and read I/O from round trip, keep handoffs | 294.4 | 295.9 | 15,492 | 15,648 |
| Subtract owner queue, handoffs and read I/O from round trip | 228.9 | 226.8 | 5,900 | 5,961 |
| Round trip less entire recorded server interval | 206.3 | 203.3 | 4,057 | 4,208 |

Removing dispatch includes every wait for earlier replies and even the client's own delay before sending. Removing queue time covers every wait from dequeue to execution, including the time spent behind SETs and maintenance. These are generous allowances. A real optimization could change the arrival pattern, device load or overlap between stages. Holding all other durations fixed answers an accounting question. It does not predict the p99 of a faster implementation.

The recorded data stage averaged **132.7 and 133.3 µs per GET** across the full population. It includes the interval from recorded submission to observing completion in the reactor. This is the average with cache size zero, including misses that need no I/O. It includes time spent waiting for the reactor to notice completion. Neither this measurement nor a callback timer can isolate physical media service.

## Which reads have the least headroom?

These [breakdowns](results/gce-read-path.jsonl) classify each request by *configured* record width, including misses, and by whether the connection belongs to the key's owner. The p99s start with round trip and subtract the owner queue and recorded read I/O. The last two columns also remove handoffs.

| Value class | Route | Reads per trial | Keep handoffs, first µs | Repeat µs | Remove handoffs, first µs | Repeat µs |
|---|---|---:|---:|---:|---:|---:|
| 1 KiB | Local | 66,604 | 237.1 | 227.6 | 237.1 | 227.6 |
| 1 KiB | Forwarded | 205,164 | 287.7 | 290.3 | 208.4 | 201.5 |
| 4 KiB | Local | 67,661 | 242.9 | 244.5 | 242.9 | 244.5 |
| 4 KiB | Forwarded | 204,381 | 300.0 | 300.0 | 220.4 | 216.3 |
| 8 KiB | Local | 69,209 | 261.6 | 262.7 | 261.6 | 262.7 |
| 8 KiB | Forwarded | 202,981 | 315.9 | 320.5 | 233.2 | 236.0 |

Handoffs include time posting, waiting for dequeue, releasing the result to the origin and waiting for the origin to retrieve it. Local reads have no such markers. Their delay between reply readiness and socket output stays in the send interval. Removing all handoff time on forwarded reads can remove scheduling delays that remain on local reads. The table cannot establish that forwarding is faster. Local 8 KiB reads still miss 250 µs at p99 even after assigning zero time to dispatch, queueing and read I/O.

The last row of the first table keeps the client round trip less the server interval from admission to the recorded send. This includes client work, transport, TLS and any server work outside those endpoints. Each duration uses one host clock. A send can return after a peer has received bytes, so keep signed differences. Neither recording had a negative residual.

## Decision and reproduction

Continue the [write-order control](write-order.md) for stalls. For the common read path, measure data completion and socket output under the same arrival schedule. Compare the existing page cache with cache disabled and report the hit rate and memory cost. A hot 58,000-key working set cannot establish a hit rate for 100 billion records. Keep SPDK and the native reactor as the baseline. A Seastar comparison needs the same device, routing and response timing to test a runtime change.

[Direct routing to the reactor that owns each key](owner-sockets.md) eliminated cross-core transfers in the local client comparison. GET p99 still exceeded 250 µs. Repeat on the same remote devices with an equal socket count and keep arrival order fixed to measure how much service time it can save there.

Use the private raw files named in the [command recording procedure](ssd-commands.md#reproduction). The collector checks both SHA-256 digests, all lane and owner assignments, the per-width populations, and the original client percentiles and timing totals. The retained summaries can be checked without the raw data.

```sh
python3 -B ci/read_path_budget.py --collect /out > reads.jsonl
python3 -B ci/read_path_budget.py --results docs/results/gce-read-path.jsonl
python3 -B tests/read_path_budget_results.py
```
