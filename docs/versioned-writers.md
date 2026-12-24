# Where slow writes delayed reads

**In four one-minute traces, 561 of 620 selected SETs spent at least 5 ms in the server.** Waiting in the owner queue was the largest stage in total. The next largest was the write of the data pages. Behind these 620 SETs we found 15,004 late GETs. Of those, 10,971 spent at least 47.186 ms just waiting for an earlier reply.

These measurements come from the recorded minutes of the [write priority experiment](versioned-priority.md). They test a hypothesis raised by the [shifted 270-second stream](versioned-pulse.md). The long stream did not record per-command server timestamps. These separate samples cannot identify the cause of any individual delay in that run or the [original virtual SSD minute](remote-ssd.md).

The [follow-up run](commit-timing.md) recorded both ends of every asynchronous write and flush in one 270-second stream. It separates time before target execution, inside the target and waiting for the next initiator poll.

## Selection and timing

The [join](../ci/versioned_writers.py) uses socket and command sequence. It checks the three recording hashes against the previously verified minute and retains all 852 slow SETs with their client, server and owner timing. Runs 3 and 6 had write priority enabled. Runs 4 and 5 had it disabled.

A slow command took at least 5 ms after both its scheduled arrival and completion of the previous reply on its socket. For a SET to be kept, the time from that point until the first send attempt **plus** the longest gap between client socket checks through its reply must be under 5 ms. This is a per-socket filter. The long stream measured worker progress across sockets. Shorter pauses may still accumulate.

| Run | Slow SETs | Kept | Reply ≥5 ms | Server ≥5 ms | Residual ≥5 ms | After first bytes ≥5 ms | Following late GETs | Wait ≥47.186 ms | Prior wait s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 64 | 18 | 18 | 13 | 0 | 0 | 331 | 95 | 10.615 |
| 4 | 99 | 35 | 33 | 29 | 0 | 0 | 393 | 287 | 32.092 |
| 5 | 406 | 364 | 360 | 345 | 3 | 0 | 8,726 | 6,592 | 930.666 |
| 6 | 283 | 203 | 198 | 174 | 2 | 0 | 5,554 | 3,997 | 502.401 |

- Reply covers the interval from the first send attempt through verification. Server runs from admission until the server sees an empty output buffer.
- The [residual](versioned-pair.md#what-the-clocks-measure) starts with time from completed client send to the first plaintext returned to the client. Subtract the full server duration and the longest client gap, then clamp at zero. This can subtract overlapping periods twice, so small residuals cannot rule out transport or other delays.
- After first bytes covers completion of the reply and verification. No kept SET spent 5 ms there.
- Each late GET waited for the previous reply on the same socket and took at least 250 µs from its scheduled arrival. A continuous queue ends at an idle boundary. A new slow command takes over as head after accounting for its own wait behind the preceding one. This counts each follower at most once. The preceding command might be another GET. The totals measure association and include delays from intervening commands.

## Timing on the server

| Server stage | Total ms | SETs ≥5 ms | Following late GETs | Wait ≥47.186 ms |
|---|---:|---:|---:|---:|
| Before dequeue | 146.895 | 7 | 74 | 27 |
| Owner queue | 2923.048 | 256 | 6,690 | 4,264 |
| Issue to submit | 110.494 | 1 | 4 | 4 |
| Data | 1069.981 | 61 | 1,781 | 1,671 |
| First flush | 269.552 | 13 | 140 | 140 |
| Descriptor | 239.780 | 9 | 90 | 58 |
| Second flush to ready | 148.304 | 4 | 32 | 2 |
| Return to socket | 191.154 | 10 | 40 | 16 |
| Output drain | 36.176 | 2 | 2 | 2 |

The owner queue starts at inbox dequeue or local admission and ends at issue. Issue to submit includes the old-key probe. The next four stages cover data, the first barrier, the descriptor and the final barrier through reply readiness. These are timestamps observed by the server. They include time until it processes a completion. Return to socket covers the trip back to the connection owner. Output drain can finish after the client sees bytes.

Each row sums time across requests, which can overlap on different sockets or share a publication. The last two columns select only SETs with at least 5 ms in that stage. One SET can qualify in several rows. Many shorter stages can also add up to a slow SET.

## What overlapped the owner queue?

| During owner wait | Total ms | SETs ≥5 ms | Following late GETs | Wait ≥47.186 ms |
|---|---:|---:|---:|---:|
| load | 431.378 | 7 | 296 | 247 |
| drain | 60.360 | 0 | 0 | 0 |
| stage | 76.036 | 0 | 0 | 0 |
| clean_commit | 1408.003 | 63 | 1,440 | 748 |
| foreground | 789.316 | 31 | 408 | 295 |
| probe | 24.632 | 0 | 0 | 0 |
| other | 133.323 | 5 | 88 | 52 |

The [cleaner](versioned-queue.md) plans and loads source pages, drains readers, stages relocation and commits the move. The next two rows measure foreground publications and old-key probes. Other covers the remainder. These intervals are disjoint for a given owner. Their durations add to the owner queue time before rounding.

Cleaner commit overlapped 1,408 ms of the 2,923 ms in the owner queue. That leaves substantial time in other stages. A useful follow-up would separate the time until each data or flush completion becomes available from the delay until the owner polls it, retaining the affected sockets. Neither this sample nor the earlier [priority replay](versioned-priority.md#replay-with-less-set-waiting) supports enabling write priority by default.

## Reproduce

The [archive](results/versioned-writers) keeps the selected timestamps, owner overlap durations and counts from uninterrupted socket histories. The [test](../tests/versioned_writers.py) validates the recorded schedule, server stage order, client stamps, owner duration balance and all three tables. The full input is needed to reconstruct the following commands.

```sh
python3 -B ci/versioned_writers.py
python3 -B tests/versioned_writers.py
```

To repeat on fresh data, follow the [priority procedure](versioned-priority.md#reproduce) through the packing step. Keep the raw and packed directories together. Then run this command. It accepts the original files or their gzip-compressed copies.

```sh
python3 -B ci/versioned_writers.py --pack "$out/input" "$out/results" "$out/writes"
```
