# How much of 47 ms survives without the queue?

**Between 0.935 and 4.673 ms of GET p99 remains** when we subtract every wait for the preceding reply on the same connection in the [original virtual SSD minute](remote-ssd.md#what-caused-the-47-ms-tail). That lowers p99 by at least 90%. It also leaves at least 754,936 of 816,000 GETs at or above the 250 µs deadline. Reducing the queue and improving request service are separate jobs.

This is an accounting exercise with fixed service times. Adding connections, pipelining, changing the client or moving a barrier can change contention and the distribution of service. The bounds make no prediction about how much faster a particular implementation will be. They also leave open what started the [seven bursts](remote-ssd.md#what-caused-the-47-ms-tail).

In a [separate four-controller experiment](set-layout.md#matching-requests-and-storage-callbacks), over 99% of GETs that reached 47 ms spent at least 80% of their delay behind earlier replies. That measurement includes same-kernel owner and storage traces unavailable for this original capture.

## Separate the measured intervals

The [client used in the run](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/latency.cpp#L663-L686) scheduled 16,000 commands per second for 60 seconds over 20 connections, with 85% GETs. Each connection could have one request outstanding. The client tracked three nonnegative intervals for a GET.

- **Prior wait** runs from scheduled arrival until the preceding reply is verified, or zero if the connection was free.
- **Other dispatch** runs from that point to the start of sending the GET.
- **Round trip** runs from send start through verification of the GET reply. This includes client work, transport, the server and storage.

We keep every GET in the population, subtract the specified percentage of *its own* prior wait and rank the resulting times again. No individual request trace survived. These intervals enclose the exact 99th percentile that such a calculation would produce, rounded outward to nanoseconds. The first row reflects [histogram precision](../src/histogram.hpp). The bounds are conservative and need not be attainable.

| Prior wait subtracted | GET p99 lower bound (ms) | GET p99 upper bound (ms) |
| ---: | ---: | ---: |
| 0% | 47.185920 | 47.251455 |
| 25% | 35.389440 | 47.251455 |
| 50% | 23.592960 | 47.251455 |
| 75% | 11.796480 | 26.879869 |
| 90% | 4.718592 | 13.146103 |
| 99% | 0.934912 | 5.309737 |
| 100% | 0.934912 | 4.672712 |

Even after subtracting the entire prior wait, **92.52% to 93.43%** of GETs would still miss the deadline. The [client](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/latency.cpp#L40-L57) counted 693,712 late on round trip alone with dispatch below 250 µs, and 61,224 late on both. All of these would still be late. Of the 762,359 original misses, at most 7,423 could become timely from this subtraction. A client with no dispatch delay at all would still have the measured round-trip p99 of about 935 µs.

## Before the client sent the GET

**GET p99 was already at least 46.465 ms before send.** In the [original minute](results/gce-pcie-failure.json), all three value sizes and even misses had over 45 ms of dispatch delay at p99. For each GET, set only its own round trip to zero and keep its actual dispatch time. The resulting latency is exactly dispatch, so the histogram bounds its p99 directly. At least 98.3% of the original p99 remains in this calculation. This does not predict the effect of speeding up *earlier* requests. Their replies can bring later send times forward.

| GET group | GETs | Scheduled p99 ms | Before send p99 floor ms | At or above that rank | Waited ≥40 ms for earlier replies, at least |
|---|---:|---:|---:|---:|---:|
| All | 816,000 | 47.251455 | 46.465024 | 8,161 | 8,039 |
| 1 KiB | 271,768 | 47.054847 | 46.268416 | 2,718 | 2,592 |
| 4 KiB | 272,042 | 47.513599 | 46.727168 | 2,721 | 2,603 |
| 8 KiB | 272,190 | 47.120383 | 46.333952 | 2,722 | 2,597 |
| Hit | 784,439 | 47.251455 | 46.465024 | 7,845 | 7,723 |
| Miss | 31,561 | 46.202879 | 45.809664 | 316 | 180 |

The table ranks each group by time from scheduled arrival to the start of sending. The scheduled p99 column is the original end-to-end histogram ceiling. The two rankings can contain different GETs. Record sizes describe the requested key's value class, including when it was absent. Hits and misses are a separate split of the same population.

There are 8,161 GETs from the nearest-rank dispatch p99 through the end, including that rank itself. Each must have taken at least 46,465,024 ns before send and at least that long overall. Only nine seconds had any GET that slow. Across those seconds **794,400,598 ns** of dispatch time was outside waits for earlier replies. Any of these 8,161 GETs that waited less than 40 ms for earlier replies had to spend at least 6,465,025 ns of that budget. There can be at most 122 of them, leaving **at least 8,039** that waited 40 ms or longer. Each subgroup gets the entire eligible budget separately, which makes the lower bounds conservative. This uses only the client clock.

The [sector read trials](sector-gets.md) target uncached service time. For the original tail, the more important question is which *preceding* exchanges delayed the next send. The [later captures](queue-origins.md) contain those exchanges. The original minute lacks a complete sequence of sends, replies and storage callbacks.

The [successor count](remote-ssd.md#which-gets-waited-the-entire-47-ms-before-send) answers a different question. It uses service order and each second's latency ranks to count at least 1,060 GETs whose prior wait alone reached the full 47.186 ms threshold. These can overlap the GETs counted above.

## Why the upper bound holds

The [saved counters](results/gce-pcie-failure.json) give the sums of both dispatch components and several ranks for each second of scheduled arrivals. For complete subtraction, a GET has only other dispatch and round trip left. Test a candidate upper bound of **4,672,712 ns**.

1. In each second, grant every GET above that second's round-trip p99 a free exception. There can be at most 136 of 13,600.
2. In second 21 the reported round-trip p99 is 4,653,055 ns. Each further GET exceeding the candidate must consume at least 19,658 ns of other dispatch. Even assigning all 102,456,355 ns of that budget to these GETs can pay for only 5,211. Adding the free exceptions gives 5,347.
3. A GET can never get slower from this subtraction. Exclude ranks whose original latency ceiling was already at or below the candidate. Each second has at most 13 GETs above its p99.9 and 136 above its p99. Use its maximum for the top 13.
4. Adding the resulting caps over all 60 windows gives at most 8,160 GETs strictly above the candidate. This is exactly 1% of the sample. Reducing the candidate by one nanosecond gives 8,161 under the same calculation, so that tighter limit no longer follows. At most 1,114 GETs could still reach the original bin floor of 47,185,920 ns.

For partial subtraction, let `f` be the fraction removed. Then

```text
remaining = (1 − f) × original + f × (round trip + other dispatch)
```

For each rank, substitute its original latency ceiling and the window's round-trip p99 to find the least other dispatch that can exceed the candidate. Spend the window budget on the cheapest ranks first, allow all round-trip exceptions, and cap by eligible ranks. The [checker](../ci/pcie_wait.py) uses integers and binary search. The lower bound follows because each remaining time is at least its own round trip and at least the retained fraction of its original latency. Ranking preserves both inequalities.

## Cross-checks and implications

For a new completed [streaming run](stream.md), use `python3 -B tools/stream_check.py --wait-bounds stream.txt` to check the same full subtraction without a per-request trace.

The [tests](../tests/pcie_wait_results.py) check the bounds against individual synthetic requests including ties, different latency ranks, bin boundaries and nonintegral percentage reductions. They also match [18 recordings](queue-origins.md#what-changes-in-replay) by client and server digest. For each recording, the bounds computed from aggregate counters overlap the independently measured histogram bin after all prior waits were removed. All 18 exact replay miss counts fall within their predicted ranges. These checks use existing recordings and add no benchmark runs to the validation totals.

On later uncached runs, [queues starting with a SET](queue-origins.md) dominated cumulative waiting. [Spreading commit descriptors over 512 pages](descriptor-rotation.md) reduced scheduled p99 in matched pairs. [The remaining uncached read path](read-path-budget.md) still needs work. Preserve both durability barriers and measure independent client, network, owner and device intervals on the same requests when comparing changes. The original aggregate counters cannot distinguish a slow storage command from a scheduling or transport delay.

```sh
python3 -B ci/pcie_wait.py
python3 -B tests/pcie_wait_results.py
```
