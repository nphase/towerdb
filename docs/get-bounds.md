# Where a GET used the 250 µs budget

**Storage work alone cannot explain the misses.** Even on the faster host pair, at least 1.55% of all traced GETs used the entire budget before admission and after reply readiness combined. That minimum exceeded 1% in each of the four minutes. The result justifies measuring the return to the socket owner and the time until send alongside the disk. It leaves the mechanism behind the first [47 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) open.

## What the clocks can tell us

Each minute scheduled 960,000 operations over 20 persistent mutual TLS connections. The [calculator](../ci/get_bounds.py) matches each client operation to a server operation using connection and sequence, checks the request type, destination owner and scheduled time, then uses **all** GETs and SETs to constrain the clocks. Only the 816,000 GETs in each trace enter these tables.

Use the client’s round trip from the start of an exchange to the verified reply. This excludes all waiting before dispatch. A read that already missed the budget here also missed it from scheduled arrival. The [clock model](../ci/exchange_bounds.py) allows an arbitrary offset and a continuous mapping that advances by 0.95–1.05 client ns per server ns. Admission cannot precede the client starting the exchange. The owner must have the reply ready by the time the client verifies it. A server send call can return later than that.

- **Before** counts reads with at least 250 µs from client start to the earliest possible server admission.
- **Work** counts reads that needed at least 250 µs from admission to reply readiness, even allowing that interval to shrink by 5%. It includes fetching the request from the source reactor, waiting for an owner, reading the value and preparing the reply.
- **After** counts reads that spent at least 250 µs from the latest possible reply readiness to client completion. It includes returning the reply to the socket owner.
- **Outside** combines the first and last intervals. For each GET take the larger of their two lower bounds added together and the RTT less 105% of the measured work, rounding conservatively. This also counts GETs where the combined delay exceeded the budget but neither individual bound did. The columns overlap.

Outside time includes work in both processes, TLS, kernel socket processing and network delivery. These traces cannot assign that time to a single layer. Each p99 below is an exact nearest rank before rounding to one decimal place. Other reports use the upper edge of the client's histogram bin. Nominal size groups requests by the key's configured value size, including misses after expiry.

The second table for each pair moves the end of the measured server interval progressively later. Each cell gives the number of GETs with **at least 250 µs remaining outside that interval** and the p99 of the lower bounds in µs. The first column stops when the owner has prepared a reply. The second stops when the socket owner has received it. These timestamps coincide for a local request. The last stops after the final server send, using zero as the minimum time after send if its ordering with client completion is uncertain. The left endpoint stays at admission. A lower bound below 250 µs cannot establish a pass.

## Traces with long connection queues

On the [queued SET check trials](reclaim-probes.md#how-the-backlog-grew), **372,715 of 3,264,000 GETs (11.42%)** spent the entire budget outside admission through readiness. The share rose from 9.11% on nominal 1 KiB records to 14.32% on 8 KiB records. In every trace over 1% used at least the full budget after readiness alone. Work also exhausted the budget on at least 1,065,027 GETs (32.63%). These are minimum counts on this pair of hosts.

| Run | Nominal bytes | GETs | Before ≥250 µs | Work ≥250 µs | After ≥250 µs | Before + after ≥250 µs | Outside p99 µs | RTT p99 µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1024 | 271,768 | 2,819 | 73,463 | 3,084 | 24,965 | 576.5 | 4,777.7 |
| 1 | 4096 | 272,042 | 2,812 | 87,056 | 3,458 | 29,858 | 590.5 | 4,849.5 |
| 1 | 8192 | 272,190 | 2,996 | 101,858 | 3,898 | 39,651 | 610.5 | 4,914.9 |
| 1 | all | 816,000 | 8,627 | 262,377 | 10,440 | 94,474 | 592.1 | 4,848.9 |
| 2 | 1024 | 271,768 | 2,835 | 67,224 | 3,865 | 26,048 | 615.0 | 4,350.5 |
| 2 | 4096 | 272,042 | 2,730 | 80,864 | 4,492 | 31,172 | 625.5 | 4,389.3 |
| 2 | 8192 | 272,190 | 2,739 | 96,268 | 5,262 | 41,455 | 654.5 | 4,410.7 |
| 2 | all | 816,000 | 8,304 | 244,356 | 13,619 | 98,675 | 632.2 | 4,388.9 |
| 5 | 1024 | 271,768 | 3,344 | 77,484 | 5,283 | 26,561 | 696.6 | 4,670.5 |
| 5 | 4096 | 272,042 | 3,340 | 103,114 | 6,211 | 31,378 | 725.6 | 4,780.0 |
| 5 | 8192 | 272,190 | 3,604 | 129,348 | 7,214 | 41,063 | 751.3 | 4,813.4 |
| 5 | all | 816,000 | 10,288 | 309,946 | 18,708 | 99,002 | 725.6 | 4,756.6 |
| 6 | 1024 | 271,768 | 2,639 | 69,029 | 2,817 | 21,497 | 552.2 | 4,662.0 |
| 6 | 4096 | 272,042 | 2,573 | 82,213 | 3,266 | 25,313 | 565.0 | 4,701.0 |
| 6 | 8192 | 272,190 | 2,752 | 97,106 | 3,694 | 33,754 | 588.7 | 4,786.8 |
| 6 | all | 816,000 | 7,964 | 248,348 | 9,777 | 80,564 | 568.3 | 4,718.1 |

| Run | Route | GETs | Ready | At socket owner | Send returned |
|---:|---|---:|---:|---:|---:|
| 1 | local | 203,474 | 19,072 / 489.1 | 19,072 / 489.1 | 11,812 / 416.9 |
| 1 | forwarded | 612,526 | 75,402 / 621.3 | 44,454 / 428.1 | 35,004 / 416.3 |
| 2 | local | 203,474 | 20,597 / 542.1 | 20,597 / 542.1 | 11,885 / 412.1 |
| 2 | forwarded | 612,526 | 78,078 / 661.8 | 44,473 / 422.1 | 34,658 / 410.2 |
| 5 | local | 203,474 | 19,950 / 609.8 | 19,950 / 609.8 | 11,378 / 444.1 |
| 5 | forwarded | 612,526 | 79,052 / 761.6 | 41,547 / 453.6 | 33,108 / 441.8 |
| 6 | local | 203,474 | 15,998 / 468.7 | 15,998 / 468.7 | 9,837 / 397.7 |
| 6 | forwarded | 612,526 | 64,566 / 595.8 | 36,416 / 412.0 | 28,817 / 399.5 |

The bound remained above 397 µs at p99 for both routes through the last send in all four traces. Faster cross-core transfers alone would leave other substantial delays on this pair.

## Traces with shorter queues

In the [separate and combined read comparison](reclaim-reads.md#paired-results), the minimum outside share fell to **50,707 of 3,264,000 (1.55%)**. That includes 14,498 of 1,087,072 nominal 1 KiB GETs (1.33%) and 19,307 of 1,088,760 nominal 8 KiB GETs (1.77%). The work interval alone still took at least 250 µs for 229,549 GETs (7.03%).

| Run | Nominal bytes | GETs | Before ≥250 µs | Work ≥250 µs | After ≥250 µs | Before + after ≥250 µs | Outside p99 µs | RTT p99 µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1024 | 271,768 | 205 | 12,272 | 223 | 3,301 | 263.7 | 617.3 |
| 1 | 4096 | 272,042 | 204 | 17,369 | 294 | 3,828 | 275.9 | 665.5 |
| 1 | 8192 | 272,190 | 173 | 24,178 | 372 | 4,360 | 285.6 | 699.2 |
| 1 | all | 816,000 | 582 | 53,819 | 889 | 11,489 | 275.1 | 668.7 |
| 2 | 1024 | 271,768 | 233 | 14,437 | 336 | 3,800 | 275.7 | 672.3 |
| 2 | 4096 | 272,042 | 250 | 20,580 | 389 | 4,311 | 286.3 | 722.2 |
| 2 | 8192 | 272,190 | 269 | 28,637 | 522 | 5,025 | 299.5 | 755.8 |
| 2 | all | 816,000 | 752 | 63,654 | 1,247 | 13,136 | 287.3 | 722.4 |
| 5 | 1024 | 271,768 | 193 | 12,731 | 274 | 3,530 | 269.1 | 642.4 |
| 5 | 4096 | 272,042 | 184 | 17,947 | 322 | 4,203 | 281.1 | 691.6 |
| 5 | 8192 | 272,190 | 216 | 25,366 | 415 | 4,818 | 293.0 | 722.5 |
| 5 | all | 816,000 | 593 | 56,044 | 1,011 | 12,551 | 281.8 | 690.5 |
| 6 | 1024 | 271,768 | 191 | 12,816 | 462 | 3,867 | 275.0 | 642.7 |
| 6 | 4096 | 272,042 | 187 | 17,997 | 540 | 4,560 | 287.5 | 685.8 |
| 6 | 8192 | 272,190 | 218 | 25,219 | 617 | 5,104 | 299.5 | 724.5 |
| 6 | all | 816,000 | 596 | 56,032 | 1,619 | 13,531 | 288.0 | 689.9 |

| Run | Route | GETs | Ready | At socket owner | Send returned |
|---:|---|---:|---:|---:|---:|
| 1 | local | 203,474 | 2,065 / 250.9 | 2,065 / 250.9 | 1,100 / 208.1 |
| 1 | forwarded | 612,526 | 9,424 / 280.6 | 3,760 / 215.8 | 3,287 / 207.0 |
| 2 | local | 203,474 | 2,384 / 263.9 | 2,384 / 263.9 | 1,343 / 218.3 |
| 2 | forwarded | 612,526 | 10,752 / 292.4 | 4,388 / 227.5 | 3,872 / 218.2 |
| 5 | local | 203,474 | 2,294 / 260.5 | 2,294 / 260.5 | 1,213 / 216.6 |
| 5 | forwarded | 612,526 | 10,257 / 286.5 | 4,318 / 227.4 | 3,742 / 217.4 |
| 6 | local | 203,474 | 2,586 / 270.8 | 2,586 / 270.8 | 1,566 / 228.0 |
| 6 | forwarded | 612,526 | 10,945 / 292.0 | 5,158 / 236.8 | 4,621 / 227.9 |

Of 2,450,104 forwarded GETs, the outside count fell from 41,378 at readiness to 17,624 at receipt by the socket owner. For 813,896 local GETs the count stayed at 9,329 until the send was included. After send the shares were close at 0.63% forwarded and 0.64% local. The assignment of keys to sockets was fixed. These groups can differ in demand and contention. The change in bounds does not predict a speedup from routing.

The [owner](../src/reactor.hpp) marks a GET ready after encoding its response. The [network loop](../src/server.cpp) publishes forwarded replies to a future and checks that future on the socket owner. For a local reply the same reactor still has to return to socket service. The [next local comparison](socket-replies.md) gave each socket owner a bounded opportunity to send ready replies before polling. The timing test used loopback. A separate encrypted test checked ordered replies with slow clients.

## Reproduction

The repository contains [the first four summaries](results/gce-reclaim-probes-bounds.jsonl) and [the four follow-up summaries](results/gce-source-bounds.jsonl). Run these commands from the repository root.

```sh
for base in docs/results/gce-reclaim-probes docs/results/gce-source
do
  python3 -B ci/get_bounds.py "$base.jsonl" --bounds "$base-bounds.jsonl"
done
python3 -B tests/bounded_delivery.py
```

With the corresponding private client and server recordings, replace `--bounds "$base-bounds.jsonl"` with `--recordings "$raw"` to generate new summaries. The [tests](../tests/bounded_delivery.py) check clock constraints against 4,000 synthetic exchanges with known clock rates and offsets, verify the 1% boundary and reconcile the recorded client totals by value size.
