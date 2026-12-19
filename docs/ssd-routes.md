# Which late GETs crossed reactors on the original SSD?

**Both local and forwarded reads were already tens of milliseconds late before sending.** From the original client histograms and routing counters alone, at least 317 GETs handled by their own reactor and 4,080 forwarded GETs had to wait 30 ms for earlier replies. Skipping the cross-core transfer for a particular GET could not have prevented its own prior wait. Earlier operations on the same connection may still have been affected by forwarding.

## Reconstruct the connections

The [failed virtual PCIe run](results/gce-pcie-failure.json) recorded 21 authenticated TLS connections with no connection churn during the measured minute. The original [client](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/latency.cpp#L505-L539) used one socket to load 58,000 keys and then opened 20 persistent connections in sequence. The [server](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/src/server.cpp#L1832-L1845) rotated acceptance to the [next reactor](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/src/reactor_group.hpp#L152-L157) after each accept. The four recorded counts were 5, 5, 6 and 5. This places the preload on reactor 2, the first timed connection on 3, then 0, 1, 2 and so on.

We checked that reconstruction against the independent server totals. Replaying all preloaded keys and 960,000 scheduled operations predicts 194,014, 198,155, 178,606 and 193,463 forwards to the respective owners. All four match exactly, as do the SET totals after accounting for grouped publications. This relies on the isolated listener and the recorded client configuration. The [checker](../ci/pcie_routes.py) rejects inconsistent counts.

The first table splits the timed workload only. Each route has a separate lower bound on RTT misses. Across all GETs, at most 61,064 round trips took less than 250 µs. Give all of those fast replies to the route under consideration. The remainder on that route must have missed on round trip alone.

The next table counts GETs that were already delayed **before sending**, using only the schedule and client histograms. The third table uses the [surviving timestamps](ssd-staging.md) to classify specific delayed arrivals in seconds 58 and 59. The fourth considers the corresponding timed SETs. Wait times and affected counts are lower bounds. The populations overlap.

| Route | Timed GETs | Timed SETs | Minimum GET RTT misses |
| --- | ---: | ---: | ---: |
| Local | 203,474 | 35,849 | 142,410 |
| Forwarded | 612,526 | 108,151 | 551,462 |

| Prior wait ms | Slots ahead | Local GETs ≥ | Limit | Unpaired | Forwarded GETs ≥ | Limit | Unpaired |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.25 | 37 | 1,499 | 5 | 667 | 4,080 | 2 | 0 |
| 10 | 29 | 1,318 | 5 | 1,574 | 4,080 | 2 | 0 |
| 20 | 21 | 1,033 | 6 | 1,963 | 4,080 | 2 | 0 |
| 30 | 13 | 317 | 8 | 5,626 | 4,080 | 2 | 0 |

| Evidence | Rate allowance | GET route | ≥250 µs | ≥47.185920 ms | Longest ms | Cumulative s |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| Expiry | Order only | Local | 47 | 0 | 25.9375 | 0.501 |
| Expiry | Order only | Forwarded | 154 | 0 | 38.4375 | 1.768 |
| Expiry | 5% | Local | 295 | 5 | 56.5099 | 5.102 |
| Expiry | 5% | Forwarded | 765 | 18 | 58.8026 | 13.872 |
| Append | Order only | Local | 818 | 0 | 44.6875 | 11.626 |
| Append | Order only | Forwarded | 2,422 | 2 | 47.1875 | 33.603 |
| Append | 5% | Local | 1,038 | 11 | 56.5099 | 20.487 |
| Append | 5% | Forwarded | 3,046 | 47 | 60.9704 | 58.712 |

| SET route | PX markers | Markers delayed ≥47.185920 ms | Longest lower bound ms | Slots over the threshold |
| --- | ---: | ---: | ---: | --- |
| Local | 80 | 0 | 44.2730 | None |
| Forwarded | 220 | 4 | 60.0526 | 923200, 923207, 923538, 927379 |

## Why later GETs had to wait

The slowest 8,160 GETs each took at least 47,185,920 ns, the lower edge of the [recorded p99 bin](remote-ssd.md#what-caused-the-47-ms-tail). Every lane had a scheduled arrival every 1.25 ms. Each GET had to finish before the client could send the next command in that lane. For example, a GET 20 slots after one of those slow GETs waited at least 47.185920 − 25 = 22.185920 ms before sending. Intervening SETs preserve that order.

The histograms do not identify the 8,160 slots. We treat **every** GET in a one-second window whose maximum reached the bin floor as a candidate. For each desired wait and route we perform the following count.

1. For each candidate, mark the range of later slots on the same connection that must still be waiting if the candidate is in the slowest 1%. Include slots past a second boundary and stop at the end of the run.
2. Walk the later GETs on that route in order. Match each to at most a fixed number of earlier candidates whose range includes it. Match a candidate at most once, using the oldest eligible ones first.
3. Allow every unpaired candidate to be in the slowest 1%. At least 8,160 minus the unpaired count must then have a match. Divide by the per-GET limit, rounding up, to bound the number of **distinct** delayed GETs. Try multiple limits and retain the strongest valid bound.

This argument needs no assumptions about device service, wall-clock drift or the exact distribution of slow GETs within a window. The [test](../tests/ssd_routes.py) enumerates all possible placements of the slowest group on short random schedules and verifies that the bound never exceeds the forced count.

## Reading the final burst

The expiry rows use the order of the surviving PX timestamps. A 5% rate allowance also uses time differences. The append rows additionally assume that the surviving locations preserve original append order. The [staging analysis](ssd-staging.md#clock-assumptions) covers the clock assumptions and the limits of the failed image. We assign each delayed GET to its own route, regardless of which route the preceding SET used. The longest and cumulative columns are lower bounds on prior wait. Crossing the p99 bin floor does not establish exact membership in the slowest 1%.

All four PX markers whose staging delay provably reached the bin floor belong to forwarded SETs. Forwarded SETs also made up 220 of the 300 available markers. Four selected delays give little evidence about how often either route stalled. The markers give no send or inbox timestamps, so the delay could already have been present before the handoff.

For example, connection 7 sent SET 923,207 through reactor 2 to owner 1. GET 923,247 was scheduled 2.5 ms later on the same connection, with owner 2. It had to wait at least **56.5098 ms** before sending even though its own request stayed local. This uses the [59.009868 ms bound on the SET](ssd-staging.md#before-the-write-reached-its-owner) with 5% clock allowance. The five local GETs that reached the bin floor by this argument were 923,220, 923,247, 923,558, 923,578 and 923,598.

Reproduce with `python3 -B ci/pcie_routes.py`. Compare with the [local experiment that removed all forwarding](owner-sockets.md). Neither analysis recovers the first stalled exchange in the original seven bursts.
