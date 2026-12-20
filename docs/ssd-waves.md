# Two slowdowns within the final SSD burst

**On eight connections, both scheduled GET latency and waiting for the preceding reply rose by at least 20 ms, fell by at least 20 ms and rose again by at least 20 ms.** The first set of slow reads finished at least 91.302 ms before any of the second set was due. The original minute had seven clusters of slow reads in the [one-second counters](remote-ssd.md#what-caused-the-47-ms-tail). The last cluster contains at least two distinct slowdowns.

This uses the original [failed SSD capture](ssd-staging.md#how-the-evidence-was-recovered), assuming a continuous server clock within 5% of the client clock. It does not depend on original append positions or an estimate of clock offset. It establishes a partial catch-up on individual connections. We cannot tell whether queues emptied, whether the same underlying problem persisted through the interval or which operation triggered the delays. Preserve both periods and the intervening exchanges in future recordings.

## How to measure a GET using two writes

The client scheduled one command per connection every 1.25 ms and verified the previous reply before sending another. On 15 of the 20 connections it requested a 100 ms lifetime on a SET every 100 ms. Each of these writes left a millisecond timestamp from staging in the [captured records](results/gce-pcie-staging.json). There were 80 commands between successive markers counting the first SET and excluding the next one.

Pick four consecutive markers on the same connection, A through D. Use the GET immediately **before** A, the one **after** B, the one **before** C and the one **after** D. For each of the three changes, compare a GET after a SET with a GET before a SET.

- The earlier neighbor of A or C had its reply verified by the time the SET staged. Its entire scheduled latency was at most that stage time minus the GET's scheduled arrival.
- The later neighbor of B or D was still waiting for its predecessor at least until that SET staged, if it was already due. Its prior-reply wait was at least that stage time minus the GET's scheduled arrival, or zero if negative.
- Subtract the first upper bound from the second lower bound. If positive, this is a minimum difference in **both** scheduled latency and prior-reply wait. A GET's total latency always includes its own prior-reply wait. Negative bounds leave the direction open.

For the two rises, take the lower bound on the time between SET stages and subtract 102.5 ms, the gap between GET due times. For the drop, subtract the upper bound on the time between stages from 97.5 ms. Allow a full millisecond for timestamp truncation in either direction and use the [clock rate bounds](ssd-staging.md#clock-assumptions). The analysis compares the same four GETs throughout. It never subtracts percentiles.

For example, connection 19 has GET slots 922,559, 924,199, 925,759 and 927,399. Its SET timestamps differ by 135, 61 and 163 ms. The second rise is at least `(163 − 1) / 1.05 − 102.5` ms, more than **51.785 ms**. That GET had already crossed the 47.185920 ms bin floor waiting for the preceding reply. This does not identify which read ranked at p99.

## How widespread was it?

The first SETs were due from 57.580 s up to 57.680 s. The table gives lower bounds rounded to the nearest microsecond. The next two tables count connections meeting the stated minimum on **all three** changes. The first varies clock uncertainty. The second moves the start in 20 ms steps with 5% allowance. This is an exploratory choice of window. Of the 80 complete aligned windows with room for both neighboring GETs, the nine with any strictly positive result are shown. They overlap.

| Connection | First SET slot | Marker gaps ms | First rise ms | Drop ms | Second rise ms |
|---:|---:|---|---:|---:|---:|
| 0 | 921,600 | 157 / 56 / 119 | 46.071 | 37.500 | 9.881 |
| 2 | 922,242 | 147 / 53 / 150 | 36.548 | 40.658 | 39.405 |
| 3 | 921,283 | 139 / 95 / 82 | 28.929 | -3.553 | -25.357 |
| 4 | 921,924 | 145 / 57 / 137 | 34.643 | 36.447 | 27.024 |
| 6 | 922,566 | 133 / 63 / 133 | 23.214 | 30.132 | 23.214 |
| 7 | 921,607 | 164 / 56 / 116 | 52.738 | 37.500 | 7.024 |
| 8 | 922,248 | 138 / 62 / 114 | 27.976 | 31.184 | 5.119 |
| 10 | 921,290 | 146 / 81 / 112 | 35.595 | 11.184 | 3.214 |
| 11 | 921,931 | 139 / 68 / 143 | 28.929 | 24.868 | 32.738 |
| 12 | 922,572 | 135 / 60 / 136 | 25.119 | 33.289 | 26.071 |
| 14 | 921,614 | 136 / 70 / 129 | 26.071 | 22.763 | 19.405 |
| 15 | 922,255 | 145 / 55 / 135 | 34.643 | 38.553 | 25.119 |
| 16 | 921,296 | 127 / 97 / 127 | 17.500 | -5.658 | 17.500 |
| 18 | 921,938 | 155 / 53 / 138 | 44.167 | 40.658 | 27.976 |
| 19 | 922,579 | 135 / 61 / 163 | 25.119 | 32.237 | 51.786 |

| Clock allowance | All three positive | ≥5 ms | ≥10 ms | ≥20 ms |
|---:|---:|---:|---:|---:|
| 0% | 13 | 13 | 12 | 9 |
| 1% | 13 | 13 | 11 | 9 |
| 5% | 13 | 12 | 9 | 8 |
| 10% | 12 | 9 | 9 | 4 |
| 15% | 10 | 9 | 8 | 1 |
| 20% | 9 | 8 | 4 | 0 |

| Start s | All three positive | ≥5 ms | ≥10 ms | ≥20 ms |
|---:|---:|---:|---:|---:|
| 57.500 | 1 | 0 | 0 | 0 |
| 57.520 | 4 | 3 | 1 | 0 |
| 57.540 | 7 | 6 | 4 | 3 |
| 57.560 | 10 | 9 | 6 | 5 |
| 57.580 | 13 | 12 | 9 | 8 |
| 57.600 | 12 | 12 | 9 | 8 |
| 57.620 | 9 | 9 | 8 | 8 |
| 57.640 | 6 | 6 | 5 | 5 |
| 57.660 | 3 | 3 | 3 | 3 |

At 5%, 13 connections show all three changes. The eight with changes of at least 20 ms were connections 2, 4, 6, 11, 12, 15, 18 and 19. They span both client workers. For each of the two slow groups, the immediately preceding SETs span all four storage owners. This identifies the requests affected, without attributing the delay to their destinations.

For those eight connections the latest scheduled GET in the first slow group was slot 924,199, due at 57.762437500 s. All GETs due in that second took at most 67.760483 ms, so all eight finished by 57.830197983 s. The earliest in the second slow group was slot 926,744, due at 57.921500000 s. That leaves at least **91.302017 ms** between them. Even including all 13 connections leaves 51.677017 ms. These are separations between the selected reads. Other work could have been slow throughout.

## Check against exact client timings

We used [12 independent local recordings](ssd-progress.md#check-against-independent-recordings) with both staging timestamps and exact client verification times. Each selected two-second interval contained 252 usable four-marker sequences. The [collector](../ci/pcie_waves.py) compared the bound for each rise or drop with the measured prior-reply wait of the high GET minus the full latency of the low GET. All 9,072 comparisons across 3,024 sequences passed. The smallest margin was 1.783485 ms.

The [saved controls](results/docker-pcie-waves.jsonl) include eight sequences whose measured differences all reached 20 ms. The marker test detected two. It can miss real slowdowns. It cannot verify the original machine's clock behavior. The [tests](../tests/pcie_waves_results.py) also use 1,250 synthetic sequences with changing clock rates, a flat schedule and inconsistent inputs.

## Reproduce

From the repository root, run the checks on the archived summary and records.

```sh
python3 -B ci/pcie_waves.py
python3 -B tests/pcie_waves_results.py
```

With the [private local recordings](ssd-progress.md#reproduce) available, regenerate the controls by running `python3 -B ci/pcie_waves.py --collect "$TRACE_ROOT"`. Each input pair is checked against its published digests before comparison.
