# Which requests finished during the final SSD delay?

**At least 123 other requests started and finished while one late SET waited to reach staging.** Sixteen were acknowledged writes. The client thread responsible for the delayed SET completed 46 of the exchanges. This follows from the [original SSD image](ssd-staging.md#how-the-evidence-was-recovered) and the request schedule, using only the order of the stored expiration timestamps.

The [47.25 ms GET p99](remote-ssd.md#what-caused-the-47-ms-tail) was measured before the failed restart. Client queues spread earlier delays to subsequent GETs. In the final burst, other connections and storage owners continued making progress during a long wait. The evidence rules out a continuous stop of the whole system for that entire wait. Shorter interruptions, repeated delays and slow service on a particular path remain possible. The image does not cover the first six bursts with comparable detail.

[Comparing GETs on either side of four successive markers](ssd-waves.md) shows that the same connections partially caught up and then slowed again.

[The client’s polling order](socket-returns.md) also proves that the worker kept returning to the delayed connection. Between the scheduled arrival of the next GET and staging of SET 927,379, the worker attempted at least 60 TLS calls on connection 19.

## Five connections give a direct count

SET 927,379 was scheduled at 57.9611875 seconds on connection 19. Five SETs scheduled later have earlier expiration timestamps. They all requested PX 100. The ordering requires a nondecreasing server clock and correct retained records. It needs no estimate of the clock offset or rate and no assumption about where a cleaner put a record.

| Earlier stage, later due | Connection | Due after 927,379 ms | Stage clock lead ms | First intervening slot | Last intervening slot | Full exchanges | SETs |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 927,683 | 3 | 19.0000 | 33 | 927,383 | 927,663 | 15 | 2 |
| 927,690 | 10 | 19.4375 | 13 | 927,390 | 927,670 | 15 | 2 |
| 928,000 | 0 | 38.8125 | 10 | 927,380 | 927,980 | 31 | 4 |
| 928,007 | 7 | 39.2500 | 6 | 927,387 | 927,987 | 31 | 4 |
| 928,014 | 14 | 39.6875 | 13 | 927,394 | 927,994 | 31 | 4 |

For example, the [original client](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/latency.cpp#L733-L776) issued one request at a time on connection 3, with 20 slots between requests. It had to verify the reply for 927,663 before sending 927,683. Counting back in steps of 20 gives 15 requests that were due strictly after 927,379 and finished before 927,683 staged. The five lists are disjoint. The odd-numbered connections share a polling thread, so connections 3 and 7 alone prove 15 + 31 replies on the affected thread.

No count includes the five timestamped SETs themselves. Each could have been waiting for a flush or for the reply to arrive. Counting acknowledged SETs also differs from counting independent flushes, because grouped writes can share barriers.

## How much work can the image establish?

The [analyzer](../ci/pcie_progress.py) fixes the same four [timed SETs](ssd-staging.md#bounds-for-the-final-burst) in every comparison. They reached the original GET p99 bin floor of 47.185920 ms before staging under the 5% clock model. These are SETs selected to investigate queueing. Their times do not identify the GET at the p99 rank.

- **Marker order** uses strictly earlier timestamps and command order on each connection. Equal millisecond timestamps do not establish order.
- **Expiry 5%** allows a continuous server clock running between 95% and 105% of the client clock, with millisecond truncation. No independent measurement of the clock rate survived the incident.
- **Append only** uses original order within each owner's retained log and ignores timestamps. It assumes the selected records stayed in their original positions.
- **Both 5%** uses the rate allowance and the same conditional order.

| Evidence | SET slot | Stage delay ms | Same connection | Same worker | All replies | Complete exchanges | Of which SETs by owner 0 / 1 / 2 / 3 |
|---|---:|---:|---:|---:|---:|---:|---|
| Marker order | 923,200 | 0.875–69.010 | 0 | 0 | 0 | 0 | 0 / 0 / 0 / 0 |
| Marker order | 923,207 | 20.250–69.010 | 0 | 16 | 16 | 16 | 1 / 0 / 1 / 0 |
| Marker order | 923,538 | 0.000–69.010 | 0 | 0 | 0 | 0 | 0 / 0 / 0 / 0 |
| Marker order | 927,379 | 39.688–69.010 | 0 | 46 | 123 | 123 | 0 / 6 / 3 / 7 |
| Expiry 5% | 923,200 | 52.079–63.734 | 0 | 6 | 10 | 7 | 0 / 0 / 0 / 0 |
| Expiry 5% | 923,207 | 59.010–69.010 | 0 | 26 | 44 | 41 | 2 / 1 / 2 / 0 |
| Expiry 5% | 923,538 | 52.007–63.060 | 0 | 29 | 33 | 29 | 0 / 2 / 0 / 0 |
| Expiry 5% | 927,379 | 60.053–69.010 | 0 | 84 | 198 | 194 | 4 / 7 / 4 / 9 |
| Append only | 923,200 | 4.438–65.448 | 0 | 0 | 3 | 3 | 0 / 0 / 0 / 0 |
| Append only | 923,207 | 26.625–69.010 | 7 | 61 | 115 | 109 | 3 / 2 / 1 / 3 |
| Append only | 923,538 | 22.938–69.010 | 7 | 45 | 117 | 113 | 1 / 2 / 3 / 4 |
| Append only | 927,379 | 46.812–69.010 | 33 | 198 | 418 | 403 | 9 / 16 / 8 / 12 |
| Both 5% | 923,200 | 52.079–62.829 | 6 | 50 | 94 | 83 | 1 / 0 / 1 / 1 |
| Both 5% | 923,207 | 59.010–69.010 | 13 | 142 | 275 | 259 | 7 / 5 / 7 / 6 |
| Both 5% | 923,538 | 52.007–60.752 | 20 | 174 | 348 | 328 | 6 / 10 / 8 / 9 |
| Both 5% | 927,379 | 60.053–69.010 | 40 | 319 | 683 | 664 | 23 / 26 / 16 / 18 |

Each interval starts at the selected SET's scheduled arrival and ends when its owner stages the replacement. Stage delay gives a lower and upper bound in milliseconds, rounded for display. Counts are conservative minimums. Same connection is included in same worker, which is included in all replies. A complete exchange also had to start after the interval began. The last column counts SETs among those exchanges. A zero means the evidence did not force a positive count.

For 927,379, allowing 5% rate variation establishes **194 complete exchanges, including 24 durable SETs across all four owners**. The same worker verified at least 84 replies. If append order also held, the affected connection itself verified at least 40 earlier replies. In that case the delay spanned several exchanges on the same connection. No claim here requires treating the startup failure as a latency measurement.

## Could one client pause fill the wait?

| Evidence | SET slot | Gap on its connection ms | Gap on its worker ms |
|---|---:|---:|---:|
| Marker order | 923,200 | 69.010 | 68.010 |
| Marker order | 923,207 | 69.010 | 67.885 |
| Marker order | 923,538 | 69.010 | 68.010 |
| Marker order | 927,379 | 69.010 | 67.948 |
| Expiry 5% | 923,200 | 63.734 | 49.635 |
| Expiry 5% | 923,207 | 69.010 | 50.853 |
| Expiry 5% | 923,538 | 63.060 | 46.606 |
| Expiry 5% | 927,379 | 69.010 | 46.499 |
| Append only | 923,200 | 65.448 | 58.323 |
| Append only | 923,207 | 65.010 | 59.573 |
| Append only | 923,538 | 60.698 | 55.573 |
| Append only | 927,379 | 39.698 | 39.698 |
| Both 5% | 923,200 | 61.510 | 45.326 |
| Both 5% | 923,207 | 56.388 | 49.948 |
| Both 5% | 923,538 | 50.231 | 37.082 |
| Both 5% | 927,379 | 35.537 | 33.760 |

Each entry is an **upper bound** on the longest continuous interval without a verified reply during the selected wait. A thread might have been busy even if it did not finish any request. Times are rounded for display. Under the timestamp model alone, a continuous 47 ms pause of the affected client worker cannot fit wholly inside the wait for 923,538 or 927,379. The bound for 927,379 is 46.499 ms with that model. It tightens to 33.760 ms if append order held. These bounds allow pauses that begin before the selected SET became due or end after it staged.

### Derivation

1. Set the earliest possible stage to the scheduled arrival. The latest possible stage cannot exceed the recorded maximum SET latency added to its due time. It must also precede verification of the **next GET** on that connection. Use that GET's scheduled time plus its own second's maximum GET latency, including across second boundaries.
2. Propagate lower bounds forward and upper bounds backward through the selected order. For timestamps, use the [signed difference calculation](ssd-staging.md#clock-assumptions). If stage B follows stage A by at least D and B is no later than H, A is no later than H − D. D can be negative. Apply the ordering again after the timestamp pass.
3. On each connection, the earliest send is bounded by the later of scheduled arrival and the previous reply's lower bound. A SET reply must also follow staging. Walk backwards to bound each reply using later replies, later SET stages and the measured latency ceilings. The SET's own staging time is never used as an upper bound on its own reply.
4. Count a reply if its lower bound is after the target's due time and its upper bound is strictly before the earliest possible target stage. Also allow a direct ordering proof when the reply must precede another SET known to stage by the target. For a full exchange, require the send lower bound to be after the target's due time too. Count each slot once.
5. For a proposed pause beginning at time x, every reply whose lower bound exceeds x must occur at or after the pause ends. The smallest upper bound among these replies limits the end of that pause. Move x backwards through the lower endpoints and test the start of the entire wait as well. Use the latest possible target stage to cover even the longest feasible wait. Inconsistent combinations of individual bounds can make the result loose.

## Check against independent recordings

The [replay](../ci/pcie_progress_replay.py) uses the [12 encrypted local runs](expiry-decisions.md) with full client timestamps and clock samples bracketing each timed SET. Runs 1–4 have delayed reads, 5–8 compare group verification, and 9–12 repeat with live queue recording. These reused fixtures have 7,820 records and share one VM. They are separate from the remote experiment.

For each run, choose the SET with the largest delay to the start of its clock sample among all 9,000 timed updates. Select the nearest two whole seconds around it, clipped to the run. Keep only the 300 wall timestamps in that window, the schedule and the recorded client latency maxima for the inference. Use the 5% model without physical ordering. Compare the resulting bounds and the identity of every counted request with the original timestamps.

| Run | SET slot | Stage delay ms | Prior reply ms | Ready to send ms | Send to stage ms | Complete exchanges, bound / seen | Worker gap ms, seen / bound |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 270,414 | 1,205.916 | 1,202.614 | 0.040 | 3.262 | 6,705 / 10,787 | 35.694 / 588.636 |
| 2 | 344,331 | 1,068.777 | 1,064.451 | 0.011 | 4.315 | 639 / 2,520 | 185.224 / 936.019 |
| 3 | 512,972 | 79.327 | 74.407 | 0.018 | 4.902 | 125 / 925 | 5.715 / 65.373 |
| 4 | 412,496 | 153.965 | 140.237 | 0.021 | 13.707 | 742 / 2,457 | 11.235 / 100.219 |
| 5 | 843,214 | 386.994 | 385.750 | 0.021 | 1.223 | 52 / 1,073 | 48.346 / 346.823 |
| 6 | 61,779 | 126.241 | 125.885 | 0.006 | 0.350 | 7 / 389 | 27.543 / 113.679 |
| 7 | 646,738 | 20.642 | 4.373 | 0.947 | 15.323 | 0 / 62 | 10.476 / 27.156 |
| 8 | 571,538 | 106.246 | 79.981 | 0.097 | 26.169 | 38 / 1,047 | 12.008 / 85.748 |
| 9 | 671,055 | 142.076 | 141.952 | 0.018 | 0.106 | 0 / 468 | 39.519 / 150.830 |
| 10 | 589,124 | 93.669 | 84.934 | 0.027 | 8.708 | 3 / 363 | 24.829 / 98.892 |
| 11 | 504,648 | 44.470 | 41.873 | 0.019 | 2.579 | 0 / 148 | 21.920 / 45.546 |
| 12 | 424,331 | 129.967 | 127.847 | 0.005 | 2.115 | 0 / 515 | 19.112 / 126.457 |

Prior reply is the time from the scheduled arrival until the client verified the preceding reply, floored at zero. Ready to send is the additional time until dispatch. Send to stage ends at the beginning of the clock sample. That sample was at most 250 ns wide for these targets. Count full exchanges through the beginning of the sample and measure the longest worker gap through its end. Both checks use only the selected two seconds of requests. The [saved results](results/docker-pcie-progress.jsonl) include bounds and recording hashes.

- The measured time brackets for all 3,600 selected markers and the send and reply times of 384,000 requests satisfied the corresponding constraints. Every one of the 8,311 certified complete exchanges was among the 20,754 observed. All worker and connection gap limits held.
- **Ten of twelve** selected SETs spent at least 90% of their delay to staging waiting for an earlier reply. In run 7, 15.323 of 20.642 ms elapsed after dispatch. The split varies, and these selected extremes cannot estimate the average request.
- In run 9 the evidence forced zero complete exchanges while 468 occurred. The bounds can miss substantial progress. The test checks their direction and does not prove that the original server clock obeyed the assumed rate.

## Reproduce

From the repository root, recompute the original tables, validate the saved replay summaries and run the [tests](../tests/pcie_progress_results.py). These include independent enumeration of the five connections, small exhaustive pause schedules, synthetic clock drift, timestamp ties, queueing on 20 lanes and altered records.

```sh
python3 -B ci/pcie_progress.py
python3 -B ci/pcie_progress_replay.py --results docs/results/docker-pcie-progress.jsonl
python3 -B tests/pcie_progress_results.py
```

With the archived image and client output, the first command below also checks the 512 MiB region against its original digest, regenerates the record projection and matches the client plan, all 60 windows and summary counters. The replay input root contains the original `run`, `groups` and `origins` directories with `client` and `expiry.bin` under each case. The large raw files are kept outside the repository.

```sh
python3 -B ci/pcie_progress.py --capture "$CAPTURE/first.raw" --client "$CAPTURE/client"
python3 -B ci/pcie_progress_replay.py --collect "$TRACE_ROOT" > /tmp/pcie-progress.jsonl
cmp /tmp/pcie-progress.jsonl docs/results/docker-pcie-progress.jsonl
```
