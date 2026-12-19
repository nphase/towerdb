# What the original SSD capture says about 47 ms GET p99

**At least four writes were already 47 ms late before the server staged their values.** One was at least 60.05 ms late. Five later-scheduled writes on five other connections reached staging ahead of that one, including a write on the same owner. Together they show progress on all four owners while the delayed request was due. These bounds allow 5% clock-rate variation and require the server wall clock to have run without steps.

This is evidence from the [original failed virtual SSD run](remote-ssd.md#what-caused-the-47-ms-tail) itself. The test recorded windows of client latency. The archived bytes also contain absolute expiration times. Subtracting the requested lifetime recovers a sparse record of when the server prepared individual writes. **Recovery still failed.** The scan neither repaired the captured log nor established which records would have survived a correct restart.

## What this rules out

- **One continuous freeze of the whole server lasting 47 ms** cannot fit between the first and last surviving staging timestamps in the final burst window. The largest observed separation is 40 ms. Allowing one millisecond for rounding and 5% rate variation gives an upper bound of 43.158 ms. This leaves room for shorter shared pauses, repeated stalls, or delayed progress on individual connections.
- **The four writes' own data writes and durability barriers** cannot explain their delay up to staging. Those steps followed the timestamp. Earlier writes, including their descriptor updates and flushes, can hold a queue. The original run did not record when these commands were dispatched, admitted or submitted to storage.
- **Ordering matters for the reads.** With only the expiry timestamps, at least 1,074 later GETs had to wait for earlier SETs to reach staging. They accumulated at least 18.97 seconds of the measured 149.55 seconds of waiting in the last two scheduled seconds of the burst. At least 23 of those reads waited past the original p99 bin floor before their own dispatch.
- **The first six bursts remain unresolved.** The earliest surviving timestamp belongs to an arrival after 49 seconds. The circular log had already turned over. The estimates below apply to arrivals in seconds 58 and 59, measured from 57.000 seconds inclusive to 59.000 exclusive.

**At 57.752 seconds, at least 157 scheduled GETs had already waited 250 µs behind earlier writes.** Those reads were spread across eight connections, five managed by one polling thread and three by the other. At 57.7516875 seconds, at least 16 GETs across both threads had already waited 40 ms. A backlog confined to one connection or to the sockets of a single client thread cannot explain this part of the burst. The evidence still allows a shared bottleneck that affected both threads.

The next useful measurement is the first delayed command on each lane in a repeat on separate hosts. Keep timings for the previous reply, admission, overwrite probe, owner queue, data, each barrier, descriptor and send. Include the client and host progress measurements. Compare the [two and 512 descriptor locations](descriptor-rotation.md) while keeping the data capacity and both barriers fixed. The [write-order experiment](write-order.md) shows that rapid address reuse can build a queue this large. These timestamps cannot identify the original initiating event.

The [address comparison with isolated SSD probes](write-onsets.md#test-against-the-original-database-run) also rules out all four owners reaching a 1 MiB boundary together within four pages at 57.752 s, conditional on the original positions and append order.

The [progress analysis](ssd-progress.md) counts complete exchanges inside each delayed SET's wait. It separates evidence from timestamp order alone, clock-rate assumptions and physical placement.

## The 60 ms example

Slot 927,379 was due 57.9611875 seconds into the run. Slot 929,283 was due **119 ms later**. The second record's expiry was only 55 ms later on the server clock. Even allowing for rounding and a clock running 5% slow, at most 56 / 0.95 = 58.948 ms of client time could have separated the two staging events. Neither request could be staged before it was due. The first therefore reached staging at least 119 − 56 / 0.95 = 60.0526 ms after its scheduled arrival.

The timing model uses only clock differences. Without any clock-rate assumption, a later arrival on that same owner, slot 928,014, was due 39.6875 ms after slot 927,379 and had an expiry 13 ms earlier. This alone demonstrates overtaking if the wall clock did not go backwards. Because the [owner preserves the order of writes](#what-the-owner-queue-adds), slot 927,379 must have been at least **39.6875 ms late at entry to the owner**. This bound uses no assumption about the physical order of the surviving records.

## Bounds for the final burst

The first table reports **minimums**, rounded for display. The first four rows use only the schedule and expiration timestamps. The last four also assume the retained records are in their original append order on each owner. Treat this second model as conditional. Order only uses no rate conversion.

The second table lists all four timestamped writes meeting the bin floor with a 5% allowance. The reference supplies the strongest bound. Differences are server staging time minus reference staging time. The next table groups six timestamped writes at a time by their scheduled arrival, in 40 ms groups. Two concentrations of delay are visible. A small lower bound does not establish that the queue cleared. The final tables cover overtaking and the maximum continuous gap. Slots, lanes and owners start at zero.

| Evidence | Rate allowance | Longest lower bound ms | SETs ≥47.186 ms | Blocked GETs | GETs blocked ≥47.186 ms | Wait s | Share of wait |
|---|---:|---:|---:|---:|---:|---:|---:|
| Expiry only | Order only | 39.688 | 0 | 201 | 0 | 2.268 | 1.5% |
| Expiry only | 5% | 60.053 | 4 | 1,074 | 23 | 18.974 | 12.7% |
| Expiry only | 1% | 62.530 | 7 | 1,173 | 34 | 21.922 | 14.7% |
| Expiry only | 0% | 63.562 | 7 | 1,206 | 37 | 23.072 | 15.4% |
| With append order | Order only | 48.438 | 4 | 3,268 | 2 | 45.229 | 30.2% |
| With append order | 5% | 62.220 | 22 | 4,112 | 58 | 79.199 | 53.0% |
| With append order | 1% | 64.517 | 38 | 4,240 | 109 | 87.682 | 58.6% |
| With append order | 0% | 65.312 | 41 | 4,278 | 132 | 91.014 | 60.9% |

| SET slot | Due s | Lane | Owner | Reference slot | Stage difference ms | Minimum delay ms | Later slots staged first | Owners progressing |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 923,200 | 57.7000000 | 0 | 2 | 925,448 | -83 | 52.079 | 1 | 1 |
| 923,207 | 57.7004375 | 7 | 1 | 925,448 | -76 | 59.010 | 2 | 2 |
| 923,538 | 57.7211250 | 18 | 2 | 925,448 | -63 | 52.007 | 0 | 0 |
| 927,379 | 57.9611875 | 19 | 1 | 929,283 | -55 | 60.053 | 5 | 4 |

| Due from s | Latest scheduled slot in group | Timestamped SETs | Minimum delays ≥20 ms | Largest minimum ms |
|---:|---:|---:|---:|---:|
| 57.640 | 922,579 | 6 | 0 | 5.464 |
| 57.680 | 923,214 | 6 | 6 | 59.010 |
| 57.720 | 923,855 | 6 | 6 | 52.007 |
| 57.760 | 924,496 | 6 | 6 | 39.750 |
| 57.800 | 925,138 | 6 | 0 | 17.957 |
| 57.840 | 925,779 | 6 | 0 | 0.702 |
| 57.880 | 926,414 | 6 | 5 | 46.167 |
| 57.920 | 927,055 | 6 | 5 | 44.273 |
| 57.960 | 927,696 | 6 | 5 | 60.053 |
| 58.000 | 928,338 | 6 | 3 | 35.905 |
| 58.040 | 928,979 | 6 | 2 | 30.589 |
| 58.080 | 929,614 | 6 | 0 | 8.911 |
| 58.120 | 930,255 | 6 | 0 | 0.000 |

| Later slot staged before 927,379 | Due s | Lane | Owner | Server clock lead ms |
|---:|---:|---:|---:|---:|
| 927,683 | 57.9801875 | 3 | 3 | 33 |
| 927,690 | 57.9806250 | 10 | 0 | 13 |
| 928,000 | 58.0000000 | 0 | 2 | 10 |
| 928,007 | 58.0004375 | 7 | 3 | 6 |
| 928,014 | 58.0008750 | 14 | 1 | 13 |

| Rate allowance | Largest recorded gap ms | Upper bound on continuous gap ms |
|---:|---:|---:|
| 5% | 40 | 43.158 |
| 1% | 40 | 41.415 |
| 0% | 40 | 41.000 |

| Evidence | Wait threshold ms | Simultaneous GETs | Client time s | Worker 0 lanes | Worker 1 lanes | Longest overlap on all 20 lanes ms |
|---|---:|---:|---:|---:|---:|---:|
| Expiry only | 0.250000 | 157 | 57.752000000 | 5 | 3 | 0.000 |
| Expiry only | 20.000000 | 67 | 57.751937500 | 3 | 2 | 0.000 |
| Expiry only | 40.000000 | 16 | 57.751687500 | 1 | 1 | 0.000 |
| Expiry only | 47.185920 | 9 | 58.020873420 | 0 | 1 | 0.000 |
| With append order | 0.250000 | 498 | 57.752062500 | 10 | 10 | 16.792 |
| With append order | 20.000000 | 238 | 57.752000000 | 10 | 8 | 0.000 |
| With append order | 40.000000 | 46 | 57.752000000 | 5 | 3 | 0.000 |
| With append order | 47.185920 | 14 | 57.753873420 | 1 | 2 | 0.000 |

| Owner | Last SET slot before wrap | First SET slot after wrap | Earliest possible wrap s | Latest possible wrap s |
|---:|---:|---:|---:|---:|
| 3 | 921,042 | 921,124 | 57.565125000 | 57.639260483 |

Conditional interval without an append wrap on any owner, from 57.639260483 to 58.997312500 seconds.

The table of simultaneous GETs counts scheduled reads on the client before dispatch. It uses the 5% rate allowance. Each row gives the highest simultaneous count established by that model and the first instant the count was reached. Precision reflects the deterministic arrival schedule. The last column gives a lower bound on continuous time with at least one such GET on every connection. A zero means the evidence cannot establish simultaneous waiting on all connections.

## Before the write reached its owner

**Two writes were already more than 50 ms late before the client could send them.** This uses the expiry markers and the 5% clock allowance. It does not depend on original record placement. The [client polling loop](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/latency.cpp#L740-L776) must finish each reply before sending another command on that connection. The earlier SET has to reach staging before it can reply. Both connections shared the thread that polled odd-numbered connections. The two delays occurred at different times.

| Connection | Earlier SET | Minimum staging delay, ms | Next SET | Time between due dates, ms | Minimum delay before send, ms | Following GETs already delayed by at least 47.185920 ms |
|---:|---:|---:|---:|---:|---:|---|
| 7 | 923,207 | 59.009868 | 923,347 | 8.75 | 50.259868 | 923,367 and 923,387 |
| 19 | 927,379 | 60.052631 | 927,519 | 8.75 | 51.302631 | 927,539, 927,559 and 927,579 |

For example, the deadline of SET 927,379 puts staging at or after 58.021240131 s on the client timeline. The next SET on that connection was due at 57.969937500 s. Even if its six intervening GETs took no time, it could not be sent until **51.302631 ms** after its due time. The three GETs following it were due another 1.25, 2.50 and 3.75 ms later. All three had crossed the p99 bin floor while that SET was still waiting to leave the client. Speeding up storage for that SET alone would be too late to prevent these misses.

### What the owner queue adds

Owner entry means the call to the storage owner's reactor, [locally](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/src/server.cpp#L1329-L1344) or [after taking a forwarded request from its inbox](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/src/server.cpp#L782-L796). The [original reactor](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/src/reactor.hpp#L1041-L1099) let reads pass queued writes. SETs entered the [queue](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/src/reactor.hpp#L1135-L1190) and [joined groups](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/src/reactor.hpp#L220-L259) in order. This run had no refusals. If a later-scheduled SET staged first on the same owner, it must have reached that reactor first.

Use only strictly different expiry markers to establish this order in the first two rows. With append order, use all records in the two-second window, including plain SETs. For every SET, carry forward the latest lower bound for staging an earlier SET on its connection. That bounds client dispatch. On each owner, carry forward the latest lower bound on **entry** of all earlier SETs. A command may already be queued while a previous command waits to stage, so carrying forward that previous staging time on the same owner would overstate delay.

Each row for client dispatch or owner entry counts each GET at most once. It measures waiting for an earlier SET to reach the given step. These waits overlap across rows and with the staging table above. Shares use 149.547 cumulative seconds of measured waiting for earlier replies. The three examples of overtaking use only scheduled arrivals and the conditional append order. The clock on the storage host plays no part in those three comparisons.

| Evidence | Earlier SET milestone | Longest lower bound ms | SETs ≥47.186 ms | Blocked GETs | GETs blocked ≥47.186 ms | Wait s | Share of wait |
|---|---|---:|---:|---:|---:|---:|---:|
| Expiry only, 5% | Client dispatch | 51.3026 | 2 | 762 | 5 | 11.422 | 7.6% |
| Expiry only, 5% | Owner entry | 51.3026 | 2 | 780 | 5 | 11.814 | 7.9% |
| Append order, no timestamps | Client dispatch | 39.6875 | 0 | 2,088 | 0 | 22.594 | 15.1% |
| Append order, no timestamps | Owner entry | 48.4375 | 3 | 3,244 | 2 | 44.519 | 29.8% |
| Append order, 5% | Client dispatch | 53.4704 | 4 | 3,245 | 11 | 48.700 | 32.6% |
| Append order, 5% | Owner entry | 53.4704 | 8 | 3,839 | 16 | 65.176 | 43.6% |

| SET slot | Connection | Owner | Scheduled later but staged first | Other connection | Minimum delay before owner entry, ms | Next GET | Minimum wait, ms |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 927,779 | 19 | 0 | 928,534 | 14 | 47.1875 | 927,799 | 45.9375 |
| 927,239 | 19 | 1 | 928,014 | 14 | 48.4375 | 927,259 | 47.1875 |
| 927,639 | 19 | 2 | 928,414 | 14 | 48.4375 | 927,659 | 47.1875 |

Connection 14 overtook connection 19 on three different owners. The connections used different client polling threads. For two of them, the very next GET had already waited **47.1875 ms** before the preceding SET could enter the owner. This exceeds the histogram floor by just 1.58 µs. It does not identify a request's exact rank in that bin.

With the clock allowance and original append order, over 43.5% of the measured GET waiting time in those two seconds accumulated before a preceding SET entered its owner. This includes earlier replies, the client, the network, socket handling and time in the forwarding inbox. It cannot separate them. Any earlier request in that chain may itself have waited on storage. A repeat should record the first delayed request on each connection and separate client send, socket reception and the owner's dequeue.

## How the evidence was recovered

The [archived summary](results/gce-pcie-failure.json) identifies the first 512 MiB region by its SHA-256 digest. The [read-only analyzer](../ci/pcie_staging.py) first verifies that digest and the newest descriptor for each 128 MiB owner slice. It scans for the record header independently of the failed startup walk. The [saved projection](results/gce-pcie-staging.json) contains the region digest, the four log heads and occupied lengths, and rows of slot number, byte offset, absolute expiration in milliseconds and stored CRC32C. It includes all expiring records found and all scheduled SETs from the chosen two seconds.

The [original client](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/latency.cpp#L580-L619) wrote the slot plus one into the value. Expiring writes used `SET PX 100`. The [reactor](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/src/reactor.hpp#L1345-L1353) sampled wall time when staging the write, after any overwrite probe. The [record format](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/src/engine.cpp#L22-L45) stores the deadline in whole milliseconds under the record checksum. A [cleaner copy](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/src/engine.cpp#L941-L960) preserves that deadline.

The scan verified 1,394 of the 9,000 issued expiry markers. It found all 4,800 SETs scheduled in the selected window exactly once, including all 300 markers. It checked the deterministic key and full versioned value, owner assignment, expiry schedule, checksum and nonoverlapping positions. The window records are inside the final descriptor arcs, with 1,142, 1,239, 1,237 and 1,182 records on owners 0 through 3. Checksums and coverage validate the observations used here. They cannot establish survival of every acknowledged operation.

### Clock assumptions

For a pair of recorded staging times, subtract one millisecond from the signed difference to allow for truncation at both ends. If this lower endpoint is positive, divide by one plus the rate allowance. If it is negative, divide by one minus the allowance. Round down to integer nanoseconds. Add this signed duration to the reference command's due time to get a lower bound for the other command. Use the strongest such bound or the command's own due time, whichever is later.

The allowance is a sensitivity test. There is no independent record of wall-clock adjustments during the incident. All timed rows require a continuous clock within the stated range. The order-only rows require that increasing server timestamps imply increasing real times. The schedule uses an independent client monotonic clock.

### Which GETs had to wait?

Each of 20 connections issues at most one command before verifying the reply. A GET due before a preceding SET could have reached staging had to wait at least until then. For each GET take the largest such wait across all earlier commands on that connection. Adding these waits across GETs counts each read once. The result must fit the measured blocked time and maximum latency in each client window.

For the conditional append-order model, sort the selected records by distance from the head around each owner's circular log. Add the ordering of writes on each connection. Check that these constraints have no cycles and that no timestamp must precede a strictly earlier timestamp. Propagate due times along this ordering, apply the timestamp bounds, then propagate again. The model passes both consistency checks. Cleaning may have relocated a record, and the original region had misplaced descriptors. **The 53% estimate depends on this extra assumption.** The expiry-only estimate does not.

### How many connections were behind at the same instant?

For a given wait threshold, a read starts counting at its scheduled time plus that threshold. Stop counting it at the earliest possible staging time for the last blocking write, excluding that endpoint. Apply starts and stops together at each instant. The [original polling loop](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/latency.cpp#L730-L756) assigned even and odd connections to separate threads. Count distinct connections with at least one waiting read on each thread. A count of waiting GETs does not imply that the database had received those GETs or that either polling thread stopped running.

If physical order preserved the original append sequence, all 20 connections had a GET past the deadline for at least 16.792 ms continuously. Under this assumption at least 498 GETs were already late and waiting together at 57.7520625 seconds. The timing-only count of 157 needs no assumption about relocation.

### Did the log wrap when the queue grew?

**The observed wrap preceded the four delayed SETs by at least 60 ms**, if the selected records remained at their original append positions within the retained arc. Only owner 3's sequence crosses from the high addresses to the low addresses. The first SET after that crossing, slot 921,124, was followed on the same connection by GET 921,144, due at 57.5715 seconds. The client verified every GET due in that second within 67.760483 ms. The SET and hence the crossing must already have happened by 57.639260483 seconds. The first of the four SETs at least 47 ms late was due at 57.700 seconds.

For each owner, take the increasing address sequence after the last crossing, or the whole sequence if there was none. The earliest upper bound from any following GET puts a ceiling on the start of that sequence. The last scheduled arrival puts a floor on its end. Intersect the four intervals. This uses client times alone. It depends on original record placement and no intervening lap, a stronger assumption than relative order. It excludes a simultaneous append wrap as a direct explanation for the four delays under that model. It leaves open a queue already in progress, cleanup at the head, repeated writes to the descriptor slots and stalls outside storage.

## Reproduction

Run `python3 -B ci/pcie_staging.py --results docs/results/gce-pcie-staging.json` to validate the saved records and print these tables. Run `python3 -B tests/pcie_staging.py` for the ordering, simulated clocks, overlap and corruption tests. With the original archived file, `python3 -B ci/pcie_staging.py --capture first.raw` regenerates the projection. The raw region is not in the repository. No device attachment or database restart is involved.
