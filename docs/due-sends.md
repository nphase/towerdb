# Sending ready commands before retries

TowerDB's [load generator](../tools/latency.cpp) can test whether sending ready requests earlier helps scheduled GET latency. The default is still round robin. In [earlier measurements](client-cpu.md#seconds-6-through-11), workers spent at least 250 µs on other connections while 993 prepared GETs waited to send.

## What changes

Both policies use 20 persistent TLS connections, one outstanding request per connection and two pinned workers. G prepares the values on a third CPU shared with the reporter. T uses the same producer and [plans the socket order](../tools/due_sends.hpp) once at the start of each worker sweep. T moves at most two already due and prepared commands ahead of the first pending exchange. Earlier sockets stay in place. All retries stay in their original relative order, including partial writes. Every active socket still gets a visit in every full sweep. The bound is on visits. It puts no wall time limit on a TLS call or a host pause.

The original arrival times, key choices, wire protocol, storage settings and durability remain unchanged. A request that becomes due during a sweep can still go out on its ordinary visit. The additional scan and clock read cost time even when no socket changes position. The client records actual promotions for each worker. A sweep moving two requests counts once in both `turns` and `doubles`. The [verifier](../tools/stream_check.py) reconciles their sum against the promoted GETs and SETs and checks each worker's offered mix. The totals cover the whole run and cannot identify individual promoted commands.

## Interrupted comparison

[The first attempt](results/reclaim-reads/due-timeout) ran on a shared Linux guest with a local RAM-backed SPDK NVMe/TCP target, four native storage owners and 16,000 records. Each 16-second run offered 3,000 operations/s, with two six-second 85/15 periods around four seconds of continuous reads. Each value was 8 KiB. Keys were eight bytes. We restored the same starting files between trials. Host load varied sharply. Use the two completed controls to check operation counts and recovery. They do not establish a speedup.

| Trial | Traced | GETs moved | SETs moved | GET p99 ms | Dispatch ms | Round trip ms | SET p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | no | — | — | 515.375 | 508.559 | 15.417 | 217.580 | 14,917 | 16 |
| 2-T | no | 2,248 | 325 | 170.656 | 165.413 | 7.766 | 197.132 | 12,341 | 16 |

Both completed runs accepted all 5,400 durable SETs and checked all 16,000 IDs after restart. GET p99 starts at scheduled arrival. Dispatch and round trip are separate p99s and need not add up. Every second missed the 250 µs GET target.

**The third trial failed.** The client [timed out](results/reclaim-reads/due-timeout/3-T/timeout.txt) on SET 5,837 for key 99,999,998,436. Dispatch was already 4.793 seconds late. After sending the request, the client reported another 5.000 seconds without progress. The [sealed prefix](results/reclaim-reads/due-timeout/3-T/stream.txt) contains 6,177 complete replies, including 921 acknowledged SETs. Nineteen commands had no verified reply. The timeout occurred before the selected capture window, so the cause of the stall is unknown.

After server and target exit, the [cold scan](results/reclaim-reads/due-timeout/3-T/interrupted.json) checked all 16,000 IDs. It found 15,941 live values and 59 expected absences. **All 11 unresolved SETs, including the timed-out one, had the attempted value.** Their outcomes remain separate from the acknowledged count. The four namespaces recorded no recovery writes. This exercises process restart on the same software target. Physical power loss remains untested.

## Reproduction

Use a fresh output directory in the isolated [live fixture](live-pair.md). For a single client, add `--prepare-values --due-sends` to a two-worker [live run](../tools/live_churn.py) with 20 ordinary sockets. For a matched comparison, use the commands below. Trials 3, 4, 7 and 8 record seconds 6 through 11 on both sides of the connection and on the software target. The other four omit request tracing.

```sh
TMPDIR=/dev/shm python3 -B /src/ci/live_hosts.py loopback /out/due \
  --order GTTGTGGT --even-pairs --window 6 11 --capture-cpu --capture-target
python3 -B /src/ci/due_sends_report.py /out/due GTTGTGGT
```

From the repository root, verify the completed pair and the separate recovery evidence.

```sh
python3 -B ci/due_sends_report.py docs/results/reclaim-reads/due-timeout GT
python3 -B tests/due_sends_test.py
python3 -B tests/interrupted_recovery.py
```
