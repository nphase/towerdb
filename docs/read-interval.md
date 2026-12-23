# Continuous reads while writes pause and resume

This experiment asks how much scheduled GET latency changes while [automatic cleanup drains](reclaim-pacing.md#draining-after-writes-stop) and when SETs resume. The normal mixed workload remains unchanged unless `--read-seconds` is set.

## Workload

The [latency client](../tools/latency.cpp) uses 20 persistent mutual TLS connections throughout. The small fixture runs for 6, 4 and 6 seconds. The million-key fixture runs for 60, 30 and 60 seconds.

1. Each mixed second schedules 2,550 GETs and 450 durable SETs. Every value is 8 KiB. Some updates have a 100 ms TTL.
2. The middle interval schedules 3,000 GETs per second with zero mutations from the client. The arrival rate stays constant. There are 450 more GETs per second than during mixed traffic. Expiry and cleanup can still write to the target.
3. The second mixed interval continues the same key, version and TTL sequence as if the middle period had taken no mixed slots. Expiry uses elapsed wall time. One complete scan after killing the server and target checks the result of both mixed intervals.

In live format 4, `seconds` and the top-level command count include the read-only interval. The live version plan counts only mixed commands and separately records the rate and read-only duration. The [client](../tools/live_schedule.hpp) looks up each key's last version on its original connection. Read-only lookups draw from new schedule positions beyond the two mixed halves and see their own lane's history up to the pause. The [independent verifier](../tools/live_churn.py) uses the inverse permutation and a count of mixed rounds per lane. The [stream checker](../tools/stream_check.py) verifies the phase counts and latencies against every one-second window. A GET taking at least 250 µs is late. The scheduled clock includes waiting for earlier replies.

## Establishing when cleaning finished

The [observer](../ci/read_interval.py) shares the client guest's Linux monotonic clock. It samples INFO after 25 ms, 180 ms and every half-second of the read-only interval. These probes add management work in all arms. The first sample must follow completion of the first mixed period and precede 100 ms after the last SET reply. This is a client timing reference. The server's timer starts from observed logical growth, including expiry, on each owner.

Every owner must have published the expected first set of writes. Once the last possible TTL has elapsed, require unchanged counters for at least 250 ms with no pending cleaning or publication. GETs may remain in flight. The stable state must persist through the final observation. Before writes resume, confirm the expected live population, compare the owners' written pages with the four target counters and check space released. After the second mixed period use the [ordinary settlement procedure](settled-cleaning.md) and recheck target writes before restarting. Open with a 95% trigger and require zero recovery writes. A failed separation check cannot establish the cost of the second mixed period.

## Reproduce

Use the [Linux SPDK fixture](idle-drain.md#reproduce) and a fresh output path per command. The scripts use four temporary files, separate source reads, durable publication and zero TowerDB value cache. Every arm of one series starts from identical sealed images. At 75% compare A with D. At 76% compare H with E. A and H use ordinary automatic cleanup. D and E add page pacing and a 100 ms idle drain.

```sh
python3 -B /src/ci/live_churn_trial.py /out/pilot --count 16000 --seconds 16 --read-seconds 4 --rate 3000 --compare-cleaning HE --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/early --count 1000000 --seconds 150 --read-seconds 30 --rate 3000 --compare-cleaning ADDA --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/later --count 1000000 --seconds 150 --read-seconds 30 --rate 3000 --compare-cleaning HEEH --settle-cleaning --reopen-pct 95
python3 -B /src/ci/reclaim_reads_report.py /out/pilot HE --settled
python3 -B /src/ci/reclaim_reads_report.py /out/early ADDA --settled
python3 -B /src/ci/reclaim_reads_report.py /out/later HEEH --settled
```
