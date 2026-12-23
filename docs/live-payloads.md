# Preparing live values outside the client socket loop

[Moving the client off an owner's guest core](read-duty.md#through-repeated-log-turnover) reduced GET p99 at 16,000 operations/s. Even with separate cores the better placement failed 94 of 120 seconds after turnover. The client performs substantial work between socket checks. It generates the exact 8 KiB value of every SET and the expected 8 KiB reply of every GET, even a potential miss. One worker handles several sockets. Preparing a value for one can postpone checking another.

## What changes

The [timed client](../tools/latency.cpp) normally generates each value on the socket worker after verifying the previous reply. With `--prepare-values`, one additional thread creates the same RESP bulk values off the polling path. It walks the [live schedule](../tools/live_schedule.hpp) and uses the same seed, key permutation, version and byte generator. The schedule determines the expected bytes before the workload starts. Only the poller can decide whether an expired value may be absent, using the actual SET send and acknowledgment times. A refusal, unexpected miss, value mismatch or wrong order still fails the run.

Each socket has a [bounded queue](../tools/live_payloads.hpp) with 16 positions. At 20 sockets the queued payloads hold at most 2.5 MiB of value bytes, excluding framing, string capacity and in-flight buffers. A full queue leaves the producer free to work on other sockets. If none has room, it sleeps for 25 µs. An empty queue leaves the poller free to service other sockets. The slot number must match before ownership of the buffer transfers to the poller. The command still waits until its scheduled arrival. Each connection still permits only one outstanding request.

The stream counts requests that found an empty queue on their first check, and the subset with an empty check recorded at or after their scheduled arrival. A request can be dispatched late without such a check. The two counters cannot measure CPU cost or explain every dispatch delay. All queueing and verification remain in scheduled latency. The [stream checker](../tools/stream_check.py) requires one generated and consumed value per timed request and keeps execution settings outside the digest of the logical workload.

## Matched comparison

F prepares values on the pollers. G uses the producer. On Linux, both run with `--pin-workers` under the same three-CPU mask. Two pollers use the first two allowed CPUs in numeric order. The reporter uses the third CPU and shares it with the producer in G. Each thread checks its single-CPU affinity and current CPU on entry and exit. The harness selects three separate guest cores outside the target and the four owners. These checks cannot establish physical isolation on the hypervisor. The producer can fill queues before the first arrival. The test measures client-visible latency at fixed resources, including a potentially different distribution of work before and during the schedule.

The [continuous-read protocol](read-interval.md#workload) uses 20 mutual TLS connections, 8 KiB values, a 100 ms TTL on selected writes, two mixed 85/15 phases and a GET-only interval between them. Both policies use the native four-owner server, 76% cleanup trigger, page pacing, 100 ms idle drain and no read-duty pauses. Each run starts with a fresh copy of the same sealed image for that comparison. After final settlement the harness kills the server and target, reopens at 95%, checks every value and expiry and requires no recovery writes. These runs use file-backed SPDK NVMe/TCP on tmpfs. They cannot establish physical power-loss survival, wear or separate-host performance.

## Reproduce

Use the [Linux SPDK fixture](idle-drain.md#reproduce) with empty output directories. Run the first two commands from the build directory. The remaining commands recheck the streams and restart receipts.

```sh
python3 -B /src/ci/live_churn_trial.py /out/span --count 16000 --seconds 70 --read-seconds 10 --rate 16000 --compare-cleaning FGGFGFFG --reopen-pct 95 --settle-cleaning
python3 -B /src/ci/live_churn_trial.py /out/fast --count 1000000 --seconds 150 --read-seconds 30 --rate 16000 --compare-cleaning FGGF --reopen-pct 95 --settle-cleaning
python3 -B /src/ci/read_interval_report.py /out/span FGGFGFFG
python3 -B /src/ci/read_interval_report.py /out/fast FGGF
```

The [queue test](../tests/churn.cpp) checks empty, full and mismatched slots, producer failure, wraparound with an outstanding buffer and concurrent reuse. The encrypted [file tests](../tests/native_tls.py) exercise generation across the read-only interval and on 60 sockets after splitting lanes by key. Both verify the complete population after killing the server. The [report tests](../tests/interval_results.py) reject missing counters, incorrect CPU assignments and inconsistent totals.
