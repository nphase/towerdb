# Client scheduling under sustained load

**Two polling workers met the scheduled GET P99 target in all eight six-second runs in the untraced driver comparison at 32,000 requests/s. All four initial one-minute runs and [four more with CPU sampling](#guest-cpu-observations) missed it.** Each initial one-minute run had one or two seconds of severe delays even though all operations completed and each run's send-to-reply P99 stayed under 181 µs. A client timing only the round trip would have reported four passes in that first series.

## Conditions

The [dense fixture](write-delays.md#workload) uses 4,608 keys of 256 bytes with 8 KiB values on a freshly created 64 MiB RAM-backed SPDK NVMe/TCP namespace. Live physical occupancy starts at 84.4%. One target on CPU 1, four native owners on CPUs 2, 4, 6 and 8 and 16 authenticated client connections on CPUs 10 and 11 share one isolated Linux ARM64 VM. The server uses durable ACKs, paced groups of up to eight, queued GET progress during publication, adaptive wakeups, no cache and asynchronous reclamation with a 94% trigger. Server settings stay fixed. These tests use TCP loopback.

Each connection has its own reproducible 85/15 GET/SET stream and at most one outstanding operation. Uniform covers all keys. Hot sends 90% of operations to 128 keys. Every reply is checked against the expected bytes. Writes during measurement repeat each key's value. Afterwards the [runner](../ci/wide_trial.py) changes one value per owner, kills the server and verifies all 4,608 values on restart, including the four markers. The RAM target stays powered. [Version-changing tests](queue-recovery.md) cover additional ordering and recovery cases.

* **Threads** uses one thread per connection. It prepares the next request, sleeps until 60 µs before arrival, then spins to the deadline and does blocking I/O.
* **Poll** uses `--poll-workers 2` in the [latency client](../tools/latency.cpp). Each worker rotates through eight connections, sends due requests and advances partial writes or reads without waiting on any one socket. A delayed response still holds up its own connection. No operation is dropped, retried or moved to another connection. Polling is opt-in. The original measurements used plain TCP with AUTH. The client now also supports [mutual TLS](wire.md) and continues to reject injected pauses and a custom spin margin.

Time starts at the original scheduled arrival, including time lost waiting for a previous reply. Dispatch ends immediately before attempting the send. RTT runs from there through reply verification. Percentiles do not add. In window counts successful operations finished by the schedule deadline. Good ops/s includes drain. Client and server CPU and engine write amplification (WA) include preload. Each pass requires GET P99 strictly below 250 µs with every operation accepted.

## Untraced comparison

In the [first series](results/docker-drivers.jsonl) and [repeat](results/docker-drivers-repeat.jsonl), each six-second run schedules 163,122 GETs and 28,878 SETs. The second pass reverses the order within each mix. Polling lowered dispatch P99 in all eight pairs and scheduled GET P99 in seven. The sleeping client passed three times. No writes were refused.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-threads-1 | 227.3 | 1,153.0 | 536.6 | 100.9 | 166.9 | 0 | 191,996 | 32,000 |
| uniform-poll-1 | 118.3 | 341.0 | 434.7 | 4.3 | 106.5 | 0 | 191,999 | 32,000 |
| uniform-poll-2 | 126.5 | 2,727.9 | 435.7 | 7.0 | 105.0 | 0 | 192,000 | 32,000 |
| uniform-threads-2 | 268.8 | 1,691.6 | 575.5 | 106.6 | 190.0 | 0 | 191,996 | 32,000 |
| hot-threads-1 | 142,082.0 | 158,072.8 | 143,130.6 | 141,819.9 | 638.0 | 0 | 191,996 | 31,999 |
| hot-poll-1 | 193.3 | 4,481.0 | 549.9 | 11.5 | 135.7 | 0 | 191,999 | 32,000 |
| hot-poll-2 | 229.4 | 3,059.7 | 666.6 | 19.5 | 172.0 | 0 | 191,999 | 32,000 |
| hot-threads-2 | 239.9 | 4,259.8 | 554.0 | 101.8 | 172.0 | 0 | 191,998 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA | Joined SETs | Groups limited |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-threads-1 | 23.87 | 5.06 | 620 | 146,503 | 12,052 | 38,765 | 7.97× | 1,308 | 0 |
| uniform-poll-1 | 23.88 | 12.06 | 189 | 146,664 | 11,679 | 38,722 | 7.96× | 1,074 | 0 |
| uniform-poll-2 | 23.86 | 12.05 | 407 | 146,881 | 11,747 | 38,725 | 7.96× | 1,048 | 0 |
| uniform-threads-2 | 23.92 | 5.01 | 915 | 146,792 | 12,050 | 38,754 | 7.96× | 1,362 | 0 |
| hot-threads-1 | 24.30 | 4.93 | 23,041 | 146,648 | 8,391 | 55,001 | 11.00× | 2,376 | 547 |
| hot-poll-1 | 23.76 | 12.06 | 909 | 150,113 | 12,922 | 55,983 | 11.20× | 1,480 | 24 |
| hot-poll-2 | 24.59 | 12.08 | 938 | 146,394 | 6,219 | 55,933 | 11.19× | 1,541 | 24 |
| hot-threads-2 | 24.55 | 5.04 | 881 | 146,625 | 6,399 | 55,974 | 11.19× | 1,601 | 27 |

### Repeat

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-threads-1 | 458.8 | 3,690.5 | 957.4 | 197.1 | 243.2 | 0 | 191,998 | 32,000 |
| uniform-poll-1 | 143.9 | 3,416.1 | 448.5 | 7.8 | 112.5 | 0 | 191,999 | 32,000 |
| uniform-poll-2 | 166.7 | 11,681.8 | 479.2 | 13.4 | 123.8 | 0 | 192,000 | 32,000 |
| uniform-threads-2 | 314.9 | 2,048.0 | 623.6 | 113.5 | 213.0 | 0 | 191,997 | 32,000 |
| hot-threads-1 | 52,494.3 | 64,880.6 | 53,805.1 | 52,232.2 | 272.4 | 0 | 191,996 | 32,000 |
| hot-poll-1 | 249.9 | 7,077.9 | 632.8 | 27.8 | 162.6 | 0 | 191,999 | 32,000 |
| hot-poll-2 | 232.2 | 4,001.8 | 605.2 | 19.6 | 177.4 | 0 | 191,998 | 32,000 |
| hot-threads-2 | 226.6 | 584.7 | 536.6 | 99.3 | 170.8 | 0 | 191,997 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA | Joined SETs | Groups limited |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-threads-1 | 23.95 | 5.02 | 1,929 | 146,705 | 12,081 | 38,728 | 7.96× | 1,537 | 0 |
| uniform-poll-1 | 24.56 | 12.06 | 519 | 147,312 | 6,613 | 38,760 | 7.97× | 1,050 | 0 |
| uniform-poll-2 | 23.95 | 12.07 | 834 | 147,398 | 11,370 | 38,736 | 7.96× | 1,122 | 0 |
| uniform-threads-2 | 24.07 | 5.10 | 1,155 | 148,165 | 10,582 | 38,744 | 7.96× | 1,317 | 0 |
| hot-threads-1 | 24.27 | 5.08 | 7,215 | 148,460 | 8,710 | 55,696 | 11.14× | 1,834 | 154 |
| hot-poll-1 | 23.75 | 12.07 | 1,304 | 147,209 | 13,249 | 55,914 | 11.18× | 1,587 | 28 |
| hot-poll-2 | 23.78 | 12.05 | 977 | 150,113 | 12,774 | 55,962 | 11.19× | 1,541 | 18 |
| hot-threads-2 | 24.58 | 5.06 | 502 | 146,523 | 6,343 | 55,945 | 11.19× | 1,614 | 12 |

Polling took 12.05–12.08 client CPU seconds per run versus 4.93–5.10 for the sleeping threads. Polling GET P99 was 118.3–166.7 µs uniform and 193.3–249.9 µs hot. Even so, one polling run reached 11.7 ms at P99.9. Changing client scheduling can also change the arrival pattern at the server. Keep both drivers available for comparisons.

## Client timing

The [dispatch series](results/docker-dispatch.jsonl) adds `--trace-dispatch` on the client only. For each operation it retains scheduled arrival, end of preparation, return from the sleep call or polling visit, start of send and end of verification. The [analyzer](../ci/dispatch_report.py) checks each lane's sequence, absolute schedule, clock order, per-operation counts, sums and histogram percentiles before saving aggregates. Traces are capped at 262,144 operations. Treat the instrumented measurements separately.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-threads-1 | 239.6 | 1,012.7 | 570.4 | 101.9 | 183.3 | 0 | 191,999 | 32,000 |
| uniform-poll-1 | 124.0 | 333.3 | 449.5 | 5.4 | 112.3 | 0 | 191,999 | 32,000 |
| uniform-poll-2 | 132.1 | 342.5 | 428.5 | 6.6 | 119.4 | 0 | 191,999 | 32,000 |
| uniform-threads-2 | 78,250.0 | 123,076.6 | 72,351.7 | 77,725.7 | 370.7 | 0 | 190,027 | 31,351 |
| hot-threads-1 | 369.2 | 3,969.0 | 726.0 | 152.8 | 221.7 | 0 | 191,999 | 32,000 |
| hot-poll-1 | 182.0 | 3,883.0 | 511.5 | 11.1 | 140.0 | 0 | 191,999 | 32,000 |
| hot-poll-2 | 250.4 | 5,242.9 | 675.8 | 33.5 | 163.6 | 0 | 191,998 | 32,000 |
| hot-threads-2 | 258.6 | 1,697.8 | 567.3 | 102.9 | 187.4 | 0 | 191,999 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA | Joined SETs | Groups limited |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-threads-1 | 23.91 | 5.19 | 718 | 146,598 | 11,995 | 38,753 | 7.96× | 1,440 | 0 |
| uniform-poll-1 | 23.89 | 12.17 | 230 | 146,743 | 11,699 | 38,770 | 7.97× | 1,081 | 0 |
| uniform-poll-2 | 23.95 | 12.17 | 164 | 147,486 | 11,382 | 38,725 | 7.96× | 1,104 | 0 |
| uniform-threads-2 | 24.96 | 5.27 | 4,977 | 147,221 | 7,344 | 38,655 | 7.94× | 1,542 | 37 |
| hot-threads-1 | 24.06 | 5.20 | 1,611 | 146,347 | 10,337 | 55,935 | 11.18× | 1,730 | 22 |
| hot-poll-1 | 24.05 | 12.16 | 737 | 146,634 | 10,324 | 55,936 | 11.19× | 1,477 | 18 |
| hot-poll-2 | 24.05 | 12.16 | 1,274 | 146,258 | 9,914 | 55,911 | 11.18× | 1,578 | 21 |
| hot-threads-2 | 24.68 | 5.13 | 790 | 147,788 | 6,042 | 55,948 | 11.19× | 1,602 | 19 |

| Case | Late GETs | Blocked | After SET | Timer eligible | Previous reply | Preparation | Sleep | Revisit | Spin to send | RTT |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-threads-1 | 1,510 | 416 | 173 | 1,064 | 37.5% | 0.5% | 14.8% | 0.0% | 0.3% | 47.0% |
| uniform-poll-1 | 352 | 105 | 46 | 0 | 55.7% | 0.1% | 0.0% | 13.0% | 0.0% | 31.2% |
| uniform-poll-2 | 381 | 69 | 26 | 0 | 28.9% | 0.1% | 0.0% | 13.4% | 0.0% | 57.6% |
| uniform-threads-2 | 6,036 | 4,721 | 863 | 1,269 | 98.3% | 0.0% | 0.1% | 0.0% | 0.0% | 1.6% |
| hot-threads-1 | 3,034 | 1,171 | 306 | 1,815 | 64.6% | 0.1% | 8.3% | 0.0% | 0.1% | 26.8% |
| hot-poll-1 | 972 | 573 | 138 | 0 | 83.0% | 0.0% | 0.0% | 5.1% | 0.0% | 11.8% |
| hot-poll-2 | 1,633 | 992 | 260 | 0 | 81.2% | 0.1% | 0.0% | 5.0% | 0.0% | 13.8% |
| hot-threads-2 | 1,795 | 486 | 162 | 1,293 | 55.6% | 0.2% | 9.2% | 0.0% | 0.3% | 34.7% |

The last table counts GETs taking at least 250 µs. Blocked means the previous reply on that connection finished after this GET's scheduled arrival. After SET is the subset blocked by a SET. Timer eligible counts requests prepared before the sleep deadline. The percentages split total elapsed time across late GETs, clipping each interval at scheduled arrival.

* Previous reply includes the outstanding request through verification. Preparation includes accounting after that reply and construction of this request.
* Sleep covers the time until a timer-eligible thread returned from the sleep call. Revisit covers a polling worker returning to a prepared lane, or return from a sleep call whose deadline had already passed. These timestamps cannot distinguish descheduling from other work.
* Spin to send covers the rest of dispatch. RTT includes socket I/O, server processing and reply verification.

In the two hot polling runs, waiting for the preceding reply accounted for 83.0% and 81.2% of cumulative late GET time. Most of these blocked GETs followed another GET. A single stall can delay many scheduled arrivals, so the shares quantify accumulated delay without identifying what caused the first stall.

## One-minute runs

The [longer runs](results/docker-steady.jsonl) use the polling driver at 32,000/s, with 1,631,752 GETs and 288,248 SETs each. The `--windows` option records timestamps in memory and computes summaries after the workers finish. It supports up to 4,194,304 requests and 3,600 seconds. The client assigns latency to the scheduled second even if the request finishes later. Backlog counts all requests due but unfinished at the end of each second, including any previous backlog. The peak is the highest of these boundary samples. A stall can resolve between samples.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-poll-1 | 45,482.0 | 213,385.2 | 47,251.5 | 45,285.4 | 144.4 | 0 | 1,919,999 | 32,000 |
| hot-poll-1 | 77,201.4 | 234,356.7 | 76,546.0 | 76,939.3 | 162.6 | 0 | 1,919,999 | 32,000 |
| hot-poll-2 | 18,087.9 | 154,665.0 | 17,137.7 | 17,727.5 | 180.2 | 0 | 1,919,999 | 32,000 |
| uniform-poll-2 | 848.9 | 77,463.6 | 2,412.5 | 586.8 | 161.0 | 0 | 1,919,999 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA | Joined SETs | Groups limited |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-poll-1 | 228.34 | 120.11 | 23,317 | 1,435,914 | 99,099 | 390,467 | 8.87× | 11,826 | 465 |
| hot-poll-1 | 232.30 | 120.10 | 27,425 | 1,456,023 | 71,452 | 566,927 | 12.66× | 14,960 | 521 |
| hot-poll-2 | 224.93 | 120.11 | 25,956 | 1,428,577 | 126,670 | 565,573 | 12.63× | 16,583 | 446 |
| uniform-poll-2 | 228.38 | 120.12 | 19,681 | 1,434,928 | 98,471 | 390,237 | 8.87× | 11,903 | 378 |

| Case | Passing seconds | Late GETs | Lowest P99 µs | Worst P99 µs | Worst second | Peak backlog | End backlog | Drain µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-poll-1 | 52/60 | 26,187 | 100.0 | 234,094.6 | 22 | 141 | 1 | 44.3 |
| hot-poll-1 | 53/60 | 30,274 | 121.5 | 249,298.9 | 19 | 5,864 | 1 | 52.3 |
| hot-poll-2 | 51/60 | 29,556 | 135.7 | 169,869.3 | 17 | 1,033 | 1 | 163.2 |
| uniform-poll-2 | 55/60 | 23,237 | 102.7 | 103,678.0 | 15 | 19 | 1 | 19.2 |

Across four minutes, 211 of 240 seconds passed. In each run the worst second fell between seconds 15 and 22. Its scheduled GET P99 reached 104–249 ms and its RTT P99 reached 2.0–4.3 ms. In one hot run, 5,864 requests were still outstanding at the end of second 19 and only one remained at the end of second 20. The final backlog of one request per run obscures the earlier delays. The [follow-up](#guest-cpu-observations) records CPU time during the longest exchanges.

## Rate sweep

The [sweep](results/docker-ramp.jsonl) runs each rate for six seconds on a fresh target. Each mix runs from 24,000 to 64,000/s and back. The two polling workers and 16 connections stay fixed. Second numbers are one-based.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-24k-1 | 195.6 | 1,931.3 | 431.6 | 13.1 | 159.2 | 0 | 143,999 | 24,000 |
| uniform-32k-1 | 225,968.1 | 249,036.8 | 231,735.3 | 225,706.0 | 517.6 | 0 | 191,998 | 32,000 |
| uniform-40k-1 | 176.1 | 454.7 | 562.2 | 27.6 | 132.1 | 0 | 239,997 | 40,000 |
| uniform-48k-1 | 40,435.7 | 54,001.7 | 42,139.6 | 40,239.1 | 165.1 | 0 | 287,992 | 47,999 |
| uniform-64k-1 | 717,226.0 | 764,411.9 | 717,226.0 | 717,226.0 | 2,695.2 | 0 | 350,304 | 58,415 |
| uniform-64k-2 | 623,902.7 | 730,857.5 | 625,999.9 | 623,902.7 | 2,637.8 | 0 | 354,792 | 58,955 |
| uniform-48k-2 | 1,726.5 | 8,142.8 | 2,711.6 | 1,609.7 | 174.8 | 0 | 287,999 | 48,000 |
| uniform-40k-2 | 168.7 | 707.6 | 536.6 | 23.6 | 123.6 | 0 | 239,997 | 40,000 |
| uniform-32k-2 | 80,609.3 | 94,240.8 | 82,968.6 | 80,347.1 | 441.9 | 0 | 191,999 | 32,000 |
| uniform-24k-2 | 126.7 | 323.1 | 365.6 | 9.7 | 119.8 | 0 | 143,998 | 24,000 |
| hot-24k-1 | 156.9 | 3,321.9 | 422.4 | 8.3 | 131.3 | 0 | 144,000 | 24,000 |
| hot-32k-1 | 311.8 | 4,448.3 | 713.7 | 48.8 | 192.8 | 0 | 191,999 | 32,000 |
| hot-40k-1 | 619.5 | 10,010.6 | 1,439.7 | 404.5 | 218.6 | 0 | 239,997 | 39,999 |
| hot-48k-1 | 15,237.1 | 23,855.1 | 15,794.2 | 15,073.3 | 1,906.7 | 0 | 287,999 | 48,000 |
| hot-64k-1 | 1,939,865.6 | 1,988,100.1 | 1,941,962.8 | 1,939,865.6 | 3,600.4 | 0 | 294,374 | 48,697 |
| hot-64k-2 | 2,852,126.7 | 2,944,401.4 | 2,856,321.0 | 2,852,126.7 | 3,924.0 | 0 | 259,643 | 43,643 |
| hot-48k-2 | 34,209.8 | 61,538.3 | 35,520.5 | 34,013.2 | 2,670.6 | 0 | 287,997 | 48,000 |
| hot-40k-2 | 639.0 | 12,697.6 | 1,370.1 | 445.4 | 186.1 | 0 | 239,996 | 39,998 |
| hot-32k-2 | 179.5 | 3,866.6 | 518.7 | 9.2 | 133.4 | 0 | 191,998 | 32,000 |
| hot-24k-2 | 161.8 | 2,670.6 | 430.6 | 8.3 | 135.2 | 0 | 144,000 | 24,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA | Joined SETs | Groups limited |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-24k-1 | 22.95 | 12.07 | 465 | 110,817 | 15,121 | 28,706 | 7.67× | 413 | 0 |
| uniform-32k-1 | 24.99 | 12.07 | 26,445 | 147,264 | 2,607 | 37,964 | 7.80× | 2,200 | 580 |
| uniform-40k-1 | 24.49 | 12.07 | 1,772 | 181,936 | 8,442 | 48,466 | 8.13× | 2,620 | 0 |
| uniform-48k-1 | 25.01 | 12.08 | 17,551 | 219,227 | 3,639 | 57,558 | 8.14× | 5,485 | 272 |
| uniform-64k-1 | 27.19 | 13.22 | 322,049 | 290,483 | 3,846 | 69,858 | 7.53× | 12,136 | 8,128 |
| uniform-64k-2 | 26.90 | 13.07 | 321,635 | 290,926 | 4,232 | 69,691 | 7.52× | 12,223 | 8,129 |
| uniform-48k-2 | 24.62 | 12.06 | 15,233 | 216,960 | 7,645 | 56,506 | 7.99× | 6,129 | 177 |
| uniform-40k-2 | 24.43 | 12.07 | 1,664 | 182,435 | 8,417 | 48,430 | 8.12× | 2,588 | 0 |
| uniform-32k-2 | 23.30 | 12.08 | 20,839 | 145,847 | 15,039 | 38,212 | 7.85× | 2,002 | 485 |
| uniform-24k-2 | 23.00 | 12.08 | 16 | 111,626 | 14,980 | 28,717 | 7.68× | 357 | 0 |
| hot-24k-1 | 23.34 | 12.07 | 348 | 112,333 | 13,003 | 41,594 | 10.78× | 480 | 0 |
| hot-32k-1 | 24.03 | 12.07 | 1,492 | 146,232 | 9,846 | 55,942 | 11.19× | 1,578 | 9 |
| hot-40k-1 | 24.66 | 12.08 | 5,489 | 182,151 | 6,447 | 69,301 | 11.33× | 3,682 | 75 |
| hot-48k-1 | 24.84 | 12.08 | 88,434 | 218,459 | 4,740 | 78,061 | 10.82× | 6,444 | 3,211 |
| hot-64k-1 | 32.09 | 15.84 | 322,794 | 289,013 | 5,739 | 102,854 | 10.88× | 8,673 | 7,024 |
| hot-64k-2 | 34.79 | 17.66 | 323,074 | 288,529 | 10,517 | 103,758 | 10.99× | 6,607 | 6,875 |
| hot-48k-2 | 24.79 | 12.07 | 122,763 | 220,520 | 4,744 | 77,950 | 10.80× | 6,503 | 3,497 |
| hot-40k-2 | 24.90 | 12.07 | 5,105 | 182,354 | 4,376 | 69,401 | 11.35× | 3,598 | 67 |
| hot-32k-2 | 24.73 | 12.07 | 700 | 147,669 | 5,871 | 55,951 | 11.19× | 1,387 | 12 |
| hot-24k-2 | 24.16 | 12.07 | 320 | 111,413 | 7,886 | 41,574 | 10.77× | 473 | 0 |

| Case | Passing seconds | Late GETs | Lowest P99 µs | Worst P99 µs | Worst second | Peak backlog | End backlog | Drain µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-24k-1 | 5/6 | 898 | 97.9 | 1,093.6 | 5 | 2 | 1 | 5.0 |
| uniform-32k-1 | 2/6 | 27,129 | 117.1 | 246,677.5 | 4 | 4,625 | 2 | 33.7 |
| uniform-40k-1 | 5/6 | 1,065 | 132.9 | 274.4 | 1 | 7 | 3 | 49.4 |
| uniform-48k-1 | 4/6 | 12,291 | 228.4 | 51,773.4 | 5 | 8 | 8 | 182.6 |
| uniform-64k-1 | 0/6 | 321,792 | 173,801.5 | 761,266.2 | 6 | 33,696 | 33,696 | 573,699.6 |
| uniform-64k-2 | 0/6 | 321,328 | 127,270.9 | 724,566.0 | 6 | 29,208 | 29,208 | 513,487.6 |
| uniform-48k-2 | 0/6 | 8,129 | 293.4 | 6,496.3 | 2 | 8 | 1 | 8.3 |
| uniform-40k-2 | 6/6 | 971 | 135.7 | 230.4 | 1 | 3 | 3 | 63.0 |
| uniform-32k-2 | 3/6 | 21,218 | 133.9 | 90,964.0 | 6 | 319 | 1 | 41.9 |
| uniform-24k-2 | 6/6 | 301 | 97.5 | 161.8 | 3 | 2 | 2 | 39.3 |
| hot-24k-1 | 4/6 | 647 | 103.8 | 364.0 | 1 | 3 | 0 | 0.0 |
| hot-32k-1 | 4/6 | 2,073 | 124.7 | 2,928.6 | 1 | 5 | 1 | 11.5 |
| hot-40k-1 | 3/6 | 4,387 | 202.0 | 8,306.7 | 1 | 3 | 3 | 89.1 |
| hot-48k-1 | 0/6 | 81,795 | 8,233.0 | 21,495.8 | 1 | 204 | 1 | 12.4 |
| hot-64k-1 | 0/6 | 322,692 | 352,321.5 | 1,977,614.3 | 6 | 89,626 | 89,626 | 1,885,416.4 |
| hot-64k-2 | 0/6 | 322,997 | 412,090.4 | 2,940,207.1 | 6 | 124,357 | 124,357 | 2,798,693.4 |
| hot-48k-2 | 0/6 | 117,859 | 7,544.8 | 55,181.3 | 4 | 516 | 3 | 19.2 |
| hot-40k-2 | 3/6 | 3,786 | 208.4 | 10,797.1 | 1 | 4 | 4 | 260.9 |
| hot-32k-2 | 5/6 | 977 | 130.8 | 1,589.2 | 1 | 4 | 2 | 38.5 |
| hot-24k-2 | 5/6 | 655 | 109.2 | 1,505.3 | 1 | 2 | 0 | 0.0 |

All four 24,000/s runs passed, but only one of four 32,000/s runs did. At 40,000/s both uniform runs passed and both hot runs missed. No run at 48,000 or 64,000/s passed. At 64,000/s every run fell behind, with 29,208–124,357 requests unfinished after six seconds. The client eventually verified every reply. These short trials show overload at the top rate and considerable variation below it. They cannot establish a sustainable service rate, remote latency or physical-device performance.

## Guest CPU observations

The worst seconds in the four original minute-long trials moved earlier as each new trial started a little over a minute later. To test whether they coincided with stalls elsewhere in the VM, [four more trials](results/docker-watch.jsonl) repeat the same schedules with an external [sampler](../ci/watch_trial.py) pinned to guest CPU 0.

The [queue progress comparison](progress.md) adds two per-second GET totals to `--windows-local`. The `blocked_ns` field counts time past the scheduled arrival until the prior verified reply on the same connection. The `other_ns` field counts remaining delay until the first send attempt. With polling workers, `peak_gap_ns` and `peak_gap_end_ns` give the length and end of the longest interval between attempts to advance the selected exchange, including the final socket call. The end is relative to the run origin. The interval can include work on other connections or a scheduling delay. Capturing it costs 16 additional bytes per scheduled operation.

For versioned traffic with `--churn-ms`, use [`--windows-gaps`](wire.md#how-often-the-client-checked-for-replies) to measure gaps on each pending connection without reporting an absolute clock. This option keeps an additional two 64-bit numbers per scheduled operation until the benchmark ends.

The client option `--windows-local` is limited to loopback. It records the monotonic origin and the request with the longest send-to-verification interval per scheduled second, across both GETs and SETs. The sampler reads the Linux CPU clocks of the three processes and asks to sleep for 2 ms between observations. Each CPU clock counts time for all threads in that process. The [report](../ci/watch_report.py) uses the last observation fully before send and the first fully after verification. The span includes both samples. A sampler gap includes sleep, clock reads and any delay before the next observation. Guest CPU accounting alone cannot establish that the guest executed instructions continuously on the physical host.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-poll-1 | 668.7 | 90,964.0 | 1,726.5 | 394.2 | 151.0 | 0 | 1,919,998 | 32,000 |
| hot-poll-1 | 1,368.1 | 83,623.9 | 1,929.2 | 1,056.8 | 172.5 | 0 | 1,919,999 | 32,000 |
| hot-poll-2 | 48,103.4 | 112,721.9 | 49,348.6 | 47,775.7 | 240.9 | 0 | 1,919,999 | 32,000 |
| uniform-poll-2 | 100,794.4 | 229,113.9 | 108,265.5 | 100,532.2 | 171.0 | 0 | 1,919,999 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA | Joined SETs | Groups limited |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-poll-1 | 230.40 | 120.10 | 18,467 | 1,450,864 | 85,517 | 391,221 | 8.89× | 11,396 | 309 |
| hot-poll-1 | 239.87 | 120.12 | 21,886 | 1,447,172 | 8,833 | 566,815 | 12.65× | 14,936 | 306 |
| hot-poll-2 | 230.18 | 120.11 | 55,452 | 1,429,428 | 83,284 | 565,293 | 12.62× | 16,405 | 1,135 |
| uniform-poll-2 | 228.44 | 120.11 | 31,409 | 1,435,165 | 98,311 | 390,628 | 8.88× | 12,513 | 598 |

| Case | Passing seconds | Late GETs | Lowest P99 µs | Worst P99 µs | Worst second | Peak backlog | End backlog | Drain µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-poll-1 | 52/60 | 21,232 | 103.9 | 106,037.2 | 10 | 4 | 2 | 24.9 |
| hot-poll-1 | 51/60 | 25,230 | 122.9 | 98,697.2 | 8 | 1,871 | 1 | 55.3 |
| hot-poll-2 | 51/60 | 60,066 | 125.2 | 135,266.3 | 5 | 779 | 1 | 27.6 |
| uniform-poll-2 | 55/60 | 34,978 | 104.8 | 241,958.9 | 3 | 2,304 | 1 | 53.6 |

| Case | Samples | Gaps ≥10 ms | Largest gap ms | Clock second | Scheduled second | Worst GET second |
|---|---:|---:|---:|---:|---:|---:|
| uniform-poll-1 | 23,622 | 2 | 34.36 | 13.433 | 10 | 10 |
| hot-poll-1 | 23,221 | 1 | 41.04 | 13.294 | 7 | 8 |
| hot-poll-2 | 23,517 | 2 | 27.75 | 13.251 | 5 | 5 |
| uniform-poll-2 | 23,513 | 9 | 34.12 | 13.545 | 3 | 3 |

| Case | Second | GET P99 ms | Op | Peak RTT ms | Clock second | Span ms | Longest gap ms | Target CPU ms | Server CPU ms | Client CPU ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-poll-1 | 10 | 106.04 | SET | 48.05 | 13.424 | 51.21 | 34.36 | 51.00 | 202.31 | 103.01 |
| uniform-poll-1 | 46 | 11.42 | GET | 10.51 | 49.274 | 14.26 | 8.82 | 14.01 | 38.70 | 28.01 |
| hot-poll-1 | 7 | 98.44 | SET | 44.18 | 13.294 | 49.44 | 41.04 | 49.00 | 193.33 | 99.92 |
| hot-poll-1 | 8 | 98.70 | SET | 10.20 | 13.546 | 11.89 | 2.65 | 12.00 | 47.95 | 24.00 |
| hot-poll-2 | 5 | 135.27 | SET | 27.63 | 13.251 | 30.40 | 27.75 | 29.82 | 119.91 | 60.03 |
| hot-poll-2 | 25 | 85.07 | GET | 15.25 | 33.740 | 19.75 | 7.07 | 19.00 | 66.53 | 38.00 |
| hot-poll-2 | 26 | 37.16 | SET | 15.99 | 34.871 | 18.96 | 3.51 | 18.63 | 77.27 | 38.92 |
| hot-poll-2 | 27 | 69.21 | SET | 10.90 | 35.039 | 15.69 | 3.20 | 16.00 | 62.07 | 31.99 |
| uniform-poll-2 | 3 | 241.96 | SET | 140.45 | 13.478 | 142.87 | 34.12 | 143.30 | 532.61 | 267.99 |

The first clock table locates each run's largest gap between samples. The second lists the longest exchange per scheduled second when it took at least 10 ms, plus the longest in each run. Clock second is the start of the sample interval in seconds within the wall-clock minute. All elapsed times use monotonic clocks.

In all four trials the longest exchange was a SET. Each coincided with the largest gap between samples, which began 13.251–13.545 seconds into the wall-clock minute. The gaps lasted 27.75–41.04 ms. The guest still charged nearly a full CPU to the target, four to the server and two to the client during these intervals. In the second hot run, scheduled GET P99 also reached 85.07 ms at second 25 with a much smaller 7.07 ms gap around the longest exchange. Keep that slowdown separate from the recurring event.

These trials passed 209 of 240 one-second windows. Across both minute-long series, 420 of 480 windows passed and all 15,360,000 operations succeeded. None of the eight whole minutes passed. Each had GET RTT P99 below 250 µs. A client measuring from send time alone would have counted eight passes.

### Timing without TowerDB

The [control](../ci/clock_control.py) runs alone in the same Docker image for two minutes with no database, SPDK target or client. CPU 0 repeatedly requests 2 ms sleeps. One process on each of the other seven assigned CPUs repeatedly reads the monotonic clock. The table shows gaps between observations in each process. The clock second estimates the start of the largest gap in each minute. [Control records](results/docker-clock-control.jsonl) are separate from the database trial counts.

| Guest CPU | Minute | Samples | Gaps ≥10 ms | Largest gap ms | Clock second |
|---|---:|---:|---:|---:|---:|
| 0 | 1 | 22,699 | 2 | 68.56 | 13.324 |
| 0 | 2 | 22,644 | 5 | 45.99 | 13.385 |
| 1 | 1 | 474,235,807 | 3 | 15.97 | 13.331 |
| 1 | 2 | 469,821,097 | 1 | 35.88 | 13.393 |
| 2 | 1 | 474,219,093 | 2 | 29.42 | 13.343 |
| 2 | 2 | 468,227,796 | 2 | 38.86 | 13.393 |
| 4 | 1 | 473,345,537 | 2 | 37.16 | 13.324 |
| 4 | 2 | 468,770,433 | 2 | 46.74 | 13.385 |
| 6 | 1 | 473,559,207 | 1 | 11.92 | 13.378 |
| 6 | 2 | 468,395,236 | 1 | 38.93 | 13.393 |
| 8 | 1 | 472,448,959 | 1 | 61.38 | 13.328 |
| 8 | 2 | 469,196,782 | 3 | 22.42 | 13.404 |
| 10 | 1 | 473,148,556 | 3 | 22.76 | 13.324 |
| 10 | 2 | 468,583,493 | 1 | 33.57 | 13.393 |
| 11 | 1 | 473,262,234 | 2 | 26.20 | 13.367 |
| 11 | 2 | 468,765,401 | 1 | 25.87 | 13.403 |

All 16 CPU-minute observations placed their largest gap between 13.32 and 13.41 seconds on the wall clock. Even the seven continuously running loops had gaps of 11.92–61.38 ms. The recurring interruption can occur without any TowerDB, Redis or NVMe work. Its cause within the host or guest remains unknown. This control does not quantify the contribution of the interruption to any particular request, or explain the other slow periods. All latency figures include every interruption.

Before tuning the production runtime, repeat both the control and the eight minute-long trials on dedicated hardware with a separate load generator. Compare the scheduled and send-to-reply distributions and the individual slow windows. Keep the same acceptance criterion and include every window.

## Reproduce

Use the [isolated fixture](ring.md#reproduce) with at least twelve logical CPUs visible to Docker. Run one series at a time. The raw client timing trace stays in the temporary directory. The checked-in files retain aggregates and one-second samples where available.

```sh
docker build -t towerdb-seastar - < ci/seastar.Dockerfile
for series in drivers drivers-repeat dispatch steady ramp watch; do
    out=$(mktemp -d)
    suite=${series%-repeat}
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh "$suite"
    python3 -B ci/dispatch_report.py "$suite" "$out" --save "$out/$series.jsonl"
    python3 -B ci/dispatch_report.py "$suite" "docs/results/docker-$series.jsonl"
done
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar python3 -B /src/ci/clock_control.py --run /out/control.jsonl
python3 -B ci/clock_control.py docs/results/docker-clock-control.jsonl
python3 -B tests/dispatch_results.py
```
