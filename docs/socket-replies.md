# Sending completed replies before polling sockets

**Keep `--early-replies` off by default.** In the complete 16,000/s comparison, allowing an extra send before polling raised scheduled GET p99 from 215 ms to 1,931 ms and from 994 ms to 2,634 ms. Every run exceeded the 250 µs target. At 4,000/s the result changed direction when the order was reversed.

The [follow-up with mutual TLS](reply-pass.md) measures the pre-poll scan, collection of completed replies and the send itself in separate runs.

## What the option does

The [two-host bounds](get-bounds.md#traces-with-shorter-queues) showed that delays between preparing a reply and sending it could matter for both local and forwarded GETs. This experiment changes when the native socket owner can send a newly completed reply. It preserves the storage queue, polling timeout settings, publication barriers and ordering of replies on each connection. It does not shorten a read that is still pending.

- Enable the option on a [native server](server.md#multicore-file-reactors) with `--reactor` and at least two shards. It works with files or SPDK. Seastar has its own single-shard event loop and cannot enable this option.
- After advancing storage and processing the inbox, each [socket owner](../src/server.cpp) checks up to 16 clients in rotating descriptor order and attempts at most four nonblocking sends. It considers only operations left pending by normal service with no unsent output. It checks a forwarded future without waiting. Each send is limited to 8,208 bytes, enough for an 8 KiB bulk value with framing. A larger reply stays queued.
- Normal polling and socket service still follow. A partial write keeps the remaining bytes on that connection. [TLS](../src/native_tls.hpp) retries, authentication and shutdown remain on the ordinary path. An early send never parses the next command. A failed send disconnects the client.
- INFO reports `early_replies`. When enabled, each `reactor_I_` prefix has `early_local`, `early_forwarded`, `early_partial` and `early_failed`. The first two count complete sends on the socket owner, distinguished by where the command ran. The last two count calls that left bytes pending or failed. Counters start at launch and include preload.

## Local comparison

Each run used a fresh 64 MiB RAM-backed SPDK NVMe/TCP namespace on Linux ARM64 in Docker. The SPDK target, four pinned native owners and two client workers shared one machine. Twenty authenticated loopback connections ran a six-second 85/15 mix with 7,820 keys, mixed values up to 8 KiB and 100 ms expiry on selected writes. Durable SETs used both flushes. The circular log cleaned at 93% with packed relocation. The first and last runs in each comparison used ordinary service. Only the two middle runs enabled the option. This local experiment used plaintext. The encrypted socket checks below were separate.

All latency columns use the client clock. GET and SET p99 start at scheduled arrival. GET RTT p99 starts at dispatch. Late GETs took at least 250 µs from scheduled arrival. In window counts all commands completed by the end of six seconds. The client drains outstanding work before it records the final ledger. The [driver](../ci/cycle_trial.py) kills the process, reopens with ordinary service, checks every scheduled key's value and PTTL, then requires DBSIZE to match the surviving population. The storage target stays powered.

### At 16,000 operations per second

| Run | Early | GET p99 ms | GET RTT p99 ms | SET p99 ms | Late GETs | In window | Local sends | Forwarded sends | Partial | Cleaner commits |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | no | 214.958 | 7.922 | 215.220 | 57,045 | 96,000 | 0 | 0 | 0 | 14,155 |
| 2 | yes | 1,931.477 | 17.760 | 1,933.574 | 78,005 | 73,543 | 25,613 | 39,463 | 0 | 13,511 |
| 3 | yes | 2,634.023 | 18.547 | 2,629.829 | 75,276 | 56,317 | 25,597 | 35,365 | 0 | 13,715 |
| 4 | no | 994.050 | 12.288 | 995.099 | 71,745 | 91,491 | 0 | 0 | 0 | 13,755 |

The [completed repeat](results/docker-socket-replies.jsonl) ran 384,000 commands including 57,600 durable SETs. Early sends completed 126,038 replies across the two experimental runs including preload. In both pairs the fraction completing inside six seconds fell and GET RTT p99 rose. All four trials recovered the same versions. The counters show cleaner and foreground progress. This comparison cannot separate the cost of the extra scan from the effect of changing the timing of subsequent requests. The VM was shared and six seconds is too short to establish steady state.

### At 4,000 operations per second

| Run | Early | GET p99 ms | GET RTT p99 ms | SET p99 ms | Late GETs | In window | Local sends | Forwarded sends | Partial | Cleaner commits |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | no | 67.895 | 18.776 | 69.599 | 17,677 | 23,993 | 0 | 0 | 0 | 4,805 |
| 2 | yes | 38.994 | 14.844 | 39.911 | 16,729 | 24,000 | 7,863 | 3,705 | 0 | 4,863 |
| 3 | yes | 106.037 | 20.087 | 105.906 | 16,665 | 23,978 | 7,864 | 4,233 | 0 | 4,832 |
| 4 | no | 20.120 | 11.698 | 19.890 | 15,726 | 23,988 | 0 | 0 | 0 | 4,846 |

The [lighter comparison](results/docker-socket-light.jsonl) scheduled 96,000 commands including 14,400 durable SETs. The first pair improved from 67.895 to 38.994 ms GET p99, but the second pair regressed from 20.120 to 106.037 ms. The two policies differed by just nine late reads out of 40,800 each. Neither was close to a sustained pass.

The two complete comparisons had zero refusals and checked 62,560 key states across eight process restarts. These are local tests on a running storage target. They have separate accounting from the [guarded virtual PCIe trials](remote-ssd.md#recovery-coverage).

### Pilot

| Run | Early | GET p99 ms | GET RTT p99 ms | SET p99 ms | Late GETs | In window | Local sends | Forwarded sends | Partial | Cleaner commits |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | no | 447.742 | 9.159 | 447.742 | 59,357 | 92,528 | 0 | 0 | 0 | 14,152 |
| 2 | yes | 434.635 | 10.945 | 435.683 | 67,823 | 91,251 | 25,598 | 32,133 | 0 | 13,803 |
| 3 | yes | 1,946.157 | 12.927 | 1,946.157 | 70,626 | 69,833 | 25,610 | 32,092 | 0 | 13,879 |
| 4 | no | 411.566 | 10.076 | 411.566 | 78,493 | 91,260 | 0 | 0 | 0 | 13,792 |

The [pilot](results/docker-socket-replies-pilot.jsonl) completed all four 16,000/s comparisons and wrote all four verified records. The driver script was edited while Bash was executing it. After the last verification Bash reported a parse error and returned status 2. The pilot remains separate. The repeat used a syntax-checked copy of the driver and exited successfully. The pilot had one slightly faster pair and one much slower pair by scheduled GET p99. All four early-send trials across both 16,000/s schedules had higher GET RTT p99 than their controls.

## Ordering and recovery tests

The [encrypted socket suite](../tests/native_tls.py) exercised 36 simultaneous connections across two file reactors. Each connection interleaved GETs on both owners, PING and repeated MGETs. A slow reader verified 768 full-size bulk replies and a final PING. A separate backpressure case used 48 arrays of 32 full values. After SIGKILL the server restarted with the option disabled and returned the expected values. Linux and macOS passed. The test records how many forwarded replies used the early path. Which replies qualify depends on scheduling.

The [SPDK disconnect test](../tests/reply_loans.py) delayed reads by 50 ms. It checked buffer reuse, a fragmented pipeline, misses, disconnect with a read in flight and restart with the option disabled. An initial test with the default policy found an in-flight count of zero after seeing the buffer loan. The [inbox](../src/reactor_group.hpp) records the loan on enqueue and increments the in-flight count on dequeue. A single sample can miss the interval. The revised test waits for the loan and a positive in-flight count before disconnect, then requires the count to return to zero. Both policies passed.

## Reproduction

Use the [allocator image](allocator.md#reproduce) with twelve guest CPUs and a fresh output directory. The target uses disposable memory in the container. The benchmark requires no host device.

```sh
set -eu
out=$(mktemp -d)
for suite in reply-loans socket-replies socket-light
do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
        towerdb-allocator bash /src/ci/stall.sh "$suite"
done
python3 -B ci/reply_report.py --collect "$out" > "$out/full.jsonl"
python3 -B ci/reply_report.py --collect "$out" --light > "$out/light.jsonl"
python3 -B ci/reply_report.py --results "$out/full.jsonl"
python3 -B ci/reply_report.py --results "$out/light.jsonl"
python3 -B tests/socket_replies.py
```

The [regression tests](../tests/socket_replies.py) reproduce each table and reject changes to the order, settings, send counters, versions and reopen policy.
