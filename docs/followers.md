# Checking queued overwrites without blocking a write group

**Keep the default grouping policy.** Parallel checks reduced p99 group preparation time in four out of four recorded comparisons. They improved scheduled GET p99 in six out of eight comparisons. Avoiding the remaining synchronous follower checks improved GET p99 in five of eight comparisons against parallel checks alone. Both comparisons reversed direction on repeat with tracing disabled and the 75% trigger.

## Why change how groups form?

A [GET that crossed 47 ms before cleaning](trigger.md#what-ran-before-the-threshold) overlapped 16.035 ms between the first SET issued and final submission in four foreground groups. The owner can spend part of this time reading old values. When the first SET can publish, an additional SET that joins the same commit is called a follower. Prior to this experiment, a follower without a reusable verification could require a synchronous read in the owner's polling loop.

With [`--group-probes`](probes.md#parallel-checks-for-queued-overwrites), the owner uses available slots for several old-value reads while it checks the first SET. Full-key and checksum checks still apply. The new `--defer-follower-probes` option requires that policy on a durable ring. Both native and Seastar use the same [reactor](../src/reactor.hpp).

- An eligible follower can reuse a verified address only after the owner checks that the first candidate still has that address. The existing space and active-reader gates run before taking the new path.
- Without a reusable verification, the [engine](../src/engine.hpp) checks the index. An absent fingerprint or an exact overwrite-key cache hit needs no record read. Such a follower remains eligible to join. The ordinary staging path repeats that in-memory lookup.
- For any other candidate the owner closes the group and leaves the follower first in line. It does not skip that SET or acknowledge it. The follower can lead the next group and use an asynchronous probe. Repeated keys can cause a conservative split even if bytes are already staged. A true fingerprint collision can still need an ordinary full-key lookup when the command leads.
- INFO exposes `defer_follower_probes`. When enabled, `deferred_follower_probes` counts group stops at this gate. Use `reactor_I_deferred_follower_probes` for owner I on a server with multiple owners. The count is neither a count of device reads saved nor a count of extra commits. Each new group still requires both flushes before acknowledgment. The storage format is unchanged.

## Three policies on identical inputs

The [runner](../ci/follower_trial.py) loads 16,000 eight-byte IDs at the high end of the 100 billion range. Each value is 8 KiB. Every replay within a series restores the same four images and compares their hashes. A preflight checks all initial values. The [live schedule](live-churn.md) offers 20,400 GETs and 3,600 durable SETs over three seconds. Each written key changes once. Exactly 225 writes have a 100 ms TTL.

Four native owners on CPUs 2, 4, 6 and 8 access four file-backed SPDK NVMe/TCP controllers on one target thread on CPU 1. The client uses 480 mixed mutual TLS connections, a [window of 16 per owner](owner-window.md) and two workers sharing CPUs 10 and 11. All run on one ARM64 Linux guest. Each server uses the regular production build with a maximum group size of eight SETs, coalesced writes, no value cache, queued GET resumption and asynchronous checks for plain SET leaders. The timed SETs use the ordinary single-command path.

**S** uses serial follower lookups. **P** enables parallel checks. **D** adds deferral. **B** starts cleaning at 75% and **C** delays it to 92%, sufficient to avoid cleaning for this workload. **T** records client and server timing. **U** disables both. The numbers show execution order. Every block of three runs compares the policies at one cleaning and recording setting. The second half reverses the sequence.

GET and SET p99 start at scheduled arrival and include the drain. Timely SETs count verified replies at three seconds. Commits count foreground publications. Joined counts all additional writers in those commits. Checked joins count followers whose verified address was reused. The [replay](../ci/follower_report.py) identifies each shared group by owner and four completion stamps. It measures preparation once from the earliest member's issue through the last submission and computes nearest-rank p99 over groups with at least two members. A dash indicates no timing. Changes in group size can change this sample.

| Run | GET p99 ms | SET p99 ms | Timely SETs | Commits | Joined | Checked joins | Deferred | Group prep p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 01-BST | 4,521.46 | 4,479.52 | 1,650 | 1,881 | 1,719 | 0 | 0 | 8.919 |
| 02-BPT | 718.27 | 704.64 | 3,312 | 1,927 | 1,673 | 1,657 | 0 | 2.808 |
| 03-BDT | 759.17 | 745.54 | 3,161 | 1,997 | 1,603 | 1,603 | 20 | 2.858 |
| 04-CDU | 108.40 | 120.98 | 3,528 | 2,803 | 797 | 797 | 19 | – |
| 05-CPU | 177.21 | 179.04 | 3,594 | 2,605 | 995 | 964 | 0 | – |
| 06-CSU | 386.92 | 369.62 | 3,583 | 1,970 | 1,630 | 0 | 0 | – |
| 07-CPT | 19.89 | 34.28 | 3,597 | 2,541 | 1,059 | 1,038 | 0 | 4.154 |
| 08-CDT | 19.69 | 30.31 | 3,595 | 2,720 | 880 | 880 | 25 | 3.152 |
| 09-CST | 398.98 | 361.23 | 3,577 | 2,118 | 1,482 | 0 | 0 | 8.225 |
| 10-BSU | 898.63 | 897.58 | 3,229 | 1,970 | 1,630 | 0 | 0 | – |
| 11-BDU | 2,629.83 | 2,587.89 | 2,728 | 1,965 | 1,635 | 1,635 | 11 | – |
| 12-BPU | 284.69 | 267.39 | 3,455 | 1,878 | 1,722 | 1,702 | 0 | – |
| 13-BPU | 1,310.72 | 1,291.85 | 3,241 | 2,028 | 1,572 | 1,552 | 0 | – |
| 14-BDU | 149.68 | 145.23 | 3,535 | 1,995 | 1,605 | 1,605 | 17 | – |
| 15-BSU | 1,109.39 | 1,080.03 | 2,863 | 1,982 | 1,618 | 0 | 0 | – |
| 16-CST | 1,583.35 | 1,553.99 | 2,541 | 1,881 | 1,719 | 0 | 0 | 14.666 |
| 17-CDT | 135.53 | 132.51 | 3,596 | 2,558 | 1,042 | 1,042 | 36 | 3.130 |
| 18-CPT | 24.74 | 40.57 | 3,576 | 2,463 | 1,137 | 1,110 | 0 | 3.700 |
| 19-CSU | 35.52 | 54.20 | 3,545 | 2,273 | 1,327 | 0 | 0 | – |
| 20-CPU | 2,860.52 | 2,843.74 | 1,938 | 2,146 | 1,454 | 1,418 | 0 | – |
| 21-CDU | 1,621.10 | 1,621.10 | 2,599 | 1,787 | 1,813 | 1,813 | 23 | – |
| 22-BDT | 485.49 | 461.37 | 3,407 | 1,979 | 1,621 | 1,621 | 17 | 2.459 |
| 23-BPT | 913.31 | 902.82 | 3,138 | 2,007 | 1,593 | 1,576 | 0 | 2.887 |
| 24-BST | 1,572.86 | 1,545.60 | 2,797 | 1,922 | 1,678 | 0 | 0 | 6.527 |

Parallel checks reused 11,017 verifications in 11,205 joins. Deferral reused a check in all 10,996 joins and stopped group formation 168 times. The deferred runs completed 17,804 foreground commits, compared with 17,595 in P and 15,997 in S. All three policies issued 28,800 SETs each. Deferral verified 26,149 by the deadline compared with 25,851 in P and 23,785 in S. These are pooled counts. In 11-BDU, for example, D had 727 fewer timely replies than 12-BPU.

The four traced S runs spent a combined 7.803 seconds preparing 3,260 shared groups. Of this time, 5.447 seconds fell outside recorded asynchronous probes. Under P those numbers were 2.203 seconds for 3,095 groups with 0.267 seconds outside probes. Under D they were 1.866 seconds for 2,941 groups with 0.191 seconds outside probes. The replay merges overlapping probe intervals within each group. The residual also includes staging, scheduling delays and waiting for other work. It cannot isolate the time spent on device reads alone.

## One more read slot

An eight-slot owner reserves one slot for GETs and one for the leader. This leaves at most six for followers. At depth nine a full group of eight can have a check for every member. Additional concurrent reads, the time of an arrival and key dependencies can still limit the group. The extra slot also affects GET concurrency.

A separate series keeps all owners cleaning at 75% and the group limit at eight. The initial digit in each policy label indicates the read depth. Each successive pair changes only this limit. The second half reverses the first.


| Run | GET p99 ms | SET p99 ms | Timely SETs | Commits | Joined | Checked joins | Deferred | Group prep p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 01-8PT | 1,172.31 | 1,155.53 | 2,953 | 1,987 | 1,613 | 1,590 | 0 | 2.776 |
| 02-9PT | 527.96 | 509.08 | 3,324 | 1,914 | 1,686 | 1,684 | 0 | 2.587 |
| 03-9DU | 2,361.39 | 2,336.23 | 2,237 | 1,915 | 1,685 | 1,685 | 2 | – |
| 04-8DU | 519.05 | 503.84 | 3,380 | 2,022 | 1,578 | 1,578 | 20 | – |
| 05-8DT | 1,216.35 | 1,201.67 | 2,712 | 2,017 | 1,583 | 1,583 | 20 | 2.890 |
| 06-9DT | 328.20 | 307.23 | 3,464 | 1,953 | 1,647 | 1,647 | 3 | 3.122 |
| 07-9PU | 1,293.94 | 1,260.39 | 2,964 | 1,868 | 1,732 | 1,727 | 0 | – |
| 08-8PU | 46.07 | 59.05 | 3,571 | 2,012 | 1,588 | 1,576 | 0 | – |
| 09-8PU | 160.43 | 154.14 | 3,513 | 2,015 | 1,585 | 1,567 | 0 | – |
| 10-9PU | 127.27 | 125.96 | 3,524 | 1,982 | 1,618 | 1,614 | 0 | – |
| 11-9DT | 231.74 | 208.93 | 3,530 | 1,996 | 1,604 | 1,604 | 2 | 2.304 |
| 12-8DT | 3,103.78 | 3,078.62 | 2,124 | 1,890 | 1,710 | 1,710 | 18 | 3.922 |
| 13-8DU | 488.64 | 464.52 | 3,401 | 1,987 | 1,613 | 1,613 | 18 | – |
| 14-9DU | 155.45 | 152.04 | 3,505 | 1,959 | 1,641 | 1,641 | 3 | – |
| 15-9PT | 174.85 | 170.39 | 3,534 | 1,980 | 1,620 | 1,616 | 0 | 2.361 |
| 16-8PT | 151.26 | 146.01 | 3,537 | 2,017 | 1,583 | 1,567 | 0 | 2.194 |

In P, joins without a reused check fell from 69 of 6,369 to 15 of 6,656. In D, deferrals fell from 76 to 10. Depth nine improved GET p99 and the number of timely SETs in five of eight pairs. It reduced preparation p99 in two of four recorded pairs. In 03-9DU, just two deferrals accompanied 2.36 seconds GET p99. A shortage of probe slots cannot account for all the delay.

Keep both options experimental and the existing read depth. The next comparison should time the first slow groups on independent hardware, including waits for active readers, both flushes and the time to resume processing GETs. Check whether verified members can safely publish while an unrelated GET is still in progress and an unchecked SET is queued behind them.

## What finished by the deadline

Across the two series the client verified 127,058 of 144,000 SETs by the scheduled end of their runs. All writes eventually succeeded. Of 816,000 GETs, 782,933 exceeded 250 µs. All 120 scheduled seconds missed the p99 target. Even the best aggregate GET p99 was 19.69 ms. These short, shared-guest comparisons cannot establish the cause of the [original remote 47.25 ms result](remote-ssd.md#what-caused-the-47-ms-tail).

After each run the driver stopped the server and target processes and checked every key on a fresh server. All 640,000 checks passed, including 9,000 expired keys. The [offline audit](rate-sweep.md#accounting-for-cold-writes) accounted for 720 KiB of cold writes as 90 expiry deletions.

## What recovery covers

The [reactor tests](../tests/probe_queue.cpp) give an owner three slots and four queued writers. They forbid any synchronous media transfer. The first two SETs share a publication and the next two form a second one. The third key is a 256-byte binary key. A dependent GET must return the new 8 KiB value. One sequence disconnects the deferred writer to exercise retained ownership.

For each completion order and connection state, the test injects a fault at submission and completion of every data write, first flush, descriptor write and final flush of both groups. All 80 interruption cases and four uninterrupted controls check the cold contents and acknowledgments. The simulator makes a completed descriptor visible even if the final flush fails. Such an update has no successful reply. Additional cases cover new keys, exact overwrite-cache hits, repeated keys and two different keys with the same index fingerprint.

In the [two-runtime experiment](../ci/follower_restart.py), 32 authenticated connections each overwrote a distinct 256-byte key eight times. Every SET was pipelined with a dependent GET of its full 8 KiB value. The owner used depth three and a group limit of eight. The driver killed the server and file-backed SPDK target after the last replies. It then reopened the same namespaces using the other runtime with the option disabled.

Both [native to Seastar and Seastar to native](results/followers/runtime.jsonl) used 128 publications for 256 overwrites, with 128 checked joins and 120 deferrals per direction. Every dependent GET and all 64 cold checks passed with no recovery writes. Seastar reported that its timer thread could not obtain real-time scheduling. This test checks recovery and ordering. It does not rank runtime performance. The guest stayed powered throughout.

## Reproduction

Use the [SPDK image](owner-window.md#reproduction) on a guest with at least twelve CPUs. The following commands use disposable files and run the comparisons sequentially.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH PYTHONPATH=/src/ci:/src/tests:/src/tools
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target towerd towerctl latency live_verify route_counts probe_queue_tests
    ./probe_queue_tests
    python3 -B /src/ci/follower_trial.py /out/policy
    python3 -B /src/ci/follower_trial.py /out/depth --extra-slot
    cmake -S /src -B /out/sea -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/sea -j2 --target towerd towerd_seastar
    cd /out/sea
    python3 -B /src/ci/follower_restart.py > /out/runtime.jsonl'
python3 -B ci/follower_report.py "$out/policy" --save --table
python3 -B ci/follower_report.py "$out/depth" --extra-slot --save --table
```

Use `--replay` in place of `--save` to compare all the locally recorded timings against the profiles. The [archive](results/followers/) keeps every stream, cold receipt and derived profile plus raw timings for the first three-policy comparison and the first depth pair. [The archive test](../tests/follower_results.py) recomputes those recordings and the tables and rejects inconsistent probe counts.
