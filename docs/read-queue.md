# Read queues under sustained cleaning

At 84.4% live occupancy, nearly seven tenths of the time late GETs spent queued on their owner coincided with cleaning. Allowing reads at the front of the queue to run during cleaning reduced scheduled GET P99 in all four untraced comparisons. GET P99.9 increased in three. The new policies remain opt-in.

The [foreground write comparison](write-delays.md) follows up with two client CPU allocations, detailed SET timings and a third admission policy for GETs already waiting before a data write starts.

## Conditions

The [four-owner fixture](wide.md#setup) uses a RAM-backed SPDK NVMe/TCP target in an isolated Linux ARM64 Docker VM. CPU 1 serves the target, CPUs 2, 4, 6 and 8 each own a region, and 16 authenticated connections share CPUs 10 and 11. Each six-second schedule offers 32,000 operations/s, with 163,122 GETs and 28,878 SETs. Keys are 256 bytes and values are 8 KiB. Hot directs 90% of operations to 128 keys. The second pass reverses the order within each mix.

The 64 MiB namespace holds 4,608 live three-page records, split 1,121 / 1,149 / 1,197 / 1,141. Each owner has 4,096 pages including metadata. The densest starts at 87.7% live fill. Each trial uses the circular log with a 94% trigger, asynchronous reclamation and adjacent relocation writes. The server uses durable ACKs, asynchronous writes and probes, up to eight SETs per group, read depth eight with overlap, work budgets, 250 µs of polling after activity, adaptive wakeups and no cache. Early group endings are off.

Latency starts at scheduled arrival. Dispatch ends when the client starts the request and round-trip time (RTT) starts there. Percentiles do not add. In window counts completions in six seconds. Good ops/s includes drain time. CPU and engine write amplification (WA) include preload. The latter excludes device-internal writes. These short single-VM trials cannot establish remote or physical NVMe performance.

## Where reads wait

The [baseline](results/docker-path.jsonl) alternates controls with full tracing. The [report](../ci/path_report.py) joins client and server sequences by connection, checks the two transfers, and matches each owner's foreground and cleaner publications to its generation sequence. SETs in one group share a publication interval. Each waiting request contributes its own time, even when several wait simultaneously.

A late GET takes at least 250 µs. Blocked counts late GETs waiting for the preceding reply on that connection, and After SET counts the subset following a write. First client delay counts connections where waiting for a reply or other dispatch delay was the largest single stage of the first late GET. Later owner queue counts connections where queueing led on the first late GET scheduled at least one second into the run. Peak starts with SET counts connections where the longest outstanding delay before the next request can start traces back to a SET at the start of an uninterrupted backlog.

Across 64 traced connection histories the client led on 63 first late GETs. After one second the owner's queue led on 45. Only 15 peak backlogs began with a SET. A slow GET can also hold up subsequent requests.

In the last table the first four percentages use the entire duration of late GETs. Other stages such as storage reads and socket work are omitted. Transfers sum posting, inbox, release and return. Queue spans local admission or remote dequeue to issue. The last three percentages partition only that queue time. Overlap with cleaning or a foreground SET identifies concurrent work and does not establish causality. Transfers took 1.6–2.4% of total late GET time. Cleaning overlapped 68.8–71.3% of queue time. This led us to test read admission on the owner before changing the cross-core transport.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-plain-1 | 430.1 | 1,540.1 | 651.3 | 109.8 | 366.6 | 0 | 191,996 | 31,999 |
| uniform-trace-1 | 388.1 | 2,822.1 | 605.2 | 103.2 | 343.0 | 0 | 191,996 | 31,999 |
| uniform-trace-2 | 5,201.9 | 10,813.4 | 5,660.7 | 4,767.7 | 634.9 | 0 | 191,995 | 31,999 |
| uniform-plain-2 | 416.3 | 1,361.9 | 616.4 | 110.0 | 352.8 | 0 | 191,996 | 31,999 |
| hot-plain-1 | 455.2 | 877.6 | 727.0 | 111.2 | 409.6 | 0 | 191,994 | 31,999 |
| hot-trace-1 | 484.9 | 2,347.0 | 761.9 | 131.8 | 414.2 | 0 | 191,996 | 31,999 |
| hot-trace-2 | 640.0 | 7,241.7 | 950.3 | 257.3 | 447.5 | 0 | 191,998 | 31,999 |
| hot-plain-2 | 3,055.6 | 9,011.2 | 3,162.1 | 2,617.3 | 620.5 | 0 | 191,997 | 31,999 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-plain-1 | 23.97 | 4.98 | 1,594 | 147,217 | 11,629 | 38,757 | 7.96× |
| uniform-trace-1 | 24.59 | 5.06 | 1,211 | 147,305 | 6,860 | 38,703 | 7.95× |
| uniform-trace-2 | 24.47 | 5.17 | 9,456 | 147,387 | 6,994 | 38,744 | 7.95× |
| uniform-plain-2 | 24.52 | 4.97 | 1,417 | 147,352 | 6,839 | 38,766 | 7.97× |
| hot-plain-1 | 24.11 | 4.97 | 2,163 | 146,456 | 10,328 | 55,955 | 11.18× |
| hot-trace-1 | 24.34 | 5.07 | 2,507 | 148,002 | 8,923 | 55,959 | 11.19× |
| hot-trace-2 | 24.05 | 4.98 | 3,620 | 146,735 | 10,515 | 55,874 | 11.17× |
| hot-plain-2 | 24.19 | 5.04 | 8,521 | 146,710 | 8,942 | 55,919 | 11.17× |

| Case | Late GETs | Blocked | After SET | First client delay | Later owner queue | Peak starts with SET |
|---|---:|---:|---:|---:|---:|---:|
| uniform-trace-1 | 8,462 | 592 | 196 | 16 | 15 | 3 |
| uniform-trace-2 | 19,330 | 8,137 | 1,721 | 16 | 4 | 4 |
| hot-trace-1 | 12,628 | 1,258 | 526 | 15 | 14 | 4 |
| hot-trace-2 | 13,963 | 2,177 | 735 | 16 | 12 | 4 |

| Case | Waiting for reply | Other dispatch | Transfers | Queue | Queue ms | Cleaning | Foreground SET | Other queue |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-trace-1 | 24.9% | 7.1% | 2.3% | 46.8% | 1,711.2 | 71.1% | 27.2% | 1.7% |
| uniform-trace-2 | 74.4% | 2.2% | 1.6% | 11.9% | 3,332.3 | 68.8% | 28.3% | 2.9% |
| hot-trace-1 | 17.8% | 4.9% | 2.4% | 54.8% | 2,834.6 | 71.3% | 27.0% | 1.7% |
| hot-trace-2 | 49.3% | 3.5% | 2.3% | 32.8% | 3,101.7 | 71.1% | 26.9% | 2.0% |

## Reading during cleaning

The [untraced comparison](results/docker-front.jsonl) uses wait for the existing policy and read for `--resume-gets clean`. During a cleaner read or publication, the reactor may issue consecutive GETs from the front of the queue. It stops at a mutation or query. The four-read budget per pass still applies. Outstanding device reads are bounded across passes and old read plans drain before the cleaner changes the index. During publication a GET may read a staged record after checking the full key.

Uniform scheduled GET P99 went from 993.3 and 394.8 µs to 271.4 and 275.5 µs. Hot went from 461.8 and 476.2 µs to 414.2 and 322.6 µs. GET RTT P99 and scheduled SET P99 also fell in each pair. The longer tail remains variable.

Resumed counts queued GETs issued during cleaning. Completed counts asynchronous GETs that finished during cleaning, including reads already in flight. Inline counts synchronous GET replies during cleaning. Before cleaning counts extra admissions under the commit policy below. The counters describe different events and can overlap.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-wait-1 | 993.3 | 7,938.0 | 1,583.1 | 630.8 | 400.4 | 0 | 191,994 | 31,999 |
| uniform-read-1 | 271.4 | 635.9 | 482.3 | 100.9 | 224.8 | 0 | 191,995 | 31,999 |
| uniform-read-2 | 275.5 | 1,433.6 | 501.2 | 99.8 | 227.8 | 0 | 191,998 | 32,000 |
| uniform-wait-2 | 394.8 | 898.0 | 615.4 | 106.5 | 348.7 | 0 | 191,996 | 32,000 |
| hot-wait-1 | 461.8 | 897.0 | 724.0 | 114.2 | 408.6 | 0 | 191,995 | 31,999 |
| hot-read-1 | 414.2 | 3,661.8 | 633.9 | 128.1 | 286.7 | 0 | 191,997 | 31,999 |
| hot-read-2 | 322.6 | 1,173.5 | 596.0 | 103.2 | 261.4 | 0 | 191,997 | 32,000 |
| hot-wait-2 | 476.2 | 929.8 | 752.6 | 128.1 | 420.9 | 0 | 191,997 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-wait-1 | 24.53 | 4.96 | 3,099 | 146,956 | 7,121 | 38,727 | 7.95× |
| uniform-read-1 | 24.51 | 4.98 | 386 | 147,383 | 7,134 | 38,862 | 7.99× |
| uniform-read-2 | 23.87 | 4.93 | 524 | 146,648 | 12,070 | 38,749 | 7.96× |
| uniform-wait-2 | 24.48 | 4.99 | 1,247 | 146,929 | 7,131 | 38,744 | 7.96× |
| hot-wait-1 | 24.61 | 4.92 | 2,155 | 146,602 | 6,383 | 55,948 | 11.18× |
| hot-read-1 | 24.06 | 5.00 | 1,646 | 146,374 | 10,254 | 55,860 | 11.17× |
| hot-read-2 | 24.31 | 4.97 | 909 | 147,947 | 9,032 | 55,959 | 11.19× |
| hot-wait-2 | 24.07 | 4.98 | 2,422 | 146,727 | 10,549 | 55,928 | 11.18× |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning |
|---|---:|---:|---:|---:|
| uniform-wait-1 | 0 | 33,492 | 83 | 0 |
| uniform-read-1 | 11,630 | 44,830 | 66 | 0 |
| uniform-read-2 | 11,842 | 45,645 | 90 | 0 |
| uniform-wait-2 | 0 | 32,201 | 69 | 0 |
| hot-wait-1 | 0 | 48,211 | 22 | 0 |
| hot-read-1 | 14,948 | 65,605 | 13 | 0 |
| hot-read-2 | 14,227 | 63,546 | 21 | 0 |
| hot-wait-2 | 0 | 49,610 | 24 | 0 |

## Checking the mechanism

The [traced comparison](results/docker-resume.jsonl) repeats both policies with `--trace-owners --trace-capacity` on the server and `--trace-capacity` on the client. Across these eight runs and the four baseline traces the report joined 2,304,000 commands.

All four comparisons showed less total time in the owner queue for late GETs. Cleaning fell from 70.3–73.1% to 32.0–36.0% of that time. Foreground SETs accounted for 61.6–65.6% of the remaining queue time. Scheduled GET P99 improved in three pairs. A 51 ms hot control and the first uniform read run both show why comparisons need client dispatch as well as server timing.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-wait-1 | 415.2 | 712.7 | 658.4 | 102.7 | 382.0 | 0 | 191,998 | 32,000 |
| uniform-read-1 | 803.8 | 6,332.4 | 1,327.1 | 425.5 | 343.6 | 0 | 191,996 | 32,000 |
| uniform-read-2 | 284.7 | 1,183.7 | 485.4 | 100.6 | 229.9 | 0 | 191,997 | 32,000 |
| uniform-wait-2 | 390.1 | 659.5 | 605.2 | 102.1 | 359.9 | 0 | 191,995 | 31,999 |
| hot-wait-1 | 531.5 | 1,271.8 | 853.0 | 145.4 | 447.5 | 0 | 191,995 | 31,999 |
| hot-read-1 | 301.1 | 570.4 | 566.3 | 100.4 | 260.1 | 0 | 191,996 | 31,999 |
| hot-read-2 | 879.6 | 5,529.6 | 1,464.3 | 522.8 | 347.1 | 0 | 191,997 | 32,000 |
| hot-wait-2 | 51,118.1 | 61,931.5 | 51,380.2 | 50,724.9 | 643.1 | 0 | 191,996 | 31,999 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-wait-1 | 23.42 | 4.99 | 1,426 | 147,496 | 16,031 | 38,718 | 7.95× |
| uniform-read-1 | 24.56 | 5.13 | 2,722 | 146,832 | 7,148 | 38,762 | 7.97× |
| uniform-read-2 | 24.44 | 5.06 | 558 | 147,049 | 7,697 | 38,712 | 7.96× |
| uniform-wait-2 | 23.92 | 5.07 | 1,146 | 146,699 | 12,025 | 38,722 | 7.96× |
| hot-wait-1 | 23.75 | 4.96 | 3,197 | 146,311 | 13,335 | 55,941 | 11.18× |
| hot-read-1 | 24.67 | 5.02 | 668 | 147,737 | 6,135 | 55,909 | 11.18× |
| hot-read-2 | 23.83 | 5.01 | 3,147 | 150,057 | 13,035 | 55,936 | 11.18× |
| hot-wait-2 | 24.12 | 4.99 | 11,911 | 148,683 | 9,715 | 55,626 | 11.12× |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning |
|---|---:|---:|---:|---:|
| uniform-wait-1 | 0 | 32,631 | 97 | 0 |
| uniform-read-1 | 12,056 | 45,978 | 86 | 0 |
| uniform-read-2 | 11,643 | 44,972 | 79 | 0 |
| uniform-wait-2 | 0 | 33,166 | 86 | 0 |
| hot-wait-1 | 0 | 49,158 | 31 | 0 |
| hot-read-1 | 14,524 | 64,622 | 12 | 0 |
| hot-read-2 | 15,463 | 66,269 | 27 | 0 |
| hot-wait-2 | 0 | 51,456 | 16 | 0 |

| Case | Late GETs | Blocked | After SET | First client delay | Later owner queue | Peak starts with SET |
|---|---:|---:|---:|---:|---:|---:|
| uniform-wait-1 | 9,946 | 566 | 294 | 6 | 16 | 9 |
| uniform-read-1 | 5,402 | 2,314 | 527 | 16 | 2 | 1 |
| uniform-read-2 | 2,322 | 371 | 85 | 16 | 9 | 3 |
| uniform-wait-2 | 9,486 | 373 | 200 | 7 | 16 | 7 |
| hot-wait-1 | 14,289 | 1,576 | 714 | 7 | 11 | 8 |
| hot-read-1 | 3,097 | 246 | 145 | 12 | 9 | 14 |
| hot-read-2 | 6,730 | 2,392 | 665 | 16 | 7 | 8 |
| hot-wait-2 | 22,347 | 10,480 | 2,000 | 16 | 7 | 7 |

| Case | Waiting for reply | Other dispatch | Transfers | Queue | Queue ms | Cleaning | Foreground SET | Other queue |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-wait-1 | 4.2% | 6.4% | 2.9% | 62.1% | 2,141.7 | 73.1% | 25.2% | 1.7% |
| uniform-read-1 | 67.2% | 4.2% | 3.1% | 8.3% | 506.7 | 32.0% | 65.6% | 2.4% |
| uniform-read-2 | 28.1% | 13.6% | 5.8% | 20.8% | 231.6 | 34.9% | 63.2% | 1.9% |
| uniform-wait-2 | 2.6% | 7.1% | 2.9% | 62.9% | 1,997.8 | 72.1% | 26.3% | 1.6% |
| hot-wait-1 | 13.5% | 4.7% | 2.7% | 58.2% | 3,271.0 | 71.9% | 26.1% | 2.0% |
| hot-read-1 | 7.2% | 12.7% | 6.8% | 36.1% | 395.4 | 35.1% | 63.8% | 1.1% |
| hot-read-2 | 62.7% | 3.8% | 3.9% | 12.2% | 771.8 | 36.0% | 61.6% | 2.4% |
| hot-wait-2 | 97.3% | 0.2% | 0.2% | 1.6% | 4,732.1 | 70.3% | 26.4% | 3.3% |

## Reading before cleaning

The [first comparison](results/docker-pending.jsonl) and [repeat](results/docker-pending-repeat.jsonl) use clean for the preceding policy and commit for `--resume-gets commit`. When maintenance is due and a foreground publication still holds the writer, up to one read depth of independent incoming GETs may proceed. Hits count against this allowance. The reactor checks pending mutations and queued key dependencies before looking up the value. The extra allowance ends at publication. A queued mutation still prevents a dependent GET from reading an older version.

We excluded an earlier batch because a generic fixture rule assigned 192 MiB to clean and 64 MiB to commit. Specific layouts now take precedence. The [runner](../ci/wide_trial.py) checks namespace and owner sizes before preload, and the report checks them again.

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-clean-1 | 384.0 | 870.4 | 597.0 | 133.1 | 290.8 | 0 | 191,996 | 31,999 |
| uniform-commit-1 | 258.6 | 5,783.6 | 501.2 | 105.3 | 178.7 | 0 | 191,997 | 32,000 |
| uniform-commit-2 | 324.1 | 6,561.8 | 585.7 | 129.9 | 216.6 | 0 | 191,999 | 32,000 |
| uniform-clean-2 | 21,692.4 | 31,195.1 | 22,347.8 | 21,233.7 | 584.7 | 0 | 191,965 | 31,992 |
| hot-clean-1 | 493.6 | 6,471.7 | 817.2 | 195.1 | 327.2 | 0 | 191,997 | 32,000 |
| hot-commit-1 | 306.2 | 2,551.8 | 612.4 | 109.8 | 228.1 | 0 | 191,996 | 31,999 |
| hot-commit-2 | 372.7 | 15,007.7 | 708.6 | 167.2 | 226.6 | 0 | 191,994 | 31,999 |
| hot-clean-2 | 323.1 | 2,400.3 | 566.3 | 101.6 | 262.7 | 0 | 191,996 | 32,000 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-clean-1 | 23.92 | 5.01 | 1,120 | 146,694 | 12,080 | 38,723 | 7.96× |
| uniform-commit-1 | 24.52 | 4.99 | 786 | 147,498 | 6,728 | 38,733 | 7.96× |
| uniform-commit-2 | 23.83 | 4.99 | 1,158 | 146,703 | 12,024 | 38,703 | 7.95× |
| uniform-clean-2 | 23.83 | 5.10 | 9,228 | 146,712 | 11,847 | 38,640 | 7.94× |
| hot-clean-1 | 24.21 | 5.02 | 2,124 | 146,699 | 9,270 | 55,946 | 11.19× |
| hot-commit-1 | 24.20 | 4.98 | 1,082 | 146,983 | 9,417 | 55,948 | 11.19× |
| hot-commit-2 | 25.01 | 5.00 | 1,777 | 147,515 | 2,817 | 55,845 | 11.17× |
| hot-clean-2 | 24.33 | 4.91 | 830 | 148,440 | 9,038 | 55,955 | 11.19× |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning |
|---|---:|---:|---:|---:|
| uniform-clean-1 | 12,072 | 46,041 | 79 | 0 |
| uniform-commit-1 | 763 | 33,089 | 87 | 11,379 |
| uniform-commit-2 | 838 | 34,186 | 87 | 11,859 |
| uniform-clean-2 | 13,407 | 49,313 | 87 | 0 |
| hot-clean-1 | 14,705 | 64,835 | 24 | 0 |
| hot-commit-1 | 1,877 | 51,024 | 18 | 13,193 |
| hot-commit-2 | 1,912 | 51,738 | 30 | 13,542 |
| hot-clean-2 | 14,281 | 63,223 | 21 | 0 |

### Repeat

| Case | GET P99 µs | P99.9 µs | SET P99 µs | Dispatch P99 µs | GET RTT P99 µs | Refused | In window | Good ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-clean-1 | 315.9 | 3,002.4 | 533.5 | 105.2 | 236.0 | 0 | 191,998 | 32,000 |
| uniform-commit-1 | 347.1 | 10,633.2 | 611.3 | 145.9 | 224.3 | 0 | 191,996 | 32,000 |
| uniform-commit-2 | 337,641.5 | 349,700.1 | 339,214.3 | 337,117.2 | 618.5 | 0 | 186,988 | 31,449 |
| uniform-clean-2 | 33,161.2 | 47,644.7 | 33,882.1 | 32,735.2 | 342.5 | 0 | 191,996 | 32,000 |
| hot-clean-1 | 320.0 | 769.0 | 577.5 | 102.1 | 260.6 | 0 | 191,998 | 32,000 |
| hot-commit-1 | 266.8 | 539.6 | 634.9 | 100.7 | 220.4 | 0 | 191,995 | 31,999 |
| hot-commit-2 | 259.1 | 732.2 | 572.4 | 101.1 | 206.8 | 0 | 191,997 | 31,999 |
| hot-clean-2 | 309.8 | 724.0 | 545.8 | 101.6 | 255.0 | 0 | 191,995 | 31,999 |

| Case | Server CPU s | Client CPU s | Blocked GETs | Forwarded | Pipe signals | Maintenance commits | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|
| uniform-clean-1 | 23.97 | 5.00 | 929 | 147,144 | 11,698 | 38,722 | 7.96× |
| uniform-commit-1 | 24.45 | 4.95 | 1,253 | 146,411 | 7,742 | 38,797 | 7.97× |
| uniform-commit-2 | 24.90 | 4.89 | 21,537 | 147,212 | 6,472 | 37,923 | 7.79× |
| uniform-clean-2 | 24.53 | 5.00 | 4,264 | 147,398 | 6,791 | 38,678 | 7.95× |
| hot-clean-1 | 24.30 | 4.96 | 835 | 148,200 | 8,959 | 55,967 | 11.19× |
| hot-commit-1 | 23.65 | 4.96 | 1,010 | 146,239 | 14,513 | 55,662 | 11.13× |
| hot-commit-2 | 24.17 | 5.00 | 695 | 147,893 | 10,118 | 55,896 | 11.18× |
| hot-clean-2 | 24.69 | 4.99 | 710 | 147,443 | 5,946 | 55,935 | 11.19× |

| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning |
|---|---:|---:|---:|---:|
| uniform-clean-1 | 11,852 | 45,603 | 86 | 0 |
| uniform-commit-1 | 903 | 34,063 | 88 | 11,919 |
| uniform-commit-2 | 1,764 | 40,568 | 86 | 14,945 |
| uniform-clean-2 | 12,502 | 46,667 | 114 | 0 |
| hot-clean-1 | 14,481 | 63,772 | 13 | 0 |
| hot-commit-1 | 2,199 | 53,682 | 24 | 13,786 |
| hot-commit-2 | 1,958 | 51,384 | 21 | 13,227 |
| hot-clean-2 | 14,271 | 63,427 | 17 | 0 |

Across the eight matched pairs, the commit policy reduced GET RTT P99 in seven and scheduled GET P99 in five. The best scheduled results were 258.6 µs uniform and 259.1 µs hot. In the slowest repeat, scheduled P99 reached 337.6 ms and dispatch P99 reached 337.1 ms. Only 186,988 of 192,000 operations completed in the six-second window. Keep this pass in the comparison. The origin of the pause is unresolved. The next comparison needs separate client CPUs and foreground publication timing under the commit policy.

## Recovery and limitations

All 40 valid runs accepted all 7,680,000 scheduled operations, including 1,155,120 SETs. None reached scheduled GET P99 below 250 µs. After the measured interval the runner wrote a distinct marker to one key per owner. The 28 untraced runs killed the server with SIGKILL. The 12 traced runs stopped gracefully to dump the log. On restart all 184,320 value checks passed, including the 160 markers. The target stayed alive.

The timed workload rewrites the same bytes per key. Markers check the last change on each owner but do not distinguish every historical version. The [mixed versioned tests](queue-recovery.md) check reads before and after each overwrite with both new policies. The [write-only tests](wide.md#versioned-crash-and-restore) also check interrupted groups. [Deterministic reactor tests](../tests/reactor.cpp) hold cleaner reads, exhaust the read allowance, detach a queued client, verify ordered reads behind pending and queued writes and reopen the store. Two additional randomized histories exercise caching and churn with the new modes. Physical power loss, sustained device wear and a full-scale population remain untested.

The [Redpanda scheduling experiments](redpanda.md) motivated explicit work limits and separate measurements of client backlog and owner queueing. Both modes use the shared reactor code. These four-owner timings use the native runtime. A [Seastar comparison](runtime.md) still needs dedicated hardware before any change of runtime.

## Reproduce

Run the [isolated fixture](ring.md#reproduce) by itself with at least twelve logical CPUs visible to Docker. Each series has a separate output directory. Raw traces are large. The saved JSONL files contain counts, phase totals and selected connection histories.

```sh
for series in path front resume pending pending-repeat; do
    out=$(mktemp -d)
    suite=${series%-repeat}
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh "$suite"
    python3 -B ci/path_report.py "$suite" "$out" --save "$out/$series.jsonl"
    python3 -B ci/path_report.py "$suite" "docs/results/docker-$series.jsonl"
done
python3 -B tests/path_results.py
```
