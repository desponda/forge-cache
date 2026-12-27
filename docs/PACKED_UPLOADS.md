# Pack missing chunks for segment writes

A new 64 MiB object can require hundreds of scratch reads and segment
writes even when the filesystem merges them on the way to disk. The
question here is whether combining adjacent transfers reduces owner
work, device requests or delay for other reads.

## Boundaries

The staged writer plans only the first missing instance of each chunk.
It fills the existing replay buffer in groups of at most 64 chunks and
4 MiB. Within a group it reads each contiguous scratch run into the
next free slice, skipping holes left by existing and repeated chunks.
It verifies each chunk digest before passing the group to the segment.
The segment checks the individual lengths, their sum, the buffer and
the transaction bounds before one positional write per group, subject
to short writes. It needs no additional payload buffer.

Both append and reuse of a retired extent still sync the complete set of
new bytes before publishing index entries. A failed group invalidates
the transaction. Recovery ignores unpublished bytes in retired space
and verifies the committed prefix before trimming a failed append.
The [exact repeat path](LARGE_OBJECTS.md#exact-repeats) skips scratch
entirely and is outside this experiment.

## Reproduce

Follow [the contention protocol](READ_CONTENTION.md#reproduce-the-comparison)
with its pinned driver, Linux guest, release flags and fresh device per
row. Use only `fresh` and `fresh-mixed` in the order below. Pair numbers
continue from the earlier experiment. Replace the two owner inputs with
these builds. Both predate integration with the concurrent read view.
No measurement here applies to the combined binary.

| Arm | Revision | Executable SHA-256 |
| --- | --- | --- |
| A | `ef3c2eebe66f68bffe960c0997fe6dfba7d45228` | `8a05a7bf04408a43d3b53fffd52f059aa926da6b1f4b9f00ef069353308a42c2` |
| B | `83fdde14a798070887d94c88770d105508d284bb` | `92c2a07f433dfa7d00765144f0ac4af9e3e1d5f005d6f85ee9a3fc21e1677765` |

Each trial sends eight distinct 64 MiB uploads. Mixed trials also offer
800 reads at 100/s. Each row below shows owner process read and write
calls (`syscr` and `syscw`), median upload time in milliseconds, completed
device writes, busy and weighted I/O milliseconds, lifetime peak RSS
after drain in KiB, skipped reads by busy/late slots and successful-read
p99 from the scheduled arrival in milliseconds. Process and device
deltas include drain and exclude strict reopen. Busy time and weighted
time come from the whole guest device. They can differ from host work
or client delay.

| Pair | Mode | Arm | syscr | syscw | Upload | Writes | Busy | Weighted | Peak | Skipped | p99 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5 | fresh | A | 14880 | 49159 | 256.19 | 250 | 284 | 1982 | 14840 | – | – |
| 5 | fresh | B | 8343 | 42340 | 243.87 | 250 | 228 | 1208 | 14740 | – | – |
| 6 | fresh | B | 8343 | 42504 | 250.39 | 250 | 230 | 1294 | 14696 | – | – |
| 6 | fresh | A | 14880 | 49157 | 266.73 | 250 | 334 | 2298 | 14764 | – | – |
| 7 | fresh | B | 8343 | 42316 | 236.28 | 250 | 230 | 1215 | 14768 | – | – |
| 7 | fresh | A | 14880 | 49052 | 253.14 | 250 | 299 | 2173 | 16536 | – | – |
| 8 | fresh | A | 14880 | 49258 | 256.90 | 250 | 308 | 2156 | 16396 | – | – |
| 8 | fresh | B | 8343 | 42490 | 251.02 | 250 | 234 | 1338 | 14624 | – | – |
| 5 | fresh-mixed | A | 15636 | 64046 | 264.07 | 252 | 338 | 2309 | 15216 | 4/1 | 76.08 |
| 5 | fresh-mixed | B | 9111 | 57694 | 244.57 | 250 | 226 | 1252 | 14904 | 0/0 | 53.01 |
| 6 | fresh-mixed | B | 9110 | 57340 | 247.34 | 250 | 243 | 1330 | 14972 | 0/0 | 54.98 |
| 6 | fresh-mixed | A | 15640 | 64308 | 256.67 | 250 | 321 | 2289 | 15060 | 1/0 | 70.16 |

All 96 uploads were acknowledged. Every strict reopen verified
671,350,784 bytes. All twelve trials wrote 1,056,024 sectors of 512 bytes
and recorded 34 flushes. Device writes and flushes can overlap.

In the four write-only pairs the median of the trial medians fell from
256.55 to 247.13 ms. Process read calls fell by 44% and peak RSS stayed
below 17 MiB. Device writes were exactly 250 in every write-only run.
The lower weighted time is worth checking on independent hosts under
sustained load. These data establish no reduction in device operations per
build or infrastructure cost.

Both mixed A trials failed the arrival criterion. All issued reads
succeeded, but six arrivals were skipped across the two runs. B completed
all 1,600. There is no fully successful mixed pair for a tail comparison.
Repeat on the integrated owner with a matched workload and measure
[device requests across actual builds](BAZEL_DEVICE_IO.md).
