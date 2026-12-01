# Performance

Measured on an AMD Ryzen 9 5950X (32 CPUs, 31 GB RAM, NVMe, Fedora 44) under rootless podman, on 2026-11-18, in two passes that agreed to within a few percent in memory and 25% in time. The container had `--memory=512m` with no swap. The data was marshaled records, the way a client sends them. Unless a row says otherwise, the left side was Payment records and the right side BankLine records, both as protobuf, with 18-byte keys. Their values averaged 226 bytes and compress about 1.8 times with zstd. About 93% of keys had one record on each side. A scenario's size is the key and value bytes of both sides together; the Left and Right columns show how it splits. Both sides have the same number of records, so a Payment/BankLine run puts more of its bytes on the left, where the records are larger. The data directory was on btrfs with compression turned off. Every result was checked by a streaming verifier. The full method and tables, the other profiles, and the comparison with the hash-bucket design this replaced are in [POC-RESULTS.md](POC-RESULTS.md). These figures are of `sort_merge`, the one algorithm the sidecar had then; [`sort_merge` against `hash`](#sort_merge-against-hash) measures both join algorithms on the same data.

## Throughput

| Data (left / right) | Scenario (total size, budget, `GOMEMLIMIT`) | Left side | Right side | Ingest | Seal | Classify | Ingest + Seal + Classify | Run files | Disk peak |
|---|---|---|---|---|---|---|---|---|---|
| Payment/BankLine, protobuf | 1 GiB, 128 MiB budget, `GOMEMLIMIT` unset | 2.20 M records, 585 MiB (57%) | 2.20 M records, 438 MiB (43%) | 4.7 s (216 MiB/s) | 0.02 s | 2.5 s (409 MiB/s) | 7.3 s | 10 | 1,069 MiB |
| Payment/BankLine, protobuf | 1 GiB, 128 MiB budget, `GOMEMLIMIT` 90% | 2.20 M records, 585 MiB (57%) | 2.20 M records, 438 MiB (43%) | 4.7 s (218 MiB/s) | 0.01 s | 2.7 s (374 MiB/s) | 7.4 s | 10 | 1,069 MiB |
| Payment/BankLine, protobuf | 1 GiB, 358 MiB budget (default), `GOMEMLIMIT` 90% | 2.20 M records, 585 MiB (57%) | 2.20 M records, 438 MiB (43%) | 4.8 s (213 MiB/s) | 0.10 s | 2.6 s (400 MiB/s) | 7.5 s | 4 | 1,069 MiB |
| Payment/BankLine, protobuf | 10 GiB, 128 MiB budget, `GOMEMLIMIT` unset | 21.96 M records, 5.71 GiB (57%) | 21.97 M records, 4.28 GiB (43%) | 46.9 s (218 MiB/s) | 0.03 s | 23.3 s (440 MiB/s) | 70.2 s | 92 | 10,688 MiB |
| Payment/BankLine, protobuf | 10 GiB, 128 MiB budget, `GOMEMLIMIT` 90% | 21.96 M records, 5.71 GiB (57%) | 21.97 M records, 4.28 GiB (43%) | 47.6 s (215 MiB/s) | 0.02 s | 23.7 s (432 MiB/s) | 71.2 s | 92 | 10,688 MiB |
| Payment/BankLine, protobuf | 10 GiB, 358 MiB budget (default), `GOMEMLIMIT` 90% | 21.96 M records, 5.71 GiB (57%) | 21.97 M records, 4.28 GiB (43%) | 48.0 s (213 MiB/s) | 0.55 s | 20.7 s (493 MiB/s) | 69.3 s | 32 | 10,688 MiB |
| Payment/BankLine, Avro | 10 GiB, 358 MiB budget (default), `GOMEMLIMIT` 90% | 26.57 M records, 5.88 GiB (59%) | 26.57 M records, 4.11 GiB (41%) | 53.8 s (190 MiB/s) | 0.36 s | 24.1 s (424 MiB/s) | 78.3 s | 33 | 10,777 MiB |
| Payment/BankLine, JSON | 10 GiB, 358 MiB budget (default), `GOMEMLIMIT` 90% | 10.16 M records, 5.99 GiB (60%) | 10.16 M records, 4.01 GiB (40%) | 32.1 s (319 MiB/s) | 0.13 s | 17.9 s (572 MiB/s) | 50.1 s | 31 | 10,450 MiB |
| CardSettlement, protobuf | 10 GiB, 358 MiB budget (default), `GOMEMLIMIT` 90% | 33.17 M records, 5.00 GiB (50%) | 33.17 M records, 5.00 GiB (50%) | 59.1 s (173 MiB/s) | 0.39 s | 24.1 s (425 MiB/s) | 83.6 s | 34 | 10,935 MiB |
| Envelope, protobuf | 10 GiB, 358 MiB budget (default), `GOMEMLIMIT` 90% | 8.95 M records, 5.00 GiB (50%) | 8.95 M records, 5.00 GiB (50%) | 28.8 s (355 MiB/s) | 0.06 s | 17.6 s (583 MiB/s) | 46.5 s | 31 | 10,430 MiB |
| Tiny, protobuf | 275 MiB, 128 MiB budget, `GOMEMLIMIT` unset | 3.49 M records, 138 MiB (50%) | 3.49 M records, 138 MiB (50%) | 2.1 s (132 MiB/s) | 0.21 s | 2.2 s (124 MiB/s) | 4.5 s | 4 | 342 MiB |
| Tiny, protobuf | 275 MiB, 128 MiB budget, `GOMEMLIMIT` 90% | 3.49 M records, 138 MiB (50%) | 3.49 M records, 138 MiB (50%) | 2.1 s (130 MiB/s) | 0.23 s | 2.1 s (129 MiB/s) | 4.5 s | 4 | 342 MiB |
| Old generator, 1000-byte values | 10 GiB, 358 MiB budget (default), `GOMEMLIMIT` 90% | 5.25 M records, 4.97 GiB (50%) | 5.25 M records, 4.97 GiB (50%) | 21.2 s (481 MiB/s) | 0.15 s | 11.4 s (893 MiB/s) | 32.7 s | 30 | 10,287 MiB |

Times are wall-clock as the client saw them, and throughput is the key and value bytes sent over that time. CreateRun and DeleteRun weren't timed. The client generated the data and verified every result on the same machine, and the Classify time includes that verification, so these times are upper bounds for the sidecar.

- **Against the hash-bucket design,** on the same data and machine, ingest plus join took 13 to 32% less time at 10 GiB. Ingest took 16 to 42% less, most where the bucket design spilled most often (70.7 s against 46.9 s at 10 GiB under 128 MiB), except at 1 GiB under the default budget, which is only three budgets of data and took the same time. The join took about as long, within the noise. Files went from 149,652 to 92 at 10 GiB under 128 MiB, and from about 50,000 to about 32 at the default budget.
- **Seal now writes** what a spilled run still holds as its last file: at most 0.55 s here. No run had enough files for Seal to merge any.
- **The budget barely changed the time,** only the number of files: about one per 0.9 budgets of data.
- **Smaller records cost more per byte.** The join ran at 1.0 to 2.8 M records/s for the realistic profiles. With Tiny records of 41 bytes of key and value, the cost per record dominates, at about 3.2 M records/s.
- **The sidecar doesn't compress its run files,** and the data directory here didn't either, so the disk peak is the space they took: 1.02 to 1.07 times the key and value bytes, and 1.24 times for Tiny records. Every byte is on disk by Seal, and a Classify writes nothing.

In a real pipeline, reading the source can overlap with Ingest, and processing results can overlap with Classify, because both stream in batches. Each step then takes about as long as the slower of the two sides.

## Memory

| Scenario | Budget | Pool peak | Peak RSS (VmHWM) | RSS / container limit |
|---|---|---|---|---|
| 1 GiB, 128 MiB budget, `GOMEMLIMIT` unset | 128 MiB | 127.7 MiB | 317 MiB | 62% |
| 10 GiB, 128 MiB budget, `GOMEMLIMIT` unset | 128 MiB | 128.0 MiB | 366 MiB | 72% |
| 1 GiB, default budget, `GOMEMLIMIT` unset | 358 MiB | **OOM-killed 1.7 s into ingest** | | |
| 10 GiB, default budget, `GOMEMLIMIT` unset | 358 MiB | **OOM-killed 1.9 s into ingest** | | |
| 1 GiB, default budget, `GOMEMLIMIT` 90% | 358 MiB | 358.4 MiB | 465 MiB | 91% |
| 10 GiB, default budget, `GOMEMLIMIT` 90% | 358 MiB | 358.4 MiB | 462 MiB | 90% |

- **The reservation accounting holds.** The pool's peak reached the budget in every run and never went over it.
- **Go's garbage collector is the gap.** With `GOMEMLIMIT` unset, the peak resident set was 2.3 to 2.9 times the pool peak. That is the GC's default heap headroom (`GOGC=100`), and it makes the proposal's default budget of 70% of the container limit unworkable. The design doesn't change this; the bucket design measured the same.
- **`GOMEMLIMIT` at 90% of the limit closes the gap,** with no measurable loss of throughput. The runtime holds the process at about the soft limit, and about 9% of the container is left for stacks, the binary and gRPC buffers. Every default-budget run with it completed, for every profile and encoding, at 90 to 91% of the container limit. The POC doesn't set `GOMEMLIMIT` itself.
- **The join holds read buffers, not the data:** 63 MiB for 92 files at 10 GiB under 128 MiB, and 30 to 34 MiB for about 32 files at the default budget, with 4 workers.
- **Backpressure works.** A client reading at 5 MiB/s pulled 1.1 GiB of results from a 256 MiB container with a 64 MiB budget, over 3 min 40 s. The container was never OOM-killed, and the pool peaked within the budget.

## `sort_merge` against `hash`

Measured on the same machine as above, on 2026-12-01: Linux 7.3.6 (Fedora 44), rootless podman 5.8.9, Go 1.27.0, the image `venn-sidecar:dev` (image ID `6e9888af75cd`) built by `make image` from the change that added this section, on `4635b32`, the same 512 MiB container without swap, and a new data directory on btrfs with compression turned off (`chattr +m`). `TestMeasure` ran every scenario above once per algorithm, `sort_merge` and then `hash`, each with its default settings (`hash`'s `memory_percent` is 50), one right after the other on the same data. It also ran three scenarios small enough to fit the default budget, so that `hash` could run as `hash`, three times each. Every result of both algorithms was checked by the same streaming verifier, and both gave the same results everywhere.

**Runs that fit the default budget** of 358 MiB, whose half, 179 MiB, is `hash`'s share. The figures are the range over three passes:

| Data (left / right) | Size | Algorithm | Ran as | Ingest | Seal | Classify | Ingest + Seal + Classify | Pool peak | Peak RSS (VmHWM) |
|---|---|---|---|---|---|---|---|---|---|
| Payment/BankLine, protobuf | 128 MiB | `sort_merge` | `sort_merge` | 0.37 to 0.40 s | 0.00 s | 0.32 to 0.34 s | 0.70 to 0.72 s | 179 to 181 MiB | 278 to 313 MiB |
| Payment/BankLine, protobuf | 128 MiB | `hash` | `hash`: needs 154 MiB of its 179 | 0.37 to 0.38 s | 0.08 to 0.09 s | 0.36 to 0.41 s | 0.81 to 0.88 s | 265 to 266 MiB | 354 to 357 MiB |
| Payment/BankLine, protobuf | 256 MiB | `sort_merge` | `sort_merge` | 0.74 to 0.75 s | 0.00 s | 0.66 to 0.70 s | 1.41 to 1.45 s | 321 to 323 MiB | 442 to 444 MiB |
| Payment/BankLine, protobuf | 256 MiB | `hash` | `sort_merge`: fell back at Seal, needing 303 MiB | 0.76 to 0.77 s | 0.25 to 0.26 s | 0.64 to 0.68 s | 1.65 to 1.70 s | 330 to 331 MiB | 445 to 457 MiB |
| Tiny, protobuf | 64 MiB | `sort_merge` | `sort_merge` | 0.22 to 0.23 s | 0.00 to 0.01 s | 0.50 to 0.59 s | 0.73 to 0.82 s | 142 to 143 MiB | 281 to 293 MiB |
| Tiny, protobuf | 64 MiB | `hash` | `hash`: needs 136 MiB of its 179 | 0.22 s | 0.29 to 0.30 s | 0.67 to 0.71 s | 1.18 to 1.22 s | 273 to 276 MiB | 422 to 441 MiB |

**Runs larger than the budget**, the scenarios of [Throughput](#throughput), in one pass. On every one `hash` fell back at Ingest, so the rest of its run was `sort_merge`'s:

| Data (left / right) | Scenario (total size, budget, `GOMEMLIMIT`) | `sort_merge`: Ingest / Seal / Classify | `sort_merge`: total | `hash`, fallen back: Ingest / Seal / Classify | `hash`: total | Difference |
|---|---|---|---|---|---|---|
| Payment/BankLine, protobuf | 1 GiB, 128 MiB budget, `GOMEMLIMIT` unset | 4.7 / 0.02 / 2.6 s | 7.3 s | 4.6 / 0.29 / 2.4 s | 7.3 s | 0% |
| Payment/BankLine, protobuf | 1 GiB, 128 MiB budget, `GOMEMLIMIT` 90% | 4.7 / 0.02 / 2.3 s | 7.0 s | 4.7 / 0.30 / 2.2 s | 7.2 s | +3% |
| Payment/BankLine, protobuf | 1 GiB, default budget, `GOMEMLIMIT` 90% | 4.7 / 0.11 / 2.2 s | 7.0 s | 4.4 / 0.95 / 2.6 s | 8.0 s | +15% |
| Payment/BankLine, protobuf | 10 GiB, 128 MiB budget, `GOMEMLIMIT` unset | 51.6 / 0.05 / 23.1 s | 74.8 s | 47.3 / 0.34 / 21.6 s | 69.2 s | −7% |
| Payment/BankLine, protobuf | 10 GiB, 128 MiB budget, `GOMEMLIMIT` 90% | 47.7 / 0.06 / 21.3 s | 69.0 s | 47.0 / 0.36 / 19.9 s | 67.2 s | −3% |
| Payment/BankLine, protobuf | 10 GiB, default budget, `GOMEMLIMIT` 90% | 49.6 / 0.02 / 21.2 s | 70.8 s | 48.2 / 0.85 / 20.3 s | 69.4 s | −2% |
| Payment/BankLine, Avro | 10 GiB, default budget, `GOMEMLIMIT` 90% | 54.4 / 0.44 / 24.3 s | 79.1 s | 55.1 / 0.68 / 23.2 s | 79.0 s | 0% |
| Payment/BankLine, JSON | 10 GiB, default budget, `GOMEMLIMIT` 90% | 32.0 / 0.16 / 17.7 s | 49.9 s | 31.8 / 0.87 / 16.0 s | 48.7 s | −2% |
| CardSettlement, protobuf | 10 GiB, default budget, `GOMEMLIMIT` 90% | 58.6 / 0.49 / 25.9 s | 85.0 s | 59.3 / 0.49 / 24.2 s | 83.9 s | −1% |
| Envelope, protobuf | 10 GiB, default budget, `GOMEMLIMIT` 90% | 29.0 / 0.08 / 13.9 s | 43.0 s | 28.9 / 0.73 / 13.1 s | 42.7 s | −1% |
| Tiny, protobuf | 275 MiB, 128 MiB budget, `GOMEMLIMIT` unset | 2.2 / 0.23 / 2.0 s | 4.4 s | 2.3 / 0.24 / 2.1 s | 4.6 s | +4% |
| Tiny, protobuf | 275 MiB, 128 MiB budget, `GOMEMLIMIT` 90% | 2.1 / 0.24 / 2.3 s | 4.6 s | 2.3 / 0.24 / 2.2 s | 4.7 s | +1% |
| Old generator, 1000-byte values | 10 GiB, default budget, `GOMEMLIMIT` 90% | 22.0 / 0.16 / 11.5 s | 33.6 s | 21.6 / 0.38 / 12.6 s | 34.7 s | +3% |

The difference is of the totals before rounding. Both algorithms were OOM-killed, 1.0 to 1.3 s into ingest, in the two default-budget scenarios without `GOMEMLIMIT`, as `sort_merge` was in [Memory](#memory). The run files, disk peak and pool peak were the same for both, but for one run file more after some of `hash`'s fallbacks.

- **`hash` fits only runs about the size of its share.** It holds the smaller side in a table, and, until each key is emitted, every value of the larger side whose key is on both sides, so what it needs is about the run's matched data, not the smaller side. It needed 1.2 times the key and value bytes for Payment/BankLine and 2.1 times for Tiny records. At 128 MiB that fit its 179 MiB share; at 256 MiB the probe pass measured 303 MiB and the run fell back at Seal. Every larger run fell back at Ingest, at a spill that showed the smaller side alone outgrowing the share: the report's estimate of `hash`'s need for the 10 GiB Payment/BankLine run was 11.6 GiB, against `sort_merge`'s 111 MiB.
- **Where `hash` ran as `hash`, it was slower and held more.** Ingest took the same time, since the client sets its pace. Seal's probe pass added 0.08 s at 128 MiB and 0.3 s for 1.6 M Tiny records, and the Classify took 0.02 to 0.2 s more. The pool's peak was the run's blocks and what the probe pass measured, about 1.5 to 1.9 times `sort_merge`'s, and the peak resident set 1.1 to 1.6 times. A run in memory doesn't show what `hash` saves, the sort of a run that spills, and a run that spills doesn't fit.
- **A fallback costs little.** After a fallback at Ingest the run is `sort_merge`'s, and took within the noise of these runs of `sort_merge` itself, −7% to +15%. Its Seal took as long or longer, 0.24 to 0.95 s against 0.02 to 0.49 s, converting the unsorted files it wrote before it fell back into sorted runs. A fallback at Seal cost the probe pass and the sort, 0.25 s at 256 MiB, and the Classify took as long as `sort_merge`'s.

To reproduce them, see [development.md](development.md#reproducing-the-measurements).

## What measuring costs

Gathering the data shape at Ingest ([proposal v2](proposal/v2/metrics.md#data-shape), [open question 5](proposal/v2/open-questions.md#5-the-cost-of-measuring-at-ingest)) costs about **8 ns per record** on the smallest records of a run of many keys, within the proposal's budget of 10 to 15 ns. It costs about **16 ns** where every record is of a key in the key sample, its worst case: at the top of the budget, or a little over it. Both are on the smallest records, where the share is largest. It covers the whole data shape: each side's totals, log2 size classes of keys and values, order breaks, arrival, the key sample and the hash ranges. The POC gathers on every record.

What the key sample costs depends on how many records pass its cutoff. Each record costs a comparison of its hash with the cutoff, and an add to its hash range. A record that passes is added to the sample, a message's at a time under one lock, which looks its key up in a table. In a run of many keys the sample fills with its first 1,024 distinct keys, and then fewer and fewer records pass: once D distinct keys have arrived, about 1,024 in every D. In a run of fewer than 1,024 keys, every record passes.

`BenchmarkIngest_smallest_records` in `poc/internal/run` appends messages of 1,000 records of an empty value to one stream, with the data shape gathered (`shape`) and counting only what v1 counted (`v1`), starting a new run every 4 M records so that the run stays in memory. Its keys are 1 byte, 256 of them, so the sample counts every record; or 8 bytes, each distinct, so the sample is full and few records pass its cutoff. Both variants hash every key once, which is v1's cost already. On the machine above, with `-cpu 1 -benchtime 20000x -count 12`, on 2026-12-01:

| Keys | `v1`, ns per record | `shape`, ns per record | Difference |
|---|---|---|---|
| 1 byte, 256 of them | 169.3 ± 2% | 185.6 ± 6% | 16.3 ns, 10% |
| 8 bytes, all distinct | 88.89 ± 0% | 96.75 ± 0% | 7.9 ns, 9% |

Each figure is benchstat's median and its 95% interval. The 1-byte keys' `shape` interval is about ±11 ns, so their difference is a rough figure; the 8-byte keys' intervals are tight. The 1-byte keys cost more per record in both variants because a block of many records of one key takes longer to sort. Before the key sample and the hash ranges, the 1-byte keys' difference was 6 to 10 ns. The benchmark leaves out gRPC's decoding of the message, which a real Ingest also pays per record, so the share of a real Ingest is smaller. Run it with:

```sh
cd poc && go test ./internal/run -run '^$' -bench BenchmarkIngest_smallest_records -benchtime 20000x -count 12 -cpu 1
```
