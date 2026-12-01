# Metrics

Part of [Proposal v2](README.md), a draft.

What v2 measures, and how. The measurements serve two decisions, made per workload:

1. **Which algorithm**, including algorithms not built yet. A workload's runs under any one algorithm should be enough to tell whether another would fit, and what it would save or cost.
2. **Which settings, and which container.** The algorithm's settings ([API](api.md)), and what sizes the container: the memory budget and limit, CPUs and `VENN_JOIN_PARALLELISM`, `VENN_MAX_RUNS`, the spill codec, and the volume's size and storage class, which may be a network volume or NFS.

---

## Two tiers

- **The run report** holds each run's figures together. It is returned to the client in SealRunResponse and in the last ClassifyResponse of a Classify that ends `OK`, and logged with the run ID ([Run report](run-report.md)). Decisions about a workload are made from reports, for three reasons. Whether `hash` would fit a run needs several of that run's figures at once, which separate histograms lose. A run's settings can't be metric attributes, because their values are unbounded. And a client's experiment needs each run's figures beside the arm it assigned, even for a sidecar that was killed before it exported its metrics ([Experiments](experiments.md)).
- **Fleet metrics**, in this document, add runs up for dashboards, alerts and capacity: what runs cost by algorithm and workload, how often they fall back or fail, and how full the sidecars are.

Both tiers measure the same things in the same way.

## What makes a measurement comparable

- **It is recorded for every run, whatever its algorithm.** Data shape is gathered by the run manager (`internal/run`) as Ingest hands records to the algorithm, before any algorithm has stored them, and summarised at Seal. Results are counted at Classify, where every algorithm returns the same results ([Guarantees](guarantees.md#guarantees), point 1).
- **It is in units every algorithm shares:** records, keys, bytes, IO operations and their sizes, and seconds of compute and of waiting, by phase. An algorithm's own mechanics, such as sorting a block or building a table, are [diagnostics](#diagnostics), kept under `venn.sort_merge.` and `venn.hash.`. No comparison between algorithms is made in them, but one algorithm's diagnostics can estimate another's cost: `sort_merge`'s sort time is what `hash` would save at Ingest.
- **Each run estimates every algorithm.** At Seal, the sidecar works out from the run's data shape what each algorithm would need against what it would get ([Estimates](#estimates)). That is how runs under `sort_merge` tell whether `hash` would fit.

## Conventions

- **OpenTelemetry,** which the POC already exports (`VENN_METRICS_EXPORTER`), not the Prometheus endpoint of [v1 §14](../../PROPOSAL.md#14-observability) ([PLAN.md §2](../../PLAN.md#2-deviations-from-the-proposal)). Metric names are lowercase and dotted, under `venn.`, and follow OpenTelemetry's semantic conventions where one exists, such as `disk.io.direction`. Mimir translates them for PromQL ([#6](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/6)).
- **Units** are UCUM, as OpenTelemetry uses them: `s`, `By`, and counts in braces, such as `{record}`.
- **Run attributes.** `venn.join.algorithm` is the algorithm CreateRun named, so it never changes during a run, and `venn.workload` is the client's label ([The workload label](workload.md)). Every metric about a run carries both. Histograms recorded once per run, at Seal or at the run's end, also carry two attributes that are final by then: `venn.join.fallback` (`true` if the run fell back, [the fallback rule](fallback.md#the-fallback-rule)) and `venn.run.budget_ratio`, the run's data over the memory budget (`under_1`, `1_to_10`, `10_to_100` or `over_100`). Counters added to during a run carry neither, since one run would otherwise be split across their values.
- **A run's end**, for the fleet metrics, is the end of its first Classify that ends `OK`, so that a run counts once however often it is classified. `venn.run.ended` counts every run when it is deleted, by outcome, including the runs that never get there ([Runs, fallbacks and errors](#runs-fallbacks-and-errors)).
- **Settings are never attributes,** and neither is the run ID: either would make a series per run. The run report carries both.
- **No instrument call per record.** Work done per record goes into plain counters and small sketches local to an Ingest stream or a join worker. They are flushed into instruments once per message, block, file, task, spill, stream or run.
- **One hash per record.** The run manager hashes each key once, with v1's XXH3, and passes the hash to the algorithm's `Append` ([Engine interface](engine.md)), so gathering data shape doesn't hash a key a second time.
- **Series per pod.** The exporter adds the sidecar's resource attributes, such as its pod. Where each pod runs one reconciliation, as a Kubernetes Job with the sidecar beside it would, those attributes bring back about one set of series per run. The sidecar aggregates nothing itself. Whether to add the metrics up across sidecars is for #6's stack ([open question 8](open-questions.md#8-aggregating-metrics-across-sidecars)).
- **Histogram buckets** are explicit, one set per unit, so that any backend keeps them ([open question 3](open-questions.md#3-histogram-buckets)):
  - seconds, and costs in `s/GiBy`: from 1 ms to about 70 minutes, doubling (23 boundaries);
  - bytes: from 1 KiB to 1 TiB, by factors of 4 (16);
  - byte-seconds: from 1 KiB·s to 1 PiB·s, by factors of 4 (21);
  - counts: from 1 to about 4 billion, by factors of 4 (17);
  - ratios (`1`): from 1/8 to 8, doubling (7).

---

## Data shape

Gathered on each Ingest stream as records arrive, merged when the stream commits, and summarised at Seal. Runs that fail before Seal record only the metrics recorded per stream.

- **Totals per side:** records, key bytes and value bytes. The run manager already counts each side's records and empty keys, and adds the bytes.
- **Size classes:** keys and values per side, counted in log2 size classes, from 0 bytes up. This is under 1 KiB of counters per stream.
- **A sample of keys.** The run keeps the 1,024 distinct non-empty keys with the smallest hashes, a *bottom-k* sample. For each sampled key it counts, per side, records and value bytes, and keeps the key's length.
  - The cutoff only falls as smaller hashes arrive, so a key still in the sample at Seal had every one of its records counted.
  - The sample is uniform over distinct keys. It estimates the distinct keys on each side and on both to about ±3%, records per key, and the sizes of the `Match`es a key on both sides makes.
  - Per record, it costs one comparison of the hash with the cutoff. Only the roughly 11,000 admissions of a 22-million-key run take a lock. It holds about 64 KiB, reserved from the pool with the run's first Ingest message, where v1 can already fail for memory, so CreateRun still can't ([open question 4](open-questions.md#4-the-key-samples-size)).
  - A bottom-k sample is preferred to HyperLogLog. HyperLogLog counts distinct keys as well, but estimates the keys on both sides only by subtraction, which is poor when one-sided keys are few.
- **Hash ranges:** each side's bytes in 1,024 ranges of the hash, 16 KiB per stream. They give the size of every partition at any power-of-two partition count up to 1,024, and so the skew a Grace hash join, or a plan of tasks by fence, would meet.
- **Order:** on each stream and side, the records whose key sorts before the previous key's, in unsigned byte order, the order `presorted_merge` needs ([Later candidates](algorithms.md#later-candidates)).
- **Arrival:** streams, the most open at once, message sizes, and the share of bytes that arrived while both sides were still arriving.

Each stream's sketches, about 17 KiB, are reserved from the pool when the stream opens, so the memory they take stays within the budget however many streams a run has. All of it should cost about 10 to 15 ns per record, about 1 to 2% of ingest, on top of the hash v1 already computes. It is measured before it ships, on the smallest records, where its share is largest ([open question 5](open-questions.md#5-the-cost-of-measuring-at-ingest)).

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.data.records` | Histogram | `{record}` | `venn.side`; `venn.side.smaller`: `true` for the side with fewer bytes, the left on a tie | At Seal | Records per side: table entries, and cost per record. Records and bytes together give record size, against which cost per GiB must be read |
| `venn.data.bytes` | Histogram | `By` | `venn.side`, `venn.side.smaller`; `venn.data.part`: `key`, `value` | At Seal | The smaller side's size, which `hash` must hold; keys against values, for storing them apart; disk |
| `venn.data.keys` | Histogram | `{key}` | `venn.region`: `left_only`, `right_only`, `both` | At Seal, estimated from the sample | Distinct keys, and how many are on both sides: table size, and the values `hash` must hold |
| `venn.data.records_per_key` | Histogram | `{record}` | `venn.side` | At Seal: once per sampled key and side, 0 included | Duplicate keys; the one-sided share |
| `venn.data.match.size` | Histogram | `By` | | At Seal: once per sampled key on both sides | `Match` sizes against `VENN_MAX_MATCH_BYTES`; the values `hash` holds per key |
| `venn.data.key.size` | Histogram | `By` | | At Seal: once per sampled key | The cost of comparing keys and of a table entry; storing keys apart |
| `venn.data.sizes` | Counter | `{record}` | `venn.side`, `venn.data.part`; `venn.size.class`: a log2 class | At the end of each stream | Key lengths, and values larger than a read buffer or a block; storing keys apart; the codec |
| `venn.data.partition.skew` | Histogram | `1` | `venn.side`; `venn.partitions`: `64`, `256`, `1024` | At Seal: the largest partition's bytes over the mean | A Grace hash join's partition count; how evenly tasks divide the work |
| `venn.data.order.breaks` | Histogram | `{record}` | `venn.side`; `venn.scope`: `stream`, `run` | At the end of each stream, and the run's total at Seal | Whether input arrives sorted: `presorted_merge` applies to a run whose total is 0 |
| `venn.ingest.streams` | Histogram | `{stream}` | `venn.stat`: `total`, `max_concurrent` | At Seal | How runs arrive; `presorted_merge`'s merge, which has a sequence per stream and side |
| `venn.ingest.sides.overlap` | Histogram | `1` | | At Seal: the share of bytes that arrived while both sides were arriving | Whether the sides arrive one after the other, so that a build side could be known early |
| `venn.ingest.message.size` | Histogram | `By` | `venn.side` | Each Ingest message | `VENN_MAX_RECV_MESSAGE_BYTES`; the cost per message |

## Estimates

At Seal, from the run's data shape, the sidecar estimates the memory each algorithm would need for this run, in bytes. The [run report](run-report.md) carries the bytes, with the budget, so that a client can judge them against any budget or share. The fleet metric divides them by what each algorithm gets with its default settings: below 1, it fits.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.estimate.fit` | Histogram | `1` | `venn.estimate.algorithm`: `sort_merge`, `hash`, `grace`; `venn.partitions` for `grace`: `64`, `256`, `1024` | At Seal, for every run | Whether another algorithm, with its defaults, would fit this workload's runs, from runs under any algorithm |

- **`hash`:** what a `hash` Classify would hold ([The table](hash.md#the-table)): the smaller side's blocks, 4 bytes per record of the smaller side, 53 bytes per distinct key of the smaller side, 24 bytes plus the value for each record of the larger side whose key is on both sides, and the workers' buffers. The distinct keys, and the larger side's records and bytes in keys on both sides, are estimated from the sample; the rest is exact. Its default share is half the budget.
- **`grace`:** the same, for the largest of P partitions, from the hash ranges.
- **`sort_merge`:** the budget its join needs to run at full speed, `sqrt(0.3 MiB × workers × data)` ([v1 §8.4](../../PROPOSAL.md#84-join-planning)), against the whole budget. Above 1, its Classify calls run with smaller buffers or fewer workers.
- **`presorted_merge`** needs no estimate: it applies when the run's order breaks are 0.

Each estimate is checked against what the algorithm measures when it runs. On a `hash` run, the report's diagnostics carry the probe pass's measured need beside the estimate, and the fleet has `venn.hash.need`. On every run, the exact figures counted at Classify check the sample's ([Results](#results)).

## Time

Each goroutine adds to plain counters at the boundaries of what it does, and they are flushed at the end of each stream, spill, Seal and Classify task.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.time` | Counter | `s` | `venn.phase`: `ingest`, `seal`, `classify`; `venn.activity`: `compute`, `disk_read`, `disk_write`, `codec`, `client`, `memory_wait`, `queue`; `venn.memory.wait.cause` for `memory_wait`: `own_spill`, `other_spill` | As above | Where every algorithm's time goes, in the same terms. Its sum over wall time is the parallelism a phase got. A high `client` share means the client is the limit and more workers won't help. `memory_wait` and `queue` are interference from other runs |

- **`compute`** is the time spent copying, hashing, sorting, merging, building, probing and emitting. It is timed by the clock, so it includes time a goroutine spent ready to run but waiting for a CPU: read it beside `go.schedule.duration` and the container's CPU throttling ([Sidecar-wide](#sidecar-wide-and-what-comes-from-the-platform)).
- **`disk_read`** and **`disk_write`** are the time inside read and write calls, and **`codec`** the time compressing and decompressing.
- **`client`** is the time Ingest waits for the client's next message, and the time a Classify waits to send.
- **`memory_wait`** is the time waiting for a reservation from the pool. When a reservation doesn't fit, the pool drops idle blocks, then spills runs, largest first, until it is below 80% of the budget, on the goroutine whose reservation didn't fit (`internal/mem`). One reservation can spill several runs, and a run can wait while other runs' spills are written. The cause says whether the spills were its own or other runs'. The time a reservation spends spilling its own run is that run's work, which the spill counts under its activities, and isn't a wait.
- **`queue`** is the time a spill waits for the sidecar's one write buffer, which every spill writes through (`internal/run`). The POC's spill time, as "run sealed" logs it, starts after that wait; `queue` times the wait itself.
- **`compute`** isn't timed apart: it is what is left of the goroutines' time on the run once the other activities are taken out, so that a phase on one goroutine adds up to its wall time. A spill another run's reservation made counts as the spilled run's time beside its goroutines'.

## Disk and IO

A thin layer in `internal/spill` counts and times each read and write call, and each file created, opened, removed or truncated.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.disk.io` | Counter | `By` | `venn.phase`; `disk.io.direction`: `read`, `write` | When a file is closed, and at the end of each task | Over the data: how often an algorithm writes and reads the data. With the time, throughput |
| `venn.disk.operations` | Counter | `{operation}` | `venn.phase`, `disk.io.direction`; `venn.io.size`: a log2 class from 4 KiB to 1 MiB and above; `venn.io.pattern`: `sequential` when the call continues where the last one on its file ended, `random` otherwise | The same | Operations per second against bytes per second; the sizes of reads, which a read buffer sets |
| `venn.disk.operation_time` | Counter | `s` | `venn.phase`, `disk.io.direction`, `venn.io.size` | The same: time inside the calls | Latency by size. If it stays flat as sizes grow, the volume is limited by operations or latency, as a network volume is. If it grows with size, by throughput |
| `venn.fs.operations` | Counter | `{operation}` | `venn.phase`; `venn.fs.operation`: `create`, `open`, `remove`, `truncate` | Each call | Round trips to the file server on NFS |
| `venn.fs.operation_time` | Counter | `s` | The same | Each call | Their latency |
| `venn.disk.read_streams` | Histogram | `{stream}` | `venn.phase` | Once per Seal and Classify, when planned | The files read at once: files times workers for `sort_merge`, workers for `hash`. It drives read memory and the operations a volume must serve |

**Reads go through the page cache.** The sidecar writes its files directly where it can, but reads them through the page cache, advising random access (`internal/spill`). `venn.disk.io` counts the bytes it asked for, not those the device served. With the device's reads from the platform ([below](#sidecar-wide-and-what-comes-from-the-platform)), one minus their ratio is the share the page cache served, which is what a design that stores keys and values apart depends on.

**The data directory** is described once, at startup, by resource attributes. `venn.data_dir.fs_type` is the file system, from `statfs`: `nfs`, `ext4`, `xfs`, `btrfs`, `overlay`, `fuse` and so on. `venn.data_dir.direct_io` says whether it accepts direct writes. Today the sidecar finds that out per file, when a direct write fails, so the startup check of the directory, which now only creates and removes a file, is extended to try one.

## Codec

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.codec.bytes` | Counter | `By` | `venn.spill.codec`: `s2`, `zstd`; `venn.codec.stage`: `in`, `out`; `venn.codec.trial`: `true`, `false` | Each block, flushed per file | The ratio a codec achieves, or, as a trial, would achieve |
| `venn.codec.time` | Counter | `s` | `venn.spill.codec`; `venn.codec.op`: `encode`, `decode`; `venn.codec.trial` | The same | The CPU a codec costs |

**A trial on runs without a codec.** With `VENN_SPILL_CODEC=none`, a spill also compresses one block in 64 with `s2`, and one in 256 with `zstd` where the budget meets `zstd`'s floor, and discards the output. The trial was estimated to cost about 1 to 1.5% of a spill's CPU; it measured 3.5 to 4% on a fast machine, where a spill merges and writes at 800 MiB/s ([SPILL_COMPRESSION.md](../../SPILL_COMPRESSION.md#the-codec-trials-cost)). It says what a codec would achieve on this workload's data without turning one on. A codec pays when the IO time it saves, the bytes times one minus the ratio, over the volume's throughput, exceeds the CPU it adds to a spill, which stalls the run's streams ([SPILL_COMPRESSION.md](../../SPILL_COMPRESSION.md)).

## Memory, disk and other runs

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.memory.spills` | Counter | `{spill}` | `venn.join.algorithm` of the run spilled; `venn.spill.trigger`: `own` (its own reservation), `other` (another run's), `seal`, `classify`; `venn.spill.trigger_algorithm`: the algorithm of the run whose reservation caused it | Each spill | Which runs make which spill: interference between the arms of an experiment |
| `venn.classify.memory.granted` | Histogram | `1` | Run attributes | Each Classify, when planned: the memory it was granted over the memory it wanted, what it would have planned if no other run held memory | How often other runs leave a Classify short |
| `venn.run.memory.peak` | Histogram | `By` | Run attributes | At the run's end: the most the run had reserved at once | The memory budget, and `VENN_MAX_RUNS` |
| `venn.run.memory.usage` | Histogram | `By.s` | Run attributes | At the run's end: what the run had reserved, summed over time | How many runs a pool can hold at once |
| `venn.run.disk.peak` | Histogram | `By` | Run attributes | At the run's end: the most the run's files held at once | The volume's size. A `hash` run that converts at Seal writes its data twice |
| `venn.run.concurrency` | Histogram | `{run}` | Run attributes, `venn.phase` | At the run's end: the mean number of other runs active during each phase, weighted by time | Grouping runs by load in a comparison; `VENN_MAX_RUNS` |

**Each run keeps its own account.** The pool keeps one peak for the whole sidecar. A per-run account, a thin wrapper that passes reservations to the pool and counts the run's own, is given to the run's storage and to its Classify calls. Its disk is counted the same way. The "classify finished" log record reports the run's own peaks, no longer the pool's and the disk's since the process started, and no longer the Go runtime's, which the runtime's own metrics cover. A run is active from its creation to its deletion, since it holds memory and files and may be spilled throughout.

## Results

Every algorithm's emitter counts its results through one shared counter, before the request's region filter, so the counts don't depend on the filter. Every algorithm returns the same results, so these are exact and the same whatever the algorithm. Whether a Classify ends `OK` is known only at its end, so each Classify keeps its own counts, and they are recorded once, at the end of the run's first Classify that ends `OK`. A Classify that fails records nothing, and its counts never add to the next's. `venn.classify.sent` is the exception: it counts what every Classify sends, flushed per task.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.classify.records` | Counter | `{record}` | `venn.side`; `venn.region`: `left_only`, `right_only`, `both` | As above | How much of each side matches, exactly |
| `venn.classify.bytes` | Counter | `By` | `venn.side`, `venn.region` | As above | The value bytes of each side in `Match`es: exactly what `hash` would hold. It checks the estimates |
| `venn.classify.matches` | Counter | `{match}` | | As above | Distinct keys on both sides, exactly |
| `venn.classify.match.max` | Histogram | `By` | Run attributes | At the end of the Classify: its largest `Match` | Hot keys, `VENN_MAX_MATCH_BYTES`, and the largest key a Grace partition must hold. The key sample can miss the largest |
| `venn.classify.sent` | Counter | `By` | | Each batch of every Classify, flushed per task | What the client takes; `VENN_OUTPUT_BATCH_BYTES` |

## Outcome per run

Recorded at the run's end, with every run attribute. The raw values let a comparison add runs up, as total seconds over total GiB. `venn.run.cost` divides each run's times by its data instead, so that each run is one sample of cost per GiB. A small run's fixed costs make its cost per GiB large, so it should be compared within one `venn.run.budget_ratio`, and runs of very different record sizes shouldn't be compared by GiB at all.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.run.data` | Histogram | `By` | | The key and value bytes of both sides | Run size; the sizing rule applied to its 95th percentile (#6). The denominator of every cost per GiB |
| `venn.run.duration` | Histogram | `s` | `venn.phase` | `ingest`: from the first Ingest message to the end of the last stream. `seal`: the SealRun that sealed the run. `classify`: its first `OK` Classify | Wall time |
| `venn.run.compute` | Histogram | `s` | `venn.phase` | The run's `compute` time ([Time](#time)) in each phase | CPU, which Go can't measure per run while runs overlap |
| `venn.run.cost` | Histogram | `s/GiBy` | `venn.phase`; `venn.cost.kind`: `wall`, `compute` | Each phase's wall or compute time over the run's data | One sample per run of cost per GiB, for comparisons with confidence intervals |
| `venn.run.io` | Histogram | `By` | `disk.io.direction` | Bytes the run read and wrote, in every phase | Over `venn.run.data`: 1 is the data written once. `hash`'s second read, and Seal's merges and conversions, add to it |
| `venn.run.files` | Histogram | `{file}` | | Files the run created | File operations on NFS; file descriptors |

## Runs, fallbacks and errors

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.run.created` | Counter | `{run}` | | At CreateRun (`internal/api`) | How many runs each algorithm got, as the sidecar saw them |
| `venn.run.ended` | Counter | `{run}` | `venn.run.outcome`: `classified` (a Classify ended `OK`), `failed` (the run went `FAILED`, or every Classify of it failed), `unclassified` (it was deleted without a Classify) | At DeleteRun, and at shutdown for the runs still there | Failure rates per algorithm |
| `venn.join.fallbacks` | Counter | `{run}` | `venn.fallback.stage`: `ingest`, `seal`; `venn.fallback.reason` ([How `hash` falls back](hash.md#how-hash-falls-back)) | When a run falls back | How often an algorithm's precondition fails, where and why: part of what naming it costs |
| `venn.errors` | Counter | `{error}` | `rpc.method`; `venn.error.reason`: the `ErrorDetail` reason, such as `MEMORY_EXHAUSTED` | Each RPC that ends with an `ErrorDetail`, with the run attributes when the run is known (`internal/api`) | Errors per algorithm, which otelgrpc's RPC metrics can't split by run attributes |

## Diagnostics

Each algorithm's own mechanics. No comparison between algorithms is made in them, but they tune the algorithm's settings, check its estimates, and estimate what another algorithm would save, which decides what to build next. The run report carries each run's diagnostics too ([Run report](run-report.md)).

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.sort_merge.sort.time` | Counter | `s` | `venn.phase` | Each block, whenever it is sorted: by the writer that filled it, or by the spill or Seal that takes it partly full (`internal/buffer`) | The share of ingest that goes on sorting, which `hash` and `presorted_merge` would save. Until `hash` exists, the only measure of it ([Delivery order](README.md#delivery-order)) |
| `venn.sort_merge.join.workers` | Histogram | `{worker}` | `venn.limit.reason`: `none`, `read_buffer`, `match`, `tasks` | Each Classify, when planned (`internal/join`) | How often, and why, a Classify runs fewer workers than `VENN_JOIN_PARALLELISM`: the sizing rule, and `max_join_files` |
| `venn.sort_merge.seal.merges` | Counter | `{merge}` | `venn.outcome`: `merged`, `skipped` | Each merge Seal considers (`internal/join`) | How eagerly Seal merges files: `max_join_files` |
| `venn.sort_merge.spill.merge.time` | Counter | `s` | | Each spill (`internal/buffer`) | Merging blocks at a spill, which stalls the run's streams, a [known limitation](../../../README.md#known-limitations): whether an overlapped spill is worth building |
| `venn.hash.need` | Histogram | `By` | | Each probe pass, whether the run fits or not | What a `hash` Classify needs, exactly: it checks `venn.estimate.fit` for `hash`, and the default share ([open question 1](open-questions.md#1-hashs-default-share-of-the-budget)) |

## Sidecar-wide, and what comes from the platform

Most of what a container uses comes from the platform, and the sidecar doesn't record it again. The sidecar records only what the platform can't see: its own accounts, which decide spills, `MEMORY_EXHAUSTED` and `DISK_EXHAUSTED`, and its settings. Platform metrics can't be split by run, phase or algorithm. They are per pod and per scrape, and mix every run on the sidecar, except where each run has a pod of its own.

| Need | From the platform | Only the sidecar knows |
|---|---|---|
| Memory | cAdvisor: `container_spec_memory_limit_bytes`, `container_memory_working_set_bytes`, `container_memory_rss`, `container_memory_cache` (the page cache reads go through), `container_oom_events_total`. Go runtime: `go.memory.used`, `go.memory.limit`, `go.memory.gc.goal`, `go.memory.allocated` | The pool: `venn.memory.reserved`, `venn.memory.idle`, and `venn.memory.peak` since the last export, which a value read at each export would miss |
| CPU | cAdvisor: `container_cpu_usage_seconds_total`, `container_cpu_cfs_throttled_seconds_total`. Go runtime: `go.processor.limit`, `go.schedule.duration`, the time goroutines waited for a CPU | `venn.workers.active`: join workers across every Classify. `VENN_JOIN_PARALLELISM` limits each Classify, not the sidecar, so eight runs classifying at once can run 32 workers |
| Disk space | kubelet: `kubelet_volume_stats_used_bytes` and `_capacity_bytes`, for volumes whose CSI driver reports them, which NFS drivers often don't | `venn.disk.used`, and `venn.disk.peak` since the last export: what `DISK_EXHAUSTED` enforces |
| Disk IO | cAdvisor: `container_fs_reads_bytes_total`, `container_fs_writes_bytes_total`, `container_fs_reads_total`, `container_fs_writes_total`, for block devices only: nothing for NFS or FUSE, and no page-cache hits. node_exporter: `node_mountstats_nfs_*`, per NFS mount. The cloud's volume metrics, such as EBS's `VolumeQueueLength` and its IOPS and throughput limits, say which limit a volume hit | Logical IO by run, phase and algorithm (the metrics above) |
| Pressure | cAdvisor: `container_pressure_cpu_*`, `_memory_*` and `_io_*`, where the kubelet exports them | |
| Settings | `kube_pod_container_resource_limits`, from kube-state-metrics | `venn.config`, one series per numeric setting (`venn.setting`: `memory_budget`, from `VENN_MEMORY_LIMIT_BYTES`; `disk_limit`, `join_parallelism`, `max_runs`, `max_match_bytes`, `output_batch_bytes`); the codec and the data directory as resource attributes |

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.memory.reserved`, `venn.memory.idle` | UpDownCounter, observed | `By` | | When exported, from the pool (`internal/mem`) |
| `venn.memory.peak` | Gauge | `By` | | When exported: the most reserved since the last export |
| `venn.disk.used` | UpDownCounter, observed | `By` | | When exported, from disk accounting (`internal/spill`) |
| `venn.disk.peak` | Gauge | `By` | | When exported: the most used since the last export |
| `venn.workers.active` | UpDownCounter | `{worker}` | | When a join worker starts and stops |
| `venn.run.count` | UpDownCounter, observed | `{run}` | `venn.run.state`: `open`, `sealed`, `failed` | When exported, from the run manager: runs by state, as v1 §14 lists, and how close the sidecar is to `VENN_MAX_RUNS` |
| `venn.config` | Gauge | `1` | `venn.setting` | At startup |

The first draft's `venn.memory.limit`, `venn.disk.limit` and `venn.join.parallelism` are folded into `venn.config`. The Go runtime's metrics need its instrumentation started: humus v0.16.0 doesn't start it, so the sidecar starts `go.opentelemetry.io/contrib/instrumentation/runtime` itself.

## Open questions

- [1. `hash`'s default share of the budget](open-questions.md#1-hashs-default-share-of-the-budget)
- [3. Histogram buckets](open-questions.md#3-histogram-buckets)
- [4. The key sample's size](open-questions.md#4-the-key-samples-size)
- [5. The cost of measuring at Ingest](open-questions.md#5-the-cost-of-measuring-at-ingest)
- [6. The spill codec as a setting of the run](open-questions.md#6-the-spill-codec-as-a-setting-of-the-run)
- [8. Aggregating metrics across sidecars](open-questions.md#8-aggregating-metrics-across-sidecars)
