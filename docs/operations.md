# Operations

## Build and run the container

```sh
cd poc
make run
```

This builds `venn-sidecar:dev` and generates a test CA and server certificate into `poc/.local/tls/`. It then runs the container with a 1 GiB memory limit (change it with `RUN_MEMORY=2g`), publishing these ports on `127.0.0.1`:

| Port | Serves |
|---|---|
| 7443 | `venn.v1.Venn`, TLS only |
| 8081 | `grpc.health.v1.Health`, plaintext (the startup and readiness probe) |

The data directory is `poc/.local/data`. The sidecar empties it at startup.

## Call the API by hand

The server has no reflection, so pass [grpcurl](https://github.com/fullstorydev/grpcurl) the proto file:

```sh
grpcurl -cacert .local/tls/ca.pem -import-path ../proto -proto venn/v1/venn.proto \
  -d '{"join_algorithm": {"sort_merge": {}}}' localhost:7443 venn.v1.Venn/CreateRun
```

A run goes `CreateRun` → one or more `Ingest` streams → `SealRun` → `Classify` (repeatable) → `DeleteRun`.

### The join algorithm

Every `CreateRun` names the join algorithm its run uses, with its settings, in `join_algorithm`, a `oneof` with one member per algorithm. The sidecar has no default. It has two, `sort_merge`, whose one setting, [`max_join_files`](#sort_merges-max_join_files), is optional, so `{"sort_merge": {}}` names it with its defaults; and `hash`, whose one setting, [`memory_percent`](#hashs-memory_percent), is optional too, so `{"hash": {}}` names it with its defaults.

- **Required.** A request without `join_algorithm`, or with one naming no algorithm, is `INVALID_REQUEST`, and so is one naming an algorithm this sidecar doesn't have: a newer client's member of the `oneof` arrives unset, as an unknown field. The detail lists the algorithms the sidecar has.
- **Settings.** Every setting is optional, and unset (0) means the sidecar's default. A settings message carrying a field the sidecar doesn't know, as a newer client's setting arrives, is `INVALID_REQUEST`, naming the field's number, rather than ignored. A setting out of range is `INVALID_REQUEST`, naming the field.
- **`CreateRunResponse.join_algorithm`** is the algorithm the request named, with every setting it left unset filled in with its default, so that a client can record exactly what ran and repeat it.
- **`SealRunResponse.join_algorithm`** is the algorithm every Classify of the run uses, and **`fallback`** says why the run fell back to `sort_merge`, set only if it did. `sort_merge` never falls back. A run that falls back runs `sort_merge` with its default settings, and the client sees no error ([The fallback rule](proposal/v2/fallback.md#the-fallback-rule)). It is counted in `venn.join.fallbacks` and logged as "run fell back" ([Fallbacks](#fallbacks-and-hashs-diagnostics)).
- **`hash`** is in the `oneof`, as `Hash hash = 2` ([`hash`](proposal/v2/hash.md)): it holds the smaller side of a run in a table and streams the larger past it, sorting nothing. A setting out of range is `INVALID_REQUEST` naming the field.

#### `sort_merge`'s `max_join_files`

`sort_merge` spills a run past the budget as sorted run files, one per spill, and a Classify merges every file at once, through one read buffer per file per worker. At Seal it merges files together, writing them again, only when one worker couldn't read them all with 16 KiB buffers, or a block's worth if a [compressed](SPILL_COMPRESSION.md) block is larger ([v1 §8.3](PROPOSAL.md#83-run-files); [Compacting run files at Seal](design.md#compacting-run-files-at-seal) shows how). It merges only that far, so a run of many files still joins on one worker, or a few, with small buffers: in [the worked example](design.md#a-worked-example), ten files under a budget of 256 KiB are merged down to four, which a Classify reads with one worker and 16 KiB buffers.

`max_join_files` makes Seal merge further, until at most that many files remain, and always at least as far as 0 does. It trades one more pass over the data at Seal for faster Classifies:

- **What it costs, once per run.** Seal reads the run's files and writes them again: the data's bytes read and written once more, in the `seal` phase's [IO](#disk-and-io) and [time](#time), and the [disk](#memory-disk-and-other-runs) for the merged file beside the files it replaces until it is written. With `max_join_files` of 1 the last merge holds a copy of the whole run. The merges show in `venn.sort_merge.seal.merges`, the "run sealed" record's `venn.merges` and `venn.merge_bytes`, and the SealReport's `sort_merge.seal_merges` diagnostic. A merge reads as many files at once as the budget allows, so a larger setting can take as many merges as a smaller one and write fewer bytes: `venn.merge_bytes` is the cost.
- **What it buys, every Classify.** Fewer files leave each worker room for larger read buffers, and the budget room for more workers: in [the worked example](design.md#a-worked-example), `max_join_files` of 2 leaves 2 files, which a Classify reads with 32 KiB buffers rather than 16 KiB. `venn.sort_merge.join.workers`, with its `venn.limit.reason` of `read_buffer`, and the ClassifyReport's `sort_merge.read_buffer_bytes` and `workers` show the difference.
- **When it pays.** When a run is classified more than once, its data is large against the budget, or its disk reads slowly in small requests. A run that never spilled, or spilled fewer files than the setting, is unchanged: Seal merges nothing more. A merge the budget has no memory for is left undone, as it is at 0, and the run keeps more files than the setting, with `sort_merge.seal_merges_skipped` of 1.
- **Failure.** Each merge replaces its files only once it has written the merged one. A SealRun that fails partway, out of disk, keeps the merges it finished, leaves the run `OPEN` with every record, and a SealRun once there is room goes on from there ([v1 §10](PROPOSAL.md#10-failure-semantics)).
- **It needs disk that 0 doesn't.** A merge with no memory is left undone, but a merge with no disk fails the SealRun with `DISK_EXHAUSTED`, past v1's rule as before it, as every write the sidecar can't make room for on disk does. So a run that would seal at 0 can fail to seal with a setting, until the disk has room for the merged file beside the files it replaces: with `max_join_files` of 1, a second copy of the whole run. Size `VENN_DISK_LIMIT_BYTES`, and the volume, for that, or use a larger setting.

0, the default, keeps v1's rule, and `CreateRunResponse` reports it resolved as 0. A setting above what 0 leaves changes nothing. Every value gives the same results.

This is not additive: an empty `CreateRunRequest`, which the sidecar accepted before, is now `INVALID_REQUEST`. `venn.v1` has no release yet, so it stays `venn.v1` ([Why it stays `venn.v1`](proposal/v2/api.md#why-it-stays-vennv1)).

#### `hash`'s `memory_percent`

`hash` holds a run's smaller side, its *build side*, in a table at each Classify, with the values of the larger side whose key is on it, and streams the rest of the larger side past it ([`hash`](proposal/v2/hash.md)). `memory_percent` is the share of the budget, `VENN_MEMORY_BUDGET_BYTES`, that all of that may take: 0, or unset, means 50, and it may be at most 75, which leaves the pool room for the run's other needs and for other runs. `CreateRunResponse` reports it resolved: `{"hash": {}}` comes back as `{"hash": {"memory_percent": 50}}`.

- **Where it is checked.** At each spill while the run ingests, the side with fewer key and value bytes so far, with the least its table takes, must fit the share; at Seal, the probe pass's measure of what a Classify will hold must ([Fallbacks](#fallbacks-and-hashs-diagnostics)). A run that doesn't fit falls back to `sort_merge` with its defaults, before any result is sent, and `SealRunResponse.fallback` says where and why. The SealReport's `hash.need_bytes` and `hash.share_bytes` diagnostics are the two numbers compared.
- **What a Classify reserves.** What the probe pass measured, beside the build side's blocks, which the run holds or reads back, up front; then its workers' read buffers and the most their held values and batches may take. If other runs hold that memory, and spilling the run's own blocks doesn't free it, the Classify fails with `MEMORY_EXHAUSTED`, which is retryable, before it sends anything, and the run stays `SEALED` ([open question 7](proposal/v2/open-questions.md#7-a-hash-classify-short-of-memory)).
- **Setting it.** A larger share lets runs with a larger build side, or more of the larger side's values on it, run as `hash` rather than fall back, at the cost of the memory left to other runs while it classifies. A smaller one makes runs fall back sooner. `need_bytes["hash"]` in a run's report, against the share, says whether a run would fit ([Estimates](#estimates)).

### The workload label

`CreateRunRequest.workload` is optional, and says what kind of reconciliation the run is, such as `payments` or `card_settlement`, so that metrics and comparisons don't mix kinds.

- **Format.** At most 32 bytes of ASCII letters, digits, `_`, `-` and `.`. Anything else is `INVALID_REQUEST`, naming the field. Empty means the run has no label.
- **What it does.** It labels the run's metrics and its "run created", "run sealed" and "classify finished" log records, as `venn.workload`, and changes nothing else about the run.
- **Few values.** Each label multiplies the series of every run metric, so a sidecar records few. With `VENN_WORKLOADS` set, it records the labels it lists; unset, it records the first 8 distinct labels it sees. Any other label is recorded as `other`, and a "workload label recorded as other" record, at `warn`, names it in `venn.workload.label`, once per label; that run's "run created" record carries it in `venn.workload.label` too. A run without a label is recorded with an empty one, and a client's label `other` as `other`, and neither takes one of the 8 places. A well-formed label refused as `TOO_MANY_RUNS` has taken its place already. With `VENN_WORKLOADS` unset, which labels are recorded can differ between sidecars, so set it wherever more than 8 could appear.

## Configuration

The sidecar is configured through environment variables. A bad value stops it at startup with exit code 78 and a log record naming the variable. Byte values take a plain integer or an IEC suffix (`128MiB`, `4GiB`).

| Variable | Default | Meaning |
|---|---|---|
| `VENN_TLS_CERT_FILE`, `VENN_TLS_KEY_FILE` | required | PEM server certificate and key |
| `VENN_LISTEN` | `127.0.0.1:7443` (image: `:7443`) | API address |
| `VENN_HEALTH_ADDR` | `:8081` | Health probe address |
| `VENN_DATA_DIR` | `/var/lib/venn` | Spill directory. It must be writable and must not be a tmpfs. |
| `VENN_MEMORY_LIMIT_BYTES` | 70% of the cgroup's `memory.max` | Memory budget. Required when the cgroup has no limit. |
| `VENN_DISK_LIMIT_BYTES` | Free space in the data directory | Spill disk budget |
| `VENN_JOIN_PARALLELISM` | `min(GOMAXPROCS, 4)` | Join merge workers, at most |
| `VENN_MAX_RUNS` | `8` | Runs that can exist at once |
| `VENN_MAX_RECV_MESSAGE_BYTES` | `16MiB` | Largest Ingest message |
| `VENN_OUTPUT_BATCH_BYTES` | `1MiB` | Classify output batch size |
| `VENN_MAX_MATCH_BYTES` | `3MiB` | Largest single `Match` before `HOT_KEY`. A one-sided key has no limit |
| `VENN_SPILL_CODEC` | `none` | Compression of run files: `none`, `s2` or `zstd`. A prototype; `zstd` needs a budget of at least 8 MiB. With `none`, spills run a [codec trial](#codec). See [SPILL_COMPRESSION.md](SPILL_COMPRESSION.md) |
| `VENN_WORKLOADS` | unset | The [workload labels](#the-workload-label) the sidecar records, separated by commas, such as `payments,card_settlement`. Any other label is recorded as `other`. Unset: the first 8 distinct labels it sees. A label that breaks the format, or an empty one, stops startup |
| `VENN_LOG_KEYS` | `false` | Include keys in logs and `HOT_KEY` errors |
| `VENN_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |
| `VENN_METRICS_EXPORTER` | `none` | `none`, `console` or `otlp` (OpenTelemetry). See [Metrics](#metrics) |
| `VENN_LOGS_EXPORTER` | `console` | `console`, to stdout as JSON; `otlp`; or `none` |
| `VENN_TRACES_EXPORTER` | `none` | `none`, `console` or `otlp` |
| `VENN_OTLP_ENDPOINT` | `localhost:4317` | The collector the `otlp` exporters send to over OTLP/gRPC, as `host:port` |

**Always set `GOMEMLIMIT` to about 90% of the container's memory limit** when you run the sidecar at the default budget. Without it the container is OOM-killed under load (see [Memory](performance.md#memory)). To choose the budget, see the [sizing rule](design.md#sizing-the-budget-a-join-runs-at-full-speed-in).

## Metrics

With `VENN_METRICS_EXPORTER=console` the sidecar writes its metrics to stdout as JSON, among the log records. With `otlp` it sends them over OTLP/gRPC to the collector at `VENN_OTLP_ENDPOINT`, `localhost:4317` by default, as `VENN_LOGS_EXPORTER` and `VENN_TRACES_EXPORTER` do logs and traces. Either way they are exported once a minute and at shutdown. They follow the [Conventions](proposal/v2/metrics.md#conventions) of proposal v2: names under `venn.`, UCUM units, and histograms with explicit boundaries, one set per unit.

No metric carries a run ID or a setting's value, since either would make a series per run; the [run report](#the-run-report) carries both. Every metric about a run carries the run's attributes:

- `venn.join.algorithm`: the join algorithm CreateRun named: `sort_merge` or `hash`.
- `venn.workload`: the client's label for the run, as the sidecar records it: the label, `other`, or empty for a run without one ([The workload label](#the-workload-label)).

Histograms recorded once per run, at Seal or at the run's end, also carry two attributes that are final by then:

- `venn.join.fallback`: `true` if the run fell back to `sort_merge` ([Fallbacks](#fallbacks-and-hashs-diagnostics)). Always `false` for a `sort_merge` run.
- `venn.run.budget_ratio`: the run's data, the key and value bytes of both sides, over the memory budget: `under_1`, `1_to_10`, `10_to_100` or `over_100`. Each class includes its lower bound, so a run of exactly the budget is `1_to_10`. Compare runs' costs within one class, since a small run's fixed costs weigh more.

The data shape's histograms are recorded at Seal, and `venn.run.data`, `venn.run.duration`, `venn.run.io`, `venn.run.files`, `venn.run.memory.peak`, `venn.run.memory.usage`, `venn.run.disk.peak`, `venn.run.concurrency`, `venn.run.compute` and `venn.run.cost` at the run's end. Metrics recorded during a run, per Ingest message or per stream, carry neither attribute, since one run would otherwise be split across their values.

A run's **end** is the end of its first Classify that ends `OK`, so that a run counts once however often it is classified. A run deleted without one has no end; `venn.run.ended` still counts it.

### The sidecar's own

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.memory.reserved` | UpDownCounter, observed | `By` | | At export: bytes reserved from the memory pool, idle buffers' included |
| `venn.memory.idle` | UpDownCounter, observed | `By` | | At export: bytes reserved for the pool's idle buffers |
| `venn.memory.peak` | Gauge, observed | `By` | | At export: the most reserved since the last export, which a value read at export would miss |
| `venn.disk.used` | UpDownCounter, observed | `By` | | At export: bytes of run files reserved against `VENN_DISK_LIMIT_BYTES` |
| `venn.disk.peak` | Gauge, observed | `By` | | At export: the most used since the last export |
| `venn.workers.active` | UpDownCounter | `{worker}` | | When a join worker starts and stops, across every Classify. `VENN_JOIN_PARALLELISM` limits each Classify, not the sidecar |
| `venn.run.count` | UpDownCounter, observed | `{run}` | `venn.run.state`: `open`, `sealed`, `failed` | At export: runs by state, against `VENN_MAX_RUNS` |
| `venn.config` | Gauge, observed | `1` | `venn.setting`: `memory_budget`, `disk_limit`, `join_parallelism`, `max_runs`, `max_match_bytes`, `output_batch_bytes` | At export: the setting's value, which is fixed at startup |
| `venn.run.created` | Counter | `{run}` | Run attributes | At CreateRun |
| `venn.run.ended` | Counter | `{run}` | Run attributes; `venn.run.outcome`: `classified` (a Classify ended `OK`), `failed` (the run went `FAILED`, or every Classify of it failed), `unclassified` (deleted without a Classify) | Once per run: at DeleteRun, or at shutdown for the runs still there. A run deleted during a Classify is counted when that Classify ends |
| `venn.errors` | Counter | `{error}` | `rpc.method`, as otelgrpc names it (`venn.v1.Venn/Ingest`); `venn.error.reason`, the `ErrorDetail` reason (`MEMORY_EXHAUSTED`); run attributes when the run is known | Each RPC that ends with an `ErrorDetail` |
| `venn.run.data` | Histogram | `By` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio` | At the run's end: the key and value bytes of both sides, the denominator of every cost per GiB |
| `venn.run.duration` | Histogram | `s` | The same; `venn.phase`: `ingest`, `seal`, `classify` | At the run's end, one per phase: `ingest` from the first Ingest message to the end of the last stream; `seal`, the SealRun that sealed the run; `classify`, its first Classify that ended `OK` |
| `venn.run.io` | Histogram | `By` | The same as `venn.run.data`; `disk.io.direction`: `read`, `write` | At the run's end, one per direction: the bytes the run read from and wrote to its files in every phase, as `venn.disk.io` counts them ([Disk and IO](#disk-and-io)), Classify calls before its end included. Over `venn.run.data`, 1 is the data written once |
| `venn.run.files` | Histogram | `{file}` | The same as `venn.run.data` | At the run's end: the files the run created in every phase |

### The data shape

Gathered by the run manager as Ingest hands it records, whatever the run's algorithm, in counters local to each stream: no instrument is called per record. A stream's counters, about 19 KiB, most of them its hash ranges, and a copy of the last key of each side are reserved from the memory pool while it is open. If the pool has no room for the counters, the Ingest fails with `MEMORY_EXHAUSTED` and the run stays as it was; if making room hits the disk limit, the Ingest fails with `DISK_EXHAUSTED` and the run fails, as it does when a message hits it. A stream that commits adds its counts to the run's; one that fails adds nothing, and records none of the metrics below but `venn.ingest.message.size`, which records every message, accepted or not. A run that fails before Seal records only its messages' sizes and its committed streams' metrics. The run also keeps 16 bytes per committed stream, outside the pool, to work out the most open at once.

Each run also keeps a **key sample**: the 1,024 distinct non-empty keys with the smallest hashes, with each one's records and value bytes per side, counted from its first record, since the cutoff only falls. Its figures are exact for a run of up to 1,024 distinct keys, and estimates past that, to about ±3% for the distinct keys. And it keeps its **hash ranges**: each side's key and value bytes, empty keys included, in 1,024 equal ranges of the hash, its committed streams' merged. Together they take about 86 KiB, and the copies of the sampled keys on top, reserved with the run's first Ingest message and released when the run is sealed, fails or is deleted, so that CreateRun never fails for memory. If the pool has no room for them, that Ingest fails as it would for its own message, before any record is accepted. Under about 1 MiB of budget, a run's sample and two streams' counters, 125 KiB in all, are a noticeable share ([open question 4](proposal/v2/open-questions.md#4-the-key-samples-size)).

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.data.records` | Histogram | `{record}` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio`; `venn.side`: `left`, `right`; `venn.side.smaller`: `true` for the side with fewer key and value bytes, the left on a tie | At Seal, one per side: its records, empty keys included |
| `venn.data.bytes` | Histogram | `By` | The same; `venn.data.part`: `key`, `value` | At Seal, one per side and part: its key bytes, or its value bytes |
| `venn.data.sizes` | Counter | `{record}` | Run attributes; `venn.side`; `venn.data.part`; `venn.size.class`: a log2 class, an integer: 0 is 0 bytes, and class i holds 2^(i−1) up to 2^i − 1 bytes | At the end of each committed stream, one per side, part and class it counted: the keys, or values, of that size |
| `venn.data.order.breaks` | Histogram | `{record}` | Run attributes; `venn.side`; `venn.scope`: `stream`, or `run` with `venn.join.fallback` and `venn.run.budget_ratio` | The records whose key sorted before the previous key of the same side on its stream, in unsigned byte order: at the end of each committed stream, one per side it sent (`stream`); and the run's total at Seal, one per side (`run`). A run whose total is 0 arrived sorted |
| `venn.ingest.streams` | Histogram | `{stream}` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio`; `venn.stat`: `total`, `max_concurrent` | At Seal: the run's committed streams, and the most of them open at once |
| `venn.ingest.sides.overlap` | Histogram | `1` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio` | At Seal: the share of the run's key and value bytes that arrived while both sides were arriving, from the first message of the side that began last to the last message of the side that ended first. 0 if the sides arrived one after the other |
| `venn.ingest.message.size` | Histogram | `By` | Run attributes; `venn.side` | Each Ingest message, whether or not its records were accepted: its size as decoded, against `VENN_MAX_RECV_MESSAGE_BYTES` |
| `venn.data.keys` | Histogram | `{key}` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio`; `venn.region`: `left_only`, `right_only`, `both` | At Seal, one per region: the run's distinct non-empty keys on the left only, the right only and both sides, estimated from the key sample |
| `venn.data.records_per_key` | Histogram | `{record}` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio`; `venn.side` | At Seal, one per sampled key and side, 0 included: the key's records on that side. The points of 0 are the one-sided share |
| `venn.data.match.size` | Histogram | `By` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio` | At Seal, one per sampled key on both sides: the size its `Match` will have, measured as `HOT_KEY` measures it, against `VENN_MAX_MATCH_BYTES`. The sample can miss the largest |
| `venn.data.key.size` | Histogram | `By` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio` | At Seal, one per sampled key: its size |
| `venn.data.partition.skew` | Histogram | `1` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio`; `venn.side`; `venn.partitions`: `64`, `256`, `1024` | At Seal, one per side with bytes and partition count: the largest partition's key and value bytes over the mean, partitions taken by the top bits of the hash. 1 is even; a skew above 8 falls past the last boundary of `1` |

Histogram boundaries, one set per unit:

| Unit | Boundaries |
|---|---|
| `s`, `s/GiBy` | 1 ms to about 70 minutes, doubling (23) |
| `By` | 1 KiB to 1 TiB, by factors of 4 (16) |
| `By.s` | 1 KiB·s to 1 PiB·s, by factors of 4 (21) |
| Counts, such as `{record}` | 1 to about 4 billion, by factors of 4 (17) |
| `1` | 1/8 to 8, doubling (7) |

### Estimates

At Seal, from its data shape, every run estimates the memory each algorithm would need for it, whatever its own algorithm: so runs under `sort_merge` tell whether `hash`, or a Grace hash join, would fit a workload before either is built ([proposal v2](proposal/v2/metrics.md#estimates)). The run report carries the bytes, as `need_bytes`; the metric carries each over what its algorithm gets with its default settings.

- **`sort_merge`:** the budget its join needs to run at full speed, `sqrt(0.3 MiB × workers × data)` ([v1 §8.4](PROPOSAL.md#84-join-planning)), `workers` being `VENN_JOIN_PARALLELISM` and `data` both sides' key and value bytes. Against the whole budget.
- **`hash`:** what a `hash` Classify would hold ([The table](proposal/v2/hash.md#the-table)), the smaller side by key and value bytes, the left on a tie, being the build side: its blocks, each record's encoding and its 16-byte entry; 4 bytes per record of it with a non-empty key, the build chain's link, since empty keys never go in the table; 53 bytes per distinct non-empty key of it; 24 bytes plus the value for each record of the larger side whose key is on both sides; and the workers' buffers, a 256 KiB read buffer and a batch of `VENN_OUTPUT_BATCH_BYTES` per worker. The distinct keys, and the larger side's records and bytes in keys on both sides, are estimated from the key sample, exact up to 1,024 distinct keys; the rest is exact. Against half the budget.
- **`grace_64`, `grace_256`, `grace_1024`:** the same for the largest of that many partitions of the hash, each of the table's figures taken in the partition's share of its side's bytes, from the hash ranges, and the workers' buffers whole. Against half the budget.
- `presorted_merge` needs no estimate: it applies when the run's `order_breaks` are 0.

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.estimate.fit` | Histogram | `1` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio`; `venn.estimate.algorithm`: `sort_merge`, `hash`, `grace`; `venn.partitions` for `grace`: `64`, `256`, `1024` | At Seal, five per run: each need over what its algorithm gets by default. Below 1, it fits; above 8 it falls past the last boundary of `1` |

**Would `hash` fit a workload?** Run it under `sort_merge`, keep each run's report, and compare each report's `need_bytes["hash"]` with the share `hash` would get: half of `sidecar.memory_budget_bytes` by default, at most 75% ([`hash`](proposal/v2/hash.md)). The share of the workload's runs whose need is within it is how often `hash` would run without falling back ([Experiments](proposal/v2/experiments.md#example-would-hash-suit-a-workload), step 1). The bytes don't depend on the budget, so other budgets and shares can be tried on the same reports: a run whose need is 300 MiB fits in half of a 1 GiB budget, 512 MiB, and not in a quarter of it. Where only the metrics are kept, the share of `venn.estimate.fit{venn.estimate.algorithm="hash"}` below 1 answers the same question for the default share and each sidecar's own budget. The `grace` needs answer it for a Grace hash join, which partitions the run and holds one partition's table at a time. With an even hash, a partition's table is about the `hash` table over the partitions; a skewed one makes the largest larger.

### Results

Each Classify's results, counted exactly, the same way whatever the algorithm, to show how much of each side matches and to check the key sample's estimates ([proposal v2](proposal/v2/metrics.md#results)). Every result is counted by one shared counter, which the join's emitter calls before the request's region filter, so the counts don't depend on the filter: a Classify of `REGION_BOTH` alone counts the one-sided results too. Each join worker keeps plain counters and merges them into its Classify's once per task: no instrument is called per result.

Whether a Classify ends `OK` is known only at its end, so each Classify keeps its own counts, and the run records them once, at its end: its first Classify that ends `OK`. A Classify that fails, with `HOT_KEY`, a cancel, or a client that went away, records nothing, and its counts never add to the next one's. Every `OK` Classify still reports its counts, as `ClassifyReport.results` ([The run report](#the-run-report)). `venn.classify.sent` is the exception: it counts what every Classify sends, `OK` or not, filtered or not.

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.classify.records` | Counter | `{record}` | Run attributes; `venn.side`: `left`, `right`; `venn.region`: `left_only`, `right_only`, `both` | At the run's end, four points: the left's records in `left_only` results, the right's in `right_only`, and each side's values in `Match`es, `both`. Empty-key records are one-sided results of their side |
| `venn.classify.bytes` | Counter | `By` | The same | At the run's end, the same four: their value bytes. Those in `Match`es are what `hash` would hold of the larger side's values; against `need_bytes`, they check the estimates |
| `venn.classify.matches` | Counter | `{match}` | Run attributes | At the run's end: the `Match`es, the distinct keys on both sides, exactly. Against `data.keys_both`, they check the key sample's estimate |
| `venn.classify.match.max` | Histogram | `By` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio` | At the end of a run with any `Match`: its largest, measured as `HOT_KEY` measures it, against `VENN_MAX_MATCH_BYTES`. `venn.data.match.size`'s sample can miss the largest; this doesn't |
| `venn.classify.sent` | Counter | `By` | Run attributes | At the end of each join task of every Classify that sent a batch: the encoded bytes of its batches the client took, against `VENN_OUTPUT_BATCH_BYTES` and what the client takes. The report's message is not counted |

### `sort_merge`'s diagnostics

The algorithm's own mechanics, under `venn.sort_merge.` ([proposal v2](proposal/v2/metrics.md#diagnostics)). They tune its settings, and estimate what another algorithm would save; no comparison between algorithms is made in them. Each is recorded once per block, spill, Seal or Classify, never per record. Counters carry only the run's attributes and their own, since one run would otherwise be split across `venn.join.fallback` and `venn.run.budget_ratio`.

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.sort_merge.sort.time` | Counter | `s` | Run attributes; `venn.phase`: `ingest`, `seal` | Each block, once, whenever it is sorted: by the Ingest stream that filled it, or by a spill that takes it partly full (`ingest`), or by the Seal that takes it partly full (`seal`) |
| `venn.sort_merge.spill.merge.time` | Counter | `s` | Run attributes | Each spill that wrote its file: from the start of its merge of the run's blocks to the file written. The merge writes the file as it goes, so this is the time a spill stalls the run's streams, encoding and writing included, but not sorting, which `sort.time` counts |
| `venn.sort_merge.seal.merges` | Counter | `{merge}` | Run attributes; `venn.outcome`: `merged`, `skipped` | Each merge of run files a Seal considers, as "run sealed" logs them: `merged`, its `venn.merges`; `skipped`, 1 when `venn.merges_skipped`, a merge left undone for want of memory, after which Seal considers no more. A Seal of a run that never spilled considers none. A SealRun that fails counts the merges it wrote too, which stay merged, though it logs no "run sealed". See [Compacting run files at Seal](design.md#compacting-run-files-at-seal) |
| `venn.sort_merge.join.workers` | Histogram | `{worker}` | Run attributes; `venn.limit.reason`: `none`, `match`, `tasks`, `read_buffer` | Each Classify, when it has planned its workers: how many run, and what kept them below `VENN_JOIN_PARALLELISM`, the rule that cut their number last. `match`: the workers would take more than three quarters of the budget, each with room for its largest Match, of `VENN_MAX_MATCH_BYTES`, and its output batch, of `VENN_OUTPUT_BATCH_BYTES`. `tasks`: the run has fewer tasks than workers, too few bytes or too few fences with any. `read_buffer`: the run has so many files that more workers would read them through buffers under 32 KiB. `none`: nothing did |

### Fallbacks, and `hash`'s diagnostics

A run whose algorithm's precondition fails falls back to `sort_merge` before any result is sent ([The fallback rule](proposal/v2/fallback.md#the-fallback-rule)). Only `hash` can; its checks are [How `hash` falls back](proposal/v2/hash.md#how-hash-falls-back): at each spill during Ingest, the side with fewer key and value bytes so far, as its blocks hold it, with a 4-byte build-chain link per record of a non-empty key, the least its table takes, passing its share (`ingest`, `build_too_large`); at Seal, the probe pass's measure passing its share (`seal`, `build_too_large`); and the pool unable to give the probe pass its memory, its read buffer, the build side read back from its files and its table, even after spilling other runs (`seal`, `no_memory`). A run that falls back for want of memory converts its unsorted files at once, which takes memory too: if the pool can't give that either, SealRun fails with `MEMORY_EXHAUSTED`, the run stays `OPEN` with every record, as after any failed Seal, and the next SealRun carries on converting, the fallback already decided and counted. A hot key seals the run as `hash` whatever the measure, since every Classify of it fails with `HOT_KEY` as a `sort_merge` one would.

The fallback is counted once, when it happens, and logged once as "run fell back", with `venn.run_id`, `venn.join.algorithm`, `venn.workload`, `venn.fallback.stage`, `venn.fallback.reason` and the numbers its check compared: `venn.hash.need_bytes` against `venn.hash.share_bytes`, with their parts (`venn.hash.build_side`, `venn.hash.build_bytes`, `venn.hash.table_bytes`, and at Seal `venn.hash.build_keyed_records`, the build side's records of a non-empty key, `venn.hash.build_keys`, `venn.hash.held_values` and `venn.hash.held_bytes`), or, for `no_memory`, `venn.hash.reserve_error`, the reservation that failed. The run's histograms recorded at Seal and at its end carry `venn.join.fallback` `true`.

The probe pass's measure is what a `hash` Classify would hold, in the figures of [The table](proposal/v2/hash.md#the-table), added up from exact counts: the build side's blocks, each record's encoding and its 16-byte entry; 4 bytes per record of it with a non-empty key; 53 bytes per distinct key of it; 24 bytes plus the value for each record of the larger side whose key is on it; and each worker's 256 KiB read buffer and batch. It is the sum the [`hash` estimate](#estimates) makes, of counts the estimate takes from the key sample, so the two differ only by the sample's error. The table itself is freed once the pass is done.

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.join.fallbacks` | Counter | `{run}` | Run attributes; `venn.fallback.stage`: `ingest`, `seal`; `venn.fallback.reason`: `build_too_large`, `no_memory` | Once per run that falls back, when it does: at the spill whose check failed, or at the Seal. A Seal that fails converting the run, and is called again, doesn't count it again |
| `venn.hash.need` | Histogram | `By` | Run attributes | Each probe pass that measured, whether the run fits or not: what a `hash` Classify of the run would hold. Against half the budget, by default, it checks `venn.estimate.fit{venn.estimate.algorithm="hash"}` |

**What would `hash` save at Ingest?** Each SealReport's `sort_merge.sort_seconds` diagnostic is the time the run spent sorting its blocks, which `hash` and `presorted_merge` don't do ([Experiments](proposal/v2/experiments.md#example-would-hash-suit-a-workload), step 2). Read the part sorted during ingest, `sort_seconds` less `seal_sort_seconds`, against the ingest phase's time: its wall time, `ingest.wall_seconds`, and its `compute` seconds, `ingest.seconds["compute"]` ([Time](#time)). Sorting is done by each Ingest stream as it fills a block, so with several streams at once the sort seconds can exceed the wall time; their share of the streams' busy time is what `hash` would save. Where only the metrics are kept, `venn.sort_merge.sort.time{venn.phase="ingest"}` against `venn.run.duration{venn.phase="ingest"}` answers the same question across a workload's runs. `seal_sort_seconds` is the partly full blocks Seal sorted, which `hash` would save at Seal. Neither counts merging: a spill's merge, `spill_merge_seconds`, and the join's are what `hash`'s table would replace, at a cost [Estimates](#estimates) works out.

### Disk and IO

What each run asks of the data directory's volume, in terms every algorithm shares ([proposal v2](proposal/v2/metrics.md#disk-and-io)). A thin layer in `internal/spill` counts and times each read and write call to a run file, and each run file created, opened, removed or truncated, in plain counters of the file or of the join task: they are flushed into the instruments when a file is closed, at the end of each join task, and at the end of each of Seal's merges, never per call. Each call is counted in the phase of the run it belongs to: a spill of an open run is `ingest`, whichever run's reservation made it; Seal's last spill and its merges are `seal`; a Classify's reads, and a spill of a sealed run, are `classify`. The run directory removed at DeleteRun is in no phase, and isn't counted.

**`venn.disk.io` counts the bytes the calls asked for, not those the device served.** Run files are written directly where the file system allows it, but read through the page cache, with random access advised, so a read the page cache served counts as much as one the device did. Read it beside the device's own counts from the platform, cAdvisor's `container_fs_reads_bytes_total` for a block device or node_exporter's `node_mountstats_nfs_*` for NFS: one minus their ratio is the share the page cache served. A direct write is whole pages, so the last write of each file directly written counts up to 4 KiB of padding, which a truncate then cuts off.

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.disk.io` | Counter | `By` | Run attributes; `venn.phase`: `ingest`, `seal`, `classify`; `disk.io.direction`: `read`, `write` | When a file is closed, and at the end of each task: the bytes the calls asked for |
| `venn.disk.operations` | Counter | `{operation}` | The same; `venn.io.size`: a log2 class named by its smallest size, `4KiB`, which holds every call below 8 KiB, `8KiB`, `16KiB` and so on to `1MiB`, which holds every call of 1 MiB and more; `venn.io.pattern`: `sequential` when the call begins where the last call of its reader or writer on the file ended, or, its first, at the start of the file, `random` otherwise | The same: the calls. Every write is sequential; a Classify's worker reads a segment of each file per task, so its first read of a task's segment is `random` unless it begins where its last ended |
| `venn.disk.operation_time` | Counter | `s` | Run attributes, `venn.phase`, `disk.io.direction`, `venn.io.size` | The same: the time inside the calls. Flat as sizes grow, the volume is limited by operations or latency, as a network volume is; growing with size, by throughput |
| `venn.fs.operations` | Counter | `{operation}` | Run attributes, `venn.phase`; `venn.fs.operation`: `create`, `open`, `remove`, `truncate` | The same: each run file created by a spill or a merge, opened by a merge or a Classify, removed once merged or when its write failed, and truncated after a padded direct write. Round trips to the file server on NFS |
| `venn.fs.operation_time` | Counter | `s` | The same | The same: the time they took |
| `venn.disk.read_streams` | Histogram | `{stream}` | Run attributes, `venn.phase`: `seal`, `classify` | Once per Classify, when it has planned its workers: its files times its workers, 0 for a run in memory; and once per Seal that merged files: the most one of its merges read at once. They set the read buffers' memory and the reads a volume must serve at once |

**The data directory** is described once, at startup, by two resource attributes on every metric, log record and trace: `venn.data_dir.fs_type`, the file system holding `VENN_DATA_DIR`, from `statfs`, such as `nfs`, `ext4` (ext2 and ext3 too, which share its magic number), `xfs`, `btrfs`, `overlay`, `fuse` or `tmpfs`, or the magic number in hex for one without a name here; and `venn.data_dir.direct_io`, whether it accepted a direct write. The startup check of the directory creates a file in it, writes a page to it, directly if the file system lets it, and removes it; a directory that fails the check stops startup, naming `VENN_DATA_DIR`. humus builds the resource before the settings are read, so the check runs once for the resource and once with the settings, and if it fails the first time the resource has neither attribute. The run report's `sidecar` carries the same two, and "effective limits" logs them.

### Codec

What the spill codec achieves and costs, and, with `VENN_SPILL_CODEC=none`, what one would achieve on the workload's own data ([proposal v2](proposal/v2/metrics.md#codec)). Each block a codec encodes is counted in plain counters of its file, which are flushed into the instruments when the file is closed; each block a merge or a Classify decodes, in those of its merge or join task, flushed when it ends. They carry no phase. Spills and Seal's merges encode; Seal's merges and Classify calls decode. A block of one record larger than a block is stored as it is, and counted in neither.

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.codec.bytes` | Counter | `By` | Run attributes; `venn.spill.codec`: `s2`, `zstd`; `venn.codec.stage`: `in`, `out`; `venn.codec.trial`: `true`, `false` | Each block encoded, flushed per file: `in`, its records' bytes; `out`, what the block stores, its encoding if that saves a sixteenth of its records and its records otherwise, or, for a trial, would store. `out` over `in` is the ratio the codec achieves, or would |
| `venn.codec.time` | Counter | `s` | Run attributes, `venn.spill.codec`; `venn.codec.op`: `encode`, `decode`; `venn.codec.trial` | The same: the time encoding each block, flushed per file, and decoding each compressed block, flushed per merge or join task. A block stored as its records is copied, and its decoding isn't counted |

**The trial.** With `VENN_SPILL_CODEC=none`, a spill splits its file's records into the blocks a file of s2 would hold, compresses one block in 64 with s2, and one in 256 with zstd when the budget is at least zstd's 8 MiB, and discards the output; its counts are `venn.codec.trial="true"`. The blocks are counted across spills, so the sample is one in 64 of the sidecar's blocks, not of each file's. The files are the same, byte for byte, as without the trial, and a sidecar with a codec runs none. Its encoders are reserved from the pool for the sidecar's life, beside the spill write buffer, as a codec's one encoder is: about 70 KiB with blocks of 32 KiB, and 450 KiB more with zstd. It takes about 3.5 to 4% of a spill's CPU on a fast machine, more than the proposal's estimate of 1 to 1.5% ([SPILL_COMPRESSION.md](SPILL_COMPRESSION.md#the-codec-trials-cost)).

**Does a codec pay?** It saves the IO time of the bytes it doesn't write, `in` less `out` over the volume's throughput, and costs the CPU its `encode` time adds to a spill, which stalls the run's streams, and its `decode` time adds to Seal and Classify. Read a trial's `out` over `in`, and its `encode` time over its `in`, per codec, against `venn.disk.operation_time` over `venn.disk.io` for the volume's throughput. The trial doesn't decode, so a sidecar without a codec has no `decode` time to read: take it from a sidecar with one, or from [SPILL_COMPRESSION.md](SPILL_COMPRESSION.md#ratio-and-speed-by-block-size), where s2 decodes about 2.5 times as fast as it encodes and zstd about 5 times at 32 KiB blocks. The codec stays a setting of the sidecar, not of a run ([open question 6](proposal/v2/open-questions.md#6-the-spill-codec-as-a-setting-of-the-run)).

### Memory, disk and other runs

Each run keeps its own account of memory and disk, and records how the runs on one sidecar affect one another ([proposal v2](proposal/v2/metrics.md#memory-disk-and-other-runs), [Interference](proposal/v2/experiments.md#interference)). Every reservation a run makes, its Ingest streams', its blocks', its Seal's merges' and its Classify calls', goes through a thin account of its own in `internal/mem`, which passes it to the pool and counts it: what the run holds now, at its most, and summed over time. Its files are counted the same way, by an account of the disk limit in `internal/spill`. An idle buffer is the pool's: a run that empties a block hands it to the pool, and the run that takes it next counts it. `venn.memory.peak` and `venn.disk.peak` stay the sidecar's.

When a reservation doesn't fit, the pool spills runs, largest first, whatever their algorithms, on the goroutine of the run that needed the memory, and one reservation can spill several runs. Each spill is counted against the run spilled, in the phase that run is in, with what made it, its **trigger**:

- `own`: a reservation of the run's own Ingest;
- `other`: a reservation of another run's, in any phase. It is counted in that run's `spills_caused` too;
- `seal`: the run's own Seal, writing what a run that spilled still held, or a reservation of its merges;
- `classify`: a reservation of the run's own Classify, such as the room it reserves for its workers before it reads a run still in memory.

A run is **active** from its creation to its deletion: while it exists it holds memory and files, and the pool may spill it. Each phase's concurrency is the mean number of other runs active during it, weighted by time: 0 for a run alone, 1 for two runs that exist throughout each other's phases. A run that is never deleted counts against every later run, so delete runs once their results are read.

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.memory.spills` | Counter | `{spill}` | Run attributes of the run spilled; `venn.spill.trigger`: `own`, `other`, `seal`, `classify`; `venn.spill.trigger_algorithm`: the algorithm of the run whose reservation made it, empty for a reservation no run made | Each spill. Which runs make which spill: interference between the arms of an experiment |
| `venn.classify.memory.granted` | Histogram | `1` | Run attributes | Each Classify, when it has planned its workers: the memory it planned for its workers and their read buffers, over what it would have planned if no other run held memory. 1 is all it wanted; below 1, other runs left it short. The sidecar's own reservations, such as the spill write buffer, are no other run's |
| `venn.run.memory.peak` | Histogram | `By` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio` | At the run's end: the most the run had reserved at once, from its creation. Against the memory budget and `VENN_MAX_RUNS` |
| `venn.run.memory.usage` | Histogram | `By.s` | The same | At the run's end: what the run had reserved, summed over time from its creation. How many runs a pool can hold at once |
| `venn.run.disk.peak` | Histogram | `By` | The same | At the run's end: the most the run's files held at once, as reserved against `VENN_DISK_LIMIT_BYTES`: a spill reserves the most its file may take until it is written. Against the volume's size |
| `venn.run.concurrency` | Histogram | `{run}` | The same; `venn.phase` | At the run's end, one per phase: the mean number of other runs active during it, weighted by time. Group runs by it, or adjust for it, when comparing them; against `VENN_MAX_RUNS` |

Each reservation that waited for a spill also records whether the spills it waited on were all its run's own, or another run's, and how long it waited: `memory_wait` in [Time](#time). A reservation that waited for another goroutine's spill counts what that spill spilled.

### Time

Where each phase of a run spends its time, by activity, in the same terms for every algorithm, so that algorithms, settings and containers can be compared, and interference from other runs shows ([proposal v2](proposal/v2/metrics.md#time)). Each goroutine of a run adds to plain counters at the boundaries of what it does, never per record: an Ingest stream, the time it waits for the client's next message; a join worker, the time each of its batches takes to be sent; a spill, the time it queues for the write buffer; each reservation, the time it waits for the pool. They are flushed at the end of each Ingest stream, spill, Seal and join task. The time inside the calls to the run files, and its codecs', is counted as [Disk and IO](#disk-and-io) and [Codec](#codec) count it, and flushed with it.

The **activities**, the values of `venn.activity`:

- `compute`: copying, hashing, sorting, merging, building, probing and emitting. It is what is left of the run's goroutines' time once every other activity is taken out, so it is timed by the clock: it includes the time a goroutine was ready to run but waiting for a CPU, so read it beside `go.schedule.duration` and the container's CPU throttling. It also holds the time creating, opening, removing and truncating run files, which `venn.fs.operation_time` counts on its own: on NFS, read the two together.
- `disk_read` and `disk_write`: the time inside the run files' read and write calls, as `venn.disk.operation_time` counts it.
- `codec`: the time encoding and decoding the run files' blocks, as `venn.codec.time` counts it, a trial's included.
- `client`: the time an Ingest stream waits for the client's next message, after its first, and the time a Classify's workers wait for their batches to be sent, which a client that takes them slowly holds up.
- `memory_wait`, with `venn.memory.wait.cause` `own_spill` or `other_spill`: the time a reservation waits for the pool, while the spills that made room for it were all the run's own, or another run's too. A reservation that spills its own run does that run's own work, which the spill counts as its compute, writes and codec: only the rest is a wait. So `own_spill` is mostly a stream waiting while another stream of its run spills it.
- `queue`: the time a spill waits for the sidecar's one write buffer, while another run's spill or a Seal writes through it.

**Whose time.** A phase's time is its goroutines' time on the run: each Ingest stream's from its first message to its end, committed or not; each SealRun's, one that failed included, as its calls are; each join task's; and a Classify's own goroutine's while it plans and ends its join, not while it sends the workers' batches, which the workers count as `client`. A spill of a run made by another run's reservation runs on that run's goroutine: its time is the spilled run's, in the phase the spilled run is in, beside its spans, and the run that made it counts the same time as `memory_wait` of cause `other_spill`. A spill of a sealed run between its Classify calls is in `classify`, in `venn.time` only.

**Reading it.**

- **The activities' sum over the wall time is the parallelism the phase got.** A phase on one goroutine, one Ingest stream, a Seal, or a Classify of one worker, adds up to its wall time; several streams or workers add up to more. A SealRun that failed is the exception: its time is seal time, but `seal.wall_seconds` and `venn.run.duration{seal}` are the SealRun that sealed the run's, so after one the seal seconds add up to more than the wall time, and `venn.run.cost{seal}` of kind `compute` can exceed that of kind `wall`. A phase whose sum is well below its workers times its wall time didn't keep them busy.
- **A large `client` share means the client is the limit**, at Ingest or at Classify: more workers, streams or CPUs won't make the run faster.
- **`memory_wait` of `other_spill`, and `queue`, are interference from other runs.** Read them beside `venn.run.concurrency`, and compare runs with little of them, or adjust for it.
- **`disk_read` and `disk_write` over the bytes**, `venn.disk.io`, is the throughput the run got from the volume; a large share of them says the volume, not the CPU, sets the run's time.

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.time` | Counter | `s` | Run attributes; `venn.phase`: `ingest`, `seal`, `classify`; `venn.activity`: `compute`, `disk_read`, `disk_write`, `codec`, `client`, `memory_wait`, `queue`; `venn.memory.wait.cause` for `memory_wait`: `own_spill`, `other_spill` | At the end of each Ingest stream, spill, Seal and join task, and when a file is closed, what each activity's time grew by since. Every Classify of a run counts, one that failed included |
| `venn.run.compute` | Histogram | `s` | Run attributes, `venn.join.fallback`, `venn.run.budget_ratio`; `venn.phase` | At the run's end, one per phase: the run's `compute` time in it, `classify` that of its first Classify that ended `OK`, as `venn.run.duration` takes its wall time. The CPU a run took, which Go can't measure per run while runs overlap |
| `venn.run.cost` | Histogram | `s/GiBy` | The same; `venn.cost.kind`: `wall`, `compute` | At the run's end, one per phase and kind: the phase's wall time, as `venn.run.duration`, or its compute time, over the run's data, `venn.run.data`, in GiB. One sample per run, for comparisons with confidence intervals; a run of no data records none. A small run's fixed costs make its cost per GiB large, so compare within one `venn.run.budget_ratio`, and not across very different record sizes |

### The Go runtime's

humus v0.16.0 doesn't start OpenTelemetry's runtime instrumentation, so the sidecar does. It exports, among others, `go.memory.used`, `go.memory.limit` (with `GOMEMLIMIT` set), `go.memory.gc.goal`, `go.memory.allocated`, `go.goroutine.count`, `go.processor.limit` and `go.schedule.duration`, the time goroutines waited for a CPU. Read the [platform's metrics](proposal/v2/metrics.md#sidecar-wide-and-what-comes-from-the-platform) beside them: the container's memory, CPU and throttling come from cAdvisor, not from the sidecar.

The API server's RPC metrics, by method and status code, come from otelgrpc, which humus instruments it with. `venn.errors` adds the `ErrorDetail` reason and the run attributes, which those can't carry.

## The run report

Each run's figures, kept together, are returned to the client and logged with the run ID, so that a client can keep them beside the settings or the experiment's arm it ran with ([Run report](proposal/v2/run-report.md)). The messages are in [`venn.proto`](../proto/venn/v1/venn.proto), and every field is optional: a client that doesn't read them can ignore them. Figures the sidecar doesn't gather yet are left unset; today a report carries:

| Report | Field | What it holds |
|---|---|---|
| `SealReport` | `data.left`, `data.right` | Each side's `records`, `key_bytes` and `value_bytes`, empty keys included; `order_breaks`, as `venn.data.order.breaks` counts them; `key_sizes` and `value_sizes`, the keys and values per log2 size class, element i for class i as `venn.size.class` numbers them, up to the last class that isn't empty; `records_per_key_mean` and `records_per_key_max`, over the sampled keys on that side, which `venn.data.records_per_key` records with the side's 0s; and `partition_skew`, at 64, 256 and 1,024 partitions in that order, as `venn.data.partition.skew`, empty for a side with no bytes |
| | `data.keys_left_only`, `data.keys_right_only`, `data.keys_both` | The distinct non-empty keys on the left only, the right only and both sides, as `venn.data.keys`: exact up to 1,024 distinct keys, and estimated from the key sample past that |
| | `need_bytes` | The memory each algorithm would need for the run, in bytes, as [Estimates](#estimates) works them out: `sort_merge`, `hash`, `grace_64`, `grace_256` and `grace_1024` |
| | `data.streams`, `data.streams_max_concurrent` | The run's committed Ingest streams, and the most of them open at once |
| | `data.sides_overlap` | The share of bytes that arrived while both sides were arriving, as `venn.ingest.sides.overlap` |
| | `ingest.wall_seconds` | From the first Ingest message to the end of the last stream, committed or not |
| | `seal.wall_seconds` | The SealRun that sealed the run: writing what a run that spilled still held, and merging its files |
| | `ingest.read`, `ingest.write`, `ingest.files_created`, and the same of `seal` | What the phase's calls to the run's files did, as [Disk and IO](#disk-and-io) counts them: of its reads and of its writes, the `bytes` asked for, the `operations`, those of them `sequential_operations`, and the `seconds` inside them; and the files it created. `ingest` is the spills of the open run, `seal` its last spill and its merges. Unset for a phase that made no call |
| | `ingest.spills`, `ingest.spills_caused`, and the same of `seal` | The run's spills in the phase, whatever made them, and the spills of other runs its reservations made, as `venn.memory.spills` counts them ([Memory, disk and other runs](#memory-disk-and-other-runs)) |
| | `ingest.memory_peak_bytes`, `ingest.disk_peak_bytes`, and the same of `seal` | The run's own memory and files at their most in the phase. `ingest` is from the run's creation to its SealRun, and takes in a SealRun that failed; `seal` is the SealRun that sealed it, which starts from what the run held |
| | `ingest.concurrency`, `seal.concurrency` | The mean number of other runs active during the phase, weighted by time, as `venn.run.concurrency` |
| | `ingest.seconds`, `seal.seconds` | The phase's time by activity, as [Time](#time) counts it, keyed `compute`, `disk_read`, `disk_write`, `codec`, `client`, `memory_wait_own_spill`, `memory_wait_other_spill` and `queue`, every key there, 0 or not. Their sum over the phase's `wall_seconds` is the parallelism it got. `ingest` takes in the streams that failed, and `seal` a SealRun that failed, as their calls do |
| | `sidecar` | The sidecar that served the run: `id`, its `service.instance.id`, which is `HOSTNAME`, the pod's name in Kubernetes; `memory_budget_bytes`, `disk_limit_bytes`, `join_parallelism`, `max_runs`, and `spill_codec`, the codec its run files are written with; `data_dir_fs_type` and `data_dir_direct_io`, as the resource attributes `venn.data_dir.fs_type` and `venn.data_dir.direct_io` describe the data directory |
| | `diagnostics` | Of a `hash` run's probe pass ([Fallbacks](#fallbacks-and-hashs-diagnostics)): `hash.need_bytes`, its measure, beside the estimate `need_bytes["hash"]`, whether the run fit or fell back; and, of a run sealed as `hash`, `hash.share_bytes`, its share of the budget, and `hash.units`, the units of the larger side a Classify will stream. Of a run that runs `sort_merge`, whether named or fallen back to, `sort_merge`'s, as [its diagnostics](#sort_merges-diagnostics) measure them: `sort_merge.sort_seconds`, the time every block's sort took; `sort_merge.seal_sort_seconds`, the part of it Seal's sorts took; `sort_merge.spill_merge_seconds`, the time the merges of its spills until it was sealed took, writing included, so not those of a spill of the sealed run, which the metric counts; `sort_merge.seal_merges` and `sort_merge.seal_merges_skipped`, the merges of run files the SealRun that sealed the run wrote, and left undone, 0 or 1, as "run sealed" logs them |
| `ClassifyReport` | `results` | The results' totals, counted before the request's region filter, so the same on every `OK` Classify of a run, whatever its regions: `matches`; `largest_match_bytes`, the largest `Match` as `HOT_KEY` measures it; and `records` and `value_bytes` of `left_only`, `right_only`, and each side's values in `Match`es, `both_left` and `both_right`. The metrics of [Results](#results) record them once per run |
| | `usage.wall_seconds` | From the Classify's start to the end of its join |
| | `usage.spills`, `usage.spills_caused`, `usage.memory_peak_bytes`, `usage.disk_peak_bytes`, `usage.concurrency` | The same as the SealReport's, of this Classify: the run's spills while it ran, those of other runs its reservations made, the run's own memory and files at their most from its start to the end of its join, what the run held included, and the other runs active |
| | `memory_granted` | The memory it planned for its workers and their read buffers, over what it would have if no other run held memory, as `venn.classify.memory.granted` |
| | `usage.seconds` | The same as the SealReport's `ingest.seconds`, of this Classify: its join tasks' time, and its own goroutine's while it planned and ended its join. Its `client` is the time its workers waited for their batches to be sent |
| | `usage.read`, `usage.write`, `usage.files_created` | The same as the SealReport's `ingest.read` and the rest, of this Classify's calls: its reads, and the writes of any spill of the run that began while it ran, whichever run's reservation made it. `usage.read.operations` and `usage.read.bytes` are the `diagnostics`' `sort_merge.reads` and `sort_merge.bytes_read` |
| | `workers` | The join workers it ran, at most `VENN_JOIN_PARALLELISM`, as `venn.sort_merge.join.workers` records them. "classify finished" logs what limited them as `venn.join_workers_limit` |
| | `diagnostics` | Of a run sealed as `hash`, its Classify's figures, as "classify finished" logs them: `hash.units`, the units of the larger side it streamed; `hash.held_values`, the larger side's values it held for a `Match`; `hash.table_bytes`, what its table, held values included, took; `hash.reserved_bytes`, what it reserved through the run's account besides the build side's blocks, up front and after; and `hash.batches`, those sent. Of a run that runs `sort_merge`, `sort_merge`'s join figures, as "classify finished" logs them: `sort_merge.join_files` and `sort_merge.join_blocks`, the run files and blocks in memory each worker merged; `sort_merge.join_tasks`; `sort_merge.read_buffer_bytes`, one cursor's read buffer, and `sort_merge.read_reserved_bytes`, reserved for every read buffer and for decoding; `sort_merge.reads` and `sort_merge.bytes_read`, the reads of the run files and the bytes they read; `sort_merge.batches`, those sent; `sort_merge.streamed_keys`, one-sided keys too large for a `Match`, streamed; and `sort_merge.max_match_bytes`, the largest `Match` it could send |

It goes in three places:

- **`SealRunResponse.report`.** A repeated SealRun of a sealed run returns the same report.
- **The last `ClassifyResponse`** of every Classify that ends `OK`, not only the first. Workers send their batches concurrently, so the report is a message of its own, sent after every batch, with no results. A Classify that fails sends no report. A client that counts messages should count batches of results instead.
- **The log.** The "run sealed" and "classify finished" records carry their report as `venn.report`, a JSON object whose keys are the fields' names in `venn.proto`, beside `venn.run_id`, `venn.join.algorithm` and `venn.join.fallback`. Every scalar of each message the report sets is there, zero or not; a message the report doesn't set, an empty map and an empty list are left out. The object is the message's JSON form, which `protojson` reads back: a count above 2^63 − 1 is written as a decimal string, and a NaN or an infinity as `"NaN"`, `"Infinity"` or `"-Infinity"`, as `protojson` writes them. A new "run created" record carries `venn.run_id`, `venn.join.algorithm` and `venn.join.settings`, the algorithm with its settings resolved, as `CreateRunResponse.join_algorithm` returns them: their JSON form, as a string, such as `{"sort_merge":{"max_join_files":0}}`, with the fields' names in `venn.proto` and every setting, zero or not. If they can't be written, the record carries `venn.join.settings_error`, saying why, in its place. The records keep the fields they had before reports, but for two changes: "classify finished"'s `venn.pool_peak_bytes` and `venn.disk_peak_bytes` are the run's own peaks since its creation, no longer the pool's and the disk's since the process started; and its `venn.go_peak_bytes`, which was the whole process's, is gone, since [the Go runtime's](#the-go-runtimes) metrics record it.

## The local stack

`poc/compose.yaml` runs the sidecar with an observability stack around it, so that its metrics, logs and traces can be seen, and [the advisor](#the-advisor) run on them. It works with `podman compose` and `docker compose`; the Makefile uses whichever engine it finds.

```sh
cd poc
make stack-up                          # build the image, write a test certificate, start the stack
make stack-drive DRIVE_FLAGS='-runs 40' # drive reconciliations through it
make advise ADVISE_FLAGS='-window 1h'   # recommend a configuration
make stack-down                        # take it down, and its volumes
```

| Service | What it is | On the host |
|---|---|---|
| `sidecar-0`, `sidecar-1` | Two sidecars, 1 GiB each (`VENN_STACK_MEMORY`) and no swap, exporting metrics, logs and traces over OTLP to the collector. Two, so that a comparison of arms can count sidecars, not only runs | API at `127.0.0.1:7443` and `127.0.0.1:7444`, with the certificate in `.local/stack/tls` |
| `otelcol` | An OpenTelemetry Collector, which sends each signal to its backend's own OTLP endpoint: metrics to Mimir's `/otlp/v1/metrics`, logs to Loki's `/otlp/v1/logs`, traces to Tempo | |
| `mimir` | Mimir, as one process, with multitenancy off | `http://127.0.0.1:9009`; PromQL at `/prometheus/api/v1/query` |
| `loki` | Loki, as one process | `http://127.0.0.1:3100` |
| `tempo` | Tempo, as one process | `http://127.0.0.1:3200` |
| `grafana` | Grafana, with Mimir, Loki and Tempo provisioned as data sources, and anonymous access | `http://127.0.0.1:3000` |

The sidecars export their metrics once a minute, so a run shows in Mimir up to a minute after it ends. Their records reach Loki as they are logged. The stack keeps its data in its containers: `make stack-down` drops it.

**Driving runs.** `e2e/gen/cmd/drive` takes runs through their whole life, from CreateRun to DeleteRun, on data from the e2e generator. Each run draws a sidecar, a workload (`payments` or `card_settlement`), an arm and a size at random, as an [experiment](proposal/v2/experiments.md) would; `-h` lists its flags. An arm is written as the algorithm's name, then a colon and its settings, as in `-arms 'sort_merge;hash;sort_merge:max_join_files=4'`. To see runs spill, start the stack with a small container, such as `VENN_STACK_MEMORY=32m VENN_STACK_GOMEMLIMIT=28MiB make stack-up`, and drive runs of hundreds of MiB (`-max-bytes 768MiB`).

**Names in Mimir.** Mimir's OTLP ingestion translates the metrics' names for PromQL, with `otel_metric_suffixes_enabled`, which the stack sets: dots become underscores, and the unit, and `_total` on counters, are added. `venn.time` becomes `venn_time_seconds_total`, `venn.run.data` `venn_run_data_bytes`, and `venn.run.cost` `venn_run_cost_seconds_per_GiBy`; a unit in braces is left out, as in `venn_run_created_total`, and a gauge of unit `1` gains `_ratio`, as in `venn_config_ratio`. Attributes become labels the same way: `venn.join.algorithm` is `venn_join_algorithm`. `service.name` becomes the `job` label, `venn-sidecar`, and `service.instance.id` the `instance` label.

**Records in Loki.** An OTLP log record's attributes are kept as structured metadata, flattened: "run sealed"'s `venn.report`, a group, becomes one label per field, so its `need_bytes["hash"]` is `venn_report_need_bytes_hash` and its `data.left.key_bytes` `venn_report_data_left_key_bytes`. The record's line is its message, such as `run sealed`.

## The advisor

`venn-advisor`, in `poc/cmd/venn-advisor`, recommends a configuration from a window of the sidecars' telemetry: their metrics, from Mimir's Prometheus-compatible API, and their run reports, from Loki. Each value comes with the figures behind it and a confidence, and a rule without enough runs says "not enough runs" instead of guessing.

```sh
go run ./cmd/venn-advisor -mimir http://127.0.0.1:9009 -loki http://127.0.0.1:3100 -window 1h
go run ./cmd/venn-advisor -window 24h -workload payments -format json
```

| Flag | Default | Meaning |
|---|---|---|
| `-mimir`, `-mimir-path` | `http://127.0.0.1:9009`, `/prometheus/api/v1/query` | Mimir's base URL, and its instant query API's path |
| `-loki`, `-loki-path` | `http://127.0.0.1:3100`, `/loki/api/v1/query_range` | Loki's base URL, and its range query API's path |
| `-tenant` | none | Sent to both as `X-Scope-OrgID`. Leave it empty where multitenancy is off |
| `-window`, `-end` | `24h`, now | The window, and its end in RFC 3339. Every figure is of runs that ended in it |
| `-workload` | every workload | Advise on runs with this `venn.workload` only |
| `-min-runs` | `10` | The fewest runs a rule decides on, and an arm is compared on |
| `-job`, `-loki-selector` | `venn-sidecar`, `{service_name="venn-sidecar"}` | How the sidecar's series and records are found: every Mimir query matches the `job` label |
| `-format` | `text` | `text`, or `json` for automation |
| `-record` | none | Writes every response to `mimir.json` and `loki.json` in a directory, for the golden tests to replay |

**The rules.** Each is from something already documented or measured.

- **Memory.** The [sizing rule](design.md#sizing-the-budget-a-join-runs-at-full-speed-in), a budget of at least `sqrt(0.3 MiB × workers × data)`, applied to the 95th percentile of `venn.run.data`, with `workers` `VENN_JOIN_PARALLELISM` from `venn.config`. The percentile is interpolated within its histogram bucket, as PromQL's `histogram_quantile` does, and the buckets grow by factors of 4, so the evidence names the bucket's bounds. If the budget is short, the container's limit is raised to at least the need over 70%, rounded up to 64 MiB, and at least what `GOMEMLIMIT` already implies, and the budget and `GOMEMLIMIT` with it, to 70% and 90% of the limit, the shares [Configuration](#configuration) gives them; the budget is never below the need, and `GOMEMLIMIT` never lowered. Mimir doesn't hold the container's limit, so it is advised as a floor. Otherwise it keeps the budget and `GOMEMLIMIT` as they are: the rule only raises. If the percentile is past the histogram's last bucket, it is only a lower bound, and the confidence is low.
- **Spill codec.** `s2` only when reading and writing run files, `venn.time`'s `disk_read` and `disk_write`, take most of the runs' time, leaving out the time waiting on the client; and not then if the [codec trial](#codec) says s2 would save under a tenth of the bytes. Files already written with `zstd` keep it, since there is no trial of s2 to compare. Otherwise `none`.
- **Join parallelism.** Raised, to twice what it is or `GOMAXPROCS` if that is less, only when joining, `venn.run.duration{classify}`, takes most of the runs' wall time; most Classify calls ran every worker allowed (`venn.sort_merge.join.workers` with `venn.limit.reason` `none`); Classify waits on the client for less than half its time; and cores are idle, `go.processor.limit` above the parallelism. Otherwise kept. `venn.sort_merge.join.workers` is `sort_merge`'s alone, so with no `sort_merge` Classify in the window, it is kept and says so.
- **Algorithm and settings,** per workload and `venn.run.budget_ratio`: from the run reports, the arm, an algorithm with its settings as "run created" logs them, that costs least: its runs' wall seconds, ingest, Seal and their first `OK` Classify, over their GiB of data. A run that fell back counts against the arm that named it. A run whose "run created" is before the window has unknown settings, so it is left out, and counted in the evidence. Each arm's 95% interval treats each sidecar as a cluster, since runs on one sidecar aren't independent: a ratio of totals, its variance from each sidecar's residual, with Student's t. An arm on one sidecar has no interval. See [Experiments](proposal/v2/experiments.md).
- **Whether `hash` would fit,** per workload, before any run names it: the share of `sort_merge` runs whose `need_bytes["hash"]` is within half the budget, and what it would save, the seconds `sort_merge` spent sorting blocks during ingest over the ingest's compute. It says to try `hash` when it would fit at least half the runs and save at least a tenth of the ingest's compute. See [Experiments › Example](proposal/v2/experiments.md#example-would-hash-suit-a-workload).

**Confidence.** A rule decided on fewer than `-min-runs` runs is "not enough runs", and gives no value. Past that, a rule's confidence is low below 3 times `-min-runs`, medium below 10 times, and high after. A comparison of arms is low when only one arm has enough runs, when an arm has no interval, or when the cheapest arm's interval overlaps another's; medium when it is clear of every other's; and high when, besides, every arm has 3 times `-min-runs` runs.

**Counting runs in a window.** A counter's first sample is lost to `increase()`, and a series born in the window, such as a new pod's, may have only one. So the advisor takes each series' growth as its last value less its value before the window, 0 for a series born in it, and `increase()` only for a series whose counter reset, as a restarted sidecar's does.

**Determinism.** The same responses always give the same advice: everything is sorted, and the window ends at `-end`, not when the advisor runs. Its golden tests check this, on responses recorded from the local stack.
