# Metrics

Part of [Proposal v2](README.md), a draft.

The metrics v2 adds, and the rules for comparing algorithms with them. Each table gives a metric's name, instrument, unit, attributes, where it is recorded, and the decision it informs. The CLI of [#6](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/6) reads them.

## Conventions

- **OpenTelemetry,** which the POC already exports (`VENN_METRICS_EXPORTER`), not the Prometheus endpoint of [v1 §14](../../PROPOSAL.md#14-observability) ([PLAN.md §2](../../PLAN.md#2-deviations-from-the-proposal)). Metric names are lowercase and dotted, under `venn.`. Mimir translates them for PromQL (#6).
- **Units** are UCUM, as OpenTelemetry uses them: `s`, `By`, and counts in braces, such as `{record}`.
- **Attributes** are under `venn.`, apart from `rpc.method`.
- **No run ID** on any metric, since one series per run would grow without limit. The logs carry the run ID ([Logs](assignment.md#logs)).
- **No call per record.** Each metric is recorded once per block, spill, merge, task, read, batch, Ingest stream, Seal, Classify or run. The only exception is the [key sample](#keys), about one call per 1,024 keys. Durations are timed around those units, never around a record. A run's attribute set is built at CreateRun, and again at Seal and on a fallback, so that recording allocates nothing. A test holds the sidecar to this ([Testing](testing.md)).
- **Series per pod.** The exporter adds the sidecar's resource attributes, such as its pod. Where each pod runs one reconciliation, as a Kubernetes Job with the sidecar beside it would, those attributes bring back about one set of series per run. The metrics are meant to be added up across sidecars, and #6's stack should do that before it stores them ([open question 11](open-questions.md#11-series-per-pod)).

## Run attributes

Every metric about a run carries these four attributes. #5 asks for `venn.join.algorithm` on every metric. The [sidecar-wide metrics](#sidecar-wide) are the exception, because they aren't about one run.

| Attribute | Values |
|---|---|
| `venn.join.algorithm` | The algorithm the run was assigned: `sort_merge` or `hash` |
| `venn.join.fallback` | `true` once the run has fallen back to `sort_merge` ([the fallback rule](fallback.md#the-fallback-rule)), `false` until then |
| `venn.assignment` | `random`, or `pinned` when the client chose the algorithm ([Random assignment](assignment.md)) |
| `venn.workload` | The client's label ([The workload label](workload.md)), absent when it set none |

The [outcome metrics](#outcome-per-run) carry one more, known from Seal on:

| Attribute | Values |
|---|---|
| `venn.run.budget_ratio` | The run's data over the memory budget, at Seal: `under_1`, `1_to_10`, `10_to_100` or `over_100`. It depends only on the data and the budget. Whether a run spilled would also depend on the algorithm and on other runs, so it isn't used |

## Where the time goes

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.join.worker.time` | Counter | `s` | `venn.activity`: `read` (in reads of run files), `send_wait` (waiting for the sender), and the algorithm's own work: `merge` for `sort_merge`; `build` and `probe` for `hash`. `venn.spill.codec`: `none`, `s2` or `zstd` | By each join worker, at the end of each task (`internal/join`) | A high `read`: a spill codec, or read-ahead (#6). A high `send_wait`: the client is the limit, and more workers won't help. A high `merge` or `probe` with CPUs idle: more workers (#6). Join CPU per algorithm |
| `venn.join.workers` | Histogram | `{worker}` | | Each Classify, once planned (`internal/join`) | How often a Classify runs fewer workers than `VENN_JOIN_PARALLELISM` ([v1 §8.4](../../PROPOSAL.md#84-join-planning)): the sizing rule, and the parallelism rule of #6 |
| `venn.join.read_buffer` | Histogram | `By` | | Each `sort_merge` Classify, once planned | How far read buffers shrink below 256 KiB: the sizing rule (v1 §8.4) |
| `venn.spill.duration` | Histogram | `s` | `venn.activity`: `merge`, `encode` (when a codec is set), `write`. `venn.spill.codec` | Once per activity of each spill (`internal/buffer`, `internal/spill`) | A high `write`: a codec (#6). `merge` and `encode` stall the run's streams, a [known limitation](../../../README.md#known-limitations): whether an overlapped spill is worth building. A `hash` spill has no `merge` |
| `venn.seal.duration` | Histogram | `s` | `venn.activity`: `spill` (the last file), `merge` (Seal's merge of files), `probe` (`hash`'s probe pass), `convert` (a fallback's conversion) | Once per activity of each Seal that seals (`internal/run`) | What Seal costs each algorithm, and how often merges and conversions run |

## What the sort sees

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.block.sort.duration` | Histogram | `s` | | Each block, whenever it is sorted: by the writer that filled it, or by the spill or Seal that takes it partly full (`internal/buffer`) | The share of ingest that goes on sorting, which `hash` and `presorted_merge` would save. Measured on `sort_merge` before `hash` is built ([Delivery order](README.md#delivery-order)) |
| `venn.block.sort.entries` | Counter | `{entry}` | | The same | With the duration, the cost of sorting per entry |
| `venn.block.sort.tied` | Counter | `{entry}` | | The same: the entries whose hash equals the one before, once sorted | Duplicate keys, whose key bytes the sort must compare |
| `venn.merge.sources` | Histogram | `{source}` | `venn.phase`: `spill`, `compact`, `join` | Each merge: of a spill, of Seal's merge of files, or of a join task (`internal/buffer`, `internal/join`) | Fan-in. In `join`: how far runs are past the sizing rule (v1 §8.4), and when Seal should merge files ([Later candidates](algorithms.md#later-candidates)) |
| `venn.merge.key_compares` | Counter | `{compare}` | `venn.phase` | Each merge, at its end | Comparisons of key bytes after equal hashes |
| `venn.merge.records` | Counter | `{record}` | `venn.phase` | Each merge, at its end | How many times each record is merged, and with the merge's time, its cost per record |

## Keys

A key's records on one side are its *group* on that side. Keys are sampled by hash: a key is in the sample if the low 10 bits of its hash are zero, about one key in 1,024. Empty keys hash to 0, so they are left out. The sample is the same keys in every run, and needs no state.

These metrics describe the data, not the algorithm, so only runs drawn at random for `sort_merge` record them, during the run's first Classify, at the end of each task. Those runs are a fair sample of the workload. Pinned runs, and runs drawn for other algorithms, don't record them.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.key.group.records` | Histogram | `{record}` | `venn.side` | Each sampled key, by the join worker that finishes it | Records per key on each side: 0 means a one-sided key, and more than 1 a duplicate. How much `hash` would hold |
| `venn.key.group.size` | Histogram | `By` | `venn.side` | The same | The bytes of a key's group on each side: the sizes of `Match`es against `VENN_MAX_MATCH_BYTES` |
| `venn.key.size` | Histogram | `By` | | The same | Key length, which drives the cost of comparing keys and of `hash`'s table |

## Whether to sort at all

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.run.side.bytes` | Histogram | `By` | `venn.side`; `venn.side.smaller`: `true` for the side with fewer bytes, the left on a tie | Each run, at Seal (`internal/run`) | Whether the smaller side would fit `hash`. Before `hash` exists, the smaller side and as much again, where most keys have one record on each side ([Keys](#keys)), estimates what `hash` would need |
| `venn.run.side.records` | Histogram | `{record}` | `venn.side`, `venn.side.smaller` | Each run, at Seal | Record size, and the size of `hash`'s table |
| `venn.ingest.order_breaks` | Histogram | `{record}` | `venn.side` | Each Ingest stream when it ends, once per side it carried (`internal/run`) | The records whose key sorted before the previous key on the same stream and side. 0 means the stream arrived in key order. Whether `presorted_merge` is worth building |
| `venn.hash.memory` | Histogram | `By` | | Each probe pass of a run assigned `hash`, whether the run fits or not | What a `hash` Classify needs ([the probe pass](hash.md#seal-the-probe-pass)), against the budget: whether half of it is the right share, and how often `hash` applies |

The order check compares each record's key with the previous one on its stream and side. It is the one cost per record that v2 adds. If it shows in `venn.run.busy`, it can be made on a sample of messages instead.

## Outcome per run

These are recorded once per run, when its first Classify ends `OK`, so that a run counts once however often it is classified. A run whose Classify never ends `OK` isn't here: `venn.run.ended` counts it ([Runs, fallbacks and errors](#runs-fallbacks-and-errors)), and a comparison reads both. Each metric carries `venn.run.budget_ratio` besides the run attributes.

The raw values let a comparison add runs up, as total seconds over total GiB. `venn.run.cost` divides each run's times by its data instead, so that each run is one sample of cost per GiB.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.run.data` | Histogram | `By` | | The run's data: the key and value bytes of both sides | Run size: the sizing rule applied to its 95th percentile (#6). The denominator of every cost per GiB |
| `venn.run.duration` | Histogram | `s` | `venn.phase`: `ingest`, `seal`, `classify` | `ingest`: from the run's first Ingest message to the end of its last stream. `seal`: the SealRun that sealed it. `classify`: its first `OK` Classify | Wall time |
| `venn.run.busy` | Histogram | `s` | `venn.phase` | The time the sidecar spent working for the run in each phase: copying, sorting, merging, encoding, probing and emitting, but not waiting on the client, the disk or the sender | CPU, which Go can't measure per run while runs overlap, so this stands in for it |
| `venn.run.cost` | Histogram | `s/GiBy` | `venn.phase`; `venn.cost.kind`: `wall` (from `venn.run.duration`) or `busy` (from `venn.run.busy`) | The same times over the run's data, for runs with data | One sample per run of cost per GiB: the comparison between algorithms, with confidence intervals, and their weights (#6) |
| `venn.run.written` | Histogram | `By` | | Bytes written to the run's files | Over `venn.run.data`: 1 is the data written once. Seal's merges and conversions add to it |
| `venn.run.read` | Histogram | `By` | | Bytes read from the run's files, by Seal and by its first `OK` Classify | Over `venn.run.data`: `hash`'s second read, and what a slow volume costs |
| `venn.run.memory.peak` | Histogram | `By` | | The most the run had reserved from the pool at once. The pool will need to count reservations per run, which it doesn't today | Memory per algorithm, against the budget |

A small run's fixed costs make its cost per GiB large, so `venn.run.cost` should be compared within one `venn.run.budget_ratio`.

## Runs, fallbacks and errors

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.run.created` | Counter | `{run}` | | At CreateRun (`internal/api`) | The sample-ratio check of [Reading a comparison](#reading-a-comparison): each algorithm's share of random runs should match its weight |
| `venn.run.ended` | Counter | `{run}` | `venn.run.outcome`: `classified` (a Classify ended `OK`), `failed` (the run went `FAILED`, or every Classify of it failed), `unclassified` (it was deleted without a Classify) | At DeleteRun, and at shutdown for the runs still there | Failure rates per algorithm |
| `venn.join.fallbacks` | Counter | `{run}` | `venn.fallback.stage`: `ingest` or `seal`; `venn.fallback.reason` ([How `hash` falls back](hash.md#how-hash-falls-back)) | When a run falls back | How often an algorithm's precondition fails, where and why: part of what assigning it costs |
| `venn.errors` | Counter | `{error}` | `rpc.method`; `venn.error.reason`: the `ErrorDetail` reason, such as `MEMORY_EXHAUSTED` | Each RPC that ends with an `ErrorDetail`, with the run attributes when the run is known (`internal/api`) | Errors per algorithm, which otelgrpc's RPC metrics can't split by run attributes |
| `venn.join.weight` | Gauge | `1` | `venn.join.algorithm` only | At startup, each algorithm's weight in `VENN_JOIN_ALGORITHMS` | Which weights were in force, so that a comparison uses runs drawn under the same ones |

## Sidecar-wide

v1 §14 listed most of these, and the POC doesn't record them. They carry no run attributes. Values that add up across sidecars are UpDownCounters, as OpenTelemetry's conventions have them.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.memory.limit` | UpDownCounter, observed | `By` | | When exported | The budget, for every ratio against it |
| `venn.memory.reserved` | UpDownCounter, observed | `By` | | When exported, from the pool (`internal/mem`) | Use of the budget |
| `venn.memory.idle` | UpDownCounter, observed | `By` | | The same | Idle blocks held for the next records |
| `venn.disk.used`, `venn.disk.limit` | UpDownCounter, observed | `By` | | When exported, from disk accounting (`internal/spill`) | Disk headroom |
| `venn.run.count` | UpDownCounter, observed | `{run}` | `venn.run.state`: `open`, `sealed`, `failed` | When exported, from the run manager | How many runs share the pool |
| `venn.join.parallelism` | UpDownCounter, observed | `{worker}` | | When exported: `VENN_JOIN_PARALLELISM` | The parallelism rule of #6, with the CPUs below |

The process's CPU time and the CPUs the Go runtime may use (`process.cpu.time`, `go.processor.limit`), and the runtime's memory, which the container limit and `GOMEMLIMIT` are set against, come from OpenTelemetry's runtime and process instrumentation ([open question 8](open-questions.md#8-go-runtime-metrics)).

## Reading a comparison

These rules are for the CLI of #6, and for anyone comparing algorithms by hand:

- **Only random runs.** Pinned runs were chosen, not drawn, so they are left out.
- **By assignment.** A run that fell back counts against the algorithm it was assigned, since choosing an algorithm also costs its fallbacks. The runs that didn't fall back aren't a fair sample, because they are the ones that suited the algorithm: `venn.join.fallback` shows what an algorithm costs where it applies, not how it compares.
- **Failures as well as cost.** The outcome metrics leave out runs that never classified, so a comparison reads `venn.run.ended` and `venn.errors` beside them.
- **Check the shares first.** If an algorithm's share of `venn.run.created` differs from its weight by more than chance allows, something other than the draw is choosing the algorithm, and the comparison can't be trusted.
- **The same weights, the same workload.** Compare runs drawn under the same `venn.join.weight`, within one `venn.workload`.
- **In total and per run.** Add runs up, as the sum of `venn.run.duration` over the sum of `venn.run.data`, for what an algorithm costs in all. Use `venn.run.cost`, one sample per run, for its spread, within one `venn.run.budget_ratio`.
- **Runs aren't independent.** Runs on one sidecar share its machine and its pool, so a confidence interval should treat each sidecar as a cluster where the stored metrics still tell sidecars apart ([open question 11](open-questions.md#11-series-per-pod)). An algorithm's runs can also slow the other runs in the pool, so a comparison measures each algorithm in the mix its weights make, not alone. Windows with different weights show how much the mix matters.

## Open questions

- [5. Histogram buckets](open-questions.md#5-histogram-buckets)
- [6. The key sample's rate](open-questions.md#6-the-key-samples-rate)
- [7. The order check's cost](open-questions.md#7-the-order-checks-cost)
- [8. Go runtime metrics](open-questions.md#8-go-runtime-metrics)
- [11. Series per pod](open-questions.md#11-series-per-pod)
