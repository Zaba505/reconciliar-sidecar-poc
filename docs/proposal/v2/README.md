# Proposal v2: Join algorithms for `venn-sidecar`

| | |
|---|---|
| **Status** | Draft |
| **Date** | 2026-11-30 |
| **Builds on** | [PROPOSAL.md](../../PROPOSAL.md) (v1). v1 stays as it is: it describes the POC as built, and the `§` references in the code point at its sections. Everything this draft doesn't change is as v1 says. |
| **Issue** | [#5](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/5) |
| **API** | `venn.v1`, with new fields and messages, and one change that isn't additive: CreateRun requires an algorithm ([API](api.md)) |

This README walks through the proposal. Each part has a document of its own, listed under [Documents](#documents). In every document, v1 §n is a section of [PROPOSAL.md](../../PROPOSAL.md).

---

## Summary

v1's engine is one join algorithm: sorted runs and a streaming merge ([v1 §8](../../PROPOSAL.md#8-engine-internals)). It is a safe default, but it isn't the fastest algorithm for every workload, and which one is fastest depends on the data. This draft proposes five things:

1. **An [engine interface](engine.md)** behind which an algorithm stores a run and joins it. v1's engine becomes the algorithm `sort_merge`, unchanged.
2. **A second algorithm, [`hash`](hash.md).** It holds the smaller side in a table and streams the larger side past it, so that neither side is sorted.
3. **The client names each run's algorithm** at `CreateRun`, with that algorithm's own settings, in a `oneof` with a message per algorithm ([API](api.md)). An algorithm whose precondition fails [falls back](fallback.md) to `sort_merge` before any result is sent, and the client is told. Every algorithm therefore accepts the same inputs and returns the same results.
4. **Measurements of the data and the IO** that are the same for every run, whatever its algorithm ([Metrics](metrics.md)). From a run under any algorithm, they estimate whether each other algorithm would fit, and they show where the time, the IO and the memory went, so that settings and containers can be tuned. Each run's figures go back to the client in a [run report](run-report.md), and fleet metrics add runs up, labelled by algorithm and by a [workload label](workload.md) the client sets.
5. **Experiments run by the client.** A client compares algorithms, or settings, by varying what it names across its runs ([Experiments](experiments.md)). The CLI of [#6](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/6) reads the reports and metrics.

---

## Why

Sorted runs won the bucket evaluation as a default ([v1 §18](../../PROPOSAL.md#18-alternatives-considered)), but the same evaluation found workloads where they aren't the best:

- **Data far over the budget.** At 10 GiB under a 32 MiB budget, 320 times the budget, the two designs that store keys and values apart took about 82 s for ingest and join, against 103 s for sorted runs. Sorted runs had 403 files there, and the join ran on one worker ([evaluation](../../BUCKET_ARCHITECTURE_EVALUATION.md#when-the-data-far-outgrows-the-budget)).
- **One small side.** A hash join that builds a table from the smaller side doesn't have to sort the larger side, as long as the smaller side fits in the budget.
- **Data that arrives sorted.** Input already sorted by key needs no sort at all, but the sidecar sorts by a hash of the key, which throws that order away.

Two things are missing before any of these can be acted on:

- **Measurements from the workload itself.** The POC logs totals per run and records no metrics of its own. Nothing measures the data's shape, how much of ingest goes on sorting, which is what a hash join would save, or what the volume does with the sidecar's reads and writes. The evaluation's numbers come from one machine and generated data.
- **A safe way to try another algorithm on live traffic.** A team that suspects another algorithm suits its workload has no way to find out without risking its runs.

The evidence for the first case needs a caution. The designs that won at 320 times the budget weren't hash joins: they stored keys and values apart. Both were also the slowest when page cache was scarce: 107 s and 114 s at 10 GiB under 128 MiB in a 256 MiB container, against 51 s for sorted runs. v2's first two algorithms don't target that case. [Later candidates](algorithms.md#later-candidates) lists the ones that do, and the [metrics](metrics.md) measure how often it happens.

---

## Scope

v2 changes:

- the engine, which gets an [interface](engine.md) and a [second algorithm](hash.md);
- `CreateRun`, which requires the algorithm and its settings and takes a [workload label](workload.md), and `SealRun` and `Classify`, which report what ran and each run's figures ([API](api.md));
- the [metrics](metrics.md), which [v1 §14](../../PROPOSAL.md#14-observability) listed and the POC never built, and the [run report](run-report.md);
- [configuration](#configuration) and [tests](testing.md).

v2 doesn't change:

- the results or the run lifecycle ([v1 §5](../../PROPOSAL.md#5-design-overview) to [v1 §10](../../PROPOSAL.md#10-failure-semantics)). [What holds whatever the algorithm](guarantees.md) lists what holds for every algorithm;
- the errors, with two exceptions: a CreateRun that names no algorithm is `INVALID_REQUEST` ([API](api.md)), and a SealRun that converts a run can fail with `MEMORY_EXHAUSTED` ([Differences a client can see](guarantees.md#differences-a-client-can-see));
- `sort_merge`, which is v1 §8 as built, with one setting added;
- the number of sides. More than two per run is left to a v3 proposal.

The eight points [#5](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/5) asks this draft to settle:

| # | Point | Where | Status |
|---|---|---|---|
| 1 | Which algorithms come first, and the engine interface | [Algorithms](algorithms.md), [`hash`](hash.md), [Engine interface](engine.md) | Settled: `sort_merge`, then `hash`, then others from measurements, each with its own settings. Open questions [1](open-questions.md#1-hashs-default-share-of-the-budget), [2](open-questions.md#2-a-cheaper-probe-pass) and [7](open-questions.md#7-a-hash-classify-short-of-memory) are details of `hash` |
| 2 | Choosing at `CreateRun`, and what happens when a precondition fails partway | [Choosing and falling back](fallback.md) | Settled: the client names the algorithm. A failed precondition falls back to `sort_merge` before any result is sent, and is reported and counted |
| 3 | What holds whatever the algorithm, and whether every algorithm accepts the same inputs | [Guarantees](guarantees.md) | Settled: every algorithm accepts the same inputs. The differences a client can still see are listed and accepted |
| 4 | The metrics | [Metrics](metrics.md), [Run report](run-report.md) | Settled: data shape, IO, time and memory, measured the same for every run, as fleet metrics and as each run's report. Open questions [3](open-questions.md#3-histogram-buckets) to [6](open-questions.md#6-the-spill-codec-as-a-setting-of-the-run) and [8](open-questions.md#8-aggregating-metrics-across-sidecars) |
| 5 | Random assignment | [Experiments](experiments.md) | Replaced: the sidecar draws nothing. The client names every run's algorithm and runs its own experiments. Open question [9](open-questions.md#9-a-label-for-an-experiments-arm) |
| 6 | A `workload` label on `CreateRun` | [The workload label](workload.md) | Settled |
| 7 | The API stays `venn.v1` | [API](api.md) | Confirmed. Requiring an algorithm isn't additive, which is acceptable only because `venn.v1` hasn't been released |
| 8 | Testing every algorithm | [Testing](testing.md) | Settled |

---

## A run under v2

```mermaid
flowchart LR
  Create["CreateRun<br/>the client names<br/>the algorithm"] --> Ingest["Ingest<br/>data shape measured;<br/>checked at each spill"]
  Ingest --> Seal["SealRun<br/>estimates; checked by<br/>hash's probe pass;<br/>report returned"]
  Seal --> Classify["Classify<br/>results are sent:<br/>nothing is checked"]
  Ingest -. "a check fails" .-> FB["Fall back to sort_merge:<br/>sort the blocks in memory,<br/>convert the files at Seal"]
  Seal -. "a check fails" .-> FB
  FB --> Classify
```

1. **`CreateRun` names the algorithm.** The client sets one member of `join_algorithm`'s `oneof`, such as `hash`, with any of that algorithm's settings, such as `hash`'s share of the budget. The response returns the settings with every default filled in. The client can also give the run a `workload` label, which labels its metrics and changes nothing else. See [API](api.md) and [The workload label](workload.md).
2. **Ingest measures the data, then stores it the algorithm's way.** The run manager measures each record the same way for every run: sizes, a sample of keys, ranges of the hash, and whether keys arrive in order. Then the algorithm stores it. `sort_merge` sorts each block when it fills and spills sorted runs, as in v1. `hash` keeps each side in blocks of its own, never sorted, and checks at each spill that the smaller side could still fit. See [Data shape](metrics.md#data-shape), [Algorithms](algorithms.md) and [`hash`](hash.md#ingest).
3. **SealRun estimates, checks, and reports.** From the data shape, the sidecar estimates whether each algorithm would fit this run. `hash` reads the larger side once, sending nothing, to measure what a Classify will need, and converts the run to sorted runs if it won't fit. SealRunResponse returns the algorithm every Classify will use, any fallback, and the run's report so far. See [`hash`'s probe pass](hash.md#seal-the-probe-pass) and [Run report](run-report.md).
4. **A failed check falls back, and never fails.** Every check is made before any result is sent, so a run whose check fails switches to `sort_merge` for good, and the client sees no error, only the fallback in SealRunResponse. See [Choosing at `CreateRun`, and falling back](fallback.md).
5. **Classify checks no preconditions.** Its results are those `sort_merge` would return. What a client can still see differ, such as timing, batching, when `HOT_KEY` comes and some retryable errors, is listed and accepted in [What holds whatever the algorithm](guarantees.md). The last response of a Classify that ends `OK` carries its report.
6. **The client compares.** It keeps each run's arm beside its report, and compares algorithms or settings within a workload, while the fleet metrics show what runs cost, how often they fall back, and how full the sidecars are. See [Experiments](experiments.md) and [Metrics](metrics.md).

Behind all of this is one [engine interface](engine.md) that every algorithm implements, and a [test plan](testing.md) that runs the oracle's property tests and the end-to-end suite against every algorithm.

---

## Documents

| Document | What it covers |
|---|---|
| [algorithms.md](algorithms.md) | Which algorithms come first, `sort_merge` and its setting, and the candidates for later |
| [hash.md](hash.md) | The `hash` algorithm: its Ingest, its table, its probe pass at Seal, its Classify, and how it falls back |
| [engine.md](engine.md) | The engine interface every algorithm implements, and the rules an algorithm must follow |
| [fallback.md](fallback.md) | Why the algorithm is chosen at `CreateRun`, and the rule for falling back when a precondition fails |
| [guarantees.md](guarantees.md) | What holds whatever the algorithm, and the differences a client can still see |
| [api.md](api.md) | The required `oneof` of algorithms and their settings, what SealRun reports, and why the API stays `venn.v1` |
| [metrics.md](metrics.md) | What is measured and how: data shape, estimates, time, IO, memory, results and outcomes, each algorithm's diagnostics, and what comes from the platform instead |
| [run-report.md](run-report.md) | Each run's figures, returned to the client and logged |
| [experiments.md](experiments.md) | How a client compares algorithms and settings, and what to watch for when runs share a sidecar |
| [workload.md](workload.md) | The `workload` label on `CreateRun` |
| [testing.md](testing.md) | How every algorithm, and every measurement, is tested |
| [alternatives.md](alternatives.md) | The alternatives considered |
| [open-questions.md](open-questions.md) | The questions left open for production, with the answer the POC is built with, and those settled since the first draft |

---

## Configuration

One new variable. [v1 §11](../../PROPOSAL.md#11-configuration)'s are unchanged. An algorithm's settings are part of each request, not variables ([API](api.md)).

| Variable | Default | Described in |
|---|---|---|
| `VENN_WORKLOADS` | unset | [The workload label](workload.md#configuration) |

As with every variable, a bad value stops the sidecar at startup, naming the variable.

---

## Delivery order

The implementation stories, to be filed once this draft is approved, in this order:

1. **Measurements on `sort_merge`**, with no change in results or errors: data shape, estimates, time, IO and per-run accounts, as [fleet metrics](metrics.md) and the [run report](run-report.md), whose fields are additive. They tell whether `hash` would fit a workload and what it would save, before it is built, and give #6 real data.
2. **The engine interface** ([Engine interface](engine.md)), with `sort_merge` moved behind it and no change in behaviour.
3. **The API** ([API](api.md), [The workload label](workload.md)): the required `oneof`, `sort_merge`'s setting, the workload label, and fallbacks in SealRunResponse, with `sort_merge` as the only algorithm.
4. **`hash`** ([`hash`](hash.md)), with the [tests](testing.md).
5. **Later candidates** ([Later candidates](algorithms.md#later-candidates)), each with the measurements that justify it.

The CLI of #6 can start after story 1, on recorded reports and metrics. Its advice on settings needs story 3, and its comparisons of algorithms story 4.

---

## Open questions

Nine questions stay open for a production version, and none blocks the POC: [open-questions.md](open-questions.md) gives each the safe answer the POC is built with. It also lists those settled since the first draft, and each document links to those it raises.
