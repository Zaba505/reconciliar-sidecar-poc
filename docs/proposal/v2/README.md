# Proposal v2: Join algorithms for `venn-sidecar`

| | |
|---|---|
| **Status** | Draft |
| **Date** | 2026-11-30 |
| **Builds on** | [PROPOSAL.md](../../PROPOSAL.md) (v1). v1 stays as it is: it describes the POC as built, and the `§` references in the code point at its sections. Everything this draft doesn't change is as v1 says. |
| **Issue** | [#5](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/5) |
| **API** | `venn.v1`, with three fields added ([API](api.md)) |

This README walks through the proposal. Each part has a document of its own, listed under [Documents](#documents). In every document, v1 §n is a section of [PROPOSAL.md](../../PROPOSAL.md).

---

## Summary

v1's engine is one join algorithm: sorted runs and a streaming merge ([v1 §8](../../PROPOSAL.md#8-engine-internals)). It is a safe default, but it isn't the fastest algorithm for every workload, and which one is fastest depends on the data. This draft proposes four things:

1. **An [engine interface](engine.md)** behind which an algorithm stores a run and joins it. v1's engine becomes the algorithm `sort_merge`, unchanged, and stays the default.
2. **A second algorithm, [`hash`](hash.md).** It holds the smaller side in a table and streams the larger side past it, so that neither side is sorted.
3. **A choice per run, made at `CreateRun`.** The sidecar [draws the algorithm at random](assignment.md), by weights the operator sets, unless the client pins one. An algorithm whose precondition fails [falls back](fallback.md) to `sort_merge` before any result is sent. Every algorithm therefore accepts the same inputs and returns the same results.
4. **[Metrics](metrics.md)** that show where each run's time goes and what it cost per GiB. They are labelled by algorithm, and by a [workload label](workload.md) the client sets, so that operators can compare algorithms on their own traffic. The CLI of [#6](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/6) reads them.

The API stays `venn.v1`, because v2 only adds fields.

---

## Why

Sorted runs won the bucket evaluation as a default ([v1 §18](../../PROPOSAL.md#18-alternatives-considered)), but the same evaluation found workloads where they aren't the best:

- **Data far over the budget.** At 10 GiB under a 32 MiB budget, 320 times the budget, the two designs that store keys and values apart took about 82 s for ingest and join, against 103 s for sorted runs. Sorted runs had 403 files there, and the join ran on one worker ([evaluation](../../BUCKET_ARCHITECTURE_EVALUATION.md#when-the-data-far-outgrows-the-budget)).
- **One small side.** A hash join that builds a table from the smaller side doesn't have to sort the larger side, as long as the smaller side fits in the budget.
- **Data that arrives sorted.** Input already sorted by key needs no sort at all, but the sidecar sorts by a hash of the key, which throws that order away.

Two things are missing before any of these can be acted on:

- **Measurements from the workload itself.** The POC logs totals per run and records no metrics of its own. Nothing measures how much of ingest goes on sorting, which is what a hash join would save, or how often a join is short of read buffers. The evaluation's numbers come from one machine and generated data.
- **A safe way to try another algorithm on live traffic.** An operator who suspects that another algorithm suits their workload has no way to find out without risking their runs.

The evidence for the first case needs a caution. The designs that won at 320 times the budget weren't hash joins: they stored keys and values apart. Both were also the slowest when page cache was scarce: 107 s and 114 s at 10 GiB under 128 MiB in a 256 MiB container, against 51 s for sorted runs. v2's first two algorithms don't target that case. [Later candidates](algorithms.md#later-candidates) lists the ones that do, and the [metrics](metrics.md) measure how often it happens.

---

## Scope

v2 changes:

- the engine, which gets an [interface](engine.md) and a [second algorithm](hash.md);
- `CreateRun`, which [assigns the algorithm](assignment.md) and takes a [workload label](workload.md), through [three new fields](api.md);
- the [metrics](metrics.md), which [v1 §14](../../PROPOSAL.md#14-observability) listed and the POC never built;
- [configuration](#configuration) and [tests](testing.md).

v2 doesn't change:

- the results, the errors or the run lifecycle ([v1 §5](../../PROPOSAL.md#5-design-overview) to [v1 §10](../../PROPOSAL.md#10-failure-semantics)). [What holds whatever the algorithm](guarantees.md) lists what holds for every algorithm;
- `sort_merge`, which is v1 §8 as built;
- the number of sides. More than two per run is left to a v3 proposal.

The eight points [#5](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/5) asks this draft to settle:

| # | Point | Where | Status |
|---|---|---|---|
| 1 | Which algorithms come first, and the engine interface | [Algorithms](algorithms.md), [`hash`](hash.md), [Engine interface](engine.md) | Settled: `sort_merge`, then `hash`, then others from measurements. Open questions [1](open-questions.md#1-hashs-share-of-the-budget), [2](open-questions.md#2-a-cheaper-probe-pass), [9](open-questions.md#9-presorted_merge-detected-or-declared) and [10](open-questions.md#10-a-hash-classify-short-of-memory) are details of `hash` and `presorted_merge` |
| 2 | Choosing at `CreateRun`, and what happens when a precondition fails partway | [Choosing and falling back](fallback.md) | Settled: fall back to `sort_merge` before any result is sent, and count it |
| 3 | What holds whatever the algorithm, and whether every algorithm accepts the same inputs | [Guarantees](guarantees.md) | Settled: every algorithm accepts the same inputs. The differences a client can still see are listed and accepted |
| 4 | The metrics | [Metrics](metrics.md) | Settled, with open questions [5](open-questions.md#5-histogram-buckets) to [8](open-questions.md#8-go-runtime-metrics) and [11](open-questions.md#11-series-per-pod) |
| 5 | Random assignment | [Random assignment](assignment.md) | Settled. Weights per workload are open question [3](open-questions.md#3-weights-per-workload) |
| 6 | A `workload` label on `CreateRun` | [The workload label](workload.md) | Settled |
| 7 | The API stays `venn.v1` | [API](api.md) | Confirmed. Reporting fallbacks to clients is open question [4](open-questions.md#4-reporting-a-fallback-to-the-client) |
| 8 | Testing every algorithm | [Testing](testing.md) | Settled |

---

## A run under v2

```mermaid
flowchart LR
  Create["CreateRun<br/>algorithm pinned,<br/>or drawn by weight"] --> Ingest["Ingest<br/>checked at each spill"]
  Ingest --> Seal["SealRun<br/>checked by hash's<br/>probe pass"]
  Seal --> Classify["Classify<br/>results are sent:<br/>nothing is checked"]
  Ingest -. "a check fails" .-> FB["Fall back to sort_merge:<br/>sort the blocks in memory,<br/>convert the files at Seal"]
  Seal -. "a check fails" .-> FB
  FB --> Classify
```

1. **`CreateRun` gives the run its algorithm.** A client can pin one with `join_algorithm`. Otherwise the sidecar draws one at random, by the weights in `VENN_JOIN_ALGORITHMS`, whose default draws `sort_merge`, v1's engine, for every run. The response reports the algorithm, and the log records it with the run ID. The client can also give the run a `workload` label, which labels its metrics and changes nothing else. See [Random assignment](assignment.md), [The workload label](workload.md) and [API](api.md).
2. **Ingest stores the records the algorithm's way.** `sort_merge` sorts each block when it fills and spills sorted runs, as in v1. `hash` keeps each side in blocks of its own, never sorted, and spills them as they are. At each spill, `hash` checks that the smaller side could still fit in memory. See [Algorithms](algorithms.md) and [`hash`](hash.md#ingest).
3. **SealRun checks once more.** `hash` reads the larger side once, sending nothing, to measure what a Classify will need. If that won't fit, Seal converts the run to sorted runs. See [`hash`'s probe pass](hash.md#seal-the-probe-pass).
4. **A failed check falls back, and never fails.** Every check is made before any result is sent, so a run whose check fails switches to `sort_merge` for good, and the client sees no error. The fallback is counted and logged. See [Choosing at `CreateRun`, and falling back](fallback.md).
5. **Classify checks no preconditions.** Its results are those `sort_merge` would return. What a client can still see differ, such as timing, batching, when `HOT_KEY` comes and some retryable errors, is listed and accepted in [What holds whatever the algorithm](guarantees.md).
6. **Every step records metrics,** labelled with the run's algorithm, whether it fell back, how it was assigned and its workload. Operators compare algorithms on their own traffic with them, and #6's CLI recommends weights from them. See [Metrics](metrics.md).

Behind all of this is one [engine interface](engine.md) that every algorithm implements, and a [test plan](testing.md) that runs the oracle's property tests and the end-to-end suite against every algorithm.

---

## Documents

| Document | What it covers |
|---|---|
| [algorithms.md](algorithms.md) | Which algorithms come first, `sort_merge` in v2, and the candidates for later |
| [hash.md](hash.md) | The `hash` algorithm: its Ingest, its probe pass at Seal, its Classify, and how it falls back |
| [engine.md](engine.md) | The engine interface every algorithm implements, and the rules an algorithm must follow |
| [fallback.md](fallback.md) | Why the algorithm is chosen at `CreateRun`, and the rule for falling back when a precondition fails |
| [guarantees.md](guarantees.md) | What holds whatever the algorithm, and the differences a client can still see |
| [metrics.md](metrics.md) | Every metric, with its instrument, unit, attributes, where it is recorded and the decision it informs, and how to read a comparison |
| [assignment.md](assignment.md) | How a run's algorithm is drawn or pinned, how to choose weights, and the logs |
| [workload.md](workload.md) | The `workload` label on `CreateRun` |
| [api.md](api.md) | The fields added to `venn.v1`, and why the API stays `venn.v1` |
| [testing.md](testing.md) | How every algorithm is tested |
| [alternatives.md](alternatives.md) | The alternatives considered |
| [open-questions.md](open-questions.md) | The questions still open |

---

## Configuration

Two new variables. [v1 §11](../../PROPOSAL.md#11-configuration)'s are unchanged.

| Variable | Default | Described in |
|---|---|---|
| `VENN_JOIN_ALGORITHMS` | `sort_merge=100` | [Random assignment](assignment.md#configuration) |
| `VENN_WORKLOADS` | unset | [The workload label](workload.md#configuration) |

As with every variable, a bad value stops the sidecar at startup, naming the variable.

---

## Delivery order

The implementation stories, to be filed once this draft is approved, in this order:

1. **Metrics on `sort_merge`** ([Metrics](metrics.md)), with no change in behaviour. They show how much of ingest goes on sorting, which is what `hash` would save, and give #6 real data.
2. **The engine interface** ([Engine interface](engine.md)), with `sort_merge` moved behind it and no change in behaviour.
3. **Assignment and the API** ([Random assignment](assignment.md), [The workload label](workload.md), [API](api.md)): the weights, pinning, the workload label, the fallback counter and the logs, with `sort_merge` as the only algorithm.
4. **`hash`** ([`hash`](hash.md)), with the [tests](testing.md).
5. **Later candidates** ([Later candidates](algorithms.md#later-candidates)), each with the measurements that justify it.

The CLI of #6 can start after story 1, on recorded data. Its recommendation of weights needs stories 3 and 4.

---

## Open questions

Eleven questions are still open. [open-questions.md](open-questions.md) lists them, and each document links to those it raises.
