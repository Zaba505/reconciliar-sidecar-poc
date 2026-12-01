# Random assignment

Part of [Proposal v2](README.md), a draft.

Assignment works like splitting live traffic between versions of a service. Why the algorithm is chosen at `CreateRun`, and not later, is in [Choosing at `CreateRun`, and falling back](fallback.md#why-createrun).

## Rules

- **The unit is a run.** The algorithm is drawn once, at CreateRun, and never drawn again. Every Ingest, Seal and Classify of the run uses it, or `sort_merge` after a [fallback](fallback.md#the-fallback-rule).
- **Weights** come from `VENN_JOIN_ALGORITHMS` ([Configuration](#configuration)), for example `sort_merge=90,hash=10`. Each weight is a whole number, 0 or more, and an algorithm is drawn with a probability of its weight over their total. An algorithm left out has weight 0: it is never drawn, but it can be pinned. The default is `sort_merge=100`, which draws `sort_merge` for every run, as v1 does.
- **The draw** is uniform, from a random source that nothing in the request or the data affects.
- **A client may pin** an algorithm with `join_algorithm` on CreateRun: any algorithm the sidecar has, weight 0 included. Pinned runs carry `venn.assignment=pinned` and are left out of [comparisons](metrics.md#reading-a-comparison). They fall back like any other run.
- **The assignment is reported** in `CreateRunResponse.join_algorithm` ([API](api.md)), and logged with the run ID ([Logs](#logs)). To reproduce a run, pin the algorithm its log shows.

## Choosing weights

- Start a new algorithm on a small share, 10% say, and watch [`venn.join.fallbacks` and `venn.errors`](metrics.md#runs-fallbacks-and-errors).
- Keep a small share, about 5%, on each algorithm that isn't the best, even once one has won. Workloads change, and a comparison is only as current as its runs.
- Set a weight to 0 to stop drawing an algorithm.
- Weights are read at startup, so a change takes effect as each sidecar restarts.

## Logs

The records that [v1 §14](../../PROPOSAL.md#14-observability) keys by run ID carry the run's attributes:

- **"run created":** `venn.run_id`, `venn.join.algorithm`, `venn.assignment` and `venn.workload`.
- **"run fell back":** `venn.run_id`, `venn.fallback.stage`, `venn.fallback.reason`, and the numbers the check compared.
- **"run sealed" and "classify finished"** add `venn.join.algorithm` and `venn.join.fallback` to the fields they log today.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `VENN_JOIN_ALGORITHMS` | `sort_merge=100` | Weights for random assignment: `name=weight` pairs separated by commas. Each weight is a whole number, 0 or more, and at least one must be above 0. An algorithm left out has weight 0. |

As with every variable, a bad value stops the sidecar at startup, naming the variable: an unknown algorithm, a negative weight, or weights that are all 0.

## Open questions

- [3. Weights per workload](open-questions.md#3-weights-per-workload)
