# Choosing at `CreateRun`, and falling back

Part of [Proposal v2](README.md), a draft.

A run's algorithm is chosen once, at `CreateRun`, by [random assignment](assignment.md) or a pin. This document says why it is chosen then, and what happens when the algorithm's precondition fails. The [walkthrough](README.md#a-run-under-v2) draws where in a run the checks fall.

## Why `CreateRun`

- **Storage starts with the first record.** An algorithm decides whether a block holds one side or both, whether it is sorted, and what a spill writes. Changing algorithm later means rewriting what has been stored.
- **Choosing at Seal**, when the sizes of the sides are known, would need storage that suits every algorithm. That storage would be sorted runs, which gives up what `hash` saves.
- **Choosing at Classify** can't change storage, since a Classify doesn't write. It would also let two Classify calls of one run use different algorithms, which muddles a comparison made per run.

## The fallback rule

1. **Checked before results.** An algorithm checks its preconditions only where no result of the run has been sent: during Ingest and at Seal. A condition that could only be known once results are going out must be measured earlier, as [`hash`'s probe pass](hash.md#seal-the-probe-pass) does, or the algorithm can't have it.
2. **Fall back, never fail.** A precondition that fails, for any reason, falls back to `sort_merge`. The RPC carries on, and the client sees no error.
3. **One way, for the whole run.** A run that has fallen back stays `sort_merge` for every later Classify.
4. **Counted and logged.** The fallback is counted in [`venn.join.fallbacks`](metrics.md#runs-fallbacks-and-errors) with its stage and reason, and logged with the run ID ([Logs](assignment.md#logs)). From then on the run's metrics carry `venn.join.fallback=true`.
5. **Pinned runs fall back too.** A pin chooses the algorithm a run starts with, not one it must finish with.
6. **The cost stays with the algorithm assigned.** Comparisons count a run that fell back against the algorithm it was assigned ([Reading a comparison](metrics.md#reading-a-comparison)).

Under random assignment, a failure would make a run's success depend on the draw: the same input could succeed under one algorithm and fail under another. A fallback costs time instead, which the metrics show.

## Each algorithm's checks

- **`sort_merge`** has no precondition, so it never falls back.
- **`hash`** checks at each spill and in its probe pass at Seal: [How `hash` falls back](hash.md#how-hash-falls-back).
- **Later candidates** state their own ([Later candidates](algorithms.md#later-candidates)). A Grace hash join would need to fall back one task at a time, after other tasks' results were sent, which this rule doesn't allow yet.
