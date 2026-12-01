# Choosing at `CreateRun`, and falling back

Part of [Proposal v2](README.md), a draft.

The client names a run's algorithm, with its settings, once, at `CreateRun` ([API](api.md)). This document says why it is chosen then, and what happens when the algorithm's precondition fails. The [walkthrough](README.md#a-run-under-v2) draws where in a run the checks fall.

## Why `CreateRun`

- **Storage starts with the first record.** An algorithm decides whether a block holds one side or both, whether it is sorted, and what a spill writes. Changing algorithm later means rewriting what has been stored.
- **Choosing at Seal**, when the sizes of the sides are known, would need storage that suits every algorithm. That storage would be sorted runs, which gives up what `hash` saves.
- **Choosing at Classify** can't change storage, since a Classify doesn't write. It would also let two Classify calls of one run use different algorithms, which muddles a comparison made per run.

## The fallback rule

1. **Checked before results.** An algorithm checks its preconditions only where no result of the run has been sent: during Ingest and at Seal. A condition that could only be known once results are going out must be measured earlier, as [`hash`'s probe pass](hash.md#seal-the-probe-pass) does, or the algorithm can't have it.
2. **Fall back, never fail.** A precondition that fails, for any reason, falls back to `sort_merge`, with `sort_merge`'s default settings. The RPC carries on, and the client sees no error.
3. **One way, for the whole run.** A run that has fallen back stays `sort_merge` for every later Classify.
4. **Reported, counted and logged.** SealRunResponse reports the algorithm that every Classify will use, and the fallback's stage and reason ([API](api.md)). The fallback is also counted in the [metrics](metrics.md), and logged with the run ID ([Logs](run-report.md#logs)).
5. **Naming an algorithm doesn't stop a fallback.** It chooses the algorithm a run starts with, not one it must finish with. There is no way to ask for a failure instead ([Alternatives](alternatives.md)).
6. **The cost stays with the algorithm asked for.** A comparison counts a run that fell back against the algorithm its CreateRun named ([Experiments](experiments.md#running-an-experiment)).

The reason for the rule is the client's experiments. A client that splits its runs between algorithms can't know beforehand which of its runs suit which algorithm. If a precondition failed the run, the same input could succeed in one arm of the experiment and fail in another. A fallback costs time instead, which the metrics show.

## Each algorithm's checks

- **`sort_merge`** has no precondition, so it never falls back.
- **`hash`** checks at each spill and in its probe pass at Seal: [How `hash` falls back](hash.md#how-hash-falls-back).
- **Later candidates** state their own ([Later candidates](algorithms.md#later-candidates)). A Grace hash join, for example, checks each partition at Seal, where it can still split one that wouldn't fit.
