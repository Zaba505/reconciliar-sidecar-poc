# API

Part of [Proposal v2](README.md), a draft.

The changes, against [v1's Appendix A](../../PROPOSAL.md#appendix-a-vennv1-api):

```proto
message CreateRunRequest {
  reserved 1;
  reserved "bucket_count";

  // Required: the join algorithm the run uses, with its settings. A request
  // without one, or with one this sidecar doesn't have, is INVALID_REQUEST.
  JoinAlgorithm join_algorithm = 2;

  // The kind of reconciliation this run is, for metrics only: at most 32
  // bytes of ASCII letters, digits, '_', '-' and '.'. Keep the distinct
  // values few. Optional: empty is none.
  string workload = 3;
}

message CreateRunResponse {
  RunId run_id = 1;
  // The algorithm the run starts with, with every setting the request left
  // unset filled in with the sidecar's default.
  JoinAlgorithm join_algorithm = 2;
}

// A join algorithm and its settings. Exactly one must be set. Every setting
// is optional: unset (zero), the sidecar's default applies.
message JoinAlgorithm {
  oneof algorithm {
    SortMerge sort_merge = 1;
    Hash hash = 2;
  }
}

// Sorted runs and a streaming merge: v1's engine. It has no precondition.
message SortMerge {
  // Seal merges the run's files until at most this many remain, so that a
  // Classify can read them with more workers and larger buffers. 0: as in
  // v1, only as far as one worker can read every file with 16 KiB buffers.
  uint32 max_join_files = 1;
}

// A table of the smaller side, with the larger side streamed past it.
message Hash {
  // The share of the memory budget, in percent, that a Classify of the run
  // may hold: the build side, its table, the larger side's matching
  // values, and its workers' buffers. A run that needs more falls back to
  // sort_merge. 0: 50. At most 75.
  uint32 memory_percent = 1;
}

message SealRunResponse {
  SideTotals left = 1;
  SideTotals right = 2;
  uint32 committed_ingests = 3;
  // The algorithm every Classify of the run uses: the one CreateRun
  // reported, or sort_merge with its defaults after a fallback.
  JoinAlgorithm join_algorithm = 4;
  // Set only if the run fell back.
  Fallback fallback = 5;
  // The run's figures from Ingest and Seal (run-report.md).
  SealReport report = 6;
}

message ClassifyResponse {
  repeated ClassifyResult results = 1;
  // Set only on the last message of a Classify that ends OK
  // (run-report.md).
  ClassifyReport report = 2;
}

// Why a run fell back to sort_merge.
message Fallback {
  // Where the precondition failed: "ingest" or "seal".
  string stage = 1;
  // The algorithm's reason, such as "build_too_large".
  string reason = 2;
}
```

## The algorithm in the request

- **Required.** Every CreateRun names an algorithm. The sidecar has no default and draws nothing: a client compares algorithms, or settings, by varying what it names ([Experiments](experiments.md)).
- **A `oneof` of settings messages.** Each algorithm has a message of its own, holding the settings only it has. A setting is typed, documented in the proto beside the algorithm it belongs to, and validated there, and a client can't send a setting to an algorithm that would ignore it. Later algorithms bring their own settings, such as a Grace hash join's partition count, or whether to build an optional index ([Later candidates](algorithms.md#later-candidates)).
- **Defaults.** Every setting is optional, and 0 means the default. The response returns the settings resolved, so a client can record exactly what ran and repeat it.
- **Unknown settings are rejected, not ignored.** A newer client may send a setting an older sidecar doesn't know. In proto3 that arrives as an unknown field of the settings message, which the sidecar would otherwise drop, running the run on other settings than the client named. The sidecar instead rejects a settings message with any unknown field as `INVALID_REQUEST`, naming the field's number. Adding a setting is additive to the proto, but an older sidecar refuses it rather than ignore it.
- **Settings of the run, not of the container.** What sizes the container stays a variable of the sidecar, because every run shares it: the memory budget, the disk limit, `VENN_JOIN_PARALLELISM` and `VENN_MAX_RUNS` ([v1 §11](../../PROPOSAL.md#11-configuration)). So does the spill codec, because every spill goes through the sidecar's one write buffer and encoder ([open question 6](open-questions.md#6-the-spill-codec-as-a-setting-of-the-run)). A run's settings divide what those give, as `memory_percent` does the budget.
- **Fallbacks are reported.** SealRunResponse says which algorithm every Classify of the run will use, and why the run fell back if it did, so that a client's experiment can count each run against what it asked for. The logs and metrics record the same ([Logs](run-report.md#logs), [Metrics](metrics.md)).
- **Each run's figures are returned.** SealRunResponse and the last ClassifyResponse of a Classify that ends `OK` carry the [run report](run-report.md): the run's data shape, what each algorithm would need, and what each phase used. Those fields are additive.
- **No new error reasons.** A missing algorithm, an unknown one, a setting out of range and a bad workload label are all `INVALID_REQUEST`. For a missing or unknown algorithm, the detail lists the algorithms the sidecar has. For a setting, it names the field.
- **Removing an algorithm** reserves its field number, and a request that names it is `INVALID_REQUEST`. A sidecar release that removes an algorithm says so.
- **`CreateRun`** ([v1 §6.2](../../PROPOSAL.md#62-rpc-semantics)) checks both fields before it creates the run.

## Why it stays `venn.v1`

- **One change isn't additive.** Every message and field is new, but CreateRun now requires `join_algorithm`, so an empty `CreateRunRequest`, which v1 accepts, becomes `INVALID_REQUEST`. [v1 §12](../../PROPOSAL.md#12-deployment) allows only additive changes within `venn.v1`. This one is acceptable because `venn.v1` hasn't been released: the package was named on 2026-11-30, there is no tagged release, and its only clients are this repository's tests. The rule binds from the first release. If any client depends on an empty `CreateRunRequest` by the time this is built, the change goes in `venn.v2` instead.
- **The API now names the algorithms.** v1 keeps the engine behind the API, so that it can be replaced ([v1 §3](../../PROPOSAL.md#3-goals-and-non-goals), goal 6). The `oneof` shows which algorithms exist and what can be set on each, but not the sort order, the file formats or anything else a client could come to depend on. Adding an algorithm or a setting is a new field, which is additive.
- **Behaviour changes** only as [Differences a client can see](guarantees.md#differences-a-client-can-see) lists, and only for runs that name an algorithm other than `sort_merge`. A run that names `sort_merge` with its defaults returns what v1 returns, and fails only where v1 does. The one difference is that its measurements take a little of the budget at Ingest ([Data shape](metrics.md#data-shape)).

## Compatibility

| Client | Sidecar | What happens |
|---|---|---|
| v1, which sends no algorithm | v2 | `INVALID_REQUEST`, listing the algorithms. The client must name one. |
| v2 | v1 | The sidecar ignores `join_algorithm` and `workload` and runs v1's engine. The response's `join_algorithm` is unset, which tells the client that its choice wasn't applied, and SealRunResponse has no `join_algorithm` either. |
| v2, naming an algorithm the sidecar doesn't have | v2 | The `oneof` arrives unset, its field unknown to the sidecar: `INVALID_REQUEST`, listing the algorithms the sidecar has. |
| v2, sending a setting the sidecar doesn't have | v2 | The settings message arrives with an unknown field: `INVALID_REQUEST`, naming the field's number. |
