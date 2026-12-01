# API

Part of [Proposal v2](README.md), a draft.

The additions, against [v1's Appendix A](../../PROPOSAL.md#appendix-a-vennv1-api):

```proto
// Every field is optional. Nothing here needs sizing to the data: the
// sidecar doesn't partition records into buckets.
message CreateRunRequest {
  reserved 1;
  reserved "bucket_count";

  // The join algorithm to use, by name, for example "sort_merge". Empty:
  // the sidecar draws one at random, by the weights it is configured with.
  // An algorithm the sidecar doesn't have is INVALID_REQUEST. For tests and
  // for reproducing a run: pinned runs are left out of the sidecar's
  // comparisons between algorithms.
  string join_algorithm = 2;

  // The kind of reconciliation this run is, for metrics only: at most 32
  // bytes of ASCII letters, digits, '_', '-' and '.'. Keep the distinct
  // values few. Empty: none.
  string workload = 3;
}

message CreateRunResponse {
  RunId run_id = 1;
  // The algorithm assigned to the run: the one pinned, or the one drawn.
  // A run that falls back later still reports the one assigned. Empty only
  // from a sidecar older than v2, which ignores join_algorithm.
  string join_algorithm = 2;
}
```

The fields are described in [Random assignment](assignment.md) and [The workload label](workload.md).

## Why it stays `venn.v1`

- **The changes are additive.** The fields are new, and no field, RPC or error reason changes. Changes within v1 are additive only ([v1 §12](../../PROPOSAL.md#12-deployment)), and these are. Behaviour changes only as [Differences a client can see](guarantees.md#differences-a-client-can-see) lists, and only once the weights draw an algorithm other than `sort_merge`. The default weights keep v1's behaviour.
- **Removing an algorithm** makes a request that pins it fail with `INVALID_REQUEST`. Pins are for tests and for reproducing runs, and a sidecar release that removes an algorithm says so.
- **Names, not an enum.** `join_algorithm` is a string. The set of algorithms belongs to the engine, which v1 keeps behind the API ([v1 §3](../../PROPOSAL.md#3-goals-and-non-goals), goal 6), so adding or removing an algorithm shouldn't need a new proto. The same names are used in `VENN_JOIN_ALGORITHMS`, the logs and the metrics.
- **No new error reasons.** An unknown algorithm, or a bad workload label, is `INVALID_REQUEST`. For an unknown algorithm, the detail lists the algorithms the sidecar has.
- **`CreateRun`** ([v1 §6.2](../../PROPOSAL.md#62-rpc-semantics)) also checks the two fields, and assigns the algorithm before it creates the run.

## Compatibility

| Client | Sidecar | What happens |
|---|---|---|
| v1 | v2 | The run is drawn at random and has no workload label. The client ignores the response's new field. |
| v2 | v1 | The sidecar ignores both new fields, and the response's `join_algorithm` is empty. That tells a client that pinned an algorithm that its pin wasn't applied. |

`SealRunResponse` doesn't report a fallback. A fallback changes nothing a client must act on, and the logs and metrics record it.

## Open questions

- [4. Reporting a fallback to the client](open-questions.md#4-reporting-a-fallback-to-the-client)
