# What holds whatever the algorithm

Part of [Proposal v2](README.md), a draft.

## Guarantees

Every algorithm keeps v1's guarantees ([v1 §3](../../PROPOSAL.md#3-goals-and-non-goals), goal 5, and [v1 §9](../../PROPOSAL.md#9-correctness-guarantees)):

1. **The same results.** Every ingested record appears exactly once in a Classify that ends `OK`, and the results, as a multiset, are those `sort_merge` returns. A key on both sides is one `Match` with every value of both sides.
2. **The same control totals,** checked the same way: a mismatch fails the Classify with `INTERNAL`.
3. **Each key's values in ingest order** on each side.
4. **Empty keys never match** ([v1 §7.1](../../PROPOSAL.md#71-records)).
5. **The same errors for the same input.** A `Match` larger than `VENN_MAX_MATCH_BYTES` fails the Classify with `HOT_KEY`, naming the same key with the same counts. A key on one side never fails, at any size.
6. **The same inputs accepted.** This settles #5's open point. By [the fallback rule](fallback.md#the-fallback-rule), no algorithm rejects an input that `sort_merge` accepts. A Grace hash join, for example, can't limit what one partition holds at Classify: it must split, at Seal, any partition that wouldn't fit, or fall back ([Later candidates](algorithms.md#later-candidates)).
7. **The same states and transitions** ([v1 §5.2](../../PROPOSAL.md#52-run-lifecycle), [v1 §10](../../PROPOSAL.md#10-failure-semantics)). A failed Classify leaves the run `SEALED`, and a failed Seal leaves it `OPEN` with every record.
8. **Deterministic results, and batches as stored.** The same input always gives the same results. The batches, apart from how they interleave, depend on the algorithm:
   - `sort_merge` keeps [v1 §8.5](../../PROPOSAL.md#85-join-execution): the same input gives the same batches, whether or not the run spilled.
   - `hash` gives the same batches for every Classify of a run, however the pool spills the run after Seal: it batches the larger side's one-sided results by units of blocks that Seal fixes ([`hash`'s Classify](hash.md#classify)). Between two runs of the same input, those batches can differ, because where blocks begin and end depends on how the streams interleaved and when the pool spilled the run, which other runs affect. This narrows v1 §8.5 for `hash`.
9. **Bounded memory and no background work** (v1 §3, goals 3 and 4).

## Differences a client can see

| Difference | Decision |
|---|---|
| The algorithm and its resolved settings, in `CreateRunResponse`; the algorithm that runs, and any fallback, in `SealRunResponse` | By design ([API](api.md)) |
| How long Ingest, Seal and Classify take, and how the time splits between them. A `hash` Seal reads the larger side, and its Classify doesn't merge | Accepted: that is what is being compared |
| The order of results and how they are batched. Under `hash`, two runs of the same input can be batched differently ([point 8](#guarantees)) | Accepted: v1 already leaves the order free (v1 §3, goal 5), and the results don't change |
| When `HOT_KEY` comes. `sort_merge` has sent other results by the time it reaches the key, and `hash` fails before sending any | Accepted: the same error, key and counts, and v1 clients already discard the results of a failed Classify |
| `MEMORY_EXHAUSTED` from a Classify when runs compete for the pool. A `hash` Classify needs a fixed amount, where `sort_merge` can shrink its read buffers or give up workers, so `hash` fails more often | Accepted: retryable, and the run stays `SEALED`, as in v1. This failure can depend on the algorithm a run names, as the two at Seal below can. It depends on what other runs hold, not on the data, and it clears when their Classify calls end ([open question 7](open-questions.md#7-a-hash-classify-short-of-memory)). Counted per algorithm in [`venn.errors`](metrics.md#runs-fallbacks-and-errors) |
| `MEMORY_EXHAUSTED` from SealRun. v1's Seal skips a merge it has no memory for, so it never fails this way, but a [conversion](hash.md#how-hash-falls-back) takes blocks as Ingest does | Accepted: retryable, and the run stays `OPEN` with every record, as after any failed Seal |
| `DISK_EXHAUSTED` at Seal. A `hash` run that falls back at Seal writes its data a second time, so near `VENN_DISK_LIMIT_BYTES` its Seal can fail where `sort_merge`'s wouldn't | Accepted: retryable once there is room, and the run stays `OPEN`, as in v1. Counted per algorithm |
| An algorithm that accepts fewer inputs | Ruled out ([point 6](#guarantees)) |

## Open questions

- [7. A `hash` Classify short of memory](open-questions.md#7-a-hash-classify-short-of-memory)
