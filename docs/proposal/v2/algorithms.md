# Algorithms

Part of [Proposal v2](README.md), a draft.

Which algorithms v2 starts with, and which could follow. [`hash`](hash.md), and the [engine interface](engine.md) every algorithm implements, have documents of their own.

## Which come first

| Order | Algorithm | Stores a run as | Joins it by | Precondition |
|---|---|---|---|---|
| 1, the default | [`sort_merge`](#sort_merge) | Blocks of both sides, each sorted when it fills; one sorted file per spill | Merging every file and block, a range of hashes at a time ([v1 §8.5](../../PROPOSAL.md#85-join-execution)) | None |
| 2 | [`hash`](hash.md) | Blocks of one side each, never sorted; one unsorted file per spill, of one side | A table of the smaller side, with the larger side streamed past it | The smaller side, its table and the larger side's matching values fit half the budget |
| Later | [Later candidates](#later-candidates) | | | |

`hash` comes second because its saving is the simplest: no sort and no merge. Whether that saving is worth having isn't known yet ([Why](README.md#why)), so the metrics that measure it come first ([Delivery order](README.md#delivery-order)).

## `sort_merge`

This is [v1 §8](../../PROPOSAL.md#8-engine-internals), as built. v2 changes two things about it: it records the [metrics](metrics.md), and it is the algorithm every other one [falls back](fallback.md#the-fallback-rule) to. It is the only algorithm with no precondition.

## `hash`

`hash` holds the smaller side in a table and streams the larger side past it, so that neither side is sorted. v1 returns a key found on both sides as one `Match` with every value, so `hash` must also hold the larger side's values whose keys are in the table, and only reading the whole larger side shows whether they fit. Seal therefore reads the larger side once, sending nothing, and converts the run to `sort_merge` if it won't fit. [hash.md](hash.md) describes it in full.

## Later candidates

Each of these needs a story of its own, with the measurements that justify it.

- **`presorted_merge`: a merge join on input already sorted by key.**
  - *Precondition:* on every Ingest stream, each side's keys arrive in unsigned byte order, the order `memcmp` gives. That isn't the order of most database collations, or of signed integers, so a client must sort by the encoded key bytes.
  - *Storage:* each stream's records of each side are kept in arrival order, which is already key order, so nothing is sorted at Ingest or merged at a spill.
  - *Join:* a merge by key of the streams' sequences, of which there are only as many as streams times sides. Without hash fences, a Classify cuts its tasks by key, from the first key of each block that each file records.
  - *Fallback:* at the first key out of order, during Ingest. The blocks in memory are sorted by hash, and the files already written are converted at Seal.
  - *Measured by:* [`venn.ingest.order_breaks`](metrics.md#whether-to-sort-at-all), which says how often streams arrive sorted.
- **Grace or hybrid hash join.** This proposal's first engine was a Grace hash join, and sorted runs replaced it ([v1 §18](../../PROPOSAL.md#18-alternatives-considered)). A new one would partition only at Classify, on the hash fences that sorted run files already record, so its Ingest would be `sort_merge`'s. A Classify can't write, so it can't partition more finely than the fences, and a fence range's records must fit in memory. That limits a key to what fits one partition, the difference a client could see that #5 names. To keep the guarantee that every algorithm accepts the same inputs ([Guarantees](guarantees.md#guarantees), point 6), a task whose fences don't fit would have to run as a `sort_merge` merge instead, which its storage allows. That is a fallback for one task, after other tasks' results were sent, which [the fallback rule](fallback.md#the-fallback-rule) doesn't yet allow; its own proposal would extend the rule. It also needs evidence that loading a range of fences beats merging it.
- **Keys and values stored apart.** This is what the evaluation's evidence for data far over the budget points at ([Why](README.md#why)). It changes storage, and both prototypes depended on page cache. It is a candidate if [`venn.merge.sources`](metrics.md#what-the-sort-sees) and [`venn.join.worker.time`](metrics.md#where-the-time-goes) show many runs far past the sizing rule ([v1 §8.4](../../PROPOSAL.md#84-join-planning)).
- **Settings of `sort_merge`.** [Random assignment](assignment.md) can compare any named algorithm, so a setting can be tried the same way. The first candidate is how eagerly Seal merges files. Seal merges only when one worker couldn't read every file with 16 KiB buffers ([v1 §8.3](../../PROPOSAL.md#83-run-files)). Under the POC's rules, the 403 files of 10 GiB under 32 MiB need 6.3 MiB of such buffers, which a 32 MiB budget can give, so Seal leaves them, and the join runs on one worker.

## Open questions

- [9. `presorted_merge`: detected or declared?](open-questions.md#9-presorted_merge-detected-or-declared)
