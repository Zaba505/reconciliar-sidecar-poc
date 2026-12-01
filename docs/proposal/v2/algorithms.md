# Algorithms

Part of [Proposal v2](README.md), a draft.

Which algorithms v2 starts with, and which could follow. [`hash`](hash.md), and the [engine interface](engine.md) every algorithm implements, have documents of their own. A client names the algorithm of each run, with its settings, in CreateRun's `join_algorithm` ([API](api.md)).

## Which come first

| Order | Algorithm | Stores a run as | Joins it by | Settings | Precondition |
|---|---|---|---|---|---|
| 1 | [`sort_merge`](#sort_merge) | Blocks of both sides, each sorted when it fills; one sorted file per spill | Merging every file and block, a range of hashes at a time ([v1 §8.5](../../PROPOSAL.md#85-join-execution)) | `max_join_files`: how far Seal merges files | None |
| 2 | [`hash`](hash.md) | Blocks of one side each, never sorted; one unsorted file per spill, of one side | A table of the smaller side, with the larger side streamed past it | `memory_percent`: its share of the budget | The smaller side, its table, the larger side's matching values and its workers' buffers fit its share of the budget |
| Later | [Later candidates](#later-candidates) | | | | |

`hash` comes second because its saving is the simplest: no sort and no merge. Whether that saving is worth having isn't known yet ([Why](README.md#why)), so the metrics that measure it come first ([Delivery order](README.md#delivery-order)).

## `sort_merge`

This is [v1 §8](../../PROPOSAL.md#8-engine-internals), as built. v2 changes three things about it: it records the [metrics](metrics.md), it is the algorithm every other one [falls back](fallback.md#the-fallback-rule) to, and it has one setting. It is the only algorithm with no precondition.

**`max_join_files`.** Seal merges a run's files only when one worker couldn't read them all with 16 KiB buffers ([v1 §8.3](../../PROPOSAL.md#83-run-files)). Under the POC's rules, the 403 files of 10 GiB under 32 MiB need 6.3 MiB of such buffers, which a 32 MiB budget can give, so Seal leaves them, and the join runs on one worker. With `max_join_files` set, Seal merges until at most that many files remain: it reads and writes the data once more, and every Classify of the run gets more workers and larger buffers. Whether that pays depends on the workload's size against the budget, its disk and how often its runs are classified, which is what a client's [experiment](experiments.md) can measure. 0, the default, keeps v1's rule.

## `hash`

`hash` holds the smaller side in a table and streams the larger side past it, so that neither side is sorted. v1 returns a key found on both sides as one `Match` with every value, so `hash` must also hold the larger side's values whose keys are in the table, and only reading the whole larger side shows whether they fit. Seal therefore reads the larger side once, sending nothing, and converts the run to `sort_merge` if it won't fit. [hash.md](hash.md) describes it in full.

## Later candidates

Each of these needs a story of its own, with the measurements that justify it. Each would add a member to `JoinAlgorithm`'s `oneof`, with a settings message of its own.

- **`presorted_merge`: a merge join on input already sorted by key.**
  - *Precondition:* on every Ingest stream, each side's keys arrive in unsigned byte order, the order `memcmp` gives. That isn't the order of most database collations, or of signed integers, so a client must sort by the encoded key bytes. Naming `presorted_merge` declares that the streams are sorted, and the sidecar still checks it.
  - *Storage:* each stream's records of each side are kept in arrival order, which is already key order, so nothing is sorted at Ingest or merged at a spill.
  - *Join:* a merge by key of the streams' sequences, of which there are only as many as streams times sides. Without hash fences, a Classify cuts its tasks by key, from the first key of each block that each file records.
  - *Fallback:* at the first key out of order, during Ingest. The blocks in memory are sorted by hash, and the files already written are converted at Seal.
  - *Measured by:* how often streams arrive in key order, which the [metrics](metrics.md) record for every run.
- **Grace or hybrid hash join, with a partition count.** This proposal's first engine was a Grace hash join, and sorted runs replaced it ([v1 §18](../../PROPOSAL.md#18-alternatives-considered)). v1 dropped `bucket_count` from the API because sorted runs don't need it, and it would come back as a setting of this algorithm alone: Ingest partitions each side by hash into that many files. A partition's build side must fit in memory at Classify, which can't write. Seal can, so Seal measures each partition, as `hash`'s probe pass measures a run, and splits again any partition that wouldn't fit. Only a run that splitting can't help falls back. It also needs evidence that loading a partition beats merging it.
- **Keys and values stored apart.** This is what the evaluation's evidence for data far over the budget points at ([Why](README.md#why)). It changes storage, and both prototypes depended on page cache. It is a candidate if the [metrics](metrics.md) show many runs far past the sizing rule ([v1 §8.4](../../PROPOSAL.md#84-join-planning)).
