# `hash`: a table of the smaller side

Part of [Proposal v2](README.md), a draft.

A hash join holds one side, the *build side*, in a table, and streams the other past it. Neither side is sorted. The build side must fit in memory, so it is the smaller side, and a run learns which side that is only at Seal.

**One `Match` per key makes the larger side wait.** A key on both sides comes back as one `Match` holding every value of both sides ([v1 §7.2](../../PROPOSAL.md#72-output)). The larger side isn't sorted, so a key's records can be anywhere in it, and the key's `Match` can't be sent until the whole larger side has gone by. The join therefore holds every value of the larger side whose key is in the table. Where most keys have one record on each side, as in the reconciliations this is for, that is about the size of the build side again. A larger side with many records per key needs more.

**Its share of the budget.** Everything a Classify of the run holds must fit the run's share of the memory budget: the build side, its table, the held values, and its workers' read buffers, arenas and batches. The share is the `memory_percent` setting of its `Hash` message ([API](api.md)): half by default, the share v1 gives read buffers ([v1 §8.4](../../PROPOSAL.md#84-join-planning)), and at most 75%, which leaves the pool room for the run's other needs and for other runs. Below, "its share" means that amount.

## Ingest

- Each block holds the records of one side. Records and their entries go in as in [v1 §8.2](../../PROPOSAL.md#82-memory-management), but the entries are never sorted.
- When the pool asks the run for memory, the run writes the side with more bytes in memory to a new file of that side. It writes the blocks' records as they are, in the sequential direct writes of [v1 §8.3](../../PROPOSAL.md#83-run-files). There is no sort and no merge. An Append section fills a block's records in one stretch, so the file holds each stretch's ingest ticket once, and a record's place in ingest order is its stretch's ticket, then its place in the stretch. The file also records where each block starts, so a block is the same group of records whether it is in memory or in a file.
- When the side with fewer bytes so far, with its table, passes its share, the build side can no longer fit, and the run falls back at once ([How `hash` falls back](#how-hash-falls-back)).

## The table

The table answers one question for each record of the larger side, whether its key is on the build side, and gathers what each key's `Match` will carry. Each key has two chains, linked lists of its records: one of its records on the build side, and one of the values held for it from the larger side. Either chain can link records from every file and block of its side.

- **Nothing is allocated per record.** The table is a few large arrays and arenas, reserved from the pool as blocks are ([engine rule 3](engine.md#rules-for-an-algorithm)). Links are offsets into them, not Go pointers, so the garbage collector doesn't trace them, and the probe pass can count their size exactly.
- **One entry per distinct key of the build side,** in an open-addressing table split by fence into 256 parts, so that each part is emitted as one task (Classify, step 5). An entry holds the key's hash, where its key bytes are, the heads of its two chains, and, during the probe pass, the encoded size its `Match` would have, measured as `sort_merge` measures it for `HOT_KEY`: about 40 bytes, or about 53 at a load factor of 0.75.
- **The build chain** links the key's records on the build side. They stay where they are, in the build side's blocks in memory, read back from its files if it spilled, so the chain adds only a 4-byte link per record, beside the 16-byte entry Ingest wrote for it.
- **The held chain** links the values of the larger side whose key is in the table. A worker streams a file of the larger side through one read buffer, which it reuses, so it copies each such value into an arena of its own: the value's bytes behind a 24-byte header holding its ingest ticket, its place, its length and the link to the key's previous held value. The worker pushes the value onto the key's chain by compare-and-swap of the entry's head, so workers share one table without locks, and a chain links values read by every worker from every file.
- **Ingest order is restored when a key is emitted.** Workers push values in the order they read them, which isn't ingest order, so each chain is sorted by ticket and place when its key is emitted. A chain holds one key's records, so the sorts are small.

So a Classify holds about 53 bytes per distinct key of the build side, 4 bytes per record of the build side, and 24 bytes per held value, besides the build side's blocks, the held values' bytes, and each worker's read buffer and batch. These are the figures the probe pass adds up.

## Seal: the probe pass

Seal makes a *probe pass*:

1. The build side is the side with fewer bytes, or the left side on a tie. If the run spilled, Seal first writes what it still holds of the larger side, as v1 writes a spilled run's last file. The build side's blocks stay in memory, where the pool can still spill them, like those of a run that never spilled. Seal then indexes the build side in the table, reading back whatever of it spilled.
2. Seal reads the larger side once, sending and holding nothing, and measures what a Classify will need: the build side, its table, and the values of the larger side whose keys are in the table. It also notes the key a `HOT_KEY` error would name. Of the keys whose `Match` would be larger than `VENN_MAX_MATCH_BYTES`, that is the first in (hash, key) order, the one `sort_merge` names ([v1 §8.5](../../PROPOSAL.md#85-join-execution)).
3. If Seal found a hot key, the run is sealed as `hash` whatever the measure: every Classify of it will fail with `HOT_KEY` before holding anything, as a `sort_merge` Classify would fail, and converting it would only delay that. Otherwise, if the measure fits its share, the run is sealed as `hash`, and the table is freed. If it doesn't fit, Seal converts the run to sorted runs and seals it as `sort_merge` ([How `hash` falls back](#how-hash-falls-back)).

The probe pass buys a guarantee: whether a run fits is known before any result is sent, while the run can still change algorithm. A Classify never writes, except to spill a run it is about to read (v1 §8.5), so a Classify can't convert a run's files. A `hash` Classify that ran out of memory partway would fail the same way on every retry, where `sort_merge` would have succeeded. Making the check at Seal also makes it once, while a run may be classified many times.

## Classify

1. If Seal found a hot key, the Classify fails with `HOT_KEY` naming it, before it sends anything.
2. It reserves the memory Seal measured. If the pool can't give it, the Classify fails with `MEMORY_EXHAUSTED`, and the run stays `SEALED`, as under `sort_merge` when other runs hold the memory ([v1 §10](../../PROPOSAL.md#10-failure-semantics)).
3. It builds the table from the build side, from memory or read back from its files.
4. Workers stream the larger side a unit at a time, each taking the next unit through one large read buffer: no merge, and so no fan-in. A unit is a group of the larger side's blocks, fixed at Seal. Because a file records where each block starts, a unit is the same records whether its blocks are still in memory or the pool spilled them after Seal. A record whose key isn't in the table is sent at once as a one-sided result, so a one-sided key of the larger side streams at any size, as under `sort_merge`. A record whose key is in the table is held, on its key's held chain. A worker sends its batch at the end of each unit, as `sort_merge` does at the end of each task, so that every Classify of the run sends the same batches, however the run's blocks have been spilled since Seal ([Guarantees](guarantees.md#guarantees), point 8).
5. Every key in the table is then emitted, one part of the table per task: as a `Match` if its held chain isn't empty, or as one-sided results of the build side if it is. A task sorts its part's entries by (hash, key) and sorts each chain by ticket and place, so that the batches depend only on the data and each side's values come out in ingest order, as under `sort_merge`.
6. The control totals are checked as in [v1 §9](../../PROPOSAL.md#9-correctness-guarantees).

Empty keys never go in the table, and each comes out as a one-sided result ([v1 §7.1](../../PROPOSAL.md#71-records)).

## Against `sort_merge`

| | `sort_merge` | `hash` |
|---|---|---|
| Ingest CPU | Sorts each block's entries, and merges the run's blocks at each spill | Neither |
| Written | The data, once | The data, once |
| Read | The data, once per Classify | The larger side once at Seal, and the build side too if it spilled; then the data once per Classify |
| Classify memory | Read buffers, one per file per worker, up to half the budget. They shrink, and workers are given up, when the pool is short | The build side, its table and the held values: a fixed amount, up to its share |
| Classify reads | A segment of every file at once | One file at a time |
| Precondition | None | [How `hash` falls back](#how-hash-falls-back) |

It should win when one side is small, the disk is fast, and sorting takes a large part of ingest. The [metrics](metrics.md) measure that last part on `sort_merge` before `hash` is built ([Delivery order](README.md#delivery-order)). It should lose on a slow disk, where its second read costs most, and when the build side is large, because then it falls back and pays for the conversion too.

## How `hash` falls back

These are the checks to which [the fallback rule](fallback.md#the-fallback-rule) applies for `hash`. A run that falls back runs `sort_merge` with its default settings, and SealRunResponse reports the stage and reason ([API](api.md)).

| Stage | Reason | Checked | What happens | What it costs |
|---|---|---|---|---|
| `ingest` | `build_too_large` | At each spill: the side with fewer bytes so far, with its table, passes its share | The blocks in memory are sorted as `sort_merge` would sort them, and later spills write sorted runs. Files already written are converted at Seal | Converting the files already written |
| `seal` | `build_too_large` | By the probe pass: the build side, its table and the held values would pass its share | Seal converts every file to sorted runs | Reading, sorting and writing the run's files again |
| `seal` | `no_memory` | The pool can't give the probe pass its table, even after spilling other runs | Seal converts every file to sorted runs | The same |

**Converting** reads the unsorted files back into blocks in the order they were written, keeping each record's place in ingest order, then sorts the blocks and spills them as sorted runs, as Ingest would have. A merge orders a key's records across files by the files' places in the run ([v1 §8.3](../../PROPOSAL.md#83-run-files)), so the converted files go ahead of any sorted runs spilled after an Ingest fallback, which hold later records. Converting removes each old file once it has read it, so it needs about one file and one budget of free disk beyond the run's files. It takes blocks from the pool as Ingest does, so it can fail with `MEMORY_EXHAUSTED` where Ingest could. If it fails, with `DISK_EXHAUSTED` say, the run stays `OPEN` with every record, part converted, and SealRun carries on from there when called again, as v1 §10 requires of a failed Seal.

## Open questions

- [1. `hash`'s default share of the budget](open-questions.md#1-hashs-default-share-of-the-budget)
- [2. A cheaper probe pass](open-questions.md#2-a-cheaper-probe-pass)
- [7. A `hash` Classify short of memory](open-questions.md#7-a-hash-classify-short-of-memory)
