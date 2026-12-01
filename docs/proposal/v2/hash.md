# `hash`: a table of the smaller side

Part of [Proposal v2](README.md), a draft.

A hash join holds one side, the *build side*, in a table, and streams the other past it. Neither side is sorted. The build side must fit in memory, so it is the smaller side, and a run learns which side that is only at Seal.

**One `Match` per key makes the larger side wait.** A key on both sides comes back as one `Match` holding every value of both sides ([v1 §7.2](../../PROPOSAL.md#72-output)). The larger side isn't sorted, so a key's records can be anywhere in it, and the key's `Match` can't be sent until the whole larger side has gone by. The join therefore holds every value of the larger side whose key is in the table. Where most keys have one record on each side, as in the reconciliations this is for, that is about the size of the build side again. A larger side with many records per key needs more.

## Ingest

- Each block holds the records of one side. Records and their entries go in as in [v1 §8.2](../../PROPOSAL.md#82-memory-management), but the entries are never sorted.
- When the pool asks the run for memory, the run writes the side with more bytes in memory to a new file of that side. It writes the blocks' records as they are, in the sequential direct writes of [v1 §8.3](../../PROPOSAL.md#83-run-files). There is no sort and no merge. An Append section fills a block's records in one stretch, so the file holds each stretch's ingest ticket once, and a record's place in ingest order is its stretch's ticket, then its place in the stretch.
- When the side with fewer bytes so far, with its table, passes half the budget, the build side can no longer fit, and the run falls back at once ([How `hash` falls back](#how-hash-falls-back)).

## Seal: the probe pass

Seal makes a *probe pass*:

1. The build side is the side with fewer bytes, or the left side on a tie. If the run spilled, Seal first writes what it still holds of the larger side, as v1 writes a spilled run's last file. The build side's blocks stay in memory, where the pool can still spill them, like those of a run that never spilled. Seal then indexes the build side in a table, reading back whatever of it spilled.
2. Seal reads the larger side once, sending nothing, and measures what a Classify will need: the build side, its table, and the values of the larger side whose keys are in the table. It also notes the key a `HOT_KEY` error would name. Of the keys whose `Match` would be larger than `VENN_MAX_MATCH_BYTES`, that is the first in (hash, key) order, the one `sort_merge` names ([v1 §8.5](../../PROPOSAL.md#85-join-execution)).
3. If Seal found a hot key, the run is sealed as `hash` whatever the measure: every Classify of it will fail with `HOT_KEY` before holding anything, as a `sort_merge` Classify would fail, and converting it would only delay that. Otherwise, if the measure fits half the budget, the run is sealed as `hash`, and the table is freed. If it doesn't fit, Seal converts the run to sorted runs and seals it as `sort_merge` ([How `hash` falls back](#how-hash-falls-back)).

The probe pass buys a guarantee: whether a run fits is known before any result is sent, while the run can still change algorithm. A Classify never writes, except to spill a run it is about to read (v1 §8.5), so a Classify can't convert a run's files. A `hash` Classify that ran out of memory partway would fail the same way on every retry, where `sort_merge` would have succeeded. Making the check at Seal also makes it once, while a run may be classified many times.

## Classify

1. If Seal found a hot key, the Classify fails with `HOT_KEY` naming it, before it sends anything.
2. It reserves the memory Seal measured. If the pool can't give it, the Classify fails with `MEMORY_EXHAUSTED`, and the run stays `SEALED`, as under `sort_merge` when other runs hold the memory ([v1 §10](../../PROPOSAL.md#10-failure-semantics)).
3. It builds the table from the build side, from memory or read back from its files.
4. Workers stream the larger side, each taking the next file, or the next group of blocks still in memory, through one large read buffer: no merge, and so no fan-in. A record whose key isn't in the table is sent at once as a one-sided result, so a one-sided key of the larger side streams at any size, as under `sort_merge`. A record whose key is in the table is held. A worker sends its batch at the end of each file or group, as `sort_merge` does at the end of each task, so that every Classify of the run sends the same batches ([Guarantees](guarantees.md#guarantees), point 8).
5. Every key in the table is then emitted: as a `Match` if any value was held for it, or as one-sided results of the build side if not. The table is emitted in (hash, key) order, cut into tasks by fence as `sort_merge` plans its own, so that these batches depend only on the data. Each side's values are put in ingest order first, by ticket and place, so that they come out as under `sort_merge`. Values held for one key by different workers are gathered then.
6. The control totals are checked as in [v1 §9](../../PROPOSAL.md#9-correctness-guarantees).

Empty keys never go in the table, and each comes out as a one-sided result ([v1 §7.1](../../PROPOSAL.md#71-records)).

## Against `sort_merge`

| | `sort_merge` | `hash` |
|---|---|---|
| Ingest CPU | Sorts each block's entries, and merges the run's blocks at each spill | Neither |
| Written | The data, once | The data, once |
| Read | The data, once per Classify | The larger side once at Seal, and the build side too if it spilled; then the data once per Classify |
| Classify memory | Read buffers, one per file per worker, up to half the budget. They shrink, and workers are given up, when the pool is short | The build side, its table and the held values: a fixed amount, up to half the budget |
| Classify reads | A segment of every file at once | One file at a time |
| Precondition | None | [How `hash` falls back](#how-hash-falls-back) |

It should win when one side is small, the disk is fast, and sorting takes a large part of ingest. [What the sort sees](metrics.md#what-the-sort-sees) measures that last part on `sort_merge` before `hash` is built ([Delivery order](README.md#delivery-order)). It should lose on a slow disk, where its second read costs most, and when the build side is large, because then it falls back and pays for the conversion too.

## How `hash` falls back

These are the checks to which [the fallback rule](fallback.md#the-fallback-rule) applies for `hash`. Each fallback is counted in [`venn.join.fallbacks`](metrics.md#runs-fallbacks-and-errors) with its stage and reason.

| Stage | Reason | Checked | What happens | What it costs |
|---|---|---|---|---|
| `ingest` | `build_too_large` | At each spill: the side with fewer bytes so far, with its table, passes half the budget | The blocks in memory are sorted as `sort_merge` would sort them, and later spills write sorted runs. Files already written are converted at Seal | Converting the files already written |
| `seal` | `build_too_large` | By the probe pass: the build side, its table and the held values would pass half the budget | Seal converts every file to sorted runs | Reading, sorting and writing the run's files again |
| `seal` | `no_memory` | The pool can't give the probe pass its table, even after spilling other runs | Seal converts every file to sorted runs | The same |

**Converting** reads the unsorted files back into blocks in the order they were written, keeping each record's place in ingest order, then sorts the blocks and spills them as sorted runs, as Ingest would have. A merge orders a key's records across files by the files' places in the run ([v1 §8.3](../../PROPOSAL.md#83-run-files)), so the converted files go ahead of any sorted runs spilled after an Ingest fallback, which hold later records. Converting removes each old file once it has read it, so it needs about one file and one budget of free disk beyond the run's files. It takes blocks from the pool as Ingest does, so it can fail with `MEMORY_EXHAUSTED` where Ingest could. If it fails, with `DISK_EXHAUSTED` say, the run stays `OPEN` with every record, part converted, and SealRun carries on from there when called again, as v1 §10 requires of a failed Seal.

## Open questions

- [1. `hash`'s share of the budget](open-questions.md#1-hashs-share-of-the-budget)
- [2. A cheaper probe pass](open-questions.md#2-a-cheaper-probe-pass)
- [10. A `hash` Classify short of memory](open-questions.md#10-a-hash-classify-short-of-memory)
