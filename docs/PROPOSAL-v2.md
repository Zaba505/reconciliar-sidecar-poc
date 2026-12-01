# Proposal v2: Join algorithms for `venn-sidecar`

| | |
|---|---|
| **Status** | Draft |
| **Date** | 2026-11-30 |
| **Builds on** | [PROPOSAL.md](PROPOSAL.md) (v1). v1 stays as it is: it describes the POC as built, and the `§` references in the code point at its sections. Everything this draft doesn't change is as v1 says. |
| **Issue** | [#5](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/5) |
| **API** | `venn.v1`, with three fields added (§10) |

In this document, §n is a section of this draft, and v1 §n a section of [PROPOSAL.md](PROPOSAL.md).

---

## 1. Summary

v1's engine is one join algorithm: sorted runs and a streaming merge (v1 §8). It is a safe default, but it isn't the fastest algorithm for every workload, and which one is fastest depends on the data. This draft proposes four things:

1. **An engine interface** behind which an algorithm stores a run and joins it. v1's engine becomes the algorithm `sort_merge`, unchanged, and stays the default.
2. **A second algorithm, `hash`.** It holds the smaller side in a table and streams the larger side past it, so that neither side is sorted.
3. **A choice per run, made at `CreateRun`.** The sidecar draws the algorithm at random, by weights the operator sets, unless the client pins one. An algorithm whose precondition fails falls back to `sort_merge` before any result is sent. Every algorithm therefore accepts the same inputs and returns the same results.
4. **Metrics** that show where each run's time goes and what it cost per GiB. They are labelled by algorithm, and by a workload label the client sets, so that operators can compare algorithms on their own traffic. The CLI of [#6](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/6) reads them.

The API stays `venn.v1`, because v2 only adds fields.

---

## 2. Why

Sorted runs won the bucket evaluation as a default (v1 §18), but the same evaluation found workloads where they aren't the best:

- **Data far over the budget.** At 10 GiB under a 32 MiB budget, 320 times the budget, the two designs that store keys and values apart took about 82 s for ingest and join, against 103 s for sorted runs. Sorted runs had 403 files there, and the join ran on one worker ([evaluation](BUCKET_ARCHITECTURE_EVALUATION.md#when-the-data-far-outgrows-the-budget)).
- **One small side.** A hash join that builds a table from the smaller side doesn't have to sort the larger side, as long as the smaller side fits in the budget.
- **Data that arrives sorted.** Input already sorted by key needs no sort at all, but the sidecar sorts by a hash of the key, which throws that order away.

Two things are missing before any of these can be acted on:

- **Measurements from the workload itself.** The POC logs totals per run and records no metrics of its own. Nothing measures how much of ingest goes on sorting, which is what a hash join would save, or how often a join is short of read buffers. The evaluation's numbers come from one machine and generated data.
- **A safe way to try another algorithm on live traffic.** An operator who suspects that another algorithm suits their workload has no way to find out without risking their runs.

The evidence for the first case needs a caution. The designs that won at 320 times the budget weren't hash joins: they stored keys and values apart. Both were also the slowest when page cache was scarce: 107 s and 114 s at 10 GiB under 128 MiB in a 256 MiB container, against 51 s for sorted runs. v2's first two algorithms don't target that case. §4.4 lists the candidates that do, and §7 measures how often it happens.

---

## 3. Scope

v2 changes:

- the engine, which gets an interface and a second algorithm (§4);
- `CreateRun`, which assigns the algorithm and takes a workload label (§8 to §10);
- the metrics, which v1 §14 listed and the POC never built (§7);
- configuration (§11) and tests (§12).

v2 doesn't change:

- the results, the errors or the run lifecycle (v1 §5 to §10). §6 lists what holds for every algorithm;
- `sort_merge`, which is v1 §8 as built;
- the number of sides. More than two per run is left to a v3 proposal.

The eight points [#5](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/5) asks this draft to settle:

| # | Point | Where | Status |
|---|---|---|---|
| 1 | Which algorithms come first, and the engine interface | §4 | Settled: `sort_merge`, then `hash`, then others from measurements. Open questions 1, 2, 9 and 10 are details of `hash` and `presorted_merge` |
| 2 | Choosing at `CreateRun`, and what happens when a precondition fails partway | §5 | Settled: fall back to `sort_merge` before any result is sent, and count it |
| 3 | What holds whatever the algorithm, and whether every algorithm accepts the same inputs | §6 | Settled: every algorithm accepts the same inputs. The differences a client can still see are listed and accepted |
| 4 | The metrics | §7 | Settled, with open questions 5 to 8 and 11 |
| 5 | Random assignment | §8 | Settled. Weights per workload are open question 3 |
| 6 | A `workload` label on `CreateRun` | §9 | Settled |
| 7 | The API stays `venn.v1` | §10 | Confirmed. Reporting fallbacks to clients is open question 4 |
| 8 | Testing every algorithm | §12 | Settled |

---

## 4. Algorithms

### 4.1 Which come first

| Order | Algorithm | Stores a run as | Joins it by | Precondition |
|---|---|---|---|---|
| 1, the default | `sort_merge` | Blocks of both sides, each sorted when it fills; one sorted file per spill | Merging every file and block, a range of hashes at a time (v1 §8.5) | None |
| 2 | `hash` | Blocks of one side each, never sorted; one unsorted file per spill, of one side | A table of the smaller side, with the larger side streamed past it (§4.3) | The smaller side, its table and the larger side's matching values fit half the budget |
| Later | §4.4 | | | |

`hash` comes second because its saving is the simplest: no sort and no merge. Whether that saving is worth having isn't known yet (§2), so the metrics that measure it come first (§13).

### 4.2 `sort_merge`

This is v1 §8, as built. v2 changes two things about it: it records the metrics of §7, and it is the algorithm every other one falls back to. It is the only algorithm with no precondition.

### 4.3 `hash`: a table of the smaller side

A hash join holds one side, the *build side*, in a table, and streams the other past it. Neither side is sorted. The build side must fit in memory, so it is the smaller side, and a run learns which side that is only at Seal.

**One `Match` per key makes the larger side wait.** A key on both sides comes back as one `Match` holding every value of both sides (v1 §7.2). The larger side isn't sorted, so a key's records can be anywhere in it, and the key's `Match` can't be sent until the whole larger side has gone by. The join therefore holds every value of the larger side whose key is in the table. Where most keys have one record on each side, as in the reconciliations this is for, that is about the size of the build side again. A larger side with many records per key needs more.

**Ingest.**

- Each block holds the records of one side. Records and their entries go in as in v1 §8.2, but the entries are never sorted.
- When the pool asks the run for memory, the run writes the side with more bytes in memory to a new file of that side. It writes the blocks' records as they are, in the sequential direct writes of v1 §8.3. There is no sort and no merge. An Append section fills a block's records in one stretch, so the file holds each stretch's ingest ticket once, and a record's place in ingest order is its stretch's ticket, then its place in the stretch.
- When the side with fewer bytes so far, with its table, passes half the budget, the build side can no longer fit, and the run falls back at once (§5.3).

**Seal.** Seal makes a *probe pass*:

1. The build side is the side with fewer bytes, or the left side on a tie. If the run spilled, Seal first writes what it still holds of the larger side, as v1 writes a spilled run's last file. The build side's blocks stay in memory, where the pool can still spill them, like those of a run that never spilled. Seal then indexes the build side in a table, reading back whatever of it spilled.
2. Seal reads the larger side once, sending nothing, and measures what a Classify will need: the build side, its table, and the values of the larger side whose keys are in the table. It also notes the key a `HOT_KEY` error would name. Of the keys whose `Match` would be larger than `VENN_MAX_MATCH_BYTES`, that is the first in (hash, key) order, the one `sort_merge` names (v1 §8.5).
3. If Seal found a hot key, the run is sealed as `hash` whatever the measure: every Classify of it will fail with `HOT_KEY` before holding anything, as a `sort_merge` Classify would fail, and converting it would only delay that. Otherwise, if the measure fits half the budget, the run is sealed as `hash`, and the table is freed. If it doesn't fit, Seal converts the run to sorted runs and seals it as `sort_merge` (§5.3).

The probe pass buys a guarantee: whether a run fits is known before any result is sent, while the run can still change algorithm. A Classify never writes, except to spill a run it is about to read (v1 §8.5), so a Classify can't convert a run's files. A `hash` Classify that ran out of memory partway would fail the same way on every retry, where `sort_merge` would have succeeded. Making the check at Seal also makes it once, while a run may be classified many times.

**Classify.**

1. If Seal found a hot key, the Classify fails with `HOT_KEY` naming it, before it sends anything.
2. It reserves the memory Seal measured. If the pool can't give it, the Classify fails with `MEMORY_EXHAUSTED`, and the run stays `SEALED`, as under `sort_merge` when other runs hold the memory (v1 §10).
3. It builds the table from the build side, from memory or read back from its files.
4. Workers stream the larger side, each taking the next file, or the next group of blocks still in memory, through one large read buffer: no merge, and so no fan-in. A record whose key isn't in the table is sent at once as a one-sided result, so a one-sided key of the larger side streams at any size, as under `sort_merge`. A record whose key is in the table is held. A worker sends its batch at the end of each file or group, as `sort_merge` does at the end of each task, so that every Classify of the run sends the same batches (§6.1, point 8).
5. Every key in the table is then emitted: as a `Match` if any value was held for it, or as one-sided results of the build side if not. The table is emitted in (hash, key) order, cut into tasks by fence as `sort_merge` plans its own, so that these batches depend only on the data. Each side's values are put in ingest order first, by ticket and place, so that they come out as under `sort_merge`. Values held for one key by different workers are gathered then.
6. The control totals are checked as in v1 §9.

Empty keys never go in the table, and each comes out as a one-sided result (v1 §7.1).

**Against `sort_merge`:**

| | `sort_merge` | `hash` |
|---|---|---|
| Ingest CPU | Sorts each block's entries, and merges the run's blocks at each spill | Neither |
| Written | The data, once | The data, once |
| Read | The data, once per Classify | The larger side once at Seal, and the build side too if it spilled; then the data once per Classify |
| Classify memory | Read buffers, one per file per worker, up to half the budget. They shrink, and workers are given up, when the pool is short | The build side, its table and the held values: a fixed amount, up to half the budget |
| Classify reads | A segment of every file at once | One file at a time |
| Precondition | None | §5.3 |

It should win when one side is small, the disk is fast, and sorting takes a large part of ingest; §7.4 measures that last part on `sort_merge` before `hash` is built (§13). It should lose on a slow disk, where its second read costs most, and when the build side is large, because then it falls back and pays for the conversion too.

### 4.4 Later candidates

Each of these needs a story of its own, with the measurements that justify it.

- **`presorted_merge`: a merge join on input already sorted by key.**
  - *Precondition:* on every Ingest stream, each side's keys arrive in unsigned byte order, the order `memcmp` gives. That isn't the order of most database collations, or of signed integers, so a client must sort by the encoded key bytes.
  - *Storage:* each stream's records of each side are kept in arrival order, which is already key order, so nothing is sorted at Ingest or merged at a spill.
  - *Join:* a merge by key of the streams' sequences, of which there are only as many as streams times sides. Without hash fences, a Classify cuts its tasks by key, from the first key of each block that each file records.
  - *Fallback:* at the first key out of order, during Ingest. The blocks in memory are sorted by hash, and the files already written are converted at Seal.
  - *Measured by:* `venn.ingest.order_breaks` (§7.6), which says how often streams arrive sorted.
- **Grace or hybrid hash join.** This proposal's first engine was a Grace hash join, and sorted runs replaced it (v1 §18). A new one would partition only at Classify, on the hash fences that sorted run files already record, so its Ingest would be `sort_merge`'s. A Classify can't write, so it can't partition more finely than the fences, and a fence range's records must fit in memory. That limits a key to what fits one partition, the difference a client could see that #5 names. To keep §6.1's guarantee, a task whose fences don't fit would have to run as a `sort_merge` merge instead, which its storage allows. That is a fallback for one task, after other tasks' results were sent, which §5.2 doesn't yet allow; its own proposal would extend the rule. It also needs evidence that loading a range of fences beats merging it.
- **Keys and values stored apart.** This is what the evaluation's evidence for data far over the budget points at (§2). It changes storage, and both prototypes depended on page cache. It is a candidate if `venn.merge.sources` and `venn.join.worker.time` (§7.3, §7.4) show many runs far past the sizing rule (v1 §8.4).
- **Settings of `sort_merge`.** The assignment of §8 can compare any named algorithm, so a setting can be tried the same way. The first candidate is how eagerly Seal merges files. Seal merges only when one worker couldn't read every file with 16 KiB buffers (v1 §8.3). Under the POC's rules, the 403 files of 10 GiB under 32 MiB need 6.3 MiB of such buffers, which a 32 MiB budget can give, so Seal leaves them, and the join runs on one worker.

### 4.5 The engine interface

In the POC's Go, the interface is:

```go
package engine

// An Algorithm stores and joins runs in one way. The sidecar has a fixed
// set of them, registered by name.
type Algorithm interface {
	// Name is the algorithm's name in VENN_JOIN_ALGORITHMS, in CreateRun
	// and in the metrics: "sort_merge", "hash".
	Name() string
	// NewRun returns the storage of a new run.
	NewRun(env Env) Store
}

// Env is what a run's storage may use: the memory pool, the data directory
// and its disk limit, the settings, and the run's metric recorder, which
// carries the run's attributes (§7.2).
type Env struct{ /* ... */ }

// Store holds one run's records, from CreateRun to DeleteRun. It is the
// run's mem.Spillable: the pool calls Spill when it needs memory back.
type Store interface {
	mem.Spillable

	// Append copies the records of one Ingest message, all of one side,
	// and returns how many it accepted, which decides whether a failed
	// stream fails the run (v1 §10). It may fall back to sort_merge, and
	// fails only where sort_merge would.
	Append(side record.Side, n int, rec func(i int) (key, value []byte)) (int, error)

	// Seal writes what a run that spilled still holds, and checks the
	// algorithm's preconditions. It returns the Join that every Classify of
	// the run uses: the algorithm's own, or sort_merge's after a fallback.
	// If it fails, the Store keeps every record, and Seal may be called again.
	Seal(ctx context.Context) (Join, error)

	// Free releases the run's memory and removes its files.
	Free()
}

// Join streams the results of a sealed run. It is read-only and repeatable.
type Join interface {
	// Algorithm is the algorithm that runs: the run's own, or "sort_merge"
	// after a fallback.
	Algorithm() string
	Classify(ctx context.Context, opts Options, send func(*vennv1.ClassifyResponse) error) (Stats, error)
}
```

The run manager (`internal/run`) keeps what it keeps today: the run's state, totals, streams and limits. What `internal/buffer` and `internal/join` do today becomes `sort_merge`'s Store and Join. In Rust (v1 §16.1) these would be traits of the same shape.

An algorithm must:

1. **Return what `sort_merge` returns** for every input (§6.1), which the shared tests check (§12).
2. **Check its preconditions only before results are sent, and fall back rather than fail** (§5.2). Its storage must therefore be convertible to `sort_merge`'s, at Seal at the latest.
3. **Reserve every allocation from the pool** (v1 §8.2), and give memory back when the pool calls Spill, unless a Classify is reading it.
4. **Never write during a Classify**, except to spill a run it is about to read, **and work only inside RPCs** (v1 §3, goal 4).
5. **Record the metrics of §7** that apply to it, with the run's attributes.

---

## 5. Choosing at `CreateRun`, and falling back

### 5.1 Why `CreateRun`

- **Storage starts with the first record.** An algorithm decides whether a block holds one side or both, whether it is sorted, and what a spill writes. Changing algorithm later means rewriting what has been stored.
- **Choosing at Seal**, when the sizes of the sides are known, would need storage that suits every algorithm. That storage would be sorted runs, which gives up what `hash` saves.
- **Choosing at Classify** can't change storage, since a Classify doesn't write. It would also let two Classify calls of one run use different algorithms, which muddles a comparison made per run.

```mermaid
flowchart LR
  Create["CreateRun<br/>algorithm pinned,<br/>or drawn by weight"] --> Ingest["Ingest<br/>checked at each spill"]
  Ingest --> Seal["SealRun<br/>checked by hash's<br/>probe pass"]
  Seal --> Classify["Classify<br/>results are sent:<br/>nothing is checked"]
  Ingest -. "a check fails" .-> FB["Fall back to sort_merge:<br/>sort the blocks in memory,<br/>convert the files at Seal"]
  Seal -. "a check fails" .-> FB
  FB --> Classify
```

### 5.2 The fallback rule

1. **Checked before results.** An algorithm checks its preconditions only where no result of the run has been sent: during Ingest and at Seal. A condition that could only be known once results are going out must be measured earlier, as `hash`'s probe pass does, or the algorithm can't have it.
2. **Fall back, never fail.** A precondition that fails, for any reason, falls back to `sort_merge`. The RPC carries on, and the client sees no error.
3. **One way, for the whole run.** A run that has fallen back stays `sort_merge` for every later Classify.
4. **Counted and logged.** The fallback is counted in `venn.join.fallbacks` with its stage and reason (§7.8), and logged with the run ID (§8.3). From then on the run's metrics carry `venn.join.fallback=true`.
5. **Pinned runs fall back too.** A pin chooses the algorithm a run starts with, not one it must finish with.
6. **The cost stays with the algorithm assigned.** Comparisons count a run that fell back against the algorithm it was assigned (§7.10).

Under random assignment, a failure would make a run's success depend on the draw: the same input could succeed under one algorithm and fail under another. A fallback costs time instead, which the metrics show.

### 5.3 How `hash` falls back

| Stage | Reason | Checked | What happens | What it costs |
|---|---|---|---|---|
| `ingest` | `build_too_large` | At each spill: the side with fewer bytes so far, with its table, passes half the budget | The blocks in memory are sorted as `sort_merge` would sort them, and later spills write sorted runs. Files already written are converted at Seal | Converting the files already written |
| `seal` | `build_too_large` | By the probe pass: the build side, its table and the held values would pass half the budget | Seal converts every file to sorted runs | Reading, sorting and writing the run's files again |
| `seal` | `no_memory` | The pool can't give the probe pass its table, even after spilling other runs | Seal converts every file to sorted runs | The same |

**Converting** reads the unsorted files back into blocks in the order they were written, keeping each record's place in ingest order, then sorts the blocks and spills them as sorted runs, as Ingest would have. A merge orders a key's records across files by the files' places in the run (v1 §8.3), so the converted files go ahead of any sorted runs spilled after an Ingest fallback, which hold later records. Converting removes each old file once it has read it, so it needs about one file and one budget of free disk beyond the run's files. It takes blocks from the pool as Ingest does, so it can fail with `MEMORY_EXHAUSTED` where Ingest could. If it fails, with `DISK_EXHAUSTED` say, the run stays `OPEN` with every record, part converted, and SealRun carries on from there when called again, as v1 §10 requires of a failed Seal.

---

## 6. What holds whatever the algorithm

### 6.1 Guarantees

Every algorithm keeps v1's guarantees (v1 §3, goal 5, and v1 §9):

1. **The same results.** Every ingested record appears exactly once in a Classify that ends `OK`, and the results, as a multiset, are those `sort_merge` returns. A key on both sides is one `Match` with every value of both sides.
2. **The same control totals,** checked the same way: a mismatch fails the Classify with `INTERNAL`.
3. **Each key's values in ingest order** on each side.
4. **Empty keys never match** (v1 §7.1).
5. **The same errors for the same input.** A `Match` larger than `VENN_MAX_MATCH_BYTES` fails the Classify with `HOT_KEY`, naming the same key with the same counts. A key on one side never fails, at any size.
6. **The same inputs accepted.** This settles #5's open point. By the fallback rule (§5.2), no algorithm rejects an input that `sort_merge` accepts. A Grace hash join's limit on a key, for example, would have to become a task that runs as a merge (§4.4).
7. **The same states and transitions** (v1 §5.2, v1 §10). A failed Classify leaves the run `SEALED`, and a failed Seal leaves it `OPEN` with every record.
8. **Deterministic results, and batches as stored.** The same input always gives the same results. The batches, apart from how they interleave, depend on the algorithm:
   - `sort_merge` keeps v1 §8.5: the same input gives the same batches, whether or not the run spilled.
   - `hash` gives the same batches for every Classify of a run. Between two runs of the same input, the batches of the larger side's one-sided results can differ, because where its files begin and end depends on when the pool spilled the run, which other runs affect. This narrows v1 §8.5 for `hash`.
9. **Bounded memory and no background work** (v1 §3, goals 3 and 4).

### 6.2 Differences a client can see

| Difference | Decision |
|---|---|
| The algorithm, in `CreateRunResponse` | By design (§10) |
| How long Ingest, Seal and Classify take, and how the time splits between them. A `hash` Seal reads the larger side, and its Classify doesn't merge | Accepted: that is what is being compared |
| The order of results and how they are batched. Under `hash`, two runs of the same input can be batched differently (§6.1, point 8) | Accepted: v1 already leaves the order free (v1 §3, goal 5), and the results don't change |
| When `HOT_KEY` comes. `sort_merge` has sent other results by the time it reaches the key, and `hash` fails before sending any | Accepted: the same error, key and counts, and v1 clients already discard the results of a failed Classify |
| `MEMORY_EXHAUSTED` from a Classify when runs compete for the pool. A `hash` Classify needs a fixed amount, where `sort_merge` can shrink its read buffers or give up workers, so `hash` fails more often | Accepted: retryable, and the run stays `SEALED`, as in v1. This is the one failure that can depend on the draw, but it depends on what other runs hold, not on the data, and it clears when their Classify calls end (open question 10). Counted per algorithm in `venn.errors` (§7.8) |
| `MEMORY_EXHAUSTED` from SealRun. v1's Seal skips a merge it has no memory for, so it never fails this way, but a conversion (§5.3) takes blocks as Ingest does | Accepted: retryable, and the run stays `OPEN` with every record, as after any failed Seal |
| `DISK_EXHAUSTED` at Seal. A `hash` run that falls back at Seal writes its data a second time, so near `VENN_DISK_LIMIT_BYTES` its Seal can fail where `sort_merge`'s wouldn't | Accepted: retryable once there is room, and the run stays `OPEN`, as in v1. Counted per algorithm |
| An algorithm that accepts fewer inputs | Ruled out (§6.1, point 6) |

---

## 7. Metrics

### 7.1 Conventions

- **OpenTelemetry,** which the POC already exports (`VENN_METRICS_EXPORTER`), not the Prometheus endpoint of v1 §14 ([PLAN.md §2](PLAN.md#2-deviations-from-the-proposal)). Metric names are lowercase and dotted, under `venn.`. Mimir translates them for PromQL (#6).
- **Units** are UCUM, as OpenTelemetry uses them: `s`, `By`, and counts in braces, such as `{record}`.
- **Attributes** are under `venn.`, apart from `rpc.method`.
- **No run ID** on any metric, since one series per run would grow without limit. The logs carry the run ID (§8.3).
- **No call per record.** Each metric is recorded once per block, spill, merge, task, read, batch, Ingest stream, Seal, Classify or run. The only exception is the key sample of §7.5, about one call per 1,024 keys. Durations are timed around those units, never around a record. A run's attribute set is built at CreateRun, and again at Seal and on a fallback, so that recording allocates nothing. A test holds the sidecar to this (§12).
- **Series per pod.** The exporter adds the sidecar's resource attributes, such as its pod. Where each pod runs one reconciliation, as a Kubernetes Job with the sidecar beside it would, those attributes bring back about one set of series per run. The metrics are meant to be added up across sidecars, and #6's stack should do that before it stores them (open question 11).

### 7.2 Run attributes

Every metric about a run carries these four attributes. #5 asks for `venn.join.algorithm` on every metric. The sidecar-wide metrics of §7.9 are the exception, because they aren't about one run.

| Attribute | Values |
|---|---|
| `venn.join.algorithm` | The algorithm the run was assigned: `sort_merge` or `hash` |
| `venn.join.fallback` | `true` once the run has fallen back to `sort_merge` (§5.2), `false` until then |
| `venn.assignment` | `random`, or `pinned` when the client chose the algorithm (§8) |
| `venn.workload` | The client's label (§9), absent when it set none |

The outcome metrics of §7.7 carry one more, known from Seal on:

| Attribute | Values |
|---|---|
| `venn.run.budget_ratio` | The run's data over the memory budget, at Seal: `under_1`, `1_to_10`, `10_to_100` or `over_100`. It depends only on the data and the budget. Whether a run spilled would also depend on the algorithm and on other runs, so it isn't used |

### 7.3 Where the time goes

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.join.worker.time` | Counter | `s` | `venn.activity`: `read` (in reads of run files), `send_wait` (waiting for the sender), and the algorithm's own work: `merge` for `sort_merge`; `build` and `probe` for `hash`. `venn.spill.codec`: `none`, `s2` or `zstd` | By each join worker, at the end of each task (`internal/join`) | A high `read`: a spill codec, or read-ahead (#6). A high `send_wait`: the client is the limit, and more workers won't help. A high `merge` or `probe` with CPUs idle: more workers (#6). Join CPU per algorithm |
| `venn.join.workers` | Histogram | `{worker}` | | Each Classify, once planned (`internal/join`) | How often a Classify runs fewer workers than `VENN_JOIN_PARALLELISM` (v1 §8.4): the sizing rule, and the parallelism rule of #6 |
| `venn.join.read_buffer` | Histogram | `By` | | Each `sort_merge` Classify, once planned | How far read buffers shrink below 256 KiB: the sizing rule (v1 §8.4) |
| `venn.spill.duration` | Histogram | `s` | `venn.activity`: `merge`, `encode` (when a codec is set), `write`. `venn.spill.codec` | Once per activity of each spill (`internal/buffer`, `internal/spill`) | A high `write`: a codec (#6). `merge` and `encode` stall the run's streams, a known limitation (README): whether an overlapped spill is worth building. A `hash` spill has no `merge` |
| `venn.seal.duration` | Histogram | `s` | `venn.activity`: `spill` (the last file), `merge` (Seal's merge of files), `probe` (`hash`'s probe pass), `convert` (a fallback's conversion) | Once per activity of each Seal that seals (`internal/run`) | What Seal costs each algorithm, and how often merges and conversions run |

### 7.4 What the sort sees

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.block.sort.duration` | Histogram | `s` | | Each block, whenever it is sorted: by the writer that filled it, or by the spill or Seal that takes it partly full (`internal/buffer`) | The share of ingest that goes on sorting, which `hash` and `presorted_merge` would save. Measured on `sort_merge` before `hash` is built (§13) |
| `venn.block.sort.entries` | Counter | `{entry}` | | The same | With the duration, the cost of sorting per entry |
| `venn.block.sort.tied` | Counter | `{entry}` | | The same: the entries whose hash equals the one before, once sorted | Duplicate keys, whose key bytes the sort must compare |
| `venn.merge.sources` | Histogram | `{source}` | `venn.phase`: `spill`, `compact`, `join` | Each merge: of a spill, of Seal's merge of files, or of a join task (`internal/buffer`, `internal/join`) | Fan-in. In `join`: how far runs are past the sizing rule (v1 §8.4), and when Seal should merge files (§4.4) |
| `venn.merge.key_compares` | Counter | `{compare}` | `venn.phase` | Each merge, at its end | Comparisons of key bytes after equal hashes |
| `venn.merge.records` | Counter | `{record}` | `venn.phase` | Each merge, at its end | How many times each record is merged, and with the merge's time, its cost per record |

### 7.5 Keys

A key's records on one side are its *group* on that side. Keys are sampled by hash: a key is in the sample if the low 10 bits of its hash are zero, about one key in 1,024. Empty keys hash to 0, so they are left out. The sample is the same keys in every run, and needs no state.

These metrics describe the data, not the algorithm, so only runs drawn at random for `sort_merge` record them, during the run's first Classify, at the end of each task. Those runs are a fair sample of the workload. Pinned runs, and runs drawn for other algorithms, don't record them.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.key.group.records` | Histogram | `{record}` | `venn.side` | Each sampled key, by the join worker that finishes it | Records per key on each side: 0 means a one-sided key, and more than 1 a duplicate. How much `hash` would hold |
| `venn.key.group.size` | Histogram | `By` | `venn.side` | The same | The bytes of a key's group on each side: the sizes of `Match`es against `VENN_MAX_MATCH_BYTES` |
| `venn.key.size` | Histogram | `By` | | The same | Key length, which drives the cost of comparing keys and of `hash`'s table |

### 7.6 Whether to sort at all

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.run.side.bytes` | Histogram | `By` | `venn.side`; `venn.side.smaller`: `true` for the side with fewer bytes, the left on a tie | Each run, at Seal (`internal/run`) | Whether the smaller side would fit `hash`. Before `hash` exists, the smaller side and as much again, where most keys have one record on each side (§7.5), estimates what `hash` would need |
| `venn.run.side.records` | Histogram | `{record}` | `venn.side`, `venn.side.smaller` | Each run, at Seal | Record size, and the size of `hash`'s table |
| `venn.ingest.order_breaks` | Histogram | `{record}` | `venn.side` | Each Ingest stream when it ends, once per side it carried (`internal/run`) | The records whose key sorted before the previous key on the same stream and side. 0 means the stream arrived in key order. Whether `presorted_merge` is worth building |
| `venn.hash.memory` | Histogram | `By` | | Each probe pass of a run assigned `hash`, whether the run fits or not | What a `hash` Classify needs (§4.3), against the budget: whether half of it is the right share, and how often `hash` applies |

The order check compares each record's key with the previous one on its stream and side. It is the one cost per record that v2 adds. If it shows in `venn.run.busy`, it can be made on a sample of messages instead.

### 7.7 Outcome per run

These are recorded once per run, when its first Classify ends `OK`, so that a run counts once however often it is classified. A run whose Classify never ends `OK` isn't here: `venn.run.ended` counts it (§7.8), and a comparison reads both. Each metric carries `venn.run.budget_ratio` besides the run attributes.

The raw values let a comparison add runs up, as total seconds over total GiB. `venn.run.cost` divides each run's times by its data instead, so that each run is one sample of cost per GiB.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.run.data` | Histogram | `By` | | The run's data: the key and value bytes of both sides | Run size: the sizing rule applied to its 95th percentile (#6). The denominator of every cost per GiB |
| `venn.run.duration` | Histogram | `s` | `venn.phase`: `ingest`, `seal`, `classify` | `ingest`: from the run's first Ingest message to the end of its last stream. `seal`: the SealRun that sealed it. `classify`: its first `OK` Classify | Wall time |
| `venn.run.busy` | Histogram | `s` | `venn.phase` | The time the sidecar spent working for the run in each phase: copying, sorting, merging, encoding, probing and emitting, but not waiting on the client, the disk or the sender | CPU, which Go can't measure per run while runs overlap, so this stands in for it |
| `venn.run.cost` | Histogram | `s/GiBy` | `venn.phase`; `venn.cost.kind`: `wall` (from `venn.run.duration`) or `busy` (from `venn.run.busy`) | The same times over the run's data, for runs with data | One sample per run of cost per GiB: the comparison between algorithms, with confidence intervals, and their weights (#6) |
| `venn.run.written` | Histogram | `By` | | Bytes written to the run's files | Over `venn.run.data`: 1 is the data written once. Seal's merges and conversions add to it |
| `venn.run.read` | Histogram | `By` | | Bytes read from the run's files, by Seal and by its first `OK` Classify | Over `venn.run.data`: `hash`'s second read, and what a slow volume costs |
| `venn.run.memory.peak` | Histogram | `By` | | The most the run had reserved from the pool at once. The pool will need to count reservations per run, which it doesn't today | Memory per algorithm, against the budget |

A small run's fixed costs make its cost per GiB large, so `venn.run.cost` should be compared within one `venn.run.budget_ratio`.

### 7.8 Runs, fallbacks and errors

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.run.created` | Counter | `{run}` | | At CreateRun (`internal/api`) | The sample-ratio check of §7.10: each algorithm's share of random runs should match its weight |
| `venn.run.ended` | Counter | `{run}` | `venn.run.outcome`: `classified` (a Classify ended `OK`), `failed` (the run went `FAILED`, or every Classify of it failed), `unclassified` (it was deleted without a Classify) | At DeleteRun, and at shutdown for the runs still there | Failure rates per algorithm |
| `venn.join.fallbacks` | Counter | `{run}` | `venn.fallback.stage`: `ingest` or `seal`; `venn.fallback.reason` (§5.3) | When a run falls back | How often an algorithm's precondition fails, where and why: part of what assigning it costs |
| `venn.errors` | Counter | `{error}` | `rpc.method`; `venn.error.reason`: the `ErrorDetail` reason, such as `MEMORY_EXHAUSTED` | Each RPC that ends with an `ErrorDetail`, with the run attributes when the run is known (`internal/api`) | Errors per algorithm, which otelgrpc's RPC metrics can't split by run attributes |
| `venn.join.weight` | Gauge | `1` | `venn.join.algorithm` only | At startup, each algorithm's weight in `VENN_JOIN_ALGORITHMS` | Which weights were in force, so that a comparison uses runs drawn under the same ones |

### 7.9 Sidecar-wide

v1 §14 listed most of these, and the POC doesn't record them. They carry no run attributes. Values that add up across sidecars are UpDownCounters, as OpenTelemetry's conventions have them.

| Metric | Instrument | Unit | Attributes | Recorded | Informs |
|---|---|---|---|---|---|
| `venn.memory.limit` | UpDownCounter, observed | `By` | | When exported | The budget, for every ratio against it |
| `venn.memory.reserved` | UpDownCounter, observed | `By` | | When exported, from the pool (`internal/mem`) | Use of the budget |
| `venn.memory.idle` | UpDownCounter, observed | `By` | | The same | Idle blocks held for the next records |
| `venn.disk.used`, `venn.disk.limit` | UpDownCounter, observed | `By` | | When exported, from disk accounting (`internal/spill`) | Disk headroom |
| `venn.run.count` | UpDownCounter, observed | `{run}` | `venn.run.state`: `open`, `sealed`, `failed` | When exported, from the run manager | How many runs share the pool |
| `venn.join.parallelism` | UpDownCounter, observed | `{worker}` | | When exported: `VENN_JOIN_PARALLELISM` | The parallelism rule of #6, with the CPUs below |

The process's CPU time and the CPUs the Go runtime may use (`process.cpu.time`, `go.processor.limit`), and the runtime's memory, which the container limit and `GOMEMLIMIT` are set against, come from OpenTelemetry's runtime and process instrumentation (open question 8).

### 7.10 Reading a comparison

These rules are for the CLI of #6, and for anyone comparing algorithms by hand:

- **Only random runs.** Pinned runs were chosen, not drawn, so they are left out.
- **By assignment.** A run that fell back counts against the algorithm it was assigned, since choosing an algorithm also costs its fallbacks. The runs that didn't fall back aren't a fair sample, because they are the ones that suited the algorithm: `venn.join.fallback` shows what an algorithm costs where it applies, not how it compares.
- **Failures as well as cost.** The outcome metrics leave out runs that never classified, so a comparison reads `venn.run.ended` and `venn.errors` beside them.
- **Check the shares first.** If an algorithm's share of `venn.run.created` differs from its weight by more than chance allows, something other than the draw is choosing the algorithm, and the comparison can't be trusted.
- **The same weights, the same workload.** Compare runs drawn under the same `venn.join.weight`, within one `venn.workload`.
- **In total and per run.** Add runs up, as the sum of `venn.run.duration` over the sum of `venn.run.data`, for what an algorithm costs in all. Use `venn.run.cost`, one sample per run, for its spread, within one `venn.run.budget_ratio`.
- **Runs aren't independent.** Runs on one sidecar share its machine and its pool, so a confidence interval should treat each sidecar as a cluster where the stored metrics still tell sidecars apart (open question 11). An algorithm's runs can also slow the other runs in the pool, so a comparison measures each algorithm in the mix its weights make, not alone. Windows with different weights show how much the mix matters.

---

## 8. Random assignment

Assignment works like splitting live traffic between versions of a service.

### 8.1 Rules

- **The unit is a run.** The algorithm is drawn once, at CreateRun, and never drawn again. Every Ingest, Seal and Classify of the run uses it, or `sort_merge` after a fallback.
- **Weights** come from `VENN_JOIN_ALGORITHMS`, for example `sort_merge=90,hash=10`. Each weight is a whole number, 0 or more, and an algorithm is drawn with a probability of its weight over their total. An algorithm left out has weight 0: it is never drawn, but it can be pinned. The default is `sort_merge=100`, which draws `sort_merge` for every run, as v1 does.
- **The draw** is uniform, from a random source that nothing in the request or the data affects.
- **A client may pin** an algorithm with `join_algorithm` on CreateRun: any algorithm the sidecar has, weight 0 included. Pinned runs carry `venn.assignment=pinned` and are left out of comparisons. They fall back like any other run (§5.2).
- **The assignment is reported** in `CreateRunResponse.join_algorithm`, and logged with the run ID (§8.3). To reproduce a run, pin the algorithm its log shows.

### 8.2 Choosing weights

- Start a new algorithm on a small share, 10% say, and watch `venn.join.fallbacks` and `venn.errors`.
- Keep a small share, about 5%, on each algorithm that isn't the best, even once one has won. Workloads change, and a comparison is only as current as its runs.
- Set a weight to 0 to stop drawing an algorithm.
- Weights are read at startup, so a change takes effect as each sidecar restarts.

### 8.3 Logs

The records that v1 §14 keys by run ID carry the run's attributes:

- **"run created":** `venn.run_id`, `venn.join.algorithm`, `venn.assignment` and `venn.workload`.
- **"run fell back":** `venn.run_id`, `venn.fallback.stage`, `venn.fallback.reason`, and the numbers the check compared.
- **"run sealed" and "classify finished"** add `venn.join.algorithm` and `venn.join.fallback` to the fields they log today.

---

## 9. The workload label

- **`CreateRunRequest.workload`** is set by the client, and says what kind of reconciliation the run is, such as `payments` or `card_settlement`. It is optional.
- **Format:** at most 32 bytes of ASCII letters, digits, `_`, `-` and `.`. Anything else is `INVALID_REQUEST`.
- **What it does:** it labels the run's metrics (`venn.workload`) and logs, and nothing else. It doesn't change how the run is stored, joined or assigned.
- **Why:** a sidecar that serves several kinds of reconciliation would otherwise mix them in every comparison, and an algorithm that wins for one kind could lose for another. Only the client knows which kind a run is.
- **Few values.** Each value multiplies the series of every run metric. `VENN_WORKLOADS` lists the labels a sidecar records, and any other label is recorded as `other` and logged once. Unset, a sidecar records the first 8 distinct labels it sees, and the rest as `other`. Which labels those are can then differ between sidecars, so set `VENN_WORKLOADS` wherever more than 8 could appear.

---

## 10. API

The additions, against v1's Appendix A:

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

- **It stays `venn.v1`.** The fields are new, and no field, RPC or error reason changes. Changes within v1 are additive only (v1 §12), and these are. Behaviour changes only as §6.2 lists, and only once the weights draw an algorithm other than `sort_merge`. The default weights keep v1's behaviour.
- **Removing an algorithm** makes a request that pins it fail with `INVALID_REQUEST`. Pins are for tests and for reproducing runs, and a sidecar release that removes an algorithm says so.
- **Names, not an enum.** `join_algorithm` is a string. The set of algorithms belongs to the engine, which v1 keeps behind the API (v1 §3, goal 6), so adding or removing an algorithm shouldn't need a new proto. The same names are used in `VENN_JOIN_ALGORITHMS`, the logs and the metrics.
- **No new error reasons.** An unknown algorithm, or a bad workload label, is `INVALID_REQUEST`. For an unknown algorithm, the detail lists the algorithms the sidecar has.
- **`CreateRun`** (v1 §6.2) also checks the two fields, and assigns the algorithm before it creates the run.

| Client | Sidecar | What happens |
|---|---|---|
| v1 | v2 | The run is drawn at random and has no workload label. The client ignores the response's new field. |
| v2 | v1 | The sidecar ignores both new fields, and the response's `join_algorithm` is empty. That tells a client that pinned an algorithm that its pin wasn't applied. |

`SealRunResponse` doesn't report a fallback. A fallback changes nothing a client must act on, and the logs and metrics record it (open question 4).

---

## 11. Configuration

Two new variables. v1 §11's are unchanged.

| Variable | Default | Meaning |
|---|---|---|
| `VENN_JOIN_ALGORITHMS` | `sort_merge=100` | Weights for random assignment (§8): `name=weight` pairs separated by commas. Each weight is a whole number, 0 or more, and at least one must be above 0. An algorithm left out has weight 0. |
| `VENN_WORKLOADS` | unset | The workload labels a sidecar records, separated by commas. Any other label is recorded as `other`. Unset: the first 8 distinct labels it sees (§9) |

As with every variable, a bad value stops the sidecar at startup, naming the variable: an unknown algorithm, a negative weight, or weights that are all 0.

---

## 12. Testing

- **The oracle's property tests run for every algorithm.** The property tests of `internal/join` and `internal/run` (v1 §17) take the algorithm as a parameter. They generate data with duplicates, skew, empty keys and keys that differ only in their last byte, under random budgets, parallelism and batch sizes, and compare the output with the oracle's as a multiset (`oracle.Diff`) and with the values in order (`oracle.DiffOrdered`).
- **Every algorithm against `sort_merge`.** The same input gives each algorithm the same results, the same Seal totals, and, for a hot key, the same `HOT_KEY` error naming the same key with the same counts.
- **Every fallback.** A test hook makes each precondition fail at each point it is checked (§5.3). The results don't change, the client sees no error, and the fallback is counted and logged once. A Seal that fails partway through a conversion, and is called again, gives the same results.
- **Determinism.** v1 §17's test, the same batches whether or not a run spilled, runs for `sort_merge`. For `hash`, two Classify calls of one run give the same batches, and runs of the same input that spilled at different points give the same results (§6.1, point 8).
- **That the algorithm ran.** A test aimed at an algorithm checks that the run didn't fall back, from `venn.join.fallbacks` or the run's log record, so that a silent fallback can't pass for the algorithm working.
- **The end-to-end suite runs once per algorithm.** The harness pins every run it creates to `VENN_E2E_ALGORITHM` and checks that the response reports it. `make e2e` runs the suite for each algorithm.
- **Assignment.** Weights of 50 and 50 over many runs, drawn from a seeded random source so that the test can't flake, give shares within binomial bounds. A pin wins over the weights, weight 0 included. An unknown name is `INVALID_REQUEST`. Pinned runs carry `venn.assignment=pinned`.
- **Metrics,** through `humustest.NewTelemetry`, as the in-process tests can already ([PLAN.md §8.1](PLAN.md#81-layers)). Each instrument of §7 has its name, unit and attributes, and none has a run ID. The workload limit holds. The cost rule holds: for a run of a million records, the instrument calls must stay a small fraction of one per record.
- **Measurements.** `TestMeasure` runs for each algorithm, so that the performance docs can compare them on the same data.

---

## 13. Delivery order

The implementation stories, to be filed once this draft is approved, in this order:

1. **Metrics on `sort_merge`** (§7), with no change in behaviour. They show how much of ingest goes on sorting, which is what `hash` would save, and give #6 real data.
2. **The engine interface** (§4.5), with `sort_merge` moved behind it and no change in behaviour.
3. **Assignment and the API** (§8 to §10): the weights, pinning, the workload label, the fallback counter and the logs, with `sort_merge` as the only algorithm.
4. **`hash`** (§4.3, §5.3), with the tests of §12.
5. **Later candidates** (§4.4), each with the measurements that justify it.

The CLI of #6 can start after story 1, on recorded data. Its recommendation of weights needs stories 3 and 4.

---

## 14. Alternatives considered

| Alternative | Decision |
|---|---|
| **Choosing the algorithm at Classify** | Rejected. Storage is decided at Ingest, a Classify can't rewrite it, and two Classify calls of one run could use different algorithms (§5.1). |
| **Choosing at Seal**, when the sizes are known | Rejected. Ingest would need storage that suits every algorithm: sorted runs, which give up what `hash` saves (§5.1). |
| **Failing when a precondition fails** | Rejected. Under random assignment, the same input could then succeed or fail depending on the draw (§5.2). |
| **A strict pin**, which fails instead of falling back | Rejected, for the same reason. Tests check that the algorithm ran from the metrics or the logs instead (§12). |
| **`hash` over sorted runs**, keeping v1's storage with one side per file | Rejected as the first hash join. It falls back for free, but it still sorts, so it saves only the Classify's merge, and v1's join runs at full speed within the sizing rule. It can be looked at again if `venn.join.worker.time` shows that merging dominates. |
| **`hash` without the probe pass**, sending one-sided results as it goes and failing if its held values outgrow memory | Rejected. The failure would come after results were sent. A Classify can't convert a run, so the run would fail the same way on every retry, where `sort_merge` would succeed (§4.3). |
| **An enum of algorithms in the proto** | Rejected. Adding or removing an algorithm would change the API, which v1 keeps independent of the engine (§10). |
| **Assignment per Classify, per Ingest stream or per client** | Rejected. Per Classify and per stream conflict with storage chosen at CreateRun. Per client isn't random: an algorithm would be compared on different clients' data. |
| **Weights that adjust themselves** (a multi-armed bandit) | Deferred. In v2 an operator sets the weights, and #6's CLI recommends them. |
| **A run ID on metrics** | Rejected. One series per run grows without limit. The logs carry the run ID (§8.3). |
| **A workload derived by the sidecar** | Rejected. The sidecar can't tell kinds of reconciliation apart, and only the client knows which kind a run is (§9). |

---

## 15. Open questions

1. **`hash`'s share of the budget.** This draft uses half, the share v1 gives read buffers (v1 §8.4). Should it be a fixed constant, set from `venn.hash.memory`, or a variable?
2. **A cheaper probe pass.** If `hash` stored the larger side's keys apart from its values, the probe pass at Seal could read only the keys, a fraction of the side. Is that worth a second file per spill? `venn.run.read` and `venn.seal.duration` would tell.
3. **Weights per workload.** The best algorithm can differ between workloads, and #6 can recommend weights per workload. Should `VENN_JOIN_ALGORITHMS` take weights per workload label, so that a sidecar can act on that?
4. **Reporting a fallback to the client.** Should `SealRunResponse` say which algorithm will run, for the client's own logs? This draft says no (§10).
5. **Histogram buckets.** Exponential (base-2) histograms need no bucket boundaries chosen in advance, but Mimir keeps them only as native histograms, which must be enabled. Explicit boundaries work everywhere, but must be chosen per metric. To settle with #6's stack.
6. **The key sample's rate.** One key in 1,024 gives about 21,000 samples for the 22 million keys of the POC's 10 GiB runs, but only about 100 for a run of 100,000 keys. Is that rate right, and should it be a setting?
7. **The order check's cost** (§7.6). Is one comparison of keys per record acceptable, or should it be sampled from the start?
8. **Go runtime metrics.** Does humus turn on OpenTelemetry's runtime instrumentation, which records the Go heap and the memory the runtime has mapped? If not, the sidecar should, so that #6 can check `GOMEMLIMIT` and the container limit against real use.
9. **`presorted_merge`: detected or declared?** This draft detects key order (§4.4). A client could instead declare that its streams are sorted, which would let the sidecar skip the check, but a wrong declaration would then need the same fallback.
10. **A `hash` Classify short of memory.** It fails with `MEMORY_EXHAUSTED` when other runs hold what it needs, and can't fall back (§6.2). Should it wait for the pool to free memory, until its context ends, instead? The pool has no way to wait today.
11. **Series per pod** (§7.1). Should #6's stack add the `venn.*` metrics up across sidecars before storing them, for example in an OpenTelemetry Collector? That bounds the series, but a comparison can then no longer treat each sidecar as a cluster (§7.10). Keeping a coarser attribute, such as the node or the deployment, is a middle way.
