# Design

The sidecar runs next to your application, in the same pod. Your application streams records for a left and a right side into a **run**, seals it, then streams back every key classified as left only, right only or both. The sidecar never holds more than its memory budget.

Every run is stored and joined by the join algorithm your application named for it at CreateRun, with that algorithm's settings ([Proposal v2](proposal/v2/README.md)). The sidecar has two, behind one [engine interface](#the-engine-interface), and both return the same results for the same input:

- **`sort_merge`**, v1's engine. When the budget is full it sorts what it holds and writes it as one run file, and the join merges a run's files, holding one key at a time. Most of this document describes it.
- **`hash`**. It keeps the smaller side in a table and streams the larger side past it, sorting neither. When the budget is full it writes a side as it is; at Seal it measures what a Classify will hold, and if that won't fit its share of the budget, the run falls back to `sort_merge` before any result is sent, and SealRun says so. See [The engine interface](#the-engine-interface).

Whatever the algorithm, the run manager measures each run's data shape as records arrive, and every run's SealRun and Classify report it, with the memory each algorithm would need for the run and where its time, IO and memory went, in the same terms, so that runs of different algorithms can be compared.

## Components

```mermaid
flowchart TB
  App(["Your application"])

  subgraph Sidecar["venn-sidecar container"]
    API["gRPC API<br/>TLS :7443"]
    Runs["Run manager"]
    Blocks["Blocks<br/>sorted: sort_merge<br/>unsorted: hash"]
    Join["Join<br/>merge: sort_merge<br/>table: hash"]
    Pool["Memory pool<br/>one budget"]
    Disk[("Run files")]
  end

  App -- "CreateRun · Ingest<br/>SealRun · Classify · DeleteRun" --> API
  API --> Runs
  Runs -- "Ingest" --> Blocks
  Runs -- "Classify" --> Join
  Blocks -- "reserve" --> Pool
  Join -- "reserve" --> Pool
  Pool -. "spill when full:<br/>a run's blocks, one file" .-> Disk
  Join -- "read" --> Blocks
  Join -- "read" --> Disk
  Join == "results" ==> App
```

Inside `sort_merge`'s join engine (step by step in [How a Classify runs](#how-a-classify-runs-step-by-step)):

```mermaid
flowchart LR
  Plan["Plan<br/>fences → tasks"] --> Workers["Workers × parallelism<br/>loser-tree merge"] --> Emitter["Emitter per worker<br/>one key at a time"] --> Sender["Single<br/>sender"] --> Client(["Your application"])
```

| Component | Code | Job |
|---|---|---|
| gRPC API | `internal/api` | Validates every request, checks the run's state, and maps every failure to a gRPC code plus a `ErrorDetail` detail |
| Run manager | `internal/run` | Creates runs with UUIDv7 IDs, enforces `VENN_MAX_RUNS`, tracks each run's state, streams and per-side record totals, measures each run's data shape, cancels a run's streams and Classify on DeleteRun, and owns the run's directory and the one aligned write buffer every spill goes through. It reaches a run's storage and its join only through the [engine interface](#the-engine-interface) |
| Engine interface | `internal/engine` | The interface every join algorithm implements: `Algorithm`, `Env`, `Store` and `Join`, and the rules an algorithm keeps |
| `sort_merge` | `internal/engine/sortmerge` | v1's engine behind the interface: the block memtable is its `Store`, the join engine its `Join` |
| `hash` | `internal/engine/hash`, `internal/hashtable` | A table of the smaller side, which the larger side streams past: the block memtable kept unsorted is its `Store`; its Seal measures what a Classify will hold, and falls back to `sort_merge` when it won't fit |
| Records | `internal/record` | The one encoding of a record, in memory and on disk: hash, key and side, value. A key's hash is XXH3, its top byte the record's fence |
| Block memtable | `internal/buffer` | Copies each record once into a 1 MiB block: records from the front, a 16-byte sort entry (hash, offset, ingest ticket) from the back. The goroutine that fills a block sorts its entries. A spill merges every block of the run into one file |
| Merge | `internal/merge` | A loser tree over sorted sources, in (hash, key, side, ingest) order |
| Memory pool | `internal/mem` | Holds the single memory budget. Every block, decoded message, read buffer, arena and output batch reserves before it allocates. Blocks a spill empties stay reserved as idle buffers for the next records, until a reservation needs the room. When a reservation doesn't fit, the goroutine asking for memory drops idle buffers, then spills the largest unpinned runs to 80% of the budget, and retries once. There is no background work |
| Run files | `internal/spill` | Writes sorted run files with direct I/O through an aligned buffer, optionally in compressed blocks, keeps each file's table of fences, reads segments of them with `pread` through cursors that leave large values on disk until they are emitted, tracks them against `VENN_DISK_LIMIT_BYTES`, and empties the data directory at startup |
| Join engine | `internal/join` | Plans fences into tasks, merges each task's segment of every file and block on a worker, emits results through an arena of chunks and a single sender, checks control totals, and merges files at Seal when there are too many |
| Health | `grpchealth` (humus) | Serves `grpc.health.v1` in plaintext on `:8081` for the startup and readiness probes |

## The engine interface

Every join algorithm implements one interface, in `internal/engine` ([Proposal v2, Engine interface](proposal/v2/engine.md)), behind which it stores a run and joins it. The sidecar has two, `sort_merge` and `hash`. Every CreateRun names the algorithm its run uses, with its settings, in `join_algorithm`, and SealRun reports the one every Classify of the run uses.

| Type | What it is |
|---|---|
| `Algorithm` | One way of storing and joining runs. `Name` is its name in the logs and metrics, and its field in `JoinAlgorithm`'s oneof. `Resolve` checks the settings a run was given and fills in every unset one with its default; a setting out of range, or a field of the settings message the sidecar doesn't know, is a `SettingError` naming the field, by its number if it is unknown. `NewRun` returns a new run's `Store` |
| `Env` | What a run's storage may use: the run's own memory account and disk account, its directory, the sidecar's one spill write buffer, the sidecar's settings, and the run's recorder, which carries the run's attributes. `Spilling` asks the run manager what makes a spill now, and where it counts. `FellBack` tells it, once, that the run fell back, which it logs |
| `Store` | One run's records, from CreateRun to DeleteRun, and the run's `mem.Spillable`: the pool spills it through the run. `Append` copies one Ingest message's records, with the hash of each key the run manager already computed. `Seal` writes what it must, checks the algorithm's preconditions, and returns the run's `Join`; if it fails, the `Store` keeps every record and may be sealed again. `Free` releases its memory once no Classify reads it |
| `Join` | Streams a sealed run's results, read-only and repeatably. It reports the algorithm that runs, why the run fell back if it did, what its Seal measured of its own mechanics, and, from each Classify, its workers, the memory they were granted, the results' totals and its diagnostics |

The run manager keeps what it kept before the interface: each run's state, totals, streams and limits, its time and footprint per phase, and its data shape, which it measures as records arrive, hashing each key once and handing the hash to the `Store`. It creates the run's directory, and removes it at DeleteRun once no file is being written. `sort_merge` is v1's engine moved behind the interface, with no change in behaviour: `internal/buffer` is its `Store`, spilling through the run's directory and the shared write buffer and merging files at Seal, and `internal/join` is its `Join`.

The proto names the messages the interface uses: `JoinAlgorithm`, whose oneof holds `SortMerge sort_merge = 1` and `Hash hash = 2`; `SortMerge`, with its one setting, `max_join_files`, how far Seal merges a run's files ([#27](https://github.com/Zaba505/reconciliar-sidecar-poc/issues/27)); `Hash`, with its one setting, `memory_percent`; and `Fallback`.

`hash` (`internal/engine/hash`) is a hash join of the smaller side ([Proposal v2, `hash`](proposal/v2/hash.md)), with one setting, `memory_percent`, the share of the budget a Classify of the run may hold.

- **Ingest.** Its `Store` is `internal/buffer` kept unsorted, one side per block, never sorted. When the pool needs memory it writes the side with more bytes in memory as an unsorted file of that side, the records as they are, in the stretches their Append sections filled, with where each block starts, so a block is the same records in memory or on disk. At each such spill it checks that the side with fewer bytes, with the least its table takes, still fits its share; if not, the run falls back at once.
- **Seal: the probe pass.** The build side is the side with fewer key and value bytes, the left on a tie. Seal writes what a spilled run still holds of the larger side, indexes the build side in a table (`internal/hashtable`), reading back what of it spilled, and reads the larger side once, sending and holding nothing, to measure what a Classify will hold and find the first hot key in (hash, key) order, the one `sort_merge` would name. A hot key seals the run as `hash` whatever the measure; a measure within the share seals it as `hash` and frees the table; otherwise, or if the pool can't give the pass its table, the run falls back: it becomes a `sort_merge` `Store` over the same buffer, sorted then, which converts the unsorted files at Seal. Seal also fixes the *units*, groups of the larger side's blocks by id, that a Classify streams.
- **Classify.** A run with a hot key fails with `HOT_KEY` before anything is sent. Otherwise the Classify reserves what the probe pass measured, beside the build side's blocks, and then its workers' read buffers, the most the held values' arenas can take and its batches; if the pool can't give it that, even after spilling the run's blocks, it fails with `MEMORY_EXHAUSTED` having sent nothing, and the run stays `SEALED`. It builds the table again from the build side, in memory or read back. Its workers then stream the larger side a unit at a time, each through one read buffer: a record whose key isn't in the table is sent at once as a one-sided result, and one whose key is, is copied into the worker's arena and pushed onto the key's held chain by compare-and-swap. A worker sends its batch at the end of each unit. Last, each of the table's 256 parts is emitted as a task, its keys sorted by (hash, key) and each key's chains by ingest order: a key with values held is a `Match`, one without is one-sided results of the build side, and the build side's empty keys, never in the table, go with part 0. The control totals are checked as `sort_merge` checks them. The batches of a unit depend only on its blocks, and those of a part only on the data, so every Classify of the run sends the same batches however its blocks were spilled since Seal.
- **Measured in shared terms.** Its tasks run on `internal/join`'s workers, emitters and single sender (`join.RunTasks`), so it counts the results' totals, times its tasks and its batches' waits, and reserves every byte as `sort_merge` does; its reads go through `internal/spill`'s counting layer, and its own mechanics into its diagnostics, `hash.*`.

### Rules for an algorithm

An algorithm must:

1. **Return what `sort_merge` returns** for every input ([Guarantees](proposal/v2/guarantees.md)), which the shared tests check.
2. **Check its preconditions only before results are sent, and fall back rather than fail** ([the fallback rule](proposal/v2/fallback.md#the-fallback-rule)). Its storage must therefore be convertible to `sort_merge`'s, at Seal at the latest. `sort_merge` has no precondition, so it never falls back.
3. **Reserve every allocation from the pool**, and give memory back when the pool calls Spill, unless a Classify is reading it.
4. **Never write during a Classify**, except to spill a run it is about to read, **and work only inside RPCs**.
5. **Measure itself in shared terms.** It times its work by the activities of [Time](proposal/v2/metrics.md#time), does its file IO through `internal/spill`'s counting layer, reserves through the run's own memory account, and counts the results' totals at Classify through the shared counter its emitter calls before the request's region filter, so that its share of the metrics and the run report means what every other algorithm's does. Its own mechanics go only in its diagnostics, keyed `<algorithm>.<name>`. The run manager measures the data shape, which no algorithm does. `sort_merge` keeps this rule: its sorts, spills, merges and join are timed by those activities, its files are read and written through the counting layer, it reserves through the run's account, and its emitter counts the results' totals.

## Lifecycle of a run

This diagram follows one run down one path. To see every path the same run can take, open [the sidecar as a Petri net](petri-net.html) in a browser and step through it. It shows what the diagram can't: the pool spilling the run whenever it is empty and the run isn't pinned, the workers and the single sender under backpressure, DeleteRun cancelling a Classify, and why a reservation that doesn't fit fails instead of waiting. A Classify that pins the run in memory and then waits for its loser trees waits for memory only the run's own pinned blocks hold, and never gets it. `poc/internal/petri` checks the same net's invariants over every marking it can reach, and that every transition can fire in one, in CI.

```mermaid
sequenceDiagram
  autonumber
  participant App as Your application
  participant API as Sidecar API
  participant Pool as Memory pool
  participant Disk as Run files
  participant Join as Join engine

  App->>API: CreateRun()
  API-->>App: run_id (OPEN)

  par one or more Ingest streams, both sides mixed
    loop each batch (about 1 MiB)
      App->>API: IngestRequest(run_id, side, records)
      API->>Pool: reserve message + blocks
      opt budget full
        Pool->>Disk: sort the largest run's blocks into one new file
      end
      Note over API: records copied into blocks, sort entries beside them
    end
    App->>API: close stream
    API-->>App: IngestResponse (stream's counts committed)
  end

  App->>API: SealRun(run_id)
  opt the run spilled
    API->>Disk: write the rest as the last file, merge files if too many
  end
  API-->>App: per-side totals (SEALED, now read-only)

  App->>API: Classify(run_id, regions filter)
  API->>Join: plan fences into tasks of equal bytes
  loop each task, up to VENN_JOIN_PARALLELISM at once
    Join->>Disk: pread the task's segment of every file
    Note over Join: loser-tree merge in (hash, key, side, ingest) order,<br/>one key at a time: left_only / right_only / both
    Join-->>App: ClassifyResponse batches (single sender)
  end
  Note over Join: joined counts must equal Seal totals
  API-->>App: stream ends OK (or INTERNAL on a mismatch)

  opt Classify again
    App->>API: Classify(run_id) gives the same results
  end

  App->>API: DeleteRun(run_id)
  API->>Disk: remove the run's directory
  API-->>App: OK
```

## Run states

```mermaid
stateDiagram-v2
  [*] --> OPEN: CreateRun
  OPEN --> OPEN: Ingest stream commits, or SealRun fails writing
  OPEN --> SEALED: SealRun (no stream open)
  OPEN --> FAILED: stream ends uncommitted after records were accepted, or DISK_EXHAUSTED during Ingest
  SEALED --> SEALED: Classify (repeatable, read-only)
  OPEN --> [*]: DeleteRun
  SEALED --> [*]: DeleteRun
  FAILED --> [*]: DeleteRun
```

A Classify that fails, for example with `HOT_KEY` or a cancelled client, leaves the run `SEALED`, so it can be retried. A `FAILED` run can only be deleted. SealRun of a run that spilled writes a file, and if that fails, with `DISK_EXHAUSTED` say, the run stays `OPEN` with every record it had: SealRun can be retried once there is room.

## How the join works

- **Ingest.** A record is hashed and copied once into a block of the run. Nothing is partitioned. Each Append section takes an ingest ticket, so a stream's records keep their order.
- **Spill.** When a reservation doesn't fit, the pool spills the largest run: every one of its blocks is merged by its sorted entries into one new file, `runs/<id>/<seq>.run`, in sequential writes of the 1 MiB write buffer. Ingest streams of that run wait while it is written. A run is a few large sorted files, about one per budget of data, whatever its keys.
- **Seal.** A run that spilled writes what it still holds as its last file, so a sealed run holds only its files' fence tables (about 2 KiB each) in memory. If a Classify couldn't read all the files with one worker and read buffers of 16 KiB, Seal merges neighbouring files first, unless the pool has no memory for the merge, in which case the Classify reads more files ([Compacting run files at Seal](#compacting-run-files-at-seal)). A run that never spilled stays in memory, sorted, and is joined from there.
- **Planning.** The hash's top byte is its fence: 256 equal ranges, which every file records the offsets of. A Classify cuts the fences into tasks of about equal bytes, eight per worker, and gives each worker one read buffer per file, as large as the budget allows. It runs fewer workers rather than shrink buffers below 32 KiB, or let their largest Matches take more than three quarters of the budget. The plan depends only on the data, so the batches do too.
- **Merging.** A worker merges its task's segment of every file and block with a loser tree, in (hash, key, side, ingest) order, so each key's left records come before its right ones, each side in ingest order. It holds a key's left records until its first right record, or the next key, shows whether they are a `Match` or `left_only` results. A right record with no left ones before it is `right_only` at once. Nothing is loaded: each byte of a file is read once, sequentially.
- **Hot keys.** A `Match` is held in its worker's arena, a list of chunks that never move, so it needs its size once. A `Match` larger than `VENN_MAX_MATCH_BYTES` fails the Classify with `HOT_KEY`, naming the key and its per-side counts. A key on one side only needs no `Match`: once its held records reach the limit, the worker scans the rest of the key without keeping it, finds no right record, emits what it held, goes back, and streams the rest as one-sided results, however many.
- **Large values.** A record larger than its cursor's read buffer is not read whole: the cursor holds its key, and the value is read straight into the arena when its result is emitted. A result larger than `VENN_OUTPUT_BATCH_BYTES` is sent in a batch of its own, so a client whose Matches can exceed 4 MiB must raise its gRPC receive limit (grpc-go's default).
- **Empty keys** hash to 0, sort first and never match one another. Each is a one-sided result.
- **Output and backpressure.** Workers hand finished batches to a single sender, because gRPC allows one send at a time per stream. When your application reads slowly, gRPC flow control blocks the sender, which blocks the workers, so memory stays within budget. A batch's arena and structs are used again once it is sent.
- **Control totals.** The engine counts every record it joined on each side, including results removed by the `regions` filter. The stream ends `OK` only if those counts equal the totals returned by SealRun.

## How records are laid out in memory and on disk

Blocks exist only in memory. A spill doesn't write blocks out: it merges all of a run's blocks into one new run file, in the order a Classify reads. A record is the same bytes in both places:

```
┌─────────┬───────────────────────┬──────────────┬───────┬─────────┐
│ hash    │ uvarint               │ uvarint      │ key   │ value   │
│ u64, LE │ key length × 2 + side │ value length │       │         │
└─────────┴───────────────────────┴──────────────┴───────┴─────────┘
  8 bytes   1 byte if the key is    1 byte if the value
            under 64 bytes          is under 128 bytes
```

The hash is the key's XXH3, or 0 for an empty key. Its top byte is the record's **fence**, one of 256 equal ranges of the hash, which is how a Classify divides its work.

A block is one allocation of 1 MiB, or a 32nd of a small budget. Records fill it from the front, and a 16-byte sort entry per record fills it from the back, until the next record and its entry don't fit:

```
offset 0                                                           end of the block
┌──────────────┬──────────────┬──────────────┬────────────┬───────┬───────┬───────┐
│ record A     │ record B     │ record C     │            │ entry │ entry │ entry │
│ hash c2…     │ hash 1a…     │ hash 3f…     │    free    │ → B   │ → C   │ → A   │
└──────────────┴──────────────┴──────────────┴────────────┴───────┴───────┴───────┘
 records, from the front:                                  sort entries, from the back:
 copied once, in arrival order,                            {hash u64, offset u32,
 never moved                                                ticket u32}, sorted in place
```

The goroutine that fills a block then sorts its entries in place, by (hash, key, side, ticket). Only the entries move: the drawing shows them sorted, pointing at B, C, A, the order the records will have on disk. The ticket is that of the Append section that copied the record, so a key's records on one side keep the order they were ingested in.

A spill merges the sorted entries of all the run's blocks, and writes the records in that order:

```mermaid
flowchart LR
  B0["Block 0<br/>sorted entries"] --> LT
  B1["Block 1<br/>sorted entries"] --> LT
  Bk["Block k<br/>sorted entries"] --> LT
  LT["Loser tree<br/>(hash, key, side, ticket)"] -- "records, in order" --> WB["Write buffer<br/>1 MiB, aligned,<br/>one for every spill"]
  WB -- "O_DIRECT writes<br/>of the whole buffer" --> F[("runs/#lt;id#gt;/000003.run<br/>records back to back:<br/>no header, no index")]
  LT -. "the offset where<br/>each fence starts" .-> FT["Fence table, in memory<br/>257 offsets, about 2 KiB"]
```

- The loser tree compares the hashes held in the entries, and reads keys only when two hashes are equal.
- A run file is written once, front to back, through the one aligned write buffer every spill shares. Every write but the last is the whole buffer. With `O_DIRECT` the last is padded to a 4 KiB page and the file cut back. Where the filesystem refuses `O_DIRECT`, the file is written through the page cache.
- As records go by, the writer notes the offset at which each fence starts. That table of 257 offsets, the last of them the file's size, stays in memory with the run, and is the file's only index.
- The emptied blocks go to the pool's idle list, still reserved, to take the next records.
- With `VENN_SPILL_CODEC` set to `s2` or `zstd`, the writer puts the records in blocks of up to 32 KiB, each compressed on its own, and a fence starts a block. A record larger than a block is stored as it is, in a block of its own. The fence table then holds block offsets, so a Classify still finds its segments, and a large value is still read with one `pread`. A cursor decodes a block at a time into its read buffer. See [SPILL_COMPRESSION.md](SPILL_COMPRESSION.md) for the format and what it costs.

A Classify's task is a range of fences, which it reads from every file. The fence tables give the range's bytes in each file, at its own offset in each:

```
task 3 is fences 64–95, a segment of every file:

file 0    ├─ fences 0–63 ──┼▓▓ 64–95 ▓▓┼─────────── fences 96–255 ───────────┤
file 1    ├── 0–63 ──┼▓ 64–95 ▓┼───────── 96–255 ────────┤
file 2    ├─── fences 0–63 ────┼▓▓▓ 64–95 ▓▓▓┼─────────────── fences 96–255 ────────────────┤
                               ▲             ▲
                               Fences[64]    Fences[96] of file 2

one worker on task 3, with a cursor per file:

file 0, Fences[64] to Fences[96]  ── pread ──►  read buffer 0  ──┐
file 1, Fences[64] to Fences[96]  ── pread ──►  read buffer 1  ──┼──►  loser tree  ──►  emitter
file 2, Fences[64] to Fences[96]  ── pread ──►  read buffer 2  ──┘
```

- Each worker has its own cursor and read buffer for each file. The files are opened once and shared, because `pread` doesn't move a file's offset.
- A cursor reads its segment front to back, a buffer at a time, ending each read on a 4 KiB page where it can, so that no page is read twice. The kernel's readahead is off (`FADV_RANDOM`), since the buffers ask for exactly what the merge needs. Each byte of a file is read once per Classify.
- Read buffers are as large as the budget allows, up to 256 KiB, in 4 KiB steps. Below 32 KiB the Classify runs fewer workers instead.
- A record larger than its cursor's read buffer is not read whole. The cursor holds its header and key, and its value stays on disk until the worker needs it for a result, when one `pread` reads it straight into the worker's arena.
- A run that never spilled is joined from its sorted blocks instead. A binary search of a block's entries finds the task's fences, and the merge reads the records where they lie.

## How a Classify runs, step by step

### Planning the tasks

A Classify first cuts the run's 256 fences into tasks, each a range of fences in hash order. All of a key's records share its hash, so they lie in one fence and so in one task: a task is a full outer join of its own keys, and needs nothing from any other task.

The plan takes the bytes each fence holds, and cuts the fences in order wherever the running total first reaches the next equal share of the whole. Here 16 fences are cut into 4 tasks, where a real plan cuts 256 fences into 8 tasks per worker:

```
fence         0   1   2   3   4   5   6   7   8   9  10  11  12  13  14  15
MiB           3   4   6   1  12   2   5   4   7   2   3   4   6   3   2   4   total 68
so far        3   7  13  14  26  28  33  37  44  46  49  53  59  62  64  68
                              ▲ ≥ 17      ▲ ≥ 34          ▲ ≥ 51
            └───── task 0 ─────┘└─ task 1 ─┘└─── task 2 ───┘└─── task 3 ───┘
                   26 MiB          11 MiB        16 MiB          15 MiB
```

- A fence is never split, so a task can run over its share, as task 0 does with fence 4's 12 MiB. The cuts follow the running total, not each task's size, so the task after one that ran over is shorter.
- When the hashes spread evenly, every fence holds about the same, and the default 4 workers get 32 tasks of about 8 fences each. A key that holds more than a task's share makes its task larger than the rest, however the fences are cut.

How many tasks and workers there are, and how large their read buffers, comes from the budget:

```mermaid
flowchart TB
  FT["Each file's fence table:<br/>the bytes of each fence"] --> Sum["Bytes per fence:<br/>256 numbers"]
  BL["Blocks still in memory:<br/>record sizes by fence"] --> Sum
  P["VENN_JOIN_PARALLELISM"] --> Want["Workers wanted:<br/>fewer if their batches<br/>and largest Matches would<br/>take over ¾ of the budget"]
  Sum --> Cut["Cut the fences in order<br/>into tasks of about<br/>equal bytes, 8 per<br/>worker wanted"]
  Want --> Cut
  Cut --> W["Workers: as many<br/>as wanted, at most<br/>one per task"]
  W --> RB["Read buffer =<br/>read budget ÷<br/>(workers × files)"]
  RB --> Small{"Under 32 KiB,<br/>with more than<br/>one worker?"}
  Small -- yes --> Fewer["One worker fewer"] --> RB
  Small -- no --> Ok{"At least<br/>4 KiB?"}
  Ok -- yes --> Go(["Each worker gets a<br/>read buffer per file,<br/>at most 256 KiB"])
  Ok -- no --> Fail(["MEMORY_EXHAUSTED"])
```

- The read budget is what the pool has free, less an allowance per worker and an eighth of the budget, but never less than a quarter of the budget or more than half. A worker's allowance is room for its largest `Match`, twice `VENN_MAX_MATCH_BYTES`, and for its output batch, twice `VENN_OUTPUT_BATCH_BYTES`: about 8 MiB at the defaults. The pool counts as free what it could reclaim by dropping idle blocks or spilling runs no Classify has pinned, so other runs' records in memory don't shrink the read budget: they are spilled to make room for the read buffers.
- A run that never spilled has no files, so its workers need no read buffers.
- The plan depends only on the bytes per fence and the workers wanted, so the same run under the same settings always gets the same tasks. Fewer workers may run them, when other runs hold memory, but the tasks stay the same.

### The merge, by example

Every source is sorted, so the loser tree's output is too, in (hash, key, side, ord) order. A file's ord is its place in the run, and every record in a file was ingested before every record in a later one. So a key's left records come first, in ingest order, then its right ones. Here are three files of a run, with made-up hashes of which only the top byte is shown:

```
 file 0                    file 1                    file 2
┌───────────────────┐     ┌───────────────────┐     ┌───────────────────┐
│ 1a inv-42 left  a │     │ 1a inv-42 right b │     │ 1a inv-42 left  c │
│ 3f inv-07 right d │     │ 8c inv-19 left  e │     │ c2 inv-55 right g │
│ c2 inv-55 left  f │     └─────────┬─────────┘     └─────────┬─────────┘
└─────────┬─────────┘               │                         │
          └─────────────────────────┼─────────────────────────┘
                                    ▼
               loser tree, in (hash, key, side, ord) order
```

The worker takes the merged records one at a time, and holds at most one key's:

| Merged record | From | What the worker does | Result |
|---|---|---|---|
| `1a inv-42 left a` | file 0 | A new key, and a left record: starts a group, holds `a` | |
| `1a inv-42 left c` | file 2 | The same key: holds `c` | |
| `1a inv-42 right b` | file 1 | The same key, and a right record, so the group is a `Match`: holds `b` | |
| `3f inv-07 right d` | file 0 | A new key: ends the `inv-42` group | `both`: `inv-42`, left `[a, c]`, right `[b]` |
| | | A right record with no left record before it | `right_only`: `inv-07`, `d` |
| `8c inv-19 left e` | file 1 | A new key, and a left record: starts a group, holds `e` | |
| `c2 inv-55 left f` | file 0 | A new key: ends the `inv-19` group, which had no right record | `left_only`: `inv-19`, `e` |
| | | Starts a group, holds `f` | |
| `c2 inv-55 right g` | file 2 | The same key, and a right record: holds `g` | |
| (end of the task) | | Ends the `inv-55` group | `both`: `inv-55`, left `[f]`, right `[g]` |

### What a worker does with each record

The example takes the common path. Every record goes through these checks, which also cover empty and hot keys:

```mermaid
flowchart TB
  N["The merge's next record"] --> E{"Empty key?"}
  E -- yes --> One["A one-sided result:<br/>left_only or right_only"]
  E -- no --> S{"Same key as<br/>the group held?"}
  S -- no --> Fin["End the group held:<br/>both sides → one both result, a Match<br/>left only → a left_only result per value"]
  Fin --> R{"A right record?"}
  R -- "yes: the key has<br/>no left records" --> One
  R -- no --> Start["Start a group for the key,<br/>and hold the value"]
  S -- yes --> L{"Would the group pass<br/>VENN_MAX_MATCH_BYTES,<br/>or take twice that in memory?"}
  L -- no --> Hold["Hold the value"]
  L -- yes --> Scan["Scan to the end of the key without holding it,<br/>counting each side, then rewind the cursors"]
  Scan --> Any{"Any right<br/>records?"}
  Any -- "yes, and the Match is<br/>over the limit" --> Hot(["HOT_KEY: the Classify fails"])
  Any -- "yes, within the limit:<br/>many tiny values" --> Hold
  Any -- no --> Stream["Emit the values held as left_only,<br/>then stream the rest of the key,<br/>a left_only result per record"]
```

### How the workers run at once

```mermaid
flowchart LR
  Plan["Plan<br/>256 fences → tasks<br/>of about equal bytes,<br/>8 per worker"] --> Sched["Schedule<br/>hands out tasks<br/>in plan order"]
  Files[("Run files<br/>opened once, shared")]
  subgraph Workers["Worker goroutines, running at once, at most VENN_JOIN_PARALLELISM"]
    direction TB
    W1["Worker 1<br/>a cursor per file → loser tree → emitter"]
    W2["Worker 2<br/>the same, on its own task"]
    WN["Worker N"]
  end
  Sched -- "next task" --> Workers
  Files -- "pread: the task's<br/>segment of every file" --> Workers
  Workers -- "a batch" --> Ch{{"Unbuffered<br/>channel"}}
  Ch --> Sender["Sender<br/>the Classify's goroutine,<br/>one SendMsg at a time"]
  Sender -- "ClassifyResponse" --> App(["Your application"])
  Sender -. "sent: the worker reuses<br/>the batch's memory" .-> Workers
```

- The plan has eight tasks per worker, so a worker held up by a slow task leaves the rest to the others. A worker takes the next task in plan order as soon as it finishes one.
- Each worker merges with its own cursors, loser tree and emitter. What the workers share, the open files and the pinned run, they only read.
- A worker sends a batch when it fills, and at the end of every task. So a task's batches depend only on the data and the plan, not on which worker took it, though batches of different tasks interleave on the stream.
- A worker hands a batch to the sender over an unbuffered channel, and waits for the send before it reuses the batch's memory. So each worker has at most one batch in flight, and a client that reads slowly stops the workers instead of letting batches pile up.
- When a task fails, with `HOT_KEY` say, no further task starts and the tasks after it in the plan are cancelled, while those before it run on. The Classify returns the error of the first failed task in plan order, so the error doesn't depend on which worker got there first.

### A Classify over time

Each worker is its own goroutine, and the workers merge at the same time. A worker's merge reads its own cursors and builds results in its own arena. It touches nothing another worker writes, apart from an occasional reservation from the pool. Workers wait on each other in only two places: taking the next task, a moment under the schedule's mutex, and handing a batch to the sender, which sends one at a time.

Here are two workers, whose plan has 16 tasks. Time runs left to right, in made-up units, and red is a worker waiting:

```mermaid
gantt
  dateFormat X
  axisFormat %S
  section Worker 1
  merge task 0              : a1, 0, 12s
  wait for its send         : crit, a2, after a1, 2s
  merge task 0, on          : a3, after a2, 8s
  wait for its send         : crit, a4, after a3, 2s
  merge task 3              : a5, after a4, 8s
  section Worker 2
  merge task 1              : b1, 0, 13s
  wait for the sender       : crit, b2, after b1, 3s
  merge task 2              : b3, after b2, 16s
  section Sender
  send worker 1's batch     : active, c1, after a1, 2s
  send worker 2's batch     : active, c2, after c1, 2s
  send worker 1's batch     : active, c3, after a3, 2s
```

- The workers merge at the same time for most of the Classify. Worker 2 ends task 1 while the sender is still sending worker 1's batch, so it waits for that send to finish, then for its own.
- After its send, worker 1 goes on with task 0. Worker 2's send ended task 1, so it takes the next task in the plan, task 2, and worker 1 takes task 3 once task 0 is done.
- A client that reads slowly makes every send longer. The red bars grow until the workers spend most of their time waiting, which is the backpressure that keeps a Classify within its memory.
- Once every worker has ended, the Classify checks each side's count against its Seal total and ends the stream.

## Memory and spilling

The sidecar has one memory pool with one budget (`VENN_MEMORY_LIMIT_BYTES`), shared by every run. Everything that takes real memory reserves from the pool before it allocates, and releases afterwards:

| What reserves | Released | Can the pool reclaim it? |
|---|---|---|
| The spill write buffer: 1 MiB, or a 32nd of a small budget | When the sidecar stops | No |
| An Ingest message, once decoded | As soon as its records are copied into blocks | No, but it lasts one message |
| A run's blocks (its records in memory) | When the run is spilled, or on DeleteRun | **Yes**, by spilling the run, unless a running Classify is reading it |
| Idle blocks, emptied by a spill | When a block is taken for new records, of any run | **Yes**, by dropping them |
| A run file's fence table, about 2 KiB | On DeleteRun, or when Seal merges the file | No |
| A Classify's read buffers, one per file per worker | When the Classify ends | No |
| A join worker's arena, output batch structs and the key it holds | When the batch is sent, or the Classify ends | No |

When a reservation doesn't fit, the goroutine that asked for it frees memory itself. There is no background spiller:

```mermaid
flowchart TB
  R["Reserve n bytes"] --> F{"Fits in<br/>the budget?"}
  F -- yes --> OK(["Reserved"])
  F -- no --> D["Drop idle blocks"] --> F1{"Fits now?"}
  F1 -- yes --> OK
  F1 -- no --> S["Spill the largest unpinned runs,<br/>each as one sorted file, until usage<br/>is at most 80% of the budget"]
  S --> F2{"Fits now?"}
  F2 -- yes --> OK
  F2 -- no --> E(["MEMORY_EXHAUSTED"])
```

**During Ingest,** blocks fill the pool. Once it is full, the next block forces the largest run to spill, all of it, as one file, so a run of 80 times the budget makes about 90 files. The emptied blocks stay reserved as idle buffers and take the next records, so the garbage collector doesn't churn through a budget of blocks per spill.

**At Seal,** a run that spilled writes its last file. A run that didn't keeps its blocks in memory, and stays spillable: if another run needs the room, the sealed run is spilled like any other.

**At Classify time,** the workers reserve their memory before the run is pinned, so if a run still in memory doesn't fit next to it, the reservation spills it and the Classify reads the file instead. Once pinned, a run's blocks can't be spilled from under the Classify. Then the Classify holds one key at a time per worker, plus read buffers: 63 MiB of them for the 92 files of a 10 GiB run under a 128 MiB budget (see [Performance](performance.md)).

**The pool runs out** only when what it can't reclaim leaves no room: in-flight messages, read buffers, arenas, fence tables and pinned runs. In practice that means several Classify calls at once under a small budget, a `Match` within the limit whose many tiny values take more than twice the limit to hold, or an Ingest message larger than the budget. The request then fails with `MEMORY_EXHAUSTED` instead of the container being OOM-killed.

### Sizing: the budget a join runs at full speed in

The join's read memory is files × workers × read buffer, and the number of files grows with data over budget. A join runs at full speed while:

```
budget ≥ sqrt(0.3 MiB × workers × data)
```

That is about 110 MiB for 10 GiB with 4 workers. Below it, read buffers shrink first, then the join gives up workers, then Seal merges files ([Compacting run files at Seal](#compacting-run-files-at-seal)). It slows down instead of failing. Measured here, 10 GiB at 128 MiB joined 92 files with 4 workers and read buffers of 176 KiB, at full speed. Measured on the evaluation's prototype, which this code follows: 10 GiB at 32 MiB (403 files, one worker, 67.5 s join) and 4 GiB at 16 MiB (326 files, one worker, 53.4 s join).

- **Raise three things together:** the container's memory limit, the budget (by default 70% of that limit) and `GOMEMLIMIT` (about 90% of it). Raising the budget without `GOMEMLIMIT` gets the container OOM-killed. Raising the container limit alone does nothing unless the budget follows it, which it does by default.
- **Several runs share the pool.** Eight runs in a 128 MiB pool leave each about 16 MiB, which is the regime where the join slows.
- **Files are few and large,** so network volumes see sequential writes of the 1 MiB buffer and one file per spill, about 92 for 10 GiB at a 128 MiB budget. See [SPILL_STORAGE_RESEARCH.md](SPILL_STORAGE_RESEARCH.md) for the storage classes they suit.
- **Below about 128 KiB** the fence tables of many small spills, and the read buffers of a Classify, leave too little of the budget, and runs fail with `MEMORY_EXHAUSTED`.

## Compacting run files at Seal

A Classify of a `sort_merge` run that spilled reads every one of its files at once. When there are too many for that, SealRun first merges neighbouring files into larger ones, so that there are fewer: the intermediate pass of an external sort ([v1 §8.3](PROPOSAL.md#83-run-files)). The code is `join.Compact`, in `internal/join/compact.go`.

It runs only in `sort_merge`, only at SealRun, and only for a run that spilled (`sortmerge.Store.seal`): after the last spill, before any Classify. A run that never spilled has no files, and a Classify never compacts. A `hash` run that falls back, at a spill during Ingest or at Seal, becomes a `sort_merge` run, and is compacted like any other, with `sort_merge`'s default settings. Only a run sealed as `hash` keeps its files as they are.

```mermaid
flowchart LR
  Ingest["Ingest<br/>each spill writes<br/>one sorted file"] --> Spilled
  subgraph SealRun["SealRun"]
    direction TB
    Spilled{"Did the run<br/>spill?"} -- yes --> Last["The last spill:<br/>what the run still holds"]
    Last --> Algo{"A sort_merge run,<br/>named or fallen back to?"}
    Algo -- yes --> Compact["Compact:<br/>merge neighbouring files<br/>until few enough are left"]
  end
  Spilled -- "no: it stays in memory,<br/>with no files to merge" --> Classify
  Algo -- "no: a run sealed as hash<br/>keeps its files" --> Classify
  Compact --> Classify["Classify, as often as you like:<br/>reads every file at once,<br/>and merges nothing"]
```

### Why the number of files matters

A Classify reads every file at once, through one read buffer per file per worker ([Planning the tasks](#planning-the-tasks)). Its read memory is:

```
files × workers × read buffer  ≤  the read budget

the read budget: what the pool has free, less an allowance per worker and an eighth of the budget,
                 but never less than a quarter of the budget, or more than half
```

The number of files grows with how far the data outgrows the budget, about one file per budget of data: about 90 files at 80 times the budget ([Memory and spilling](#memory-and-spilling)). As files pile up, a Classify gives up speed in a fixed order, and Compact is the step that keeps it from reaching the last one:

```mermaid
flowchart TB
  A["Few files:<br/>every worker wanted,<br/>read buffers of up to 256 KiB"] -- "more files" --> B["Read buffers shrink,<br/>down to 32 KiB"]
  B -- "more files" --> C["Workers are given up,<br/>down to one"]
  C -- "more files than one worker<br/>can read with 16 KiB buffers" --> D["Seal merges files: Compact,<br/>until one worker can"]
  D -- "the pool has no memory<br/>for a merge: it is skipped" --> E["The one worker's buffers<br/>shrink below 16 KiB,<br/>down to 4 KiB, or a block"]
  E -- "not even that" --> F(["MEMORY_EXHAUSTED"])
```

The first three steps are the Classify's own, planned each time it runs. Compact is the only one done once, at Seal, and paid for in IO: it reads and writes again every byte it merges.

Most runs never get that far. Under a budget of 128 MiB at the default settings, with nothing else in the pool, one worker reads 4096 files with 16 KiB buffers, so Compact merges nothing below that many.

### How far it merges

Each pass of the loop works out how many files one worker could read at once, `most`, from the read budget of one worker, as a Classify would, with read buffers of 16 KiB, or of a block if that is larger (`mergeReadBuf`, `mergeBuffer`). A block is that of a [compressed spill](SPILL_COMPRESSION.md): it can't be read in less. `most` is at least 2.

- **By default** Compact stops once at most `most` files are left: a Classify could then read them all with one worker and buffers of 16 KiB, or a block.
- **With [`max_join_files`](operations.md#sort_merges-max_join_files) set,** it stops at that many files, if that is fewer. The Classify then gets more workers, or larger buffers. A setting above `most` changes nothing: Compact always merges at least as far as the default.

### Which files it merges

Each pass merges one window of *adjacent* files, the window whose files hold the fewest bytes, the first of them on a tie. The window, `fan` files, is only as wide as it needs to be to bring the count to the target, `files − target + 1`, and no wider than one merge can read at once, `most`. A merge reads each file of its window through a buffer of up to the read budget over `fan`.

The files must be adjacent because a run's files are in ingest order, and the join relies on it: a file's ord is its place in the run, and it breaks the tie between records of the same key and side ([The merge, by example](#the-merge-by-example)). The merged file takes the place of the files it holds, so the files stay in ingest order. The loop then starts again with the new list of files, and the read budget as it is then.

### One pass of the loop

Each pass works everything out again from the files and the pool as they are, so a pass needs nothing from the one before it:

```mermaid
flowchart TB
  Start(["The run's files, in ingest order"]) --> Most["read budget: one worker's, from what the pool has free now<br/>most = read budget ÷ max(16 KiB, a block), at least 2"]
  Most --> Target["target = most,<br/>or max_join_files if it is set and lower"]
  Target --> Done{"files ≤ target?"}
  Done -- yes --> End(["SealRun goes on:<br/>a Classify reads these files"])
  Done -- no --> Fan["fan = min(files − target + 1, most)"]
  Fan --> Win["The window: the fan adjacent files<br/>with the fewest bytes, the first on a tie"]
  Win --> Mem{"Can the pool give the merge<br/>a read buffer per file<br/>and its write buffer?"}
  Mem -- "no: ErrExhausted" --> Skip(["The merge is skipped. SealRun succeeds,<br/>and a Classify reads more files"])
  Mem -- yes --> Merge["Merge the window into one new file"]
  Merge --> Written{"Written?"}
  Written -- "no: out of disk, say" --> Fail(["SealRun fails. The merges<br/>made so far stay"])
  Written -- yes --> Replace["The new file takes the window's place,<br/>then the window's files are removed"]
  Replace --> Most
```

### When memory or disk runs short

- **A merge the pool can't reserve memory for is skipped,** and so are any after it. Seal still succeeds, the "run sealed" record says `venn.merges_skipped`, and the Classify reads more files than it would have, with smaller buffers or fewer workers. Compacting only makes the join faster, so it never fails Seal for want of memory.
- **A Seal that fails partway,** out of disk say, leaves the files merged as far as it got. Each merge replaces its files only once the merged file is written, so every file is either the old one or a whole merged one. The run stays `OPEN` with every record, and a SealRun retried once there is room goes on from there. A merge needs disk for the merged file beside the files it replaces, so `max_join_files` of 1 needs room for a second copy of the run ([`max_join_files`](operations.md#sort_merges-max_join_files)).

### A worked example

Here is a run of ten files, under a budget of 256 KiB, with `VENN_OUTPUT_BATCH_BYTES` of 16 KiB and `VENN_MAX_MATCH_BYTES` of 64 KiB, which a budget that small needs. The default batch of 1 MiB wouldn't fit it. It shared the pool with other runs, so its spills vary in size, and the last, small, file is the one Seal wrote. The files are uncompressed, the default.

The read budget of one worker is 64 KiB, its floor of a quarter of the budget. A worker's allowance is 168 KiB at these settings: twice 64 KiB for its largest `Match`, and 40 KiB for its batch, twice 16 KiB and an 8 KiB arena chunk. With that and an eighth of the budget, 32 KiB, taken, at most 56 KiB of the 256 KiB is left, less than the floor. So `most` is 64 KiB ÷ 16 KiB = 4. Sizes are in KiB, and the line under a row is the window merged into the file below it.

**`max_join_files` of 0, the default:** the target is `most`, 4.

```
          0     1     2     3     4     5     6     7     8     9
Seal    [ 60] [ 58] [ 12] [  9] [ 14] [ 11] [ 55] [ 61] [ 20] [  6]
                    └────── 46 KiB ───────┘
pass 1  [ 60] [ 58] [ 46] [ 55] [ 61] [ 20] [  6]
                          └────── 142 KiB ──────┘
pass 2  [ 60] [ 58] [ 46] [142]
```

| Pass | Files | `fan` | Each window's KiB, from file 0 | Merged |
|---|---|---|---|---|
| 1 | 10 | min(10 − 4 + 1, 4) = 4 | 139, 93, **46**, 89, 141, 147, 142 | files 2 to 5, into 46 KiB |
| 2 | 7 | min(7 − 4 + 1, 4) = 4 | 219, 220, 182, **142** | files 3 to 6, into 142 KiB |
| | 4 | | 4 ≤ 4: done | |

Pass 2 merges two of the run's largest files, 55 and 61 KiB, because the window must be adjacent: the small files left, 20 and 6 KiB, sit beside them at the end. Two merges wrote 188 KiB. A Classify reads the 4 files with one worker and 16 KiB buffers, where the 10 files would have had 4 KiB ones.

**`max_join_files` of 2:** the target is min(4, 2) = 2. The first two passes are the same, since `most` caps their `fan` at 4, and a third merges three of the four files left.

```
          0     1     2     3     4     5     6     7     8     9
Seal    [ 60] [ 58] [ 12] [  9] [ 14] [ 11] [ 55] [ 61] [ 20] [  6]
                    └────── 46 KiB ───────┘
pass 1  [ 60] [ 58] [ 46] [ 55] [ 61] [ 20] [  6]
                          └────── 142 KiB ──────┘
pass 2  [ 60] [ 58] [ 46] [142]
        └─── 164 KiB ───┘
pass 3  [164] [142]
```

| Pass | Files | `fan` | Each window's KiB, from file 0 | Merged |
|---|---|---|---|---|
| 1 | 10 | min(10 − 2 + 1, 4) = 4 | 139, 93, **46**, 89, 141, 147, 142 | files 2 to 5, into 46 KiB |
| 2 | 7 | min(7 − 2 + 1, 4) = 4 | 219, 220, 182, **142** | files 3 to 6, into 142 KiB |
| 3 | 4 | min(4 − 2 + 1, 4) = 3 | **164**, 246 | files 0 to 2, into 164 KiB |
| | 2 | | 2 ≤ 2: done | |

Three merges wrote 352 KiB, and a Classify reads the 2 files with one worker and 32 KiB buffers. It still runs one worker: under this budget a worker's largest `Match` leaves room for no more.

`TestCompact_the_worked_example_in_design_md`, in `internal/join`, runs this example and fails if `Compact` would choose differently: every number above is checked there.

### How to see it

- **The "run sealed" log record:** `venn.merges`, the files the merges wrote; `venn.merge_bytes`, their bytes; and `venn.merges_skipped`, true when a merge was left undone for want of memory.
- **`venn.sort_merge.seal.merges`,** a counter of each merge Seal considers, by `venn.outcome`: `merged` or `skipped` ([Metrics](operations.md#metrics)).
- **The SealReport's diagnostics:** `sort_merge.seal_merges` and `sort_merge.seal_merges_skipped` ([`sort_merge`'s diagnostics](operations.md#sort_merges-diagnostics)).
- **`venn.disk.io` with `venn.phase` of `seal`:** compaction reads and writes again every byte it merges, so a Seal that compacted shows the merged bytes read and written once more ([Disk and IO](operations.md#disk-and-io)).

## Sorted runs and the conditions for adoption

The evaluation made adoption depend on six conditions. Each is built and tested here:

| Condition | How it is met | Tests |
|---|---|---|
| 1. Direct I/O for run writes | Run files are opened with `O_DIRECT` and written in whole aligned buffers; the last write is padded and the file cut back. A filesystem that refuses direct I/O falls back to the page cache | `internal/spill`: `TestWriter_writes_directly_where_it_can`, `TestRunFile_property_round_trips_by_fence` |
| 2. Large values read at emit time | A cursor holds only the header and key of a record larger than its read buffer; the value is read with one `pread` into the arena when its result is emitted, and copied through the cursor when Seal merges files | `internal/join`: `TestRun_large_values_are_read_when_emitted`; `internal/spill`: `TestCursor_*`, `TestCopy_copies_large_values_through_the_cursor`; e2e `TestLargeValues` |
| 3. A chunked arena | A worker's arena is a list of chunks that never move, so a `Match` needs its size once. A group that would outgrow the limit, or twice it in memory, is scanned without being held: `HOT_KEY` if it is a `Match` over the limit, streamed if it is one-sided | `internal/join`: `TestRun_a_Match_needs_its_size_once`, `TestRun_streams_a_one_sided_key_at_any_size`; e2e `TestOneSidedHotKey`, `TestHotKey` |
| 4. A pool-owned free list | Blocks a spill empties go to the pool's idle list, still reserved, and are dropped as soon as any reservation needs the room, so several runs share them exactly | `internal/mem`: `TestPool_idle_buffers_*`, `TestPool_spilling_doesnt_count_idle_buffers`; `internal/buffer`: `TestBuffer_reuses_idle_blocks` |
| 5. Close cancels a Classify | DeleteRun cancels the Classify's context and doesn't wait for it; the Classify frees the run's memory when it ends, and sends nothing more once cancelled | `internal/run`: `TestRun_Delete_during_a_Classify_of_files`, `TestDelete_aborts_a_Classify`, `TestRun_Delete_during_Seal` |
| 6. A wider conformance suite | The oracle compares value order (`oracle.DiffOrdered`); property tests cover tiny budgets from 128 KiB, hot keys, large values, cancellation, the regions filter, spilling at any point, and the live heap during a Classify. The tiny-budget property test runs for every algorithm, with each setting at its edges, and every algorithm is compared with `sort_merge` on the same input: its results, Seal totals, `HOT_KEY` errors, data shape, estimates and results' totals. The e2e suite runs once per algorithm | `internal/join`, `internal/run` property tests; `internal/run`: `TestAlgorithms_*`; e2e `TestValueOrder`, `make e2e` |

## Deviations from the proposal

These are listed in [PLAN.md §2](PLAN.md#2-deviations-from-the-proposal). In short: the API uses TCP with TLS instead of a Unix socket, metrics go to OpenTelemetry instead of Prometheus, the test oracle is in Go instead of DuckDB, and spill compression is a prototype, off by default.
