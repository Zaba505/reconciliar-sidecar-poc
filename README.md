# venn-sidecar POC

This is a proof of concept of the Venn sidecar described in [PROPOSAL.md](docs/PROPOSAL.md). It classifies every key of two datasets as left only, right only or both: the step a reconciliation service builds on before it compares values and writes its own reports. It is written in Go on [humus](https://github.com/z5labs/humus), and [PLAN.md](docs/PLAN.md) is the plan it was built from.

The sidecar accepts two sides of records over the `venn.v1` gRPC API (defined in [`proto/venn/v1/venn.proto`](proto/venn/v1/venn.proto)) and runs a full outer join on them. Its `Classify` RPC returns each key as `left_only`, `right_only` or `both`, and checks the results against control totals. A key is limited only by its `Match`: a `Match` larger than `VENN_MAX_MATCH_BYTES` fails with `HOT_KEY`, and a key on one side streams at any size.

It has two join algorithms, and the client names one, with its settings, in every `CreateRun` ([proposal v2](docs/proposal/v2/README.md)). Both hold to one fixed memory budget, and both return the same results:

- **`sort_merge`**, sorted runs and a streaming merge. When the data is larger than the budget it spills sorted runs to disk, and the join merges them as they stream by. Its setting, `max_join_files`, is how far Seal merges a run's files ([Compacting run files at Seal](docs/design.md#compacting-run-files-at-seal)).
- **`hash`**, a table of the smaller side that the larger side streams past, so that neither side is sorted. It spills each side unsorted, and at Seal measures what a Classify will hold. When that won't fit its share of the budget, its setting `memory_percent`, the run falls back to `sort_merge` before any result is sent, and SealRun says so.

Every run's SealRun and Classify return a report of its data shape, the memory each algorithm would need for it, and where its time, IO and memory went, in the same terms whatever its algorithm, and the sidecar exports the same figures as OpenTelemetry metrics, so that a client can compare algorithms and settings on its own data.

The POC set out to answer two questions, and v2 a third:

1. **Does the design hold?** Yes. It passes the full end-to-end suite of PLAN.md §8.4, run against the container image once per algorithm. Its output is identical under tiny and huge memory budgets, at every parallelism tested, and identical between the algorithms and their settings.
2. **Can Go keep to a memory budget?** Yes, but only with `GOMEMLIMIT` set. See [Performance](docs/performance.md).
3. **Does a second algorithm pay off?** Not on the data measured so far. `hash` runs as `hash` only when what it holds, the smaller side and the larger side's values of shared keys, fits its share of the budget, and on such runs it was slower than `sort_merge`. On every run larger than the budget it fell back to `sort_merge` at Ingest and took about as long. See [`sort_merge` against `hash`](docs/performance.md#sort_merge-against-hash).

The storage and join layer follows the sorted-runs architecture recommended by [BUCKET_ARCHITECTURE_EVALUATION.md](docs/BUCKET_ARCHITECTURE_EVALUATION.md), with its six conditions for adoption built in (see [Sorted runs](docs/design.md#sorted-runs-and-the-conditions-for-adoption)). The hash-bucket design it replaced is described in that report.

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

What each component does, and how a run and a Classify go, is in [the design](docs/design.md).

## The sidecar as a Petri net

One run goes from CreateRun to DeleteRun: it ingests two batches and seals, its Classify's arenas empty the memory pool so the pool spills the run, and the Classify's workers wait on one sender and the client's flow control before the run is deleted. To fire the net yourself, download [docs/petri-net.html](docs/petri-net.html) and open it in a browser. There you can also find why a reservation that doesn't fit fails instead of waiting: a Classify that waits for memory its own pinned run holds is stuck.

![The sidecar as a Petri net: one run ingests two batches and seals, its Classify's arenas empty the pool, which spills the run, the Classify sends through one sender under the client's flow control, and the run is deleted](docs/petri-net.svg)

## Quick start

You need Go and Podman or Docker.

```sh
cd poc
make run
```

This builds the `venn-sidecar:dev` image and runs it with a 1 GiB memory limit. The API listens on `127.0.0.1:7443` with TLS, and the health probe on `127.0.0.1:8081`. To call the API, configure the sidecar, and set `GOMEMLIMIT`, which it needs under load, see [Operations](docs/operations.md).

To see its metrics in Grafana, and have `venn-advisor` recommend a configuration from them, run `make stack-up`, `make stack-drive` and `make advise`: see [The local stack](docs/operations.md#the-local-stack).

## Docs

| Doc | What it holds |
|---|---|
| [design.md](docs/design.md) | How the sidecar works: the lifecycle of a run, how records are laid out, how a Classify runs, memory and spilling, sizing the budget, and the deviations from the proposal |
| [operations.md](docs/operations.md) | Running the container, calling the API by hand, configuration, `GOMEMLIMIT` and metrics |
| [development.md](docs/development.md) | Requirements, tests and make targets, the repository layout, and how to reproduce the measurements |
| [performance.md](docs/performance.md) | Throughput and memory as measured, with and without `GOMEMLIMIT` |
| [POC-RESULTS.md](docs/POC-RESULTS.md) | The full measurement report |
| [PROPOSAL.md](docs/PROPOSAL.md) | The design proposal the POC implements |
| [proposal/v2/](docs/proposal/v2/README.md) | The proposal for v2, which the POC builds: several join algorithms, named by the client on each run with their own settings, and the measurements of the data and IO that choose between them and tune them. Its README walks through it and links to a document for each part |
| [PLAN.md](docs/PLAN.md) | The plan the POC was built from |
| [BUCKET_ARCHITECTURE_EVALUATION.md](docs/BUCKET_ARCHITECTURE_EVALUATION.md) | The evaluation that chose sorted runs over hash buckets |
| [SPILL_COMPRESSION.md](docs/SPILL_COMPRESSION.md) | The prototype of compressed run files (`VENN_SPILL_CODEC`): its format, what it costs and what it measured |
| [SPILL_STORAGE_RESEARCH.md](docs/SPILL_STORAGE_RESEARCH.md) | How run files fare on the Kubernetes volumes a sidecar pod is likely to get |

## Known limitations

- **Spill compression is a prototype, off by default.** `VENN_SPILL_CODEC=s2` makes files about two thirds the size of their records, and Classify calls on a 125 MiB/s volume about 1.5 times faster, but it compresses on the spill's goroutine, while the run's streams wait. See [SPILL_COMPRESSION.md](docs/SPILL_COMPRESSION.md).
- **The join slows when data far outgrows the budget.** Read buffers shrink, then workers are given up, then Seal merges files. Read-ahead on the cursor that runs dry first is the known remedy, and isn't built.
- **A spill stalls every stream of its run.** A spill is one write of about the budget: about 0.2 s on NVMe, about 1 s at 125 MiB/s. An overlapped or half-budget spill would hide it, and isn't built.
- **Classify calls on different runs share one pool.** Each sizes its read buffers from what the pool has free, so calls at once read with smaller buffers, and can still fail with `MEMORY_EXHAUSTED` under a small budget. That is retryable, and the run stays `SEALED`.
- **A `Match` of many tiny values** within `VENN_MAX_MATCH_BYTES` can take more memory than its encoded size: 24 bytes per value besides the value. One that doesn't fit the pool fails with `MEMORY_EXHAUSTED`.
- **A Classify blocked by a client that stopped reading** is cancelled by `DeleteRun` at once, and DeleteRun doesn't wait for it, but the Classify's goroutine ends only once the client reads again or disconnects.
- **`hash` holds the values of every key on both sides until it emits them,** so it needs about the run's matched data, not its smaller side. Runs whose sides share most keys fit only if the run is about the size of its share, and it falls back on anything larger. The run reports' estimates show this before a run is tried.
- **Not measured yet:** several runs sharing a pool, a real network volume, skewed keys at benchmark scale, data far enough over the budget for Seal to merge files or the join to give up workers, and data with one small side and few shared keys, the case `hash` is meant for.
