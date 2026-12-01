# venn-sidecar POC

This is a proof of concept of the Venn sidecar described in [PROPOSAL.md](docs/PROPOSAL.md). It classifies every key of two datasets as left only, right only or both: the step a reconciliation service builds on before it compares values and writes its own reports. It is written in Go on [humus](https://github.com/z5labs/humus), and [PLAN.md](docs/PLAN.md) is the plan it was built from.

The sidecar accepts two sides of records over the `venn.v1` gRPC API (defined in [`proto/venn/v1/venn.proto`](proto/venn/v1/venn.proto)) and runs a full outer join on them. Its `Classify` RPC returns each key as `left_only`, `right_only` or `both`, and checks the results against control totals. It holds to a fixed memory budget: when the data is larger than the budget it spills sorted runs to disk, and the join merges them as they stream by. A key is limited only by its `Match`: a `Match` larger than `VENN_MAX_MATCH_BYTES` fails with `HOT_KEY`, and a key on one side streams at any size.

The POC set out to answer two questions:

1. **Does the design hold?** Yes. It passes the full end-to-end suite of PLAN.md §8.4, run against the container image. Its output is identical under tiny and huge memory budgets, at every parallelism tested.
2. **Can Go keep to a memory budget?** Yes, but only with `GOMEMLIMIT` set. See [Performance](docs/performance.md).

The storage and join layer follows the sorted-runs architecture recommended by [BUCKET_ARCHITECTURE_EVALUATION.md](docs/BUCKET_ARCHITECTURE_EVALUATION.md), with its six conditions for adoption built in (see [Sorted runs](docs/design.md#sorted-runs-and-the-conditions-for-adoption)). The hash-bucket design it replaced is described in that report.

## Components

```mermaid
flowchart TB
  App(["Your application"])

  subgraph Sidecar["venn-sidecar container"]
    API["gRPC API<br/>TLS :7443"]
    Runs["Run manager"]
    Blocks["Blocks<br/>records + sort entries"]
    Join["Join engine<br/>merge + emit"]
    Pool["Memory pool<br/>one budget"]
    Disk[("Sorted run files")]
  end

  App -- "CreateRun · Ingest<br/>SealRun · Classify · DeleteRun" --> API
  API --> Runs
  Runs -- "Ingest" --> Blocks
  Runs -- "Classify" --> Join
  Blocks -- "reserve" --> Pool
  Join -- "reserve" --> Pool
  Pool -. "spill when full:<br/>all of a run's blocks, one file" .-> Disk
  Join -- "merge" --> Blocks
  Join -- "merge" --> Disk
  Join == "results" ==> App
```

What each component does, and how a run and a Classify go, is in [the design](docs/design.md).

## Quick start

You need Go and Podman or Docker.

```sh
cd poc
make run
```

This builds the `venn-sidecar:dev` image and runs it with a 1 GiB memory limit. The API listens on `127.0.0.1:7443` with TLS, and the health probe on `127.0.0.1:8081`. To call the API, configure the sidecar, and set `GOMEMLIMIT`, which it needs under load, see [Operations](docs/operations.md).

## Docs

| Doc | What it holds |
|---|---|
| [design.md](docs/design.md) | How the sidecar works: the lifecycle of a run, how records are laid out, how a Classify runs, memory and spilling, sizing the budget, and the deviations from the proposal |
| [operations.md](docs/operations.md) | Running the container, calling the API by hand, configuration, `GOMEMLIMIT` and metrics |
| [development.md](docs/development.md) | Requirements, tests and make targets, the repository layout, and how to reproduce the measurements |
| [performance.md](docs/performance.md) | Throughput and memory as measured, with and without `GOMEMLIMIT` |
| [POC-RESULTS.md](docs/POC-RESULTS.md) | The full measurement report |
| [PROPOSAL.md](docs/PROPOSAL.md) | The design proposal the POC implements |
| [proposal/v2/](docs/proposal/v2/README.md) | Draft of the next proposal: several join algorithms, named by the client on each run with their own settings, and the measurements of the data and IO that choose between them and tune them. Its README walks through it and links to a document for each part |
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
- **Not measured yet:** several runs sharing a pool, a real network volume, skewed keys at benchmark scale, and data far enough over the budget for Seal to merge files or the join to give up workers.
