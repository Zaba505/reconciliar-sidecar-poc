# Development

## Requirements

- Go 1.27
- Podman or Docker. Rootless podman needs the `memory` cgroup controller delegated, otherwise the memory tests mean nothing. `make e2e` checks this before it runs.
- Only to regenerate the gRPC code: `protoc`, `protoc-gen-go` and `protoc-gen-go-grpc`
- Only to regenerate the test generator's reference code (`make reference`): `protoc`, able to find `google/protobuf/timestamp.proto`. A `protoc` built from source needs `PROTOBUF_INCLUDE` set to its `src` directory. The target installs its own pinned `avroc` and `avroc-gen-go` v0.3.0 and `protoc-gen-go` v1.36.6 into `poc/.local/tools`.

All commands below run from `poc/`.

## Tests

| Command | Runs |
|---|---|
| `make test` | Unit, property-based (against the oracle) and in-process gRPC tests, with `-race` |
| `make e2e` | Builds the image, then runs every container test in PLAN.md §8.4; `TestRealisticSpill`, which classifies realistic records of varying size under a 4 MiB budget; and the sorted-runs tests of hot keys, large values and value order. It runs them once per join algorithm, `sort_merge` then `hash`: about 4 minutes each on the machine in [Performance](performance.md). CI doesn't run it. |
| `make e2e-short` | The same, skipping the multi-GiB tests |
| `make proto` | Regenerates `gen/` from `../proto` |
| `make reference` | Re-emits the test generator's reference `.proto` and `.avdl` schemas and regenerates the Go code the byte-exact tests in `e2e/gen/reference` compare values against |
| `make stack-up`, `make stack-down` | Start and take down the [local observability stack](operations.md#the-local-stack): two sidecars, Mimir, Loki, Tempo and Grafana |
| `make stack-drive` | Drives reconciliations through the stack's sidecars (`DRIVE_FLAGS`, such as `-runs 40`) |
| `make advise` | Runs [`venn-advisor`](operations.md#the-advisor) against the stack (`ADVISE_FLAGS`, such as `-window 1h`) |

The e2e tests drive the image through the engine's CLI. Set `VENN_E2E_ENGINE` to choose `podman` or `docker`, and `VENN_E2E_IMAGE` to choose the image (the Makefile sets both). Set `VENN_E2E_DATA_ROOT` to choose where the containers' data directories go (`/var/tmp` by default; not a tmpfs). Every run the tests create names the join algorithm `VENN_E2E_ALGORITHM` names, a member of `JoinAlgorithm`'s `oneof` such as `sort_merge` (the default), with its default settings, and the tests check that CreateRun and SealRun report it. `make e2e` and `make e2e-short` run the suite once for each algorithm in `E2E_ALGORITHMS`, `sort_merge hash` by default; `make e2e E2E_ALGORITHMS=hash` runs one. Every container runs with swap disabled (`--memory-swap` equal to `--memory`), so an OOM kill can't be hidden by swapping.

The test data comes from `e2e/gen`, which marshals realistic records as protobuf, Avro or JSON. To see how large and how compressible its profiles are, or to check them against a file of your own values, run `go run ./e2e/gen/cmd/datastats` (`-h` lists the options).

`internal/petri` checks the net of [the Petri net page](petri-net.html), and plays a scenario on it that the README shows as `docs/petri-net.svg`: the test fails if a step of the scenario can't fire, or if the committed SVG isn't what the generator writes. After changing the net or the scenario, run `go test ./internal/petri -update` to rewrite the SVG.

`venn-advisor`'s golden tests replay Mimir's and Loki's responses recorded from the local stack, in `cmd/venn-advisor/testdata`. Its `README.md` says how each case was made, and how to record a new one: run the advisor with `-record <dir>` against the stack, and then `go test ./cmd/venn-advisor -update` to write its goldens.

## Repository layout

```
docs/              documentation
  PROPOSAL.md        design proposal (§ references point here)
  proposal/v2/       v2: join algorithms, their settings, measurements
  PLAN.md            implementation plan for this POC
  POC-RESULTS.md     full measurement report
proto/             venn.v1 API (shared with the proposal)
poc/               Go module "poc"
  cmd/venn-sidecar/    main
  cmd/venn-advisor/    the CLI that recommends a configuration from Mimir and Loki
  internal/advisor/    its queries, rules and output
  internal/app/        Init, settings, telemetry
  internal/api/        gRPC server: validation, state checks, error mapping
  internal/run/        run manager and state machine
  internal/engine/     the engine interface, and its algorithms: sortmerge/, hash/
  internal/hashtable/  hash's table of the build side
  internal/measure/    data shape, key sample, estimates, time and IO of a run
  internal/metrics/    the OpenTelemetry instruments
  internal/mem/        memory reservation pool, idle blocks and spill trigger
  internal/record/     the record encoding, hashes and fences
  internal/buffer/     a run's blocks and sorted run files
  internal/merge/      the loser-tree merge
  internal/spill/      run file writer and cursor, compressed blocks, disk accounting, startup wipe
  internal/join/       plan, merge workers, emitter, hot keys, merge at Seal
  internal/oracle/     naive full outer join used by tests
  internal/petri/      checks the net of docs/petri-net.html, and writes docs/petri-net.svg
  gen/venn/v1/         generated gRPC code (committed)
  e2e/                 container tests, harness and data generator; e2e/gen/cmd/drive drives the stack
  compose.yaml, stack/ the local observability stack
```

## Reproducing the measurements

To reproduce the [performance numbers](performance.md), use a data root the filesystem doesn't compress. On btrfs, make an empty directory and run `chattr +m` on it before anything is written there. `TestMeasure` runs every scenario once per join algorithm, `sort_merge` then `hash`, whatever `VENN_E2E_ALGORITHM` says; a run's name ends in `/algorithm=<name>`. A pass of both takes about 20 minutes and needs about 11 GiB of free disk in the data root:

```sh
mkdir /var/tmp/venn-e2e-nocomp && chattr +m /var/tmp/venn-e2e-nocomp
make image
VENN_E2E_IMAGE=venn-sidecar:dev VENN_E2E_DATA_ROOT=/var/tmp/venn-e2e-nocomp go test -tags e2e,measure -run TestMeasure -timeout 3h -v ./e2e/
```
