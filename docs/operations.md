# Operations

## Build and run the container

```sh
cd poc
make run
```

This builds `venn-sidecar:dev` and generates a test CA and server certificate into `poc/.local/tls/`. It then runs the container with a 1 GiB memory limit (change it with `RUN_MEMORY=2g`), publishing these ports on `127.0.0.1`:

| Port | Serves |
|---|---|
| 7443 | `venn.v1.Venn`, TLS only |
| 8081 | `grpc.health.v1.Health`, plaintext (the startup and readiness probe) |

The data directory is `poc/.local/data`. The sidecar empties it at startup.

## Call the API by hand

The server has no reflection, so pass [grpcurl](https://github.com/fullstorydev/grpcurl) the proto file:

```sh
grpcurl -cacert .local/tls/ca.pem -import-path ../proto -proto venn/v1/venn.proto \
  -d '{}' localhost:7443 venn.v1.Venn/CreateRun
```

A run goes `CreateRun` → one or more `Ingest` streams → `SealRun` → `Classify` (repeatable) → `DeleteRun`.

## Configuration

The sidecar is configured through environment variables. A bad value stops it at startup with exit code 78 and a log record naming the variable. Byte values take a plain integer or an IEC suffix (`128MiB`, `4GiB`).

| Variable | Default | Meaning |
|---|---|---|
| `VENN_TLS_CERT_FILE`, `VENN_TLS_KEY_FILE` | required | PEM server certificate and key |
| `VENN_LISTEN` | `127.0.0.1:7443` (image: `:7443`) | API address |
| `VENN_HEALTH_ADDR` | `:8081` | Health probe address |
| `VENN_DATA_DIR` | `/var/lib/venn` | Spill directory. It must be writable and must not be a tmpfs. |
| `VENN_MEMORY_LIMIT_BYTES` | 70% of the cgroup's `memory.max` | Memory budget. Required when the cgroup has no limit. |
| `VENN_DISK_LIMIT_BYTES` | Free space in the data directory | Spill disk budget |
| `VENN_JOIN_PARALLELISM` | `min(GOMAXPROCS, 4)` | Join merge workers, at most |
| `VENN_MAX_RUNS` | `8` | Runs that can exist at once |
| `VENN_MAX_RECV_MESSAGE_BYTES` | `16MiB` | Largest Ingest message |
| `VENN_OUTPUT_BATCH_BYTES` | `1MiB` | Classify output batch size |
| `VENN_MAX_MATCH_BYTES` | `3MiB` | Largest single `Match` before `HOT_KEY`. A one-sided key has no limit |
| `VENN_SPILL_CODEC` | `none` | Compression of run files: `none`, `s2` or `zstd`. A prototype; `zstd` needs a budget of at least 8 MiB. See [SPILL_COMPRESSION.md](SPILL_COMPRESSION.md) |
| `VENN_LOG_KEYS` | `false` | Include keys in logs and `HOT_KEY` errors |
| `VENN_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error`. Logs go to stdout as JSON. |
| `VENN_METRICS_EXPORTER` | `none` | `none`, `console` or `otlp` (OpenTelemetry). See [Metrics](#metrics) |

**Always set `GOMEMLIMIT` to about 90% of the container's memory limit** when you run the sidecar at the default budget. Without it the container is OOM-killed under load (see [Memory](performance.md#memory)). To choose the budget, see the [sizing rule](design.md#sizing-the-budget-a-join-runs-at-full-speed-in).

## Metrics

With `VENN_METRICS_EXPORTER=console` the sidecar writes its metrics to stdout as JSON, among the log records. With `otlp` it sends them over OTLP/gRPC to a collector at `localhost:4317`. Either way they are exported once a minute and at shutdown. They follow the [Conventions](proposal/v2/metrics.md#conventions) of proposal v2: names under `venn.`, UCUM units, and histograms with explicit boundaries, one set per unit.

No metric carries a run ID or a setting's value, since either would make a series per run. Every metric about a run carries the run's attributes:

- `venn.join.algorithm`: the run's join algorithm. Every run is `sort_merge` for now.
- `venn.workload`: the client's label for the run. Empty for now.

### The sidecar's own

| Metric | Instrument | Unit | Attributes | Recorded |
|---|---|---|---|---|
| `venn.memory.reserved` | UpDownCounter, observed | `By` | | At export: bytes reserved from the memory pool, idle buffers' included |
| `venn.memory.idle` | UpDownCounter, observed | `By` | | At export: bytes reserved for the pool's idle buffers |
| `venn.memory.peak` | Gauge, observed | `By` | | At export: the most reserved since the last export, which a value read at export would miss |
| `venn.disk.used` | UpDownCounter, observed | `By` | | At export: bytes of run files reserved against `VENN_DISK_LIMIT_BYTES` |
| `venn.disk.peak` | Gauge, observed | `By` | | At export: the most used since the last export |
| `venn.workers.active` | UpDownCounter | `{worker}` | | When a join worker starts and stops, across every Classify. `VENN_JOIN_PARALLELISM` limits each Classify, not the sidecar |
| `venn.run.count` | UpDownCounter, observed | `{run}` | `venn.run.state`: `open`, `sealed`, `failed` | At export: runs by state, against `VENN_MAX_RUNS` |
| `venn.config` | Gauge, observed | `1` | `venn.setting`: `memory_budget`, `disk_limit`, `join_parallelism`, `max_runs`, `max_match_bytes`, `output_batch_bytes` | At export: the setting's value, which is fixed at startup |
| `venn.run.created` | Counter | `{run}` | Run attributes | At CreateRun |
| `venn.run.ended` | Counter | `{run}` | Run attributes; `venn.run.outcome`: `classified` (a Classify ended `OK`), `failed` (the run went `FAILED`, or every Classify of it failed), `unclassified` (deleted without a Classify) | Once per run: at DeleteRun, or at shutdown for the runs still there. A run deleted during a Classify is counted when that Classify ends |
| `venn.errors` | Counter | `{error}` | `rpc.method`, as otelgrpc names it (`venn.v1.Venn/Ingest`); `venn.error.reason`, the `ErrorDetail` reason (`MEMORY_EXHAUSTED`); run attributes when the run is known | Each RPC that ends with an `ErrorDetail` |

Histogram boundaries, for the histograms later metrics add:

| Unit | Boundaries |
|---|---|
| `s`, `s/GiBy` | 1 ms to about 70 minutes, doubling (23) |
| `By` | 1 KiB to 1 TiB, by factors of 4 (16) |
| `By.s` | 1 KiB·s to 1 PiB·s, by factors of 4 (21) |
| Counts, such as `{record}` | 1 to about 4 billion, by factors of 4 (17) |
| `1` | 1/8 to 8, doubling (7) |

### The Go runtime's

humus v0.16.0 doesn't start OpenTelemetry's runtime instrumentation, so the sidecar does. It exports, among others, `go.memory.used`, `go.memory.limit` (with `GOMEMLIMIT` set), `go.memory.gc.goal`, `go.memory.allocated`, `go.goroutine.count`, `go.processor.limit` and `go.schedule.duration`, the time goroutines waited for a CPU. Read the [platform's metrics](proposal/v2/metrics.md#sidecar-wide-and-what-comes-from-the-platform) beside them: the container's memory, CPU and throttling come from cAdvisor, not from the sidecar.

The API server's RPC metrics, by method and status code, come from otelgrpc, which humus instruments it with. `venn.errors` adds the `ErrorDetail` reason and the run attributes, which those can't carry.
