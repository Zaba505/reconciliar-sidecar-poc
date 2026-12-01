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
| `VENN_METRICS_EXPORTER` | `none` | `none`, `console` or `otlp` (OpenTelemetry) |

**Always set `GOMEMLIMIT` to about 90% of the container's memory limit** when you run the sidecar at the default budget. Without it the container is OOM-killed under load (see [Memory](performance.md#memory)). To choose the budget, see the [sizing rule](design.md#sizing-the-budget-a-join-runs-at-full-speed-in).
