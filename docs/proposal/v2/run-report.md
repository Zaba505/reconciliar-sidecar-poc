# The run report

Part of [Proposal v2](README.md), a draft.

Each run's figures, kept together, returned to the client and logged with the run ID. The fleet [metrics](metrics.md) add runs up. The report keeps each run whole, for three reasons:

- **Decisions need several figures of one run at once.** Whether `hash` would fit a run needs that run's smaller side, its matched bytes and the budget, together. Separate histograms lose which figures belong together.
- **Settings and the run ID can't be metric attributes**, since their values are unbounded. A client that compares settings needs each run's figures beside the settings it ran with.
- **An experiment needs each run's figures beside its arm.** The client assigned the arm and keeps that record, and the report reaches it in the RPC's response. A sidecar killed before its next export loses its metrics, but not reports it has already returned ([Experiments](experiments.md)).

The report is measured as the [metrics](metrics.md) are, and in the same terms, so the two agree. It costs a few hundred bytes per run.

## Where it goes

- **SealRunResponse** carries the data shape, the estimates, and what Ingest and Seal used. It also carries the algorithm every Classify will use, and the fallback if there was one ([API](api.md)).
- **The last ClassifyResponse** of a Classify that ends `OK` carries the results' totals and what the Classify used. Every `OK` Classify reports, not only the first.
- **The log**: the same figures, as fields of the "run sealed" and "classify finished" records ([Logs](#logs)). #6's CLI can read reports from the logs, and a client from the responses.

## Messages

Additions to `venn.v1`, all optional fields, so a v1 client ignores them:

```proto
message SealRunResponse {
  // Fields 1 to 5 as in api.md.
  SealReport report = 6;
}

message ClassifyResponse {
  repeated ClassifyResult results = 1;
  // Set only on the last message of a Classify that ends OK.
  ClassifyReport report = 2;
}

message SealReport {
  DataShape data = 1;
  // The memory each algorithm would need for this run, estimated from its
  // data shape. Keys: "sort_merge" (the budget a full-speed join needs),
  // "hash", "grace_64", "grace_256", "grace_1024".
  map<string, uint64> need_bytes = 2;
  Usage ingest = 3;
  Usage seal = 4;
  Sidecar sidecar = 5;
  // The algorithm's own figures, such as "sort_merge.sort_seconds" or
  // "hash.need_bytes", the probe pass's measure.
  map<string, double> diagnostics = 6;
}

message ClassifyReport {
  // Counted before the request's region filter, so they don't depend on it.
  ResultTotals results = 1;
  Usage usage = 2;
  uint32 workers = 3;
  // The memory the Classify was granted, over what it wanted.
  double memory_granted = 4;
  map<string, double> diagnostics = 5;
}

// The sidecar that served the run, and what it was configured with.
message Sidecar {
  // Its instance ID, the same as its telemetry's service.instance.id: the
  // pod's name where it has one.
  string id = 1;
  uint64 memory_budget_bytes = 2;
  uint64 disk_limit_bytes = 3;
  uint32 join_parallelism = 4;
  uint32 max_runs = 5;
  string spill_codec = 6;
  // The data directory's file system, such as "nfs" or "xfs", and whether
  // it accepts direct writes.
  string data_dir_fs_type = 7;
  bool data_dir_direct_io = 8;
}

message DataShape {
  SideShape left = 1;
  SideShape right = 2;
  // Distinct non-empty keys, estimated from a sample of 1,024 keys.
  uint64 keys_left_only = 3;
  uint64 keys_right_only = 4;
  uint64 keys_both = 5;
  uint32 streams = 6;
  uint32 streams_max_concurrent = 7;
  // The share of bytes that arrived while both sides were arriving.
  double sides_overlap = 8;
}

message SideShape {
  uint64 records = 1;
  uint64 key_bytes = 2;
  uint64 value_bytes = 3;
  // Records per non-empty key, from the sample.
  double records_per_key_mean = 4;
  uint64 records_per_key_max = 5;
  // Records whose key sorted before the previous key on its stream.
  uint64 order_breaks = 6;
  // Values per log2 size class: element i counts values of 2^(i-1) up to
  // 2^i - 1 bytes, and element 0 empty values.
  repeated uint64 value_sizes = 7;
  // Keys per log2 size class, in the same classes.
  repeated uint64 key_sizes = 8;
  // The largest partition's bytes over the mean, at 64, 256 and 1,024.
  repeated double partition_skew = 9;
}

message ResultTotals {
  uint64 matches = 1;
  uint64 largest_match_bytes = 2;
  RegionTotals left_only = 3;
  RegionTotals right_only = 4;
  // The values of each side in Matches.
  RegionTotals both_left = 5;
  RegionTotals both_right = 6;
}

message RegionTotals {
  uint64 records = 1;
  uint64 value_bytes = 2;
}

// What one phase of a run used.
message Usage {
  double wall_seconds = 1;
  // Seconds by activity: "compute", "disk_read", "disk_write", "codec",
  // "client", "memory_wait_own_spill", "memory_wait_other_spill", "queue".
  // Their sum over wall_seconds is the parallelism the phase got.
  map<string, double> seconds = 2;
  IoTotals read = 3;
  IoTotals write = 4;
  uint32 files_created = 5;
  // Spills of this run, and spills of other runs its reservations caused.
  uint32 spills = 6;
  uint32 spills_caused = 7;
  // The run's own reservations and files, at their most.
  uint64 memory_peak_bytes = 8;
  uint64 disk_peak_bytes = 9;
  // Other runs active, on average, weighted by time.
  double concurrency = 10;
}

message IoTotals {
  uint64 bytes = 1;
  uint64 operations = 2;
  uint64 sequential_operations = 3;
  // Time inside the calls.
  double seconds = 4;
}
```

What each figure is, and how it is gathered, is in [Metrics](metrics.md): the data shape and its sample in [Data shape](metrics.md#data-shape), `need_bytes` in [Estimates](metrics.md#estimates), activities in [Time](metrics.md#time), IO in [Disk and IO](metrics.md#disk-and-io), peaks, spills and concurrency in [Memory, disk and other runs](metrics.md#memory-disk-and-other-runs), and diagnostics in [Diagnostics](metrics.md#diagnostics).

**Needs in bytes, with the budget.** `need_bytes` is in bytes, and `sidecar` carries the budget and the other settings that size the container, so that a client can judge whether an algorithm would fit under another budget or another `memory_percent`, not only under this sidecar's defaults. `sidecar.id` names the sidecar, so that an analysis can treat each sidecar as a cluster ([Interference](experiments.md#interference)).

**Names as strings.** The keys of `need_bytes`, `seconds` and `diagnostics` are strings, not fields, so that adding an algorithm, an activity or a diagnostic doesn't change these messages. The algorithms themselves are fields of `JoinAlgorithm`'s `oneof`, because their settings need types.

## Logs

The records that [v1 §14](../../PROPOSAL.md#14-observability) keys by run ID carry the run's figures:

- **"run created":** `venn.run_id`, `venn.join.algorithm`, the resolved settings, and `venn.workload`.
- **"run fell back":** `venn.run_id`, `venn.fallback.stage`, `venn.fallback.reason`, and the numbers the check compared.
- **"run sealed":** today's fields, `venn.join.algorithm`, `venn.join.fallback`, and the SealReport.
- **"classify finished":** today's fields, `venn.join.algorithm`, `venn.join.fallback`, and the ClassifyReport. Its memory and disk peaks become the run's own: today they are the pool's and the disk's peaks since the process started. Its Go peak, `venn.go_peak_bytes`, is the whole process's and can't be the run's, so it is dropped: the Go runtime's metrics record it.
