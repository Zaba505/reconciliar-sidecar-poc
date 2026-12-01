# Open questions

Part of [Proposal v2](README.md), a draft.

None of these blocks the v2 POC. Each has the answer the POC is built with, the safe one, and stays open for a production version to decide from measurements. Each document links to those it raises.

## 1. `hash`'s default share of the budget

`memory_percent` defaults to 50, the share v1 gives read buffers ([v1 §8.4](../../PROPOSAL.md#84-join-planning)), and can be set up to 75. Are those the right default and limit? The probe pass's measured need on `hash` runs, and the estimated need on every run ([Estimates](metrics.md#estimates)), would tell. Raised in [`hash`](hash.md).

**For the POC:** 50 and 75, as specified.

## 2. A cheaper probe pass

If `hash` stored the larger side's keys apart from its values, the [probe pass](hash.md#seal-the-probe-pass) at Seal could read only the keys, a fraction of the side. Is that worth a second file per spill? The seal phase's [IO and time](metrics.md#disk-and-io) would tell.

**For the POC:** no. The probe pass reads the whole larger side, and its cost shows in the seal phase's IO and time.

## 3. Histogram buckets

Exponential (base-2) histograms need no bucket boundaries chosen in advance, but Mimir keeps them only as native histograms, which must be enabled. Explicit boundaries work everywhere, but must be chosen per metric.

**For the POC:** explicit boundaries, which work with any backend, one set per unit, as [Conventions](metrics.md#conventions) lists. #6's stack can move to exponential histograms later without a change to what the sidecar measures.

## 4. The key sample's size

A bottom-k sample of 1,024 keys estimates distinct keys to about ±3%, and 4,096 to about ±1.6%, for about four times the memory. Is 1,024 right? Should it shrink for budgets under about 8 MiB, where 64 KiB per run, and 17 KiB per stream, are a noticeable share? Should it be a setting?

**For the POC:** 1,024, fixed, and not a setting. It is reserved from the pool like any other memory, so on a small budget it costs a little more spilling.

## 5. The cost of measuring at Ingest

Gathering data shape should cost about 10 to 15 ns per record, about 1 to 2% of ingest, and the codec trial about 1 to 1.5% of a spill's CPU. What is the most these may cost before they are sampled instead, for example on one Ingest message in N?

**For the POC:** gather on every record, as specified. The benchmark in [Testing](testing.md) records what it costs, so that a production version can decide.

## 6. The spill codec as a setting of the run

The codec is a variable of the sidecar today. It was chosen for the volume, and every spill goes through the sidecar's one write buffer and its one encoder, reserved for the sidecar's life. Whether a codec pays also depends on the data, which differs by workload, and the [codec trial](metrics.md#codec) measures it per run. Should a run be able to set its codec, as a setting every algorithm shares, beside `JoinAlgorithm`? The sidecar would then need an encoder for each codec in use.

**For the POC:** no. The codec stays `VENN_SPILL_CODEC`, as in v1.

## 7. A `hash` Classify short of memory

It fails with `MEMORY_EXHAUSTED` when other runs hold what it needs, and can't fall back ([Differences a client can see](guarantees.md#differences-a-client-can-see)). Should it wait for the pool to free memory, until its context ends, instead? The pool has no way to wait today.

**For the POC:** it fails with `MEMORY_EXHAUSTED`, which is retryable, and the run stays `SEALED`, as a `sort_merge` Classify that can't get memory does in v1.

## 8. Aggregating metrics across sidecars

Where each pod runs one reconciliation, the pod's resource attributes make about one set of series per run ([Conventions](metrics.md#conventions)). Should #6's stack add the `venn.*` metrics up across sidecars before storing them, for example in an OpenTelemetry Collector? The [run reports](run-report.md) keep each run's figures and name the sidecar that served it, so an analysis that treats sidecars as clusters ([Interference](experiments.md#interference)) no longer needs the metrics to tell sidecars apart.

**For the POC:** the sidecar exports its metrics with its resource attributes, as it does today, and aggregates nothing. Whether to aggregate is #6's stack's choice, and the POC's few pods don't need it.

## 9. A label for an experiment's arm

Dashboards can split runs by algorithm, but not by settings, so two arms of the same algorithm look alike. Should CreateRun take an optional arm label, kept to a few values as the workload label is ([The workload label](workload.md)), for the fleet metrics? Analysis doesn't need it: it uses the [run reports](run-report.md), which carry each run's settings.

**For the POC:** no label. Experiments are analysed from the run reports.

## Settled since the first draft

- **Weights per workload.** The sidecar no longer draws algorithms, so it has no weights ([Experiments](experiments.md)).
- **Reporting a fallback to the client.** Yes: SealRunResponse reports the algorithm that runs and the fallback, because a client's experiment needs them per run ([API](api.md)).
- **Go runtime metrics.** humus v0.16.0 doesn't start OpenTelemetry's runtime instrumentation, so the sidecar does ([Sidecar-wide](metrics.md#sidecar-wide-and-what-comes-from-the-platform)).
- **`presorted_merge`: detected or declared?** Declared, by naming it, and still checked: a run whose input isn't sorted falls back ([Later candidates](algorithms.md#later-candidates)).
