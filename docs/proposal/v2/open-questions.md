# Open questions

Part of [Proposal v2](README.md), a draft.

The questions this draft leaves open. Each document links to those it raises.

## 1. `hash`'s share of the budget

This draft uses half, the share v1 gives read buffers ([v1 §8.4](../../PROPOSAL.md#84-join-planning)). Should it be a fixed constant, set from [`venn.hash.memory`](metrics.md#whether-to-sort-at-all), or a variable? Raised in [`hash`](hash.md).

## 2. A cheaper probe pass

If `hash` stored the larger side's keys apart from its values, the [probe pass](hash.md#seal-the-probe-pass) at Seal could read only the keys, a fraction of the side. Is that worth a second file per spill? [`venn.run.read`](metrics.md#outcome-per-run) and [`venn.seal.duration`](metrics.md#where-the-time-goes) would tell.

## 3. Weights per workload

The best algorithm can differ between workloads, and #6 can recommend weights per workload. Should `VENN_JOIN_ALGORITHMS` ([Random assignment](assignment.md#configuration)) take weights per [workload label](workload.md), so that a sidecar can act on that?

## 4. Reporting a fallback to the client

Should `SealRunResponse` say which algorithm will run, for the client's own logs? This draft says no ([API](api.md#compatibility)).

## 5. Histogram buckets

Exponential (base-2) histograms need no bucket boundaries chosen in advance, but Mimir keeps them only as native histograms, which must be enabled. Explicit boundaries work everywhere, but must be chosen per metric. To settle with #6's stack.

## 6. The key sample's rate

One key in 1,024 gives about 21,000 samples for the 22 million keys of the POC's 10 GiB runs, but only about 100 for a run of 100,000 keys. Is that rate right, and should it be a setting? See [Keys](metrics.md#keys).

## 7. The order check's cost

Is one comparison of keys per record acceptable, or should it be sampled from the start? See [Whether to sort at all](metrics.md#whether-to-sort-at-all).

## 8. Go runtime metrics

Does humus turn on OpenTelemetry's runtime instrumentation, which records the Go heap and the memory the runtime has mapped? If not, the sidecar should, so that #6 can check `GOMEMLIMIT` and the container limit against real use. See [Sidecar-wide](metrics.md#sidecar-wide).

## 9. `presorted_merge`: detected or declared?

This draft detects key order ([Later candidates](algorithms.md#later-candidates)). A client could instead declare that its streams are sorted, which would let the sidecar skip the check, but a wrong declaration would then need the same fallback.

## 10. A `hash` Classify short of memory

It fails with `MEMORY_EXHAUSTED` when other runs hold what it needs, and can't fall back ([Differences a client can see](guarantees.md#differences-a-client-can-see)). Should it wait for the pool to free memory, until its context ends, instead? The pool has no way to wait today.

## 11. Series per pod

Should #6's stack add the `venn.*` metrics up across sidecars before storing them, for example in an OpenTelemetry Collector? That bounds the series ([Conventions](metrics.md#conventions)), but a comparison can then no longer treat each sidecar as a cluster ([Reading a comparison](metrics.md#reading-a-comparison)). Keeping a coarser attribute, such as the node or the deployment, is a middle way.
