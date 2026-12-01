# Alternatives considered

Part of [Proposal v2](README.md), a draft.

| Alternative | Decision |
|---|---|
| **Random assignment by the sidecar**, by weights the operator sets (`VENN_JOIN_ALGORITHMS`), with an optional pin | Replaced, as #5 first asked for it. The client names the algorithm on every run and runs its own experiments ([Experiments](experiments.md)). The client already decides what a run is for, can vary settings as well as algorithms, and keeps its own record of which run was in which arm. Weights in the sidecar would duplicate that, and would need a restart to change. |
| **A default algorithm**, when CreateRun names none | Rejected. Every run's algorithm is a choice the client makes and records. A default would let a client's runs change algorithm when the sidecar's default changed. |
| **The algorithm as a string**, with no settings | Rejected. Settings need types, ranges and documentation per algorithm, which a `oneof` of messages gives ([API](api.md)). |
| **Settings as a map of strings** | Rejected, for the same reason: nothing would check a setting's type, or that the algorithm has it, before the run starts. |
| **Choosing the algorithm at Classify** | Rejected. Storage is decided at Ingest, a Classify can't rewrite it, and two Classify calls of one run could use different algorithms ([Why `CreateRun`](fallback.md#why-createrun)). |
| **Choosing at Seal**, when the sizes are known | Rejected. Ingest would need storage that suits every algorithm: sorted runs, which give up what `hash` saves ([Why `CreateRun`](fallback.md#why-createrun)). |
| **Failing when a precondition fails** | Rejected. The same input could then succeed in one arm of a client's experiment and fail in another ([The fallback rule](fallback.md#the-fallback-rule)). |
| **A strict choice**, a setting that fails the run instead of falling back | Rejected, for the same reason. Tests check that the algorithm ran from SealRunResponse, the metrics or the logs instead ([Testing](testing.md)). |
| **`hash` over sorted runs**, keeping v1's storage with one side per file | Rejected as the first hash join. It falls back for free, but it still sorts, so it saves only the Classify's merge, and v1's join runs at full speed within the sizing rule. It can be looked at again if the metrics show that merging dominates. |
| **`hash` without the probe pass**, sending one-sided results as it goes and failing if its held values outgrow memory | Rejected. The failure would come after results were sent. A Classify can't convert a run, so the run would fail the same way on every retry, where `sort_merge` would succeed ([the probe pass](hash.md#seal-the-probe-pass)). |
| **An operator allowlist of algorithms** | Deferred. Every algorithm the sidecar has can be named. An operator who needs to stop one would need a variable for it. |
| **A run ID or settings on metrics** | Rejected. Either makes a series per run, which grows without limit. The [run report](run-report.md) carries each run's figures with its settings, and the logs carry the run ID ([Logs](run-report.md#logs)). |
| **Metrics only, with no run report** | Rejected. Whether an algorithm would fit a run needs several of the run's figures together, a comparison of settings needs each run's settings beside its figures, and a client's experiment needs each run's figures beside its arm ([Run report](run-report.md)). |
| **Data shape measured by `sort_merge` at Classify**, as the first draft of the metrics had it | Rejected. Data shape must be the same for every run, whatever its algorithm. `hash` can't count the records per key of its larger side's one-sided keys, and a run that is never classified would have none ([Data shape](metrics.md#data-shape)). |
| **HyperLogLog for distinct keys** | Rejected for the bottom-k sample. Both count distinct keys, but HyperLogLog estimates the keys on both sides only by subtraction, which is poor when one-sided keys are few, and it counts nothing per key ([Data shape](metrics.md#data-shape)). |
| **The sidecar recording what the platform already does**, such as its memory limit, CPU and volume usage | Rejected. cAdvisor, the kubelet and the Go runtime's instrumentation record them. The sidecar records only its own accounts and settings ([Sidecar-wide](metrics.md#sidecar-wide-and-what-comes-from-the-platform)). |
| **A workload derived by the sidecar** | Rejected. The sidecar can't tell kinds of reconciliation apart, and only the client knows which kind a run is ([The workload label](workload.md)). |
