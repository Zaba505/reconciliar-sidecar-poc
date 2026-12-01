# Alternatives considered

Part of [Proposal v2](README.md), a draft.

| Alternative | Decision |
|---|---|
| **Choosing the algorithm at Classify** | Rejected. Storage is decided at Ingest, a Classify can't rewrite it, and two Classify calls of one run could use different algorithms ([Why `CreateRun`](fallback.md#why-createrun)). |
| **Choosing at Seal**, when the sizes are known | Rejected. Ingest would need storage that suits every algorithm: sorted runs, which give up what `hash` saves ([Why `CreateRun`](fallback.md#why-createrun)). |
| **Failing when a precondition fails** | Rejected. Under random assignment, the same input could then succeed or fail depending on the draw ([The fallback rule](fallback.md#the-fallback-rule)). |
| **A strict pin**, which fails instead of falling back | Rejected, for the same reason. Tests check that the algorithm ran from the metrics or the logs instead ([Testing](testing.md)). |
| **`hash` over sorted runs**, keeping v1's storage with one side per file | Rejected as the first hash join. It falls back for free, but it still sorts, so it saves only the Classify's merge, and v1's join runs at full speed within the sizing rule. It can be looked at again if [`venn.join.worker.time`](metrics.md#where-the-time-goes) shows that merging dominates. |
| **`hash` without the probe pass**, sending one-sided results as it goes and failing if its held values outgrow memory | Rejected. The failure would come after results were sent. A Classify can't convert a run, so the run would fail the same way on every retry, where `sort_merge` would succeed ([the probe pass](hash.md#seal-the-probe-pass)). |
| **An enum of algorithms in the proto** | Rejected. Adding or removing an algorithm would change the API, which v1 keeps independent of the engine ([API](api.md#why-it-stays-vennv1)). |
| **Assignment per Classify, per Ingest stream or per client** | Rejected. Per Classify and per stream conflict with storage chosen at CreateRun. Per client isn't random: an algorithm would be compared on different clients' data. |
| **Weights that adjust themselves** (a multi-armed bandit) | Deferred. In v2 an operator sets the weights, and #6's CLI recommends them. |
| **A run ID on metrics** | Rejected. One series per run grows without limit. The logs carry the run ID ([Logs](assignment.md#logs)). |
| **A workload derived by the sidecar** | Rejected. The sidecar can't tell kinds of reconciliation apart, and only the client knows which kind a run is ([The workload label](workload.md)). |
