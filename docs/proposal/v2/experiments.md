# Experiments

Part of [Proposal v2](README.md), a draft.

The client names every run's algorithm and settings ([API](api.md)). The sidecar draws nothing, so a client finds what suits a workload by running an experiment: an A/B test, or a canary that puts a small share of runs on a new arm. An *arm* is an algorithm with its settings, such as `hash` with defaults, or `sort_merge` with `max_join_files` of 64. The sidecar's part is to apply exactly what it was asked, report what ran, and measure every run in the same terms, whatever its algorithm.

## What the sidecar provides

- **The arm as applied.** CreateRunResponse returns the algorithm with every setting resolved. The sidecar never starts a run on a different arm from the one named: an algorithm or setting it doesn't have, including a setting newer than the sidecar, is `INVALID_REQUEST`. A run can still end on `sort_merge` by falling back, which SealRunResponse reports. An older sidecar returns no algorithm, which tells the client its arm wasn't applied.
- **The fallback.** SealRunResponse says which algorithm every Classify will use, and the fallback's stage and reason if the run fell back ([The fallback rule](fallback.md#the-fallback-rule)).
- **Each run's figures,** in the [run report](run-report.md): its data shape, what each algorithm would need, and the time, IO, memory and disk each phase used, together.
- **Fleet metrics** by algorithm and workload ([Metrics](metrics.md)), for dashboards, alerts and capacity.

## Running an experiment

- **Assign each run at random.** Draw each run's arm from a random source that has nothing to do with the data or the client. Assigning by client, dataset, size or time of day lets something other than the arm explain a difference.
- **Keep the arm and the outcome with the run.** The client records each run's arm, its outcome, its retries, and its wall time, including the retries of `MEMORY_EXHAUSTED` and `DISK_EXHAUSTED`. Only the client can count the runs that never reached an outcome, such as those whose sidecar was killed. Retries are part of an arm's cost: a `hash` Classify needs a fixed reservation, so it fails more often when runs compete for memory ([Differences a client can see](guarantees.md#differences-a-client-can-see)).
- **Count every run against its arm.** A run that fell back counts against the arm that named the algorithm, since naming an algorithm also costs its fallbacks. The runs that didn't fall back are the ones that suited the algorithm, so they aren't a fair sample: they show what an algorithm costs where it applies, not how it compares.
- **Check the balance first.** The arms of a random assignment should see the same data. Within a workload, the data shape in the reports, or in the `venn.data.*` metrics, which carry the algorithm, should be distributed the same across arms. If it isn't, something other than the draw is choosing the arm, and the comparison can't be trusted.
- **One workload at a time.** Compare arms within one `venn.workload`, and costs within one `venn.run.budget_ratio`.
- **In total and per run.** Add runs up, as total seconds over total GiB, for what an arm costs in all. Use each run's cost per GiB for its spread.
- **Start small, and keep a little on the losers.** Start a new arm on a small share, 10% say, and watch its fallbacks and errors. Keep about 5% on arms that lost, since workloads change, and a comparison is only as current as its runs.
- **Pair runs for a canary.** Results don't depend on the algorithm, so the same input can run under both arms, as a shadow run, and the two runs be compared directly. That removes the data's variance from the comparison, at the cost of a second run.

## Interference

Runs on one sidecar share its memory pool, its CPUs, its one write buffer and its volume. Assigning each run at random measures each arm in the mix its share makes, not alone, and the effect is uneven:

- When a reservation doesn't fit, the pool spills runs, largest first, whatever their arms, on the goroutine of whichever run needed the memory, and one reservation can spill several runs.
- A `hash` Classify holds a fixed reservation, which leaves less for other Classify calls' read buffers.
- Every spill waits its turn for the one write buffer.

So:

- **Each run's report gives its exposure:** the other runs active, time waiting for memory by cause, time queued for the write buffer, spills it caused and suffered, and the memory its Classify was granted. An analysis can group runs by it, or adjust for it.
- **Treat each sidecar as a cluster.** Runs on one sidecar aren't independent, so a confidence interval should count sidecars, not only runs. Each report names the sidecar that served the run.
- **Randomise by sidecar to decide on everyone.** Moving every run to one arm changes the mix, so the decision to do it is best tested by assigning whole sidecars to arms.
- **One run per sidecar removes most of it.** Where each reconciliation is a Kubernetes Job with its own sidecar, runs share no pool. Only the node's disk and network remain, which the platform's metrics show ([Sidecar-wide](metrics.md#sidecar-wide-and-what-comes-from-the-platform)).

## Example: would `hash` suit a workload?

Before `hash` is built, run the workload under `sort_merge` and read its reports:

1. **Would it fit?** The share of reports whose `need_bytes["hash"]` is within the share `hash` would get, half of `sidecar.memory_budget_bytes` by default, is how often `hash` would run, and not fall back. Other shares and budgets can be tried on the same reports.
2. **What would it save?** At Ingest, the sort: each report's `sort_merge.sort_seconds` diagnostic, against its ingest `compute` seconds. At Classify, the merge.
3. **What would it add?** A second read of the larger side at Seal: the larger side's bytes, at the read throughput each report's phases show for this volume.

If `hash` would fit often and save more than it adds, build it, then run an experiment to confirm.

## Open questions

- [9. A label for an experiment's arm](open-questions.md#9-a-label-for-an-experiments-arm)
