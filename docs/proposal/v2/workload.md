# The workload label

Part of [Proposal v2](README.md), a draft.

- **`CreateRunRequest.workload`** ([API](api.md)) is set by the client, and says what kind of reconciliation the run is, such as `payments` or `card_settlement`. It is optional.
- **Format:** at most 32 bytes of ASCII letters, digits, `_`, `-` and `.`. Anything else is `INVALID_REQUEST`.
- **What it does:** it labels the run's metrics ([`venn.workload`](metrics.md#run-attributes)) and logs, and nothing else. It doesn't change how the run is stored, joined or assigned.
- **Why:** a sidecar that serves several kinds of reconciliation would otherwise mix them in every comparison, and an algorithm that wins for one kind could lose for another. Only the client knows which kind a run is.
- **Few values.** Each value multiplies the series of every run metric. `VENN_WORKLOADS` lists the labels a sidecar records, and any other label is recorded as `other` and logged once. Unset, a sidecar records the first 8 distinct labels it sees, and the rest as `other`. Which labels those are can then differ between sidecars, so set `VENN_WORKLOADS` wherever more than 8 could appear.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `VENN_WORKLOADS` | unset | The workload labels a sidecar records, separated by commas. Any other label is recorded as `other`. Unset: the first 8 distinct labels it sees |

## Open questions

- [3. Weights per workload](open-questions.md#3-weights-per-workload)
