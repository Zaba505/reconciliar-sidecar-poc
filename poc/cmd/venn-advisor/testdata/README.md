# venn-advisor's golden cases

Each directory is a case: `mimir.json` and `loki.json`, the responses the advisor read, keyed by each request's path and query; `args`, the arguments it ran with, one per line; and `advice.txt` and `advice.json`, the advice it gives on them, which `go test -update` rewrites. A case's arguments always set `-end`, so that it never depends on the clock.

The responses were recorded from the local stack (`make stack-up`, docs/operations.md, "The local stack"): runs driven through its two sidecars with `e2e/gen/cmd/drive`, then the advisor run with `-record <dir>`, which writes them. Two cases are derived from a recording, as noted.

| Case | How it was made | What it covers |
|---|---|---|
| `mixed` | Recorded. 1 GiB sidecars; 80 runs, of 1 to 96 MiB, of `payments` and `card_settlement`, on three arms: `drive -runs 80 -arms 'sort_merge;hash;sort_merge:max_join_files=4' -max-bytes 96MiB -seed 7` | Memory kept; codec `none`; parallelism kept, joining under half the time; arms compared, intervals overlapping; `hash` would fit |
| `small-budget` | Recorded. 32 MiB sidecars (`VENN_STACK_MEMORY=32m VENN_STACK_GOMEMLIMIT=28MiB`), so runs spill; 40 `payments` runs of 16 to 768 MiB: `drive -runs 40 -arms 'sort_merge;hash' -workloads payments -min-bytes 16MiB -max-bytes 768MiB -seed 11`. Advised with `-min-runs 5` | Memory raised; `hash` runs that fell back, counted against `hash`; `hash` wouldn't fit; an arm comparison with too few runs |
| `few-runs` | Recorded. A fresh stack with 3 runs, 1 of them `payments`: `drive -runs 3 -arms sort_merge -max-bytes 32MiB -seed 23`. Advised with `-workload payments` | "not enough runs" for every rule |
| `one-arm` | Recorded. The `few-runs` stack after 14 more `payments` runs of one arm: `drive -runs 14 -arms sort_merge -workloads payments -max-bytes 48MiB -seed 29`. Advised with `-workload payments` | One arm with enough runs, nothing to compare it with; low confidence |
| `slow-disk` | Derived from `small-budget`: every `disk_read` and `disk_write` of `venn_time_seconds_total` 30 times as long, as a volume 30 times slower would make them, and each phase's `venn_run_duration_seconds_sum` longer by that extra time over the phase's parallelism | Codec `s2`; parallelism kept, its Classify calls limited below `VENN_JOIN_PARALLELISM` |
| `busy-joins` | Derived from `mixed`: Classify's `venn_run_duration_seconds_sum`, and its `venn_time_seconds_total` but for `client`, 3 times as long, as joins three times as costly would make them | Parallelism raised |

`TestCoverage` checks that the cases, between them, still take every rule each way after a case is re-recorded.

Two later changes to the recordings, neither of which changes a response:

- When every query gained the `job="venn-sidecar"` matcher, the recorded keys were rewritten to add it. Every series in the recordings carries that job, so the responses are what Mimir would return to the new queries.
- The recordings were made before the stack ran its sidecars without swap (`memswap_limit`). The 32 MiB sidecars of `small-budget` may have swapped, which would lengthen their times. The goldens test the advisor's reading of the figures, not the figures themselves.
