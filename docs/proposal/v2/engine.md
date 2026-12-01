# The engine interface

Part of [Proposal v2](README.md), a draft.

Every algorithm implements one interface, behind which it stores a run and joins it. In the POC's Go, it is:

```go
package engine

// An Algorithm stores and joins runs in one way. The sidecar has a fixed
// set of them, registered by name.
type Algorithm interface {
	// Name is the algorithm's name in VENN_JOIN_ALGORITHMS, in CreateRun
	// and in the metrics: "sort_merge", "hash".
	Name() string
	// NewRun returns the storage of a new run.
	NewRun(env Env) Store
}

// Env is what a run's storage may use: the memory pool, the data directory
// and its disk limit, the settings, and the run's metric recorder, which
// carries the run's attributes (metrics.md, "Run attributes").
type Env struct{ /* ... */ }

// Store holds one run's records, from CreateRun to DeleteRun. It is the
// run's mem.Spillable: the pool calls Spill when it needs memory back.
type Store interface {
	mem.Spillable

	// Append copies the records of one Ingest message, all of one side,
	// and returns how many it accepted, which decides whether a failed
	// stream fails the run (v1 §10). It may fall back to sort_merge, and
	// fails only where sort_merge would.
	Append(side record.Side, n int, rec func(i int) (key, value []byte)) (int, error)

	// Seal writes what a run that spilled still holds, and checks the
	// algorithm's preconditions. It returns the Join that every Classify of
	// the run uses: the algorithm's own, or sort_merge's after a fallback.
	// If it fails, the Store keeps every record, and Seal may be called again.
	Seal(ctx context.Context) (Join, error)

	// Free releases the run's memory and removes its files.
	Free()
}

// Join streams the results of a sealed run. It is read-only and repeatable.
type Join interface {
	// Algorithm is the algorithm that runs: the run's own, or "sort_merge"
	// after a fallback.
	Algorithm() string
	Classify(ctx context.Context, opts Options, send func(*vennv1.ClassifyResponse) error) (Stats, error)
}
```

The run manager (`internal/run`) keeps what it keeps today: the run's state, totals, streams and limits. What `internal/buffer` and `internal/join` do today becomes `sort_merge`'s Store and Join. In Rust ([v1 §16.1](../../PROPOSAL.md#161-implementation-language)) these would be traits of the same shape.

## Rules for an algorithm

An algorithm must:

1. **Return what `sort_merge` returns** for every input ([Guarantees](guarantees.md#guarantees)), which the [shared tests](testing.md) check.
2. **Check its preconditions only before results are sent, and fall back rather than fail** ([the fallback rule](fallback.md#the-fallback-rule)). Its storage must therefore be convertible to `sort_merge`'s, at Seal at the latest.
3. **Reserve every allocation from the pool** ([v1 §8.2](../../PROPOSAL.md#82-memory-management)), and give memory back when the pool calls Spill, unless a Classify is reading it.
4. **Never write during a Classify**, except to spill a run it is about to read, **and work only inside RPCs** ([v1 §3](../../PROPOSAL.md#3-goals-and-non-goals), goal 4).
5. **Record the [metrics](metrics.md)** that apply to it, with the [run's attributes](metrics.md#run-attributes).
