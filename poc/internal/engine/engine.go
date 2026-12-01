// Package engine is the interface every join algorithm implements, behind
// which it stores a run and joins it (docs/proposal/v2/engine.md). The run
// manager (internal/run) keeps a run's state, totals, streams and limits,
// and measures its data shape; it reaches the run's storage, and the join,
// only through an Algorithm's Store and Join.
//
// # Rules for an algorithm
//
// An algorithm must:
//
//  1. Return what sort_merge returns for every input
//     (docs/proposal/v2/guarantees.md), which the shared tests check.
//  2. Check its preconditions only before results are sent, and fall back
//     to sort_merge rather than fail (docs/proposal/v2/fallback.md). Its
//     storage must therefore be convertible to sort_merge's, at Seal at the
//     latest.
//  3. Reserve every allocation from the pool (v1 §8.2), and give memory
//     back when the pool calls Spill, unless a Classify is reading it.
//  4. Never write during a Classify, except to spill a run it is about to
//     read, and work only inside RPCs (v1 §3, goal 4).
//  5. Measure itself in shared terms. It times its work by the activities
//     of Time (measure.Time: the span, the client's part, the waits for
//     memory, the queue for the write buffer, and the time off the run's
//     own goroutines), does its file IO through internal/spill's counting
//     layer, reserves through the run's own memory account (Env.Memory),
//     and counts the results' totals at Classify through the shared counter
//     (measure.Results) its emitter calls before the request's region
//     filter, so that its share of the metrics and the run report means
//     what every other algorithm's does. Its own mechanics go only in its
//     diagnostics, keyed "<algorithm>.<name>". The run manager measures the
//     data shape, which no algorithm does.
//
// sort_merge (internal/engine/sortmerge) is v1's engine behind the
// interface: internal/buffer is its Store, and internal/join its Join.
package engine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/record"
)

// An Algorithm stores and joins runs in one way. The sidecar has a fixed
// set of them, one per member of JoinAlgorithm's oneof.
type Algorithm interface {
	// Name is the algorithm's name in the logs and metrics: "sort_merge".
	// It is the name of its field in the oneof.
	Name() string
	// Resolve checks the settings CreateRun was given for this algorithm,
	// and returns them with every unset setting filled in with its default.
	// A setting out of range, or a field of the settings message that the
	// sidecar doesn't know, is a *SettingError naming the field.
	Resolve(settings *vennv1.JoinAlgorithm) (*vennv1.JoinAlgorithm, error)
	// NewRun returns the storage of a new run, with resolved settings.
	NewRun(env Env, settings *vennv1.JoinAlgorithm) Store
}

// Store holds one run's records, from CreateRun to DeleteRun. It is the
// run's mem.Spillable: the pool calls Spill, through the run, when it needs
// memory back.
type Store interface {
	mem.Spillable

	// Append copies the records of one Ingest message, all of one side,
	// and returns how many it accepted, which decides whether a failed
	// stream fails the run (v1 §10). The run manager has hashed each key
	// once, for the data shape it measures, and passes the hash: rec may be
	// called more than once for the same i, in order of i. Append fails
	// with ErrFreed once the Store is freed, with ErrSealed once it is
	// sealed, and otherwise with the error of a reservation.
	Append(side record.Side, n int, rec func(i int) (hash uint64, key, value []byte)) (int, error)

	// Seal writes what a run that spilled still holds, and checks the
	// algorithm's preconditions. It returns the Join that every Classify of
	// the run uses. If it fails, the Store keeps every record, and Seal may
	// be called again. Cancelling ctx, as the run's deletion does, ends it.
	Seal(ctx context.Context) (Join, error)

	// Free releases the run's memory. The run manager calls it once the
	// run is deleted and no Classify of the run is reading it. Later
	// Appends fail with ErrFreed. The run's files are in its directory,
	// Env.Dir, which the run manager removes.
	Free()
}

// Join streams the results of a sealed run. It is read-only and repeatable,
// but the run manager runs one Classify of a run at a time.
type Join interface {
	// Algorithm is the algorithm that runs, with its settings: the run's
	// own, or sort_merge with its defaults after a fallback. SealRunResponse
	// will report it (#25).
	Algorithm() *vennv1.JoinAlgorithm
	// Fallback is why the run fell back, or nil if it didn't.
	Fallback() *vennv1.Fallback
	// Sealed is what the Seal that returned the Join measured of the
	// algorithm's own mechanics.
	Sealed() Sealed
	// Classify streams the full outer join of the run's sides to send, in
	// batches, keeping only the regions of opts.Filter.
	Classify(ctx context.Context, opts Options, send func(*vennv1.ClassifyResponse) error) (Stats, error)
}

// Sealed is what a Seal measured of an algorithm's own mechanics.
type Sealed struct {
	// Diagnostics are the SealReport's, keyed "<algorithm>.<name>".
	Diagnostics map[string]float64
	// Log is what the "run sealed" log record says of them.
	Log []slog.Attr
}

// Options are the run manager's share of a Classify: what the request
// asked for, the run's totals, and where the Classify's measurements go.
// The algorithm takes the rest from its Env.
type Options struct {
	// Filter is the regions the Classify returns.
	Filter Filter
	// Totals is the number of records per side the run sealed with, which
	// the join's control totals are checked against.
	Totals [2]uint64
	// IO counts the Classify's calls to the run's files, and the spills of
	// the run while it runs.
	IO *measure.ClassifyIO
	// Time, if not nil, is told where the Classify's goroutines spent their
	// time: each span, and the part of it spent waiting for the client to
	// take a batch. It must be safe for concurrent use.
	Time func(span, client time.Duration)
}

// Stats are what a Classify that ended OK measured.
type Stats struct {
	// Workers is the join workers it ran, and Granted the memory they were
	// granted over what they wanted: 1 for a Classify that got what it
	// wanted.
	Workers int
	Granted float64
	// Results are the results' totals, counted before the request's region
	// filter.
	Results measure.Results
	// Diagnostics are the ClassifyReport's, keyed "<algorithm>.<name>".
	Diagnostics map[string]float64
	// Log is what the "classify finished" log record says of the
	// algorithm's mechanics.
	Log []slog.Attr
}

// ErrFreed is returned by a Store's Append once the Store is freed, because
// its run was deleted.
var ErrFreed = errors.New("the run's storage is freed")

// ErrSealed is returned by a Store's Append once the Store is sealed.
var ErrSealed = errors.New("the run's storage is sealed")

// Filter is the set of regions a Classify returns.
type Filter [4]bool

// NewFilter returns the Filter of regions, all of them when regions is
// empty. The regions must be valid, non-UNSPECIFIED values.
func NewFilter(regions []vennv1.Region) Filter {
	var f Filter
	if len(regions) == 0 {
		return Filter{false, true, true, true}
	}
	for _, s := range regions {
		f[s] = true
	}
	return f
}

// OneSided reports whether f returns the one-sided results of side.
func (f Filter) OneSided(side record.Side) bool {
	if side == record.Left {
		return f[vennv1.Region_REGION_LEFT_ONLY]
	}
	return f[vennv1.Region_REGION_RIGHT_ONLY]
}
