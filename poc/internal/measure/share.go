package measure

import (
	"context"
	"sync"
	"time"

	"poc/internal/spill"
)

// Activity counts the runs active on a sidecar, those created and not yet
// deleted, and sums them over time, so that a phase of a run can tell how
// many others shared the sidecar with it (docs/proposal/v2/experiments.md,
// Interference). It is safe for concurrent use; a nil Activity counts
// nothing.
type Activity struct {
	mu   sync.Mutex
	n    int
	sum  int64 // run-nanoseconds, up to last: exact, for 292 years of one run
	last time.Time
}

// Add adds delta to the runs active: 1 when one is created, -1 when it is
// deleted.
func (a *Activity) Add(delta int) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.advance(time.Now()) // under the lock, as Mark reads it
	a.n += delta
}

// advance sums the runs active up to now. a.mu must be held.
func (a *Activity) advance(now time.Time) {
	if !a.last.IsZero() {
		a.sum += int64(a.n) * int64(now.Sub(a.last))
	}
	a.last = now
}

// Mark is a point in time, and the runs active summed up to it.
type Mark struct {
	at  time.Time
	sum int64
}

// Mark returns a Mark of now.
func (a *Activity) Mark() Mark {
	if a == nil {
		return Mark{at: time.Now()}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	// Read under the lock, so that the clock never runs backwards between
	// two calls.
	now := time.Now()
	a.advance(now)
	return Mark{at: now, sum: a.sum}
}

// Concurrency returns the mean number of runs active from from to to,
// weighted by time, less one: the run whose phase it is, which is active
// throughout. It is 0 for a phase that took no time.
func Concurrency(from, to Mark) float64 {
	d := to.at.Sub(from.at)
	if d <= 0 {
		return 0
	}
	return max(float64(to.sum-from.sum)/float64(d)-1, 0)
}

// Mark returns a Mark of now on the run's sidecar's Activity.
func (r *Recorder) Mark() Mark { return r.activity.Mark() }

// Peaks is the run's own memory and files, at their most during a phase.
type Peaks struct {
	MemoryPeak, DiskPeak int64
}

// Footprint is what a phase of a run took of the sidecar it shared.
type Footprint struct {
	Peaks
	// The mean number of other runs active during the phase, weighted by
	// time.
	Concurrency float64
}

// Account is what a run held from its creation: its own memory and files at
// their most, and its memory summed over time, in byte-seconds.
type Account struct {
	MemoryPeak, DiskPeak int64
	MemorySeconds        float64
}

// Sink is where a phase's calls to the run's files, its spills, and where
// its time went are counted.
type Sink interface {
	spill.IOSink
	// AddTime adds t, the time of a stream, spill, Seal or join task of the
	// run, once it is done.
	AddTime(t *Time)
	// Spilled counts a spill of the run, which trigger made, one of
	// metrics' Trigger constants, at a reservation of a run of algorithm
	// by, empty if no run's.
	Spilled(trigger, by string)
	// Caused counts a spill of another run that a reservation of this
	// run's made.
	Caused()
}

// spilled records a spill of the run in phase in venn.memory.spills, and
// counts it in the phase's report.
func (r *Recorder) spilled(phase int, trigger, by string) {
	r.inst.Spilled(context.Background(), r.attrs, trigger, by)
	r.mu.Lock()
	r.spills[phase]++
	r.mu.Unlock()
}

// caused counts a spill of another run that a reservation of the run's
// made in phase.
func (r *Recorder) caused(phase int) {
	r.mu.Lock()
	r.causedSpills[phase]++
	r.mu.Unlock()
}

// MemoryGranted records the memory a Classify of the run planned over what
// it would have if no other run held memory, when planned.
func (r *Recorder) MemoryGranted(ctx context.Context, granted float64) {
	r.inst.MemoryGranted(ctx, r.attrs, granted)
}
