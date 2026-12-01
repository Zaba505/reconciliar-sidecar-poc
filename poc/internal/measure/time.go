package measure

import (
	"context"
	"time"

	"poc/internal/metrics"
	"poc/internal/spill"
)

// Time is plain counters of where the time of a run's goroutines went, in
// one stream, spill, Seal or join task (docs/proposal/v2/metrics.md, Time).
// Whoever counts it hands it to the run's Sink once that is done. The time
// inside the calls to the run's files, and its codecs', are counted apart,
// in spill.IO.
//
// Compute is never counted: it is what is left of the goroutines' spans,
// and of the spills other runs' reservations made, once every other
// activity is taken out. So a phase that runs on one goroutine adds up to
// its wall time.
type Time struct {
	// Span is a goroutine's time on the run: a stream's from its first
	// message to its end, a Seal's, a join task's, or the time a Classify's
	// own goroutine spent planning and ending its join.
	Span time.Duration
	// Off is a spill of the run that another run's reservation made, or a
	// reservation of nobody's: time spent on the run outside its spans.
	Off time.Duration
	// Client is the time waiting for the client: for an Ingest stream's
	// next message, or for a Classify's batch to be sent.
	Client time.Duration
	// Queue is the time a spill waited for the sidecar's write buffer.
	Queue time.Duration
	// Wait is the time waiting for reservations, while the pool spilled
	// only the run's own buffers (mem.WaitOwn) or another run's too
	// (mem.WaitOther). The time a reservation spent spilling the run itself
	// is the spill's, and not a wait.
	Wait [2]time.Duration
}

// Merge adds o to t.
func (t *Time) Merge(o *Time) {
	t.Span += o.Span
	t.Off += o.Off
	t.Client += o.Client
	t.Queue += o.Queue
	t.Wait[0] += o.Wait[0]
	t.Wait[1] += o.Wait[1]
}

// Times returns the time by activity of a phase whose goroutines' time was
// t, and whose calls to the run's files did io, which may be nil.
func Times(t *Time, io *spill.IO) metrics.Times {
	var a metrics.Times
	if io != nil {
		for s := range spill.IOSizes {
			a[metrics.DiskRead] += time.Duration(io.Nanos[spill.Read][s])
			a[metrics.DiskWrite] += time.Duration(io.Nanos[spill.Write][s])
		}
		for i := range io.CodecNanos {
			for tr := range io.CodecNanos[i] {
				for op := range io.CodecNanos[i][tr] {
					a[metrics.Codec] += time.Duration(io.CodecNanos[i][tr][op])
				}
			}
		}
	}
	a[metrics.Client] = t.Client
	a[metrics.MemoryWaitOwn] = t.Wait[0]
	a[metrics.MemoryWaitOther] = t.Wait[1]
	a[metrics.Queue] = t.Queue
	var other time.Duration
	for _, d := range a {
		other += d
	}
	a[metrics.Compute] = max(t.Span+t.Off-other, 0)
	return a
}

// seconds returns a as a Usage's seconds: every activity, keyed by its
// name.
func seconds(a metrics.Times) map[string]float64 {
	m := make(map[string]float64, len(a))
	for i, d := range a {
		m[metrics.ActivityNames[i]] = d.Seconds()
	}
	return m
}

// addTime adds t to the run's time in phase, and venn.time what that adds.
func (r *Recorder) addTime(phase int, t *Time) {
	r.mu.Lock()
	r.time[phase].Merge(t)
	add := r.timeAdded(phase)
	r.mu.Unlock()
	r.inst.AddTime(context.Background(), r.attrs, phaseNames[phase], &add)
}

// timeAdded returns what venn.time hasn't yet recorded of the run's time in
// phase, and counts it recorded. Compute only grows once a span that held
// the other activities is added: until then, what is left of the spans may
// be less than what was recorded, and nothing is added to it. Every span is
// added once what it held is, so the compute recorded ends at the phase's.
// r.mu must be held.
func (r *Recorder) timeAdded(phase int) metrics.Times {
	now := Times(&r.time[phase], &r.io[phase])
	var add metrics.Times
	for a, d := range now {
		if d > r.recorded[phase][a] {
			add[a] = d - r.recorded[phase][a]
			r.recorded[phase][a] = d
		}
	}
	return add
}
