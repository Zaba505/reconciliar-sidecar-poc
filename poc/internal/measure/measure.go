// Package measure keeps one run's measurements: its attributes, the
// figures of its run report, and the metrics recorded at its end
// (docs/proposal/v2/run-report.md, docs/proposal/v2/metrics.md). Both tiers
// are built from the same Recorder, so that they measure each thing once,
// in the same way.
//
// A Recorder is the one the engine interface's Env will carry
// (docs/proposal/v2/engine.md). Today the run manager (internal/run) calls
// it: as each Ingest stream begins and ends, when the run is sealed, and as
// each Classify ends.
package measure

import (
	"context"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/metrics"
	"poc/internal/record"
)

// Side is one side's totals, which the run manager counts as Ingest hands
// it records.
type Side struct {
	Records    uint64 // every record, empty-key ones included
	KeyBytes   uint64
	ValueBytes uint64
}

// Add counts one record of key and value.
func (s *Side) Add(key, value []byte) {
	s.Records++
	s.KeyBytes += uint64(len(key))
	s.ValueBytes += uint64(len(value))
}

// Merge adds o's totals to s's.
func (s *Side) Merge(o Side) {
	s.Records += o.Records
	s.KeyBytes += o.KeyBytes
	s.ValueBytes += o.ValueBytes
}

// Bytes returns the side's key and value bytes.
func (s Side) Bytes() uint64 { return s.KeyBytes + s.ValueBytes }

// Recorder keeps one run's measurements. It is safe for concurrent use.
type Recorder struct {
	inst    *metrics.Instruments
	attrs   metrics.Run
	sidecar *vennv1.Sidecar

	mu sync.Mutex
	// From the first Ingest message to the end of the last stream.
	ingestStart, ingestEnd time.Time
	sealed                 bool
	data                   uint64 // both sides' bytes, once sealed
	ingest, seal           time.Duration
	ended                  bool // the run's end was recorded
}

// New returns the Recorder of a run with attrs, served by the sidecar
// sidecar describes, which it must not change afterwards. Its metrics go to
// inst; a nil inst records nothing.
func New(inst *metrics.Instruments, attrs metrics.Run, sidecar *vennv1.Sidecar) *Recorder {
	if inst == nil {
		inst = metrics.Discard()
	}
	return &Recorder{inst: inst, attrs: attrs, sidecar: sidecar}
}

// Attrs returns the attributes of every metric about the run.
func (r *Recorder) Attrs() metrics.Run { return r.attrs }

// StreamBegan marks an Ingest stream's first message. The first of the
// run's begins its ingest phase.
func (r *Recorder) StreamBegan() {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ingestStart.IsZero() {
		r.ingestStart = now
	}
}

// StreamEnded marks the end of an Ingest stream, committed or not. The
// last of the run's ends its ingest phase.
func (r *Recorder) StreamEnded() {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if now.After(r.ingestEnd) {
		r.ingestEnd = now
	}
}

// Sealed builds the run's SealReport: sides are its totals, and wall is the
// time the SealRun that sealed it took. It is called once, when the run is
// sealed.
func (r *Recorder) Sealed(sides [2]Side, wall time.Duration) *vennv1.SealReport {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Seal waits for every open stream to end, so the last end follows
	// the first message; the clamp keeps a negative time out of the
	// histogram if that ever changes.
	if !r.ingestStart.IsZero() {
		r.ingest = max(r.ingestEnd.Sub(r.ingestStart), 0)
	}
	r.seal = wall
	r.data = sides[record.Left].Bytes() + sides[record.Right].Bytes()
	r.sealed = true
	return &vennv1.SealReport{
		Data: &vennv1.DataShape{
			Left:  sideShape(sides[record.Left]),
			Right: sideShape(sides[record.Right]),
		},
		Ingest:  &vennv1.Usage{WallSeconds: r.ingest.Seconds()},
		Seal:    &vennv1.Usage{WallSeconds: wall.Seconds()},
		Sidecar: proto.CloneOf(r.sidecar),
	}
}

func sideShape(s Side) *vennv1.SideShape {
	return &vennv1.SideShape{Records: s.Records, KeyBytes: s.KeyBytes, ValueBytes: s.ValueBytes}
}

// Classify is what one Classify measured, by the end of its join.
type Classify struct {
	Wall    time.Duration // from its start to the end of its join
	Workers int           // the join workers it ran
}

// Classified builds the ClassifyReport of a Classify whose join ended.
func (r *Recorder) Classified(c Classify) *vennv1.ClassifyReport {
	return &vennv1.ClassifyReport{
		Usage:   &vennv1.Usage{WallSeconds: c.Wall.Seconds()},
		Workers: uint32(max(c.Workers, 0)),
	}
}

// ClassifyOK records that a Classify ended OK, c what it measured. The
// first is the run's end, at which the run's metrics are recorded; the
// others record nothing, so that a run counts once however often it is
// classified.
func (r *Recorder) ClassifyOK(ctx context.Context, c Classify) {
	r.mu.Lock()
	if r.ended || !r.sealed {
		r.mu.Unlock()
		return
	}
	r.ended = true
	end := metrics.RunEnd{Data: r.data, Ingest: r.ingest, Seal: r.seal, Classify: c.Wall}
	r.mu.Unlock()
	r.inst.RecordRunEnd(ctx, r.final(end.Data), end)
}

// final returns the attributes of the run's histograms recorded at Seal or
// at its end. No run falls back yet (#30).
func (r *Recorder) final(data uint64) metrics.Final {
	return metrics.Final{
		Run:         r.attrs,
		Fallback:    false,
		BudgetRatio: metrics.BudgetRatio(data, r.sidecar.GetMemoryBudgetBytes()),
	}
}
