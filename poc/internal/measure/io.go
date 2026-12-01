package measure

import (
	"context"
	"sync"
	"time"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/metrics"
	"poc/internal/spill"
)

// The phases of a run, as the Recorder indexes its IO.
const (
	ingest = iota
	seal
	classify
	phases
)

var phaseNames = [phases]string{metrics.PhaseIngest, metrics.PhaseSeal, metrics.PhaseClassify}

// phaseOf returns the index of phase, one of metrics' Phase constants.
func phaseOf(phase string) int {
	for i, p := range phaseNames {
		if p == phase {
			return i
		}
	}
	panic("measure: no phase " + phase)
}

// IO returns where the calls to the run's files in phase are counted
// (docs/proposal/v2/metrics.md, Disk and IO), and its spills: phase is
// metrics.PhaseIngest, PhaseSeal or PhaseClassify. A Classify counts its
// own through a ClassifyIO instead, so that its report has them;
// IO(PhaseClassify) is for what the run's files do between its Classify
// calls, such as a spill of a sealed run another run's reservation made.
func (r *Recorder) IO(phase string) Sink { return phaseIO{r, phaseOf(phase)} }

// phaseIO is one phase's IOSink.
type phaseIO struct {
	r     *Recorder
	phase int
}

func (p phaseIO) AddIO(c *spill.IO)          { p.r.addIO(p.phase, c) }
func (p phaseIO) AddTime(t *Time)            { p.r.addTime(p.phase, t) }
func (p phaseIO) Spilled(trigger, by string) { p.r.spilled(p.phase, trigger, by) }
func (p phaseIO) Caused()                    { p.r.caused(p.phase) }

// addIO records c in the IO metrics of phase, and adds it to the run's,
// and to venn.time what it adds.
func (r *Recorder) addIO(phase int, c *spill.IO) {
	m := metricsIO(c)
	r.inst.RecordIO(context.Background(), r.attrs, phaseNames[phase], &m)
	r.mu.Lock()
	r.io[phase].Merge(c)
	add := r.timeAdded(phase)
	r.mu.Unlock()
	r.inst.AddTime(context.Background(), r.attrs, phaseNames[phase], &add)
}

// metricsIO returns c as the metrics record it.
func metricsIO(c *spill.IO) metrics.IO {
	m := metrics.IO{Bytes: c.Bytes, Ops: c.Ops, FS: c.FS, CodecBytes: c.CodecBytes}
	for dir := range c.Nanos {
		for s, n := range c.Nanos[dir] {
			m.Time[dir][s] = time.Duration(n)
		}
	}
	for op, n := range c.FSNanos {
		m.FSTime[op] = time.Duration(n)
	}
	for i := range c.CodecNanos {
		for t := range c.CodecNanos[i] {
			for op, n := range c.CodecNanos[i][t] {
				m.CodecTime[i][t][op] = time.Duration(n)
			}
		}
	}
	return m
}

// ReadStreams records the run files a Seal's merges or a Classify read at
// once, when planned: phase is metrics.PhaseSeal or PhaseClassify.
func (r *Recorder) ReadStreams(ctx context.Context, phase string, streams int) {
	r.inst.ReadStreams(ctx, r.attrs, phase, streams)
}

// ClassifyIO counts the calls one Classify makes to the run's files, the
// spills of the run while it runs, and those of other runs its reservations
// make, and where its time went. They are the run's too, in phase classify.
// It is a Sink.
type ClassifyIO struct {
	r              *Recorder
	mu             sync.Mutex
	io             spill.IO
	time           Time
	spills, caused uint32
}

// ClassifyIO returns the IO account of a new Classify.
func (r *Recorder) ClassifyIO() *ClassifyIO { return &ClassifyIO{r: r} }

func (c *ClassifyIO) AddIO(x *spill.IO) {
	c.r.addIO(classify, x)
	c.mu.Lock()
	c.io.Merge(x)
	c.mu.Unlock()
}

func (c *ClassifyIO) AddTime(t *Time) {
	c.r.addTime(classify, t)
	c.mu.Lock()
	c.time.Merge(t)
	c.mu.Unlock()
}

func (c *ClassifyIO) Spilled(trigger, by string) {
	c.r.spilled(classify, trigger, by)
	c.mu.Lock()
	c.spills++
	c.mu.Unlock()
}

func (c *ClassifyIO) Caused() {
	c.r.caused(classify)
	c.mu.Lock()
	c.caused++
	c.mu.Unlock()
}

// Spills returns the spills of the run while the Classify ran, and those of
// other runs its reservations made.
func (c *ClassifyIO) Spills() (spills, caused uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.spills, c.caused
}

// Totals returns what the Classify's calls did so far.
func (c *ClassifyIO) Totals() spill.IO {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.io
}

// Time returns where the Classify's time went so far, but for its calls'.
func (c *ClassifyIO) Time() Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.time
}

// usage returns the Usage of a phase of wall time whose calls did c, and
// whose goroutines' time went as t says: its seconds by activity; its reads
// and writes, if it made any, and the files it created; its spills, and
// those of other runs it caused; and its footprint.
func usage(wall time.Duration, c *spill.IO, t *Time, spills, caused uint32, fp Footprint) *vennv1.Usage {
	u := &vennv1.Usage{
		WallSeconds:     wall.Seconds(),
		Seconds:         seconds(Times(t, c)),
		Spills:          spills,
		SpillsCaused:    caused,
		MemoryPeakBytes: uint64(max(fp.MemoryPeak, 0)),
		DiskPeakBytes:   uint64(max(fp.DiskPeak, 0)),
		Concurrency:     fp.Concurrency,
	}
	if c == nil || c.IsZero() {
		return u
	}
	totals := func(dir int) *vennv1.IoTotals {
		ops, seq, d := c.Calls(dir)
		return &vennv1.IoTotals{Bytes: c.Bytes[dir], Operations: ops, SequentialOperations: seq, Seconds: d.Seconds()}
	}
	u.Read, u.Write = totals(spill.Read), totals(spill.Write)
	u.FilesCreated = uint32(min(c.FS[spill.FSCreate], 1<<32-1))
	return u
}
