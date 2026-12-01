// Package measure keeps one run's measurements: its attributes, the
// figures of its run report, and the metrics recorded at its end
// (docs/proposal/v2/run-report.md, docs/proposal/v2/metrics.md). Both tiers
// are built from the same Recorder, so that they measure each thing once,
// in the same way.
//
// A Recorder is the one the engine interface's Env will carry
// (docs/proposal/v2/engine.md). Today the run manager (internal/run) calls
// it: as each Ingest stream begins and ends, as each Ingest message
// arrives, when the run is sealed, and as each Classify ends. The run
// manager gathers each stream's data shape (Side, and its hash Ranges) in
// plain counters local to the stream, and adds to the run's key sample
// (Sample) under a lock it takes once per message, or per 128 of its records
// that pass the sample's cutoff. The join's emitter counts each Classify's
// results in Results, plain counters per worker merged once per task. The
// calls to the run's files are counted by package spill, in plain counters
// per file or join task, which it hands to the run's IO sinks (IO,
// ClassifyIO) once the file is closed or the task done. Each of the run's
// goroutines counts where its time went in a Time, which it hands to the
// same sinks at the end of each stream, spill, Seal or join task. No
// instrument is called per record, per result, or per read or write.
package measure

import (
	"context"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/metrics"
	"poc/internal/record"
	"poc/internal/spill"
)

// SizeClasses is the number of log2 size classes a key's or a value's
// size is counted in: class 0 is 0 bytes, class i holds 2^(i-1) up to
// 2^i - 1 bytes, and the last class every size from 2^31 bytes up. A
// message can't hold a key or a value as large as that, so no class but the
// last is ever shared.
const SizeClasses = 33

// SizeClass returns the log2 size class of n bytes.
func SizeClass(n int) int { return min(bits.Len(uint(n)), SizeClasses-1) }

// Side is one side's data shape, which the run manager gathers as Ingest
// hands it records: per stream, merged into the run's when the stream
// commits.
type Side struct {
	Records    uint64 // every record, empty-key ones included
	KeyBytes   uint64
	ValueBytes uint64
	// Records whose key sorts before the previous key on its stream and
	// side, in unsigned byte order. The run manager counts them.
	OrderBreaks uint64
	// Keys and values per log2 size class (SizeClass).
	KeySizes, ValueSizes [SizeClasses]uint64
}

// Add counts one record of key and value.
func (s *Side) Add(key, value []byte) {
	s.Records++
	s.KeyBytes += uint64(len(key))
	s.ValueBytes += uint64(len(value))
	s.KeySizes[SizeClass(len(key))]++
	s.ValueSizes[SizeClass(len(value))]++
}

// Merge adds o's counts to s's.
func (s *Side) Merge(o *Side) {
	s.Records += o.Records
	s.KeyBytes += o.KeyBytes
	s.ValueBytes += o.ValueBytes
	s.OrderBreaks += o.OrderBreaks
	for i := range SizeClasses {
		s.KeySizes[i] += o.KeySizes[i]
		s.ValueSizes[i] += o.ValueSizes[i]
	}
}

// Bytes returns the side's key and value bytes.
func (s *Side) Bytes() uint64 { return s.KeyBytes + s.ValueBytes }

// Recorder keeps one run's measurements. It is safe for concurrent use.
type Recorder struct {
	inst     *metrics.Instruments
	attrs    metrics.Run
	sidecar  *vennv1.Sidecar
	batch    int64     // the size at which a Classify sends a batch
	activity *Activity // the runs active on the sidecar, or nil

	sortMerge SortMerge
	// fellBack is set once the run falls back to sort_merge.
	fellBack atomic.Bool

	mu sync.Mutex
	// From the first Ingest message to the end of the last stream, and the
	// sidecar's activity then.
	ingestStart, ingestEnd time.Time
	ingestFrom, ingestTo   Mark
	// events numbers the starts and ends of the run's streams, in order, and
	// committed holds the [start, end] of each stream that committed: 16
	// bytes a stream, which aren't reserved from the pool, since opening a
	// stream costs far more in gRPC's buffers, which aren't either.
	events    uint64
	committed [][2]uint64
	// Arrival, in the order Arrived was called: the key and value bytes
	// accepted so far, and per side, those accepted before its first message
	// and by the end of its last.
	arrived    uint64
	started    [2]bool
	firstAfter [2]uint64 // the bytes accepted before the side's first message
	lastBy     [2]uint64 // the bytes accepted by the end of the side's last
	sealed     bool
	data       uint64 // both sides' bytes, once sealed
	ingest     time.Duration
	seal       time.Duration
	ended      bool // the run's end was recorded
	// What the calls to the run's files did in each phase, counted as each
	// file is closed or each task done; the run's spills in each phase, and
	// those of other runs its reservations made.
	io                   [phases]spill.IO
	spills, causedSpills [phases]uint32
	// Where each phase's time went, but for its calls', and what of each
	// phase's time venn.time has recorded.
	time     [phases]Time
	recorded [phases]metrics.Times
	// The footprints of ingest and seal, once sealed.
	footprints [seal + 1]Footprint
}

// New returns the Recorder of a run with attrs, served by the sidecar
// sidecar describes, which it must not change afterwards, and whose
// Classify calls send batches of batch bytes. Its metrics go to inst; a nil
// inst records nothing. activity counts the runs active on the sidecar,
// from which each phase's concurrency is worked out; a nil activity gives
// every phase a concurrency of 0.
func New(inst *metrics.Instruments, attrs metrics.Run, sidecar *vennv1.Sidecar, batch int64, activity *Activity) *Recorder {
	if inst == nil {
		inst = metrics.Discard()
	}
	r := &Recorder{inst: inst, attrs: attrs, sidecar: sidecar, batch: batch, activity: activity}
	r.sortMerge.inst, r.sortMerge.attrs = inst, attrs
	return r
}

// Attrs returns the attributes of every metric about the run.
func (r *Recorder) Attrs() metrics.Run { return r.attrs }

// Stream is an Ingest stream, as StreamBegan returned it.
type Stream struct{ start uint64 }

// StreamBegan marks an Ingest stream's first message. The first of the
// run's begins its ingest phase. The stream ends with StreamCommitted or
// StreamEnded.
func (r *Recorder) StreamBegan() Stream {
	now := time.Now()
	mark := r.activity.Mark()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ingestStart.IsZero() {
		r.ingestStart = now
		r.ingestFrom = mark
	}
	r.events++
	return Stream{start: r.events}
}

// StreamEnded marks the end of an Ingest stream that didn't commit. The
// last of the run's streams ends its ingest phase. Nothing the stream
// gathered is recorded: a stream that fails adds nothing to the run.
func (r *Recorder) StreamEnded() {
	now := time.Now()
	mark := r.activity.Mark()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.end(now, mark)
}

// end marks a stream's end at now, mark the sidecar's activity then. r.mu
// must be held.
func (r *Recorder) end(now time.Time, mark Mark) {
	if now.After(r.ingestEnd) {
		r.ingestEnd = now
		r.ingestTo = mark
	}
	r.events++
}

// StreamCommitted marks the end of stream, which committed. The run
// manager calls it before the stream's end lets the run be sealed, and then
// RecordStream.
func (r *Recorder) StreamCommitted(stream Stream) {
	now := time.Now()
	mark := r.activity.Mark()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.end(now, mark)
	r.committed = append(r.committed, [2]uint64{stream.start, r.events})
}

// RecordStream records the metrics of a committed stream, whose sides
// gathered sides, which the run manager merges into the run's: its records
// per size class, and each of its sides' order breaks.
func (r *Recorder) RecordStream(ctx context.Context, sides *[2]Side) {
	var shape [2]metrics.StreamSide
	for s := range sides {
		shape[s] = metrics.StreamSide{
			Side:        record.Side(s).String(),
			Records:     sides[s].Records,
			OrderBreaks: sides[s].OrderBreaks,
			KeySizes:    sides[s].KeySizes[:],
			ValueSizes:  sides[s].ValueSizes[:],
		}
	}
	r.inst.RecordStream(ctx, r.attrs, shape)
}

// Message records one Ingest message of side, of size bytes as decoded.
func (r *Recorder) Message(ctx context.Context, side record.Side, size int64) {
	r.inst.IngestMessage(ctx, r.attrs, side.String(), size)
}

// Arrived marks that one message's records of side were accepted, bytes
// of keys and values. A run's calls give the order its bytes arrived in,
// from which Sealed works out the share that arrived while both sides were
// arriving.
func (r *Recorder) Arrived(side record.Side, bytes uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.started[side] {
		r.started[side] = true
		r.firstAfter[side] = r.arrived
	}
	r.arrived += bytes
	r.lastBy[side] = r.arrived
}

// overlap returns the share of the bytes that arrived while both sides
// were arriving: from the first message of the side that began last to the
// last message of the side that ended first, both included. r.mu must be
// held.
func (r *Recorder) overlap() float64 {
	if !r.started[record.Left] || !r.started[record.Right] || r.arrived == 0 {
		return 0
	}
	from := max(r.firstAfter[record.Left], r.firstAfter[record.Right])
	to := min(r.lastBy[record.Left], r.lastBy[record.Right])
	if to <= from {
		return 0
	}
	return float64(to-from) / float64(r.arrived)
}

// maxConcurrent returns the most committed streams that were open at once.
// r.mu must be held.
func (r *Recorder) maxConcurrent() uint32 {
	starts := make([]uint64, len(r.committed))
	ends := make([]uint64, len(r.committed))
	for i, c := range r.committed {
		starts[i], ends[i] = c[0], c[1]
	}
	slices.Sort(starts)
	slices.Sort(ends)
	// Every event has a number of its own, so no start ties an end.
	var open, most uint32
	for i, j := 0, 0; i < len(starts); {
		if starts[i] < ends[j] {
			open++
			most = max(most, open)
			i++
		} else {
			open--
			j++
		}
	}
	return most
}

// Sealed builds the run's SealReport, and records the metrics of its data
// shape and of what each algorithm would need for it: sides are its sides'
// shapes, keys its key sample and hash ranges,
// nil if it had no Ingest message, wall is the time the SealRun that
// sealed it took, diagnostics are its algorithm's figures, keyed
// "<algorithm>.<name>", ingest is the run's peaks before its Seal, and seal
// the footprint of the SealRun that sealed it. Ingest's concurrency is
// the Recorder's own, from its streams' bounds. It is called once, when
// the run is sealed.
func (r *Recorder) Sealed(sides [2]Side, keys *Keys, wall time.Duration, diagnostics map[string]float64, ingestPeaks Peaks, sealFP Footprint) *vennv1.SealReport {
	var shape KeyShape
	var ranges [2]Ranges
	if keys != nil {
		shape = keys.Shape()
		ranges = keys.Ranges
	}
	r.mu.Lock()
	// Seal waits for every open stream to end, so the last end follows
	// the first message; the clamp keeps a negative time out of the
	// histogram if that ever changes.
	if !r.ingestStart.IsZero() {
		r.ingest = max(r.ingestEnd.Sub(r.ingestStart), 0)
	}
	ingestFP := Footprint{Peaks: ingestPeaks}
	if !r.ingestStart.IsZero() && !r.ingestEnd.IsZero() {
		ingestFP.Concurrency = Concurrency(r.ingestFrom, r.ingestTo)
	}
	r.footprints = [...]Footprint{ingest: ingestFP, seal: sealFP}
	r.seal = wall
	r.data = sides[record.Left].Bytes() + sides[record.Right].Bytes()
	r.sealed = true
	var skews [2][]metrics.PartitionSkew
	for s := range sides {
		skews[s] = partitionSkew(&ranges[s])
	}
	data := &vennv1.DataShape{
		Left:                 sideShape(&sides[record.Left], &shape, record.Left, skews[record.Left]),
		Right:                sideShape(&sides[record.Right], &shape, record.Right, skews[record.Right]),
		KeysLeftOnly:         shape.LeftOnly,
		KeysRightOnly:        shape.RightOnly,
		KeysBoth:             shape.Both,
		Streams:              uint32(len(r.committed)),
		StreamsMaxConcurrent: r.maxConcurrent(),
		SidesOverlap:         r.overlap(),
	}
	needs := Estimate(&sides, &shape, &ranges, Workers{N: int(r.sidecar.GetJoinParallelism()), BatchBytes: r.batch})
	report := &vennv1.SealReport{
		Data:        data,
		NeedBytes:   needs.Map(),
		Ingest:      usage(r.ingest, &r.io[ingest], &r.time[ingest], r.spills[ingest], r.causedSpills[ingest], ingestFP),
		Seal:        usage(wall, &r.io[seal], &r.time[seal], r.spills[seal], r.causedSpills[seal], sealFP),
		Sidecar:     proto.CloneOf(r.sidecar),
		Diagnostics: diagnostics,
	}
	final := r.final(r.data)
	r.mu.Unlock()

	smaller := Smaller(&sides)
	seal := metrics.Seal{
		Streams:       uint64(data.Streams),
		MaxConcurrent: uint64(data.StreamsMaxConcurrent),
		Overlap:       data.SidesOverlap,
		LeftOnly:      shape.LeftOnly,
		RightOnly:     shape.RightOnly,
		Both:          shape.Both,
		Sampled:       shape.Keys,
		Fits:          needs.Fits(r.sidecar.GetMemoryBudgetBytes()),
	}
	for s := range sides {
		seal.Sides[s] = metrics.SealSide{
			Side:        record.Side(s).String(),
			Smaller:     record.Side(s) == smaller,
			Records:     sides[s].Records,
			KeyBytes:    sides[s].KeyBytes,
			ValueBytes:  sides[s].ValueBytes,
			OrderBreaks: sides[s].OrderBreaks,
			Skew:        skews[s],
		}
	}
	r.inst.RecordSeal(context.Background(), final, seal)
	return report
}

// sideShape returns side's shape: s, what the key sample estimates, and
// its partition skew.
func sideShape(s *Side, keys *KeyShape, side record.Side, skew []metrics.PartitionSkew) *vennv1.SideShape {
	shape := &vennv1.SideShape{
		Records:           s.Records,
		KeyBytes:          s.KeyBytes,
		ValueBytes:        s.ValueBytes,
		RecordsPerKeyMean: keys.RecordsPerKeyMean[side],
		RecordsPerKeyMax:  keys.RecordsPerKeyMax[side],
		OrderBreaks:       s.OrderBreaks,
		KeySizes:          classes(s.KeySizes[:]),
		ValueSizes:        classes(s.ValueSizes[:]),
	}
	for _, p := range skew {
		shape.PartitionSkew = append(shape.PartitionSkew, p.Skew)
	}
	return shape
}

// partitionSkew returns the skew of a side's ranges at each of
// Partitions, or nil if the side has no bytes.
func partitionSkew(r *Ranges) []metrics.PartitionSkew {
	var skew []metrics.PartitionSkew
	for _, p := range Partitions {
		s := r.Skew(p)
		if s == 0 {
			return nil
		}
		skew = append(skew, metrics.PartitionSkew{Partitions: p, Skew: s})
	}
	return skew
}

// classes returns counts per size class up to the last that isn't 0, or
// nil if every one is.
func classes(counts []uint64) []uint64 {
	n := len(counts)
	for n > 0 && counts[n-1] == 0 {
		n--
	}
	if n == 0 {
		return nil
	}
	return slices.Clone(counts[:n])
}

// Classify is what one Classify measured, by the end of its join.
type Classify struct {
	Wall    time.Duration // from its start to the end of its join
	Workers int           // the join workers it ran
	// Its algorithm's figures, keyed "<algorithm>.<name>".
	Diagnostics map[string]float64
	// Its results' totals, counted before the request's region filter.
	Results Results
	// What its calls to the run's files did, from its ClassifyIO; nil if
	// it made none.
	IO *spill.IO
	// Where its time went, but for its calls', from its ClassifyIO.
	Time Time
	// The spills of the run while it ran, and those of other runs its
	// reservations made, from its ClassifyIO.
	Spills, SpillsCaused uint32
	// Its footprint, and the memory its join was granted over what it
	// wanted.
	Footprint     Footprint
	MemoryGranted float64
	// What the run held from its creation to the end of the Classify.
	Account Account
}

// Classified builds the ClassifyReport of a Classify whose join ended.
func (r *Recorder) Classified(c Classify) *vennv1.ClassifyReport {
	return &vennv1.ClassifyReport{
		Results:       c.Results.Proto(),
		Usage:         usage(c.Wall, c.IO, &c.Time, c.Spills, c.SpillsCaused, c.Footprint),
		Workers:       uint32(max(c.Workers, 0)),
		MemoryGranted: c.MemoryGranted,
		Diagnostics:   c.Diagnostics,
	}
}

// ClassifyOK records that a Classify ended OK, c what it measured. The
// first is the run's end, at which the run's metrics and its results'
// totals are recorded; the others record nothing, so that a run counts
// once however often it is classified. A Classify that fails never calls
// it, so its totals are never recorded, and never add to another's.
func (r *Recorder) ClassifyOK(ctx context.Context, c Classify) {
	r.mu.Lock()
	if r.ended || !r.sealed {
		r.mu.Unlock()
		return
	}
	r.ended = true
	end := metrics.RunEnd{Data: r.data, Ingest: r.ingest, Seal: r.seal, Classify: c.Wall,
		MemoryPeak: c.Account.MemoryPeak, DiskPeak: c.Account.DiskPeak, MemoryUsage: c.Account.MemorySeconds,
		Concurrency: [3]float64{r.footprints[ingest].Concurrency, r.footprints[seal].Concurrency, c.Footprint.Concurrency},
		Compute: [3]time.Duration{
			Times(&r.time[ingest], &r.io[ingest])[metrics.Compute],
			Times(&r.time[seal], &r.io[seal])[metrics.Compute],
			Times(&c.Time, c.IO)[metrics.Compute],
		}}
	for p := range r.io {
		end.IO[spill.Read] += r.io[p].Bytes[spill.Read]
		end.IO[spill.Write] += r.io[p].Bytes[spill.Write]
		end.Files += r.io[p].FS[spill.FSCreate]
	}
	r.mu.Unlock()
	final := r.final(end.Data)
	r.inst.RecordRunEnd(ctx, final, end)
	r.inst.RecordResults(ctx, final, c.Results.metrics())
}

// Workers counts join workers starting, with 1, and stopping, with -1, in
// the sidecar's active workers.
func (r *Recorder) Workers(ctx context.Context, delta int64) { r.inst.Workers(ctx, delta) }

// Sent records the encoded bytes of the batches one join task of a
// Classify sent, whether the Classify ends OK or not.
func (r *Recorder) Sent(ctx context.Context, bytes int64) {
	r.inst.ClassifySent(ctx, r.attrs, bytes)
}

// FellBack records that the run fell back to sort_merge, at stage, ingest
// or seal, for reason (docs/proposal/v2/fallback.md, The fallback rule): it
// counts it in venn.join.fallbacks, and the run's histograms recorded at
// Seal or at its end carry venn.join.fallback true. A run falls back once,
// and its algorithm calls it once.
func (r *Recorder) FellBack(ctx context.Context, stage, reason string) {
	r.fellBack.Store(true)
	r.inst.FellBack(ctx, r.attrs, stage, reason)
}

// HashNeed records what a hash Classify of the run would hold, as its
// probe pass measured it, whether the run fit or not.
func (r *Recorder) HashNeed(ctx context.Context, bytes int64) {
	r.inst.HashNeed(ctx, r.attrs, bytes)
}

// final returns the attributes of the run's histograms recorded at Seal or
// at its end.
func (r *Recorder) final(data uint64) metrics.Final {
	return metrics.Final{
		Run:         r.attrs,
		Fallback:    r.fellBack.Load(),
		BudgetRatio: metrics.BudgetRatio(data, r.sidecar.GetMemoryBudgetBytes()),
	}
}
