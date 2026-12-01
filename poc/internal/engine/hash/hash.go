// Package hash is the join algorithm hash: a table of the smaller side,
// which the larger side streams past (docs/proposal/v2/hash.md). Neither
// side is sorted.
//
// This is its first half: Ingest, and the probe pass at Seal, falling back
// to sort_merge when the run won't fit. Its Classify, and its registration
// with the sidecar, so that a client can name it, are #31's: until then the
// Join that Seal returns for a run sealed as hash streams nothing, and only
// fails with the HOT_KEY the probe pass found, if it found one.
//
// # Ingest
//
// Its Store is internal/buffer's, kept unsorted (buffer.NewUnsorted): each
// block holds the records of one side, never sorted. When the pool asks the
// run for memory, the run writes the side with more bytes in memory as a
// new unsorted file of that side, at <seq>.run in the run's directory,
// through the sidecar's one write buffer.
//
// At each such spill it checks its precondition first: if the side with
// fewer key and value bytes so far, with the least its table can take,
// passes its share of the budget, the build side can no longer fit, and the
// run falls back at once, stage ingest, reason build_too_large.
//
// # Seal: the probe pass
//
// The build side is the side with fewer key and value bytes, the left on a
// tie. If the run spilled, Seal writes what it still holds of the larger
// side. It indexes the build side in a table (internal/hashtable), reading
// back whatever of it spilled, and reads the larger side once, sending and
// holding nothing, to measure what a Classify will hold: the build side,
// its table, the values of the larger side whose key is in it, and its
// workers' read buffers, arenas and batches. It notes the first hot key in
// (hash, key) order, the one sort_merge's HOT_KEY would name.
//
// A hot key seals the run as hash whatever the measure. A measure that fits
// the run's share seals it as hash, and the table is freed. One that doesn't
// falls back, stage seal, reason build_too_large; and if the pool can't give
// the probe pass its memory, even after spilling other runs, it falls back
// with reason no_memory. Seal also fixes the units of the larger side's
// blocks that a Classify will stream.
//
// # Falling back
//
// A run that falls back becomes sort_merge's, with its default settings,
// for good (docs/proposal/v2/fallback.md): its buffer is sorted
// (buffer.ToSorted), the unsorted files it wrote go to a sort_merge Store
// over the same buffer (sortmerge.FallenBack), and that Store's Seal
// converts them to sorted runs. The fallback is counted through the run's
// recorder and reported to the run manager, which logs it, once.
package hash

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/buffer"
	"poc/internal/engine"
	"poc/internal/engine/sortmerge"
	"poc/internal/hashtable"
	"poc/internal/join"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/record"
	"poc/internal/spill"
)

// Name is hash's name in the logs and metrics, and in the oneof.
const Name = "hash"

// The memory_percent setting: its default, and the most it may be.
const (
	DefaultMemoryPercent = 50
	MaxMemoryPercent     = 75
)

// The stages and reasons of a fallback (docs/proposal/v2/hash.md, How hash
// falls back).
const (
	StageIngest = "ingest"
	StageSeal   = "seal"

	ReasonBuildTooLarge = "build_too_large"
	ReasonNoMemory      = "no_memory"
)

// unitBytes is about the records of the larger side in one unit of a
// Classify's stream: a unit is its blocks up to the first that reaches it.
const unitBytes = 1 << 20

// Algorithm is hash.
type Algorithm struct {
	// Fail, a test hook, is asked at each point a precondition is checked,
	// with the stage and reason a failure there would have, whether to fail
	// it whatever was measured. Nil fails nothing.
	Fail func(stage, reason string) bool
}

var _ engine.Algorithm = Algorithm{}

// Name returns "hash".
func (Algorithm) Name() string { return Name }

// Resolve returns settings, which must name hash, with every unset setting
// filled in with its default: memory_percent 0 is 50. A memory_percent
// above 75 is a *engine.SettingError naming it, as is a field of the
// settings message the sidecar doesn't know.
func (Algorithm) Resolve(settings *vennv1.JoinAlgorithm) (*vennv1.JoinAlgorithm, error) {
	if err := engine.CheckUnknown("join_algorithm", settings); err != nil {
		return nil, err
	}
	if _, ok := settings.GetAlgorithm().(*vennv1.JoinAlgorithm_Hash); !ok {
		return nil, &engine.SettingError{Algorithm: Name, Field: "algorithm", Reason: "is not hash"}
	}
	h := settings.GetHash()
	if h != nil {
		if err := engine.CheckUnknown(Name, h); err != nil {
			return nil, err
		}
	}
	pct := h.GetMemoryPercent()
	switch {
	case pct == 0:
		pct = DefaultMemoryPercent
	case pct > MaxMemoryPercent:
		return nil, &engine.SettingError{Algorithm: Name, Field: "memory_percent",
			Reason: fmt.Sprintf("is %d, more than the most, %d", pct, MaxMemoryPercent)}
	}
	return With(pct), nil
}

// With returns hash with a memory_percent of pct.
func With(pct uint32) *vennv1.JoinAlgorithm {
	return &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_Hash{Hash: &vennv1.Hash{MemoryPercent: pct}}}
}

// NewRun returns the Store of a new run, with resolved settings.
func (a Algorithm) NewRun(env engine.Env, settings *vennv1.JoinAlgorithm) engine.Store {
	pct := int64(settings.GetHash().GetMemoryPercent())
	return &Store{
		env:      env,
		settings: settings,
		share:    env.Memory.Limit() * pct / 100,
		fail:     a.Fail,
		buf:      buffer.NewUnsorted(env.Memory, env.Recorder.SortMerge()),
	}
}

// Store is a hash run's records: in unsorted blocks in memory, one side
// each, and in the unsorted files they were spilled to; or, once the run
// has fallen back, sort_merge's Store over the same buffer. It is safe for
// concurrent use.
type Store struct {
	env      engine.Env
	settings *vennv1.JoinAlgorithm
	share    int64 // of the budget, in bytes
	fail     func(stage, reason string) bool
	buf      *buffer.Buffer

	// Per side, of the records accepted so far: their key and value bytes,
	// what they take in blocks, and those of a non-empty key.
	kv, blockBytes, keyed [2]atomic.Int64

	spills atomic.Int64
	// The records the run's spills wrote, the bytes their files took, and
	// the time the writes took.
	spillRaw, spillBytes, spillNanos atomic.Int64

	// sealing is set from the start of a Seal, after which Ingest's check
	// isn't made, until a Seal fails.
	sealing atomic.Bool

	// smu is held while the run spills before it falls back, and while it
	// falls back, so that a spill is either hash's or sort_merge's. It is
	// never held while memory is reserved.
	smu sync.Mutex
	// sm is the sort_merge Store the run became, once it fell back.
	sm atomic.Pointer[sortmerge.Store]
	// fallback is why, and probe what the probe pass measured, if it ran:
	// set before sm, and read after it.
	fallback *vennv1.Fallback
	probe    *probed
}

var _ engine.Store = (*Store)(nil)

// FallenBack returns the sort_merge Store the run became, or nil if it
// hasn't fallen back.
func (s *Store) FallenBack() *sortmerge.Store { return s.sm.Load() }

// Buffer returns the run's buffer.
func (s *Store) Buffer() *buffer.Buffer { return s.buf }

// Append copies n records of side into the buffer's blocks, and counts the
// bytes of those it accepted for the side.
func (s *Store) Append(side record.Side, n int, rec func(i int) (hash uint64, key, value []byte)) (int, error) {
	// rec is called in order of i, so a record asked for the first time is
	// the next one, and every record before it was accepted.
	seen := 0
	var kv, blocks, keyed int64
	var last [3]int64
	got, err := s.buf.Append(side, n, func(i int) (uint64, []byte, []byte) {
		h, k, v := rec(i)
		if i == seen {
			seen++
			last = [3]int64{int64(len(k) + len(v)), int64(record.Len(len(k), len(v)) + measure.EntryBytes), 0}
			if len(k) > 0 {
				last[2] = 1
			}
			kv, blocks, keyed = kv+last[0], blocks+last[1], keyed+last[2]
		}
		return h, k, v
	})
	if seen > got {
		kv, blocks, keyed = kv-last[0], blocks-last[1], keyed-last[2]
	}
	s.kv[side].Add(kv)
	s.blockBytes[side].Add(blocks)
	s.keyed[side].Add(keyed)
	switch {
	case errors.Is(err, buffer.ErrFreed):
		err = engine.ErrFreed
	case errors.Is(err, buffer.ErrSealed):
		err = engine.ErrSealed
	}
	return got, err
}

// smaller returns the side with fewer key and value bytes so far, the left
// on a tie: the build side.
func (s *Store) smaller() record.Side {
	if s.kv[record.Right].Load() < s.kv[record.Left].Load() {
		return record.Right
	}
	return record.Left
}

// SpillSize returns the memory spilling the run would release now.
func (s *Store) SpillSize() int64 {
	if sm := s.sm.Load(); sm != nil {
		return sm.SpillSize()
	}
	return s.buf.UnsortedSpillSize()
}

// Spill writes the side with more bytes in memory as a new unsorted file,
// unless the run was deleted: the pool spills it for by's reservation.
// While the run ingests, it checks first that the build side can still
// fit, and if it can't, the run falls back, and sort_merge spills it.
//
// Its time is counted as sort_merge's is: in one of the run's spans, or
// as the run's own time beside them when another run's reservation makes
// it.
func (s *Store) Spill(by *mem.Account) error {
	if sm := s.sm.Load(); sm != nil {
		return sm.Spill(by)
	}
	s.smu.Lock()
	if sm := s.sm.Load(); sm != nil {
		s.smu.Unlock()
		return sm.Spill(by)
	}
	if !s.sealing.Load() {
		if fb, compared := s.checkIngest(); fb != nil {
			sm := s.fallBack(false, fb, compared, nil)
			s.smu.Unlock()
			return sm.Spill(by)
		}
	}
	defer s.smu.Unlock()
	return s.spillUnsorted(by, func(held [2]int64) (record.Side, bool) {
		side := record.Left
		if held[record.Right] > held[record.Left] {
			side = record.Right
		}
		return side, held[side] > 0
	})
}

// checkIngest checks Ingest's precondition, at a spill: that the side with
// fewer bytes so far, in its blocks, with the build chain its table needs
// at the least, fits the run's share. It returns the fallback if it
// doesn't, and the numbers it compared.
func (s *Store) checkIngest() (*vennv1.Fallback, []slog.Attr) {
	build := s.smaller()
	blocks := s.blockBytes[build].Load()
	table := hashtable.LinkBytes * s.keyed[build].Load()
	compared := []slog.Attr{
		slog.String("venn.hash.build_side", build.String()),
		slog.Int64("venn.hash.build_bytes", blocks),
		slog.Int64("venn.hash.table_bytes", table),
		slog.Int64("venn.hash.need_bytes", blocks+table),
		slog.Int64("venn.hash.share_bytes", s.share),
	}
	if blocks+table > s.share {
		return &vennv1.Fallback{Stage: StageIngest, Reason: ReasonBuildTooLarge}, compared
	}
	if s.forced(StageIngest, ReasonBuildTooLarge) {
		return &vennv1.Fallback{Stage: StageIngest, Reason: ReasonBuildTooLarge}, append(compared, forcedAttr)
	}
	return nil, nil
}

var forcedAttr = slog.Bool("venn.hash.forced", true)

func (s *Store) forced(stage, reason string) bool { return s.fail != nil && s.fail(stage, reason) }

// spillUnsorted writes the side pick picks as one unsorted file, for by's
// reservation, unless the run was deleted. s.smu is held.
func (s *Store) spillUnsorted(by *mem.Account, pick func(held [2]int64) (record.Side, bool)) error {
	start := time.Now()
	s.env.Dir.Hold()
	defer s.env.Dir.Release()
	c, ok := s.env.Spilling(by)
	if !ok {
		return nil
	}
	var t measure.Time
	err := s.buf.SpillUnsorted(pick, func(side record.Side, raw int64, blocks, stretches int, fill func(w *spill.UnsortedWriter) error) (*spill.Unsorted, error) {
		f, queued, held, err := s.env.Spill.WriteUnsorted(s.env.Dir, s.env.Disk, side, raw, blocks, stretches, c.Sink, fill)
		t.Queue += queued
		s.spillNanos.Add(int64(held))
		if err != nil {
			return nil, err
		}
		s.spills.Add(1)
		s.spillRaw.Add(f.Raw)
		s.spillBytes.Add(f.Bytes)
		c.Sink.Spilled(c.Trigger, c.By)
		if c.Caused != nil {
			c.Caused()
		}
		return f, nil
	})
	if c.Trigger == metrics.TriggerOther {
		t.Off = time.Since(start)
	}
	c.Sink.AddTime(&t)
	return err
}

// fallBack makes the run sort_merge's, for the reason fb gives, which the
// check that failed found comparing compared: it sorts the buffer's blocks,
// by Seal if bySeal, hands the unsorted files to a sort_merge Store over the
// same buffer, counts the fallback through the run's recorder and tells
// the run manager. p is what the probe pass measured, if it ran. s.smu is
// held. A run falls back once: if it has, fallBack returns the Store it
// became, and does nothing else.
func (s *Store) fallBack(bySeal bool, fb *vennv1.Fallback, compared []slog.Attr, p *probed) *sortmerge.Store {
	if sm := s.sm.Load(); sm != nil {
		return sm
	}
	files := s.buf.ToSorted(bySeal)
	sm := sortmerge.FallenBack(s.env, s.buf)
	sm.AddUnsorted(files...)
	s.fallback, s.probe = fb, p
	s.sm.Store(sm)
	s.env.Recorder.FellBack(context.Background(), fb.GetStage(), fb.GetReason())
	if s.env.FellBack != nil {
		s.env.FellBack(fb, compared)
	}
	return sm
}

// Seal ends the run's Appends, writes what a run that spilled still holds
// of the larger side, and makes the probe pass. A run that fits, or has a
// hot key, is sealed as hash; one that doesn't falls back, and is sealed
// as sort_merge, converting its unsorted files. If that fails, the run
// keeps every record, and the next Seal goes on from there.
func (s *Store) Seal(ctx context.Context) (engine.Join, error) {
	// Under smu, so that a spill that read sealing as false has finished
	// falling back, if it did, before Seal looks: from here on only Seal
	// falls back.
	s.smu.Lock()
	sm := s.sm.Load()
	s.sealing.Store(true)
	s.smu.Unlock()
	if sm != nil {
		return s.sealFallenBack(ctx, sm)
	}
	spilled, err := s.buf.Seal()
	if errors.Is(err, buffer.ErrFreed) {
		err = engine.ErrFreed
	}
	if err != nil {
		s.sealing.Store(false)
		return nil, err
	}
	j, err := s.seal(ctx, spilled)
	if err != nil && s.sm.Load() == nil {
		s.buf.Unseal()
		s.sealing.Store(false)
	}
	return j, err
}

// seal is Seal's work once the buffer is sealed.
func (s *Store) seal(ctx context.Context, spilled bool) (engine.Join, error) {
	build := s.smaller()
	larger := 1 - build
	if spilled {
		// A spill of the run's own, while it seals.
		s.smu.Lock()
		err := s.spillUnsorted(s.env.Memory, func(held [2]int64) (record.Side, bool) { return larger, held[larger] > 0 })
		s.smu.Unlock()
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, context.Cause(ctx)
	}
	p, err := s.probePass(ctx, build)
	if p != nil {
		s.env.Recorder.HashNeed(context.Background(), p.need)
	}
	var fb *vennv1.Fallback
	var compared []slog.Attr
	switch {
	case errors.Is(err, mem.ErrExhausted):
		fb = &vennv1.Fallback{Stage: StageSeal, Reason: ReasonNoMemory}
		compared = []slog.Attr{slog.Int64("venn.hash.share_bytes", s.share), slog.String("venn.hash.reserve_error", err.Error())}
		if errors.Is(err, errForced) {
			compared = append(compared, forcedAttr)
		}
	case err != nil:
		return nil, err
	case p.hot != nil:
		// Every Classify fails with HOT_KEY, as sort_merge's would.
	case p.need > s.share:
		fb = &vennv1.Fallback{Stage: StageSeal, Reason: ReasonBuildTooLarge}
		compared = p.attrs(s.share)
	case s.forced(StageSeal, ReasonBuildTooLarge):
		fb = &vennv1.Fallback{Stage: StageSeal, Reason: ReasonBuildTooLarge}
		compared = append(p.attrs(s.share), forcedAttr)
	}
	if fb != nil {
		s.smu.Lock()
		sm := s.fallBack(true, fb, compared, p)
		s.smu.Unlock()
		return s.sealFallenBack(ctx, sm)
	}

	units := s.units(larger)
	diag := map[string]float64{
		"hash.need_bytes":  float64(p.need),
		"hash.share_bytes": float64(s.share),
		"hash.units":       float64(len(units)),
	}
	j := &hashJoin{s: s, units: units, hot: p.hot, sealed: engine.Sealed{
		Diagnostics: diag,
		Log: append(p.attrs(s.share),
			slog.Int("venn.run_files", len(s.buf.UnsortedFiles())),
			slog.Int64("venn.spills", s.spills.Load()),
			slog.Int("venn.hash.units", len(units)),
			slog.Bool("venn.hash.hot_key", p.hot != nil),
			slog.String("venn.spill_codec", s.env.Spill.Format().Codec.String()),
			slog.Int64("venn.spill_raw_bytes", s.spillRaw.Load()),
			slog.Int64("venn.spill_file_bytes", s.spillBytes.Load()),
			slog.Float64("venn.spill_seconds", time.Duration(s.spillNanos.Load()).Seconds()),
		),
	}}
	return j, nil
}

// sealFallenBack seals the run as the sort_merge Store it fell back to, sm,
// and returns the Join that reports the fallback.
func (s *Store) sealFallenBack(ctx context.Context, sm *sortmerge.Store) (engine.Join, error) {
	j, err := sm.Seal(ctx)
	if err != nil {
		return nil, err
	}
	sealed := j.Sealed()
	diag := make(map[string]float64, len(sealed.Diagnostics)+1)
	for k, v := range sealed.Diagnostics {
		diag[k] = v
	}
	log := append([]slog.Attr(nil), sealed.Log...)
	if p := s.probe; p != nil {
		diag["hash.need_bytes"] = float64(p.need)
		log = append(log, slog.Int64("venn.hash.need_bytes", p.need))
	}
	log = append(log, slog.String("venn.fallback.stage", s.fallback.GetStage()), slog.String("venn.fallback.reason", s.fallback.GetReason()))
	return &fallbackJoin{Join: j, fb: s.fallback, sealed: engine.Sealed{Diagnostics: diag, Log: log}}, nil
}

// units groups the larger side's blocks, wherever they are, into the units
// a Classify streams: consecutive blocks, up to the first that brings a
// unit to unitBytes.
func (s *Store) units(larger record.Side) [][]uint64 {
	var units [][]uint64
	var cur []uint64
	var n int64
	for _, b := range s.buf.SideBlocks(larger) {
		cur = append(cur, b.ID)
		n += b.Raw
		if n >= unitBytes {
			units = append(units, cur)
			cur, n = nil, 0
		}
	}
	if len(cur) > 0 {
		units = append(units, cur)
	}
	return units
}

// Free releases the run's memory: the buffer's, and the unsorted files'.
func (s *Store) Free() {
	s.smu.Lock()
	defer s.smu.Unlock()
	if sm := s.sm.Load(); sm != nil {
		sm.Free()
		return
	}
	s.buf.Free()
}

// Spills returns how many spills the run made before it fell back.
func (s *Store) Spills() int64 { return s.spills.Load() }

// hashJoin is the Join of a run sealed as hash. Its Classify is #31's: it
// fails with the HOT_KEY the probe pass found, if any, before it sends
// anything, and otherwise with errNoClassify.
type hashJoin struct {
	s      *Store
	sealed engine.Sealed
	hot    *join.HotKeyError
	// units are the larger side's blocks, by id, in the units a Classify
	// streams, fixed at Seal.
	units [][]uint64
}

// errNoClassify is the error of a Classify of a run sealed as hash, which
// can't be named until hash's Classify exists.
var errNoClassify = errors.New("hash: a Classify of a run sealed as hash isn't built yet")

func (j *hashJoin) Algorithm() *vennv1.JoinAlgorithm { return j.s.settings }
func (j *hashJoin) Fallback() *vennv1.Fallback       { return nil }
func (j *hashJoin) Sealed() engine.Sealed            { return j.sealed }

// Units returns the units a Classify streams: the larger side's blocks, by
// id.
func (j *hashJoin) Units() [][]uint64 { return j.units }

func (j *hashJoin) Classify(context.Context, engine.Options, func(*vennv1.ClassifyResponse) error) (engine.Stats, error) {
	if h := j.hot; h != nil {
		hot := *h
		return engine.Stats{}, &hot
	}
	return engine.Stats{}, errNoClassify
}

// fallbackJoin is the Join of a run that fell back: sort_merge's, with
// its default settings, reporting why.
type fallbackJoin struct {
	engine.Join
	fb     *vennv1.Fallback
	sealed engine.Sealed
}

func (j *fallbackJoin) Fallback() *vennv1.Fallback { return j.fb }
func (j *fallbackJoin) Sealed() engine.Sealed      { return j.sealed }
