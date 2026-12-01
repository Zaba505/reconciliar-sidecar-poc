// Package sortmerge is the join algorithm sort_merge: v1's engine, sorted
// runs and a streaming merge, behind the engine interface. It has no
// precondition, so it never falls back.
//
// Its Store is internal/buffer's: a spill writes everything the run holds
// in memory as one sorted run file, at <seq>.run in the run's directory,
// through the sidecar's one write buffer. Seal writes what a run that
// spilled still holds in memory as its last file, and merges files if
// there are too many for a Classify to read at once, or more than its one
// setting, max_join_files, allows; a run that never spilled stays in
// memory. Its Join is internal/join's. A Classify never
// writes, unless the pool needs the memory of a run it is about to read
// and spills it.
//
// It is also the Store a run of another algorithm becomes when it falls
// back (docs/proposal/v2/fallback.md): AddUnsorted hands it the unsorted
// files that run wrote, and Seal converts them to sorted runs, ahead of the
// Store's own.
package sortmerge

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/buffer"
	"poc/internal/engine"
	"poc/internal/join"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/merge"
	"poc/internal/metrics"
	"poc/internal/record"
	"poc/internal/spill"
)

// Name is sort_merge's name in the logs and metrics, and in the oneof.
const Name = "sort_merge"

// Algorithm is sort_merge.
type Algorithm struct{}

var _ engine.Algorithm = Algorithm{}

// Name returns "sort_merge".
func (Algorithm) Name() string { return Name }

// Resolve returns settings, which must name sort_merge, with every unset
// setting filled in with its default. Its one setting, max_join_files, has
// no range to check, and its default is 0, which is reported as it is. It
// rejects a settings message carrying a field the sidecar doesn't know.
func (Algorithm) Resolve(settings *vennv1.JoinAlgorithm) (*vennv1.JoinAlgorithm, error) {
	// A member of the oneof this sidecar doesn't have arrives as an unknown
	// field of JoinAlgorithm, with no member set.
	if err := engine.CheckUnknown("join_algorithm", settings); err != nil {
		return nil, err
	}
	if _, ok := settings.GetAlgorithm().(*vennv1.JoinAlgorithm_SortMerge); !ok {
		return nil, &engine.SettingError{Algorithm: Name, Field: "algorithm", Reason: "is not sort_merge"}
	}
	sm := settings.GetSortMerge()
	if sm != nil {
		if err := engine.CheckUnknown(Name, sm); err != nil {
			return nil, err
		}
	}
	return &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: &vennv1.SortMerge{
		MaxJoinFiles: sm.GetMaxJoinFiles(),
	}}}, nil
}

// BlockSize returns the size of sort_merge's blocks under a budget of limit
// bytes, which the sidecar's spill write buffer is sized to.
func BlockSize(limit int64) int { return buffer.BlockSize(limit) }

// Defaults returns sort_merge with its default settings.
func Defaults() *vennv1.JoinAlgorithm {
	return &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: &vennv1.SortMerge{}}}
}

// NewRun returns the Store of a new run, with resolved settings.
func (Algorithm) NewRun(env engine.Env, settings *vennv1.JoinAlgorithm) engine.Store {
	return &Store{env: env, settings: settings, buf: buffer.NewObserved(env.Memory, env.Recorder.SortMerge())}
}

// FallenBack returns the Store of a run of another algorithm that falls
// back to sort_merge (docs/proposal/v2/fallback.md): sort_merge, with its
// default settings, over buf, the run's buffer until then, which
// buffer.ToSorted has made sort_merge's. AddUnsorted hands it the unsorted
// files the run wrote.
func FallenBack(env engine.Env, buf *buffer.Buffer) *Store {
	return &Store{env: env, settings: Defaults(), buf: buf}
}

// Store is a run's records: in blocks in memory, and in the run files
// they were spilled to. It is safe for concurrent use.
type Store struct {
	env      engine.Env
	settings *vennv1.JoinAlgorithm
	buf      *buffer.Buffer

	spills atomic.Int64
	// The records the run's spills wrote, the bytes their files took, and
	// the time the writes took, while the run's streams waited.
	spillRaw, spillBytes, spillNanos atomic.Int64

	// umu guards unsorted, the unsorted files Seal has still to convert,
	// in the order they were written, and nextOrd, the ord the next one
	// AddUnsorted is given.
	umu      sync.Mutex
	unsorted []unsortedFile
	nextOrd  uint32
	ufreed   bool
}

// unsortedFile is an unsorted file to convert, and its ord among the
// others.
type unsortedFile struct {
	f   *spill.Unsorted
	ord uint32
}

var _ engine.Store = (*Store)(nil)

// SpillSize returns the memory spilling the run would release now.
func (s *Store) SpillSize() int64 { return s.buf.SpillSize() }

// Spill writes the run's blocks as one new run file, unless the run was
// deleted: the pool spills it for by's reservation.
//
// Its time is the run's, in the phase it spills in. A spill its own
// reservation, or its Seal, makes is in one of the run's spans, which
// counts it; the reservation doesn't count it as a wait. A spill another
// run's reservation makes is on that run's goroutine, and counts its time
// as the run's own beside its spans.
func (s *Store) Spill(by *mem.Account) error {
	start := time.Now()
	s.env.Dir.Hold()
	defer s.env.Dir.Release()
	c, ok := s.env.Spilling(by)
	if !ok {
		return nil
	}
	var t measure.Time
	err := s.buf.Spill(func(bytes int64, m *merge.Merger) (*spill.File, error) { return s.write(bytes, m, c, &t.Queue) })
	if c.Trigger == metrics.TriggerOther {
		t.Off = time.Since(start)
	}
	c.Sink.AddTime(&t)
	return err
}

// write writes a spill of bytes bytes, the records of m, through the
// sidecar's write buffer, and counts its calls and the spill, which c made,
// in c's sink, and in the sink of the other run that made it, if any. It
// reserves the most the file may take on disk, and keeps what it takes. It
// adds the time it waited for the write buffer to queue. The run's
// directory is held.
func (s *Store) write(bytes int64, m *merge.Merger, c engine.Spill, queue *time.Duration) (*spill.File, error) {
	disk := s.env.Disk
	most := s.env.Spill.Format().MaxBytes(bytes)
	if err := disk.Reserve(most); err != nil {
		return nil, err
	}
	var f *spill.File
	var err error
	queued, held := s.env.Spill.Write(s.env.Dir.FS(), s.env.Dir.Next(), func(w *spill.Writer, cerr error) {
		if cerr != nil {
			err = cerr
			return
		}
		w.CountTo(c.Sink)
		if err = spill.Copy(context.Background(), w, m); err != nil {
			w.Abort()
			return
		}
		f, err = w.Finish()
	})
	*queue += queued
	s.spillNanos.Add(int64(held))
	if err != nil {
		disk.Release(most)
		return nil, err
	}
	disk.Release(most - f.Bytes)
	s.env.Dir.Add(f.Bytes)
	s.spills.Add(1)
	s.spillRaw.Add(f.Raw)
	s.spillBytes.Add(f.Bytes)
	c.Sink.Spilled(c.Trigger, c.By)
	// The other run's reservation made this spill, on its own goroutine,
	// which holds the pool's spillMu: counting it in that run's sink may
	// take its lock, which is safe because no run reserves memory while
	// holding it.
	if c.Caused != nil {
		c.Caused()
	}
	return f, nil
}

// Append copies n records of side into the buffer's blocks.
func (s *Store) Append(side record.Side, n int, rec func(i int) (hash uint64, key, value []byte)) (int, error) {
	got, err := s.buf.Append(side, n, rec)
	switch {
	case errors.Is(err, buffer.ErrFreed):
		err = engine.ErrFreed
	case errors.Is(err, buffer.ErrSealed):
		err = engine.ErrSealed
	}
	return got, err
}

// Seal ends the run's Appends. It converts the unsorted files AddUnsorted
// handed it, if any. A run that spilled, or converted files, writes the
// records it still holds in memory as its last file, and merges files if a
// Classify couldn't read them all at once. If that fails, the buffer takes
// Appends again, with every record it had, and the files it didn't convert
// are converted by the next Seal.
func (s *Store) Seal(ctx context.Context) (engine.Join, error) {
	merged, err := s.seal(ctx)
	rec := s.env.Recorder
	// Every merge Seal considered, whether or not the run sealed.
	rec.SortMerge().SealMerges(context.Background(), merged.Merges, merged.Skipped)
	if merged.Streams > 0 {
		rec.ReadStreams(context.Background(), metrics.PhaseSeal, merged.Streams)
	}
	if err != nil {
		s.buf.Unseal()
		return nil, err
	}
	sealed := engine.Sealed{
		Diagnostics: rec.SortMerge().SealDiagnostics(merged.Merges, merged.Skipped),
		Log: []slog.Attr{
			slog.Int("venn.run_files", len(s.buf.Files())),
			slog.Int64("venn.spills", s.spills.Load()),
			slog.Int("venn.merges", merged.Merges),
			slog.Int64("venn.merge_bytes", merged.Bytes),
			slog.Bool("venn.merges_skipped", merged.Skipped),
			slog.String("venn.spill_codec", s.env.Spill.Format().Codec.String()),
			slog.Int64("venn.spill_raw_bytes", s.spillRaw.Load()),
			slog.Int64("venn.spill_file_bytes", s.spillBytes.Load()),
			slog.Float64("venn.spill_seconds", time.Duration(s.spillNanos.Load()).Seconds()),
		},
	}
	return &sortJoin{s: s, sealed: sealed}, nil
}

// seal does Seal's I/O: if the run spilled, it spills the rest and merges
// files, as far as max_join_files asks. Each merge replaces its files with
// the one it wrote only once that is written, so a Seal that fails partway
// leaves the run's files merged as far as it got, and the next Seal goes
// on from there.
func (s *Store) seal(ctx context.Context) (join.MergeStats, error) {
	spilled, err := s.buf.Seal()
	if err == nil {
		var converted bool
		converted, err = s.convert(ctx)
		spilled = spilled || converted
	}
	if errors.Is(err, buffer.ErrFreed) {
		err = engine.ErrFreed
	}
	if err != nil || !spilled {
		return join.MergeStats{}, err
	}
	// A spill of the run's own, while it seals.
	if err := s.Spill(s.env.Memory); err != nil {
		return join.MergeStats{}, err
	}
	s.env.Dir.Hold()
	defer s.env.Dir.Release()
	if err := ctx.Err(); err != nil {
		return join.MergeStats{}, context.Cause(ctx)
	}
	sink := s.env.Recorder.IO(metrics.PhaseSeal)
	opts := s.JoinOptions(engine.Filter{}, [2]uint64{})
	opts.IO = sink
	// Clamped, so that no value wraps to 0 or below where int is 32 bits.
	opts.MaxJoinFiles = int(min(s.settings.GetSortMerge().GetMaxJoinFiles(), math.MaxInt32))
	return join.Compact(ctx, s.env.Memory, s.env.Dir.FS(), s.buf, runFiles{s, sink}, opts)
}

// JoinOptions returns the options of the join of a Classify of the run, or
// of a merge, from the sidecar's settings.
func (s *Store) JoinOptions(filter engine.Filter, totals [2]uint64) join.Options {
	set := s.env.Settings()
	return join.Options{
		Filter:           filter,
		OutputBatchBytes: set.OutputBatchBytes,
		Totals:           totals,
		Parallelism:      set.JoinParallelism,
		MaxMatchBytes:    set.MaxMatchBytes,
	}
}

// AddUnsorted hands the Store unsorted files, which a run wrote before it
// fell back to sort_merge, in the order they were written, after any it
// was handed before. Seal converts them to sorted runs, which go ahead of
// every run file the Store's own spills write, since they hold the run's
// earlier records. The files are in the run's directory, and their bytes
// reserved through its disk account, Env.Disk. The caller must have
// reserved each file's Mem, once the file was finished, through the run's
// memory account, Env.Memory: the Store takes that reservation over, and
// releases it through the same account once the file is converted, or the
// Store freed.
func (s *Store) AddUnsorted(files ...*spill.Unsorted) {
	s.umu.Lock()
	defer s.umu.Unlock()
	for _, f := range files {
		s.unsorted = append(s.unsorted, unsortedFile{f: f, ord: s.nextOrd})
		s.nextOrd++
	}
}

// Unsorted returns the unsorted files Seal has still to convert.
func (s *Store) Unsorted() []*spill.Unsorted {
	s.umu.Lock()
	defer s.umu.Unlock()
	out := make([]*spill.Unsorted, len(s.unsorted))
	for i, u := range s.unsorted {
		out[i] = u.f
	}
	return out
}

// Converted returns how many of the Store's files, the first, are runs
// Seal converted from unsorted files.
func (s *Store) Converted() int { return s.buf.Converted() }

// convert converts the unsorted files, in the order written, and reports
// whether there were any (docs/proposal/v2/hash.md, How hash falls back).
// It reads each whole into blocks reserved from the pool, as Ingest takes
// them, sorted, and removes it once it is read: so it needs about one file
// and one budget of disk beyond the run's files. The blocks are spilled as
// converted runs whenever the pool needs the room, and at the end of Seal.
// If it fails, the files it read are converted, or in memory as blocks
// that will be, and the rest are on disk still, for the next Seal.
//
// Its reads and removals are counted in the seal phase, and its spills
// where every spill of the run is, in the phase the run is in.
func (s *Store) convert(ctx context.Context) (bool, error) {
	sink := s.env.Recorder.IO(metrics.PhaseSeal)
	found := false
	for {
		s.umu.Lock()
		if len(s.unsorted) == 0 || s.ufreed {
			s.umu.Unlock()
			return found, nil
		}
		u := s.unsorted[0]
		s.umu.Unlock()
		found = true
		if err := ctx.Err(); err != nil {
			return found, context.Cause(ctx)
		}
		if err := s.convertFile(u, sink); err != nil {
			return found, err
		}
		s.removeUnsorted(u.f, sink)
	}
}

// convertFile reads f back into the buffer's blocks, through a read buffer
// reserved from the pool, counting its calls in sink.
func (s *Store) convertFile(u unsortedFile, sink spill.IOSink) error {
	format := u.f.Format
	size := max(format.UnsortedMinBuffer(), buffer.BlockSize(s.env.Memory.Limit())&^(spill.Align-1))
	reserved := int64(size) + spill.Align + format.DecoderBytes()
	if err := s.env.Memory.Reserve(reserved); err != nil {
		return err
	}
	defer s.env.Memory.Release(reserved)
	var io spill.IO
	defer io.Flush(sink)
	d := spill.NewFormatDecoder(format)
	defer d.Close()
	// Held while the file is opened, so that the run's deletion doesn't
	// remove its directory meanwhile; not while blocks are reserved, which
	// may spill the run, which holds it too.
	s.env.Dir.Hold()
	r, err := spill.OpenUnsorted(s.env.Dir.FS(), u.f, spill.AlignedBuffer(size), d, &io)
	s.env.Dir.Release()
	if err != nil {
		return err
	}
	defer r.Close()
	return s.buf.ReadUnsorted(r, u.f, u.ord)
}

// removeUnsorted removes f, which convertFile read whole, gives back the
// bytes it took, and drops it from the files to convert. If the removal
// fails, the run's deletion gives back its bytes once it removes it.
func (s *Store) removeUnsorted(f *spill.Unsorted, sink spill.IOSink) {
	env := s.env
	env.Dir.Hold()
	var io spill.IO
	if err := spill.Remove(env.Dir.FS(), f.Path, &io); err == nil {
		env.Dir.Add(-f.Bytes)
		env.Disk.Release(f.Bytes)
	}
	io.Flush(sink)
	env.Dir.Release()

	s.umu.Lock()
	defer s.umu.Unlock()
	if len(s.unsorted) > 0 && s.unsorted[0].f == f {
		s.unsorted = s.unsorted[1:]
		env.Memory.Release(f.Mem())
	}
}

// Free drops the run's blocks and releases the memory the buffer holds,
// and the unsorted files'. It waits for a spill in progress to end.
func (s *Store) Free() {
	s.umu.Lock()
	for _, u := range s.unsorted {
		s.env.Memory.Release(u.f.Mem())
	}
	s.unsorted, s.ufreed = nil, true
	s.umu.Unlock()
	s.buf.Free()
}

// Files returns the run's files, in the order they were written.
func (s *Store) Files() []*spill.File { return s.buf.Files() }

// Spills returns how many spills the run made, and SpillRaw the bytes of
// the records they wrote.
func (s *Store) Spills() int64   { return s.spills.Load() }
func (s *Store) SpillRaw() int64 { return s.spillRaw.Load() }

// runFiles is where Compact writes the run's merged files, counting their
// calls in sink. The run's directory is held while it is used.
type runFiles struct {
	s    *Store
	sink spill.IOSink
}

func (f runFiles) Format() spill.Format { return f.s.env.Spill.Format() }

func (f runFiles) Create(bytes int64, buf []byte, enc *spill.Encoder) (*spill.Writer, error) {
	env := f.s.env
	if err := env.Disk.Reserve(bytes); err != nil {
		return nil, err
	}
	w, err := spill.Create(env.Dir.FS(), env.Dir.Next(), buf, enc)
	if err != nil {
		env.Disk.Release(bytes)
		return nil, err
	}
	w.CountTo(f.sink)
	env.Dir.Add(bytes)
	return w, nil
}

func (f runFiles) Unreserve(bytes int64) {
	f.s.env.Dir.Add(-bytes)
	f.s.env.Disk.Release(bytes)
}

// Remove removes files. If that fails, the run's deletion gives back their
// bytes once it removes them.
func (f runFiles) Remove(files []*spill.File) {
	env := f.s.env
	var io spill.IO
	for _, file := range files {
		if err := spill.Remove(env.Dir.FS(), file.Path, &io); err == nil {
			env.Dir.Add(-file.Bytes)
			env.Disk.Release(file.Bytes)
		}
	}
	io.Flush(f.sink)
}

// sortJoin is the Join of a sealed run: internal/join's, over its buffer.
type sortJoin struct {
	s      *Store
	sealed engine.Sealed
}

func (j *sortJoin) Algorithm() *vennv1.JoinAlgorithm { return j.s.settings }
func (j *sortJoin) Fallback() *vennv1.Fallback       { return nil }
func (j *sortJoin) Sealed() engine.Sealed            { return j.sealed }

// Classify streams the full outer join of the run's sides to send.
func (j *sortJoin) Classify(ctx context.Context, o engine.Options, send func(*vennv1.ClassifyResponse) error) (engine.Stats, error) {
	s := j.s
	rec := s.env.Recorder
	opts := s.JoinOptions(o.Filter, o.Totals)
	opts.Workers = rec.Workers
	opts.Planned = func(ctx context.Context, workers int, limit join.Limit, granted float64) {
		rec.SortMerge().JoinPlanned(ctx, workers, string(limit))
		rec.MemoryGranted(ctx, granted)
	}
	opts.Sent = rec.Sent
	if o.IO != nil {
		opts.IO = o.IO
	}
	opts.ReadStreams = func(ctx context.Context, streams int) {
		rec.ReadStreams(ctx, metrics.PhaseClassify, streams)
	}
	opts.Time = o.Time
	stats, err := join.Run(ctx, s.env.Memory, s.env.Dir.FS(), s.buf, opts, send)
	if err != nil {
		return engine.Stats{}, err
	}
	return engine.Stats{
		Workers:     stats.Workers,
		Granted:     stats.Granted,
		Results:     stats.Results,
		Diagnostics: stats.Diagnostics(),
		Log: []slog.Attr{
			slog.Int("venn.join_files", stats.Files),
			slog.Int("venn.join_blocks", stats.Blocks),
			slog.Int("venn.join_workers", stats.Workers),
			slog.String("venn.join_workers_limit", string(stats.Limit)),
			slog.Int("venn.join_tasks", stats.Tasks),
			slog.Int("venn.join_read_buffer_bytes", stats.ReadBuffer),
			slog.Int64("venn.join_reads", stats.Reads),
			slog.Int64("venn.join_bytes_read", stats.BytesRead),
			slog.Int64("venn.join_batches", stats.Batches),
			slog.Int64("venn.join_streamed_keys", stats.Streamed),
			slog.Int64("venn.max_match_bytes", stats.MaxMatch),
		},
	}, nil
}
