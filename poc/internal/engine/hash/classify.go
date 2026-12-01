package hash

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"sync"
	"time"
	"unsafe"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/engine"
	"poc/internal/hashtable"
	"poc/internal/join"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/record"
	"poc/internal/spill"
)

// hashJoin is the Join of a run sealed as hash.
type hashJoin struct {
	s      *Store
	sealed engine.Sealed
	// p is what the probe pass measured: the build side, what a Classify
	// holds, and the HOT_KEY every Classify fails with, if any.
	p *probed
	// units are the larger side's blocks, by id, in the units a Classify
	// streams, fixed at Seal.
	units [][]uint64
}

func (j *hashJoin) Algorithm() *vennv1.JoinAlgorithm { return j.s.settings }
func (j *hashJoin) Fallback() *vennv1.Fallback       { return nil }
func (j *hashJoin) Sealed() engine.Sealed            { return j.sealed }

// Units returns the units a Classify streams: the larger side's blocks, by
// id.
func (j *hashJoin) Units() [][]uint64 { return j.units }

// emitterBytes is about what a worker's emitter holds besides its batch:
// its structs and its arena's slack.
func emitterBytes(batch int64) int64 { return 2*batch + 64<<10 }

// Classify streams the full outer join of the run's sides to send
// (docs/proposal/v2/hash.md, Classify):
//
//  1. If the probe pass found a hot key, it fails with HOT_KEY naming it,
//     before it sends anything.
//  2. It reserves what the probe pass measured, beside the build side's
//     blocks, which the run holds or reads back; then its workers' read
//     buffers, and the most the held values' arenas and the emitters may
//     take. If the pool can't give it that, it fails with an error
//     wrapping mem.ErrExhausted, MEMORY_EXHAUSTED, having sent nothing,
//     and the run stays SEALED. The reservation may spill the run's own
//     blocks, which it then reads where they are.
//  3. It builds the table from the build side, from memory or read back
//     from its files.
//  4. Its workers stream the larger side a unit at a time, each through
//     one read buffer. A record whose key isn't in the table is sent at
//     once as a one-sided result; one whose key is, is held on the key's
//     chain. A worker sends its batch at the end of each unit.
//  5. Every key in the table is then emitted, one part per task: as a
//     Match if its held chain isn't empty, or as one-sided results of the
//     build side if it is. The build side's empty keys are emitted with
//     part 0, where an empty key's hash, 0, falls.
//  6. The records each side accounted for are checked against the run's
//     totals (v1 §9).
//
// So every Classify of the run sends the same batches, however the run's
// blocks have been spilled since Seal: a unit's are fixed by its blocks,
// and a part's by the data.
func (j *hashJoin) Classify(ctx context.Context, o engine.Options, send func(*vennv1.ClassifyResponse) error) (engine.Stats, error) {
	if h := j.p.hot; h != nil {
		hot := *h
		return engine.Stats{}, &hot
	}
	begun := time.Now()
	s, p := j.s, j.p
	acct := s.env.Memory
	rec := s.env.Recorder
	set := s.env.Settings()
	batch := set.OutputBatchBytes
	want := max(set.JoinParallelism, 1)
	maxMatch := join.MaxMatch(acct.Limit(), join.Options{OutputBatchBytes: batch, Parallelism: set.JoinParallelism, MaxMatchBytes: set.MaxMatchBytes})
	build, larger := p.build, 1-p.build
	var sink spill.IOSink
	if o.IO != nil {
		sink = o.IO
	}

	// 2. What the probe pass measured, beside the build side's blocks.
	upfront := max(p.need-p.buildBytes, 0)
	if err := acct.Reserve(upfront); err != nil {
		return engine.Stats{}, fmt.Errorf("a hash Classify needs %d bytes besides its build side's blocks: %w", upfront, err)
	}
	c := &credit{acct: acct, left: upfront, total: upfront}
	defer c.close()

	snap := s.buf.Pin()
	defer s.buf.Unpin()
	files := s.buf.UnsortedFiles()
	format := s.env.Spill.Format()

	// Where each of the larger side's blocks in a file is, and the largest.
	type place struct{ file, block int }
	where := map[uint64]place{}
	var scratch int64
	for i, f := range files {
		if len(f.IDs) != len(f.File.Blocks) {
			return engine.Stats{}, fmt.Errorf("hash: unsorted file %s holds %d blocks and names %d", f.File.Path, len(f.File.Blocks), len(f.IDs))
		}
		if f.File.Side != larger {
			continue
		}
		for k, b := range f.File.Blocks {
			where[f.IDs[k]] = place{i, k}
			scratch = max(scratch, b.Raw)
		}
	}
	workers := min(want, max(len(j.units), 1))
	size := max(format.UnsortedMinBuffer(), measure.HashReadBuffer)
	perWorker := int64(size) + spill.Align + format.DecoderBytes() + scratch
	if err := c.Reserve(int64(workers) * perWorker); err != nil {
		return engine.Stats{}, fmt.Errorf("a hash Classify's read buffers: %w", err)
	}
	ws := make([]*hworker, workers)
	for i := range ws {
		ws[i] = &hworker{rbuf: spill.AlignedBuffer(size), dst: make([]byte, scratch), d: spill.NewFormatDecoder(format)}
	}
	defer func() {
		for _, w := range ws {
			w.close()
			w.d.Close()
			w.io.Flush(sink)
		}
	}()
	open := func(w *hworker, f int) (*spill.UnsortedReader, error) {
		if w.r != nil && w.rfile == f {
			return w.r, nil
		}
		w.close()
		r, err := spill.OpenUnsorted(s.env.Dir.FS(), files[f].File, w.rbuf, w.d, &w.io)
		if err != nil {
			if ctx.Err() != nil { // the run was deleted, its files with it
				return nil, context.Cause(ctx)
			}
			return nil, err
		}
		w.r, w.rfile = r, f
		return r, nil
	}

	// 3. The table of the build side.
	recs := snap.Records(s.buf, build)
	defer recs.Release()
	for i, f := range files {
		if f.File.Side != build {
			continue
		}
		if err := ctx.Err(); err != nil {
			return engine.Stats{}, context.Cause(ctx)
		}
		r, err := open(ws[0], i)
		if err != nil {
			return engine.Stats{}, err
		}
		if err := recs.ReadBack(r, f); err != nil {
			return engine.Stats{}, fmt.Errorf("read back the build side: %w", err)
		}
	}
	ws[0].close()
	ws[0].io.Flush(sink)
	t, err := hashtable.New(c, recs, recs.Len())
	if err != nil {
		return engine.Stats{}, err
	}
	defer t.Free()
	if err := recs.Each(func(rec uint32, h uint64, key, value []byte) error {
		return t.Insert(rec, h, key, len(value))
	}); err != nil {
		return engine.Stats{}, err
	}
	// The most the held values' arenas and the emitters of both phases may
	// take, the slices of the Matches' values among them, so that the
	// Classify runs short of memory, if it does, before it sends anything.
	// The emit phase runs up to want workers, more than the stream phase
	// when the larger side has fewer units; a Match holds at most one value
	// per two bytes of maxMatch, and the Matches all values of the table.
	arenas := t.Need(p.held, p.heldBytes, workers) - t.Size()
	emitters := int64(max(workers, min(want, record.Fences))) * (batch + emitterBytes(batch))
	slices := min(p.buildRecords+p.held, int64(max(workers, min(want, record.Fences)))*(maxMatch/2+1)) * int64(unsafe.Sizeof([]byte(nil)))
	if err := c.ensure(arenas + emitters + slices); err != nil {
		return engine.Stats{}, fmt.Errorf("a hash Classify's held values and batches: %w", err)
	}
	for _, w := range ws {
		w.t = t.NewWorker()
	}
	rec.MemoryGranted(ctx, 1)
	rec.ReadStreams(ctx, metrics.PhaseClassify, workers)
	if o.Time != nil {
		o.Time(time.Since(begun), 0)
	}

	opts := join.Options{Filter: o.Filter, OutputBatchBytes: batch, Workers: rec.Workers, Sent: rec.Sent, Time: o.Time}
	after := func(i int) {
		ws[i].close()
		ws[i].io.Flush(sink)
	}

	// 4. The larger side, a unit at a time.
	stream, err := join.RunTasks(ctx, c, len(j.units), workers, opts, func(ctx context.Context, i, unit int, em *join.Emitter) error {
		w := ws[i]
		take := func(alias bool) func(h uint64, key, value []byte, ticket, place uint32) error {
			return func(h uint64, key, value []byte, ticket, place uint32) error {
				w.counts[larger]++
				held, err := w.t.Hold(h, key, uint64(ticket), place, value)
				if err != nil {
					return err
				}
				if held {
					w.held++
					return nil
				}
				return em.OneSided(larger, key, value, alias)
			}
		}
		for _, id := range j.units[unit] {
			if err := ctx.Err(); err != nil {
				return context.Cause(ctx)
			}
			// A block in memory is pinned until the Classify ends, so its
			// records are sent as they are; one in a file is read into
			// dst, which the next block overwrites.
			if ok, err := snap.EachInBlock(id, take(true)); ok || err != nil {
				if err != nil {
					return err
				}
				continue
			}
			at, ok := where[id]
			if !ok {
				return fmt.Errorf("hash: block %d of the larger side is neither in memory nor in a file", id)
			}
			r, err := open(w, at.file)
			if err != nil {
				return err
			}
			fn := take(false)
			var n uint32
			raw := files[at.file].File.Blocks[at.block].Raw
			if err := r.ReadBlock(at.block, w.dst[:raw], func(ticket uint32, recs []byte) error {
				for len(recs) > 0 {
					hd, ok := record.ParseHeader(recs)
					if !ok || hd.Size() > len(recs) {
						return errors.New("a stretch that ends inside a record")
					}
					h, _, key, value := record.Decode(recs[:hd.Size()])
					if err := fn(h, key, value, ticket, n); err != nil {
						return err
					}
					n++
					recs = recs[hd.Size():]
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	}, after, send)
	if err != nil {
		return engine.Stats{}, err
	}

	// 5. Every key of the table, a part at a time.
	value := func(r uint32) []byte { return recs.Value(r) }
	// The build side's records each of this phase's workers accounted for.
	built := make([][2]uint64, want)
	emit, err := join.RunTasks(ctx, c, record.Fences, want, opts, func(ctx context.Context, i, part int, em *join.Emitter) error {
		counts := &built[i]
		if part == 0 {
			if err := recs.Each(func(r uint32, _ uint64, key, v []byte) error {
				if len(key) > 0 {
					return nil
				}
				counts[build]++
				return em.OneSided(build, key, v, true)
			}); err != nil {
				return err
			}
		}
		n := 0
		return t.Emit(part, func(g hashtable.Group) error {
			if n++; n%1024 == 0 && ctx.Err() != nil {
				return context.Cause(ctx)
			}
			builds := func(yield func([]byte) bool) {
				for r := range g.Build() {
					if !yield(value(r)) {
						return
					}
				}
			}
			helds := func(yield func([]byte) bool) {
				for h := range g.Held() {
					if !yield(h.Value) {
						return
					}
				}
			}
			var any bool
			for range g.Held() {
				any = true
				break
			}
			if !any {
				for v := range builds {
					counts[build]++
					if err := em.OneSided(build, g.Key(), v, true); err != nil {
						return err
					}
				}
				return nil
			}
			counts[build] += uint64(g.BuildCount())
			sides := [2]iter.Seq[[]byte]{builds, helds}
			if build == record.Right {
				sides[0], sides[1] = helds, builds
			}
			return em.Match(g.Key(), sides[0], sides[1], maxMatch)
		})
	}, nil, send)
	if err != nil {
		return engine.Stats{}, err
	}

	var counts [2]uint64
	var held int64
	for _, w := range ws {
		counts[larger] += w.counts[larger]
		held += w.held
	}
	for _, b := range built {
		counts[build] += b[build]
	}
	if counts != o.Totals {
		return engine.Stats{}, fmt.Errorf("%w: joined %d left and %d right records, sealed with %d and %d",
			join.ErrControlTotals, counts[record.Left], counts[record.Right], o.Totals[record.Left], o.Totals[record.Right])
	}
	res := stream.Results
	res.Merge(&emit.Results)
	return engine.Stats{
		Workers: workers,
		Granted: 1,
		Results: res,
		Diagnostics: map[string]float64{
			"hash.units":          float64(len(j.units)),
			"hash.batches":        float64(stream.Batches + emit.Batches),
			"hash.held_values":    float64(held),
			"hash.table_bytes":    float64(t.Size()),
			"hash.reserved_bytes": float64(c.total),
		},
		Log: []slog.Attr{
			slog.String("venn.hash.build_side", build.String()),
			slog.Int("venn.join_workers", workers),
			slog.Int("venn.hash.units", len(j.units)),
			slog.Int64("venn.hash.held_values", held),
			slog.Int64("venn.hash.table_bytes", t.Size()),
			slog.Int64("venn.hash.reserved_bytes", c.total),
			slog.Int64("venn.join_batches", stream.Batches+emit.Batches),
			slog.Int64("venn.max_match_bytes", maxMatch),
		},
	}, nil
}

// hworker is one worker's share of a Classify: its read buffer, and room
// for a block of the larger side read from a file; the reader open on a
// file, if any; its arena of held values; and the records of each side it
// accounted for.
type hworker struct {
	rbuf, dst []byte
	d         *spill.Decoder
	io        spill.IO
	r         *spill.UnsortedReader
	rfile     int
	t         *hashtable.Worker

	// The larger side's records it accounted for, and held.
	counts [2]uint64
	held   int64
}

func (w *hworker) close() {
	if w.r != nil {
		_ = w.r.Close()
		w.r = nil
	}
}

// credit is a mem.Reserver that hands out what a Classify reserved through
// the run's account up front, and reserves through the account only what
// it is asked for beyond that. What is released goes back to the credit,
// and close releases everything to the account. It is safe for concurrent
// use.
type credit struct {
	acct *mem.Account

	mu    sync.Mutex
	left  int64 // reserved, not in use
	total int64 // reserved through acct
}

var _ mem.Reserver = (*credit)(nil)

func (c *credit) Limit() int64 { return c.acct.Limit() }

func (c *credit) Free() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.acct.Free() + c.left
}

func (c *credit) FreeAlone() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.acct.FreeAlone() + c.left
}

// take takes up to n bytes of the credit, and returns how many more it
// needs.
func (c *credit) take(n int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	got := min(c.left, n)
	c.left -= got
	return n - got
}

func (c *credit) Reserve(n int64) error {
	rest := c.take(n)
	if rest == 0 {
		return nil
	}
	if err := c.acct.Reserve(rest); err != nil {
		c.Release(n - rest)
		return err
	}
	c.mu.Lock()
	c.total += rest
	c.mu.Unlock()
	return nil
}

func (c *credit) TryReserve(n int64) bool {
	rest := c.take(n)
	if rest == 0 {
		return true
	}
	if !c.acct.TryReserve(rest) {
		c.Release(n - rest)
		return false
	}
	c.mu.Lock()
	c.total += rest
	c.mu.Unlock()
	return true
}

func (c *credit) Release(n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.left += n
}

// The emitters and the table never take idle buffers; a buffer given to
// the credit is let go, and its bytes kept.
func (c *credit) TakeIdle(int) ([]byte, int64)     { return nil, 0 }
func (c *credit) PutIdle(_ []byte, reserved int64) { c.Release(reserved) }

// ensure makes sure the credit holds at least n bytes not in use, reserving
// the rest through the account.
func (c *credit) ensure(n int64) error {
	if err := c.Reserve(n); err != nil {
		return err
	}
	c.Release(n)
	return nil
}

// close releases everything the credit reserved through the account. What
// it handed out must not be used again.
func (c *credit) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.acct.Release(c.total)
	c.left, c.total = 0, 0
}
