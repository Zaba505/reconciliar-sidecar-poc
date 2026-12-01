package hash

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"

	"poc/internal/buffer"
	"poc/internal/hashtable"
	"poc/internal/join"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/record"
	"poc/internal/spill"
)

// errForced is the error of a probe pass whose table the test hook says the
// pool can't give.
var errForced = fmt.Errorf("the probe pass's table, which a test hook refused: %w", mem.ErrExhausted)

// probed is what a probe pass measured.
type probed struct {
	build record.Side
	// need is what a Classify holds, in the figures of
	// docs/proposal/v2/hash.md, The table, which the probe pass adds up
	// from exact counts: the build side's records as its blocks hold them,
	// a link per record of a non-empty key, about 53 bytes per distinct
	// key, a header and the value of each value held from the larger side,
	// and each worker's read buffer and batch. The run's estimate of hash's
	// need (internal/measure, Estimate) is the same sum, of counts its key
	// sample estimates.
	need int64
	// Its counts: the build side's bytes in blocks, its records of a
	// non-empty key, and its distinct keys; the values of the larger side
	// whose key is on the build side, and their bytes.
	buildBytes, buildRecords, keys, held, heldBytes int64
	// table is what the table itself reserved, once filled.
	table int64
	// hot is the HOT_KEY error a Classify fails with, or nil.
	hot *join.HotKeyError
}

// attrs returns the numbers a check of p against the run's share compared,
// as "run fell back" and "run sealed" log them.
func (p *probed) attrs(share int64) []slog.Attr {
	return []slog.Attr{
		slog.String("venn.hash.build_side", p.build.String()),
		slog.Int64("venn.hash.build_bytes", p.buildBytes),
		slog.Int64("venn.hash.build_keyed_records", p.buildRecords),
		slog.Int64("venn.hash.build_keys", p.keys),
		slog.Int64("venn.hash.table_bytes", p.table),
		slog.Int64("venn.hash.held_values", p.held),
		slog.Int64("venn.hash.held_bytes", p.heldBytes),
		slog.Int64("venn.hash.need_bytes", p.need),
		slog.Int64("venn.hash.share_bytes", share),
	}
}

// probePass indexes build, the build side, in a table, reading back
// whatever of it spilled, and reads the larger side once, sending and
// holding nothing, to measure what a Classify will hold, and the first hot
// key. The run's blocks are pinned while it runs, so that the pool doesn't
// spill them, and its directory is held, so that the run's deletion, which
// frees the blocks, waits for it to end, as it waits for a merge of Seal's;
// the pool doesn't spill a pinned run, which would hold the directory too.
// Everything else it holds, it reserves through the run's account, and
// releases before it returns. If the pool can't give it that, it fails with
// an error wrapping mem.ErrExhausted.
//
// Its reads are counted in the seal phase.
func (s *Store) probePass(ctx context.Context, build record.Side) (*probed, error) {
	larger := 1 - build
	snap := s.buf.Pin()
	defer s.buf.Unpin()
	s.env.Dir.Hold()
	defer s.env.Dir.Release()
	files := s.buf.UnsortedFiles()
	acct := s.env.Memory
	sink := s.env.Recorder.IO(metrics.PhaseSeal)

	// One read buffer, for the files of both sides, in turn, and room for
	// the largest of the larger side's blocks, which it streams.
	format := s.env.Spill.Format()
	size := max(format.UnsortedMinBuffer(), buffer.BlockSize(acct.Limit())&^(spill.Align-1))
	var scratch int64
	for _, f := range files {
		if f.File.Side != larger {
			continue
		}
		for _, b := range f.File.Blocks {
			scratch = max(scratch, b.Raw)
		}
	}
	reserved := int64(size) + spill.Align + format.DecoderBytes() + scratch
	if err := acct.Reserve(reserved); err != nil {
		return nil, err
	}
	defer acct.Release(reserved)
	var io spill.IO
	defer io.Flush(sink)
	d := spill.NewFormatDecoder(format)
	defer d.Close()
	rbuf := spill.AlignedBuffer(size)
	dst := make([]byte, scratch)

	open := func(f *spill.Unsorted) (*spill.UnsortedReader, error) {
		return spill.OpenUnsorted(s.env.Dir.FS(), f, rbuf, d, &io)
	}

	recs := snap.Records(s.buf, build)
	defer recs.Release()
	for _, f := range files {
		if f.File.Side != build {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, context.Cause(ctx)
		}
		r, err := open(f.File)
		if err != nil {
			return nil, err
		}
		err = recs.ReadBack(r, f.File)
		r.Close()
		if err != nil {
			return nil, err
		}
	}

	if s.forced(StageSeal, ReasonNoMemory) {
		return nil, errForced
	}
	t, err := hashtable.New(acct, recs, recs.Len())
	if err != nil {
		return nil, err
	}
	defer t.Free()
	p := &probed{build: build}
	if err := recs.Each(func(rec uint32, h uint64, key, value []byte) error {
		p.buildBytes += int64(record.Len(len(key), len(value)) + measure.EntryBytes)
		if len(key) > 0 {
			p.buildRecords++
		}
		return t.Insert(rec, h, key, len(value))
	}); err != nil {
		return nil, err
	}
	p.keys, p.table = int64(t.Keys()), t.Size()
	probe := func(h uint64, key, value []byte) {
		if t.Measure(h, key, len(value)) {
			p.held++
			p.heldBytes += int64(len(value))
		}
	}
	if err := snap.Records(s.buf, larger).Each(func(_ uint32, h uint64, key, value []byte) error {
		probe(h, key, value)
		return nil
	}); err != nil {
		return nil, err
	}
	for _, f := range files {
		if f.File.Side != larger {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, context.Cause(ctx)
		}
		if err := streamFile(open, f.File, dst, probe); err != nil {
			return nil, err
		}
	}

	set := s.env.Settings()
	workers := max(set.JoinParallelism, 1)
	table := measure.Table{
		BuildBlocks:  float64(p.buildBytes),
		BuildRecords: float64(p.buildRecords),
		BuildKeys:    float64(p.keys),
		HeldRecords:  float64(p.held),
		HeldBytes:    float64(p.heldBytes),
	}
	p.need = int64(table.Bytes()) + int64(workers)*(measure.HashReadBuffer+max(set.OutputBatchBytes, 0))
	limit := join.MaxMatch(acct.Limit(), join.Options{
		OutputBatchBytes: set.OutputBatchBytes, Parallelism: set.JoinParallelism, MaxMatchBytes: set.MaxMatchBytes,
	})
	if g, ok := t.Hot(limit); ok {
		left, right := uint64(g.BuildCount()), g.Probed()
		if build == record.Right {
			left, right = right, left
		}
		p.hot = &join.HotKeyError{Key: bytes.Clone(g.Key()), Left: left, Right: right, Size: g.Size(), Limit: limit}
	}
	return p, nil
}

// streamFile reads every block of f, an unsorted file, through a reader
// open opens, into dst, and calls fn with each of its records: its key's
// hash, its key and its value, which alias dst.
func streamFile(open func(*spill.Unsorted) (*spill.UnsortedReader, error), f *spill.Unsorted, dst []byte, fn func(h uint64, key, value []byte)) error {
	r, err := open(f)
	if err != nil {
		return err
	}
	defer r.Close()
	for i, b := range f.Blocks {
		err := r.ReadBlock(i, dst[:b.Raw], func(_ uint32, recs []byte) error {
			for len(recs) > 0 {
				hd, ok := record.ParseHeader(recs)
				if !ok || hd.Size() > len(recs) {
					return errors.New("a stretch that ends inside a record")
				}
				h, _, key, value := record.Decode(recs[:hd.Size()])
				fn(h, key, value)
				recs = recs[hd.Size():]
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
