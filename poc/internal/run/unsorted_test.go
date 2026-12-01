package run

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/z5labs/humus"
	"pgregory.net/rapid"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/buffer"
	"poc/internal/join"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/oracle"
	"poc/internal/record"
	"poc/internal/spill"
)

// unsortedIngest writes a run's records as unsorted files, as a hash run's
// Ingest writes them before it falls back to sort_merge
// (docs/proposal/v2/hash.md, Ingest), and hands them to the run's Store,
// counting them in the run's totals as Ingest would have.
//
// Messages are dealt out to streams in turn, as ingestStreams deals them.
// Each stream fills a block of each side of its own, so the blocks of a
// side fill side by side, and a block's stretches don't follow those of
// the block before it. Each stretch is an Append section's run of records
// in one block, with the next ticket. Once a side holds spillAt bytes,
// every block of it is written, in no particular order, as one unsorted
// file of that side.
type unsortedIngest struct {
	t         testing.TB
	e         *env
	r         *Run
	blockSize int
	streams   int
	spillAt   int64
	rng       *rand.Rand

	ticket uint32
	open   [2][]*simBlock // by side, then stream
	full   [2][]*simBlock
	held   [2]int64
	files  []*spill.Unsorted
}

// simBlock is a block of one side, as an Append section fills it: records
// from the front, a 16-byte entry each from the back.
type simBlock struct {
	size, used int
	stretches  []simStretch
}

type simStretch struct {
	ticket uint32
	recs   [][]byte
}

const entryBytes = 16

func newUnsortedIngest(t testing.TB, e *env, r *Run, streams int, spillAt int64, seed uint64) *unsortedIngest {
	u := &unsortedIngest{t: t, e: e, r: r, blockSize: buffer.BlockSize(e.pool.Limit()), streams: streams, spillAt: spillAt, rng: rand.New(rand.NewPCG(seed, 1))}
	for s := range u.open {
		u.open[s] = make([]*simBlock, streams)
	}
	return u
}

// ingest takes msgs, in order.
func (u *unsortedIngest) ingest(msgs []message) {
	for i, m := range msgs {
		u.append(i%u.streams, m)
	}
}

func (u *unsortedIngest) append(stream int, m message) {
	side := m.side
	blk := u.open[side][stream]
	newStretch := true
	for _, rec := range m.records {
		enc := record.Append(nil, record.Hash(rec.GetKey()), side, rec.GetKey(), rec.GetValue())
		need := len(enc) + entryBytes
		if blk == nil || blk.used+need > blk.size {
			if blk != nil && blk.used > 0 {
				u.full[side] = append(u.full[side], blk)
			}
			// A record too large for a block of the usual size takes a
			// block of its own size, as Append gives it.
			blk = &simBlock{size: max(u.blockSize, (need+15)&^15)}
			newStretch = true
		}
		if newStretch {
			u.ticket++
			blk.stretches = append(blk.stretches, simStretch{ticket: u.ticket})
			newStretch = false
		}
		st := &blk.stretches[len(blk.stretches)-1]
		st.recs = append(st.recs, enc)
		blk.used += need
		u.held[side] += int64(need)
		u.r.mu.Lock()
		u.r.totals[side].Records++
		if len(rec.GetKey()) == 0 {
			u.r.totals[side].empty++
		}
		u.r.mu.Unlock()
	}
	u.open[side][stream] = blk
	if u.held[side] >= u.spillAt {
		u.spill(side)
	}
}

// spill writes every block of side as one unsorted file.
func (u *unsortedIngest) spill(side record.Side) {
	t := u.t
	t.Helper()
	blocks := slices.Clone(u.full[side])
	for _, b := range u.open[side] {
		if b != nil && b.used > 0 {
			blocks = append(blocks, b)
		}
	}
	u.full[side], u.held[side] = nil, 0
	clear(u.open[side])
	if len(blocks) == 0 {
		return
	}
	u.rng.Shuffle(len(blocks), func(i, j int) { blocks[i], blocks[j] = blocks[j], blocks[i] })
	var raw int64
	stretches := 0
	for _, b := range blocks {
		raw += int64(b.used - entryBytes*countRecords(b))
		stretches += len(b.stretches)
	}
	f, _, _, err := u.e.m.spill.WriteUnsorted(u.r.dir, u.r.dacct, side, raw, len(blocks), stretches, u.r.rec.IO(metrics.PhaseIngest),
		func(w *spill.UnsortedWriter) error {
			for _, b := range blocks {
				w.Block()
				for _, s := range b.stretches {
					n := 0
					for _, rec := range s.recs {
						n += len(rec)
					}
					w.Stretch(s.ticket, n)
					for _, rec := range s.recs {
						w.Add(rec)
					}
				}
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if err := u.r.acct.Reserve(f.Mem()); err != nil {
		t.Fatal(err)
	}
	sm(u.r).AddUnsorted(f)
	u.files = append(u.files, f)
}

func countRecords(b *simBlock) int {
	n := 0
	for _, s := range b.stretches {
		n += len(s.recs)
	}
	return n
}

// fallBack writes what both sides still hold: the run falls back to
// sort_merge, and every later record goes to its Store.
func (u *unsortedIngest) fallBack() {
	u.spill(record.Left)
	u.spill(record.Right)
}

func unsortedBytes(files []*spill.Unsorted) int64 {
	var n int64
	for _, f := range files {
		n += f.Bytes
	}
	return n
}

// skewed returns n records of both sides with duplicate keys, a hot key on
// both sides, and empty keys, with values of up to 200 bytes.
func skewed(rng *rand.Rand, n int) []oracle.Record {
	out := make([]oracle.Record, n)
	side := oracle.Left
	for i := range out {
		if rng.IntN(30) == 0 {
			side = 1 - side
		}
		var key []byte
		switch k := rng.IntN(100); {
		case k < 5: // empty
		case k < 6:
			key = []byte("hot")
		default:
			key = fmt.Appendf(nil, "key-%d", rng.IntN(n/3+1))
		}
		out[i] = oracle.Record{Side: side, Key: key, Value: make([]byte, rng.IntN(200))}
		for j := range out[i].Value {
			out[i].Value[j] = byte(rng.Uint32())
		}
	}
	return out
}

// checkUnsortedFiles checks that the run's directory holds its files and
// the unsorted files it has still to convert, and the disk account the
// bytes they take, and other bytes besides.
func (e *env) checkUnsortedFiles(t *testing.T, r *Run, other int64) {
	t.Helper()
	files, unsorted := sm(r).Files(), sm(r).Unsorted()
	if names := runFileNames(t, r.dir.Path()); len(names) != len(files)+len(unsorted) {
		t.Errorf("%d files in the directory, the run has %d and %d unsorted", len(names), len(files), len(unsorted))
	}
	size := unsortedBytes(unsorted)
	for _, f := range files {
		size += f.Bytes
	}
	if e.disk.Used() != size+other {
		t.Errorf("%d bytes on disk, the run's files have %d", e.disk.Used()-other, size)
	}
}

// TestConvert_joins_like_the_oracle writes records as a hash run's Ingest
// would, as unsorted files of each side, with each codec, and seals the run
// as sort_merge: Seal converts the files to sorted runs, and a Classify
// gives the oracle's results, each key's values in ingest order. With
// "after", more records are ingested once the run has fallen back, which
// sort_merge spills as sorted runs of its own: the converted runs go ahead
// of them.
func TestConvert_joins_like_the_oracle(t *testing.T) {
	for _, codec := range []spill.Codec{spill.None, spill.S2, spill.Zstd} {
		for _, after := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/after=%v", codec, after), func(t *testing.T) {
				// Six budgets of records, in files of a quarter of one, two
				// thirds of them before the fallback. zstd's budget is larger,
				// so its run is smaller against it: two budgets, in files of an
				// eighth, a third before.
				limit, budgets, spillAt, before := int64(512<<10), int64(6), int64(4), 2.0/3
				if codec == spill.Zstd {
					limit, budgets, spillAt, before = codec.MinLimit(), 2, 8, 1.0/3
				}
				e := newEnvOn(t, limit, 1<<30, codec, nil)
				_, r := e.create(t)
				records := skewed(rand.New(rand.NewPCG(5, 5)), int(budgets*limit/120))
				msgs, _ := messages(records, 50)
				cut := len(msgs)
				if after {
					cut = int(float64(len(msgs)) * before)
				}
				u := newUnsortedIngest(t, e, r, 3, limit/spillAt, 7)
				u.ingest(msgs[:cut])
				u.fallBack()
				if len(u.files) < 4 {
					t.Fatalf("%d unsorted files; the test needs several of each side", len(u.files))
				}
				if err := ingestStreams(r, 2, msgs[cut:]); err != nil {
					t.Fatal(err)
				}
				own := len(sm(r).Files())
				if after && own == 0 {
					t.Fatal("the records ingested after the fallback didn't spill; the test needs sorted runs after the unsorted files")
				}
				e.checkUnsortedFiles(t, r, 0)

				sealed, err := r.Seal()
				if err != nil {
					t.Fatal(err)
				}
				if n := len(sm(r).Unsorted()); n != 0 {
					t.Errorf("%d unsorted files left after Seal", n)
				}
				files := sm(r).Files()
				converted := sm(r).Converted()
				if converted == 0 || len(files) < converted+own {
					t.Errorf("%d files after Seal, %d of them converted runs; want converted runs ahead of the run's %d own", len(files), converted, own)
				}
				e.checkUnsortedFiles(t, r, 0)
				if got := sealed.GetLeft().GetRecords() + sealed.GetRight().GetRecords(); got != uint64(len(records)) {
					t.Errorf("sealed %d records, ingested %d", got, len(records))
				}
				got, err := classifyRun(r)
				if err != nil {
					t.Fatal(err)
				}
				if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
					t.Fatal(d)
				}
				t.Logf("%d unsorted files and %d sorted runs sealed as %d files, %d of them converted", len(u.files), own, len(files), converted)
			})
		}
	}
}

// TestConvert_property_tiny_budgets_match_the_oracle draws records, with
// duplicates, a hot key and empty keys, writes a part of them as unsorted
// files, ingests the rest into the run that fell back, and seals it under
// a tiny budget: the results are the oracle's, or HOT_KEY for the first
// hot key in the plan.
func TestConvert_property_tiny_budgets_match_the_oracle(t *testing.T) {
	var examples, hot int
	rapid.Check(t, func(rt *rapid.T) {
		examples++
		records := genRecords(rt)
		limit := rapid.Int64Range(128<<10, 512<<10).Draw(rt, "budget")
		e := newEnvOn(t, limit, 1<<30, testCodec, nil)
		_, r := e.create(t)
		msgs, _ := messages(records, rapid.IntRange(1, 60).Draw(rt, "per message"))
		cut := rapid.IntRange(0, len(msgs)).Draw(rt, "fallback")
		streams := rapid.IntRange(1, 3).Draw(rt, "streams")
		spillAt := rapid.Int64Range(4<<10, limit/2).Draw(rt, "spill at")
		u := newUnsortedIngest(t, e, r, streams, spillAt, rapid.Uint64().Draw(rt, "seed"))
		u.ingest(msgs[:cut])
		u.fallBack()
		if err := ingestStreams(r, streams, msgs[cut:]); err != nil {
			rt.Fatal(err)
		}
		if _, err := r.Seal(); err != nil {
			rt.Fatal(err)
		}
		if n := len(sm(r).Unsorted()); n != 0 {
			rt.Fatalf("%d unsorted files left after Seal", n)
		}
		want := oracle.Classify(records)
		maxMatch := join.MaxMatch(e.pool.Limit(), r.joinOptions(join.Filter{}, [2]uint64{}))
		got, err := classifyRun(r)
		if hk := firstHotKey(want, maxMatch); hk != nil {
			hot++
			he, ok := errors.AsType[*join.HotKeyError](err)
			if !ok || !bytes.Equal(he.Key, hk.GetKey()) || he.Left != uint64(len(hk.GetLeft())) || he.Right != uint64(len(hk.GetRight())) {
				rt.Fatalf("Classify: %v, want HOT_KEY for %q with %d and %d records", err, hk.GetKey(), len(hk.GetLeft()), len(hk.GetRight()))
			}
			return
		}
		if err != nil {
			rt.Fatal(err)
		}
		if d := oracle.DiffOrdered(want, got); d != "" {
			rt.Fatal(d)
		}
	})
	if hot == examples {
		t.Errorf("every one of %d examples had a hot key; want some without", examples)
	}
}

// removeHook is a humus.FS that calls fn after each run file it removes.
type removeHook struct {
	humus.FS
	mu sync.Mutex
	fn func(name string)
}

func (h *removeHook) Remove(name string) error {
	err := h.FS.Remove(name)
	h.mu.Lock()
	fn := h.fn
	h.mu.Unlock()
	if err == nil && fn != nil && isRunFile(name) {
		fn(name)
	}
	return err
}

func (h *removeHook) set(fn func(name string)) {
	h.mu.Lock()
	h.fn = fn
	h.mu.Unlock()
}

// TestConvert_that_fails_partway_can_be_called_again makes a Seal's
// conversion fail partway: on the pool, when other memory leaves it room
// for the small files but not the last, large one; and on the disk limit,
// when another run takes the disk the first file converted frees. The
// failed Seal leaves the run OPEN with every record, part converted. It
// takes more records, and once there is room, Seal carries on from there,
// and the run joins like the oracle, each key's values in ingest order
// (v1 §10).
func TestConvert_that_fails_partway_can_be_called_again(t *testing.T) {
	for _, short := range []string{"pool", "disk"} {
		t.Run(short, func(t *testing.T) {
			const limit = 512 << 10
			hook := &removeHook{}
			e := newEnvOn(t, limit, 1<<30, testCodec, func(fsys humus.FS) humus.FS { hook.FS = fsys; return hook })
			_, r := e.create(t)
			records := skewed(rand.New(rand.NewPCG(3, 3)), 9000)
			msgs, _ := messages(records, 50)
			// Two thirds before the fallback, the rest ingested between
			// the failed Seal and the next.
			late := len(msgs) * 2 / 3
			u := newUnsortedIngest(t, e, r, 2, limit/8, 3)
			// Small files, then one large file of each side.
			cut := late * 3 / 5
			u.ingest(msgs[:cut])
			u.spillAt = 1 << 40
			u.ingest(msgs[cut:late])
			u.fallBack()
			before := len(u.files)
			var largest int64
			for _, f := range u.files[before-2:] {
				largest = max(largest, f.Raw+f.Records*entryBytes)
			}

			var filler int64
			var want error
			switch short {
			case "pool":
				// Room for a small file's blocks and the read buffer, not for
				// the large file's.
				filler = e.pool.Limit() - e.pool.Used() + e.pool.Idle() - largest*3/4
				if err := e.pool.Reserve(filler); err != nil {
					t.Fatal(err)
				}
				want = mem.ErrExhausted
			case "disk":
				// Once the conversion begins, another run takes every byte
				// of disk left, and the disk each file converted frees.
				hook.set(func(string) {
					n := e.disk.Limit() - e.disk.Used()
					if err := e.disk.Reserve(n); err != nil {
						t.Error(err)
					}
					filler += n
				})
				want = spill.ErrDiskExhausted
			}
			if _, err := r.Seal(); !errors.Is(err, want) {
				t.Fatalf("Seal: %v, want %v", err, want)
			}
			left := len(sm(r).Unsorted())
			if left == 0 || left == before {
				t.Fatalf("%d of %d unsorted files left after the failed Seal; want it to fail partway", left, before)
			}
			other := int64(0)
			if short == "disk" {
				other = filler
			}
			e.checkUnsortedFiles(t, r, other)
			if _, err := classifyRun(r); reason(err) != vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE {
				t.Errorf("Classify after a failed Seal: %v, want the run not sealed", err)
			}

			switch short {
			case "pool":
				e.pool.Release(filler)
			case "disk":
				hook.set(nil)
				e.disk.Release(filler)
			}
			// The run is OPEN again: it takes more records, which go after
			// those of the unsorted files, converted or not.
			if err := ingestStreams(r, 2, msgs[late:]); err != nil {
				t.Fatalf("Ingest after the failed Seal: %v", err)
			}
			sealed, err := r.Seal()
			if err != nil {
				t.Fatalf("Seal once there is room: %v", err)
			}
			if n := len(sm(r).Unsorted()); n != 0 {
				t.Errorf("%d unsorted files left after the second Seal", n)
			}
			if got := sealed.GetLeft().GetRecords() + sealed.GetRight().GetRecords(); got != uint64(len(records)) {
				t.Errorf("sealed %d records, ingested %d", got, len(records))
			}
			e.checkUnsortedFiles(t, r, 0)
			got, err := classifyRun(r)
			if err != nil {
				t.Fatal(err)
			}
			if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
				t.Fatal(d)
			}
			t.Logf("%d of %d unsorted files left when the first Seal failed", left, before)
		})
	}
}

// TestConvert_peak_disk_stays_within_one_file_and_one_budget converts
// unsorted files of four budgets: removing each file once it is read, the
// conversion takes at most one file and one budget of disk beyond what the
// run's files took when Seal began.
func TestConvert_peak_disk_stays_within_one_file_and_one_budget(t *testing.T) {
	for _, codec := range []spill.Codec{spill.None, spill.S2} {
		t.Run(codec.String(), func(t *testing.T) {
			const limit = 512 << 10
			e := newEnvOn(t, limit, 1<<30, codec, nil)
			_, r := e.create(t)
			records := skewed(rand.New(rand.NewPCG(4, 4)), 4*limit/100)
			msgs, _ := messages(records, 50)
			u := newUnsortedIngest(t, e, r, 2, limit/3, 4)
			u.ingest(msgs)
			u.fallBack()
			files := e.disk.Used()
			var largest int64
			for _, f := range u.files {
				largest = max(largest, f.Bytes)
			}
			e.disk.TakePeak()
			if _, err := r.Seal(); err != nil {
				t.Fatal(err)
			}
			peak := e.disk.TakePeak()
			budget := e.m.spill.Format().MaxBytes(e.pool.Limit())
			if peak > files+largest+budget {
				t.Errorf("conversion's disk peaked at %d bytes, more than the %d of the run's files, one file of %d and one budget of %d",
					peak, files, largest, budget)
			}
			if files < 3*(largest+budget) {
				t.Errorf("unsorted files of %d bytes, the largest %d: the test needs files of several budgets", files, largest)
			}
			got, err := classifyRun(r)
			if err != nil {
				t.Fatal(err)
			}
			if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
				t.Fatal(d)
			}
			t.Logf("%d bytes of %d unsorted files, the largest %d, converted to %d runs: disk peaked at %d", files, len(u.files), largest, len(sm(r).Files()), peak)
		})
	}
}

// TestConvert_IO_is_the_seal_phases converts unsorted files and checks the
// SealReport's usage: Seal read each unsorted file once, and created the
// converted runs, through the counting layer; the ingest phase read
// nothing.
func TestConvert_IO_is_the_seal_phases(t *testing.T) {
	const limit = 512 << 10
	var fsys *fileLog
	e := newEnvOn(t, limit, 1<<30, testCodec, func(inner humus.FS) humus.FS { fsys = newFileLog(inner); return fsys })
	_, r := e.create(t)
	records := skewed(rand.New(rand.NewPCG(6, 6)), 3*limit/100)
	msgs, _ := messages(records, 50)
	u := newUnsortedIngest(t, e, r, 2, limit/4, 6)
	fsys.setPhase(metrics.PhaseIngest)
	u.ingest(msgs)
	u.fallBack()
	fsys.setPhase(metrics.PhaseSeal)
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if merges := sealed.GetReport().GetDiagnostics()["sort_merge.seal_merges"]; merges != 0 {
		t.Fatalf("Seal merged %v times; the test needs it to only convert", merges)
	}
	seal, ingest := sealed.GetReport().GetSeal(), sealed.GetReport().GetIngest()
	if want := uint64(unsortedBytes(u.files)); seal.GetRead().GetBytes() != want {
		t.Errorf("Seal read %d bytes, want the %d of the unsorted files", seal.GetRead().GetBytes(), want)
	}
	if seal.GetRead().GetSequentialOperations() != seal.GetRead().GetOperations() || seal.GetRead().GetOperations() == 0 {
		t.Errorf("Seal read in %d calls, %d of them sequential; want each file read in order", seal.GetRead().GetOperations(), seal.GetRead().GetSequentialOperations())
	}
	if n := len(sm(r).Files()); seal.GetFilesCreated() != uint32(n) || n != sm(r).Converted() || n != len(fsys.created[metrics.PhaseSeal]) {
		t.Errorf("Seal created %d files, wrote %d, and the run has %d, %d of them converted", seal.GetFilesCreated(), len(fsys.created[metrics.PhaseSeal]), n, sm(r).Converted())
	}
	if len(fsys.removed[metrics.PhaseSeal]) != len(u.files) || fsys.opened[metrics.PhaseSeal] != len(u.files) {
		t.Errorf("Seal opened %d files and removed %d, want each of the %d unsorted files once", fsys.opened[metrics.PhaseSeal], len(fsys.removed[metrics.PhaseSeal]), len(u.files))
	}
	if ingest.GetRead().GetBytes() != 0 || ingest.GetFilesCreated() != uint32(len(u.files)) {
		t.Errorf("the ingest phase read %d bytes and created %d files, want none read and the %d unsorted files", ingest.GetRead().GetBytes(), ingest.GetFilesCreated(), len(u.files))
	}
	got, err := classifyRun(r)
	if err != nil {
		t.Fatal(err)
	}
	if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
		t.Fatal(d)
	}
}
