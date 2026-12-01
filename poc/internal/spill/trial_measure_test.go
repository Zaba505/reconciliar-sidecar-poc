//go:build unix

package spill

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"poc/e2e/gen"
	"poc/e2e/harness"
	"poc/internal/merge"
	"poc/internal/record"
)

// sliceSource is a sorted slice of records in memory, as a merge.Source:
// a block of a run's buffer, as a spill merges it.
type sliceSource struct {
	recs [][]byte
	i    int
	ord  uint64
}

func (s *sliceSource) Peek() (uint64, bool) {
	if s.i >= len(s.recs) {
		return 0, false
	}
	h, _ := record.ParseHeader(s.recs[s.i])
	return h.Hash, true
}

func (s *sliceSource) Head() []byte {
	if s.i >= len(s.recs) {
		return nil
	}
	return s.recs[s.i]
}

func (s *sliceSource) Ord() uint64            { return s.ord }
func (s *sliceSource) Next() error            { s.i++; return nil }
func (s *sliceSource) Pos() int64             { return int64(s.i) }
func (s *sliceSource) Rewind(pos int64) error { s.i = int(pos); return nil }
func (s *sliceSource) ReadValue(dst []byte) error {
	h, _ := record.ParseHeader(s.recs[s.i])
	copy(dst, s.recs[s.i][h.Len+h.KeyLen:])
	return nil
}

// cpuTime returns the process's user and system time so far.
func cpuTime() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// TestTrial_measure spills realistic records without a codec, as a spill
// does: a merge of sorted blocks in memory, copied through the real
// writer. It alternates spills with the codec trial and without it, in
// turn first and second, collecting the garbage before each, and
// logs what the trial costs as a share of a spill's CPU, two ways: the
// time the trial's encoders took, which the writer counts, over a spill's
// CPU without the trial; and the difference in CPU between the two. It
// runs only when VENN_TRIAL_BENCH_MIB is set:
//
//   - VENN_TRIAL_BENCH_MIB: MiB of key and value bytes, both sides, per
//     spill.
//   - VENN_TRIAL_BENCH_DATA: left/right profiles and the encoding, as
//     Payment/BankLine/protobuf, the default.
//   - VENN_TRIAL_BENCH_LIMIT_MIB: the budget, which sets the blocks and
//     whether zstd is tried: 128, the default, makes blocks of 32 KiB.
//   - VENN_TRIAL_BENCH_REPS: spills of each kind, 10 by default.
func TestTrial_measure(t *testing.T) {
	mib, _ := strconv.Atoi(os.Getenv("VENN_TRIAL_BENCH_MIB"))
	if mib <= 0 {
		t.Skip("set VENN_TRIAL_BENCH_MIB to the MiB of records per spill")
	}
	limitMiB, _ := strconv.Atoi(cmp.Or(os.Getenv("VENN_TRIAL_BENCH_LIMIT_MIB"), "128"))
	reps, _ := strconv.Atoi(cmp.Or(os.Getenv("VENN_TRIAL_BENCH_REPS"), "10"))
	data := strings.Split(cmp.Or(os.Getenv("VENN_TRIAL_BENCH_DATA"), "Payment/BankLine/protobuf"), "/")
	enc, err := gen.ParseEncoding(data[2])
	if err != nil {
		t.Fatal(err)
	}
	cfg := gen.Config{
		Seed:      20,
		Left:      gen.Values{Schema: gen.Profile(data[0]), Encoding: enc},
		Right:     gen.Values{Schema: gen.Profile(data[1]), Encoding: enc},
		Mix:       gen.Typical,
		KeyFormat: gen.RFKeys,
	}
	cfg.Keys = cfg.KeysFor(int64(mib) << 20)
	// The records in blocks of 1 MiB, each sorted, as a run's buffer holds
	// them when it spills.
	var blocks [][][]byte
	var cur [][]byte
	var size, raw int
	for r := range cfg.Records(0, 1) {
		side := record.Left
		if r.Side != harness.Left {
			side = record.Right
		}
		rec := record.Append(nil, record.Hash(r.Key), side, r.Key, r.Value)
		cur = append(cur, rec)
		size += len(rec)
		raw += len(rec)
		if size >= 1<<20 {
			blocks, cur, size = append(blocks, cur), nil, 0
		}
	}
	if len(cur) > 0 {
		blocks = append(blocks, cur)
	}
	for _, b := range blocks {
		slices.SortStableFunc(b, record.Compare)
	}

	limit := int64(limitMiB) << 20
	trial := NewTrial(limit)
	fsys, dir := newHost(t)
	buf := AlignedBuffer(1 << 20)
	spillOnce := func(i int, tr *Trial) (cpu, wall time.Duration, io IO) {
		srcs := make([]merge.Source, len(blocks))
		for j, b := range blocks {
			srcs[j] = &sliceSource{recs: b, ord: uint64(j)}
		}
		m := merge.New(srcs)
		cpu0, start := cpuTime(), time.Now()
		m.Init()
		w, err := Create(fsys, filepath.Join(dir, fmt.Sprintf("%d.run", i)), buf, nil)
		if err != nil {
			t.Fatal(err)
		}
		var s sink
		w.CountTo(&s)
		if tr != nil {
			w.Try(tr)
		}
		if err := Copy(context.Background(), w, m); err != nil {
			t.Fatal(err)
		}
		f, err := w.Finish()
		if err != nil {
			t.Fatal(err)
		}
		cpu, wall = cpuTime()-cpu0, time.Since(start)
		_ = os.Remove(f.Path)
		return cpu, wall, s.io
	}

	var plainCPU, trialCPU, plainWall, trialWall []time.Duration
	var encode [2]time.Duration
	var in, out [2]uint64
	spillOnce(-1, trial) // warm up
	for i := range 2 * reps {
		// Alternate which kind goes first, so that neither always pays for
		// the garbage or the caches the other left; and collect the garbage
		// before each, so that neither pays for the setup's.
		tried := i%2 == (i/2)%2
		var tr *Trial
		if tried {
			tr = trial
		}
		runtime.GC()
		cpu, wall, io := spillOnce(i, tr)
		if !tried {
			plainCPU, plainWall = append(plainCPU, cpu), append(plainWall, wall)
			continue
		}
		trialCPU, trialWall = append(trialCPU, cpu), append(trialWall, wall)
		for c := range encode {
			encode[c] += time.Duration(io.CodecNanos[c][1][Encode])
			in[c] += io.CodecBytes[c][1][CodecIn]
			out[c] += io.CodecBytes[c][1][CodecOut]
		}
	}
	median := func(d []time.Duration) time.Duration {
		d = slices.Clone(d)
		slices.Sort(d)
		return d[len(d)/2]
	}
	plain, tried := median(plainCPU), median(trialCPU)
	perSpill := (encode[0] + encode[1]) / time.Duration(reps)
	rows := []string{
		"| | Without the trial | With it |",
		"|---|---|---|",
		fmt.Sprintf("| Spill CPU, median | %v | %v |", plain.Round(time.Millisecond), tried.Round(time.Millisecond)),
		fmt.Sprintf("| Spill wall time, median | %v | %v |", median(plainWall).Round(time.Millisecond), median(trialWall).Round(time.Millisecond)),
	}
	t.Logf("%s, %d MiB of records per spill in %d blocks of 1 MiB, budget %d MiB (trial blocks of %d KiB, zstd %v), %d spills of each:\n%s",
		strings.Join(data, "/"), raw>>20, len(blocks), limitMiB, FormatFor(S2, limit).Block>>10, trial.Zstd(), reps, strings.Join(rows, "\n"))
	t.Logf("trial's encoders, per spill: s2 %v, zstd %v; %.2f%% of a spill's CPU without the trial",
		(encode[0] / time.Duration(reps)).Round(time.Microsecond), (encode[1] / time.Duration(reps)).Round(time.Microsecond), 100*perSpill.Seconds()/plain.Seconds())
	t.Logf("difference in median CPU: %.2f%%", 100*(tried-plain).Seconds()/plain.Seconds())
	for c, name := range []string{"s2", "zstd"} {
		if in[c] > 0 {
			t.Logf("%s's trial: %.4f of the records encoded, out/in %.3f", name, float64(in[c])/float64(reps)/float64(raw), float64(out[c])/float64(in[c]))
		}
	}
}
