package join

import (
	"fmt"
	"slices"
	"testing"

	"github.com/z5labs/humus/humustest"

	"poc/internal/oracle"
	"poc/internal/spill"
)

// The worked example of docs/design.md, "Compacting run files at Seal":
// a run of ten files under a budget of 256 KiB, with the settings a budget
// that small needs. Every number the example shows is here, and
// TestCompact_the_worked_example_in_design_md fails if Compact would
// choose differently, so that the document can't drift from the code.
const (
	// exampleBudget is the pool's budget, VENN_MEMORY_LIMIT_BYTES.
	exampleBudget = 256 << 10
	// exampleReadBudget is the read budget of one worker: a quarter of the
	// budget, its floor, since the allowance for a worker's largest Match
	// and batch leaves less.
	exampleReadBudget = 64 << 10
	// exampleAllowance is a worker's allowance at the example's settings:
	// twice its largest Match, and its batch's emitter.
	exampleAllowance = 168 << 10
	// exampleMost is the most files one merge reads, and the most Compact
	// leaves: the read budget over 16 KiB buffers.
	exampleMost = 4
)

// exampleFiles are the KiB of the run's files, in ingest order. The run
// shared the pool with others, so its spills vary in size; the last file is
// what Seal wrote.
var exampleFiles = []int{60, 58, 12, 9, 14, 11, 55, 61, 20, 6}

// examplePass is one merge of the example: the KiB of each window of fan
// files in the row before the pass, from file 0; the window merged, from
// file at; and the row after it, in KiB.
type examplePass struct {
	at, fan int
	windows []int
	after   []int
}

var exampleCases = []struct {
	maxJoinFiles int
	target       int
	passes       []examplePass
	// mergeKiB is the KiB the merges wrote, venn.merge_bytes.
	mergeKiB int
	// readBuffer is the read buffer of the Classify that reads what is
	// left, with one worker: a largest Match of 64 KiB allows no more under
	// this budget.
	readBuffer int
}{
	{
		maxJoinFiles: 0,
		target:       4,
		passes: []examplePass{
			{at: 2, fan: 4, windows: []int{139, 93, 46, 89, 141, 147, 142}, after: []int{60, 58, 46, 55, 61, 20, 6}},
			{at: 3, fan: 4, windows: []int{219, 220, 182, 142}, after: []int{60, 58, 46, 142}},
		},
		mergeKiB:   188,
		readBuffer: 16 << 10,
	},
	{
		maxJoinFiles: 2,
		target:       2,
		passes: []examplePass{
			{at: 2, fan: 4, windows: []int{139, 93, 46, 89, 141, 147, 142}, after: []int{60, 58, 46, 55, 61, 20, 6}},
			{at: 3, fan: 4, windows: []int{219, 220, 182, 142}, after: []int{60, 58, 46, 142}},
			{at: 0, fan: 3, windows: []int{164, 246}, after: []int{164, 142}},
		},
		mergeKiB:   352,
		readBuffer: 32 << 10,
	},
}

// exampleUncompactedReadBuffer is the read buffer a Classify of the ten
// files would read them with, had Seal merged none.
const exampleUncompactedReadBuffer = 4 << 10

// exampleDefaultMost is the default target under a budget of 128 MiB, at
// the sidecar's defaults: why the example's budget is so small.
const exampleDefaultMost = 4096

// exampleOptions are the example's settings: VENN_JOIN_PARALLELISM 4, the
// default, VENN_OUTPUT_BATCH_BYTES 16 KiB and VENN_MAX_MATCH_BYTES 64 KiB.
// The defaults' batch of 1 MiB doesn't fit a budget of 256 KiB.
func exampleOptions(e *env, maxJoinFiles int) Options {
	opts := e.options(4, 16<<10)
	opts.MaxMatchBytes = 64 << 10
	opts.MaxJoinFiles = maxJoinFiles
	return opts
}

// exampleRun spills the example's files, each of records of exactly 1 KiB
// in a file without compression, the default, and seals the run.
func exampleRun(t *testing.T) *env {
	t.Helper()
	h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{"data/.keep": nil}))
	e := newEnvAs(h.FS(), h.Path("data"), exampleBudget, spill.None)
	k := 0
	for i, kib := range exampleFiles {
		recs := make([]oracle.Record, kib)
		for j := range recs {
			k++
			// A record of a 7-byte key and a 1006-byte value takes 1 KiB
			// in a file: 11 bytes of header besides.
			v := make([]byte, 1006)
			copy(v, fmt.Appendf(nil, "%06d", k))
			recs[j] = oracle.Record{Side: oracle.Side(k % 2), Key: fmt.Appendf(nil, "key-%03d", k%997), Value: v}
		}
		e.ingest(t, recs, 100)
		if i < len(exampleFiles)-1 {
			e.spillNow(t)
		}
	}
	e.seal(t)
	if got := fileKiB(t, e.buf.Files()); !slices.Equal(got, exampleFiles) {
		t.Fatalf("the run's files are %v KiB, want the example's %v", got, exampleFiles)
	}
	return e
}

// fileKiB returns the sizes of files in KiB, failing if one isn't whole.
func fileKiB(t *testing.T, files []*spill.File) []int {
	t.Helper()
	out := make([]int, len(files))
	for i, f := range files {
		if f.Bytes%1024 != 0 {
			t.Fatalf("file %d is %d bytes, not a whole number of KiB", i, f.Bytes)
		}
		out[i] = int(f.Bytes / 1024)
	}
	return out
}

// passFiles is envFiles, telling each merge's pass to pass as Compact
// removes the files it merged, by then replaced in the run.
type passFiles struct {
	envFiles
	pass func(merged []*spill.File)
}

func (f passFiles) Remove(files []*spill.File) {
	f.envFiles.Remove(files)
	f.pass(files)
}

// TestCompact_the_worked_example_in_design_md backs the worked example of
// docs/design.md, "Compacting run files at Seal": the read budget, the
// default target, each pass's windows and the one merged, the files after
// it, the bytes the merges wrote, and the read buffers of the Classify that
// follows, at max_join_files 0 and 2.
func TestCompact_the_worked_example_in_design_md(t *testing.T) {
	t.Run("at 128 MiB", func(t *testing.T) {
		// VENN_JOIN_PARALLELISM 4, VENN_OUTPUT_BATCH_BYTES 1 MiB and
		// VENN_MAX_MATCH_BYTES 3 MiB, with nothing else in the pool.
		const limit = 128 << 20
		opts := Options{OutputBatchBytes: 1 << 20, Parallelism: 4, MaxMatchBytes: 3 << 20}
		budget := readBudgetOf(limit, limit, 1, MaxMatch(limit, opts), opts.OutputBatchBytes)
		if most := int(budget / mergeReadBuf); most != exampleDefaultMost {
			t.Errorf("most %d under 128 MiB at the defaults, want the example's %d", most, exampleDefaultMost)
		}
	})
	t.Run("uncompacted", func(t *testing.T) {
		e := exampleRun(t)
		opts := exampleOptions(e, 0)
		budget := readBudget(e.pool, 1, MaxMatch(e.pool.Limit(), opts), opts.OutputBatchBytes)
		if a := workerBytes(MaxMatch(e.pool.Limit(), opts), opts.OutputBatchBytes); a != exampleAllowance {
			t.Errorf("a worker's allowance %d bytes, want the example's %d", a, exampleAllowance)
		}
		if budget != exampleReadBudget {
			t.Errorf("read budget of one worker %d bytes, want the example's %d", budget, exampleReadBudget)
		}
		if most := int(budget / int64(mergeBuffer(e.buf.Files()))); most != exampleMost {
			t.Errorf("most %d, want the example's %d", most, exampleMost)
		}
		batches, st, err := e.join(t.Context(), opts)
		if err != nil {
			t.Fatal(err)
		}
		if d := oracle.DiffOrdered(oracle.Classify(e.recs), results(batches)); d != "" {
			t.Fatal(d)
		}
		if st.Workers != 1 || st.ReadBuffer != exampleUncompactedReadBuffer {
			t.Errorf("the ten files read by %d workers with buffers of %d bytes, want the example's 1 and %d", st.Workers, st.ReadBuffer, exampleUncompactedReadBuffer)
		}
	})
	for _, c := range exampleCases {
		t.Run(fmt.Sprintf("max_join_files %d", c.maxJoinFiles), func(t *testing.T) {
			e := exampleRun(t)
			opts := exampleOptions(e, c.maxJoinFiles)
			before := e.buf.Files()
			var got []examplePass
			files := passFiles{envFiles{e}, func(merged []*spill.File) {
				fan, row := len(merged), fileKiB(t, before)
				var windows []int
				for i := 0; i+fan <= len(row); i++ {
					var sum int
					for _, kib := range row[i : i+fan] {
						sum += kib
					}
					windows = append(windows, sum)
				}
				got = append(got, examplePass{at: slices.Index(before, merged[0]), fan: fan, windows: windows, after: fileKiB(t, e.buf.Files())})
				before = e.buf.Files()
			}}
			st, err := Compact(t.Context(), e.pool, e.fsys, e.buf, files, opts)
			if err != nil {
				t.Fatal(err)
			}
			for i, p := range got {
				t.Logf("pass %d: files %d to %d merged, leaving %v KiB", i+1, p.at, p.at+p.fan-1, p.after)
			}
			if !slices.EqualFunc(got, c.passes, func(a, b examplePass) bool {
				return a.at == b.at && a.fan == b.fan && slices.Equal(a.windows, b.windows) && slices.Equal(a.after, b.after)
			}) {
				t.Errorf("passes %+v, want the example's %+v", got, c.passes)
			}
			if n := len(e.buf.Files()); n != c.target || st.Merges != len(c.passes) || st.Skipped {
				t.Errorf("%d files left after %d merges (skipped: %v), want the example's %d after %d", n, st.Merges, st.Skipped, c.target, len(c.passes))
			}
			if st.Bytes != int64(c.mergeKiB)<<10 {
				t.Errorf("the merges wrote %d bytes, want the example's %d KiB", st.Bytes, c.mergeKiB)
			}
			batches, js, err := e.join(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			if d := oracle.DiffOrdered(oracle.Classify(e.recs), results(batches)); d != "" {
				t.Fatal(d)
			}
			if js.Workers != 1 || js.ReadBuffer != c.readBuffer {
				t.Errorf("the files left read by %d workers with buffers of %d bytes, want the example's 1 and %d", js.Workers, js.ReadBuffer, c.readBuffer)
			}
		})
	}
}
