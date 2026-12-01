package run

import (
	"log/slog"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/z5labs/humus"
	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/buffer"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/metrics/metricstest"
	"poc/internal/spill"
)

// fileLog is a humus.FS that logs, by the phase a test says it is in,
// every run file created, opened and removed, and the size of each file it
// removes: what the run's IO metrics should count, seen from outside the
// counting layer.
type fileLog struct {
	humus.FS

	mu      sync.Mutex
	phase   string
	created map[string][]string // by phase
	opened  map[string]int
	removed map[string][]string
	sizes   map[string]int64 // of the files removed, when they were
}

func newFileLog(fsys humus.FS) *fileLog {
	return &fileLog{FS: fsys, created: map[string][]string{}, opened: map[string]int{}, removed: map[string][]string{}, sizes: map[string]int64{}}
}

func (l *fileLog) setPhase(p string) {
	l.mu.Lock()
	l.phase = p
	l.mu.Unlock()
}

func isRunFile(name string) bool { return strings.HasSuffix(name, ".run") }

func (l *fileLog) OpenFile(name string, flag int, perm os.FileMode) (*os.File, error) {
	f, err := l.FS.OpenFile(name, flag, perm)
	if err == nil && isRunFile(name) && flag&os.O_CREATE != 0 {
		l.mu.Lock()
		l.created[l.phase] = append(l.created[l.phase], name)
		l.mu.Unlock()
	}
	return f, err
}

func (l *fileLog) Open(name string) (*os.File, error) {
	f, err := l.FS.Open(name)
	if err == nil && isRunFile(name) {
		l.mu.Lock()
		l.opened[l.phase]++
		l.mu.Unlock()
	}
	return f, err
}

func (l *fileLog) Remove(name string) error {
	st, serr := os.Stat(name)
	err := l.FS.Remove(name)
	if err == nil && isRunFile(name) {
		l.mu.Lock()
		l.removed[l.phase] = append(l.removed[l.phase], name)
		if serr == nil {
			l.sizes[name] = st.Size()
		}
		l.mu.Unlock()
	}
	return err
}

// size returns the size of a run file, removed or not.
func (l *fileLog) size(t *testing.T, name string) int64 {
	t.Helper()
	l.mu.Lock()
	n, ok := l.sizes[name]
	l.mu.Unlock()
	if ok {
		return n
	}
	st, err := os.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

// TestIO_of_a_run_that_spilled_merged_and_was_classified ingests far more
// than the budget, so that the run spills, Seal merges its files, and a
// Classify reads them. Each phase's IO, in the metrics and in the reports,
// is what the files the phase created, opened and removed account for:
// each file written once through the spill write buffer, every file read
// once by Seal's merges and once by the Classify. The instruments are
// called per file and per task, never per call.
func TestIO_of_a_run_that_spilled_merged_and_was_classified(t *testing.T) {
	const limit = 512 << 10
	h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{"data/.keep": nil}))
	fsys := newFileLog(h.FS())
	dir, err := spill.ProbeDir(h.FS(), h.Path("data"))
	if err != nil {
		t.Fatal(err)
	}
	pool := mem.NewPool(limit + shapeBytes)
	tel := humustest.NewTelemetry()
	calls := metricstest.Count(meterProvider(t, tel))
	inst, err := metrics.New(calls)
	if err != nil {
		t.Fatal(err)
	}
	logs := &recorder{}
	m, err := NewManager(fsys, pool, spill.NewDisk(fsys, 1<<30), Config{
		DataDir:          h.Path("data"),
		MaxRuns:          3,
		OutputBatchBytes: 4096,
		JoinParallelism:  2,
		SpillCodec:       testCodec,
		Dir:              dir,
		Logger:           slog.New(logs),
		Metrics:          inst,
	})
	if err != nil {
		t.Fatal(err)
	}
	e := &env{host: h, pool: pool, disk: m.disk, m: m}
	_, r := e.create(t)

	fsys.setPhase(metrics.PhaseIngest)
	msgs, _ := messages(randomRecords(rand.New(rand.NewPCG(9, 9)), 100_000, 20_000, 200), 100)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	fsys.setPhase(metrics.PhaseSeal)
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if merges := logs.find("run sealed")[0]["venn.merges"].Int64(); merges == 0 {
		t.Fatal("Seal merged no files; want a run that merges")
	}
	fsys.setPhase(metrics.PhaseClassify)
	_, report, err := classifyReport(t, r, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Every write goes through a buffer of a block, the last of each file
	// padded to a page if it is written directly, and cut back after.
	bufSize := int64(buffer.BlockSize(pool.Limit()) &^ (spill.Align - 1))
	type want struct {
		written, read     int64
		ops               [spill.IOSizes]uint64 // writes per size class
		fs                [spill.FSOps]uint64
		created, allBytes int64
	}
	var wants = map[string]*want{}
	var runWritten, runFiles int64
	for _, phase := range []string{metrics.PhaseIngest, metrics.PhaseSeal, metrics.PhaseClassify} {
		w := &want{}
		wants[phase] = w
		for _, name := range fsys.created[phase] {
			size := fsys.size(t, name)
			if dir.DirectIO && size%spill.Align != 0 {
				w.fs[spill.FSTruncate]++
				size = (size + spill.Align - 1) &^ (spill.Align - 1)
			}
			w.written += size
			w.ops[spill.IOSize(int(bufSize))] += uint64(size / bufSize)
			if rest := size % bufSize; rest > 0 {
				w.ops[spill.IOSize(int(rest))]++
			}
		}
		w.fs[spill.FSCreate] = uint64(len(fsys.created[phase]))
		w.fs[spill.FSOpen] = uint64(fsys.opened[phase])
		w.fs[spill.FSRemove] = uint64(len(fsys.removed[phase]))
		runWritten += w.written
		runFiles += int64(len(fsys.created[phase]))
	}
	// Seal's merges read each file they merged once, and removed it; the
	// Classify reads each file the run is left with once.
	for _, name := range fsys.removed[metrics.PhaseSeal] {
		wants[metrics.PhaseSeal].read += fsys.size(t, name)
	}
	for _, f := range sm(r).Files() {
		wants[metrics.PhaseClassify].read += f.Bytes
	}
	if len(fsys.created[metrics.PhaseIngest]) < 2 || len(fsys.removed[metrics.PhaseSeal]) == 0 || fsys.opened[metrics.PhaseClassify] == 0 {
		t.Fatalf("files created in ingest %d, removed by Seal %d, opened by the Classify %d: want spills, merges and a Classify of files",
			len(fsys.created[metrics.PhaseIngest]), len(fsys.removed[metrics.PhaseSeal]), fsys.opened[metrics.PhaseClassify])
	}

	for _, p := range []string{metrics.PhaseIngest, metrics.PhaseSeal, metrics.PhaseClassify} {
		w := wants[p]
		t.Logf("%s: %d bytes written, %d read; writes by size %v; file operations %v (direct %v, %s)", p, w.written, w.read, w.ops, w.fs, dir.DirectIO, dir.FSType)
	}

	phase := func(p string) attribute.KeyValue { return metrics.PhaseKey.String(p) }
	dirn := func(d string) attribute.KeyValue { return metrics.DirectionKey.String(d) }
	usages := map[string]*vennv1.Usage{
		metrics.PhaseIngest:   sealed.GetReport().GetIngest(),
		metrics.PhaseSeal:     sealed.GetReport().GetSeal(),
		metrics.PhaseClassify: report.GetUsage(),
	}
	for p, w := range wants {
		if got := sum(t, tel, "venn.disk.io", phase(p), dirn(metrics.DirectionWrite)); got != w.written {
			t.Errorf("%s: venn.disk.io{write} = %d, want the %d bytes of the files it created (direct %v)", p, got, w.written, dir.DirectIO)
		}
		if got := sum(t, tel, "venn.disk.io", phase(p), dirn(metrics.DirectionRead)); got != w.read {
			t.Errorf("%s: venn.disk.io{read} = %d, want the %d bytes of the files it read", p, got, w.read)
		}
		for class, n := range w.ops {
			size := metrics.IOSizeKey.String(metrics.IOSizes[class])
			got := sum(t, tel, "venn.disk.operations", phase(p), dirn(metrics.DirectionWrite), size, metrics.PatternKey.String(metrics.PatternSequential))
			if got != int64(n) {
				t.Errorf("%s: venn.disk.operations{write, %s, sequential} = %d, want %d", p, metrics.IOSizes[class], got, n)
			}
		}
		if got := sum(t, tel, "venn.disk.operations", phase(p), dirn(metrics.DirectionWrite), metrics.PatternKey.String(metrics.PatternRandom)); got != 0 {
			t.Errorf("%s: %d random writes, want every write to go on from the last", p, got)
		}
		for op, name := range []string{metrics.FSCreate, metrics.FSOpen, metrics.FSRemove, metrics.FSTruncate} {
			if got := sum(t, tel, "venn.fs.operations", phase(p), metrics.FSOpKey.String(name)); got != int64(w.fs[op]) {
				t.Errorf("%s: venn.fs.operations{%s} = %d, want %d", p, name, got, w.fs[op])
			}
		}
		u := usages[p]
		if u.GetWrite().GetBytes() != uint64(w.written) || u.GetRead().GetBytes() != uint64(w.read) || u.GetFilesCreated() != uint32(w.fs[spill.FSCreate]) {
			t.Errorf("%s: the report's usage %v, want %d bytes written, %d read and %d files created", p, u, w.written, w.read, w.fs[spill.FSCreate])
		}
		reads := sum(t, tel, "venn.disk.operations", phase(p), dirn(metrics.DirectionRead))
		if u.GetRead().GetOperations() != uint64(reads) || u.GetRead().GetSequentialOperations() > uint64(reads) {
			t.Errorf("%s: the report's %d reads, %d sequential, want venn.disk.operations' %d", p, u.GetRead().GetOperations(), u.GetRead().GetSequentialOperations(), reads)
		}
	}
	diag := report.GetDiagnostics()
	if got := report.GetUsage().GetRead(); float64(got.GetOperations()) != diag["sort_merge.reads"] || float64(got.GetBytes()) != diag["sort_merge.bytes_read"] {
		t.Errorf("the Classify's reads %v, want the join's %v reads of %v bytes", got, diag["sort_merge.reads"], diag["sort_merge.bytes_read"])
	}
	if got := floatSum(t, tel, "venn.disk.operation_time", phase(metrics.PhaseClassify), dirn(metrics.DirectionRead)); got <= 0 || !near(got, report.GetUsage().GetRead().GetSeconds()) {
		t.Errorf("venn.disk.operation_time{classify, read} = %v s, want the report's %v, which is more than none", got, report.GetUsage().GetRead().GetSeconds())
	}

	// The Classify read its files with each of its workers.
	streams := histogram(t, tel, "venn.disk.read_streams")
	var classifyStreams []float64
	for _, p := range streams {
		if v, _ := p.Attributes.Value(metrics.PhaseKey); v.AsString() == metrics.PhaseClassify {
			classifyStreams = append(classifyStreams, p.Sum)
		}
	}
	if wantStreams := diag["sort_merge.join_files"] * float64(report.GetWorkers()); len(classifyStreams) != 1 || classifyStreams[0] != wantStreams || wantStreams == 0 {
		t.Errorf("venn.disk.read_streams{classify} %v, want one of the Classify's %v files times its %d workers", classifyStreams, diag["sort_merge.join_files"], report.GetWorkers())
	}

	// The run's end: what every phase wrote, and the files it created.
	var runIO = map[string]float64{}
	for _, p := range histogram(t, tel, "venn.run.io") {
		v, _ := p.Attributes.Value(metrics.DirectionKey)
		runIO[v.AsString()] += p.Sum
	}
	if runIO[metrics.DirectionWrite] != float64(runWritten) {
		t.Errorf("venn.run.io{write} = %v, want the %d bytes of the run's files", runIO[metrics.DirectionWrite], runWritten)
	}
	if want := float64(wants[metrics.PhaseSeal].read + wants[metrics.PhaseClassify].read); runIO[metrics.DirectionRead] != want {
		t.Errorf("venn.run.io{read} = %v, want %v", runIO[metrics.DirectionRead], want)
	}
	if files := histogram(t, tel, "venn.run.files"); len(files) != 1 || files[0].Sum != float64(runFiles) {
		t.Errorf("venn.run.files %v, want the run's %d files", files, runFiles)
	}

	// Flushed per file, merge and task: two directions at most each.
	flushes := runFiles + int64(len(fsys.removed[metrics.PhaseSeal])) + int64(diag["sort_merge.join_tasks"]) + 2
	if n := calls.Of("venn.disk.io"); int64(n) > 2*flushes {
		t.Errorf("venn.disk.io recorded %d times, want at most twice per file, merge and task: %d", n, 2*flushes)
	}
	var ops uint64
	for _, u := range usages {
		ops += u.GetRead().GetOperations() + u.GetWrite().GetOperations()
	}
	if n := calls.Of("venn.disk.operations"); uint64(n) >= ops {
		t.Errorf("venn.disk.operations recorded %d times for %d calls, want fewer: once per file or task", n, ops)
	}
}
