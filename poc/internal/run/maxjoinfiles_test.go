package run

import (
	"errors"
	"log/slog"
	"math/rand/v2"
	"testing"

	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/oracle"
	"poc/internal/spill"
)

// sortMergeWith returns sort_merge with max_join_files n.
func sortMergeWith(n uint32) *vennv1.JoinAlgorithm {
	return &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: &vennv1.SortMerge{MaxJoinFiles: n}}}
}

// createWith creates a run of sort_merge with max_join_files n, and checks
// that Create reports the value resolved.
func (e *env) createWith(t *testing.T, n uint32) (string, *Run) {
	t.Helper()
	id, resolved, err := e.m.Create(sortMergeWith(n), "")
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(resolved, sortMergeWith(n)) || resolved.GetSortMerge() == nil {
		t.Errorf("Create with max_join_files %d resolved %v", n, resolved)
	}
	r, err := e.m.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return id, r
}

// checkFiles checks that the run's directory holds its files, and the disk
// account the bytes they take, and other bytes besides.
func (e *env) checkFiles(t *testing.T, r *Run, other int64) {
	t.Helper()
	files := sm(r).Files()
	if names := runFileNames(t, r.dir.Path()); len(names) != len(files) {
		t.Errorf("%d files in the directory, the run has %d", len(names), len(files))
	}
	var size int64
	for _, f := range files {
		size += f.Bytes
	}
	if e.disk.Used() != size+other {
		t.Errorf("%d bytes on disk, the run's files have %d", e.disk.Used()-other, size)
	}
}

// TestRun_Seal_merges_down_to_max_join_files seals the same records, spilled
// to many files, with max_join_files 0 and 4: with 4, Seal merges more of
// the data, to at most 4 files, and a Classify of the run plans more workers
// or larger read buffers. SealRun reports the setting and its merges. A
// merge can read more files at once than 0's need, so the count of merges
// needn't grow, but the bytes they write do.
func TestRun_Seal_merges_down_to_max_join_files(t *testing.T) {
	e := newEnv(t, 512<<10)
	e.m.cfg.JoinParallelism = 4
	logs := &recorder{}
	e.m.log = slog.New(logs)
	msgs, records := messages(randomRecords(rand.New(rand.NewPCG(9, 9)), 100_000, 20_000, 200), 100)
	want := oracle.Classify(records)

	type outcome struct {
		spilled, files     int
		merges             float64
		mergeBytes         int64
		workers, readBytes int64
	}
	seal := func(n uint32) outcome {
		id, r := e.createWith(t, n)
		if err := ingestStreams(r, 2, msgs); err != nil {
			t.Fatal(err)
		}
		spilled := len(sm(r).Files())
		sealed, err := r.Seal()
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(sealed.GetJoinAlgorithm(), sortMergeWith(n)) {
			t.Errorf("SealRun with max_join_files %d reports %v", n, sealed.GetJoinAlgorithm())
		}
		e.checkFiles(t, r, 0)
		got, err := classifyRun(r)
		if err != nil {
			t.Fatal(err)
		}
		if d := oracle.Diff(want, got); d != "" {
			t.Fatalf("max_join_files %d: %s", n, d)
		}
		finished := logs.find("classify finished")
		last := finished[len(finished)-1]
		sealedLogs := logs.find("run sealed")
		o := outcome{
			spilled:    spilled,
			files:      len(sm(r).Files()),
			merges:     sealed.GetReport().GetDiagnostics()["sort_merge.seal_merges"],
			mergeBytes: sealedLogs[len(sealedLogs)-1]["venn.merge_bytes"].Int64(),
			workers:    last["venn.join_workers"].Int64(),
			readBytes:  last["venn.join_read_buffer_bytes"].Int64(),
		}
		if logged := sealedLogs[len(sealedLogs)-1]["venn.merges"].Int64(); float64(logged) != o.merges {
			t.Errorf("run sealed logs %d merges, the SealReport's diagnostics %v", logged, o.merges)
		}
		if err := e.m.Delete(id); err != nil {
			t.Fatal(err)
		}
		t.Logf("max_join_files %d: %d files merged to %d in %v merges of %d bytes; %d workers with read buffers of %d bytes",
			n, o.spilled, o.files, o.merges, o.mergeBytes, o.workers, o.readBytes)
		return o
	}
	base := seal(0)
	const n = 4
	if base.files <= n {
		t.Fatalf("%d files with max_join_files 0; the test needs more than %d", base.files, n)
	}
	got := seal(n)
	if got.files > n {
		t.Errorf("%d files with max_join_files %d", got.files, n)
	}
	if got.merges == 0 || got.mergeBytes <= base.mergeBytes {
		t.Errorf("%v merges of %d bytes with max_join_files %d, want more bytes than max_join_files 0's %d", got.merges, got.mergeBytes, n, base.mergeBytes)
	}
	if got.workers < base.workers || got.readBytes < base.readBytes || (got.workers == base.workers && got.readBytes == base.readBytes) {
		t.Errorf("%d workers with read buffers of %d bytes, want more workers or larger buffers than max_join_files 0's %d and %d",
			got.workers, got.readBytes, base.workers, base.readBytes)
	}
}

// TestRun_Seal_that_fails_partway_through_its_merges_can_be_called_again
// seals with max_join_files 1 on a disk with room for the first merges but
// not the last, which writes every record again. The failed Seal leaves the
// run OPEN, with its files merged as far as it got and nothing lost, and
// once the disk has room, Seal goes on, and the run joins like the oracle
// (v1 §10).
func TestRun_Seal_that_fails_partway_through_its_merges_can_be_called_again(t *testing.T) {
	e := newEnvWithDisk(t, 512<<10, 1<<30)
	_, r := e.createWith(t, 1)
	msgs, records := messages(randomRecords(rand.New(rand.NewPCG(9, 9)), 100_000, 20_000, 200), 100)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	spilled := len(sm(r).Files())
	// Room for three quarters of the run's files again: the first merges
	// read a few of them, the last all of them.
	filler := e.disk.Limit() - e.disk.Used() - e.disk.Used()*3/4
	if err := e.disk.Reserve(filler); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Seal(); !errors.Is(err, spill.ErrDiskExhausted) {
		t.Fatalf("Seal on a disk without room for the last merge: %v, want ErrDiskExhausted", err)
	}
	partway := len(sm(r).Files())
	if partway >= spilled || partway <= 1 {
		t.Fatalf("%d files merged to %d before Seal failed; want it to fail partway through its merges", spilled, partway)
	}
	e.checkFiles(t, r, filler)
	if _, err := classifyRun(r); reason(err) != vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE {
		t.Errorf("Classify after a failed Seal: %v, want the run not sealed", err)
	}

	e.disk.Release(filler)
	sealed, err := r.Seal()
	if err != nil {
		t.Fatalf("Seal once the disk has room: %v", err)
	}
	if n := len(sm(r).Files()); n != 1 {
		t.Errorf("%d files after the second Seal, want 1", n)
	}
	if got := sealed.GetLeft().GetRecords() + sealed.GetRight().GetRecords(); got != uint64(len(records)) {
		t.Errorf("sealed %d records, ingested %d", got, len(records))
	}
	e.checkFiles(t, r, 0)
	got, err := classifyRun(r)
	if err != nil {
		t.Fatal(err)
	}
	if d := oracle.Diff(oracle.Classify(records), got); d != "" {
		t.Error(d)
	}
	t.Logf("%d files merged to %d before the first Seal failed, then to 1", spilled, partway)
}
