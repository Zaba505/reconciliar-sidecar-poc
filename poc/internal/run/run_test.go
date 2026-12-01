package run

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/z5labs/humus"
	"github.com/z5labs/humus/humustest"
	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/buffer"
	"poc/internal/engine/sortmerge"
	"poc/internal/join"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/oracle"
	"poc/internal/record"
	"poc/internal/spill"
)

type env struct {
	host *humustest.Host
	pool *mem.Pool
	disk *spill.Disk
	m    *Manager
}

func newEnv(t testing.TB, limit int64) *env {
	t.Helper()
	return newEnvWithDisk(t, limit, 1<<30)
}

// testCodec is the codec the tests' Managers spill with:
// VENN_TEST_SPILL_CODEC's, so that the package's tests can run on files
// of blocks, or none.
var testCodec = func() spill.Codec {
	c, err := spill.ParseCodec(cmp.Or(os.Getenv("VENN_TEST_SPILL_CODEC"), "none"))
	if err != nil {
		panic(err)
	}
	return c
}()

// shapeBytes is what one run's data shape takes from the pool while it
// ingests on two streams: its key sample and hash ranges, and two streams'
// counters. A test env's pool has them on top of its limit, so that the
// budgets the tests were written for, many of them small enough that every
// run spills, leave the room for records they always did.
const shapeBytes = measure.KeysBytes + 2*streamBytes

// newEnvWithDisk returns an env whose pool has limit bytes, and shapeBytes,
// and whose disk diskLimit.
func newEnvWithDisk(t testing.TB, limit, diskLimit int64) *env {
	t.Helper()
	return newEnvOn(t, limit, diskLimit, testCodec, nil)
}

// newEnvOn is newEnvWithDisk, spilling with codec, on the file system wrap
// returns of the test's, if wrap isn't nil.
func newEnvOn(t testing.TB, limit, diskLimit int64, codec spill.Codec, wrap func(humus.FS) humus.FS) *env {
	t.Helper()
	h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{"data/.keep": nil}))
	fsys := h.FS()
	if wrap != nil {
		fsys = wrap(fsys)
	}
	pool := mem.NewPool(limit + shapeBytes)
	disk := spill.NewDisk(fsys, diskLimit)
	m, err := NewManager(fsys, pool, disk, Config{
		DataDir:          h.Path("data"),
		MaxRuns:          3,
		OutputBatchBytes: 4096,
		JoinParallelism:  2,
		SpillCodec:       codec,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &env{host: h, pool: pool, disk: disk, m: m}
}

// inUse returns the bytes reserved from the pool for runs: all of it but
// the Manager's write buffer and the idle blocks.
func (e *env) inUse() int64 {
	return e.pool.Used() - e.pool.Idle() - e.m.spill.Reserved()
}

func (e *env) create(t *testing.T) (string, *Run) {
	t.Helper()
	id, _, err := e.m.Create(sortmerge.Defaults(), "")
	if err != nil {
		t.Fatal(err)
	}
	r, err := e.m.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return id, r
}

func records(side record.Side, keys ...string) []*vennv1.Record {
	var out []*vennv1.Record
	for i, k := range keys {
		out = append(out, &vennv1.Record{Key: []byte(k), Value: fmt.Appendf(nil, "%v-%d", side, i)})
	}
	return out
}

// ingest runs one committed stream of batches, alternating sides.
func ingest(t *testing.T, r *Run, batches ...[]*vennv1.Record) {
	t.Helper()
	in, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Abandon()
	for i, b := range batches {
		if err := in.Append(record.Side(i%2), b, 100); err != nil {
			t.Fatal(err)
		}
	}
	if err := in.Commit(); err != nil {
		t.Fatal(err)
	}
}

func reason(err error) vennv1.ErrorReason {
	if re, ok := errors.AsType[*Error](err); ok {
		return re.Reason
	}
	return vennv1.ErrorReason_ERROR_REASON_UNSPECIFIED
}

func wantReason(t *testing.T, what string, err error, want vennv1.ErrorReason) {
	t.Helper()
	if got := reason(err); got != want {
		t.Errorf("%s: %v (%v), want %v", what, err, got, want)
	}
}

// classifyAll joins r and returns its results, cloned: a batch is valid only
// until send returns.
func classifyAll(r *Run) ([]*vennv1.ClassifyResult, error) {
	var out []*vennv1.ClassifyResult
	err := r.Classify(context.Background(), join.NewFilter(nil), func(resp *vennv1.ClassifyResponse) error {
		out = append(out, proto.Clone(resp).(*vennv1.ClassifyResponse).GetResults()...)
		return nil
	})
	return out, err
}

func TestParseID(t *testing.T) {
	v7 := uuid.Must(uuid.NewV7()).String()
	if got, err := ParseID(&vennv1.RunId{Value: v7}); err != nil || got != v7 {
		t.Errorf("ParseID(%q) = %q, %v", v7, got, err)
	}
	for _, bad := range []string{
		"",
		"not-a-uuid",
		strings.ToUpper(v7),
		"{" + v7 + "}",
		"urn:uuid:" + v7,
		strings.ReplaceAll(v7, "-", ""),
		uuid.New().String(),     // version 4
		v7[:19] + "c" + v7[20:], // a variant other than RFC 9562's
	} {
		_, err := ParseID(&vennv1.RunId{Value: bad})
		wantReason(t, fmt.Sprintf("ParseID(%q)", bad), err, vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
	}
	_, err := ParseID(nil)
	wantReason(t, "ParseID(nil)", err, vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
}

func TestManager_Create_limits(t *testing.T) {
	e := newEnv(t, 1<<30)
	var ids []string
	for range 3 {
		id, _, err := e.m.Create(sortmerge.Defaults(), "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseID(&vennv1.RunId{Value: id}); err != nil {
			t.Errorf("Create returned %q, which ParseID rejects", id)
		}
		if _, err := os.Stat(e.host.Path("data/runs/" + id)); err != nil {
			t.Errorf("run directory: %v", err)
		}
		ids = append(ids, id)
	}
	_, _, err := e.m.Create(sortmerge.Defaults(), "")
	wantReason(t, "Create past VENN_MAX_RUNS", err, vennv1.ErrorReason_ERROR_REASON_TOO_MANY_RUNS)
	if err := e.m.Delete(ids[0]); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.m.Create(sortmerge.Defaults(), ""); err != nil {
		t.Errorf("Create after a Delete: %v", err)
	}
}

func TestRun_lifecycle(t *testing.T) {
	e := newEnv(t, 1<<30)
	id, r := e.create(t)

	_, err := classifyAll(r)
	wantReason(t, "Classify before Seal", err, vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE)

	ingest(t, r, records(record.Left, "a", "b", "", "a"), records(record.Right, "a", "c", ""))
	ingest(t, r, records(record.Left, "d"))
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if l, rt := sealed.GetLeft(), sealed.GetRight(); l.GetRecords() != 5 || l.GetEmptyKeyRecords() != 1 || rt.GetRecords() != 3 || rt.GetEmptyKeyRecords() != 1 || sealed.GetCommittedIngests() != 2 {
		t.Errorf("Seal = %v", sealed)
	}
	again, err := r.Seal()
	if err != nil || again != sealed {
		t.Errorf("second Seal = %v, %v; want the same totals", again, err)
	}
	_, err = r.BeginIngest()
	wantReason(t, "Ingest after Seal", err, vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE)

	got, err := classifyAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 6 { // both a, left b, left "", right c, right "", left d
		t.Errorf("Classify returned %d results, want 6", len(got))
	}

	if err := e.m.Delete(id); err != nil {
		t.Fatal(err)
	}
	if e.inUse() != 0 {
		t.Errorf("pool has %d reserved after Delete", e.inUse())
	}
	if _, err := os.Stat(e.host.Path("data/runs/" + id)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("run directory after Delete: %v", err)
	}
	_, err = e.m.Get(id)
	wantReason(t, "Get after Delete", err, vennv1.ErrorReason_ERROR_REASON_RUN_NOT_FOUND)
	_, err = r.Seal()
	wantReason(t, "Seal of a deleted run", err, vennv1.ErrorReason_ERROR_REASON_RUN_NOT_FOUND)
	if err := e.m.Delete(id); err != nil {
		t.Errorf("deleting again: %v", err)
	}
}

func TestRun_Seal_waits_for_open_streams(t *testing.T) {
	e := newEnv(t, 1<<30)
	_, r := e.create(t)
	in, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.Seal()
	wantReason(t, "Seal with a stream open", err, vennv1.ErrorReason_ERROR_REASON_INGEST_IN_PROGRESS)
	if err := in.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Seal(); err != nil {
		t.Errorf("Seal after the commit: %v", err)
	}
}

func TestRun_a_failed_stream_fails_the_run_only_once_records_were_accepted(t *testing.T) {
	e := newEnv(t, 1<<30)
	_, r := e.create(t)

	in, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	in.Abandon()
	if _, err := r.Seal(); err != nil {
		t.Fatalf("Seal after a stream that accepted nothing: %v", err)
	}

	_, r = e.create(t)
	in, err = r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	other, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	if err := in.Append(record.Left, records(record.Left, "a"), 10); err != nil {
		t.Fatal(err)
	}
	in.Abandon()
	err = other.Append(record.Right, records(record.Right, "a"), 10)
	wantReason(t, "Append to a failed run", err, vennv1.ErrorReason_ERROR_REASON_RUN_FAILED)
	err = other.Commit()
	wantReason(t, "Commit to a failed run", err, vennv1.ErrorReason_ERROR_REASON_RUN_FAILED)
	other.Abandon()
	_, err = r.Seal()
	wantReason(t, "Seal", err, vennv1.ErrorReason_ERROR_REASON_RUN_FAILED)
	_, err = classifyAll(r)
	wantReason(t, "Classify", err, vennv1.ErrorReason_ERROR_REASON_RUN_FAILED)
	_, err = r.BeginIngest()
	wantReason(t, "Ingest", err, vennv1.ErrorReason_ERROR_REASON_RUN_FAILED)
}

func TestRun_memory_exhausted(t *testing.T) {
	e := newEnv(t, 64<<10)
	_, r := e.create(t)
	in, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	if err := in.Append(record.Left, records(record.Left, "a"), 128<<10); !errors.Is(err, mem.ErrExhausted) {
		t.Fatalf("Append of a message larger than the budget: %v, want ErrExhausted", err)
	}
	in.Abandon()
	if _, err := r.Seal(); err != nil {
		t.Fatalf("a message rejected before any record must leave the run OPEN: %v", err)
	}

	// A record that doesn't fit next to its message fails once spilling
	// can't make room. A record was accepted before it, so the run fails.
	_, r = e.create(t)
	in, err = r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Abandon()
	big := []*vennv1.Record{{Key: []byte("a")}, {Key: []byte("b"), Value: make([]byte, 8<<10)}}
	// The message and the run's key sample leave room for a block and a
	// little more: not for the second record's.
	size := e.pool.Limit() - e.pool.Used() - measure.KeysBytes - int64(buffer.BlockSize(e.pool.Limit())) - 1<<10
	if err := in.Append(record.Left, big, size); !errors.Is(err, mem.ErrExhausted) {
		t.Fatalf("Append past the budget: %v, want ErrExhausted", err)
	}
	if e.pool.Used() > e.pool.Limit() {
		t.Errorf("pool has %d reserved, above its limit", e.pool.Used())
	}
	in.Abandon()
	_, err = r.Seal()
	wantReason(t, "Seal after records were accepted and the stream failed", err, vennv1.ErrorReason_ERROR_REASON_RUN_FAILED)
}

func TestRun_one_Classify_at_a_time(t *testing.T) {
	e := newEnv(t, 1<<30)
	_, r := e.create(t)
	ingest(t, r, records(record.Left, "a", "b"), records(record.Right, "b", "c"))
	if _, err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	inside := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error)
	var once sync.Once
	go func() {
		done <- r.Classify(context.Background(), join.NewFilter(nil), func(*vennv1.ClassifyResponse) error {
			once.Do(func() { close(inside) })
			<-release
			return nil
		})
	}()
	<-inside
	_, err := classifyAll(r)
	wantReason(t, "a second Classify", err, vennv1.ErrorReason_ERROR_REASON_CLASSIFY_IN_PROGRESS)
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := classifyAll(r); err != nil {
		t.Errorf("a Classify after the first ended: %v", err)
	}
}

func TestDelete_aborts_a_Classify(t *testing.T) {
	e := newEnv(t, 1<<30)
	id, r := e.create(t)
	var batch []*vennv1.Record
	for i := range 1000 {
		batch = append(batch, &vennv1.Record{Key: fmt.Appendf(nil, "%d", i), Value: make([]byte, 100)})
	}
	ingest(t, r, batch)
	if _, err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	buffered := e.pool.Used()
	sent := 0
	err := r.Classify(context.Background(), join.NewFilter(nil), func(*vennv1.ClassifyResponse) error {
		if sent++; sent == 1 {
			if err := e.m.Delete(id); err != nil {
				t.Error(err)
			}
			// The Classify still reads the buffers, so they stay reserved.
			if e.pool.Used() <= buffered {
				t.Errorf("pool has %d reserved after Delete with the Classify running, want more than the buffers' %d", e.pool.Used(), buffered)
			}
		}
		return nil
	})
	if !errors.Is(err, ErrAborted) {
		t.Fatalf("Classify: %v, want ErrAborted", err)
	}
	if sent != 1 {
		t.Errorf("sent %d batches, want the Classify to stop after the first", sent)
	}
	if e.inUse() != 0 {
		t.Errorf("pool has %d reserved after Delete", e.inUse())
	}
}

func TestDelete_aborts_ingest(t *testing.T) {
	e := newEnv(t, 1<<30)
	id, r := e.create(t)
	in, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := r.WithContext(context.Background())
	defer cancel()
	if err := e.m.Delete(id); err != nil {
		t.Fatal(err)
	}
	<-ctx.Done()
	if !errors.Is(context.Cause(ctx), ErrAborted) {
		t.Errorf("cause = %v, want ErrAborted", context.Cause(ctx))
	}
	if err := in.Append(record.Left, records(record.Left, "a"), 10); !errors.Is(err, ErrAborted) {
		t.Errorf("Append after Delete: %v, want ErrAborted", err)
	}
	if err := in.Commit(); !errors.Is(err, ErrAborted) {
		t.Errorf("Commit after Delete: %v, want ErrAborted", err)
	}
	in.Abandon()
	if e.inUse() != 0 {
		t.Errorf("pool has %d reserved", e.inUse())
	}
}

func TestRun_concurrent_streams_match_the_oracle(t *testing.T) {
	e := newEnv(t, 1<<30)
	_, r := e.create(t)
	var (
		mu  sync.Mutex
		all []oracle.Record
		wg  sync.WaitGroup
	)
	for s := range 8 {
		wg.Go(func() {
			in, err := r.BeginIngest()
			if err != nil {
				t.Error(err)
				return
			}
			defer in.Abandon()
			for b := range 20 {
				side := record.Side((s + b) % 2)
				var batch []*vennv1.Record
				for i := range 50 {
					key := fmt.Appendf(nil, "k%d", (s*7+b*3+i)%300)
					if i%17 == 0 {
						key = nil
					}
					batch = append(batch, &vennv1.Record{Key: key, Value: fmt.Appendf(nil, "%d/%d/%d", s, b, i)})
				}
				if err := in.Append(side, batch, 1000); err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				for _, rec := range batch {
					all = append(all, oracle.Record{Side: oracle.Side(side), Key: rec.Key, Value: rec.Value})
				}
				mu.Unlock()
			}
			if err := in.Commit(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if got := sealed.GetLeft().GetRecords() + sealed.GetRight().GetRecords(); got != uint64(len(all)) || sealed.GetCommittedIngests() != 8 {
		t.Errorf("Seal = %v, want %d records from 8 streams", sealed, len(all))
	}
	got, err := classifyAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if d := oracle.Diff(oracle.Classify(all), got); d != "" {
		t.Error(d)
	}
}

func TestManager_Close_deletes_every_run(t *testing.T) {
	e := newEnv(t, 1<<30)
	_, r := e.create(t)
	ingest(t, r, records(record.Left, "a"))
	e.create(t)
	if err := e.m.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(e.host.Path("data/runs"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 || e.inUse() != 0 {
		t.Errorf("after Close: %d run directories, %d bytes reserved", len(entries), e.inUse())
	}
}

func TestManager_Delete_waits_for_a_Delete_in_progress(t *testing.T) {
	e := newEnv(t, 1<<30)
	id, r := e.create(t)
	ingest(t, r, records(record.Left, "a"))

	// Holding the run's files for reading, as a spill does, stops the first
	// Delete before it removes them.
	r.dir.Hold()
	first := make(chan error)
	go func() { first <- e.m.Delete(id) }()
	for !r.isDeleted() {
		runtime.Gosched()
	}
	second := make(chan error)
	go func() {
		err := e.m.Delete(id)
		if _, statErr := os.Stat(r.dir.Path()); !errors.Is(statErr, os.ErrNotExist) {
			err = errors.Join(err, fmt.Errorf("the second Delete returned with the run directory still there: %v", statErr))
		}
		second <- err
	}()
	select {
	case err := <-second:
		t.Errorf("the second Delete returned before the first was done: %v", err)
		r.dir.Release()
		<-first
		return
	case <-time.After(50 * time.Millisecond):
	}
	r.dir.Release()
	if err := <-first; err != nil {
		t.Error(err)
	}
	if err := <-second; err != nil {
		t.Error(err)
	}
	if _, err := e.m.Get(id); reason(err) != vennv1.ErrorReason_ERROR_REASON_RUN_NOT_FOUND {
		t.Errorf("Get after Delete: %v, want RUN_NOT_FOUND", err)
	}
}
