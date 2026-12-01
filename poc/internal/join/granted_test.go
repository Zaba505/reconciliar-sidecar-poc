package join

import (
	"context"
	"math/rand/v2"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/buffer"
	"poc/internal/oracle"
)

// collect runs a Join with a send that keeps its batches, cloned, and
// returns their results.
func collect(t *testing.T, run func(send func(*vennv1.ClassifyResponse) error) (Stats, error)) ([]*vennv1.ClassifyResult, Stats) {
	t.Helper()
	var mu sync.Mutex
	var out []*vennv1.ClassifyResponse
	st, err := run(func(r *vennv1.ClassifyResponse) error {
		mu.Lock()
		defer mu.Unlock()
		out = append(out, proto.Clone(r).(*vennv1.ClassifyResponse))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return results(out), st
}

// TestRun_Granted_is_1_alone_and_less_when_another_run_holds_memory joins
// a run of many files, whose read buffers take what the budget allows: on
// its own, it is granted what it wants; with another run's Account holding
// half the budget, less. The pool's own reservations aren't another run's.
func TestRun_Granted_is_1_alone_and_less_when_another_run_holds_memory(t *testing.T) {
	e := newEnv(t, 2<<20)
	acct := e.pool.NewAccount((*envSpill)(e))
	e.buf = buffer.New(acct)
	recs := randomRecords(rand.New(rand.NewPCG(22, 22)), 60_000, 20_000, 200)
	e.ingest(t, recs, 100)
	e.seal(t)
	if n := len(e.buf.Files()); n < 3 {
		t.Fatalf("%d run files, want several to read at once", n)
	}
	want := oracle.Classify(recs)
	opts := e.options(4, 16<<10)
	// Small Matches leave the workers' read buffers most of the budget.
	opts.MaxMatchBytes = 16 << 10
	var planned []float64
	opts.Planned = func(_ context.Context, _ int, _ Limit, granted float64) { planned = append(planned, granted) }
	join := func() Stats {
		got, st := collect(t, func(send func(*vennv1.ClassifyResponse) error) (Stats, error) {
			return Run(t.Context(), acct, e.fsys, e.buf, opts, send)
		})
		if d := oracle.Diff(want, got); d != "" {
			t.Fatal(d)
		}
		return st
	}

	// The pool's own reservation, such as the spill write buffer, is no
	// other run's.
	if err := e.pool.Reserve(64 << 10); err != nil {
		t.Fatal(err)
	}
	alone := join()
	if alone.Granted != 1 {
		t.Errorf("a Join alone was granted %v, want 1: %d workers, read buffers of %d", alone.Granted, alone.Workers, alone.ReadBuffer)
	}

	other := e.pool.NewAccount(nil)
	if err := other.Reserve(e.pool.Limit() / 2); err != nil {
		t.Fatal(err)
	}
	short := join()
	other.Release(e.pool.Limit() / 2)
	t.Logf("alone: %d workers, read buffers of %d; beside another run: %d workers, read buffers of %d, granted %v",
		alone.Workers, alone.ReadBuffer, short.Workers, short.ReadBuffer, short.Granted)
	if short.Granted <= 0 || short.Granted >= 1 {
		t.Errorf("a Join beside a run holding half the budget was granted %v, want between 0 and 1", short.Granted)
	}
	if len(planned) != 2 || planned[0] != alone.Granted || planned[1] != short.Granted {
		t.Errorf("Planned was told %v, want %v and %v", planned, alone.Granted, short.Granted)
	}
}
