package run

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/z5labs/bedrock"
	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/join"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/metrics/metricstest"
	"poc/internal/record"
	"poc/internal/spill"
)

// newMetricsEnv is newEnv with its instruments on mp, and its log records
// kept by rec.
func newMetricsEnv(t *testing.T, mp metric.MeterProvider, rec *recorder) *env {
	t.Helper()
	h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{"data/.keep": nil}))
	pool := mem.NewPool(1 << 30)
	disk := spill.NewDisk(h.FS(), 1<<30)
	inst, err := metrics.New(mp)
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(h.FS(), pool, disk, Config{
		DataDir:          h.Path("data"),
		MaxRuns:          8,
		OutputBatchBytes: 4096,
		JoinParallelism:  2,
		SpillCodec:       testCodec,
		Logger:           slog.New(rec),
		Metrics:          inst,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := inst.Observe(metrics.Sources{Memory: pool, Disk: disk, Runs: m.Counts}); err != nil {
		t.Fatal(err)
	}
	return &env{host: h, pool: pool, disk: disk, m: m}
}

// meterProvider returns tel's MeterProvider.
func meterProvider(t *testing.T, tel *humustest.Telemetry) metric.MeterProvider {
	t.Helper()
	sdk, err := tel.Builder()(t.Context(), bedrock.Process{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return sdk.MeterProvider
}

// sum returns the sum of the data points of the instrument named name
// whose attributes include want.
func sum(t *testing.T, tel *humustest.Telemetry, name string, want ...attribute.KeyValue) int64 {
	t.Helper()
	rm, err := tel.Metrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			s, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s is a %T, want a Sum[int64]", name, m.Data)
			}
		points:
			for _, p := range s.DataPoints {
				for _, kv := range want {
					if v, ok := p.Attributes.Value(kv.Key); !ok || v != kv.Value {
						continue points
					}
				}
				n += p.Value
			}
		}
	}
	return n
}

// keys returns n records of distinct keys, with values of 100 bytes.
func keys(n int) []*vennv1.Record {
	var out []*vennv1.Record
	for i := range n {
		out = append(out, &vennv1.Record{Key: fmt.Appendf(nil, "key-%d", i), Value: make([]byte, 100)})
	}
	return out
}

func outcome(o metrics.Outcome) attribute.KeyValue { return metrics.OutcomeKey.String(string(o)) }

func TestMetrics_run_ended_counts_every_run_once_by_outcome(t *testing.T) {
	failClassify := func(t *testing.T, r *Run) {
		t.Helper()
		err := r.Classify(context.Background(), join.NewFilter(nil), func(*vennv1.ClassifyResponse) error { return errors.New("client went away") })
		if err == nil {
			t.Fatal("Classify succeeded, want the send's error")
		}
	}
	seal := func(t *testing.T, r *Run) {
		t.Helper()
		ingest(t, r, records(record.Left, "a", "b"), records(record.Right, "b", "c"))
		if _, err := r.Seal(); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		name string
		do   func(t *testing.T, r *Run)
		want metrics.Outcome
	}{
		{"deleted without a Classify", func(*testing.T, *Run) {}, metrics.Unclassified},
		{"sealed, deleted without a Classify", seal, metrics.Unclassified},
		{"a Classify refused before it began", func(t *testing.T, r *Run) {
			_, err := classifyAll(r)
			wantReason(t, "Classify of an OPEN run", err, vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE)
		}, metrics.Unclassified},
		{"classified", func(t *testing.T, r *Run) {
			seal(t, r)
			if _, err := classifyAll(r); err != nil {
				t.Fatal(err)
			}
		}, metrics.Classified},
		{"a Classify failed, then one ended OK", func(t *testing.T, r *Run) {
			seal(t, r)
			failClassify(t, r)
			if _, err := classifyAll(r); err != nil {
				t.Fatal(err)
			}
		}, metrics.Classified},
		{"every Classify failed", func(t *testing.T, r *Run) {
			seal(t, r)
			failClassify(t, r)
			failClassify(t, r)
		}, metrics.Failed},
		{"the run went FAILED", func(t *testing.T, r *Run) {
			in, err := r.BeginIngest()
			if err != nil {
				t.Fatal(err)
			}
			if err := in.Append(record.Left, records(record.Left, "a"), 100); err != nil {
				t.Fatal(err)
			}
			in.Abandon()
		}, metrics.Failed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tel := humustest.NewTelemetry()
			e := newMetricsEnv(t, meterProvider(t, tel), &recorder{})
			id, r := e.create(t)
			c.do(t, r)
			if n := sum(t, tel, "venn.run.ended"); n != 0 {
				t.Fatalf("venn.run.ended = %d before the run was deleted", n)
			}
			// Two Deletes at once, and one after: the run ends once.
			var wg sync.WaitGroup
			for range 2 {
				wg.Go(func() {
					if err := e.m.Delete(id); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			if err := e.m.Delete(id); err != nil {
				t.Error(err)
			}
			if n := sum(t, tel, "venn.run.ended"); n != 1 {
				t.Errorf("venn.run.ended = %d, want 1", n)
			}
			run := []attribute.KeyValue{metrics.AlgorithmKey.String("sort_merge"), metrics.WorkloadKey.String("")}
			if n := sum(t, tel, "venn.run.ended", append(run, outcome(c.want))...); n != 1 {
				t.Errorf("venn.run.ended{%s} = %d, want 1", c.want, n)
			}
			if n := sum(t, tel, "venn.run.created", run...); n != 1 {
				t.Errorf("venn.run.created = %d, want 1", n)
			}
		})
	}
}

func TestMetrics_run_ended_at_Close_for_the_runs_still_there(t *testing.T) {
	tel := humustest.NewTelemetry()
	e := newMetricsEnv(t, meterProvider(t, tel), &recorder{})
	_, classified := e.create(t)
	ingest(t, classified, records(record.Left, "a"), records(record.Right, "a"))
	if _, err := classified.Seal(); err != nil {
		t.Fatal(err)
	}
	if _, err := classifyAll(classified); err != nil {
		t.Fatal(err)
	}
	e.create(t)
	if err := e.m.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	for o, want := range map[metrics.Outcome]int64{metrics.Classified: 1, metrics.Unclassified: 1, metrics.Failed: 0} {
		if n := sum(t, tel, "venn.run.ended", outcome(o)); n != want {
			t.Errorf("venn.run.ended{%s} = %d, want %d", o, n, want)
		}
	}
}

// TestMetrics_run_ended_after_the_Classify_a_Delete_aborts deletes a run
// whose Classify is stuck in a send: the run's end is counted once that
// Classify ends, when its outcome is known.
func TestMetrics_run_ended_after_the_Classify_a_Delete_aborts(t *testing.T) {
	tel := humustest.NewTelemetry()
	e := newMetricsEnv(t, meterProvider(t, tel), &recorder{})
	id, r := e.create(t)
	ingest(t, r, keys(1000))
	if _, err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	sent := 0
	err := r.Classify(context.Background(), join.NewFilter(nil), func(*vennv1.ClassifyResponse) error {
		if sent++; sent == 1 {
			if err := e.m.Delete(id); err != nil {
				t.Error(err)
			}
			if n := sum(t, tel, "venn.run.ended"); n != 0 {
				t.Errorf("venn.run.ended = %d with the Classify running, want 0", n)
			}
		}
		return nil
	})
	if !errors.Is(err, ErrAborted) {
		t.Fatalf("Classify: %v, want ErrAborted", err)
	}
	if n := sum(t, tel, "venn.run.ended", outcome(metrics.Failed)); n != 1 {
		t.Errorf("venn.run.ended{failed} = %d, want 1", n)
	}
	if n := sum(t, tel, "venn.run.ended"); n != 1 {
		t.Errorf("venn.run.ended = %d, want 1", n)
	}
	// A Classify of the deleted run, by a caller still holding it, is
	// refused before it begins, so it can't count the end again.
	_, err = classifyAll(r)
	wantReason(t, "Classify of a deleted run", err, vennv1.ErrorReason_ERROR_REASON_RUN_NOT_FOUND)
	if n := sum(t, tel, "venn.run.ended"); n != 1 {
		t.Errorf("venn.run.ended = %d after a Classify of the deleted run, want 1", n)
	}
}

func TestMetrics_run_count_by_state(t *testing.T) {
	tel := humustest.NewTelemetry()
	e := newMetricsEnv(t, meterProvider(t, tel), &recorder{})
	e.create(t)
	_, sealed := e.create(t)
	ingest(t, sealed, records(record.Left, "a"))
	if _, err := sealed.Seal(); err != nil {
		t.Fatal(err)
	}
	failed, f := e.create(t)
	in, err := f.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	if err := in.Append(record.Left, records(record.Left, "a"), 100); err != nil {
		t.Fatal(err)
	}
	in.Abandon()
	want := map[string]int64{"open": 1, "sealed": 1, "failed": 1}
	for state, n := range want {
		if got := sum(t, tel, "venn.run.count", metrics.StateKey.String(state)); got != n {
			t.Errorf("venn.run.count{%s} = %d, want %d", state, got, n)
		}
	}
	if err := e.m.Delete(failed); err != nil {
		t.Fatal(err)
	}
	if got := sum(t, tel, "venn.run.count", metrics.StateKey.String("failed")); got != 0 {
		t.Errorf("venn.run.count{failed} = %d after its Delete, want 0", got)
	}
}

// TestMetrics_workers_active_counts_every_Classify classifies two runs at
// once, each stuck in a send, so that every worker of both is running.
func TestMetrics_workers_active_counts_every_Classify(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tel := humustest.NewTelemetry()
		calls := metricstest.Count(meterProvider(t, tel))
		rec := &recorder{}
		e := newMetricsEnv(t, calls, rec)
		var runs []*Run
		for range 2 {
			_, r := e.create(t)
			ingest(t, r, keys(2000), keys(2000))
			if _, err := r.Seal(); err != nil {
				t.Fatal(err)
			}
			runs = append(runs, r)
		}
		calls.Reset()

		release := make(chan struct{})
		var wg sync.WaitGroup
		for _, r := range runs {
			wg.Go(func() {
				err := r.Classify(context.Background(), join.NewFilter(nil), func(*vennv1.ClassifyResponse) error {
					<-release
					return nil
				})
				if err != nil {
					t.Error(err)
				}
			})
		}
		synctest.Wait()
		during := sum(t, tel, "venn.workers.active")
		close(release)
		wg.Wait()

		var workers int64
		finished := rec.find("classify finished")
		if len(finished) != 2 {
			t.Fatalf("%d Classify calls finished, want 2", len(finished))
		}
		for _, attrs := range finished {
			n := attrs["venn.join_workers"].Int64()
			if n < 1 {
				t.Fatalf("a Classify ran %d workers", n)
			}
			workers += n
		}
		if during != workers {
			t.Errorf("venn.workers.active = %d with both runs classifying, want both runs' %d workers", during, workers)
		}
		if n := sum(t, tel, "venn.workers.active"); n != 0 {
			t.Errorf("venn.workers.active = %d once both ended, want 0", n)
		}
		// The cost rule: one call as each worker starts and one as it stops,
		// however many records it joins.
		if n := calls.Of("venn.workers.active"); int64(n) != 2*workers {
			t.Errorf("venn.workers.active was called %d times for %d workers, want %d", n, workers, 2*workers)
		}
	})
}
