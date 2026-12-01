package run

import (
	"context"
	"log/slog"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"poc/internal/metrics"
	"poc/internal/metrics/metricstest"
)

// floatSum returns the sum of the data points of the float counter named
// name whose attributes include want.
func floatSum(t *testing.T, tel *humustest.Telemetry, name string, want ...attribute.KeyValue) float64 {
	t.Helper()
	rm, err := tel.Metrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var n float64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			s, ok := m.Data.(metricdata.Sum[float64])
			if !ok {
				t.Fatalf("%s is a %T, want a Sum[float64]", name, m.Data)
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

// diagEnv is newEnv under limit bytes, with its instruments on a
// MeterProvider whose calls are counted, and its log records kept.
func diagEnv(t *testing.T, limit int64) (*env, *humustest.Telemetry, *metricstest.Calls, *recorder) {
	t.Helper()
	e := newEnv(t, limit)
	tel := humustest.NewTelemetry()
	calls := metricstest.Count(meterProvider(t, tel))
	inst, err := metrics.New(calls)
	if err != nil {
		t.Fatal(err)
	}
	logs := &recorder{}
	e.m.inst, e.m.log = inst, slog.New(logs)
	return e, tel, calls, logs
}

// near reports whether a and b are equal but for the rounding of a sum.
func near(a, b float64) bool { return math.Abs(a-b) <= 1e-6*max(1, math.Abs(b)) }

// TestDiagnostics_of_a_run_that_spilled_and_merged ingests 20 times a small
// budget, so that the run spills many times and Seal merges its files. The
// SealReport's sort_merge diagnostics are what the metrics recorded, and
// Seal's merges what "run sealed" logs; each instrument was called per
// block, spill, Seal or Classify, never per record.
func TestDiagnostics_of_a_run_that_spilled_and_merged(t *testing.T) {
	e, tel, calls, logs := diagEnv(t, 512<<10)
	_, r := e.create(t)
	msgs, recs := messages(randomRecords(rand.New(rand.NewPCG(9, 9)), 100_000, 20_000, 200), 100)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	logged := logs.find("run sealed")
	if len(logged) != 1 {
		t.Fatalf("%d run sealed records, want 1", len(logged))
	}
	merges, skipped, spills := logged[0]["venn.merges"].Int64(), logged[0]["venn.merges_skipped"].Bool(), logged[0]["venn.spills"].Int64()
	if merges == 0 || skipped || spills < 2 {
		t.Fatalf("run sealed after %d spills, with %d merges, skipped %v; want spills, and merges none skipped", spills, merges, skipped)
	}

	diag := sealed.GetReport().GetDiagnostics()
	if len(diag) != 5 {
		t.Errorf("SealReport's diagnostics %v, want 5", diag)
	}
	if diag["sort_merge.seal_merges"] != float64(merges) || diag["sort_merge.seal_merges_skipped"] != 0 {
		t.Errorf("SealReport's seal_merges %v and seal_merges_skipped %v, want run sealed's %d and 0", diag["sort_merge.seal_merges"], diag["sort_merge.seal_merges_skipped"], merges)
	}
	if n := sum(t, tel, "venn.sort_merge.seal.merges", metrics.MergeKey.String(metrics.MergeMerged)); n != merges {
		t.Errorf("venn.sort_merge.seal.merges{merged} = %d, want run sealed's %d", n, merges)
	}
	if n := sum(t, tel, "venn.sort_merge.seal.merges", metrics.MergeKey.String(metrics.MergeSkipped)); n != 0 {
		t.Errorf("venn.sort_merge.seal.merges{skipped} = %d, want 0", n)
	}
	sortSecs, sealSecs, mergeSecs := diag["sort_merge.sort_seconds"], diag["sort_merge.seal_sort_seconds"], diag["sort_merge.spill_merge_seconds"]
	if sortSecs <= 0 || sealSecs < 0 || sealSecs > sortSecs || mergeSecs <= 0 {
		t.Errorf("sort_seconds %v, seal_sort_seconds %v, spill_merge_seconds %v: want time sorting, part of it Seal's, and merging", sortSecs, sealSecs, mergeSecs)
	}
	ingest := floatSum(t, tel, "venn.sort_merge.sort.time", metrics.PhaseKey.String(metrics.PhaseIngest))
	seal := floatSum(t, tel, "venn.sort_merge.sort.time", metrics.PhaseKey.String(metrics.PhaseSeal))
	if !near(ingest+seal, sortSecs) || !near(seal, sealSecs) {
		t.Errorf("venn.sort_merge.sort.time: %v s in ingest and %v in seal, want the report's %v in all and %v in seal", ingest, seal, sortSecs, sealSecs)
	}
	if got := floatSum(t, tel, "venn.sort_merge.spill.merge.time"); !near(got, mergeSecs) {
		t.Errorf("venn.sort_merge.spill.merge.time = %v s, want the report's %v", got, mergeSecs)
	}
	// Once per spill, and per block: a block holds hundreds of records.
	if n := calls.Of("venn.sort_merge.spill.merge.time"); int64(n) != spills {
		t.Errorf("venn.sort_merge.spill.merge.time recorded %d times, want once per spill, %d", n, spills)
	}
	if n := calls.Of("venn.sort_merge.sort.time"); n < int(spills) || n > len(recs)/100 {
		t.Errorf("venn.sort_merge.sort.time recorded %d times for %d records in %d spills, want once per block", n, len(recs), spills)
	}
	if n := calls.Of("venn.sort_merge.seal.merges"); n != 1 {
		t.Errorf("venn.sort_merge.seal.merges recorded %d times, want once for the Seal", n)
	}

	// A repeated SealRun neither merges nor counts again.
	if _, err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	if n := calls.Of("venn.sort_merge.seal.merges"); n != 1 {
		t.Errorf("venn.sort_merge.seal.merges recorded %d times after a repeated SealRun, want the first's 1", n)
	}

	// Each Classify records its plan once, with what limited it.
	for range 2 {
		if _, report, err := classifyReport(t, r, nil); err != nil {
			t.Fatal(err)
		} else if report.GetDiagnostics()["sort_merge.join_files"] != float64(len(sm(r).Files())) {
			t.Errorf("ClassifyReport's join_files %v, want the run's %d files", report.GetDiagnostics()["sort_merge.join_files"], len(sm(r).Files()))
		}
	}
	if n := calls.Of("venn.sort_merge.join.workers"); n != 2 {
		t.Errorf("venn.sort_merge.join.workers recorded %d times for 2 Classify calls, want 2", n)
	}
	logged = logs.find("classify finished")
	limit := logged[len(logged)-1]["venn.join_workers_limit"].String()
	points := histogram(t, tel, "venn.sort_merge.join.workers")
	if len(points) != 1 || points[0].Count != 2 {
		t.Fatalf("venn.sort_merge.join.workers %v, want both Classify calls under one reason", points)
	}
	if v, ok := points[0].Attributes.Value(metrics.LimitKey); !ok || v.AsString() != limit {
		t.Errorf("venn.sort_merge.join.workers{venn.limit.reason=%v}, want classify finished's %q", v, limit)
	}
}

// TestDiagnostics_Seal_counts_a_merge_it_skipped holds the pool's memory
// while a run that spilled is sealed, so that Seal has none to merge its
// files with and leaves the merge undone.
func TestDiagnostics_Seal_counts_a_merge_it_skipped(t *testing.T) {
	e, tel, _, logs := diagEnv(t, 512<<10)
	_, r := e.create(t)
	msgs, _ := messages(randomRecords(rand.New(rand.NewPCG(9, 9)), 100_000, 20_000, 200), 100)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	if err := r.Spill(nil); err != nil {
		t.Fatal(err)
	}
	held := e.pool.Free()
	if err := e.pool.Reserve(held); err != nil {
		t.Fatal(err)
	}
	sealed, err := r.Seal()
	e.pool.Release(held)
	if err != nil {
		t.Fatal(err)
	}
	logged := logs.find("run sealed")
	if len(logged) != 1 || !logged[0]["venn.merges_skipped"].Bool() || logged[0]["venn.merges"].Int64() != 0 {
		t.Fatalf("run sealed records %v, want one with a merge skipped and none merged", logged)
	}
	diag := sealed.GetReport().GetDiagnostics()
	if diag["sort_merge.seal_merges"] != 0 || diag["sort_merge.seal_merges_skipped"] != 1 {
		t.Errorf("SealReport's seal_merges %v and seal_merges_skipped %v, want 0 and 1", diag["sort_merge.seal_merges"], diag["sort_merge.seal_merges_skipped"])
	}
	if n := sum(t, tel, "venn.sort_merge.seal.merges", metrics.MergeKey.String(metrics.MergeSkipped)); n != 1 {
		t.Errorf("venn.sort_merge.seal.merges{skipped} = %d, want 1", n)
	}
	if n := sum(t, tel, "venn.sort_merge.seal.merges", metrics.MergeKey.String(metrics.MergeMerged)); n != 0 {
		t.Errorf("venn.sort_merge.seal.merges{merged} = %d, want 0", n)
	}
}
