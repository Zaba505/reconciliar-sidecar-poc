package metrics_test

import (
	"math"
	"testing"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"poc/internal/metrics"
)

// TestShare_names_units_and_attributes checks the instruments of Memory,
// disk and other runs against the proposal's table: each one's name,
// instrument, unit and attributes.
func TestShare_names_units_and_attributes(t *testing.T) {
	tel := humustest.NewTelemetry()
	in, err := metrics.New(meterProvider(t, tel))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	run := metrics.Run{Algorithm: "sort_merge", Workload: "w"}
	final := metrics.Final{Run: run, BudgetRatio: "1_to_10"}
	in.Spilled(ctx, run, metrics.TriggerOther, "hash")
	in.Spilled(ctx, run, metrics.TriggerOther, "hash")
	in.Spilled(ctx, run, metrics.TriggerSeal, "sort_merge")
	in.MemoryGranted(ctx, run, 0.5)
	in.RecordRunEnd(ctx, final, metrics.RunEnd{MemoryPeak: 3 << 20, DiskPeak: 5 << 20, MemoryUsage: 1.5e6, Concurrency: [3]float64{0, 1.5, 2}})

	rm, err := tel.Metrics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	units := map[string]string{}
	data := map[string]metricdata.Aggregation{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			units[m.Name], data[m.Name] = m.Unit, m.Data
		}
	}
	runAttrs := []attribute.KeyValue{metrics.AlgorithmKey.String("sort_merge"), metrics.WorkloadKey.String("w")}
	finalAttrs := append(runAttrs, metrics.FallbackKey.Bool(false), metrics.RatioKey.String("1_to_10"))
	set := func(base []attribute.KeyValue, kvs ...attribute.KeyValue) attribute.Set {
		return attribute.NewSet(append(append([]attribute.KeyValue{}, base...), kvs...)...)
	}
	for name, unit := range map[string]string{
		"venn.memory.spills": "{spill}", "venn.classify.memory.granted": "1", "venn.run.memory.peak": "By",
		"venn.run.memory.usage": "By.s", "venn.run.disk.peak": "By", "venn.run.concurrency": "{run}",
	} {
		if units[name] != unit {
			t.Errorf("%s in %q, want %q", name, units[name], unit)
		}
	}

	spills, ok := data["venn.memory.spills"].(metricdata.Sum[int64])
	if !ok || !spills.IsMonotonic {
		t.Fatalf("venn.memory.spills is a %T, want an int64 Counter", data["venn.memory.spills"])
	}
	other := set(runAttrs, metrics.TriggerKey.String("other"), metrics.TriggerAlgKey.String("hash"))
	seal := set(runAttrs, metrics.TriggerKey.String("seal"), metrics.TriggerAlgKey.String("sort_merge"))
	want := map[attribute.Distinct]int64{other.Equivalent(): 2, seal.Equivalent(): 1}
	if len(spills.DataPoints) != len(want) {
		t.Errorf("venn.memory.spills: %v, want %d points", spills.DataPoints, len(want))
	}
	for _, p := range spills.DataPoints {
		if n, ok := want[p.Attributes.Equivalent()]; !ok || n != p.Value {
			t.Errorf("venn.memory.spills: %d with %v, want 2 of other by hash, and 1 of seal by sort_merge", p.Value, p.Attributes.ToSlice())
		}
	}

	type point struct {
		set attribute.Set
		sum float64
	}
	histogram := func(name string) []point {
		var out []point
		switch h := data[name].(type) {
		case metricdata.Histogram[float64]:
			for _, p := range h.DataPoints {
				out = append(out, point{p.Attributes, p.Sum})
			}
		case metricdata.Histogram[int64]:
			for _, p := range h.DataPoints {
				out = append(out, point{p.Attributes, float64(p.Sum)})
			}
		default:
			t.Errorf("%s is a %T, want a histogram", name, data[name])
		}
		return out
	}
	for name, want := range map[string][]point{
		"venn.classify.memory.granted": {{set(runAttrs), 0.5}},
		"venn.run.memory.peak":         {{set(finalAttrs), 3 << 20}},
		"venn.run.memory.usage":        {{set(finalAttrs), 1.5e6}},
		"venn.run.disk.peak":           {{set(finalAttrs), 5 << 20}},
		"venn.run.concurrency": {
			{set(finalAttrs, metrics.PhaseKey.String("ingest")), 0},
			{set(finalAttrs, metrics.PhaseKey.String("seal")), 1.5},
			{set(finalAttrs, metrics.PhaseKey.String("classify")), 2},
		},
	} {
		got := histogram(name)
		if len(got) != len(want) {
			t.Errorf("%s: %v, want %v", name, got, want)
			continue
		}
		for _, w := range want {
			found := false
			for _, g := range got {
				found = found || g.set.Equals(&w.set) && math.Abs(g.sum-w.sum) < 1e-9
			}
			if !found {
				t.Errorf("%s: no point of %v with %v: %v", name, w.sum, w.set.ToSlice(), got)
			}
		}
	}
	if metrics.TriggerKey != "venn.spill.trigger" || metrics.TriggerAlgKey != "venn.spill.trigger_algorithm" {
		t.Errorf("attribute keys %s and %s, want venn.spill.trigger and venn.spill.trigger_algorithm", metrics.TriggerKey, metrics.TriggerAlgKey)
	}
}
