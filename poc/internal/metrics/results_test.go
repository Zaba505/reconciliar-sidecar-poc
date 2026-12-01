package metrics_test

import (
	"slices"
	"testing"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"poc/internal/metrics"
)

func TestResults_names_units_and_attributes(t *testing.T) {
	tel := humustest.NewTelemetry()
	in, err := metrics.New(meterProvider(t, tel))
	if err != nil {
		t.Fatal(err)
	}
	run := metrics.Run{Algorithm: "sort_merge", Workload: "w"}
	final := metrics.Final{Run: run, Fallback: false, BudgetRatio: "1_to_10"}
	ctx := t.Context()
	in.RecordResults(ctx, final, metrics.Results{
		Regions: [4]metrics.RegionTotals{
			{Side: "left", Region: metrics.RegionLeftOnly, Records: 1, ValueBytes: 10},
			{Side: "right", Region: metrics.RegionRightOnly, Records: 2, ValueBytes: 20},
			{Side: "left", Region: metrics.RegionBoth, Records: 3, ValueBytes: 30},
			{Side: "right", Region: metrics.RegionBoth, Records: 4, ValueBytes: 40},
		},
		Matches:      2,
		LargestMatch: 5000,
	})
	// A run without a Match has no largest to record.
	in.RecordResults(ctx, final, metrics.Results{Regions: [4]metrics.RegionTotals{
		{Side: "left", Region: metrics.RegionLeftOnly},
		{Side: "right", Region: metrics.RegionRightOnly},
		{Side: "left", Region: metrics.RegionBoth},
		{Side: "right", Region: metrics.RegionBoth},
	}})
	in.ClassifySent(ctx, run, 100)
	in.ClassifySent(ctx, run, 23)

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
	with := func(kvs ...attribute.KeyValue) attribute.Set {
		return attribute.NewSet(append(slices.Clone(runAttrs), kvs...)...)
	}
	counter := func(name, unit string, want map[attribute.Set]int64) {
		t.Helper()
		if units[name] != unit {
			t.Errorf("%s in %q, want %q", name, units[name], unit)
		}
		s, ok := data[name].(metricdata.Sum[int64])
		if !ok || !s.IsMonotonic {
			t.Fatalf("%s is a %T, want an int64 Counter", name, data[name])
		}
		if len(s.DataPoints) != len(want) {
			t.Errorf("%s: %d points, want %d: %v", name, len(s.DataPoints), len(want), s.DataPoints)
		}
		for _, p := range s.DataPoints {
			if v, ok := want[p.Attributes]; !ok || v != p.Value {
				t.Errorf("%s: a point of %d with %v, want %v", name, p.Value, p.Attributes.ToSlice(), want)
			}
		}
	}
	region := func(side, region string) attribute.Set {
		return with(metrics.SideKey.String(side), metrics.RegionKey.String(region))
	}
	counter("venn.classify.records", "{record}", map[attribute.Set]int64{
		region("left", "left_only"): 1, region("right", "right_only"): 2, region("left", "both"): 3, region("right", "both"): 4,
	})
	counter("venn.classify.bytes", "By", map[attribute.Set]int64{
		region("left", "left_only"): 10, region("right", "right_only"): 20, region("left", "both"): 30, region("right", "both"): 40,
	})
	counter("venn.classify.matches", "{match}", map[attribute.Set]int64{with(): 2})
	counter("venn.classify.sent", "By", map[attribute.Set]int64{with(): 123})

	if units["venn.classify.match.max"] != "By" {
		t.Errorf("venn.classify.match.max in %q, want By", units["venn.classify.match.max"])
	}
	h, ok := data["venn.classify.match.max"].(metricdata.Histogram[int64])
	if !ok {
		t.Fatalf("venn.classify.match.max is a %T, want an int64 Histogram", data["venn.classify.match.max"])
	}
	bounds, _ := metrics.Buckets("By")
	set := with(metrics.FallbackKey.Bool(false), metrics.RatioKey.String("1_to_10"))
	if len(h.DataPoints) != 1 || !h.DataPoints[0].Attributes.Equals(&set) || h.DataPoints[0].Count != 1 || h.DataPoints[0].Sum != 5000 || !slices.Equal(h.DataPoints[0].Bounds, bounds) {
		t.Errorf("venn.classify.match.max: %v, want one run of 5000 bytes with %v and the bytes' bounds", h.DataPoints, set.ToSlice())
	}
}
