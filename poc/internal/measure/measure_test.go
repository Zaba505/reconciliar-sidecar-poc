package measure_test

import (
	"context"
	"log/slog"
	"math"
	"testing"
	"time"

	"github.com/z5labs/bedrock"
	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/measure"
	"poc/internal/metrics"
)

// ratios returns venn.run.data's points, by venn.run.budget_ratio.
func ratios(t *testing.T, tel *humustest.Telemetry) map[string]uint64 {
	t.Helper()
	rm, err := tel.Metrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]uint64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "venn.run.data" {
				continue
			}
			for _, p := range m.Data.(metricdata.Histogram[int64]).DataPoints {
				v, _ := p.Attributes.Value(metrics.RatioKey)
				out[v.AsString()] += p.Count
			}
		}
	}
	return out
}

// TestRecorder_budget_ratio ends runs on each side of every
// venn.run.budget_ratio boundary: a run's data over the memory budget is
// under 1, 1 to 10, 10 to 100, or 100 and over, each class including its
// lower bound.
func TestRecorder_budget_ratio(t *testing.T) {
	const budget = 1000
	cases := []struct {
		data uint64
		want string
	}{
		{0, "under_1"},
		{budget - 1, "under_1"},
		{budget, "1_to_10"},
		{10*budget - 1, "1_to_10"},
		{10 * budget, "10_to_100"},
		{100*budget - 1, "10_to_100"},
		{100 * budget, "over_100"},
		{1 << 62, "over_100"},
	}
	for _, c := range cases {
		tel := humustest.NewTelemetry()
		sdk, err := tel.Builder()(t.Context(), bedrock.Process{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		inst, err := metrics.New(sdk.MeterProvider)
		if err != nil {
			t.Fatal(err)
		}
		r := measure.New(inst, metrics.Run{Algorithm: "sort_merge"}, &vennv1.Sidecar{MemoryBudgetBytes: budget}, 0, nil)
		// The data is both sides' keys and values.
		var left, right measure.Side
		left.KeyBytes, left.ValueBytes = c.data/4, c.data/4
		right.KeyBytes, right.ValueBytes = c.data/4, c.data-3*(c.data/4)
		r.Sealed([2]measure.Side{left, right}, nil, 0, nil, measure.Footprint{}, measure.Footprint{})
		r.ClassifyOK(t.Context(), measure.Classify{Wall: time.Second})
		got := ratios(t, tel)
		if len(got) != 1 || got[c.want] != 1 {
			t.Errorf("a run of %d bytes under a %d-byte budget: %v, want one %s", c.data, budget, got, c.want)
		}
		if m := metrics.BudgetRatio(c.data, budget); m != c.want {
			t.Errorf("BudgetRatio(%d, %d) = %s, want %s", c.data, budget, m, c.want)
		}
	}
}

func TestRecorder_ClassifyOK_before_Seal_records_nothing(t *testing.T) {
	tel := humustest.NewTelemetry()
	sdk, err := tel.Builder()(t.Context(), bedrock.Process{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	inst, err := metrics.New(sdk.MeterProvider)
	if err != nil {
		t.Fatal(err)
	}
	r := measure.New(inst, metrics.Run{}, &vennv1.Sidecar{MemoryBudgetBytes: 1}, 0, nil)
	r.ClassifyOK(t.Context(), measure.Classify{})
	if got := ratios(t, tel); len(got) != 0 {
		t.Errorf("venn.run.data %v for a run never sealed, want nothing", got)
	}
}

func TestSide(t *testing.T) {
	var s measure.Side
	s.Add([]byte("key"), []byte("value"))
	s.Add(nil, nil)
	s.OrderBreaks = 1
	var o measure.Side
	o.Add([]byte("k"), make([]byte, 10))
	o.OrderBreaks = 2
	s.Merge(&o)
	want := measure.Side{Records: 3, KeyBytes: 4, ValueBytes: 15, OrderBreaks: 3}
	// Keys of 0, 1 and 3 bytes; values of 0, 5 and 10.
	want.KeySizes[0], want.KeySizes[1], want.KeySizes[2] = 1, 1, 1
	want.ValueSizes[0], want.ValueSizes[3], want.ValueSizes[4] = 1, 1, 1
	if s != want || s.Bytes() != 19 {
		t.Errorf("Side = %+v with %d bytes, want %+v", s, s.Bytes(), want)
	}
}

func TestSizeClass(t *testing.T) {
	for _, c := range []struct{ n, want int }{
		{0, 0}, {1, 1}, {2, 2}, {3, 2}, {4, 3}, {7, 3}, {8, 4}, {1023, 10}, {1024, 11},
		{1<<31 - 1, 31}, {1 << 31, 32}, {1 << 40, 32},
	} {
		if got := measure.SizeClass(c.n); got != c.want {
			t.Errorf("SizeClass(%d) = %d, want %d", c.n, got, c.want)
		}
	}
}

// TestLogValue_reads_back reads every kind of field of a report back from
// its log value: messages, maps, lists, and zeros, which a set message
// keeps so that each record has the same names.
func TestLogValue_reads_back(t *testing.T) {
	reports := []proto.Message{
		&vennv1.SealReport{
			Data: &vennv1.DataShape{
				Left:                 &vennv1.SideShape{Records: 3, KeyBytes: 1 << 40, ValueBytes: 1<<64 - 1, ValueSizes: []uint64{0, 2, 1}, PartitionSkew: []float64{1.5, 2.25}},
				Right:                &vennv1.SideShape{},
				SidesOverlap:         0.125,
				KeysBoth:             7,
				StreamsMaxConcurrent: 2,
			},
			NeedBytes:   map[string]uint64{"sort_merge": 1 << 20, "hash": 3 << 30},
			Ingest:      &vennv1.Usage{WallSeconds: 1.5, Seconds: map[string]float64{"compute": 0.75}, Read: &vennv1.IoTotals{Bytes: 9}},
			Seal:        &vennv1.Usage{},
			Sidecar:     &vennv1.Sidecar{Id: "venn-0", MemoryBudgetBytes: 1 << 30, SpillCodec: "s2", DataDirDirectIo: true},
			Diagnostics: map[string]float64{"sort_merge.sort_seconds": 0.5},
		},
		&vennv1.ClassifyReport{
			Results:       &vennv1.ResultTotals{Matches: 4, LeftOnly: &vennv1.RegionTotals{Records: 2, ValueBytes: 20}},
			Usage:         &vennv1.Usage{WallSeconds: 3},
			Workers:       2,
			MemoryGranted: 0.5,
		},
		&vennv1.ClassifyReport{},
	}
	for _, want := range reports {
		v := measure.LogValue(want)
		got := want.ProtoReflect().New().Interface()
		if err := measure.ReadLogValue(v, got); err != nil {
			t.Errorf("%v: %v", want, err)
			continue
		}
		if !proto.Equal(got, want) {
			t.Errorf("read back %v, want %v", got, want)
		}
	}

	// What a log can't hold as a number goes as protojson writes it: a
	// uint64 above MaxInt64, which the OpenTelemetry bridge would make a
	// float, and the floats JSON has no numbers for.
	odd := &vennv1.ClassifyReport{
		Results:     &vennv1.ResultTotals{Matches: math.MaxInt64 + 1},
		Diagnostics: map[string]float64{"nan": math.NaN(), "inf": math.Inf(1), "-inf": math.Inf(-1)},
	}
	v := measure.LogValue(odd)
	var back vennv1.ClassifyReport
	if err := measure.ReadLogValue(v, &back); err != nil {
		t.Fatalf("read back %v: %v", odd, err)
	}
	if m := back.GetResults().GetMatches(); m != math.MaxInt64+1 {
		t.Errorf("matches read back %d, want %d", m, uint64(math.MaxInt64+1))
	}
	if d := back.GetDiagnostics(); !math.IsNaN(d["nan"]) || !math.IsInf(d["inf"], 1) || !math.IsInf(d["-inf"], -1) {
		t.Errorf("diagnostics read back %v, want NaN, +Inf and -Inf", d)
	}
	for _, a := range v.Group() {
		if a.Key == "results" {
			if m := a.Value.Group()[0]; m.Key != "matches" || m.Value.Kind() != slog.KindString {
				t.Errorf("results' first field %v, want matches as a decimal string", m)
			}
		}
	}

	// Every scalar field of a set message is there, zero or not, named as
	// in venn.proto; an unset message is not.
	v = measure.LogValue(&vennv1.ClassifyReport{Usage: &vennv1.Usage{}})
	names := map[string]slog.Value{}
	for _, a := range v.Group() {
		names[a.Key] = a.Value
	}
	for _, name := range []string{"usage", "workers", "memory_granted"} {
		if _, ok := names[name]; !ok {
			t.Errorf("no %s in %v", name, v)
		}
	}
	if _, ok := names["results"]; ok {
		t.Errorf("results, which isn't set, in %v", v)
	}
	if u := names["usage"]; u.Kind() != slog.KindGroup || len(u.Group()) == 0 {
		t.Errorf("usage %v, want a group of its zero fields", u)
	}
}
