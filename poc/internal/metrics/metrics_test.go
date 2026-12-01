package metrics_test

import (
	"context"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/z5labs/bedrock"
	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/spill"
)

func meterProvider(t *testing.T, tel *humustest.Telemetry) metric.MeterProvider {
	t.Helper()
	sdk, err := tel.Builder()(t.Context(), bedrock.Process{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return sdk.MeterProvider
}

// collect returns the data of each metric tel has, by name.
func collect(t *testing.T, tel *humustest.Telemetry) map[string]metricdata.Aggregation {
	t.Helper()
	rm, err := tel.Metrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]metricdata.Aggregation{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m.Data
		}
	}
	return out
}

func TestBuckets(t *testing.T) {
	cases := []struct {
		units         []string
		n             int
		first, last   float64
		factor        float64
		lastAtLeast   float64 // the last is about this
		lastLessThan  float64
		exactEndpoint bool
	}{
		// From 1 ms to about 70 minutes, doubling (23 boundaries).
		{units: []string{"s", "s/GiBy"}, n: 23, first: 1e-3, factor: 2, lastAtLeast: 69 * 60, lastLessThan: 71 * 60},
		// From 1 KiB to 1 TiB, by factors of 4 (16).
		{units: []string{"By"}, n: 16, first: 1 << 10, last: 1 << 40, factor: 4, exactEndpoint: true},
		// From 1 KiB·s to 1 PiB·s, by factors of 4 (21).
		{units: []string{"By.s"}, n: 21, first: 1 << 10, last: 1 << 50, factor: 4, exactEndpoint: true},
		// From 1 to about 4 billion, by factors of 4 (17).
		{units: []string{"{record}", "{key}", "{run}", "{worker}"}, n: 17, first: 1, factor: 4, lastAtLeast: 4e9, lastLessThan: 4.3e9},
		// From 1/8 to 8, doubling (7).
		{units: []string{"1"}, n: 7, first: 1.0 / 8, last: 8, factor: 2, exactEndpoint: true},
	}
	for _, c := range cases {
		for _, unit := range c.units {
			b, err := metrics.Buckets(unit)
			if err != nil {
				t.Errorf("%s: %v", unit, err)
				continue
			}
			if len(b) != c.n {
				t.Errorf("%s: %d boundaries, want %d", unit, len(b), c.n)
				continue
			}
			if b[0] != c.first {
				t.Errorf("%s: first boundary %v, want %v", unit, b[0], c.first)
			}
			last := b[len(b)-1]
			if c.exactEndpoint && last != c.last {
				t.Errorf("%s: last boundary %v, want %v", unit, last, c.last)
			}
			if !c.exactEndpoint && (last < c.lastAtLeast || last >= c.lastLessThan) {
				t.Errorf("%s: last boundary %v, want in [%v, %v)", unit, last, c.lastAtLeast, c.lastLessThan)
			}
			for i := 1; i < len(b); i++ {
				if r := b[i] / b[i-1]; math.Abs(r-c.factor) > 1e-9 {
					t.Errorf("%s: boundary %d is %v times the last, want %v", unit, i, r, c.factor)
					break
				}
			}
		}
	}
	for _, unit := range []string{"", "ms", "{}", "GiBy", "%"} {
		if _, err := metrics.Buckets(unit); err == nil {
			t.Errorf("Buckets(%q) succeeded, want an error: it has no set", unit)
		}
	}
	b, _ := metrics.Buckets("By")
	b[0] = 0
	if again, _ := metrics.Buckets("By"); again[0] != 1<<10 {
		t.Error("changing what Buckets returned changed the set")
	}
}

func TestHistograms_take_their_units_boundaries(t *testing.T) {
	tel := humustest.NewTelemetry()
	m := meterProvider(t, tel).Meter("test")
	units := []string{"s", "s/GiBy", "By", "By.s", "{record}", "1"}
	for i, unit := range units {
		f, err := metrics.Float64Histogram(m, fmt.Sprintf("f%d", i), unit, "a test histogram")
		if err != nil {
			t.Fatal(err)
		}
		f.Record(t.Context(), 1)
		n, err := metrics.Int64Histogram(m, fmt.Sprintf("i%d", i), unit, "a test histogram")
		if err != nil {
			t.Fatal(err)
		}
		n.Record(t.Context(), 1)
	}
	if _, err := metrics.Float64Histogram(m, "bad", "ms", "no set"); err == nil {
		t.Error("a histogram in ms was made, want an error")
	}
	data := collect(t, tel)
	for i, unit := range units {
		want, _ := metrics.Buckets(unit)
		f, n := fmt.Sprintf("f%d", i), fmt.Sprintf("i%d", i)
		if h, ok := data[f].(metricdata.Histogram[float64]); !ok || !slices.Equal(h.DataPoints[0].Bounds, want) {
			t.Errorf("Float64Histogram in %s: %v, want bounds %v", unit, data[f], want)
		}
		if h, ok := data[n].(metricdata.Histogram[int64]); !ok || !slices.Equal(h.DataPoints[0].Bounds, want) {
			t.Errorf("Int64Histogram in %s: %v, want bounds %v", unit, data[n], want)
		}
	}
}

func gauge(t *testing.T, data map[string]metricdata.Aggregation, name string) int64 {
	t.Helper()
	g, ok := data[name].(metricdata.Gauge[int64])
	if !ok || len(g.DataPoints) != 1 {
		t.Fatalf("%s: %v, want one int64 gauge point", name, data[name])
	}
	return g.DataPoints[0].Value
}

func TestPeaks_are_since_the_previous_export(t *testing.T) {
	tel := humustest.NewTelemetry()
	in, err := metrics.New(meterProvider(t, tel))
	if err != nil {
		t.Fatal(err)
	}
	host := humustest.NewHost(t)
	pool := mem.NewPool(1 << 20)
	disk := spill.NewDisk(host.FS(), 1<<20)
	if err := in.Observe(metrics.Sources{Memory: pool, Disk: disk, Runs: func() metrics.RunCounts { return metrics.RunCounts{} }}); err != nil {
		t.Fatal(err)
	}

	hold := func(memBytes, diskBytes int64) {
		t.Helper()
		if err := pool.Reserve(memBytes); err != nil {
			t.Fatal(err)
		}
		pool.Release(memBytes)
		if err := disk.Reserve(diskBytes); err != nil {
			t.Fatal(err)
		}
		disk.Release(diskBytes)
	}

	hold(1000, 5000)
	first := collect(t, tel)
	if p := gauge(t, first, "venn.memory.peak"); p != 1000 {
		t.Errorf("first export: venn.memory.peak = %d, want 1000", p)
	}
	if p := gauge(t, first, "venn.disk.peak"); p != 5000 {
		t.Errorf("first export: venn.disk.peak = %d, want 5000", p)
	}

	// Less since the first export: the peaks are this window's, not the
	// most since startup.
	hold(300, 700)
	if err := pool.Reserve(100); err != nil { // still held at the export
		t.Fatal(err)
	}
	second := collect(t, tel)
	if p := gauge(t, second, "venn.memory.peak"); p != 300 {
		t.Errorf("second export: venn.memory.peak = %d, want 300", p)
	}
	if p := gauge(t, second, "venn.disk.peak"); p != 700 {
		t.Errorf("second export: venn.disk.peak = %d, want 700", p)
	}

	// Nothing reserved since: the peak is what is still held.
	third := collect(t, tel)
	if p := gauge(t, third, "venn.memory.peak"); p != 100 {
		t.Errorf("third export: venn.memory.peak = %d, want the 100 still reserved", p)
	}
	if p := gauge(t, third, "venn.disk.peak"); p != 0 {
		t.Errorf("third export: venn.disk.peak = %d, want 0", p)
	}
	if pool.Peak() != 1000 || disk.Peak() != 5000 {
		t.Errorf("Peak = %d and %d, want the most since startup, 1000 and 5000", pool.Peak(), disk.Peak())
	}
}

func TestError_carries_the_run_only_when_known(t *testing.T) {
	tel := humustest.NewTelemetry()
	in, err := metrics.New(meterProvider(t, tel))
	if err != nil {
		t.Fatal(err)
	}
	in.Error(t.Context(), "venn.v1.Venn/SealRun", "ERROR_REASON_RUN_NOT_FOUND", nil)
	in.Error(t.Context(), "venn.v1.Venn/Classify", "ERROR_REASON_HOT_KEY", &metrics.Run{Algorithm: "sort_merge"})
	sum, ok := collect(t, tel)["venn.errors"].(metricdata.Sum[int64])
	if !ok {
		t.Fatal("venn.errors is not an int64 Sum")
	}
	want := []attribute.Set{
		attribute.NewSet(metrics.MethodKey.String("venn.v1.Venn/SealRun"), metrics.ReasonKey.String("RUN_NOT_FOUND")),
		attribute.NewSet(metrics.MethodKey.String("venn.v1.Venn/Classify"), metrics.ReasonKey.String("HOT_KEY"),
			metrics.AlgorithmKey.String("sort_merge"), metrics.WorkloadKey.String("")),
	}
	if len(sum.DataPoints) != len(want) {
		t.Fatalf("%d data points, want %d", len(sum.DataPoints), len(want))
	}
	for _, w := range want {
		if !slices.ContainsFunc(sum.DataPoints, func(p metricdata.DataPoint[int64]) bool { return p.Attributes.Equals(&w) && p.Value == 1 }) {
			t.Errorf("no point of 1 with %v: %v", w.ToSlice(), sum.DataPoints)
		}
	}
}

func TestDiscard_records_nothing(t *testing.T) {
	in := metrics.Discard()
	in.RunCreated(t.Context(), metrics.Run{})
	in.Workers(t.Context(), 1)
	src := metrics.Sources{Memory: mem.NewPool(1), Disk: spill.NewDisk(nil, 1), Runs: func() metrics.RunCounts { return metrics.RunCounts{} }}
	if err := in.Observe(src); err != nil {
		t.Fatal(err)
	}
}

func TestObserve_needs_its_sources_and_is_called_once(t *testing.T) {
	src := metrics.Sources{Memory: mem.NewPool(1), Disk: spill.NewDisk(nil, 1), Runs: func() metrics.RunCounts { return metrics.RunCounts{} }}
	for name, missing := range map[string]metrics.Sources{
		"no Memory": {Disk: src.Disk, Runs: src.Runs},
		"no Disk":   {Memory: src.Memory, Runs: src.Runs},
		"no Runs":   {Memory: src.Memory, Disk: src.Disk},
	} {
		if err := metrics.Discard().Observe(missing); err == nil {
			t.Errorf("%s: Observe succeeded, want an error rather than a panic at export", name)
		}
	}
	in := metrics.Discard()
	if err := in.Observe(src); err != nil {
		t.Fatal(err)
	}
	if err := in.Observe(src); err == nil {
		t.Error("a second Observe succeeded, want an error: two callbacks would split the peaks")
	}
}
