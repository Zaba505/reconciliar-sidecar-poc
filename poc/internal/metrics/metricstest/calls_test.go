package metricstest_test

import (
	"context"
	"testing"

	"github.com/z5labs/bedrock"
	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"poc/internal/metrics/metricstest"
)

func TestCalls_counts_every_synchronous_call_by_instrument(t *testing.T) {
	tel := humustest.NewTelemetry()
	sdk, err := tel.Builder()(t.Context(), bedrock.Process{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	calls := metricstest.Count(sdk.MeterProvider)
	m := calls.Meter("test")
	ctx := t.Context()

	ic, _ := m.Int64Counter("ic")
	iu, _ := m.Int64UpDownCounter("iu")
	ih, _ := m.Int64Histogram("ih")
	ig, _ := m.Int64Gauge("ig")
	fc, _ := m.Float64Counter("fc")
	fu, _ := m.Float64UpDownCounter("fu")
	fh, _ := m.Float64Histogram("fh")
	fg, _ := m.Float64Gauge("fg")
	obs, err := m.Int64ObservableGauge("obs")
	if err != nil {
		t.Fatal(err)
	}
	observed := 0
	if _, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		observed++
		o.ObserveInt64(obs, 7)
		return nil
	}, obs); err != nil {
		t.Fatal(err)
	}

	for range 3 {
		ic.Add(ctx, 2)
	}
	iu.Add(ctx, -1)
	ih.Record(ctx, 5)
	ih.Record(ctx, 6)
	ig.Record(ctx, 1)
	fc.Add(ctx, 0.5)
	fu.Add(ctx, 0.5)
	fh.Record(ctx, 0.5)
	fg.Record(ctx, 0.5)

	want := map[string]int{"ic": 3, "iu": 1, "ih": 2, "ig": 1, "fc": 1, "fu": 1, "fh": 1, "fg": 1, "obs": 0, "none": 0}
	for name, n := range want {
		if got := calls.Of(name); got != n {
			t.Errorf("Of(%q) = %d, want %d", name, got, n)
		}
	}
	if got := calls.Total(); got != 11 {
		t.Errorf("Total() = %d, want 11", got)
	}

	// Every call reaches the wrapped provider, and so do callbacks, which
	// aren't counted.
	rm, err := tel.Metrics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]metricdata.Aggregation{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			got[m.Name] = m.Data
		}
	}
	if s, ok := got["ic"].(metricdata.Sum[int64]); !ok || s.DataPoints[0].Value != 6 {
		t.Errorf("ic = %v, want a sum of 6", got["ic"])
	}
	if h, ok := got["ih"].(metricdata.Histogram[int64]); !ok || h.DataPoints[0].Count != 2 {
		t.Errorf("ih = %v, want 2 recorded", got["ih"])
	}
	if g, ok := got["obs"].(metricdata.Gauge[int64]); !ok || g.DataPoints[0].Value != 7 || observed != 1 {
		t.Errorf("obs = %v after %d callbacks, want 7 after 1", got["obs"], observed)
	}
	if len(got) != 9 {
		t.Errorf("%d metrics exported, want 9", len(got))
	}
	if calls.Total() != 11 {
		t.Errorf("Total() = %d after an export, want 11: callbacks aren't counted", calls.Total())
	}

	calls.Reset()
	ic.Add(ctx, 1)
	if calls.Of("ic") != 1 || calls.Total() != 1 {
		t.Errorf("after Reset and one Add: Of(ic) = %d, Total() = %d, want 1 and 1", calls.Of("ic"), calls.Total())
	}
}
