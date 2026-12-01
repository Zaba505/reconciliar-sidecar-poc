package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/z5labs/humus"
	"github.com/z5labs/humus/grpc/grpcserver/grpcservertest"
	"github.com/z5labs/humus/humustest"
	"github.com/z5labs/humus/telemetry"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	collmetricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/metrics"
)

// instrument is one of the sidecar's instruments, as the proposal's tables
// list it (docs/proposal/v2/metrics.md). Later stories add rows.
type instrument struct {
	name string
	kind string // Counter, UpDownCounter, Gauge or Histogram
	unit string
	// attrs are the keys every data point carries, and optional those a
	// data point may carry besides. No other key is allowed.
	attrs, optional []string
}

// runAttrs are the attributes every metric about a run carries.
var runAttrs = []string{"venn.join.algorithm", "venn.workload"}

// finalAttrs are the attributes of a histogram recorded once per run, at
// Seal or at the run's end.
var finalAttrs = slices.Concat(runAttrs, []string{"venn.join.fallback", "venn.run.budget_ratio"})

var instruments = []instrument{
	{name: "venn.memory.reserved", kind: "UpDownCounter", unit: "By"},
	{name: "venn.memory.idle", kind: "UpDownCounter", unit: "By"},
	{name: "venn.memory.peak", kind: "Gauge", unit: "By"},
	{name: "venn.disk.used", kind: "UpDownCounter", unit: "By"},
	{name: "venn.disk.peak", kind: "Gauge", unit: "By"},
	{name: "venn.workers.active", kind: "UpDownCounter", unit: "{worker}"},
	{name: "venn.run.count", kind: "UpDownCounter", unit: "{run}", attrs: []string{"venn.run.state"}},
	{name: "venn.config", kind: "Gauge", unit: "1", attrs: []string{"venn.setting"}},
	{name: "venn.run.created", kind: "Counter", unit: "{run}", attrs: runAttrs},
	{name: "venn.run.ended", kind: "Counter", unit: "{run}", attrs: slices.Concat(runAttrs, []string{"venn.run.outcome"})},
	{name: "venn.errors", kind: "Counter", unit: "{error}", attrs: []string{"rpc.method", "venn.error.reason"}, optional: runAttrs},
	{name: "venn.run.data", kind: "Histogram", unit: "By", attrs: finalAttrs},
	{name: "venn.run.duration", kind: "Histogram", unit: "s", attrs: slices.Concat(finalAttrs, []string{"venn.phase"})},
	{name: "venn.run.io", kind: "Histogram", unit: "By", attrs: slices.Concat(finalAttrs, []string{"disk.io.direction"})},
	{name: "venn.run.files", kind: "Histogram", unit: "{file}", attrs: finalAttrs},
	{name: "venn.disk.read_streams", kind: "Histogram", unit: "{stream}", attrs: slices.Concat(runAttrs, []string{"venn.phase"})},
	{name: "venn.time", kind: "Counter", unit: "s", attrs: slices.Concat(runAttrs, []string{"venn.phase", "venn.activity"}), optional: []string{"venn.memory.wait.cause"}},
	{name: "venn.run.compute", kind: "Histogram", unit: "s", attrs: slices.Concat(finalAttrs, []string{"venn.phase"})},
	{name: "venn.run.cost", kind: "Histogram", unit: "s/GiBy", attrs: slices.Concat(finalAttrs, []string{"venn.phase", "venn.cost.kind"})},
}

// runtimeMetrics are some of the Go runtime's metrics the sidecar exports.
var runtimeMetrics = []string{"go.memory.used", "go.memory.gc.goal", "go.goroutine.count", "go.schedule.duration"}

// exercise makes the sidecar record every instrument: a run classified and
// deleted, a run failed and deleted, a run deleted unclassified, a run left
// open for shutdown, and an error for a run that doesn't exist. It returns
// the runs' IDs.
func exercise(t *testing.T, a *testApp) []string {
	t.Helper()
	ctx := t.Context()

	classified := a.create(t)
	// A client that takes a moment to make each message, so that the
	// bubble's clock moves and venn.time has some.
	if err := a.ingestSlowly(ctx, time.Millisecond, batches(classified, testRecords(300), 50)...); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if _, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: classified}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.classify(ctx, &vennv1.ClassifyRequest{RunId: classified}); err != nil {
		t.Fatalf("Classify: %v", err)
	}

	failed := a.create(t)
	records := testRecords(3)
	other := &vennv1.RunId{Value: uuid.Must(uuid.NewV7()).String()}
	err := a.ingest(ctx, batch(failed, records[0].Side, records[0]), batch(other, records[1].Side, records[1]))
	wantErr(t, "Ingest naming two runs", err, codes.InvalidArgument, vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST)

	unclassified := a.create(t)
	open := a.create(t)
	for _, id := range []*vennv1.RunId{classified, failed, unclassified} {
		if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
	}

	_, err = a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: other})
	wantErr(t, "SealRun of no run", err, codes.NotFound, vennv1.ErrorReason_ERROR_REASON_RUN_NOT_FOUND)
	return []string{classified.GetValue(), failed.GetValue(), unclassified.GetValue(), open.GetValue(), other.GetValue()}
}

// find returns the metric named name, and whether there is one.
func find(rm metricdata.ResourceMetrics, name string) (metricdata.Metrics, bool) {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m, true
			}
		}
	}
	return metricdata.Metrics{}, false
}

// point is one data point: its attributes and its value, or its count for
// a histogram.
type point struct {
	attrs  attribute.Set
	value  float64
	bounds []float64
}

// points returns m's kind and its data points.
func points(m metricdata.Metrics) (string, []point) {
	var kind string
	var out []point
	switch d := m.Data.(type) {
	case metricdata.Sum[int64]:
		kind = map[bool]string{true: "Counter", false: "UpDownCounter"}[d.IsMonotonic]
		for _, p := range d.DataPoints {
			out = append(out, point{attrs: p.Attributes, value: float64(p.Value)})
		}
	case metricdata.Sum[float64]:
		kind = map[bool]string{true: "Counter", false: "UpDownCounter"}[d.IsMonotonic]
		for _, p := range d.DataPoints {
			out = append(out, point{attrs: p.Attributes, value: p.Value})
		}
	case metricdata.Gauge[int64]:
		kind = "Gauge"
		for _, p := range d.DataPoints {
			out = append(out, point{attrs: p.Attributes, value: float64(p.Value)})
		}
	case metricdata.Gauge[float64]:
		kind = "Gauge"
		for _, p := range d.DataPoints {
			out = append(out, point{attrs: p.Attributes, value: p.Value})
		}
	case metricdata.Histogram[int64]:
		kind = "Histogram"
		for _, p := range d.DataPoints {
			out = append(out, point{attrs: p.Attributes, value: float64(p.Count), bounds: p.Bounds})
		}
	case metricdata.Histogram[float64]:
		kind = "Histogram"
		for _, p := range d.DataPoints {
			out = append(out, point{attrs: p.Attributes, value: float64(p.Count), bounds: p.Bounds})
		}
	default:
		kind = "unknown"
	}
	return kind, out
}

// value returns the sum of m's data points whose attributes include want.
func value(m metricdata.Metrics, want ...attribute.KeyValue) float64 {
	_, ps := points(m)
	var sum float64
	for _, p := range ps {
		if slices.IndexFunc(want, func(kv attribute.KeyValue) bool {
			v, ok := p.attrs.Value(kv.Key)
			return !ok || v != kv.Value
		}) < 0 {
			sum += p.value
		}
	}
	return sum
}

// keys returns the attribute keys of s.
func keys(s attribute.Set) []string {
	var out []string
	for _, kv := range s.ToSlice() {
		out = append(out, string(kv.Key))
	}
	return out
}

func TestMetrics_instruments(t *testing.T) {
	var rm metricdata.ResourceMetrics
	var ids []string
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, nil)
		ids = exercise(t, a)
		a.stop(t)
		var err error
		if rm, err = a.tel.Metrics(t.Context()); err != nil {
			t.Fatal(err)
		}
	})

	for _, in := range instruments {
		t.Run(in.name, func(t *testing.T) {
			m, ok := find(rm, in.name)
			if !ok {
				t.Fatal("not exported")
			}
			if m.Unit != in.unit {
				t.Errorf("unit %q, want %q", m.Unit, in.unit)
			}
			if m.Description == "" {
				t.Error("no description")
			}
			kind, ps := points(m)
			if kind != in.kind {
				t.Errorf("kind %s, want %s", kind, in.kind)
			}
			if len(ps) == 0 {
				t.Error("no data points")
			}
			want, err := metrics.Buckets(in.unit)
			for _, p := range ps {
				got := keys(p.attrs)
				for _, k := range in.attrs {
					if !slices.Contains(got, k) {
						t.Errorf("a point lacks %s: %v", k, got)
					}
				}
				for _, k := range got {
					if !slices.Contains(in.attrs, k) && !slices.Contains(in.optional, k) {
						t.Errorf("a point carries %s, which it shouldn't: a run ID or a setting would make a series per run", k)
					}
				}
				for _, kv := range p.attrs.ToSlice() {
					if v := kv.Value.Emit(); slices.Contains(ids, v) {
						t.Errorf("%s carries a run ID, %s", kv.Key, v)
					}
				}
				if kind == "Histogram" {
					if err != nil {
						t.Errorf("unit %q: %v", in.unit, err)
					} else if !slices.Equal(p.bounds, want) {
						t.Errorf("bounds %v, want %s's %v", p.bounds, in.unit, want)
					}
				}
			}
		})
	}
	for _, name := range runtimeMetrics[:3] { // go.schedule.duration needs the producer only Telemetry adds
		if _, ok := find(rm, name); !ok {
			t.Errorf("%s not exported", name)
		}
	}
}

func TestMetrics_runs_end_once_by_outcome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, nil)
		exercise(t, a)

		live, err := a.tel.Metrics(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		count, _ := find(live, "venn.run.count")
		for state, want := range map[string]float64{"open": 1, "sealed": 0, "failed": 0} {
			if got := value(count, metrics.StateKey.String(state)); got != want {
				t.Errorf("venn.run.count{%s} = %v, want %v", state, got, want)
			}
		}
		ended, _ := find(live, "venn.run.ended")
		if got := value(ended); got != 3 {
			t.Errorf("before shutdown, venn.run.ended = %v, want 3: the runs deleted", got)
		}

		a.stop(t)
		rm, err := a.tel.Metrics(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		run := []attribute.KeyValue{metrics.AlgorithmKey.String("sort_merge"), metrics.WorkloadKey.String("")}
		created, _ := find(rm, "venn.run.created")
		if got := value(created, run...); got != 4 {
			t.Errorf("venn.run.created = %v, want 4", got)
		}
		ended, _ = find(rm, "venn.run.ended")
		for outcome, want := range map[metrics.Outcome]float64{metrics.Classified: 1, metrics.Failed: 1, metrics.Unclassified: 2} {
			if got := value(ended, append(run, metrics.OutcomeKey.String(string(outcome)))...); got != want {
				t.Errorf("venn.run.ended{%s} = %v, want %v", outcome, got, want)
			}
		}
		if got := value(ended); got != 4 {
			t.Errorf("venn.run.ended = %v, want 4: every run once", got)
		}
	})
}

func TestMetrics_errors_by_method_and_reason(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, nil)
		exercise(t, a)
		_, err := a.client.DeleteRun(t.Context(), &vennv1.DeleteRunRequest{RunId: &vennv1.RunId{Value: "not-a-uuid"}})
		wantErr(t, "DeleteRun of a bad ID", err, codes.InvalidArgument, vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
		a.stop(t)
		rm, err := a.tel.Metrics(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		m, ok := find(rm, "venn.errors")
		if !ok {
			t.Fatal("venn.errors not exported")
		}
		enc := func(kvs ...attribute.KeyValue) string {
			s := attribute.NewSet(kvs...)
			return s.Encoded(attribute.DefaultEncoder())
		}
		want := map[string]float64{
			// The run is known: the stream's first message named it.
			enc(metrics.MethodKey.String("venn.v1.Venn/Ingest"), metrics.ReasonKey.String("INVALID_REQUEST"),
				metrics.AlgorithmKey.String("sort_merge"), metrics.WorkloadKey.String("")): 1,
			// The run is not.
			enc(metrics.MethodKey.String("venn.v1.Venn/SealRun"), metrics.ReasonKey.String("RUN_NOT_FOUND")):     1,
			enc(metrics.MethodKey.String("venn.v1.Venn/DeleteRun"), metrics.ReasonKey.String("INVALID_REQUEST")): 1,
		}
		got := map[string]float64{}
		_, ps := points(m)
		for _, p := range ps {
			got[enc(p.attrs.ToSlice()...)] += p.value
		}
		if !maps.Equal(got, want) {
			t.Errorf("venn.errors = %v, want %v", got, want)
		}
	})
}

func TestMetrics_config_and_pool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, map[string]string{"VENN_JOIN_PARALLELISM": "3"})
		defer a.stop(t)
		rm, err := a.tel.Metrics(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		config, _ := find(rm, "venn.config")
		want := map[string]float64{
			"memory_budget":      testCgroupLimit * 7 / 10,
			"disk_limit":         1 << 30,
			"join_parallelism":   3,
			"max_runs":           8,
			"max_match_bytes":    3 << 20,
			"output_batch_bytes": 1 << 20,
		}
		_, ps := points(config)
		got := map[string]float64{}
		for _, p := range ps {
			v, _ := p.attrs.Value(metrics.SettingKey)
			got[v.AsString()] = p.value
		}
		if !maps.Equal(got, want) {
			t.Errorf("venn.config = %v, want %v", got, want)
		}
		// The Manager's spill write buffer is reserved for its life.
		reserved, _ := find(rm, "venn.memory.reserved")
		if value(reserved) <= 0 {
			t.Errorf("venn.memory.reserved = %v, want the write buffer's", value(reserved))
		}
	})
}

// collector is an OTLP metrics receiver that keeps the names of the metrics
// it is sent.
type collector struct {
	collmetricpb.UnimplementedMetricsServiceServer
	mu    sync.Mutex
	names map[string]bool
	ended int64 // venn.run.ended's total in the last export with it
	// The resource's attributes, as strings, in the last export.
	resource map[string]string
}

func (c *collector) Export(_ context.Context, req *collmetricpb.ExportMetricsServiceRequest) (*collmetricpb.ExportMetricsServiceResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rm := range req.GetResourceMetrics() {
		c.resource = map[string]string{}
		for _, kv := range rm.GetResource().GetAttributes() {
			v := kv.GetValue().GetStringValue()
			if b, ok := kv.GetValue().GetValue().(*commonpb.AnyValue_BoolValue); ok {
				v = strconv.FormatBool(b.BoolValue)
			}
			c.resource[kv.GetKey()] = v
		}
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				c.names[m.GetName()] = true
				if m.GetName() == "venn.run.ended" {
					c.ended = 0
					for _, p := range m.GetSum().GetDataPoints() {
						c.ended += p.GetAsInt()
					}
				}
			}
		}
	}
	return &collmetricpb.ExportMetricsServiceResponse{}, nil
}

// consoleNames returns the names of the metrics in the console exporter's
// output, among the log records.
func consoleNames(t *testing.T, stdout string) map[string]bool {
	t.Helper()
	names := map[string]bool{}
	dec := json.NewDecoder(strings.NewReader(stdout))
	for {
		var v struct {
			ScopeMetrics []struct {
				Metrics []struct{ Name string }
			}
		}
		if err := dec.Decode(&v); errors.Is(err, io.EOF) {
			return names
		} else if err != nil {
			t.Fatalf("stdout is not JSON: %v", err)
		}
		for _, sm := range v.ScopeMetrics {
			for _, m := range sm.Metrics {
				names[m.Name] = true
			}
		}
	}
}

func TestMetrics_exported_over_otlp_and_to_the_console(t *testing.T) {
	for _, exporter := range []string{"console", "otlp"} {
		t.Run(exporter, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newTestEnv(t)
				col := &collector{names: map[string]bool{}}
				if exporter == "otlp" {
					lis, err := e.host.Listen("tcp", "localhost:4317")
					if err != nil {
						t.Fatal(err)
					}
					srv := grpc.NewServer()
					collmetricpb.RegisterMetricsServiceServer(srv, col)
					go func() { _ = srv.Serve(lis) }()
					defer srv.Stop()
				}
				p, exit := humustest.Start(t, initForTest(e.cgroup),
					humustest.WithApp(humus.WithHost(e.host.Host()), humus.WithTelemetry(Telemetry)),
					humustest.WithEnv(e.with(map[string]string{"VENN_LISTEN": ":7443", "VENN_METRICS_EXPORTER": exporter, "HOSTNAME": "venn-0"})),
				)
				synctest.Wait()
				a := &testApp{env: e, client: vennv1.NewVennClient(grpcservertest.NewClient(t, e.host, "localhost:7443", e.ca.Pool()))}
				exercise(t, a)
				p.Signal(syscall.SIGTERM)
				if st := <-exit; st.Code() != 0 {
					t.Fatalf("exit %d: %v", st.Code(), st.Cause())
				}

				names := col.names
				if exporter == "console" {
					names = consoleNames(t, p.Stdout())
				} else if col.ended != 4 {
					// The last export follows shutdown's runs.Close, which
					// ends the run left open.
					t.Errorf("venn.run.ended = %d in the last export, want 4", col.ended)
				}
				if exporter == "otlp" {
					dir := dataDirOf(t, e.env["VENN_DATA_DIR"])
					want := map[string]string{
						"service.name":            "venn-sidecar",
						"service.instance.id":     "venn-0",
						"venn.data_dir.fs_type":   dir.FSType,
						"venn.data_dir.direct_io": strconv.FormatBool(dir.DirectIO),
					}
					if !maps.Equal(col.resource, want) {
						t.Errorf("resource %v, want %v: the instance ID run reports carry, and the data directory's file system", col.resource, want)
					}
				}
				for _, in := range instruments {
					if !names[in.name] {
						t.Errorf("%s not exported", in.name)
					}
				}
				for _, name := range runtimeMetrics {
					if !names[name] {
						t.Errorf("%s not exported", name)
					}
				}
			})
		})
	}
}

// TestMetricExporter_ignores_the_OTEL_variables checks that the exporters
// keep cumulative sums and explicit-bucket histograms whatever the
// environment asks for, so that every histogram keeps its unit's
// boundaries.
func TestMetricExporter_ignores_the_OTEL_variables(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE", "delta")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION", "base2_exponential_bucket_histogram")
	s := telemetry.DefaultSettings()
	refuse := func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("no network") }
	for _, e := range []telemetry.Exporter{telemetry.ExporterConsole, telemetry.ExporterOTLP} {
		exp, closeExp, err := metricExporter(e, s.OTLP, refuse, io.Discard)
		if err != nil {
			t.Fatalf("%s: %v", e, err)
		}
		if a := exp.Aggregation(sdkmetric.InstrumentKindHistogram); !reflect.DeepEqual(a, sdkmetric.DefaultAggregationSelector(sdkmetric.InstrumentKindHistogram)) {
			t.Errorf("%s: histograms aggregate as %#v, want explicit buckets", e, a)
		}
		if tp := exp.Temporality(sdkmetric.InstrumentKindCounter); tp != metricdata.CumulativeTemporality {
			t.Errorf("%s: counters are %v, want cumulative", e, tp)
		}
		if err := errors.Join(exp.Shutdown(t.Context()), closeExp()); err != nil {
			t.Errorf("%s: %v", e, err)
		}
	}
}
