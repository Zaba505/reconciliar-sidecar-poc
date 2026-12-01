package run

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/join"
	"poc/internal/metrics"
	"poc/internal/metrics/metricstest"
	"poc/internal/oracle"
)

// The instruments of the results' totals recorded at a run's end.
var totalsInstruments = []string{"venn.classify.records", "venn.classify.bytes", "venn.classify.matches", "venn.classify.match.max"}

// classified is what one Classify sent.
type classified struct {
	sent    int64 // the encoded bytes of its batches the client took
	batches int
	report  *vennv1.ClassifyReport
}

// classifyRegions joins r with the filter of regions. stop, if not nil, is
// called before each batch is taken, with the batches taken so far, and
// fails the send with its error.
func classifyRegions(ctx context.Context, r *Run, regions []vennv1.Region, stop func(batches int) error) (classified, error) {
	var c classified
	err := r.Classify(ctx, join.NewFilter(regions), func(resp *vennv1.ClassifyResponse) error {
		if resp.GetReport() != nil {
			c.report = proto.CloneOf(resp.GetReport())
			return nil
		}
		if stop != nil {
			if err := stop(c.batches); err != nil {
				return err
			}
		}
		c.batches++
		c.sent += int64(proto.Size(resp))
		return nil
	})
	return c, err
}

// newTotalsRun returns a sealed run of random records on a run manager
// whose instruments are counted by calls and exported to tel, with the
// records as the oracle takes them.
func newTotalsRun(t *testing.T, tel *humustest.Telemetry, calls **metricstest.Calls, maxMatch int64, recs []oracle.Record) (*env, *Run) {
	t.Helper()
	*calls = metricstest.Count(meterProvider(t, tel))
	e := newMetricsEnv(t, *calls, &recorder{})
	e.m.cfg.MaxMatchBytes = maxMatch
	_, r := e.create(t)
	msgs, _ := messages(recs, 50)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	return e, r
}

// TestResults_counted_once_per_run classifies a run after a Classify that
// was cancelled and one whose client went away, then three times with
// different filters: each OK Classify reports the oracle's totals, and the
// run records them once, at its first OK Classify, with nothing of the
// failed ones added. venn.classify.sent counts the batches of every
// Classify, once per task at most.
func TestResults_counted_once_per_run(t *testing.T) {
	tel := humustest.NewTelemetry()
	var calls *metricstest.Calls
	recs := randomRecords(rand.New(rand.NewPCG(19, 19)), 6000, 700, 60)
	_, r := newTotalsRun(t, tel, &calls, 0, recs)
	want := oracle.Totals(oracle.Classify(recs))
	if want.GetMatches() == 0 || want.GetLeftOnly().GetRecords() == 0 || want.GetRightOnly().GetRecords() == 0 {
		t.Fatalf("the data has a region with no results: %v", want)
	}

	var sent int64 // by every Classify
	ctx, cancel := context.WithCancel(t.Context())
	c, err := classifyRegions(ctx, r, nil, func(batches int) error {
		if batches == 3 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled Classify: %v, want it cancelled", err)
	}
	sent += c.sent
	gone := errors.New("client went away")
	c, err = classifyRegions(t.Context(), r, []vennv1.Region{vennv1.Region_REGION_BOTH}, func(batches int) error {
		if batches == 5 {
			return gone
		}
		return nil
	})
	if !errors.Is(err, gone) {
		t.Fatalf("a Classify whose client went away: %v, want the send's error", err)
	}
	sent += c.sent
	for _, name := range totalsInstruments {
		if n := calls.Of(name); n != 0 {
			t.Errorf("%s recorded %d times by Classifies that failed", name, n)
		}
	}

	tasks := 0
	for _, regions := range [][]vennv1.Region{nil, {vennv1.Region_REGION_LEFT_ONLY}, {vennv1.Region_REGION_BOTH, vennv1.Region_REGION_RIGHT_ONLY}} {
		c, err := classifyRegions(t.Context(), r, regions, nil)
		if err != nil {
			t.Fatalf("Classify %v: %v", regions, err)
		}
		if got := c.report.GetResults(); !proto.Equal(got, want) {
			t.Errorf("Classify %v reported totals %v, want the oracle's %v", regions, got, want)
		}
		sent += c.sent
		tasks += int(c.report.GetDiagnostics()["sort_merge.join_tasks"])
	}

	for name, n := range map[string]int{"venn.classify.records": 4, "venn.classify.bytes": 4, "venn.classify.matches": 1, "venn.classify.match.max": 1} {
		if got := calls.Of(name); got != n {
			t.Errorf("%s recorded %d times for a run classified OK three times, want %d, once per run", name, got, n)
		}
	}
	for _, c := range []struct {
		side, region string
		want         *vennv1.RegionTotals
	}{
		{"left", metrics.RegionLeftOnly, want.GetLeftOnly()},
		{"right", metrics.RegionRightOnly, want.GetRightOnly()},
		{"left", metrics.RegionBoth, want.GetBothLeft()},
		{"right", metrics.RegionBoth, want.GetBothRight()},
	} {
		kvs := []attribute.KeyValue{metrics.SideKey.String(c.side), metrics.RegionKey.String(c.region), metrics.AlgorithmKey.String("sort_merge")}
		if got := sum(t, tel, "venn.classify.records", kvs...); got != int64(c.want.GetRecords()) {
			t.Errorf("venn.classify.records{%s, %s} = %d, want %d", c.side, c.region, got, c.want.GetRecords())
		}
		if got := sum(t, tel, "venn.classify.bytes", kvs...); got != int64(c.want.GetValueBytes()) {
			t.Errorf("venn.classify.bytes{%s, %s} = %d, want %d", c.side, c.region, got, c.want.GetValueBytes())
		}
	}
	if got := sum(t, tel, "venn.classify.matches", metrics.AlgorithmKey.String("sort_merge")); got != int64(want.GetMatches()) {
		t.Errorf("venn.classify.matches = %d, want %d", got, want.GetMatches())
	}
	final := attribute.NewSet(
		metrics.AlgorithmKey.String("sort_merge"),
		metrics.WorkloadKey.String(""),
		metrics.FallbackKey.Bool(false),
		metrics.RatioKey.String("under_1"),
	)
	points := histogram(t, tel, "venn.classify.match.max")
	if len(points) != 1 || !points[0].Attributes.Equals(&final) || points[0].Count != 1 || points[0].Sum != float64(want.GetLargestMatchBytes()) {
		t.Errorf("venn.classify.match.max %v, want one run of %d bytes with %v", points, want.GetLargestMatchBytes(), final.ToSlice())
	}

	if got := sum(t, tel, "venn.classify.sent", metrics.AlgorithmKey.String("sort_merge")); got != sent {
		t.Errorf("venn.classify.sent = %d, want %d, every Classify's batches, filtered or not", got, sent)
	}
	// The failed Classifies ran at most as many tasks as an OK one.
	if n := calls.Of("venn.classify.sent"); n > tasks*5/3 {
		t.Errorf("venn.classify.sent called %d times, more than once per task of five Classifies of %d tasks", n, tasks/3)
	}
}

// TestResults_a_HOT_KEY_Classify_records_no_totals: a run whose Classify
// fails with HOT_KEY, which the API returns as HOT_KEY, records no totals,
// and sends no report.
func TestResults_a_HOT_KEY_Classify_records_no_totals(t *testing.T) {
	tel := humustest.NewTelemetry()
	var calls *metricstest.Calls
	recs := randomRecords(rand.New(rand.NewPCG(9, 9)), 3000, 500, 60)
	for i := range 400 {
		recs = append(recs, oracle.Record{Side: oracle.Side(i % 2), Key: []byte("hot"), Value: make([]byte, 1000)})
	}
	_, r := newTotalsRun(t, tel, &calls, 64<<10, recs)
	for range 2 {
		c, err := classifyRegions(t.Context(), r, nil, nil)
		if _, ok := errors.AsType[*join.HotKeyError](err); !ok {
			t.Fatalf("Classify: %v, want a HotKeyError", err)
		}
		if c.report != nil {
			t.Errorf("a Classify that failed with HOT_KEY sent a report: %v", c.report)
		}
	}
	for _, name := range totalsInstruments {
		if n := calls.Of(name); n != 0 {
			t.Errorf("%s recorded %d times by Classifies that failed with HOT_KEY", name, n)
		}
	}
}

// TestResults_counted_through_every_side_and_region: an empty-key record
// is a one-sided result whatever its side, and counts in its side's
// region.
func TestResults_counted_through_every_side_and_region(t *testing.T) {
	tel := humustest.NewTelemetry()
	var calls *metricstest.Calls
	recs := []oracle.Record{
		{Side: oracle.Left, Key: nil, Value: []byte("12")},
		{Side: oracle.Right, Key: nil, Value: []byte("345")},
		{Side: oracle.Left, Key: []byte("k"), Value: []byte("6")},
		{Side: oracle.Right, Key: []byte("k"), Value: []byte("78")},
	}
	_, r := newTotalsRun(t, tel, &calls, 0, recs)
	c, err := classifyRegions(t.Context(), r, []vennv1.Region{vennv1.Region_REGION_RIGHT_ONLY}, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := &vennv1.ResultTotals{
		Matches:           1,
		LargestMatchBytes: 3 + 3 + 4,
		LeftOnly:          &vennv1.RegionTotals{Records: 1, ValueBytes: 2},
		RightOnly:         &vennv1.RegionTotals{Records: 1, ValueBytes: 3},
		BothLeft:          &vennv1.RegionTotals{Records: 1, ValueBytes: 1},
		BothRight:         &vennv1.RegionTotals{Records: 1, ValueBytes: 2},
	}
	if got := c.report.GetResults(); !proto.Equal(got, want) {
		t.Errorf("totals %v, want %v", got, want)
	}
}
