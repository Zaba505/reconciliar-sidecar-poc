package run

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/engine/hash"
	"poc/internal/engine/sortmerge"
	"poc/internal/join"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/oracle"
	"poc/internal/spill"
)

// everySetting is every algorithm the sidecar has, with its defaults and
// with each of its settings at its edges (docs/proposal/v2/testing.md):
// sort_merge's max_join_files of 1, and hash's memory_percent of 1 and 75.
// The first is sort_merge with its defaults, which the others are compared
// with.
func everySetting() []*vennv1.JoinAlgorithm {
	return []*vennv1.JoinAlgorithm{
		sortmerge.Defaults(),
		sortMergeWith(1),
		hash.With(0),
		hash.With(1),
		hash.With(hash.MaxMemoryPercent),
	}
}

// settingName names settings in a subtest or a message, such as
// {"hash":{"memory_percent":75}}.
func settingName(settings *vennv1.JoinAlgorithm) string {
	b, err := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(settings)
	if err != nil {
		panic(err)
	}
	return strings.Join(strings.Fields(string(b)), "")
}

// everyAlgorithm is every algorithm the sidecar has, with its defaults,
// sort_merge first.
func everyAlgorithm() []*vennv1.JoinAlgorithm {
	return []*vennv1.JoinAlgorithm{sortmerge.Defaults(), hash.With(0)}
}

// algorithmOf returns the name of the algorithm settings names, the name of
// the member of JoinAlgorithm's oneof it sets, or "" if it sets none.
func algorithmOf(settings *vennv1.JoinAlgorithm) string {
	m := settings.ProtoReflect()
	fd := m.WhichOneof(m.Descriptor().Oneofs().ByName("algorithm"))
	if fd == nil {
		return ""
	}
	return string(fd.Name())
}

// TestAlgorithms_every_algorithm_is_compared fails once the sidecar has an
// algorithm that everySetting or everyAlgorithm doesn't name, so that a new
// algorithm can't skip the comparisons with sort_merge.
func TestAlgorithms_every_algorithm_is_compared(t *testing.T) {
	e := newEnv(t, 1<<20)
	for list, settings := range map[string][]*vennv1.JoinAlgorithm{"everySetting": everySetting(), "everyAlgorithm": everyAlgorithm()} {
		named := map[string]bool{}
		for _, s := range settings {
			named[algorithmOf(s)] = true
		}
		if got, want := e.m.Algorithms(), slices.Sorted(maps.Keys(named)); !slices.Equal(got, want) {
			t.Errorf("the sidecar has the algorithms %v, %s names %v", got, list, want)
		}
	}
}

// compared is what one run of one algorithm gave for an input.
type compared struct {
	sealed  *vennv1.SealRunResponse
	results []*vennv1.ClassifyResult
	err     error
}

// sameAsSortMerge returns how got differs from want, sort_merge's with its
// defaults: the Seal totals, then the results, as a multiset and with each
// Match's values in order, or the HOT_KEY error, which must name the same
// key with the same counts, size and limit. It returns "" if they agree.
func sameAsSortMerge(want, got compared) string {
	for _, c := range []struct {
		side      string
		want, got *vennv1.SideTotals
	}{{"left", want.sealed.GetLeft(), got.sealed.GetLeft()}, {"right", want.sealed.GetRight(), got.sealed.GetRight()}} {
		if !proto.Equal(c.want, c.got) {
			return fmt.Sprintf("Seal's %s totals %v, sort_merge's %v", c.side, c.got, c.want)
		}
	}
	if w, g := want.sealed.GetCommittedIngests(), got.sealed.GetCommittedIngests(); w != g {
		return fmt.Sprintf("Seal's committed_ingests %d, sort_merge's %d", g, w)
	}
	wantHot, wantIsHot := errors.AsType[*join.HotKeyError](want.err)
	gotHot, gotIsHot := errors.AsType[*join.HotKeyError](got.err)
	switch {
	case want.err != nil && !wantIsHot:
		return fmt.Sprintf("sort_merge's Classify: %v", want.err)
	case got.err != nil && !gotIsHot:
		return fmt.Sprintf("Classify: %v", got.err)
	case wantIsHot != gotIsHot:
		return fmt.Sprintf("Classify: %v, sort_merge's %v", got.err, want.err)
	case wantIsHot:
		if !bytes.Equal(wantHot.Key, gotHot.Key) || wantHot.Left != gotHot.Left || wantHot.Right != gotHot.Right ||
			wantHot.Size != gotHot.Size || wantHot.Limit != gotHot.Limit {
			return fmt.Sprintf("HOT_KEY for %q %+v, sort_merge's for %q %+v", gotHot.Key, *gotHot, wantHot.Key, *wantHot)
		}
		return ""
	}
	if d := oracle.Diff(want.results, got.results); d != "" {
		return "results, against sort_merge's: " + d
	}
	if d := oracle.DiffOrdered(want.results, got.results); d != "" {
		return "results in value order, against sort_merge's: " + d
	}
	return ""
}

// TestAlgorithms_property_every_setting_matches_sort_merge runs the same
// input through every algorithm, with its defaults and with each setting
// at its edges, on Managers alike in everything else: the same budget,
// streams, workers, batch size and maximum match size, and the pool made
// to spill each run at the same points of its ingest. Each gives
// sort_merge's results, Seal totals and, for a hot key, HOT_KEY error.
// hash with its defaults, or memory_percent 75, holds any example's build
// side, and its run is checked not to have fallen back, so that a silent
// fallback can't pass for hash agreeing; with memory_percent 1, most runs
// fall back, and agree all the same.
func TestAlgorithms_property_every_setting_matches_sort_merge(t *testing.T) {
	h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{"data/.keep": nil}))
	var examples, hot, fellBack, held int
	rapid.Check(t, func(rt *rapid.T) {
		examples++
		records := genRecords(rt)
		parallelism := rapid.IntRange(1, 4).Draw(rt, "parallelism")
		batch := rapid.Int64Range(64, 4096).Draw(rt, "batch")
		msgs, _ := messages(records, rapid.IntRange(1, 60).Draw(rt, "per message"))
		streams := rapid.IntRange(1, 3).Draw(rt, "streams")
		limit := rapid.Int64Range(6<<20, 12<<20).Draw(rt, "budget")
		maxMatchBytes := rapid.SampledFrom([]int64{0, 0, 8 << 10, 32 << 10}).Draw(rt, "max match bytes")
		spillAt := rapid.SliceOfN(rapid.IntRange(0, len(msgs)), 0, 4).Draw(rt, "spill at")

		var want compared
		var managers []*Manager
		defer func() {
			for _, m := range managers {
				if err := m.Close(context.Background()); err != nil {
					rt.Errorf("Close: %v", err)
				}
			}
		}()
		for i, settings := range everySetting() {
			name := settingName(settings)
			pool := mem.NewPool(limit + measure.KeysBytes + int64(streams)*streamBytes)
			disk := spill.NewDisk(h.FS(), 1<<30)
			m, err := NewManager(h.FS(), pool, disk, Config{
				DataDir:          h.Path(fmt.Sprintf("data/%d-%d", examples, i)),
				MaxRuns:          1,
				OutputBatchBytes: batch,
				JoinParallelism:  parallelism,
				MaxMatchBytes:    maxMatchBytes,
				SpillCodec:       testCodec,
			})
			if err != nil {
				rt.Fatal(err)
			}
			managers = append(managers, m)
			id, _, err := m.Create(settings, "")
			if err != nil {
				rt.Fatalf("Create %s: %v", name, err)
			}
			r, _ := m.Get(id)
			if err := ingestSpilling(r, streams, msgs, spillAt); err != nil {
				rt.Fatalf("Ingest of %s: %v", name, err)
			}
			var got compared
			if got.sealed, err = r.Seal(); err != nil {
				rt.Fatalf("Seal of %s: %v", name, err)
			}
			if settings.GetHash() != nil {
				switch fb := got.sealed.GetFallback(); {
				case fb != nil && settings.GetHash().GetMemoryPercent() != 1:
					rt.Fatalf("%s fell back: %v; the test wants a budget whose share holds the build side", name, fb)
				case fb != nil:
					fellBack++
					if !proto.Equal(got.sealed.GetJoinAlgorithm(), sortmerge.Defaults()) {
						rt.Fatalf("%s fell back to %v, want sort_merge's defaults", name, got.sealed.GetJoinAlgorithm())
					}
				default:
					if settings.GetHash().GetMemoryPercent() == 1 {
						held++
					}
				}
			}
			got.results, got.err = classifyAll(r)
			if i == 0 {
				want = got
				if _, ok := errors.AsType[*join.HotKeyError](want.err); ok {
					hot++
				}
			} else if d := sameAsSortMerge(want, got); d != "" {
				rt.Fatalf("%s: %s", name, d)
			}
		}
	})
	if hot == 0 || hot == examples || fellBack == 0 || held == 0 {
		t.Errorf("of %d examples, %d had a hot key, and hash with memory_percent 1 fell back in %d and held %d; want some of each",
			examples, hot, fellBack, held)
	}
	t.Logf("of %d examples, %d had a hot key; hash with memory_percent 1 fell back in %d", examples, hot, fellBack)
}

// shapeInstruments are the instruments of the data shape, the estimates
// and the results' totals (docs/proposal/v2/metrics.md), which must record
// the same for every algorithm given the same input.
var shapeInstruments = append([]string{
	"venn.run.data",
	"venn.data.records", "venn.data.bytes", "venn.data.keys", "venn.data.records_per_key",
	"venn.data.match.size", "venn.data.key.size", "venn.data.sizes", "venn.data.partition.skew",
	"venn.data.order.breaks", "venn.ingest.streams", "venn.ingest.sides.overlap", "venn.ingest.message.size",
	"venn.estimate.fit",
}, totalsInstruments...)

// recordedOf returns what tel recorded of names, one line per data point,
// sorted, each naming its instrument and attributes but venn.join.algorithm,
// and giving the point's value, or its count, sum, extremes and buckets.
func recordedOf(t *testing.T, tel *humustest.Telemetry, names []string) []string {
	t.Helper()
	rm, err := tel.Metrics(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	attrs := func(set attribute.Set) string {
		var kvs []string
		for _, kv := range set.ToSlice() {
			if kv.Key != metrics.AlgorithmKey {
				kvs = append(kvs, fmt.Sprintf("%s=%s", kv.Key, kv.Value.Emit()))
			}
		}
		return "{" + strings.Join(kvs, ",") + "}"
	}
	var out []string
	add := func(name string, set attribute.Set, value string) {
		out = append(out, name+attrs(set)+" "+value)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if !slices.Contains(names, m.Name) {
				continue
			}
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range d.DataPoints {
					add(m.Name, p.Attributes, fmt.Sprint(p.Value))
				}
			case metricdata.Sum[float64]:
				for _, p := range d.DataPoints {
					add(m.Name, p.Attributes, fmt.Sprint(p.Value))
				}
			case metricdata.Histogram[int64]:
				for _, p := range d.DataPoints {
					lo, _ := p.Min.Value()
					hi, _ := p.Max.Value()
					add(m.Name, p.Attributes, fmt.Sprintf("count %d sum %d min %d max %d buckets %v", p.Count, p.Sum, lo, hi, p.BucketCounts))
				}
			case metricdata.Histogram[float64]:
				for _, p := range d.DataPoints {
					lo, _ := p.Min.Value()
					hi, _ := p.Max.Value()
					add(m.Name, p.Attributes, fmt.Sprintf("count %d sum %v min %v max %v buckets %v", p.Count, p.Sum, lo, hi, p.BucketCounts))
				}
			default:
				t.Fatalf("%s is a %T", m.Name, m.Data)
			}
		}
	}
	slices.Sort(out)
	return out
}

// TestAlgorithms_the_same_measurements streams the same input, one stream
// at a time, to a run of each algorithm, alone on a sidecar of its own: each
// reports the same data shape and estimates, in its SealReport, the same
// results' totals, in its ClassifyReport, and the same of all three in the
// metrics, as sort_merge does.
// Only time, IO, memory and diagnostics may differ, and none of them is
// compared. hash's run is checked not to have fallen back, so that the
// comparison is of hash's own figures. The input has more keys than the
// key sample holds, so that its figures are estimated, empty keys, and
// both sides on each stream, out of key order.
func TestAlgorithms_the_same_measurements(t *testing.T) {
	rng := rand.New(rand.NewPCG(32, 32))
	var streams [3][]message
	for i := range streams {
		streams[i], _ = messages(sidesOf(rng, [2]int{2000, 3500}, [2]int{0, 1200}, [2]int{2500, 2500}, [2]int{120, 60}), 40)
	}

	type measured struct {
		sealed   *vennv1.SealReport
		report   *vennv1.ClassifyReport
		recorded []string
	}
	var want measured
	for i, settings := range everyAlgorithm() {
		name := settingName(settings)
		tel := humustest.NewTelemetry()
		e := newReportEnv(t, meterProvider(t, tel), &recorder{})
		id, _, err := e.m.Create(settings, "")
		if err != nil {
			t.Fatal(err)
		}
		r, _ := e.m.Get(id)
		for _, msgs := range streams {
			if err := ingestStreams(r, 1, msgs); err != nil {
				t.Fatal(err)
			}
		}
		sealed, err := r.Seal()
		if err != nil {
			t.Fatal(err)
		}
		if fb := sealed.GetFallback(); fb != nil {
			t.Fatalf("%s fell back: %v", name, fb)
		}
		_, report, err := classifyReport(t, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		got := measured{sealed: sealed.GetReport(), report: report, recorded: recordedOf(t, tel, shapeInstruments)}
		if i == 0 {
			want = got
			if n := want.sealed.GetData().GetKeysLeftOnly() + want.sealed.GetData().GetKeysRightOnly() + want.sealed.GetData().GetKeysBoth(); n <= measure.SampleKeys {
				t.Fatalf("%d distinct keys; the test wants more than the key sample holds", n)
			}
			for _, name := range shapeInstruments {
				if !slices.ContainsFunc(want.recorded, func(s string) bool { return strings.HasPrefix(s, name+"{") }) {
					t.Errorf("sort_merge recorded nothing of %s", name)
				}
			}
			continue
		}
		if !proto.Equal(got.sealed.GetData(), want.sealed.GetData()) {
			t.Errorf("%s's data shape %v, sort_merge's %v", name, got.sealed.GetData(), want.sealed.GetData())
		}
		if !maps.Equal(got.sealed.GetNeedBytes(), want.sealed.GetNeedBytes()) {
			t.Errorf("%s's estimates %v, sort_merge's %v", name, got.sealed.GetNeedBytes(), want.sealed.GetNeedBytes())
		}
		if !proto.Equal(got.report.GetResults(), want.report.GetResults()) {
			t.Errorf("%s's results' totals %v, sort_merge's %v", name, got.report.GetResults(), want.report.GetResults())
		}
		if !slices.Equal(got.recorded, want.recorded) {
			t.Errorf("%s recorded, of the data shape, estimates and results' totals:\n%s\nsort_merge:\n%s",
				name, strings.Join(got.recorded, "\n"), strings.Join(want.recorded, "\n"))
		}
	}
}
