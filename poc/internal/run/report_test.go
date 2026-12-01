package run

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/join"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/metrics/metricstest"
	"poc/internal/oracle"
	"poc/internal/record"
	"poc/internal/spill"
)

// The settings of newReportEnv's sidecar.
const (
	reportBudget      = 1 << 30
	reportDiskLimit   = 3 << 30
	reportParallelism = 2
	reportMaxRuns     = 5
	reportBatch       = 4096
)

// newReportEnv is newMetricsEnv with an instance ID, whose settings the
// reports carry.
func newReportEnv(t *testing.T, mp metric.MeterProvider, logs *recorder) *env {
	t.Helper()
	h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{"data/.keep": nil}))
	pool := mem.NewPool(reportBudget)
	disk := spill.NewDisk(h.FS(), reportDiskLimit)
	inst, err := metrics.New(mp)
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(h.FS(), pool, disk, Config{
		DataDir:          h.Path("data"),
		MaxRuns:          reportMaxRuns,
		OutputBatchBytes: reportBatch,
		JoinParallelism:  reportParallelism,
		SpillCodec:       testCodec,
		InstanceID:       "venn-0",
		Logger:           slog.New(logs),
		Metrics:          inst,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &env{host: h, pool: pool, disk: disk, m: m}
}

// wantSidecar is the Sidecar of newReportEnv's reports.
func wantSidecar() *vennv1.Sidecar {
	return &vennv1.Sidecar{
		Id:                "venn-0",
		MemoryBudgetBytes: reportBudget,
		DiskLimitBytes:    reportDiskLimit,
		JoinParallelism:   reportParallelism,
		MaxRuns:           reportMaxRuns,
		SpillCodec:        testCodec.String(),
	}
}

// shapeOf counts the data shape of streams, each the records of one
// committed stream in the order it sent them, directly: each side's totals,
// size classes and order breaks, and the streams. The arrival figures,
// which depend on how the streams interleave, are left to the caller.
func shapeOf(streams ...[]oracle.Record) *vennv1.DataShape {
	d := &vennv1.DataShape{Left: &vennv1.SideShape{}, Right: &vennv1.SideShape{}, Streams: uint32(len(streams))}
	// class is the log2 size class of n bytes, counted out.
	class := func(n int) int {
		c := 0
		for ; n > 0; n >>= 1 {
			c++
		}
		return c
	}
	bump := func(classes *[]uint64, n int) {
		for len(*classes) <= class(n) {
			*classes = append(*classes, 0)
		}
		(*classes)[class(n)]++
	}
	for _, stream := range streams {
		var last [2][]byte
		var seen [2]bool
		for _, r := range stream {
			s := d.Left
			if r.Side == oracle.Right {
				s = d.Right
			}
			s.Records++
			s.KeyBytes += uint64(len(r.Key))
			s.ValueBytes += uint64(len(r.Value))
			bump(&s.KeySizes, len(r.Key))
			bump(&s.ValueSizes, len(r.Value))
			if seen[r.Side] && string(r.Key) < string(last[r.Side]) {
				s.OrderBreaks++
			}
			last[r.Side], seen[r.Side] = r.Key, true
		}
	}
	keysOf(d, slices.Concat(streams...))
	return d
}

// directKey is what keysOf counts of one key.
type directKey struct {
	hash    uint64
	key     string
	records [2]uint64
	values  [2]uint64
	match   uint64 // the size of its Match, measured as proto does
}

// sampleOf returns the bottom-k sample of recs, counted directly: their
// SampleKeys distinct non-empty keys of the smallest hashes, two keys of a
// hash in byte order, each with every one of its records, and how many
// distinct non-empty keys there are.
func sampleOf(recs []oracle.Record) ([]directKey, int) {
	byKey := map[string]*directKey{}
	match := map[string]*vennv1.Match{}
	for _, r := range recs {
		if len(r.Key) == 0 {
			continue
		}
		k := byKey[string(r.Key)]
		if k == nil {
			k = &directKey{hash: record.Hash(r.Key), key: string(r.Key)}
			byKey[string(r.Key)] = k
			match[k.key] = &vennv1.Match{Key: r.Key}
		}
		k.records[r.Side]++
		k.values[r.Side] += uint64(len(r.Value))
		if r.Side == oracle.Left {
			match[k.key].Left = append(match[k.key].Left, r.Value)
		} else {
			match[k.key].Right = append(match[k.key].Right, r.Value)
		}
	}
	all := make([]directKey, 0, len(byKey))
	for _, k := range byKey {
		if k.records[0] > 0 && k.records[1] > 0 {
			k.match = uint64(proto.Size(match[k.key]))
		}
		all = append(all, *k)
	}
	slices.SortFunc(all, func(a, b directKey) int {
		if c := cmp.Compare(a.hash, b.hash); c != 0 {
			return c
		}
		return strings.Compare(a.key, b.key)
	})
	return all[:min(len(all), measure.SampleKeys)], len(all)
}

// keysOf sets d's figures from the key sample and the hash ranges, counted
// directly from recs, every record of the run: the distinct keys of each
// region, estimated as the bottom-k estimator does past SampleKeys; records
// per key; and the partition skew, each partition's bytes summed record by
// record from the top bits of its hash.
func keysOf(d *vennv1.DataShape, recs []oracle.Record) {
	sample, distinct := sampleOf(recs)
	var regions [3]uint64
	var records [2]uint64
	var keys [2]int
	sides := [2]*vennv1.SideShape{d.Left, d.Right}
	for _, k := range sample {
		switch {
		case k.records[1] == 0:
			regions[0]++
		case k.records[0] == 0:
			regions[1]++
		default:
			regions[2]++
		}
		for s, n := range k.records {
			if n > 0 {
				records[s] += n
				keys[s]++
				sides[s].RecordsPerKeyMax = max(sides[s].RecordsPerKeyMax, n)
			}
		}
	}
	for s := range sides {
		if keys[s] > 0 {
			sides[s].RecordsPerKeyMean = float64(records[s]) / float64(keys[s])
		}
	}
	if distinct > measure.SampleKeys {
		u := (float64(sample[len(sample)-1].hash) + 1) / (1 << 64)
		scale := float64(measure.SampleKeys-1) / u / float64(len(sample))
		for i := range regions {
			regions[i] = uint64(math.Round(float64(regions[i]) * scale))
		}
	}
	d.KeysLeftOnly, d.KeysRightOnly, d.KeysBoth = regions[0], regions[1], regions[2]

	for s := range sides {
		for _, p := range measure.Partitions {
			parts := make([]uint64, p)
			var total uint64
			for _, r := range recs {
				if int(r.Side) == s {
					n := uint64(len(r.Key) + len(r.Value))
					parts[record.Hash(r.Key)>>(64-bits.Len(uint(p))+1)] += n
					total += n
				}
			}
			if total == 0 {
				break
			}
			sides[s].PartitionSkew = append(sides[s].PartitionSkew, float64(slices.Max(parts))*float64(p)/float64(total))
		}
	}
}

// needsOf works need_bytes out directly from recs, every record of a run
// whose data shape d keysOf counted, under workers join workers and batches
// of batch bytes, as docs/proposal/v2/metrics.md, Estimates, states them:
// the build side's blocks from each record's encoding and entry, its
// distinct keys from d, the larger side's records and value bytes in keys
// on both sides from the key sample counted directly, scaled as keysOf
// scales its regions, and each partition's share of a side summed record by
// record from the top bits of its hash.
func needsOf(d *vennv1.DataShape, recs []oracle.Record, workers int, batch int64) map[string]float64 {
	bytesOf := func(s *vennv1.SideShape) uint64 { return s.GetKeyBytes() + s.GetValueBytes() }
	build, larger := oracle.Left, oracle.Right
	keys := d.GetKeysBoth() + d.GetKeysLeftOnly()
	if bytesOf(d.GetRight()) < bytesOf(d.GetLeft()) {
		build, larger = oracle.Right, oracle.Left
		keys = d.GetKeysBoth() + d.GetKeysRightOnly()
	}
	var blocks, records float64
	for _, r := range recs {
		if r.Side == build {
			blocks += float64(record.Len(len(r.Key), len(r.Value)) + 16)
			if len(r.Key) > 0 { // in the table, so linked
				records++
			}
		}
	}
	sample, distinct := sampleOf(recs)
	var heldRecords, heldBytes float64
	for _, k := range sample {
		if k.records[0] > 0 && k.records[1] > 0 {
			heldRecords += float64(k.records[larger])
			heldBytes += float64(k.values[larger])
		}
	}
	if distinct > measure.SampleKeys {
		u := (float64(sample[len(sample)-1].hash) + 1) / (1 << 64)
		scale := float64(measure.SampleKeys-1) / u / float64(len(sample))
		heldRecords *= scale
		heldBytes *= scale
	}
	buildPart := blocks + 4*records + 53*float64(keys)
	heldPart := 24*heldRecords + heldBytes
	buffers := float64(workers) * float64(256<<10+batch)
	data := float64(bytesOf(d.GetLeft()) + bytesOf(d.GetRight()))
	needs := map[string]float64{
		"sort_merge": math.Sqrt(0.3 * (1 << 20) * float64(workers) * data),
		"hash":       buildPart + heldPart + buffers,
	}
	for _, p := range measure.Partitions {
		var parts [2][]float64
		var totals [2]float64
		for s := range parts {
			parts[s] = make([]float64, p)
		}
		for _, r := range recs {
			n := float64(len(r.Key) + len(r.Value))
			parts[r.Side][record.Hash(r.Key)>>(64-bits.Len(uint(p))+1)] += n
			totals[r.Side] += n
		}
		var most float64
		for i := range p {
			var shares [2]float64
			for s := range shares {
				switch {
				case totals[s] > 0:
					shares[s] = parts[s][i] / totals[s]
				case i == 0:
					shares[s] = 1
				}
			}
			most = max(most, buildPart*shares[build]+heldPart*shares[larger])
		}
		needs[fmt.Sprintf("grace_%d", p)] = most + buffers
	}
	return needs
}

// checkNeeds checks the report's need_bytes against needs, which needsOf
// worked out: within a byte, since a sum's rounding depends on its order.
func checkNeeds(t *testing.T, got map[string]uint64, needs map[string]float64) {
	t.Helper()
	if len(got) != len(needs) {
		t.Errorf("need_bytes %v, want the keys of %v", got, needs)
	}
	for k, want := range needs {
		if n, ok := got[k]; !ok || math.Abs(float64(n)-want) > 1 {
			t.Errorf("need_bytes[%q] = %d, want %.1f", k, n, want)
		}
	}
}

// overlapOf returns the share of msgs's bytes, sent one after another, that
// arrived while both sides were arriving: those of the messages from the
// first of the side that began last to the last of the side that ended
// first.
func overlapOf(msgs []message) float64 {
	first, last := [2]int{-1, -1}, [2]int{}
	var total uint64
	bytesOf := func(m message) uint64 {
		var n uint64
		for _, r := range m.records {
			n += uint64(len(r.GetKey()) + len(r.GetValue()))
		}
		return n
	}
	for i, m := range msgs {
		if first[m.side] < 0 {
			first[m.side] = i
		}
		last[m.side] = i
		total += bytesOf(m)
	}
	if first[0] < 0 || first[1] < 0 || total == 0 {
		return 0
	}
	var both uint64
	for i := max(first[0], first[1]); i <= min(last[0], last[1]); i++ {
		both += bytesOf(msgs[i])
	}
	return float64(both) / float64(total)
}

// classifyReport joins r and returns its results and the report, and
// fails the test unless the report came on the last message, alone.
func classifyReport(t *testing.T, r *Run, send func() error) ([]*vennv1.ClassifyResult, *vennv1.ClassifyReport, error) {
	t.Helper()
	var out []*vennv1.ClassifyResult
	var report *vennv1.ClassifyReport
	err := r.Classify(context.Background(), join.NewFilter(nil), func(resp *vennv1.ClassifyResponse) error {
		if report != nil {
			t.Error("a message after the report")
		}
		if resp.GetReport() != nil {
			if len(resp.GetResults()) > 0 {
				t.Errorf("the report came with %d results", len(resp.GetResults()))
			}
			report = proto.CloneOf(resp.GetReport())
			return nil
		}
		if len(resp.GetResults()) == 0 {
			t.Error("a batch without results")
		}
		out = append(out, proto.CloneOf(resp).GetResults()...)
		if send != nil {
			return send()
		}
		return nil
	})
	return out, report, err
}

// asRecords returns msgs's records as the oracle takes them.
func asRecords(msgs ...message) []oracle.Record {
	var out []oracle.Record
	for _, m := range msgs {
		for _, r := range m.records {
			out = append(out, oracle.Record{Side: oracle.Side(m.side), Key: r.GetKey(), Value: r.GetValue()})
		}
	}
	return out
}

// TestReport_Seal_and_Classify runs one run in a bubble, whose clock moves
// only when every goroutine waits, so that each phase's wall time is
// exactly the time slept in it.
func TestReport_Seal_and_Classify(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &recorder{}
		e := newReportEnv(t, noop.NewMeterProvider(), logs)
		id, r := e.create(t)

		left, _ := messages(randomRecords(rand.New(rand.NewPCG(1, 2)), 500, 200, 64), 50)
		right, _ := messages(randomRecords(rand.New(rand.NewPCG(3, 4)), 400, 200, 64), 50)
		for i := range right {
			right[i].side = record.Right
		}
		for i := range left {
			left[i].side = record.Left
		}
		records := asRecords(append(slices.Clone(left), right...)...)

		// Ingest: from the first stream's first message to the end of the
		// last stream, 1 + 2 + 1 seconds. A stream that ends with nothing
		// accepted ends a stream too, but before the last.
		time.Sleep(10 * time.Second) // before the first message: not ingest
		first, err := r.BeginIngest()
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range left {
			if err := first.Append(m.side, m.records, m.size); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Second)
		second, err := r.BeginIngest()
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range right {
			if err := second.Append(m.side, m.records, m.size); err != nil {
				t.Fatal(err)
			}
		}
		empty, err := r.BeginIngest()
		if err != nil {
			t.Fatal(err)
		}
		empty.Abandon()
		time.Sleep(2 * time.Second)
		if err := first.Commit(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if err := second.Commit(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second) // before SealRun: not ingest

		sealed, err := r.Seal()
		if err != nil {
			t.Fatal(err)
		}
		data := shapeOf(asRecords(left...), asRecords(right...))
		data.StreamsMaxConcurrent = 2 // the stream abandoned isn't counted
		data.SidesOverlap = 0         // the right side began once the left had ended
		checkNeeds(t, sealed.GetReport().GetNeedBytes(), needsOf(data, records, reportParallelism, reportBatch))
		// The run's own memory at its most: while it ingested, its blocks,
		// key sample and streams' messages; while it sealed, its blocks and
		// key sample, which it still holds the blocks of. A run alone, in
		// memory: no spills, no files, and no other run.
		ingestPeak, sealPeak := sealed.GetReport().GetIngest().GetMemoryPeakBytes(), sealed.GetReport().GetSeal().GetMemoryPeakBytes()
		if held := uint64(r.acct.Used()); held == 0 || sealPeak < held || ingestPeak < sealPeak || ingestPeak > uint64(e.pool.Peak()) {
			t.Errorf("memory peaks %d at ingest and %d at Seal, holding %d after, the pool's peak %d; want the run's own, the most it held", ingestPeak, sealPeak, held, e.pool.Peak())
		}
		want := &vennv1.SealReport{
			Data:      data,
			NeedBytes: sealed.GetReport().GetNeedBytes(),
			// The streams' spans, 3 seconds each, overlapped: the bubble's
			// clock moved while the test slept between their messages, which
			// is compute to a stream that doesn't know it waited.
			Ingest:  &vennv1.Usage{WallSeconds: 4, Seconds: secondsOf(metrics.Times{metrics.Compute: 6 * time.Second}), MemoryPeakBytes: ingestPeak},
			Seal:    &vennv1.Usage{WallSeconds: 0, Seconds: secondsOf(metrics.Times{}), MemoryPeakBytes: sealPeak}, // nothing to write, so no time passes
			Sidecar: wantSidecar(),
			// The bubble's clock stands still while blocks are sorted, and
			// the run neither spilled nor merged.
			Diagnostics: map[string]float64{
				"sort_merge.sort_seconds":        0,
				"sort_merge.seal_sort_seconds":   0,
				"sort_merge.spill_merge_seconds": 0,
				"sort_merge.seal_merges":         0,
				"sort_merge.seal_merges_skipped": 0,
			},
		}
		if !proto.Equal(sealed.GetReport(), want) {
			t.Errorf("SealReport %v, want %v", sealed.GetReport(), want)
		}
		if l, rt := sealed.GetLeft().GetRecords(), sealed.GetRight().GetRecords(); l != want.Data.Left.Records || rt != want.Data.Right.Records {
			t.Errorf("SideTotals of %d and %d records, the report's %d and %d", l, rt, want.Data.Left.Records, want.Data.Right.Records)
		}
		time.Sleep(time.Second)
		again, err := r.Seal()
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(again, sealed) {
			t.Errorf("a repeated Seal returned %v, want the first's %v", again, sealed)
		}

		// Classify: from its start to the end of its join, 3 seconds asleep
		// in the first send.
		sends := 0
		got, report, err := classifyReport(t, r, func() error {
			if sends++; sends == 1 {
				time.Sleep(3 * time.Second)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if d := oracle.Diff(oracle.Classify(records), got); d != "" {
			t.Error(d)
		}
		if report == nil {
			t.Fatal("no ClassifyReport")
		}
		if w := report.GetWorkers(); w < 1 || w > reportParallelism {
			t.Errorf("ClassifyReport's workers %d, want 1 to %d", w, reportParallelism)
		}
		if wall := report.GetUsage().GetWallSeconds(); wall != 3 {
			t.Errorf("ClassifyReport's wall time %v s, want 3", wall)
		}
		// The join's figures, as "classify finished" logs them: a run in
		// memory, so blocks and no files.
		diag := report.GetDiagnostics()
		for _, k := range []string{"join_files", "join_blocks", "join_tasks", "read_buffer_bytes", "read_reserved_bytes", "reads", "bytes_read", "batches", "streamed_keys", "max_match_bytes"} {
			if _, ok := diag["sort_merge."+k]; !ok || len(diag) != 10 {
				t.Errorf("ClassifyReport's diagnostics %v, want sort_merge.%s among 10", diag, k)
			}
		}
		if diag["sort_merge.join_files"] != 0 || diag["sort_merge.join_blocks"] < 1 || diag["sort_merge.batches"] < 1 || diag["sort_merge.join_tasks"] < 1 {
			t.Errorf("ClassifyReport's diagnostics %v, want no files, and blocks, tasks and batches", diag)
		}

		// A Classify that fails sends no report.
		_, failed, err := classifyReport(t, r, func() error { return errors.New("client went away") })
		if err == nil || failed != nil {
			t.Errorf("a failed Classify: %v, with report %v; want an error and no report", err, failed)
		}

		// The log records carry the run's attributes and its reports.
		created := logs.find("run created")
		if len(created) != 1 || created[0]["venn.run_id"].String() != id || created[0]["venn.join.algorithm"].String() != "sort_merge" ||
			created[0][SettingsKey].String() != `{"sort_merge":{"max_join_files":0}}` {
			t.Errorf("run created records %v, want one with the run's ID, its algorithm and its settings resolved", created)
		}
		for _, c := range []struct {
			msg    string
			report proto.Message
			want   proto.Message
			kept   string // one of today's fields, which stay
		}{
			{"run sealed", &vennv1.SealReport{}, sealed.GetReport(), "venn.seal_seconds"},
			{"classify finished", &vennv1.ClassifyReport{}, report, "venn.join_workers"},
		} {
			recs := logs.find(c.msg)
			if len(recs) != 1 {
				t.Errorf("%d %s records, want 1", len(recs), c.msg)
				continue
			}
			attrs := recs[0]
			if attrs["venn.run_id"].String() != id || attrs["venn.join.algorithm"].String() != "sort_merge" {
				t.Errorf("%s: %v, want the run's ID and algorithm", c.msg, attrs)
			}
			if f, ok := attrs["venn.join.fallback"]; !ok || f.Kind() != slog.KindBool || f.Bool() {
				t.Errorf("%s: venn.join.fallback %v, want false", c.msg, f)
			}
			if _, ok := attrs[c.kept]; !ok {
				t.Errorf("%s: no %s, which it carried before reports", c.msg, c.kept)
			}
			if c.msg == "classify finished" {
				// The report's figures are the record's own.
				for field, key := range map[string]string{
					"venn.join_files": "join_files", "venn.join_blocks": "join_blocks", "venn.join_tasks": "join_tasks",
					"venn.join_read_buffer_bytes": "read_buffer_bytes", "venn.join_reads": "reads", "venn.join_bytes_read": "bytes_read",
					"venn.join_batches": "batches", "venn.join_streamed_keys": "streamed_keys", "venn.max_match_bytes": "max_match_bytes",
				} {
					if v, ok := attrs[field]; !ok || float64(v.Int64()) != report.GetDiagnostics()["sort_merge."+key] {
						t.Errorf("%s: %s %v, the report's sort_merge.%s %v", c.msg, field, v, key, report.GetDiagnostics()["sort_merge."+key])
					}
				}
				if l := attrs["venn.join_workers_limit"]; l.String() != "none" && l.String() != "tasks" {
					t.Errorf("%s: venn.join_workers_limit %v, want none or tasks", c.msg, l)
				}
			}
			v, ok := attrs[measure.ReportKey]
			if !ok {
				t.Errorf("%s: no %s", c.msg, measure.ReportKey)
				continue
			}
			if err := measure.ReadLogValue(v, c.report); err != nil {
				t.Errorf("%s: read the report back: %v", c.msg, err)
			} else if !proto.Equal(c.report, c.want) {
				t.Errorf("%s: report read back %v, want %v", c.msg, c.report, c.want)
			}
		}
	})
}

// histogram returns the data points of the histogram named name.
func histogram(t *testing.T, tel *humustest.Telemetry, name string) []metricdata.HistogramDataPoint[float64] {
	t.Helper()
	rm, err := tel.Metrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var out []metricdata.HistogramDataPoint[float64]
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			switch h := m.Data.(type) {
			case metricdata.Histogram[float64]:
				out = append(out, h.DataPoints...)
			case metricdata.Histogram[int64]:
				for _, p := range h.DataPoints {
					fp := metricdata.HistogramDataPoint[float64]{Attributes: p.Attributes, Count: p.Count, Sum: float64(p.Sum)}
					if v, ok := p.Max.Value(); ok {
						fp.Max = metricdata.NewExtrema(float64(v))
					}
					out = append(out, fp)
				}
			default:
				t.Fatalf("%s is a %T, want a histogram", name, m.Data)
			}
		}
	}
	return out
}

// TestReport_run_metrics_once_at_the_runs_end classifies a run three
// times, after a Classify that failed: the run's end is its first Classify
// that ended OK, and its metrics are recorded then, once.
func TestReport_run_metrics_once_at_the_runs_end(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tel := humustest.NewTelemetry()
		calls := metricstest.Count(meterProvider(t, tel))
		e := newReportEnv(t, calls, &recorder{})
		_, r := e.create(t)
		in, err := r.BeginIngest()
		if err != nil {
			t.Fatal(err)
		}
		left, right := keys(300), keys(200)
		if err := in.Append(record.Left, left, 100); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		if err := in.Append(record.Right, right, 100); err != nil {
			t.Fatal(err)
		}
		if err := in.Commit(); err != nil {
			t.Fatal(err)
		}
		sealed, err := r.Seal()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := classifyReport(t, r, func() error { return errors.New("client went away") }); err == nil {
			t.Fatal("Classify succeeded, want the send's error")
		}
		if n := calls.Of("venn.run.data") + calls.Of("venn.run.duration"); n != 0 {
			t.Fatalf("a failed Classify recorded the run's end metrics %d times", n)
		}
		for i, sleep := range []time.Duration{2 * time.Second, 7 * time.Second, 11 * time.Second} {
			sends := 0
			if _, _, err := classifyReport(t, r, func() error {
				if sends++; sends == 1 {
					time.Sleep(sleep)
				}
				return nil
			}); err != nil {
				t.Fatalf("Classify %d: %v", i+1, err)
			}
		}

		if n := calls.Of("venn.run.data"); n != 1 {
			t.Errorf("venn.run.data recorded %d times for a run classified three times, want once", n)
		}
		if n := calls.Of("venn.run.duration"); n != 3 {
			t.Errorf("venn.run.duration recorded %d times, want once per phase", n)
		}
		final := []attribute.KeyValue{
			metrics.AlgorithmKey.String("sort_merge"),
			metrics.WorkloadKey.String(""),
			metrics.FallbackKey.Bool(false),
			metrics.RatioKey.String("under_1"),
		}
		data := sealed.GetReport().GetData()
		wantData := float64(data.GetLeft().GetKeyBytes() + data.GetLeft().GetValueBytes() + data.GetRight().GetKeyBytes() + data.GetRight().GetValueBytes())
		points := histogram(t, tel, "venn.run.data")
		if set := attribute.NewSet(final...); len(points) != 1 || !points[0].Attributes.Equals(&set) || points[0].Count != 1 || points[0].Sum != wantData {
			t.Errorf("venn.run.data %v, want one run of %v bytes with %v", points, wantData, final)
		}
		want := map[string]float64{metrics.PhaseIngest: 5, metrics.PhaseSeal: 0, metrics.PhaseClassify: 2}
		points = histogram(t, tel, "venn.run.duration")
		if len(points) != len(want) {
			t.Errorf("venn.run.duration has %d points, want one per phase: %v", len(points), points)
		}
		for phase, secs := range want {
			set := attribute.NewSet(append(slices.Clone(final), metrics.PhaseKey.String(phase))...)
			i := slices.IndexFunc(points, func(p metricdata.HistogramDataPoint[float64]) bool { return p.Attributes.Equals(&set) })
			if i < 0 || points[i].Count != 1 || points[i].Sum != secs {
				t.Errorf("venn.run.duration{%s}: %v, want one run of %v s, its first OK Classify's", phase, points, secs)
			}
		}
	})
}

// TestReport_Seal_of_a_run_that_spilled times a SealRun that writes, on
// the real clock.
func TestReport_Seal_of_a_run_that_spilled(t *testing.T) {
	e := newEnv(t, 256<<10)
	_, r := e.create(t)
	msgs, records := messages(randomRecords(rand.New(rand.NewPCG(5, 6)), 20_000, 3000, 200), 200)
	start := time.Now()
	if err := ingestStreams(r, 3, msgs); err != nil {
		t.Fatal(err)
	}
	ingested := time.Since(start)
	start = time.Now()
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	sealing := time.Since(start)
	report := sealed.GetReport()
	// ingestStreams deals the messages out to 3 streams, open at once, and
	// sends them one after another.
	var streams [3][]oracle.Record
	for i, m := range msgs {
		streams[i%3] = append(streams[i%3], asRecords(m)...)
	}
	data := shapeOf(streams[:]...)
	data.StreamsMaxConcurrent = 3
	data.SidesOverlap = overlapOf(msgs)
	if !proto.Equal(report.GetData(), data) {
		t.Errorf("data %v, want %v", report.GetData(), data)
	}
	if n := len(records); n != int(data.Left.Records+data.Right.Records) {
		t.Errorf("%d records generated, %d counted", n, data.Left.Records+data.Right.Records)
	}
	// Past the sample's 1,024 keys, estimated from it.
	if distinct := data.KeysLeftOnly + data.KeysRightOnly + data.KeysBoth; distinct <= measure.SampleKeys {
		t.Errorf("%d distinct keys, want more than the sample holds", distinct)
	}
	checkNeeds(t, report.GetNeedBytes(), needsOf(data, records, max(e.m.cfg.JoinParallelism, 1), e.m.cfg.OutputBatchBytes))
	if s := report.GetSeal().GetWallSeconds(); s <= 0 || s > sealing.Seconds() {
		t.Errorf("Seal's wall time %v s, want above 0 and at most the %v SealRun took", s, sealing)
	}
	if s := report.GetIngest().GetWallSeconds(); s <= 0 || s > ingested.Seconds() {
		t.Errorf("ingest's wall time %v s, want above 0 and at most the %v Ingest took", s, ingested)
	}
	// The codec the run files are written with: a budget too small for
	// testCodec writes them without one.
	codec := spill.FormatFor(testCodec, e.pool.Limit()).Codec.String()
	if got := report.GetSidecar(); got.GetMemoryBudgetBytes() != uint64(e.pool.Limit()) || got.GetMaxRuns() != 3 || got.GetSpillCodec() != codec {
		t.Errorf("sidecar %v, want newEnv's settings and the %s codec", got, codec)
	}
}

// TestReport_estimate_fit_once_per_run_at_Seal checks venn.estimate.fit: one
// point per algorithm, and per partition count for grace, recorded at Seal
// and not again by a repeated SealRun or by Classify, each the report's need
// over what the algorithm gets by default: the whole budget for sort_merge,
// half of it for hash and grace.
func TestReport_estimate_fit_once_per_run_at_Seal(t *testing.T) {
	tel := humustest.NewTelemetry()
	calls := metricstest.Count(meterProvider(t, tel))
	e := newReportEnv(t, calls, &recorder{})
	_, r := e.create(t)
	msgs, _ := messages(randomRecords(rand.New(rand.NewPCG(7, 8)), 3000, 2000, 100), 100)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if n := calls.Of("venn.estimate.fit"); n != 5 {
		t.Errorf("venn.estimate.fit recorded %d times at Seal, want 5", n)
	}
	if _, err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	if _, err := classifyAll(r); err != nil {
		t.Fatal(err)
	}
	if n := calls.Of("venn.estimate.fit"); n != 5 {
		t.Errorf("venn.estimate.fit recorded %d times after a second Seal and a Classify, want the 5 of the first Seal", n)
	}

	need := sealed.GetReport().GetNeedBytes()
	final := []attribute.KeyValue{
		metrics.AlgorithmKey.String("sort_merge"),
		metrics.WorkloadKey.String(""),
		metrics.FallbackKey.Bool(false),
		metrics.RatioKey.String("under_1"),
	}
	want := []struct {
		attrs []attribute.KeyValue
		fit   float64
	}{
		{[]attribute.KeyValue{metrics.EstimateKey.String("sort_merge")}, float64(need["sort_merge"]) / reportBudget},
		{[]attribute.KeyValue{metrics.EstimateKey.String("hash")}, float64(need["hash"]) / (reportBudget / 2)},
	}
	for _, p := range measure.Partitions {
		want = append(want, struct {
			attrs []attribute.KeyValue
			fit   float64
		}{[]attribute.KeyValue{metrics.EstimateKey.String("grace"), metrics.PartitionsKey.Int(p)}, float64(need[fmt.Sprintf("grace_%d", p)]) / (reportBudget / 2)})
	}
	points := histogram(t, tel, "venn.estimate.fit")
	if len(points) != len(want) {
		t.Errorf("venn.estimate.fit has %d points, want %d: %v", len(points), len(want), points)
	}
	for _, w := range want {
		set := attribute.NewSet(append(slices.Clone(final), w.attrs...)...)
		i := slices.IndexFunc(points, func(p metricdata.HistogramDataPoint[float64]) bool { return p.Attributes.Equals(&set) })
		if i < 0 || points[i].Count != 1 || points[i].Sum != w.fit {
			t.Errorf("venn.estimate.fit{%v}: want one point of %v, have %v", set.Encoded(attribute.DefaultEncoder()), w.fit, points)
		}
	}
}
