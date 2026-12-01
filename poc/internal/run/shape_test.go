package run

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/metrics/metricstest"
	"poc/internal/oracle"
	"poc/internal/record"
	"poc/internal/spill"
)

// observed returns the count and the sum of the data points of the
// histogram named name whose attributes include want.
func observed(t *testing.T, tel *humustest.Telemetry, name string, want ...attribute.KeyValue) (count uint64, total float64) {
	t.Helper()
points:
	for _, p := range histogram(t, tel, name) {
		for _, kv := range want {
			if v, ok := p.Attributes.Value(kv.Key); !ok || v != kv.Value {
				continue points
			}
		}
		count += p.Count
		total += p.Sum
	}
	return count, total
}

// sized returns n records of side whose keys and values have sizes
// spread over many size classes, empty ones included, and whose keys
// arrive in no particular order.
func sized(rng *rand.Rand, side oracle.Side, n int) []oracle.Record {
	out := make([]oracle.Record, n)
	for i := range out {
		key := fmt.Appendf(nil, "%d", rng.IntN(1000))
		if i%17 == 0 {
			key = nil
		}
		key = append(key, make([]byte, 1<<rng.IntN(9)-1)...)
		out[i] = oracle.Record{Side: side, Key: key, Value: make([]byte, 1<<rng.IntN(14)-1+rng.IntN(3))}
	}
	return out
}

// sendStream ingests msgs on one committed stream.
func sendStream(t *testing.T, r *Run, msgs []message) {
	t.Helper()
	in, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Abandon()
	for _, m := range msgs {
		if err := in.Append(m.side, m.records, m.size); err != nil {
			t.Fatal(err)
		}
	}
	if err := in.Commit(); err != nil {
		t.Fatal(err)
	}
}

// TestShape_matches_direct_counts ingests records of known sizes on two
// streams, one after the other, and checks the report's data shape and its
// metrics against counts made directly.
func TestShape_matches_direct_counts(t *testing.T) {
	tel := humustest.NewTelemetry()
	e := newReportEnv(t, meterProvider(t, tel), &recorder{})
	_, r := e.create(t)
	rng := rand.New(rand.NewPCG(7, 8))
	// The first stream sends both sides, interleaved; the second only the
	// right.
	first, _ := messages(append(sized(rng, oracle.Left, 900), sized(rng, oracle.Right, 300)...), 64)
	// A message of the right side arrives early, among the left's, so
	// that the sides overlap.
	first = append(first[:5:5], append([]message{first[len(first)-1]}, first[5:len(first)-1]...)...)
	second, _ := messages(sized(rng, oracle.Right, 500), 64)
	sendStream(t, r, first)
	sendStream(t, r, second)
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}

	want := shapeOf(asRecords(first...), asRecords(second...))
	want.StreamsMaxConcurrent = 1
	want.SidesOverlap = overlapOf(append(slices.Clone(first), second...))
	got := sealed.GetReport().GetData()
	if !proto.Equal(got, want) {
		t.Fatalf("data shape %v, want %v", got, want)
	}
	if want.SidesOverlap <= 0 || want.SidesOverlap >= 1 {
		t.Fatalf("the test's sides overlap %v, want a share strictly between 0 and 1", want.SidesOverlap)
	}
	if want.Left.OrderBreaks == 0 || want.Right.OrderBreaks == 0 {
		t.Fatal("the test's input has no order breaks to count")
	}

	// The metrics carry the same figures.
	smaller := want.Right.KeyBytes+want.Right.ValueBytes < want.Left.KeyBytes+want.Left.ValueBytes
	for _, c := range []struct {
		side    string
		shape   *vennv1.SideShape
		smaller bool
	}{{"left", want.Left, !smaller}, {"right", want.Right, smaller}} {
		side := metrics.SideKey.String(c.side)
		final := []attribute.KeyValue{side, metrics.SmallerKey.Bool(c.smaller), metrics.FallbackKey.Bool(false), metrics.RatioKey.String("under_1")}
		if n, v := observed(t, tel, "venn.data.records", final...); n != 1 || v != float64(c.shape.Records) {
			t.Errorf("venn.data.records{%s}: %d points of %v, want one of %d", c.side, n, v, c.shape.Records)
		}
		for part, bytes := range map[string]uint64{"key": c.shape.KeyBytes, "value": c.shape.ValueBytes} {
			if n, v := observed(t, tel, "venn.data.bytes", append(final, metrics.PartKey.String(part))...); n != 1 || v != float64(bytes) {
				t.Errorf("venn.data.bytes{%s, %s}: %d points of %v, want one of %d", c.side, part, n, v, bytes)
			}
			classes := c.shape.KeySizes
			if part == "value" {
				classes = c.shape.ValueSizes
			}
			for class := range 40 {
				var want int64
				if class < len(classes) {
					want = int64(classes[class])
				}
				if got := sum(t, tel, "venn.data.sizes", side, metrics.PartKey.String(part), metrics.ClassKey.Int(class)); got != want {
					t.Errorf("venn.data.sizes{%s, %s, %d} = %d, want %d", c.side, part, class, got, want)
				}
			}
		}
		run := []attribute.KeyValue{side, metrics.ScopeKey.String("run"), metrics.FallbackKey.Bool(false), metrics.RatioKey.String("under_1")}
		if n, v := observed(t, tel, "venn.data.order.breaks", run...); n != 1 || v != float64(c.shape.OrderBreaks) {
			t.Errorf("venn.data.order.breaks{%s, run}: %d points of %v, want one of %d", c.side, n, v, c.shape.OrderBreaks)
		}
	}
	// Per stream: the left was on the first only.
	if n, v := observed(t, tel, "venn.data.order.breaks", metrics.SideKey.String("left"), metrics.ScopeKey.String("stream")); n != 1 || v != float64(want.Left.OrderBreaks) {
		t.Errorf("venn.data.order.breaks{left, stream}: %d points of %v, want one, the first stream's %d", n, v, want.Left.OrderBreaks)
	}
	if n, v := observed(t, tel, "venn.data.order.breaks", metrics.SideKey.String("right"), metrics.ScopeKey.String("stream")); n != 2 || v != float64(want.Right.OrderBreaks) {
		t.Errorf("venn.data.order.breaks{right, stream}: %d points of %v in all, want two of %d in all", n, v, want.Right.OrderBreaks)
	}
	for stat, v := range map[string]float64{"total": 2, "max_concurrent": 1} {
		if n, got := observed(t, tel, "venn.ingest.streams", metrics.StatKey.String(stat)); n != 1 || got != v {
			t.Errorf("venn.ingest.streams{%s}: %d points of %v, want one of %v", stat, n, got, v)
		}
	}
	if n, v := observed(t, tel, "venn.ingest.sides.overlap"); n != 1 || v != want.SidesOverlap {
		t.Errorf("venn.ingest.sides.overlap: %d points of %v, want one of %v", n, v, want.SidesOverlap)
	}
	msgs := append(slices.Clone(first), second...)
	for _, side := range []record.Side{record.Left, record.Right} {
		var count int
		var bytes int64
		for _, m := range msgs {
			if m.side == side {
				count++
				bytes += m.size
			}
		}
		if n, v := observed(t, tel, "venn.ingest.message.size", metrics.SideKey.String(side.String())); n != uint64(count) || v != float64(bytes) {
			t.Errorf("venn.ingest.message.size{%s}: %d messages of %v bytes, want %d of %d", side, n, v, count, bytes)
		}
	}
}

// keyed returns a message of side with a record of each key, in order.
func keyed(side record.Side, keys ...string) message {
	return message{side: side, records: records(side, keys...), size: 1000}
}

func TestShape_order_breaks(t *testing.T) {
	cases := []struct {
		name        string
		streams     [][]message
		left, right uint64
	}{
		{"in key order, over messages and streams", [][]message{
			{keyed(record.Left, "", "", "a", "b"), keyed(record.Right, "a"), keyed(record.Left, "b", "c"), keyed(record.Right, "b", "z")},
			// A stream starts anew: its first key isn't compared with
			// another stream's.
			{keyed(record.Left, "a", "aa", "ab")},
		}, 0, 0},
		{"in unsigned byte order", [][]message{
			{keyed(record.Left, "A", "Z", "a", "\x7f", "\x80", "\xff")},
		}, 0, 0},
		{"out of order", [][]message{
			// Left: b<a, d after c, then a<d and "" < a. Right: y<z.
			{keyed(record.Left, "b", "a", "c", "d"), keyed(record.Right, "z", "y"), keyed(record.Left, "a", ""), keyed(record.Right, "z")},
			// The previous key carries over messages of a stream: c<d.
			{keyed(record.Left, "d"), keyed(record.Left, "c", "c")},
		}, 4, 1},
		{"descending", [][]message{
			{keyed(record.Right, "e", "d", "c"), keyed(record.Right, "b", "a")},
		}, 0, 4},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, 1<<30)
			_, r := e.create(t)
			for _, s := range c.streams {
				sendStream(t, r, s)
			}
			sealed, err := r.Seal()
			if err != nil {
				t.Fatal(err)
			}
			d := sealed.GetReport().GetData()
			if l, rt := d.GetLeft().GetOrderBreaks(), d.GetRight().GetOrderBreaks(); l != c.left || rt != c.right {
				t.Errorf("order breaks %d left and %d right, want %d and %d", l, rt, c.left, c.right)
			}
		})
	}
}

// TestShape_arrival checks the streams, the most open at once, and the
// share of bytes that arrived while both sides were arriving.
func TestShape_arrival(t *testing.T) {
	// 10 bytes per record: a 1-byte key and a 9-byte value.
	msg := func(side record.Side, n int) message {
		var recs []*vennv1.Record
		for range n {
			recs = append(recs, &vennv1.Record{Key: []byte("k"), Value: make([]byte, 9)})
		}
		return message{side: side, records: recs, size: 1000}
	}
	L, R := record.Left, record.Right
	type step struct {
		stream int // the stream: BeginIngest on its first step
		m      *message
		end    bool // Commit
		fail   bool // Abandon, with nothing accepted
	}
	send := func(s int, m message) step { return step{stream: s, m: &m} }
	commit := func(s int) step { return step{stream: s, end: true} }
	cases := []struct {
		name          string
		steps         []step
		streams, most uint32
		overlap       float64
	}{
		{"the sides one after the other, on one stream", []step{
			send(0, msg(L, 3)), send(0, msg(L, 2)), send(0, msg(R, 4)), commit(0),
		}, 1, 1, 0},
		{"the sides one after the other, on streams open at once", []step{
			send(0, msg(L, 3)), send(1, msg(L, 3)), send(2, msg(R, 4)), commit(0), commit(1), commit(2),
		}, 3, 3, 0},
		{"one side only", []step{send(0, msg(R, 3)), commit(0)}, 1, 1, 0},
		{"interleaved", []step{
			// 30 left, then 20 right and 10 left with both arriving, then
			// 40 right: 30 of 100 bytes arrived while both were.
			send(0, msg(L, 3)), send(1, msg(R, 2)), send(0, msg(L, 1)), commit(0), send(1, msg(R, 4)), commit(1),
		}, 2, 2, 0.3},
		{"streams one after another, and one that fails", []step{
			send(0, msg(L, 1)), commit(0),
			send(1, msg(R, 1)), commit(1),
			send(3, msg(L, 1)), send(4, msg(R, 1)),
			{stream: 2, fail: true}, // opened alongside streams 3 and 4, it isn't counted
			commit(4), send(5, msg(R, 1)), commit(3), commit(5),
		}, 5, 2, 0.4},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tel := humustest.NewTelemetry()
			e := newReportEnv(t, meterProvider(t, tel), &recorder{})
			_, r := e.create(t)
			ins := map[int]*Ingest{}
			for _, s := range c.steps {
				in := ins[s.stream]
				if in == nil {
					var err error
					if in, err = r.BeginIngest(); err != nil {
						t.Fatal(err)
					}
					ins[s.stream] = in
				}
				switch {
				case s.fail:
					in.Abandon()
				case s.end:
					if err := in.Commit(); err != nil {
						t.Fatal(err)
					}
				default:
					if err := in.Append(s.m.side, s.m.records, s.m.size); err != nil {
						t.Fatal(err)
					}
				}
			}
			sealed, err := r.Seal()
			if err != nil {
				t.Fatal(err)
			}
			d := sealed.GetReport().GetData()
			if d.GetStreams() != c.streams || d.GetStreamsMaxConcurrent() != c.most {
				t.Errorf("%d streams, at most %d open at once; want %d and %d", d.GetStreams(), d.GetStreamsMaxConcurrent(), c.streams, c.most)
			}
			if d.GetSidesOverlap() != c.overlap {
				t.Errorf("sides_overlap %v, want %v", d.GetSidesOverlap(), c.overlap)
			}
			if n, v := observed(t, tel, "venn.ingest.sides.overlap"); n != 1 || v != c.overlap {
				t.Errorf("venn.ingest.sides.overlap: %d points of %v, want one of %v", n, v, c.overlap)
			}
		})
	}
}

// TestShape_a_streams_counters_are_reserved reserves a stream's counters
// from the pool when it opens, and releases them when it ends, with the copy
// of its last key.
func TestShape_a_streams_counters_are_reserved(t *testing.T) {
	e := newEnv(t, 1<<30)
	_, r := e.create(t)
	in, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	if got := e.inUse(); got != streamBytes {
		t.Errorf("%d bytes in use with a stream open and nothing ingested, want its counters' %d", got, streamBytes)
	}
	if streamBytes > 2<<10 {
		t.Errorf("a stream's counters take %d bytes, want about 1 KiB", streamBytes)
	}
	before := e.inUse()
	long := string(make([]byte, 1000))
	if err := in.Append(record.Left, records(record.Left, "a", long), 2000); err != nil {
		t.Fatal(err)
	}
	if err := in.Append(record.Right, records(record.Right, "b"), 2000); err != nil {
		t.Fatal(err)
	}
	blocks := e.inUse() - before - 1000 - 1
	other, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	if got := e.inUse(); got != 2*streamBytes+1001+blocks {
		t.Errorf("%d bytes in use, want two streams' counters, the 1001 bytes of the last keys and the blocks' %d", got, blocks)
	}
	if err := in.Commit(); err != nil {
		t.Fatal(err)
	}
	other.Abandon()
	if got := e.inUse(); got != blocks {
		t.Errorf("%d bytes in use once both streams ended, want the blocks' %d", got, blocks)
	}

	// A pool too full for a stream's counters refuses the stream, and
	// leaves the run OPEN. A run that isn't OPEN is refused for its state
	// first, without reserving.
	small := newEnv(t, 64<<10)
	_, r = small.create(t)
	_, sealed := small.create(t)
	if _, err := sealed.Seal(); err != nil {
		t.Fatal(err)
	}
	filler := small.pool.Limit() - small.pool.Used() - streamBytes + 1
	if err := small.pool.Reserve(filler); err != nil {
		t.Fatal(err)
	}
	if _, err := r.BeginIngest(); !errors.Is(err, mem.ErrExhausted) {
		t.Errorf("BeginIngest with no room for its counters: %v, want ErrExhausted", err)
	}
	_, err = sealed.BeginIngest()
	wantReason(t, "BeginIngest of a SEALED run with no room for its counters", err, vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE)
	small.pool.Release(filler)
	if _, err := r.Seal(); err != nil {
		t.Errorf("a stream refused for memory must leave the run OPEN: %v", err)
	}
}

// TestShape_DISK_EXHAUSTED_making_room_for_a_streams_counters fails the
// run, as hitting the disk limit in an Append does.
func TestShape_DISK_EXHAUSTED_making_room_for_a_streams_counters(t *testing.T) {
	e := newEnvWithDisk(t, 64<<10, 1)
	_, full := e.create(t)
	msgs, _ := messages(randomRecords(rand.New(rand.NewPCG(4, 4)), 100, 20, 200), 10)
	if err := ingestStreams(full, 1, msgs); err != nil {
		t.Fatal(err)
	}
	_, r := e.create(t)
	// Room for the counters means spilling the other run, which the disk
	// can't hold.
	filler := e.pool.Limit() - e.pool.Used() + e.pool.Idle() - streamBytes + 1
	if err := e.pool.Reserve(filler); err != nil {
		t.Fatal(err)
	}
	if _, err := r.BeginIngest(); !errors.Is(err, spill.ErrDiskExhausted) {
		t.Fatalf("BeginIngest: %v, want ErrDiskExhausted", err)
	}
	e.pool.Release(filler)
	_, err := r.Seal()
	wantReason(t, "Seal of the run whose stream hit the disk limit", err, vennv1.ErrorReason_ERROR_REASON_RUN_FAILED)
	if _, err := full.Seal(); err != nil {
		t.Errorf("the other run: %v", err)
	}
}

// TestShape_a_failed_stream_adds_nothing ends a stream that failed before
// any record was accepted beside one that committed: the run's shape and
// its metrics are the committed stream's. A run that fails records only the
// metrics of its committed streams.
func TestShape_a_failed_stream_adds_nothing(t *testing.T) {
	tel := humustest.NewTelemetry()
	e := newMetricsEnv(t, meterProvider(t, tel), &recorder{})
	_, r := e.create(t)
	failed, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	ok := keyed(record.Left, "b", "a")
	sendStream(t, r, []message{ok})
	// Rejected whole: too large for the pool.
	if err := failed.Append(record.Left, records(record.Left, "x", "y", "z"), 2<<30); !errors.Is(err, mem.ErrExhausted) {
		t.Fatalf("Append: %v, want ErrExhausted", err)
	}
	failed.Abandon()
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	want := shapeOf(asRecords(ok))
	want.StreamsMaxConcurrent = 1
	if got := sealed.GetReport().GetData(); !proto.Equal(got, want) {
		t.Errorf("data shape %v, want the committed stream's %v", got, want)
	}
	if n := sum(t, tel, "venn.data.sizes", metrics.PartKey.String("key")); n != 2 {
		t.Errorf("venn.data.sizes counts %d keys, want the committed stream's 2", n)
	}
	// Every message is recorded, the rejected one too: its size is what
	// VENN_MAX_RECV_MESSAGE_BYTES is set against.
	if n, v := observed(t, tel, "venn.ingest.message.size"); n != 2 || v != float64(ok.size+2<<30) {
		t.Errorf("venn.ingest.message.size: %d messages of %v bytes, want both, of %d", n, v, ok.size+2<<30)
	}

	// A run that fails: its committed stream's metrics, and none of Seal's.
	tel = humustest.NewTelemetry()
	e = newMetricsEnv(t, meterProvider(t, tel), &recorder{})
	_, r = e.create(t)
	sendStream(t, r, []message{ok})
	in, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	if err := in.Append(record.Right, records(record.Right, "c"), 100); err != nil {
		t.Fatal(err)
	}
	in.Abandon()
	if _, err := r.Seal(); reason(err) != vennv1.ErrorReason_ERROR_REASON_RUN_FAILED {
		t.Fatalf("Seal of a failed run: %v", err)
	}
	if n := sum(t, tel, "venn.data.sizes"); n != 4 {
		t.Errorf("venn.data.sizes counts %d keys and values, want the committed stream's 4", n)
	}
	if n, _ := observed(t, tel, "venn.data.order.breaks", metrics.ScopeKey.String("stream")); n != 1 {
		t.Errorf("venn.data.order.breaks has %d streams, want the committed one", n)
	}
	for _, name := range []string{"venn.data.records", "venn.data.bytes", "venn.ingest.streams", "venn.ingest.sides.overlap"} {
		if n, _ := observed(t, tel, name); n != 0 {
			t.Errorf("%s has %d points for a run never sealed", name, n)
		}
	}
	if n, _ := observed(t, tel, "venn.data.order.breaks", metrics.ScopeKey.String("run")); n != 0 {
		t.Errorf("venn.data.order.breaks{run} has %d points for a run never sealed", n)
	}
}

// TestShape_each_key_is_hashed_once ingests under a budget small enough
// that messages are split over blocks and the run spills, which makes the
// buffer ask for records again.
func TestShape_each_key_is_hashed_once(t *testing.T) {
	e := newEnv(t, 256<<10)
	var hashed atomic.Int64
	e.m.hash = func(key []byte) uint64 {
		hashed.Add(1)
		return record.Hash(key)
	}
	_, r := e.create(t)
	msgs, recs := messages(randomRecords(rand.New(rand.NewPCG(9, 10)), 20_000, 3000, 200), 300)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	if n := hashed.Load(); n != int64(len(recs)) {
		t.Errorf("%d keys hashed for %d records, want one per record", n, len(recs))
	}
	if r.spills.Load() == 0 {
		t.Error("the run never spilled")
	}
	if _, err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	got, err := classifyAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if d := oracle.Diff(oracle.Classify(recs), got); d != "" {
		t.Error(d)
	}
}

// TestShape_instrument_calls_dont_grow_with_records ingests a million
// records and counts every instrument call: one per message, and a few per
// stream and at Seal.
func TestShape_instrument_calls_dont_grow_with_records(t *testing.T) {
	if testing.Short() {
		t.Skip("a million records")
	}
	tel := humustest.NewTelemetry()
	calls := metricstest.Count(meterProvider(t, tel))
	e := newMetricsEnv(t, calls, &recorder{})
	_, r := e.create(t)
	const n, per, streams = 1_000_000, 1000, 4
	var ins [streams]*Ingest
	for i := range ins {
		in, err := r.BeginIngest()
		if err != nil {
			t.Fatal(err)
		}
		defer in.Abandon()
		ins[i] = in
	}
	batch := make([]*vennv1.Record, per)
	for i := range batch {
		batch[i] = &vennv1.Record{}
	}
	for i := 0; i < n; i += per {
		for j := range batch {
			batch[j].Key = fmt.Appendf(batch[j].Key[:0], "%d", i+j)
		}
		side := record.Side(i / per % 2)
		if err := ins[i/per%streams].Append(side, batch, 1<<20); err != nil {
			t.Fatal(err)
		}
	}
	for _, in := range ins {
		if err := in.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if d := sealed.GetReport().GetData(); d.GetLeft().GetRecords()+d.GetRight().GetRecords() != n {
		t.Fatalf("%d records counted, want %d", d.GetLeft().GetRecords()+d.GetRight().GetRecords(), n)
	}
	total := calls.Total()
	if messages := n / per; calls.Of("venn.ingest.message.size") != messages {
		t.Errorf("venn.ingest.message.size was called %d times for %d messages", calls.Of("venn.ingest.message.size"), messages)
	}
	if total > n/per+200 {
		t.Errorf("%d instrument calls for %d records in %d messages: want one per message and a few per stream", total, n, n/per)
	}
	t.Logf("%d instrument calls for %d records: %.4f per record", total, n, float64(total)/n)
}

// BenchmarkIngest_smallest_records ingests records of a 1-byte key and an
// empty value, the smallest that are joined, where gathering data shape
// costs the largest share: with it, and counting only what v1 did. Each
// hashes every key once. Compare their ns/record.
func BenchmarkIngest_smallest_records(b *testing.B) {
	for _, bc := range []struct {
		name    string
		noShape bool
	}{{"shape", false}, {"v1", true}} {
		b.Run(bc.name, func(b *testing.B) {
			const per = 1000
			batch := make([]*vennv1.Record, per)
			for i := range batch {
				batch[i] = &vennv1.Record{Key: []byte{byte(i)}}
			}
			size := int64(proto.Size(&vennv1.RecordBatch{Records: batch}))
			e := newEnv(b, 1<<30)
			e.m.noShape = bc.noShape
			id, err := e.m.Create()
			if err != nil {
				b.Fatal(err)
			}
			r, err := e.m.Get(id)
			if err != nil {
				b.Fatal(err)
			}
			in, err := r.BeginIngest()
			if err != nil {
				b.Fatal(err)
			}
			defer func() { in.Abandon() }()
			sent := 0
			b.ResetTimer()
			for b.Loop() {
				// A new run every 4 M records keeps the run in memory.
				if sent >= 4<<20 {
					b.StopTimer()
					in.Abandon()
					if err := e.m.Delete(id); err != nil {
						b.Fatal(err)
					}
					if id, err = e.m.Create(); err != nil {
						b.Fatal(err)
					}
					if r, err = e.m.Get(id); err != nil {
						b.Fatal(err)
					}
					if in, err = r.BeginIngest(); err != nil {
						b.Fatal(err)
					}
					sent = 0
					b.StartTimer()
				}
				if err := in.Append(record.Side(sent/per%2), batch, size); err != nil {
					b.Fatal(err)
				}
				sent += per
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*per), "ns/record")
		})
	}
}
