package run

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/engine/sortmerge"
	"poc/internal/measure"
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
	// More keys than the sample holds: the estimates, the same in both.
	if want.KeysLeftOnly+want.KeysRightOnly+want.KeysBoth <= measure.SampleKeys {
		t.Fatal("the test's input has too few keys for the estimates")
	}
	for region, keys := range map[string]uint64{"left_only": want.KeysLeftOnly, "right_only": want.KeysRightOnly, "both": want.KeysBoth} {
		if n, v := observed(t, tel, "venn.data.keys", metrics.RegionKey.String(region)); n != 1 || v != float64(keys) {
			t.Errorf("venn.data.keys{%s}: %d points of %v, want one of %d", region, n, v, keys)
		}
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
// of its last key. The run's key sample stays reserved until Seal.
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
	// 16 KiB of hash ranges, 2 KiB of records pending for the key sample,
	// and the rest.
	if streamBytes > 20<<10 {
		t.Errorf("a stream's counters take %d bytes, want about 19 KiB", streamBytes)
	}
	before := e.inUse()
	long := string(make([]byte, 1000))
	if err := in.Append(record.Left, records(record.Left, "a", long), 2000); err != nil {
		t.Fatal(err)
	}
	if err := in.Append(record.Right, records(record.Right, "b"), 2000); err != nil {
		t.Fatal(err)
	}
	// The key sample holds its three keys' 1,002 bytes.
	sample := measure.KeysBytes + 1002
	blocks := e.inUse() - before - 1000 - 1 - sample
	other, err := r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	if got := e.inUse(); got != 2*streamBytes+1001+sample+blocks {
		t.Errorf("%d bytes in use, want two streams' counters, the 1001 bytes of the last keys, the key sample's %d and the blocks' %d", got, sample, blocks)
	}
	if err := in.Commit(); err != nil {
		t.Fatal(err)
	}
	other.Abandon()
	if got := e.inUse(); got != sample+blocks {
		t.Errorf("%d bytes in use once both streams ended, want the key sample's %d and the blocks' %d", got, sample, blocks)
	}
	if _, err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	if got := e.inUse(); got != blocks {
		t.Errorf("%d bytes in use once the run was sealed, want the blocks' %d", got, blocks)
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

// TestShape_the_key_sample_is_reserved_with_the_first_Ingest_message
// reserves a run's key sample and hash ranges with its first Ingest
// message, which can already fail for memory, so that creating a run never
// does. The sample is released at Seal, or when the run is deleted.
func TestShape_the_key_sample_is_reserved_with_the_first_Ingest_message(t *testing.T) {
	e := newEnv(t, 64<<10)
	// A full pool: creating runs reserves nothing.
	filler := e.pool.Limit() - e.pool.Used()
	if err := e.pool.Reserve(filler); err != nil {
		t.Fatal(err)
	}
	_, r := e.create(t)
	_, deleted := e.create(t)
	e.pool.Release(filler)
	if got := e.inUse(); got != 0 {
		t.Fatalf("%d bytes in use with two runs created, want none", got)
	}

	// Two streams' first messages at once reserve one sample.
	ins := make([]*Ingest, 2)
	for i := range ins {
		in, err := r.BeginIngest()
		if err != nil {
			t.Fatal(err)
		}
		defer in.Abandon()
		ins[i] = in
	}
	var wg sync.WaitGroup
	for i, in := range ins {
		wg.Go(func() {
			if err := in.Append(record.Side(i), records(record.Side(i), fmt.Sprint(i)), 100); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for _, in := range ins {
		if err := in.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	// Sealing releases one key sample and its two 1-byte keys.
	before := e.inUse()
	if _, err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	if got := before - e.inUse(); got != measure.KeysBytes+2 {
		t.Errorf("Seal released %d bytes, want one key sample's %d and its keys' 2", got, measure.KeysBytes)
	}
	if r.keys != nil {
		t.Error("the sealed run still has its key sample")
	}

	// Deleting a run releases its sample with the rest.
	before = e.inUse()
	sendStream(t, deleted, []message{keyed(record.Left, "a", "b")})
	if err := e.m.Delete(deleted.id); err != nil {
		t.Fatal(err)
	}
	if got := e.inUse(); got != before {
		t.Errorf("%d bytes in use once the run that ingested was deleted, want the %d before it did", got, before)
	}

	// A run that fails is never sealed: it releases its sample when it
	// fails.
	_, failed := e.create(t)
	in, err := failed.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	if err := in.Append(record.Left, records(record.Left, "a"), 100); err != nil {
		t.Fatal(err)
	}
	if failed.keys == nil {
		t.Fatal("no key sample after the run's first message")
	}
	in.Abandon()
	if failed.keys != nil {
		t.Error("the failed run still has its key sample")
	}
	if _, err := failed.Seal(); reason(err) != vennv1.ErrorReason_ERROR_REASON_RUN_FAILED {
		t.Fatalf("Seal of the failed run: %v", err)
	}

	// A first message without room for the sample fails for memory, with
	// no record accepted, and leaves the run OPEN, with no sample.
	_, r = e.create(t)
	in, err = r.BeginIngest()
	if err != nil {
		t.Fatal(err)
	}
	filler = e.pool.Free() - measure.KeysBytes + 1
	if err := e.pool.Reserve(filler); err != nil {
		t.Fatal(err)
	}
	if err := in.Append(record.Left, records(record.Left, "a"), 100); !errors.Is(err, mem.ErrExhausted) {
		t.Fatalf("Append with no room for the key sample: %v, want ErrExhausted", err)
	}
	in.Abandon()
	e.pool.Release(filler)
	if r.keys != nil {
		t.Error("the run has a key sample it had no room for")
	}
	if _, err := r.Seal(); err != nil {
		t.Errorf("a message refused for the key sample's memory must leave the run OPEN: %v", err)
	}
}

// TestShape_keys_in_hash_order_are_estimated ingests a run's keys in the
// order of their hashes, so that the key sample's first keys are its last
// and every later key falls above its cutoff: the run's distinct keys are
// still estimated, and not taken to be the 1,024 the sample holds.
func TestShape_keys_in_hash_order_are_estimated(t *testing.T) {
	const keys = 20_000
	var recs []oracle.Record
	for i := range keys {
		recs = append(recs, oracle.Record{Side: oracle.Side(i % 2), Key: fmt.Appendf(nil, "key %d", i)})
	}
	slices.SortFunc(recs, func(a, b oracle.Record) int { return cmp.Compare(record.Hash(a.Key), record.Hash(b.Key)) })
	e := newEnv(t, 1<<30)
	_, r := e.create(t)
	// Messages of 512 records fill the sample exactly at the end of the
	// second: no later key reaches it.
	msgs, _ := messages(recs, 512)
	sendStream(t, r, msgs)
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	d := sealed.GetReport().GetData()
	// Within 4 standard errors of the estimate, 1/sqrt(1,022) each.
	total := float64(d.GetKeysLeftOnly() + d.GetKeysRightOnly() + d.GetKeysBoth())
	if bound := 4 / math.Sqrt(measure.SampleKeys-2); math.Abs(total/keys-1) > bound {
		t.Errorf("%v distinct keys estimated, want %d within %.1f%%", total, keys, 100*bound)
	}
}

// TestShape_the_key_metrics_carry_the_reports_figures ingests fewer keys
// than the sample holds, so that its figures are exact, and checks the
// metrics of the key sample and the hash ranges against the report, and the
// Match sizes against the Matches the Classify returns.
func TestShape_the_key_metrics_carry_the_reports_figures(t *testing.T) {
	tel := humustest.NewTelemetry()
	e := newReportEnv(t, meterProvider(t, tel), &recorder{})
	_, r := e.create(t)
	rng := rand.New(rand.NewPCG(11, 12))
	var recs []oracle.Record
	for i := range 600 {
		key := fmt.Appendf(nil, "key %d", i)
		left, right := rng.IntN(4), rng.IntN(3)
		if left+right == 0 {
			left = 1
		}
		for j := range left + right {
			side := oracle.Left
			if j >= left {
				side = oracle.Right
			}
			recs = append(recs, oracle.Record{Side: side, Key: key, Value: make([]byte, rng.IntN(300))})
		}
	}
	// Empty keys, which the sample never holds.
	recs = append(recs, oracle.Record{Side: oracle.Left}, oracle.Record{Side: oracle.Right, Value: []byte("v")})
	rng.Shuffle(len(recs), func(i, j int) { recs[i], recs[j] = recs[j], recs[i] })
	msgs, _ := messages(recs, 50)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	d := sealed.GetReport().GetData()
	results, err := classifyAll(r)
	if err != nil {
		t.Fatal(err)
	}

	// The report's figures are exact, from fewer keys than the sample holds.
	want := &vennv1.DataShape{Left: &vennv1.SideShape{}, Right: &vennv1.SideShape{}}
	keysOf(want, recs)
	if d.GetKeysLeftOnly() != want.KeysLeftOnly || d.GetKeysRightOnly() != want.KeysRightOnly || d.GetKeysBoth() != want.KeysBoth {
		t.Errorf("keys %d, %d, %d; want %d, %d, %d", d.GetKeysLeftOnly(), d.GetKeysRightOnly(), d.GetKeysBoth(), want.KeysLeftOnly, want.KeysRightOnly, want.KeysBoth)
	}
	distinct := d.GetKeysLeftOnly() + d.GetKeysRightOnly() + d.GetKeysBoth()
	if distinct != 600 {
		t.Fatalf("%d distinct keys, want 600", distinct)
	}

	for region, n := range map[string]uint64{"left_only": d.GetKeysLeftOnly(), "right_only": d.GetKeysRightOnly(), "both": d.GetKeysBoth()} {
		if c, v := observed(t, tel, "venn.data.keys", metrics.RegionKey.String(region)); c != 1 || v != float64(n) {
			t.Errorf("venn.data.keys{%s}: %d points of %v, want one of %d", region, c, v, n)
		}
	}
	var keyBytes uint64
	seen := map[string]bool{}
	for _, rec := range recs {
		if len(rec.Key) > 0 && !seen[string(rec.Key)] {
			seen[string(rec.Key)] = true
			keyBytes += uint64(len(rec.Key))
		}
	}
	if c, v := observed(t, tel, "venn.data.key.size"); c != distinct || v != float64(keyBytes) {
		t.Errorf("venn.data.key.size: %d points of %v bytes, want one per key, %d, of %d", c, v, distinct, keyBytes)
	}
	for _, c := range []struct {
		side  oracle.Side
		shape *vennv1.SideShape
	}{{oracle.Left, d.GetLeft()}, {oracle.Right, d.GetRight()}} {
		side, shape := record.Side(c.side).String(), c.shape
		// One point per sampled key, 0 included, whose sum is the side's
		// records of non-empty keys, and whose largest is the report's.
		var records uint64
		for _, rec := range recs {
			if rec.Side == c.side && len(rec.Key) > 0 {
				records++
			}
		}
		on := d.GetKeysBoth() + d.GetKeysLeftOnly()
		if side == "right" {
			on = d.GetKeysBoth() + d.GetKeysRightOnly()
		}
		points := histogram(t, tel, "venn.data.records_per_key")
		var count uint64
		var sum, most float64
		for _, p := range points {
			if v, _ := p.Attributes.Value(metrics.SideKey); v.AsString() == side {
				count += p.Count
				sum += p.Sum
				if m, ok := p.Max.Value(); ok {
					most = max(most, m)
				}
			}
		}
		if count != distinct || sum != float64(records) || most != float64(shape.GetRecordsPerKeyMax()) {
			t.Errorf("venn.data.records_per_key{%s}: %d points of %v records, the largest %v; want %d of %d, the largest %d", side, count, sum, most, distinct, records, shape.GetRecordsPerKeyMax())
		}
		if mean := float64(records) / float64(on); shape.GetRecordsPerKeyMean() != mean {
			t.Errorf("%s records_per_key_mean %v, want %v", side, shape.GetRecordsPerKeyMean(), mean)
		}
		if len(shape.GetPartitionSkew()) != len(measure.Partitions) {
			t.Fatalf("%s partition_skew %v, want one per partition count", side, shape.GetPartitionSkew())
		}
		for i, p := range measure.Partitions {
			if c, v := observed(t, tel, "venn.data.partition.skew", metrics.SideKey.String(side), metrics.PartitionsKey.Int(p)); c != 1 || v != shape.GetPartitionSkew()[i] {
				t.Errorf("venn.data.partition.skew{%s, %d}: %d points of %v, want one of %v", side, p, c, v, shape.GetPartitionSkew()[i])
			}
		}
	}

	// Each key on both sides' Match, measured as the Classify sends it.
	var matches, matchBytes uint64
	var largest int
	for _, res := range results {
		if m := res.GetBoth(); m != nil {
			matches++
			matchBytes += uint64(proto.Size(m))
			largest = max(largest, proto.Size(m))
		}
	}
	var most float64
	for _, p := range histogram(t, tel, "venn.data.match.size") {
		if m, ok := p.Max.Value(); ok {
			most = max(most, m)
		}
	}
	if c, v := observed(t, tel, "venn.data.match.size"); c != d.GetKeysBoth() || c != matches || v != float64(matchBytes) || most != float64(largest) {
		t.Errorf("venn.data.match.size: %d points of %v bytes, the largest %v; want the %d Matches' %d bytes, the largest %d", c, v, most, matches, matchBytes, largest)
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
	if sm(r).Spills() == 0 {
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
	// At Seal, a few calls per sampled key: its size, its records on each
	// side, and its Match's size.
	if seal := 4 * measure.SampleKeys; total > n/per+seal+200 {
		t.Errorf("%d instrument calls for %d records in %d messages: want one per message, a few per stream, and %d at most at Seal", total, n, n/per, seal)
	}
	t.Logf("%d instrument calls for %d records: %.4f per record", total, n, float64(total)/n)
}

// BenchmarkIngest_smallest_records ingests records of an empty value, and
// a key of 1 byte or of 8, the smallest that are joined, where gathering
// data shape costs the largest share: with it, and counting only what v1
// did. Each hashes every key once. Compare their ns/record.
//
// The 1-byte keys are the key sample's worst case: there are 256 of them,
// fewer than it holds, so it counts every record. The 8-byte keys are all
// distinct, the common case of a run of many keys: the sample is soon full,
// and few records pass its cutoff.
func BenchmarkIngest_smallest_records(b *testing.B) {
	for _, keys := range []struct {
		name string
		size int
	}{{"1-byte keys", 1}, {"8-byte keys", 8}} {
		for _, bc := range []struct {
			name    string
			noShape bool
		}{{"shape", false}, {"v1", true}} {
			b.Run(keys.name+"/"+bc.name, func(b *testing.B) {
				benchmarkIngest(b, keys.size, bc.noShape)
			})
		}
	}
}

func benchmarkIngest(b *testing.B, keySize int, noShape bool) {
	const per = 1000
	batch := make([]*vennv1.Record, per)
	for i := range batch {
		batch[i] = &vennv1.Record{Key: make([]byte, keySize)}
	}
	// next gives the batch's records the next keys: 1-byte keys cycle
	// through 256, and 8-byte keys count up.
	var count uint64
	next := func() {
		for _, r := range batch {
			if keySize == 1 {
				r.Key[0] = byte(count)
			} else {
				binary.LittleEndian.PutUint64(r.Key, count)
			}
			count++
		}
	}
	next()
	size := int64(proto.Size(&vennv1.RecordBatch{Records: batch}))
	e := newEnv(b, 1<<30)
	e.m.noShape = noShape
	id, _, err := e.m.Create(sortmerge.Defaults(), "")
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
			if id, _, err = e.m.Create(sortmerge.Defaults(), ""); err != nil {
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
		if keySize > 1 {
			b.StopTimer()
			next()
			b.StartTimer()
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*per), "ns/record")
}
