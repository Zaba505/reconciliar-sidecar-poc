package join

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/z5labs/humus/humustest"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/oracle"
)

// sentTo returns opts with Sent adding to n, and counting its calls in
// calls.
func sentTo(opts Options, n, calls *atomic.Int64) Options {
	opts.Sent = func(_ context.Context, bytes int64) {
		if bytes <= 0 {
			panic(fmt.Sprintf("Sent(%d)", bytes))
		}
		n.Add(bytes)
		calls.Add(1)
	}
	return opts
}

// encoded returns the encoded bytes of batches.
func encoded(batches []*vennv1.ClassifyResponse) int64 {
	var n int64
	for _, b := range batches {
		n += int64(proto.Size(b))
	}
	return n
}

// regions returns the regions of mask's bits: left_only, right_only and
// both.
func regions(mask int) []vennv1.Region {
	var out []vennv1.Region
	for i, s := range []vennv1.Region{vennv1.Region_REGION_LEFT_ONLY, vennv1.Region_REGION_RIGHT_ONLY, vennv1.Region_REGION_BOTH} {
		if mask&(1<<i) != 0 {
			out = append(out, s)
		}
	}
	return out
}

// TestRun_property_totals_match_the_oracle_whatever_the_filter joins the
// value-order property's data with any filter, from memory, files or
// both, and with small maximum match sizes that stream one-sided keys: the
// totals are the oracle's of every result, filtered or not, and Sent is
// told every byte of the batches sent.
func TestRun_property_totals_match_the_oracle_whatever_the_filter(t *testing.T) {
	h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{"data/.keep": nil}))
	n := 0
	rapid.Check(t, func(rt *rapid.T) {
		n++
		dir := h.Path(fmt.Sprintf("data/%d", n))
		if err := os.MkdirAll(dir, 0o700); err != nil {
			rt.Fatal(err)
		}
		limit := rapid.Int64Range(256<<10, 8<<20).Draw(rt, "budget")
		e := newEnvOn(h.FS(), dir, limit)
		keys := rapid.SliceOfN(rapid.SliceOfN(rapid.Byte(), 0, 10), 1, 100).Draw(rt, "keys")
		count := rapid.IntRange(0, 2000).Draw(rt, "records")
		recs := make([]oracle.Record, count)
		side := oracle.Side(rapid.IntRange(0, 1).Draw(rt, "first side"))
		for i := range recs {
			if rapid.IntRange(0, 10).Draw(rt, "switch") == 0 {
				side = 1 - side
			}
			v := make([]byte, rapid.IntRange(0, 200).Draw(rt, "value size"))
			for j := range v {
				v[j] = byte(i * (j + 1))
			}
			recs[i] = oracle.Record{Side: side, Key: rapid.SampledFrom(keys).Draw(rt, "key"), Value: v}
		}
		spills := rapid.SliceOfN(rapid.IntRange(0, count), 0, 5).Draw(rt, "spills")
		slices.Sort(spills)
		at := 0
		for _, s := range spills {
			e.ingest(t, recs[at:s], 30)
			at = s
			e.spillNow(t)
		}
		e.ingest(t, recs[at:], 30)
		if rapid.Bool().Draw(rt, "spill at seal") {
			e.seal(t)
		} else if _, err := e.buf.Seal(); err != nil {
			rt.Fatal(err)
		}
		opts := e.options(rapid.IntRange(1, 4).Draw(rt, "parallelism"), rapid.Int64Range(64, 8192).Draw(rt, "batch"))
		opts.Filter = NewFilter(regions(rapid.IntRange(0, 7).Draw(rt, "regions")))
		if rapid.Bool().Draw(rt, "small maximum match") {
			opts.MaxMatchBytes = rapid.Int64Range(1<<10, 64<<10).Draw(rt, "maximum match")
		}
		var sent, calls atomic.Int64
		opts = sentTo(opts, &sent, &calls)
		all := oracle.Classify(recs)
		hot := firstHotKey(all, MaxMatch(limit, opts))
		batches, st, err := e.join(context.Background(), opts)
		if hot != nil {
			if hk, ok := errors.AsType[*HotKeyError](err); !ok || !bytes.Equal(hk.Key, hot.GetKey()) {
				rt.Fatalf("Join: %v, want HOT_KEY for %q", err, hot.GetKey())
			}
			if st.Results != (Stats{}).Results {
				rt.Fatalf("a Join that failed with HOT_KEY returned totals %+v", st.Results)
			}
		} else {
			if err != nil {
				rt.Fatal(err)
			}
			if got, want := st.Results.Proto(), oracle.Totals(all); !proto.Equal(got, want) {
				rt.Fatalf("totals %v, want the oracle's %v", got, want)
			}
		}
		if got, want := sent.Load(), encoded(batches); got != want {
			rt.Fatalf("Sent told %d bytes, the batches sent are %d", got, want)
		}
		if c := calls.Load(); c > int64(st.Tasks) {
			rt.Fatalf("Sent called %d times for %d tasks", c, st.Tasks)
		}
		e.buf.Free()
	})
}

// TestRun_totals_and_sent_whatever_the_filter joins one run of files and
// blocks with each filter: every Join counts the same totals, the
// oracle's, and Sent is told the bytes of each Join's batches, once per
// task at most, however many results there are.
func TestRun_totals_and_sent_whatever_the_filter(t *testing.T) {
	e := newEnv(t, 64<<20)
	recs := randomRecords(rand.New(rand.NewPCG(5, 6)), 6000, 700, 50)
	e.ingest(t, recs[:3000], 20)
	e.spillNow(t)
	e.ingest(t, recs[3000:], 20)
	if _, err := e.buf.Seal(); err != nil {
		t.Fatal(err)
	}
	want := oracle.Totals(oracle.Classify(recs))
	if want.GetMatches() == 0 || want.GetLeftOnly().GetRecords() == 0 || want.GetRightOnly().GetRecords() == 0 {
		t.Fatalf("the data has a region with no results: %v", want)
	}
	for mask := range 8 {
		t.Run(fmt.Sprint(regions(mask)), func(t *testing.T) {
			var sent, calls atomic.Int64
			opts := sentTo(e.options(3, 1024), &sent, &calls)
			opts.Filter = NewFilter(regions(mask))
			batches, st, err := e.join(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			if got := st.Results.Proto(); !proto.Equal(got, want) {
				t.Errorf("totals %v, want the oracle's %v", got, want)
			}
			if got, want := sent.Load(), encoded(batches); got != want {
				t.Errorf("Sent told %d bytes, the batches sent are %d", got, want)
			}
			if c := calls.Load(); c > int64(st.Tasks) || int64(len(batches)) > 0 && c == 0 {
				t.Errorf("Sent called %d times for %d tasks and %d batches", c, st.Tasks, len(batches))
			}
		})
	}
}

// TestRun_a_failed_Join_returns_no_totals: a Join that fails returns no
// totals, though its tasks before the failure counted theirs, and Sent is
// still told what it sent.
func TestRun_a_failed_Join_returns_no_totals(t *testing.T) {
	e := newEnv(t, 64<<20)
	e.ingest(t, randomRecords(rand.New(rand.NewPCG(7, 8)), 4000, 500, 50), 20)
	e.seal(t)
	var sent, calls atomic.Int64
	opts := sentTo(e.options(1, 1024), &sent, &calls)
	batches := 0
	var ok int64 // the bytes of the batches sent before the failure
	fail := errors.New("client went away")
	st, err := Run(t.Context(), e.pool, e.fsys, e.buf, opts, func(r *vennv1.ClassifyResponse) error {
		if batches++; batches == 20 {
			return fail
		}
		ok += int64(proto.Size(r))
		return nil
	})
	if !errors.Is(err, fail) {
		t.Fatalf("Join: %v, want the send's error", err)
	}
	if st.Results != (Stats{}).Results {
		t.Errorf("a failed Join returned totals %+v", st.Results)
	}
	if got := sent.Load(); got != ok {
		t.Errorf("Sent told %d bytes, the 19 batches sent are %d", got, ok)
	}
}

// TestRun_totals_of_streamed_keys_whatever_the_filter joins one-sided keys
// larger than the maximum match size, which are streamed, beside held
// groups and Matches, with each filter: the totals are the oracle's.
func TestRun_totals_of_streamed_keys_whatever_the_filter(t *testing.T) {
	e := newEnv(t, 64<<20)
	recs := randomRecords(rand.New(rand.NewPCG(11, 12)), 2000, 300, 50)
	// 64 left values of 1 KiB, and 48 right ones, under keys of their own:
	// each more than a Match of 16 KiB may hold.
	recs = append(recs, hotRecords([]byte("wide-left"), 64, 0, 1<<10)...)
	recs = append(recs, hotRecords([]byte("wide-right"), 0, 48, 1<<10)...)
	e.ingest(t, recs[:1000], 20)
	e.spillNow(t)
	e.ingest(t, recs[1000:], 20)
	if _, err := e.buf.Seal(); err != nil {
		t.Fatal(err)
	}
	want := oracle.Totals(oracle.Classify(recs))
	for mask := range 8 {
		t.Run(fmt.Sprint(regions(mask)), func(t *testing.T) {
			opts := e.options(2, 1024)
			opts.Filter = NewFilter(regions(mask))
			opts.MaxMatchBytes = 16 << 10
			_, st, err := e.join(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			if mask&1 != 0 && st.Streamed == 0 {
				t.Error("no key was streamed: the test doesn't reach the streamed path")
			}
			if got := st.Results.Proto(); !proto.Equal(got, want) {
				t.Errorf("totals %v, want the oracle's %v", got, want)
			}
		})
	}
}
