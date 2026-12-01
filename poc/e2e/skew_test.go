//go:build e2e

package e2e

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"iter"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"poc/e2e/gen"
	"poc/e2e/harness"
	vennv1 "poc/gen/venn/v1"
	"poc/internal/oracle"
)

const reasonHotKey = vennv1.ErrorReason_ERROR_REASON_HOT_KEY

// hotRecords returns left records, then right records, of key, with values
// of size bytes, each starting with its number.
func hotRecords(key []byte, left, right, size int) iter.Seq[harness.Record] {
	return func(yield func(harness.Record) bool) {
		for i := range left + right {
			side := harness.Left
			if i >= left {
				side = harness.Right
			}
			v := make([]byte, max(size, 8))
			binary.BigEndian.PutUint64(v, uint64(i))
			if !yield(harness.Record{Side: side, Key: key, Value: v[:max(size, 8)]}) {
				return
			}
		}
	}
}

func concat(seqs ...iter.Seq[harness.Record]) iter.Seq[harness.Record] {
	return func(yield func(harness.Record) bool) {
		for _, s := range seqs {
			for r := range s {
				if !yield(r) {
					return
				}
			}
		}
	}
}

// TestOneSidedHotKey ingests 64 MiB of one key, on one side, under a
// 32 MiB budget and a 3 MiB maximum Match: it needs no Match, so the Classify
// streams it, every value once, however large it is. sort_merge, named or
// fallen back to, streams it in ingest order, in one task. hash sends it as its workers read the
// larger side's units, at once, so the values come in no particular order,
// which v1 leaves free for separate results (PROPOSAL.md §3, goal 5;
// docs/proposal/v2/guarantees.md).
func TestOneSidedHotKey(t *testing.T) {
	t.Parallel()
	for _, side := range []harness.Side{harness.Left, harness.Right} {
		t.Run(fmt.Sprint(side), func(t *testing.T) {
			t.Parallel()
			c := harness.Start(t, harness.Env("VENN_MEMORY_LIMIT_BYTES", "32MiB"))
			ctx := testContext(t)
			key := []byte("one-sided")
			const n = 64_000
			left, right := n, 0
			if side == harness.Right {
				left, right = 0, n
			}
			cfg := gen.Config{Seed: 12, Keys: 10_000, ValueSize: 100}
			id := create(ctx, t, c)
			if err := harness.Ingest(ctx, c.Client, id, concat(cfg.Records(0, 2), hotRecords(key, left, right, 1000), cfg.Records(1, 2))); err != nil {
				t.Fatal(err)
			}
			sealed := seal(ctx, t, c, id)
			if files, _ := spillFiles(t, c, id); files < 2 {
				t.Fatalf("%d run files, want the key spread over several", files)
			}

			v := gen.NewVerifier(cfg)
			// The run joins as sort_merge if it named it, or fell back to it.
			inOrder := harness.AlgorithmOf(sealed.GetJoinAlgorithm()) == "sort_merge"
			var next uint64
			seen := make([]bool, n)
			err := harness.Classify(ctx, c.Client, &vennv1.ClassifyRequest{RunId: id}, func(r *vennv1.ClassifyResult) error {
				rec := r.GetLeftOnly()
				if side == harness.Right {
					rec = r.GetRightOnly()
				}
				if !bytes.Equal(rec.GetKey(), key) {
					if m := r.GetBoth(); m != nil && bytes.Equal(m.GetKey(), key) {
						return fmt.Errorf("a Match of the one-sided key")
					}
					return v.Add(r)
				}
				i := binary.BigEndian.Uint64(rec.GetValue())
				if inOrder && i != next {
					return fmt.Errorf("the key's value %d came after %d: want ingest order", i, next-1)
				}
				if i >= n || seen[i] {
					return fmt.Errorf("the key's value %d again, or out of range", i)
				}
				seen[i] = true
				next++
				return nil
			})
			if err != nil {
				t.Fatalf("Classify: %v", err)
			}
			if err := v.Finish(); err != nil {
				t.Fatal(err)
			}
			if next != n {
				t.Errorf("%d results of the key, want %d", next, n)
			}
			rec := classifyFinished(t, c, id)
			streamed, _ := rec.Int("venn.join_streamed_keys")
			if want := int64(1); inOrder && side == harness.Left && streamed != want {
				t.Errorf("%d keys streamed, want the left key streamed once it outgrew a Match", streamed)
			}
			if peak, _ := rec.Int("venn.pool_peak_bytes"); peak > 32<<20 {
				t.Errorf("pool peak %d above the budget", peak)
			}
			if st := c.State(); st.OOMKilled || !st.Running {
				t.Errorf("container state %+v", st)
			}
			deleteRun(ctx, t, c, id)
			wantNoRunDir(t, c, id)
		})
	}
}

func TestHotKey(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		env         []harness.Option
		left, right int
		size        int
	}{
		// A million records of about 30 bytes, a Match of about 22 MiB:
		// several times the default maximum of 3 MiB.
		{"default", []harness.Option{harness.Env("VENN_MEMORY_LIMIT_BYTES", "32MiB")}, 600_000, 400_000, 16},
		// A Match of about 3 MiB, over a maximum of 1 MiB.
		{"match", []harness.Option{harness.Env("VENN_MEMORY_LIMIT_BYTES", "32MiB"), harness.Env("VENN_MAX_MATCH_BYTES", "1MiB")}, 2, 3000, 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := harness.Start(t, tc.env...)
			ctx := testContext(t)
			key := []byte("N/A")
			cfg := gen.Config{Seed: 13, Keys: 10_000, ValueSize: 100}
			id := create(ctx, t, c)
			if err := harness.Ingest(ctx, c.Client, id, concat(cfg.Records(0, 2), hotRecords(key, tc.left, tc.right, tc.size), cfg.Records(1, 2))); err != nil {
				t.Fatal(err)
			}
			sealed := seal(ctx, t, c, id)
			left, right := cfg.Totals()
			if sealed.GetLeft().GetRecords() != left+uint64(tc.left) || sealed.GetRight().GetRecords() != right+uint64(tc.right) {
				t.Fatalf("Seal = %v", sealed)
			}

			want := &vennv1.HotKey{Key: key, LeftRecords: uint64(tc.left), RightRecords: uint64(tc.right)}
			var first *vennv1.ErrorDetail
			for i := range 2 { // a retry fails the same way
				err := harness.Classify(ctx, c.Client, &vennv1.ClassifyRequest{RunId: id}, func(*vennv1.ClassifyResult) error { return nil })
				wantErr(t, "Classify", err, codes.ResourceExhausted, reasonHotKey)
				re := harness.ErrorDetail(err)
				if !proto.Equal(re.GetHotKey(), want) {
					t.Errorf("HotKey %v, want %v", re.GetHotKey(), want)
				}
				t.Logf("Classify %d: %s", i+1, re.GetDetail())
				if first == nil {
					first = re
				} else if !proto.Equal(re, first) {
					t.Errorf("the retry failed with %v, the first Classify with %v", re, first)
				}
				if again := seal(ctx, t, c, id); !proto.Equal(again, sealed) {
					t.Errorf("SealRun after HOT_KEY = %v, want the run still SEALED with %v", again, sealed)
				}
			}
			deleteRun(ctx, t, c, id)
		})
	}
}

// TestLargeValues joins values of 1 to 1.8 MiB under a 32 MiB budget,
// from run files whose read buffers are smaller than the values: each is
// read when its result is emitted. A Match holds two of them, which keeps
// each ClassifyResponse within the 4 MiB a gRPC client receives by default.
func TestLargeValues(t *testing.T) {
	t.Parallel()
	c := harness.Start(t, harness.Env("VENN_MEMORY_LIMIT_BYTES", "32MiB"), harness.Env("VENN_MAX_MATCH_BYTES", "12MiB"))
	ctx := testContext(t)
	records := randomRecords(14, 20_000)
	for i := range 40 {
		v := make([]byte, 1<<20+(i*97<<10)%(800<<10))
		for j := 0; j < len(v); j += 4096 {
			v[j] = byte(i + j)
		}
		records = append(records, oracle.Record{Side: oracle.Side(i % 2), Key: fmt.Appendf(nil, "large-%d", i/2), Value: v})
	}
	records = append(records, randomRecords(15, 20_000)...)
	id := create(ctx, t, c)
	if err := harness.Ingest(ctx, c.Client, id, seq(records)); err != nil {
		t.Fatal(err)
	}
	wantTotals(t, seal(ctx, t, c, id), records, 1)
	got, err := harness.ClassifyAll(ctx, c.Client, &vennv1.ClassifyRequest{RunId: id})
	if err != nil {
		t.Fatalf("Classify: %v", err)
	}
	// One stream: each Match's values are in ingest order.
	if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
		t.Error(d)
	}
	rec := classifyFinished(t, c, id)
	readBuf, _ := rec.Int("venn.join_read_buffer_bytes")
	files, _ := rec.Int("venn.join_files")
	t.Logf("%d files, read buffers of %d bytes", files, readBuf)
	if files == 0 || readBuf >= 1<<20 {
		t.Errorf("%d files read with buffers of %d bytes, want values larger than the buffers", files, readBuf)
	}
	if st := c.State(); st.OOMKilled || !st.Running {
		t.Errorf("container state %+v", st)
	}
	deleteRun(ctx, t, c, id)
}

// TestValueOrder ingests on one stream under a small budget, so that keys'
// values are spread over several run files, and checks that each Match
// holds each side's values in ingest order.
func TestValueOrder(t *testing.T) {
	t.Parallel()
	c := harness.Start(t, harness.Env("VENN_MEMORY_LIMIT_BYTES", "8MiB"))
	ctx := testContext(t)
	records := randomRecords(16, 400_000)
	id := create(ctx, t, c)
	if err := harness.Ingest(ctx, c.Client, id, seq(records)); err != nil {
		t.Fatal(err)
	}
	wantTotals(t, seal(ctx, t, c, id), records, 1)
	if files, _ := spillFiles(t, c, id); files < 2 {
		t.Fatalf("%d run files, want several", files)
	}
	got, err := harness.ClassifyAll(ctx, c.Client, &vennv1.ClassifyRequest{RunId: id})
	if err != nil {
		t.Fatalf("Classify: %v", err)
	}
	if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
		t.Error(d)
	}
	deleteRun(ctx, t, c, id)
}
