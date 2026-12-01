package run

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/z5labs/humus"
	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"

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

// createHash registers hash again, with the test hook fail, in place of
// the one the Manager has, and creates a run of it with its default
// settings.
func (e *env) createHash(t *testing.T, fail func(stage, reason string) bool) (string, *Run) {
	t.Helper()
	e.m.algos[hash.Name] = hash.Algorithm{Fail: fail}
	id, resolved, err := e.m.Create(hash.With(0), "")
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(resolved, hash.With(hash.DefaultMemoryPercent)) {
		t.Fatalf("Create resolved %v, want hash's defaults", resolved)
	}
	r, err := e.m.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return id, r
}

// hs returns r's hash Store.
func hs(r *Run) *hash.Store { return r.store.(*hash.Store) }

// failAt is a test hook that fails the check of stage and reason from its
// after-th time on, counting from 1, and counts the checks it saw.
type failAt struct {
	stage, reason string
	after         int
	mu            sync.Mutex
	seen          int
	// then, if not nil, is called each time the hook fails a check.
	then func()
}

func (f *failAt) fail(stage, reason string) bool {
	if stage != f.stage || reason != f.reason {
		return false
	}
	f.mu.Lock()
	f.seen++
	fire := f.seen >= max(f.after, 1)
	then := f.then
	f.mu.Unlock()
	if fire && then != nil {
		then()
	}
	return fire
}

// sidesOf returns records of both sides, in a random order: n[s] records
// of side s, whose keys are drawn from keys[s] keys starting at from[s], so
// that the sides share the keys their ranges share, with values of up to
// value[s] bytes. One record in a hundred has an empty key.
func sidesOf(rng *rand.Rand, n, from, keys, value [2]int) []oracle.Record {
	var out []oracle.Record
	for s := range 2 {
		for range n[s] {
			var key []byte
			if rng.IntN(100) > 0 {
				key = fmt.Appendf(nil, "key-%07d", from[s]+rng.IntN(keys[s]))
			}
			v := make([]byte, rng.IntN(value[s]+1))
			for i := range v {
				v[i] = byte(rng.Uint32())
			}
			out = append(out, oracle.Record{Side: oracle.Side(s), Key: key, Value: v})
		}
	}
	rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// fitting returns records that fit hash's share of a budget of 4 MiB, but
// spill: a small left side, and a right side of about 9 MB, few of whose
// keys are on the left.
func fitting(seed uint64) []oracle.Record {
	return sidesOf(rand.New(rand.NewPCG(seed, 30)), [2]int{2000, 40000}, [2]int{0, 1500}, [2]int{2000, 200000}, [2]int{60, 400})
}

// int64Points returns the data points of the int64 histogram named name.
func int64Points(t *testing.T, tel *humustest.Telemetry, name string) []metricdata.HistogramDataPoint[int64] {
	t.Helper()
	rm, err := tel.Metrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			h, ok := m.Data.(metricdata.Histogram[int64])
			if !ok {
				t.Fatalf("%s is a %T, want an int64 Histogram", name, m.Data)
			}
			return h.DataPoints
		}
	}
	return nil
}

// checkFellBack checks that the run id, sealed as sealed, fell back once,
// at stage for reason: SealRunResponse reports sort_merge with its
// defaults and why; venn.join.fallbacks counted it once; "run fell back"
// logged it once, with the numbers its check compared; and the run's
// histograms recorded at Seal carry venn.join.fallback true.
func checkFellBack(t *testing.T, tel *humustest.Telemetry, logs *recorder, id string, sealed *vennv1.SealRunResponse, stage, reason string) {
	t.Helper()
	if !proto.Equal(sealed.GetJoinAlgorithm(), sortmerge.Defaults()) {
		t.Errorf("SealRun's join_algorithm %v, want sort_merge's defaults", sealed.GetJoinAlgorithm())
	}
	if fb := sealed.GetFallback(); fb.GetStage() != stage || fb.GetReason() != reason {
		t.Errorf("SealRun's fallback %v, want stage %q and reason %q", fb, stage, reason)
	}
	if n := sum(t, tel, "venn.join.fallbacks"); n != 1 {
		t.Errorf("venn.join.fallbacks counted %d, want 1", n)
	}
	if n := sum(t, tel, "venn.join.fallbacks", metrics.FbStageKey.String(stage), metrics.FbReasonKey.String(reason),
		metrics.AlgorithmKey.String(hash.Name)); n != 1 {
		t.Errorf("venn.join.fallbacks counted %d with stage %q, reason %q and algorithm hash, want 1", n, stage, reason)
	}
	recs := logs.find("run fell back")
	if len(recs) != 1 {
		t.Fatalf("%d \"run fell back\" records, want 1", len(recs))
	}
	got := recs[0]
	for k, want := range map[string]string{"venn.run_id": id, "venn.fallback.stage": stage, "venn.fallback.reason": reason, "venn.join.algorithm": hash.Name} {
		if got[k].String() != want {
			t.Errorf("\"run fell back\" %s = %v, want %q", k, got[k], want)
		}
	}
	if _, ok := got["venn.hash.share_bytes"]; !ok {
		t.Errorf("\"run fell back\" %v, want the numbers its check compared", got)
	}
	if sealedLog := logs.find("run sealed"); len(sealedLog) != 1 || !sealedLog[0]["venn.join.fallback"].Bool() {
		t.Errorf("\"run sealed\" records %v, want one with venn.join.fallback true", sealedLog)
	}
	pts := int64Points(t, tel, "venn.data.records")
	if len(pts) == 0 {
		t.Error("no venn.data.records recorded at Seal")
	}
	for _, p := range pts {
		if v, ok := p.Attributes.Value(metrics.FallbackKey); !ok || !v.AsBool() {
			t.Errorf("venn.data.records %v, want venn.join.fallback true", p.Attributes)
		}
	}
}

// TestHash_falls_back_and_joins_like_the_oracle makes each of hash's three
// fallbacks happen, forced by the test hook and reached on real data. The
// run joins like the oracle through sort_merge, each key's values in ingest
// order; Seal returns no error; SealRunResponse reports the stage and
// reason; and the fallback is counted and logged once.
func TestHash_falls_back_and_joins_like_the_oracle(t *testing.T) {
	for _, c := range []struct {
		name          string
		limit         int64
		records       []oracle.Record
		stage, reason string
		hook          *failAt
		files         bool // the run wrote unsorted files before it fell back
	}{
		{
			name: "ingest forced", limit: 4 << 20, records: fitting(1),
			stage: hash.StageIngest, reason: hash.ReasonBuildTooLarge,
			hook:  &failAt{stage: hash.StageIngest, reason: hash.ReasonBuildTooLarge, after: 2},
			files: true,
		},
		{
			// Both sides large against a small budget: the smaller passes
			// the share as the run spills.
			name: "ingest", limit: 512 << 10,
			records: sidesOf(rand.New(rand.NewPCG(2, 30)), [2]int{12000, 14000}, [2]int{0, 0}, [2]int{8000, 8000}, [2]int{120, 120}),
			stage:   hash.StageIngest, reason: hash.ReasonBuildTooLarge,
		},
		{
			name: "seal forced", limit: 4 << 20, records: fitting(3),
			stage: hash.StageSeal, reason: hash.ReasonBuildTooLarge,
			hook:  &failAt{stage: hash.StageSeal, reason: hash.ReasonBuildTooLarge},
			files: true,
		},
		{
			// A small left side, every key of the right on it, and the
			// right's values too many to hold.
			name: "seal", limit: 4 << 20,
			records: sidesOf(rand.New(rand.NewPCG(4, 30)), [2]int{3000, 24000}, [2]int{0, 0}, [2]int{3000, 3000}, [2]int{40, 200}),
			stage:   hash.StageSeal, reason: hash.ReasonBuildTooLarge,
		},
		{
			name: "no_memory forced", limit: 4 << 20, records: fitting(5),
			stage: hash.StageSeal, reason: hash.ReasonNoMemory,
			hook:  &failAt{stage: hash.StageSeal, reason: hash.ReasonNoMemory},
			files: true,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			e, tel, _, logs := diagEnv(t, c.limit)
			var fail func(string, string) bool
			if c.hook != nil {
				fail = c.hook.fail
			}
			id, r := e.createHash(t, fail)
			msgs, _ := messages(c.records, 50)
			if err := ingestStreams(r, 2, msgs); err != nil {
				t.Fatal(err)
			}
			t.Logf("%d spills, %d bytes on disk", hs(r).Spills(), e.disk.Used())
			sealed, err := r.Seal()
			if err != nil {
				t.Fatalf("Seal: %v, want the run to fall back without an error", err)
			}
			checkFellBack(t, tel, logs, id, sealed, c.stage, c.reason)
			s := hs(r).FallenBack()
			if s == nil {
				t.Fatal("the run's Store didn't fall back")
			}
			if n := len(s.Unsorted()); n != 0 {
				t.Errorf("%d unsorted files left after Seal", n)
			}
			if c.files && s.Converted() == 0 {
				t.Errorf("no converted runs; the test wants unsorted files written before the fallback (%d spills)", hs(r).Spills())
			}
			e.checkUnsortedFiles(t, r, 0)
			if se := sealed.GetReport().GetSeal(); c.files && (se.GetRead().GetBytes() == 0 || se.GetWrite().GetBytes() == 0 || se.GetMemoryPeakBytes() == 0) {
				t.Errorf("the seal phase's usage %v, want the conversion's reads and writes, and the run's peak", se)
			}
			got, err := classifyRun(r)
			if err != nil {
				t.Fatal(err)
			}
			if d := oracle.DiffOrdered(oracle.Classify(c.records), got); d != "" {
				t.Fatal(d)
			}
			// A second Seal reports the same, and counts nothing again.
			again, err := r.Seal()
			if err != nil || again != sealed {
				t.Errorf("second Seal = %v, %v; want the same response", again, err)
			}
			if n := sum(t, tel, "venn.join.fallbacks"); n != 1 {
				t.Errorf("venn.join.fallbacks counted %d after a second Seal, want 1", n)
			}
			t.Logf("%d spills before the fallback, %d converted runs, %d files", hs(r).Spills(), s.Converted(), len(s.Files()))
		})
	}
}

// TestHash_no_memory_on_real_data seals a run that never spilled while
// other memory leaves the pool room for the probe pass's read buffer but
// not its table: the run falls back with reason no_memory. It needs no
// memory to seal as sort_merge, since it never spilled, and once the other
// memory is released, it joins like the oracle.
func TestHash_no_memory_on_real_data(t *testing.T) {
	e, tel, _, logs := diagEnv(t, 8<<20)
	id, r := e.createHash(t, nil)
	records := sidesOf(rand.New(rand.NewPCG(6, 30)), [2]int{60000, 60000}, [2]int{0, 30000}, [2]int{60000, 60000}, [2]int{4, 4})
	msgs, _ := messages(records, 200)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	if n := hs(r).Spills(); n != 0 {
		t.Fatalf("the run spilled %d times; the test needs it in memory", n)
	}
	// Room for the read buffer, a block and its decoder, not for the 240
	// KB of the table's build chains.
	room := int64(2*sortmerge.BlockSize(e.pool.Limit())) + 64<<10
	filler := e.pool.Limit() - e.pool.Used() + e.pool.Idle() - room
	if err := e.pool.Reserve(filler); err != nil {
		t.Fatal(err)
	}
	sealed, err := r.Seal()
	e.pool.Release(filler)
	if err != nil {
		t.Fatalf("Seal: %v, want the run to fall back without an error", err)
	}
	checkFellBack(t, tel, logs, id, sealed, hash.StageSeal, hash.ReasonNoMemory)
	if fb := logs.find("run fell back"); len(fb) == 1 && fb[0]["venn.hash.reserve_error"].String() == "" {
		t.Errorf("\"run fell back\" %v, want the reservation that failed", fb[0])
	}
	got, err := classifyRun(r)
	if err != nil {
		t.Fatal(err)
	}
	if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
		t.Fatal(d)
	}
}

// TestHash_a_run_that_fits_is_sealed_as_hash: a run that spilled, whose
// build side fits its share, is sealed as hash, with what its probe pass
// measured in the SealReport's diagnostics and in venn.hash.need. Ingest
// and Seal record the shared measurements through the recorder, the run's
// account and the counting layer (engine rule 5): the spills' writes and
// files in the ingest phase, the probe pass's reads in the seal phase, and
// the run's peaks. It joins like the oracle, each key's values in ingest
// order.
func TestHash_a_run_that_fits_is_sealed_as_hash(t *testing.T) {
	e, tel, _, logs := diagEnv(t, 4<<20)
	_, r := e.createHash(t, nil)
	records := fitting(7)
	msgs, _ := messages(records, 50)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	if hs(r).Spills() == 0 {
		t.Fatal("the run didn't spill")
	}
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(sealed.GetJoinAlgorithm(), hash.With(hash.DefaultMemoryPercent)) || sealed.GetFallback() != nil {
		t.Errorf("SealRun's join_algorithm %v and fallback %v, want hash's and none", sealed.GetJoinAlgorithm(), sealed.GetFallback())
	}
	if hs(r).FallenBack() != nil || sum(t, tel, "venn.join.fallbacks") != 0 || len(logs.find("run fell back")) != 0 {
		t.Error("a run that fits fell back")
	}
	report := sealed.GetReport()
	need := report.GetDiagnostics()["hash.need_bytes"]
	share := report.GetDiagnostics()["hash.share_bytes"]
	if need <= 0 || need > share || share != float64(e.pool.Limit()/2) {
		t.Errorf("diagnostics %v, want hash.need_bytes within hash.share_bytes, half the budget", report.GetDiagnostics())
	}
	if report.GetDiagnostics()["hash.units"] < 1 {
		t.Errorf("diagnostics %v, want the larger side's units", report.GetDiagnostics())
	}
	pts := int64Points(t, tel, "venn.hash.need")
	if len(pts) != 1 || pts[0].Count != 1 || float64(pts[0].Sum) != need {
		t.Errorf("venn.hash.need %v, want the one probe pass's %v", pts, need)
	}
	in, se := report.GetIngest(), report.GetSeal()
	if in.GetSpills() == 0 || in.GetWrite().GetBytes() == 0 || in.GetFilesCreated() == 0 || in.GetMemoryPeakBytes() == 0 || in.GetDiskPeakBytes() == 0 {
		t.Errorf("the ingest phase's usage %v, want its spills, their writes and files, and its peaks", in)
	}
	if se.GetRead().GetBytes() == 0 || se.GetMemoryPeakBytes() == 0 {
		t.Errorf("the seal phase's usage %v, want the probe pass's reads and the run's peak", se)
	}
	if se.GetWrite().GetBytes() == 0 || se.GetSpills() == 0 {
		t.Errorf("the seal phase's usage %v, want the write of what the run still held of the larger side", se)
	}
	if e.inUse() > int64(2*sortmerge.BlockSize(e.pool.Limit()))+measure.KeysBytes+shapeBytes+e.pool.Limit()/2 {
		t.Errorf("%d bytes in use after Seal; the probe pass's table should be freed", e.inUse())
	}
	got, err := classifyRun(r)
	if err != nil {
		t.Fatal(err)
	}
	if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
		t.Fatal(d)
	}
}

// TestHash_probe_pass_finds_the_hot_key_sort_merge_names seals the same
// records as hash and as sort_merge. The records have hot keys, and the
// right side's values are too many for hash's share: the hash run is sealed
// as hash all the same, and its Classify fails before sending anything with
// the HOT_KEY sort_merge's names, with the same key, counts and sizes.
func TestHash_probe_pass_finds_the_hot_key_sort_merge_names(t *testing.T) {
	for _, build := range []oracle.Side{oracle.Left, oracle.Right} {
		t.Run(fmt.Sprintf("build=%v", build), func(t *testing.T) { testHotKey(t, build) })
	}
}

// testHotKey is TestHash_probe_pass_finds_the_hot_key_sort_merge_names,
// with build the smaller side, the build side.
func testHotKey(t *testing.T, build oracle.Side) {
	e, _, _, logs := diagEnv(t, 4<<20)
	rng := rand.New(rand.NewPCG(8, 30))
	records := sidesOf(rng, [2]int{3000, 8000}, [2]int{0, 0}, [2]int{3000, 6000}, [2]int{40, 100})
	for _, hot := range []string{"hot-a", "hot-b", "hot-c"} {
		records = append(records, oracle.Record{Side: oracle.Left, Key: []byte(hot), Value: []byte("l")})
		for range 4000 {
			records = append(records, oracle.Record{Side: oracle.Right, Key: []byte(hot), Value: make([]byte, 200)})
		}
	}
	if build == oracle.Right {
		for i := range records {
			records[i].Side = 1 - records[i].Side
		}
	}
	rng.Shuffle(len(records), func(i, j int) { records[i], records[j] = records[j], records[i] })
	msgs, _ := messages(records, 50)

	_, h := e.createHash(t, nil)
	if err := ingestStreams(h, 2, msgs); err != nil {
		t.Fatal(err)
	}
	sealed, err := h.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if sealed.GetFallback() != nil {
		t.Errorf("a run with a hot key fell back: %v", sealed.GetFallback())
	}
	if d := sealed.GetReport().GetDiagnostics(); d["hash.need_bytes"] <= d["hash.share_bytes"] {
		t.Errorf("diagnostics %v; the test wants a run that doesn't fit", d)
	}
	if s := logs.find("run sealed"); len(s) != 1 || !s[0]["venn.hash.hot_key"].Bool() {
		t.Errorf("\"run sealed\" %v, want venn.hash.hot_key true", s)
	}
	var sent int
	err = h.Classify(context.Background(), join.NewFilter(nil), func(*vennv1.ClassifyResponse) error { sent++; return nil })
	hashErr, ok := errors.AsType[*join.HotKeyError](err)
	if !ok {
		t.Fatalf("Classify of the hash run: %v, want a HotKeyError", err)
	}
	if sent != 0 {
		t.Errorf("Classify sent %d batches before HOT_KEY", sent)
	}

	_, s := e.create(t)
	if err := ingestStreams(s, 2, msgs); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Seal(); err != nil {
		t.Fatal(err)
	}
	_, err = classifyAll(s)
	smErr, ok := errors.AsType[*join.HotKeyError](err)
	if !ok {
		t.Fatalf("Classify of the sort_merge run: %v, want a HotKeyError", err)
	}
	if string(hashErr.Key) != string(smErr.Key) || hashErr.Left != smErr.Left || hashErr.Right != smErr.Right ||
		hashErr.Size != smErr.Size || hashErr.Limit != smErr.Limit {
		t.Errorf("hash's HOT_KEY %q %+v, want sort_merge's %q %+v", hashErr.Key, *hashErr, smErr.Key, *smErr)
	}
}

// TestHash_Seal_that_fails_partway_through_a_conversion_can_be_called_again
// makes the conversion of a run that fell back at Seal fail partway: on the
// disk, when another run takes the disk the first file converted frees; and
// on the pool, when other memory, taken as the fallback is decided, leaves
// no room for a file's blocks. The failed Seal leaves the run OPEN with
// every record. It takes more, and once there is room, Seal carries on,
// the fallback counted and logged once, and the run joins like the oracle.
func TestHash_Seal_that_fails_partway_through_a_conversion_can_be_called_again(t *testing.T) {
	for _, short := range []string{"disk", "pool"} {
		t.Run(short, func(t *testing.T) {
			const limit = 4 << 20
			hook := &removeHook{}
			e := newEnvOn(t, limit, 1<<30, testCodec, func(fsys humus.FS) humus.FS { hook.FS = fsys; return hook })
			tel := humustest.NewTelemetry()
			inst, err := metrics.New(meterProvider(t, tel))
			if err != nil {
				t.Fatal(err)
			}
			logs := &recorder{}
			e.m.inst, e.m.log = inst, slog.New(logs)

			records := fitting(9)
			msgs, _ := messages(records, 50)
			late := len(msgs) * 9 / 10

			var filler int64
			var want error
			fail := &failAt{stage: hash.StageSeal, reason: hash.ReasonBuildTooLarge}
			switch short {
			case "disk":
				// Once the conversion begins, another run takes every byte
				// of disk left, and the disk each file converted frees.
				hook.set(func(string) {
					n := e.disk.Limit() - e.disk.Used()
					if err := e.disk.Reserve(n); err != nil {
						t.Error(err)
					}
					filler += n
				})
				want = spill.ErrDiskExhausted
			case "pool":
				// As the fallback is decided, other memory takes all but a
				// block of what is free.
				fail.then = func() {
					if filler != 0 {
						return
					}
					filler = e.pool.Limit() - e.pool.Used() + e.pool.Idle() - int64(sortmerge.BlockSize(e.pool.Limit()))
					if err := e.pool.Reserve(filler); err != nil {
						t.Error(err)
					}
				}
				want = mem.ErrExhausted
			}
			id, r := e.createHash(t, fail.fail)
			if err := ingestStreams(r, 2, msgs[:late]); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Seal(); !errors.Is(err, want) {
				t.Fatalf("Seal: %v, want %v", err, want)
			}
			s := hs(r).FallenBack()
			if s == nil {
				t.Fatal("the run didn't fall back")
			}
			if _, err := classifyRun(r); reason(err) != vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE {
				t.Errorf("Classify after a failed Seal: %v, want the run not sealed", err)
			}
			switch short {
			case "disk":
				hook.set(nil)
				e.disk.Release(filler)
			case "pool":
				e.pool.Release(filler)
			}
			// The run is OPEN again, and takes more records.
			if err := ingestStreams(r, 2, msgs[late:]); err != nil {
				t.Fatalf("Ingest after the failed Seal: %v", err)
			}
			sealed, err := r.Seal()
			if err != nil {
				t.Fatalf("Seal once there is room: %v", err)
			}
			checkFellBack(t, tel, logs, id, sealed, hash.StageSeal, hash.ReasonBuildTooLarge)
			if got := sealed.GetLeft().GetRecords() + sealed.GetRight().GetRecords(); got != uint64(len(records)) {
				t.Errorf("sealed %d records, ingested %d", got, len(records))
			}
			if n := len(s.Unsorted()); n != 0 {
				t.Errorf("%d unsorted files left after the second Seal", n)
			}
			e.checkUnsortedFiles(t, r, 0)
			got, err := classifyRun(r)
			if err != nil {
				t.Fatal(err)
			}
			if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
				t.Fatal(d)
			}
		})
	}
}

// TestHash_probe_pass_measure_is_within_the_estimates_error seals hash
// runs of generated data, of known distinct keys, overlap and records per
// key. The probe pass's measure, hash.need_bytes, is exactly the figures of
// docs/proposal/v2/hash.md, The table, added up from the data's exact
// counts; and the estimate of hash's need, from the run's key sample, is
// within #17's stated error of it (internal/measure,
// TestEstimate_within_the_samples_error): the sum of the bounds of the
// build side's distinct keys, and the larger side's held records and bytes,
// each 4 of their standard errors.
func TestHash_probe_pass_measure_is_within_the_estimates_error(t *testing.T) {
	for seed := range uint64(3) {
		e, _, _, _ := diagEnv(t, 16<<20)
		rng := rand.New(rand.NewPCG(seed, 31))
		keys := 20000 + rng.IntN(10000)
		var records []oracle.Record
		for k := range keys {
			key := fmt.Appendf(nil, "gen-%07d", k)
			// About a third of the keys on each side only, a third on both,
			// with up to 4 records a side.
			on := [2]bool{k%3 != 2, k%3 != 1}
			for s := range 2 {
				if !on[s] {
					continue
				}
				for range 1 + rng.IntN(4) {
					records = append(records, oracle.Record{Side: oracle.Side(s), Key: key, Value: make([]byte, rng.IntN(40+40*s))})
				}
			}
		}
		rng.Shuffle(len(records), func(i, j int) { records[i], records[j] = records[j], records[i] })
		msgs, _ := messages(records, 200)
		_, r := e.createHash(t, nil)
		if err := ingestStreams(r, 2, msgs); err != nil {
			t.Fatal(err)
		}
		sealed, err := r.Seal()
		if err != nil {
			t.Fatal(err)
		}
		need := sealed.GetReport().GetDiagnostics()["hash.need_bytes"]
		estimate := float64(sealed.GetReport().GetNeedBytes()["hash"])

		// The exact counts.
		var sides [2]measure.Side
		perKey := map[string]*[2][2]float64{} // records and value bytes, by side
		for _, rec := range records {
			sides[rec.Side].Add(rec.Key, rec.Value)
			if len(rec.Key) == 0 {
				continue
			}
			k := perKey[string(rec.Key)]
			if k == nil {
				k = &[2][2]float64{}
				perKey[string(rec.Key)] = k
			}
			k[rec.Side][0]++
			k[rec.Side][1] += float64(len(rec.Value))
		}
		build := measure.Smaller(&sides)
		larger := 1 - build
		exact := measure.TableOf(&sides, &measure.KeyShape{})
		var heldRecs, heldBytes []float64
		for _, k := range perKey {
			if k[build][0] > 0 {
				exact.BuildKeys++
				if k[larger][0] > 0 {
					heldRecs = append(heldRecs, k[larger][0])
					heldBytes = append(heldBytes, k[larger][1])
					exact.HeldRecords += k[larger][0]
					exact.HeldBytes += k[larger][1]
				}
			}
		}
		set := e.m.settingsOf()
		want := exact.Bytes() + float64(set.JoinParallelism)*float64(measure.HashReadBuffer+set.OutputBatchBytes)
		if need != want {
			t.Errorf("seed %d: the probe pass measured %.0f, want the exact %.0f", seed, need, want)
		}

		k := float64(measure.SampleKeys)
		p := exact.BuildKeys / float64(len(perKey))
		q := float64(len(heldRecs)) / float64(len(perKey))
		within := measure.TableKeyBytes*4/math.Sqrt(k*p)*exact.BuildKeys +
			measure.HeldHeaderBytes*4*math.Sqrt((2+cv2(heldRecs))/(k*q))*exact.HeldRecords +
			4*math.Sqrt((2+cv2(heldBytes))/(k*q))*exact.HeldBytes + 1
		if d := math.Abs(need - estimate); d > within {
			t.Errorf("seed %d: the probe pass measured %.0f, the estimate is %.0f: off by %.0f, more than its error, %.0f", seed, need, estimate, d, within)
		} else {
			t.Logf("seed %d: measured %.0f, estimated %.0f: off by %.0f, %.2f of the error", seed, need, estimate, d, d/within)
		}
	}
}

// cv2 returns the square of xs's coefficient of variation.
func cv2(xs []float64) float64 {
	var sum, sq float64
	for _, x := range xs {
		sum += x
		sq += x * x
	}
	n := float64(len(xs))
	mean := sum / n
	return (sq/n - mean*mean) / (mean * mean)
}

// TestHash_Delete_during_the_probe_pass deletes the run while its probe
// pass reads the build side's blocks: the deletion, which frees them, waits
// for the pass to end, and then leaves nothing reserved and nothing on
// disk.
func TestHash_Delete_during_the_probe_pass(t *testing.T) {
	e := newEnv(t, 4<<20)
	var id string
	var r *Run
	deleted := make(chan error, 1)
	var once sync.Once
	id, r = e.createHash(t, func(stage, reason string) bool {
		if stage != hash.StageSeal || reason != hash.ReasonNoMemory {
			return false
		}
		// Midway through the pass: the build side is read back, and the
		// table is still to fill from its blocks.
		once.Do(func() {
			go func() { deleted <- e.m.Delete(id) }()
			for !r.isDeleted() {
				runtime.Gosched()
			}
			// Time for the deletion to free the run, if nothing held it.
			time.Sleep(20 * time.Millisecond)
		})
		return false
	})
	msgs, _ := messages(fitting(11), 50)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Seal(); err != nil && reason(err) != vennv1.ErrorReason_ERROR_REASON_RUN_NOT_FOUND {
		t.Errorf("Seal of a deleted run: %v, want nil or RUN_NOT_FOUND", err)
	}
	if err := <-deleted; err != nil {
		t.Fatal(err)
	}
	if e.inUse() != 0 || e.disk.Used() != 0 {
		t.Errorf("after Delete: %d bytes reserved, %d on disk", e.inUse(), e.disk.Used())
	}
}

// inMemory returns records whose sides are small and large, few of whose
// larger side's keys are on the smaller, which a run of a 16 MiB budget
// holds in memory, and seals as hash.
func inMemory(seed uint64) []oracle.Record {
	return sidesOf(rand.New(rand.NewPCG(seed, 31)), [2]int{2000, 30000}, [2]int{0, 1000}, [2]int{2000, 20000}, [2]int{60, 200})
}

// sealHash creates a hash run of records, ingests them on two streams and
// seals it, checking that it is sealed as hash, without a fallback.
func (e *env) sealHash(t *testing.T, records []oracle.Record) (string, *Run, *vennv1.SealRunResponse) {
	t.Helper()
	id, r := e.createHash(t, nil)
	msgs, _ := messages(records, 50)
	if err := ingestStreams(r, 2, msgs); err != nil {
		t.Fatal(err)
	}
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(sealed.GetJoinAlgorithm(), hash.With(hash.DefaultMemoryPercent)) || sealed.GetFallback() != nil {
		t.Fatalf("SealRun's join_algorithm %v and fallback %v, want hash's and none", sealed.GetJoinAlgorithm(), sealed.GetFallback())
	}
	return id, r, sealed
}

// spillAll makes the pool spill everything r holds in memory.
func spillAll(t *testing.T, r *Run) {
	t.Helper()
	for r.SpillSize() > 0 {
		before := r.SpillSize()
		if err := r.Spill(nil); err != nil {
			t.Fatal(err)
		}
		if r.SpillSize() == before {
			t.Fatalf("a spill of the run released nothing of its %d bytes", before)
		}
	}
}

// classifyBatches classifies r, keeping filter's regions, and returns its
// batches' encodings, sorted, since batches of different tasks interleave,
// and its results.
func classifyBatches(t *testing.T, r *Run, filter join.Filter) ([]string, []*vennv1.ClassifyResult) {
	t.Helper()
	var batches []string
	var results []*vennv1.ClassifyResult
	err := r.Classify(context.Background(), filter, func(resp *vennv1.ClassifyResponse) error {
		if resp.GetReport() != nil {
			return nil
		}
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(resp)
		if err != nil {
			return err
		}
		batches = append(batches, string(b))
		results = append(results, proto.Clone(resp).(*vennv1.ClassifyResponse).GetResults()...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(batches)
	return batches, results
}

// TestHash_two_Classify_calls_send_the_same_batches classifies a run sealed
// as hash three times: with its blocks in memory, as at Seal; while the
// pool spills them, for the Classify's own reservation, which other memory
// leaves no room for; and once the pool has spilled the rest of them. Every
// Classify joins like the oracle, and sends the same batches
// (docs/proposal/v2/guarantees.md, point 8).
func TestHash_two_Classify_calls_send_the_same_batches(t *testing.T) {
	e := newEnv(t, 16<<20)
	records := inMemory(12)
	_, r, _ := e.sealHash(t, records)
	if hs(r).Spills() != 0 {
		t.Fatalf("the run spilled %d times; the test needs it in memory", hs(r).Spills())
	}
	want := oracle.Classify(records)
	first, got := classifyBatches(t, r, join.NewFilter(nil))
	if d := oracle.DiffOrdered(want, got); d != "" {
		t.Fatal(d)
	}
	if len(first) < 2 {
		t.Fatalf("%d batches; the test wants several", len(first))
	}

	// During: the Classify's reservation spills the run.
	filler := e.pool.Limit() - e.pool.Used() + e.pool.Idle() - 64<<10
	if err := e.pool.Reserve(filler); err != nil {
		t.Fatal(err)
	}
	spills := hs(r).Spills()
	during, got := classifyBatches(t, r, join.NewFilter(nil))
	e.pool.Release(filler)
	if hs(r).Spills() == spills {
		t.Error("the Classify's reservation didn't spill the run")
	}
	if d := oracle.DiffOrdered(want, got); d != "" {
		t.Fatal(d)
	}
	if !slices.Equal(during, first) {
		t.Errorf("a Classify that spilled the run sent %d batches, different from the %d of one that didn't", len(during), len(first))
	}

	// Between: the rest of the run is spilled.
	spillAll(t, r)
	if n := len(hs(r).Buffer().UnsortedFiles()); n < 2 {
		t.Fatalf("%d unsorted files; the test wants both sides spilled", n)
	}
	after, got := classifyBatches(t, r, join.NewFilter(nil))
	if d := oracle.DiffOrdered(want, got); d != "" {
		t.Fatal(d)
	}
	if !slices.Equal(after, first) {
		t.Errorf("a Classify of the run spilled sent %d batches, different from the %d of the run in memory", len(after), len(first))
	}
}

// TestHash_Classify_keeps_the_regions_asked_for classifies a run sealed as
// hash for each set of regions: it returns the oracle's results in them,
// each Match's values in order, and the report counts every region's
// totals whatever the filter.
func TestHash_Classify_keeps_the_regions_asked_for(t *testing.T) {
	e := newEnv(t, 16<<20)
	records := inMemory(13)
	_, r, _ := e.sealHash(t, records)
	all := oracle.Classify(records)
	regions := []vennv1.Region{vennv1.Region_REGION_LEFT_ONLY, vennv1.Region_REGION_RIGHT_ONLY, vennv1.Region_REGION_BOTH}
	for mask := 1; mask < 8; mask++ {
		var want []vennv1.Region
		for i, s := range regions {
			if mask&(1<<i) != 0 {
				want = append(want, s)
			}
		}
		var got []*vennv1.ClassifyResult
		var totals *vennv1.ResultTotals
		err := r.Classify(context.Background(), join.NewFilter(want), func(resp *vennv1.ClassifyResponse) error {
			if rep := resp.GetReport(); rep != nil {
				totals = rep.GetResults()
			}
			got = append(got, proto.Clone(resp).(*vennv1.ClassifyResponse).GetResults()...)
			return nil
		})
		if err != nil {
			t.Fatalf("regions %v: %v", want, err)
		}
		if d := oracle.DiffOrdered(oracle.Filter(all, want...), got); d != "" {
			t.Errorf("regions %v: %s", want, d)
		}
		if w := oracle.Totals(all); !proto.Equal(totals, w) {
			t.Errorf("regions %v: the report's totals %v, want %v", want, totals, w)
		}
	}
}

// TestHash_Classify_short_of_memory makes other memory leave a run sealed
// as hash, all of it spilled, no room for what its Classify reserves: the
// Classify fails with MEMORY_EXHAUSTED before it sends anything, gives back
// what it reserved, and leaves the run SEALED. Once the memory is free, the
// next Classify joins like the oracle.
func TestHash_Classify_short_of_memory(t *testing.T) {
	e := newEnv(t, 16<<20)
	records := inMemory(14)
	_, r, sealed := e.sealHash(t, records)
	spillAll(t, r)
	before := e.inUse()
	filler := e.pool.Limit() - e.pool.Used() + e.pool.Idle() - 64<<10
	if err := e.pool.Reserve(filler); err != nil {
		t.Fatal(err)
	}
	var sent int
	_, err := classifyCounting(r, &sent)
	if !errors.Is(err, mem.ErrExhausted) {
		t.Fatalf("Classify short of memory: %v, want MEMORY_EXHAUSTED", err)
	}
	if sent != 0 {
		t.Errorf("Classify sent %d batches before MEMORY_EXHAUSTED", sent)
	}
	if got := e.inUse() - filler; got != before {
		t.Errorf("%d bytes in use after the failed Classify, %d before", got, before)
	}
	if again, err := r.Seal(); err != nil || again != sealed {
		t.Errorf("Seal after MEMORY_EXHAUSTED: %v, %v; want the run still SEALED", again, err)
	}
	e.pool.Release(filler)
	got, err := classifyRun(r)
	if err != nil {
		t.Fatalf("Classify once the memory is free: %v", err)
	}
	if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
		t.Fatal(d)
	}
}

// TestHash_Delete_aborts_a_Classify deletes a run sealed as hash, half of
// it spilled, while its Classify sends its first batch: the Classify stops
// with ErrAborted, and once it has, nothing is left reserved or on disk.
func TestHash_Delete_aborts_a_Classify(t *testing.T) {
	e := newEnv(t, 16<<20)
	id, r, _ := e.sealHash(t, inMemory(15))
	if err := r.Spill(nil); err != nil {
		t.Fatal(err)
	}
	sent := 0
	err := r.Classify(context.Background(), join.NewFilter(nil), func(*vennv1.ClassifyResponse) error {
		if sent++; sent == 1 {
			if err := e.m.Delete(id); err != nil {
				t.Error(err)
			}
		}
		return nil
	})
	if !errors.Is(err, ErrAborted) {
		t.Fatalf("Classify: %v, want ErrAborted", err)
	}
	if sent != 1 {
		t.Errorf("sent %d batches, want the Classify to stop after the first", sent)
	}
	if e.inUse() != 0 || e.disk.Used() != 0 {
		t.Errorf("after Delete: %d bytes reserved, %d on disk", e.inUse(), e.disk.Used())
	}
}
