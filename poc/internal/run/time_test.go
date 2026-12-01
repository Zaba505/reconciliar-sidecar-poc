package run

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/join"
	"poc/internal/metrics"
	"poc/internal/metrics/metricstest"
	"poc/internal/oracle"
	"poc/internal/record"
	"poc/internal/spill"
)

// secondsOf returns a as a Usage's seconds.
func secondsOf(a metrics.Times) map[string]float64 {
	m := map[string]float64{}
	for i, d := range a {
		m[metrics.ActivityNames[i]] = d.Seconds()
	}
	return m
}

// activities returns the attributes of venn.time of phase and activity, an
// index of metrics.Times.
func activities(phase string, activity int) []attribute.KeyValue {
	kvs := []attribute.KeyValue{metrics.PhaseKey.String(phase)}
	switch activity {
	case metrics.MemoryWaitOwn:
		return append(kvs, metrics.ActivityKey.String("memory_wait"), metrics.WaitCauseKey.String("own_spill"))
	case metrics.MemoryWaitOther:
		return append(kvs, metrics.ActivityKey.String("memory_wait"), metrics.WaitCauseKey.String("other_spill"))
	}
	return append(kvs, metrics.ActivityKey.String(metrics.ActivityNames[activity]))
}

// spent returns venn.time of phase and activity.
func spent(t *testing.T, tel *humustest.Telemetry, phase string, activity int) float64 {
	t.Helper()
	return floatSum(t, tel, "venn.time", activities(phase, activity)...)
}

// total returns the sum of a Usage's seconds.
func total(u *vennv1.Usage) float64 {
	var s float64
	for _, v := range u.GetSeconds() {
		s += v
	}
	return s
}

// checkMetricsMatchReports checks that venn.time of each phase and
// activity is the reports' seconds: those of a run's only Classify, and of
// its Seal, which are every phase's.
func checkMetricsMatchReports(t *testing.T, tel *humustest.Telemetry, seal *vennv1.SealReport, classify *vennv1.ClassifyReport) {
	t.Helper()
	for phase, u := range map[string]*vennv1.Usage{metrics.PhaseIngest: seal.GetIngest(), metrics.PhaseSeal: seal.GetSeal(), metrics.PhaseClassify: classify.GetUsage()} {
		if len(u.GetSeconds()) != metrics.Activities {
			t.Errorf("%s: seconds %v, want every activity's", phase, u.GetSeconds())
		}
		for a, name := range metrics.ActivityNames {
			if got, want := spent(t, tel, phase, a), u.GetSeconds()[name]; !near(got, want) {
				t.Errorf("venn.time{%s, %s} = %v s, want the report's %v", phase, name, got, want)
			}
		}
	}
}

// TestTime_a_slow_client_at_Classify runs a Classify on one worker in a
// bubble, whose clock moves only when every goroutine waits, so that the
// only time that passes is the client's: each batch takes it a second to
// take. That second is the Classify's client time, and the phase, on one
// goroutine at a time, adds up to its wall time exactly.
func TestTime_a_slow_client_at_Classify(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newReportEnv(t, noop.NewMeterProvider(), &recorder{})
		e.m.cfg.JoinParallelism = 1
		_, r := e.create(t)
		recs := ingested(t, r, 21, 2000, 500, 64)
		if _, err := r.Seal(); err != nil {
			t.Fatal(err)
		}
		got, report, err := classifyReport(t, r, func() error {
			time.Sleep(time.Second)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if d := oracle.Diff(oracle.Classify(recs), got); d != "" {
			t.Fatal(d)
		}
		batches := report.GetDiagnostics()["sort_merge.batches"]
		u := report.GetUsage()
		if batches < 2 || report.GetWorkers() != 1 {
			t.Fatalf("%v batches on %d workers, want several on one", batches, report.GetWorkers())
		}
		want := secondsOf(metrics.Times{metrics.Client: time.Duration(batches) * time.Second})
		for k, v := range want {
			if u.GetSeconds()[k] != v {
				t.Errorf("seconds %v, want %v: a second of client per batch, and nothing else", u.GetSeconds(), want)
				break
			}
		}
		if s := total(u); s != u.GetWallSeconds() {
			t.Errorf("seconds add up to %v, want the wall time, %v", s, u.GetWallSeconds())
		}
	})
}

// TestTime_a_phase_on_one_goroutine_adds_up runs a run that spills, merges
// and reads its files back, each phase on one goroutine at a time: one
// stream, its Seal, and a Classify of one worker. Each phase's activities
// add up to its wall time, within 10% of it or 20 ms, whichever is more:
// the gaps a goroutine spends handing work to another, which no activity
// counts, and the clock's reads either side of a span. The metrics are the
// reports' seconds.
func TestTime_a_phase_on_one_goroutine_adds_up(t *testing.T) {
	for _, codec := range []spill.Codec{spill.None, spill.S2} {
		t.Run(codec.String(), func(t *testing.T) {
			tel := humustest.NewTelemetry()
			e, _, _ := codecEnv(t, codec, 512<<10, tel)
			e.m.cfg.JoinParallelism = 1
			_, r := e.create(t)
			// Records s2 compresses, so that its blocks store their
			// encoding, which the merges and the Classify decode.
			gen := randomRecords
			if codec == spill.S2 {
				gen = compressible
			}
			msgs, recs := messages(gen(rand.New(rand.NewPCG(22, 22)), 100_000, 20_000, 200), 100)
			if err := ingestStreams(r, 1, msgs); err != nil {
				t.Fatal(err)
			}
			seal, classify := sealAndClassify(t, r, recs)
			if sm(r).Spills() < 2 || seal.GetDiagnostics()["sort_merge.seal_merges"] < 1 {
				t.Fatalf("%d spills and %v merges, want spills that Seal merges", sm(r).Spills(), seal.GetDiagnostics()["sort_merge.seal_merges"])
			}
			for phase, u := range map[string]*vennv1.Usage{metrics.PhaseIngest: seal.GetIngest(), metrics.PhaseSeal: seal.GetSeal(), metrics.PhaseClassify: classify.GetUsage()} {
				wall, sum := u.GetWallSeconds(), total(u)
				t.Logf("%s: wall %.4f s, activities %.4f s: %v", phase, wall, sum, u.GetSeconds())
				if tol := max(wall/10, 0.020); math.Abs(sum-wall) > tol {
					t.Errorf("%s: seconds %v add up to %v, want the wall time %v within %v", phase, u.GetSeconds(), sum, wall, tol)
				}
				if u.GetSeconds()["compute"] <= 0 {
					t.Errorf("%s: no compute in %v", phase, u.GetSeconds())
				}
			}
			// What each phase did on the run's files.
			for _, c := range []struct {
				phase string
				u     *vennv1.Usage
				name  string
			}{
				{metrics.PhaseIngest, seal.GetIngest(), "disk_write"},
				{metrics.PhaseSeal, seal.GetSeal(), "disk_read"},
				{metrics.PhaseSeal, seal.GetSeal(), "disk_write"},
				{metrics.PhaseClassify, classify.GetUsage(), "disk_read"},
			} {
				if c.u.GetSeconds()[c.name] <= 0 {
					t.Errorf("%s: no %s in %v", c.phase, c.name, c.u.GetSeconds())
				}
			}
			// A codec shows codec: encoding at the spills and Seal's merges,
			// and decoding at the merges and the Classify. Without one,
			// the trial encodes one block in 64 at the spills, and nothing
			// decodes.
			if codec == spill.S2 {
				for phase, u := range map[string]*vennv1.Usage{metrics.PhaseIngest: seal.GetIngest(), metrics.PhaseSeal: seal.GetSeal(), metrics.PhaseClassify: classify.GetUsage()} {
					if u.GetSeconds()["codec"] <= 0 {
						t.Errorf("%s with s2: no codec in %v", phase, u.GetSeconds())
					}
				}
			} else if c := classify.GetUsage().GetSeconds()["codec"]; c != 0 {
				t.Errorf("classify without a codec: %v s of codec, want none: nothing decodes", c)
			}
			checkMetricsMatchReports(t, tel, seal, classify)
		})
	}
}

// TestTime_runs_that_compete_for_the_pool runs two runs on one pool: a holds
// most of it when b ingests, so that b's reservations spill a. b waits for
// those spills, as memory_wait of cause other_spill, and its own spills are
// its own work, not waits. a's spills, made on b's goroutine, are a's time
// beside its spans.
func TestTime_runs_that_compete_for_the_pool(t *testing.T) {
	e, tel, _, _ := diagEnv(t, 512<<10)
	_, a := e.create(t)
	_, b := e.create(t)
	aRecs := ingested(t, a, 3, 2800, 1000, 200)
	if len(sm(a).Files()) != 0 {
		t.Fatalf("a spilled %d files on its own, want it in memory", len(sm(a).Files()))
	}
	aBefore := spent(t, tel, metrics.PhaseIngest, metrics.Compute)
	bRecs := ingested(t, b, 4, 20_000, 5000, 200)
	bSeal, _ := sealAndClassify(t, b, bRecs)
	if spills(t, tel, metrics.TriggerOther) < 1 {
		t.Fatal("b's Ingest spilled no other run")
	}
	ingest := bSeal.GetIngest()
	if w := ingest.GetSeconds()["memory_wait_other_spill"]; w <= 0 {
		t.Errorf("b's ingest waited %v s on other runs' spills, want some: %v", w, ingest.GetSeconds())
	}
	if w := spent(t, tel, metrics.PhaseIngest, metrics.MemoryWaitOther); w < ingest.GetSeconds()["memory_wait_other_spill"] {
		t.Errorf("venn.time{ingest, memory_wait, other_spill} = %v s, want b's %v at least", w, ingest.GetSeconds()["memory_wait_other_spill"])
	}
	// b, on one stream, adds up to its wall time: its own spills are its
	// compute and its writes, which its waits leave out.
	if wall, sum := ingest.GetWallSeconds(), total(ingest); math.Abs(sum-wall) > max(wall/10, 0.020) {
		t.Errorf("b's ingest: seconds %v add up to %v, want the wall time %v", ingest.GetSeconds(), sum, wall)
	}
	aSeal, _ := sealAndClassify(t, a, aRecs)
	if aSeal.GetIngest().GetSeconds()["disk_write"] <= 0 {
		t.Errorf("a's ingest: %v, want the writes of the spills b made", aSeal.GetIngest().GetSeconds())
	}
	// a's spills ran on b's goroutine, after a's stream ended: they add to
	// the ingest compute recorded since, besides b's.
	if spent(t, tel, metrics.PhaseIngest, metrics.Compute) <= aBefore+ingest.GetSeconds()["compute"] {
		t.Errorf("venn.time{ingest, compute} grew %v, want more than b's own %v: a's spills on b's goroutine",
			spent(t, tel, metrics.PhaseIngest, metrics.Compute)-aBefore, ingest.GetSeconds()["compute"])
	}
}

// TestTime_a_spill_that_waits_for_the_write_buffer holds the sidecar's
// write buffer while a Seal spills what the run still holds: the spill
// queues for it, and its Seal shows the wait as queue. The spill reaches
// the buffer only once the Seal has sorted and merged the run's blocks, so
// it queues for less than the buffer was held: at least half of it, on any
// machine that seals the run in less than that.
func TestTime_a_spill_that_waits_for_the_write_buffer(t *testing.T) {
	e, tel, _, _ := diagEnv(t, 512<<10)
	_, r := e.create(t)
	recs := ingested(t, r, 7, 20_000, 5000, 200)
	if len(sm(r).Files()) == 0 {
		t.Fatal("the run never spilled: Seal would write nothing")
	}
	const held = 300 * time.Millisecond
	e.m.spill.Lock()
	sealed := make(chan *vennv1.SealRunResponse, 1)
	go func() {
		resp, err := r.Seal()
		if err != nil {
			t.Error(err)
		}
		sealed <- resp
	}()
	time.Sleep(held)
	e.m.spill.Unlock()
	resp := <-sealed
	got, report, err := classifyReport(t, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	if d := oracle.Diff(oracle.Classify(recs), got); d != "" {
		t.Fatal(d)
	}
	u := resp.GetReport().GetSeal()
	if q := u.GetSeconds()["queue"]; q < held.Seconds()/2 || q > u.GetWallSeconds() {
		t.Errorf("Seal queued %v s, want most of the %v the write buffer was held, within the Seal's %v s", q, held, u.GetWallSeconds())
	}
	if q := spent(t, tel, metrics.PhaseSeal, metrics.Queue); !near(q, u.GetSeconds()["queue"]) {
		t.Errorf("venn.time{seal, queue} = %v s, want the report's %v", q, u.GetSeconds()["queue"])
	}
	if wall, sum := u.GetWallSeconds(), total(u); math.Abs(sum-wall) > max(wall/10, 0.020) {
		t.Errorf("Seal: seconds %v add up to %v, want the wall time %v", u.GetSeconds(), sum, wall)
	}
	checkMetricsMatchReports(t, tel, resp.GetReport(), report)
}

// TestTime_a_SealRun_that_failed_counts_in_seal fails a run's first SealRun
// for want of disk, and seals it once there is room. The failed SealRun's
// time is seal time, as its calls are: venn.time has it once it ends, and
// the report's seal seconds take it in, so they add up to the wall time of
// the SealRun that sealed the run and the failed one's.
func TestTime_a_SealRun_that_failed_counts_in_seal(t *testing.T) {
	e := newEnvWithDisk(t, 128<<10, 1<<20)
	tel := humustest.NewTelemetry()
	inst, err := metrics.New(meterProvider(t, tel))
	if err != nil {
		t.Fatal(err)
	}
	e.m.inst = inst
	_, r := e.create(t)
	msgs, records := messages(randomRecords(rand.New(rand.NewPCG(5, 4)), 3000, 500, 100), 50)
	if err := ingestStreams(r, 1, msgs); err != nil {
		t.Fatal(err)
	}
	if e.disk.Used() == 0 {
		t.Fatal("the run didn't spill")
	}
	filler := e.disk.Limit() - e.disk.Used()
	if err := e.disk.Reserve(filler); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Seal(); !errors.Is(err, spill.ErrDiskExhausted) {
		t.Fatalf("Seal with a full disk: %v, want ErrDiskExhausted", err)
	}
	var failed float64
	for a := range metrics.Activities {
		failed += spent(t, tel, metrics.PhaseSeal, a)
	}
	if failed <= 0 {
		t.Fatal("the failed SealRun's time isn't in venn.time{seal}")
	}
	e.disk.Release(filler)
	seal, classify := sealAndClassify(t, r, records)
	u := seal.GetSeal()
	if wall, sum := u.GetWallSeconds(), total(u); math.Abs(sum-(wall+failed)) > max(wall/10, 0.020) {
		t.Errorf("seal seconds %v add up to %v, want the SealRun that sealed the run's %v and the failed one's %v", u.GetSeconds(), sum, wall, failed)
	}
	checkMetricsMatchReports(t, tel, seal, classify)
}

// TestTime_run_compute_and_cost_once_at_the_runs_end classifies a run twice:
// venn.run.compute is each phase's compute, from the run's reports, and
// venn.run.cost each phase's wall and compute time over the run's data in
// GiB, each recorded once, at the end of the first Classify.
func TestTime_run_compute_and_cost_once_at_the_runs_end(t *testing.T) {
	e, tel, _, _ := diagEnv(t, 512<<10)
	_, r := e.create(t)
	recs := ingested(t, r, 8, 20_000, 5000, 200)
	seal, classify := sealAndClassify(t, r, recs)
	if _, _, err := classifyReport(t, r, nil); err != nil {
		t.Fatal(err)
	}
	d := seal.GetData()
	gib := float64(d.GetLeft().GetKeyBytes()+d.GetLeft().GetValueBytes()+d.GetRight().GetKeyBytes()+d.GetRight().GetValueBytes()) / (1 << 30)
	usages := map[string]*vennv1.Usage{metrics.PhaseIngest: seal.GetIngest(), metrics.PhaseSeal: seal.GetSeal(), metrics.PhaseClassify: classify.GetUsage()}
	for _, p := range histogram(t, tel, "venn.run.compute") {
		phase, _ := p.Attributes.Value(metrics.PhaseKey)
		u := usages[phase.AsString()]
		if p.Count != 1 || !near(p.Sum, u.GetSeconds()["compute"]) {
			t.Errorf("venn.run.compute{%s}: %d points of %v, want one of the report's %v", phase.AsString(), p.Count, p.Sum, u.GetSeconds()["compute"])
		}
	}
	cost := histogram(t, tel, "venn.run.cost")
	if len(cost) != 6 {
		t.Fatalf("venn.run.cost has %d series, want 3 phases by 2 kinds", len(cost))
	}
	for _, p := range cost {
		phase, _ := p.Attributes.Value(metrics.PhaseKey)
		kind, _ := p.Attributes.Value(metrics.CostKindKey)
		u := usages[phase.AsString()]
		want := u.GetWallSeconds() / gib
		if kind.AsString() == metrics.CostCompute {
			want = u.GetSeconds()["compute"] / gib
		}
		if p.Count != 1 || !near(p.Sum, want) {
			t.Errorf("venn.run.cost{%s, %s}: %d points of %v s/GiB, want one of %v", phase.AsString(), kind.AsString(), p.Count, p.Sum, want)
		}
	}
}

// TestTime_instrument_calls_dont_grow_with_records ingests a million records
// on four streams, in memory, and classifies them: venn.time is added to at
// the end of each stream, of the Seal, of each join task and of the
// Classify's own goroutine, a call per activity at most, and never per
// record or per message.
func TestTime_instrument_calls_dont_grow_with_records(t *testing.T) {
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
	rng := rand.New(rand.NewPCG(9, 9))
	for i := 0; i < n; i += per {
		for j := range batch {
			batch[j].Key = fmt.Appendf(batch[j].Key[:0], "%d", rng.IntN(n))
		}
		if err := ins[i/per%streams].Append(record.Side(i/per%2), batch, 1<<20); err != nil {
			t.Fatal(err)
		}
	}
	for _, in := range ins {
		if err := in.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	var tasks float64
	err := r.Classify(context.Background(), join.NewFilter(nil), func(resp *vennv1.ClassifyResponse) error {
		if rep := resp.GetReport(); rep != nil {
			tasks = rep.GetDiagnostics()["sort_merge.join_tasks"]
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ends := streams + 1 + int(tasks) + 1
	if got := calls.Of("venn.time"); got == 0 || got > metrics.Activities*ends {
		t.Errorf("venn.time was called %d times for %d records in %d messages, want %d at most: a call per activity of %d streams, a Seal, %v tasks and a Classify",
			got, n, n/per, metrics.Activities*ends, streams, tasks)
	}
}
