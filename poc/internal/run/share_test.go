package run

import (
	"math"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/metrics"
	"poc/internal/oracle"
)

// sealAndClassify seals r and classifies it once, and returns both
// reports, failing the test unless the results are the oracle's.
func sealAndClassify(t *testing.T, r *Run, records []oracle.Record) (*vennv1.SealReport, *vennv1.ClassifyReport) {
	t.Helper()
	sealed, err := r.Seal()
	if err != nil {
		t.Fatal(err)
	}
	got, report, err := classifyReport(t, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	if d := oracle.Diff(oracle.Classify(records), got); d != "" {
		t.Fatal(d)
	}
	return sealed.GetReport(), report
}

// ingested ingests n random records on one stream, and returns them.
func ingested(t *testing.T, r *Run, seed uint64, n, keys, valueSize int) []oracle.Record {
	t.Helper()
	msgs, records := messages(randomRecords(rand.New(rand.NewPCG(seed, seed)), n, keys, valueSize), 100)
	if err := ingestStreams(r, 1, msgs); err != nil {
		t.Fatal(err)
	}
	return records
}

// TestShare_each_runs_peaks_are_its_own runs a large run that spills and
// then a small one that doesn't, beside it, on one pool and one disk: each run's memory and
// disk peaks, in its reports, its "classify finished" record and its
// metrics, are its own, not the pool's or the disk's.
func TestShare_each_runs_peaks_are_its_own(t *testing.T) {
	e, tel, _, logs := diagEnv(t, 512<<10)
	_, big := e.create(t)
	_, small := e.create(t)
	bigRecs := ingested(t, big, 1, 20_000, 5000, 200)
	bigSeal, bigClassify := sealAndClassify(t, big, bigRecs)
	// After the large run's Classify, whose room for its workers would
	// spill a run in memory.
	smallRecs := ingested(t, small, 2, 200, 100, 50)
	smallSeal, smallClassify := sealAndClassify(t, small, smallRecs)

	if e.disk.Peak() == 0 {
		t.Fatal("the large run never spilled")
	}
	poolPeak, diskPeak := uint64(e.pool.Peak()), uint64(e.disk.Peak())
	for _, c := range []struct {
		name     string
		r        *Run
		seal     *vennv1.SealReport
		classify *vennv1.ClassifyReport
	}{{"large", big, bigSeal, bigClassify}, {"small", small, smallSeal, smallClassify}} {
		for phase, u := range map[string]*vennv1.Usage{"ingest": c.seal.GetIngest(), "seal": c.seal.GetSeal(), "classify": c.classify.GetUsage()} {
			if m := u.GetMemoryPeakBytes(); m == 0 || m > uint64(c.r.acct.Peak()) {
				t.Errorf("%s run, %s: memory peak %d, want 1 to the run's own peak %d", c.name, phase, m, c.r.acct.Peak())
			}
			if d := u.GetDiskPeakBytes(); d > uint64(c.r.dacct.Peak()) {
				t.Errorf("%s run, %s: disk peak %d, above the run's own peak %d", c.name, phase, d, c.r.dacct.Peak())
			}
		}
		if p := uint64(c.r.acct.Peak()); p > poolPeak {
			t.Errorf("%s run's memory peak %d, above the pool's %d", c.name, p, poolPeak)
		}
	}
	if d := bigSeal.GetIngest().GetDiskPeakBytes(); d == 0 || d > diskPeak {
		t.Errorf("large run's ingest disk peak %d, want 1 to the disk's %d", d, diskPeak)
	}
	// The small run's Ingest held a little memory and no files, while the
	// pool and the disk held the large run's. (Each Classify takes what
	// room the pool has for its workers, whatever the run's size.)
	if s, b := smallSeal.GetIngest().GetMemoryPeakBytes(), bigSeal.GetIngest().GetMemoryPeakBytes(); s >= b/2 || s >= poolPeak/2 {
		t.Errorf("small run's ingest memory peak %d, want well below the large run's %d and the pool's %d", s, b, poolPeak)
	}
	if d := smallSeal.GetIngest().GetDiskPeakBytes() + smallSeal.GetSeal().GetDiskPeakBytes(); d != 0 || small.dacct.Peak() >= big.dacct.Peak() {
		t.Errorf("small run's disk peak %d before its Classify, and %d in all; want none, and below the large run's %d", d, small.dacct.Peak(), big.dacct.Peak())
	}

	finished := logs.find("classify finished")
	if len(finished) != 2 {
		t.Fatalf("%d classify finished records, want 2", len(finished))
	}
	for i, r := range []*Run{big, small} {
		attrs := finished[i]
		if attrs["venn.run_id"].String() != r.id || attrs["venn.pool_peak_bytes"].Int64() != r.acct.Peak() || attrs["venn.disk_peak_bytes"].Int64() != r.dacct.Peak() {
			t.Errorf("classify finished record %v, want run %s's own peaks, %d and %d", attrs, r.id, r.acct.Peak(), r.dacct.Peak())
		}
		if _, ok := attrs["venn.go_peak_bytes"]; ok {
			t.Errorf("classify finished record %v carries venn.go_peak_bytes, which the Go runtime's metrics record", attrs)
		}
	}

	for name, want := range map[string]int64{
		"venn.run.memory.peak": big.acct.Peak() + small.acct.Peak(),
		"venn.run.disk.peak":   big.dacct.Peak() + small.dacct.Peak(),
	} {
		if n, total := observed(t, tel, name); n != 2 || total != float64(want) {
			t.Errorf("%s: %d points of %v in all, want 2 runs' own of %d", name, n, total, want)
		}
	}
}

// spills returns venn.memory.spills of trigger, made by a sort_merge run.
func spills(t *testing.T, tel *humustest.Telemetry, trigger string) int64 {
	t.Helper()
	return sum(t, tel, "venn.memory.spills", metrics.TriggerKey.String(trigger), metrics.TriggerAlgKey.String("sort_merge"), metrics.AlgorithmKey.String("sort_merge"))
}

// TestShare_spills_by_trigger makes each trigger of a spill happen: a run
// in memory spilled by another run's Ingest, a run spilled by its own, the
// spill of a Seal, and the spill a Classify of a run in memory makes. Each
// is counted against the run spilled, in its phase, and a spill another
// run made in the spills that run caused.
func TestShare_spills_by_trigger(t *testing.T) {
	t.Run("other, own and seal", func(t *testing.T) {
		e, tel, _, _ := diagEnv(t, 512<<10)
		_, a := e.create(t)
		_, b := e.create(t)
		// a holds most of the pool when b begins: b's first spill is a's.
		aRecs := ingested(t, a, 3, 2800, 1000, 200)
		if len(sm(a).Files()) != 0 {
			t.Fatalf("a spilled %d files on its own, want it in memory", len(sm(a).Files()))
		}
		bRecs := ingested(t, b, 4, 20_000, 5000, 200)
		bSeal, _ := sealAndClassify(t, b, bRecs)
		aSeal, _ := sealAndClassify(t, a, aRecs)

		other, own, seal := spills(t, tel, metrics.TriggerOther), spills(t, tel, metrics.TriggerOwn), spills(t, tel, metrics.TriggerSeal)
		if other < 1 || own < 1 {
			t.Fatalf("%d spills made by another run, and %d by the run's own Ingest; want some of each", other, own)
		}
		if caused := bSeal.GetIngest().GetSpillsCaused(); int64(caused) != other {
			t.Errorf("b's Ingest caused %d spills, want the %d spills of a another run made", caused, other)
		}
		if n := aSeal.GetIngest().GetSpills(); int64(n) < other || aSeal.GetIngest().GetSpillsCaused() != 0 {
			t.Errorf("a spilled %d times at Ingest and caused %d; want the %d spills b made, and none caused", n, aSeal.GetIngest().GetSpillsCaused(), other)
		}
		if n := int64(aSeal.GetIngest().GetSpills() + bSeal.GetIngest().GetSpills()); n != own+other {
			t.Errorf("%d spills at Ingest in the reports, want the %d own and %d other the metric counts", n, own, other)
		}
		// b ended its Ingest with records in memory, which its Seal wrote;
		// a's Ingest spilled all of a.
		if n := bSeal.GetSeal().GetSpills(); n != 1 || seal != 1 || aSeal.GetSeal().GetSpills() != 0 {
			t.Errorf("Seal spilled b %d times and a %d, and the metric counts %d; want b once", n, aSeal.GetSeal().GetSpills(), seal)
		}
		if n := spills(t, tel, metrics.TriggerClassify); n != 0 {
			t.Errorf("%d spills made by a Classify, of runs that were on disk", n)
		}
	})

	t.Run("other at classify", func(t *testing.T) {
		e, tel, _, _ := diagEnv(t, 512<<10)
		_, y := e.create(t)
		_, x := e.create(t)
		// y is on disk once sealed; x, in memory, is the largest the pool
		// can spill when y's Classify reserves room for its workers.
		yRecs := ingested(t, y, 11, 20_000, 5000, 200)
		ySeal, err := y.Seal()
		if err != nil {
			t.Fatal(err)
		}
		before := spills(t, tel, metrics.TriggerOther)
		xRecs := ingested(t, x, 12, 2200, 1000, 200)
		if len(sm(x).Files()) != 0 {
			t.Fatalf("x spilled %d files before y's Classify, want it in memory", len(sm(x).Files()))
		}
		got, report, err := classifyReport(t, y, nil)
		if err != nil {
			t.Fatal(err)
		}
		if d := oracle.Diff(oracle.Classify(yRecs), got); d != "" {
			t.Fatal(d)
		}
		caused := report.GetUsage().GetSpillsCaused()
		if caused != 1 || spills(t, tel, metrics.TriggerOther)-before != 1 || len(sm(x).Files()) != 1 {
			t.Errorf("y's Classify caused %d spills, the metric counts %d more of trigger other, and x has %d files; want x spilled once, by y",
				caused, spills(t, tel, metrics.TriggerOther)-before, len(sm(x).Files()))
		}
		xSeal, _ := sealAndClassify(t, x, xRecs)
		if n := xSeal.GetIngest().GetSpills(); n != 1 {
			t.Errorf("x spilled %d times while open, want once, by y's Classify", n)
		}
		if n := ySeal.GetReport().GetIngest().GetSpillsCaused() + ySeal.GetReport().GetSeal().GetSpillsCaused(); n != 0 {
			t.Errorf("y's Ingest and Seal caused %d spills, want none: x didn't exist yet", n)
		}
	})

	t.Run("classify", func(t *testing.T) {
		e, tel, _, _ := diagEnv(t, 512<<10)
		_, c := e.create(t)
		recs := ingested(t, c, 5, 2200, 1000, 200)
		// Sealed in memory: the Classify's room for its workers doesn't fit
		// beside it, so the Classify spills it, and reads the file.
		sealed, report := sealAndClassify(t, c, recs)
		if n := sealed.GetIngest().GetSpills() + sealed.GetSeal().GetSpills(); n != 0 {
			t.Fatalf("the run spilled %d times before its Classify, want it in memory", n)
		}
		if n := report.GetUsage().GetSpills(); n != 1 || spills(t, tel, metrics.TriggerClassify) != 1 {
			t.Errorf("the Classify spilled the run %d times, and the metric counts %d; want once", n, spills(t, tel, metrics.TriggerClassify))
		}
		if d := report.GetUsage().GetDiskPeakBytes(); d == 0 || d != uint64(c.dacct.Peak()) {
			t.Errorf("the Classify's disk peak %d, want the file it spilled the run to, %d", d, c.dacct.Peak())
		}
		if n := spills(t, tel, metrics.TriggerOwn) + spills(t, tel, metrics.TriggerOther) + spills(t, tel, metrics.TriggerSeal); n != 0 {
			t.Errorf("%d spills of other triggers, want none", n)
		}
	})
}

// TestShare_memory_granted classifies a run of many files alone, and then
// beside another run that holds half the budget: alone, the Classify is
// granted what it wants; beside the other run, less.
func TestShare_memory_granted(t *testing.T) {
	e, tel, _, _ := diagEnv(t, 512<<10)
	// Small Matches leave the workers' read buffers most of the budget.
	e.m.cfg.MaxMatchBytes = 16 << 10
	_, r := e.create(t)
	recs := ingested(t, r, 6, 20_000, 5000, 200)
	_, report := sealAndClassify(t, r, recs)
	if g := report.GetMemoryGranted(); g != 1 {
		t.Errorf("a Classify alone was granted %v, want 1", g)
	}
	if n, total := observed(t, tel, "venn.classify.memory.granted"); n != 1 || total != 1 {
		t.Errorf("venn.classify.memory.granted: %d points of %v in all, want one of 1", n, total)
	}

	_, other := e.create(t)
	held := e.pool.Limit() / 2
	if err := other.acct.Reserve(held); err != nil {
		t.Fatal(err)
	}
	got, short, err := classifyReport(t, r, nil)
	other.acct.Release(held)
	if err != nil {
		t.Fatal(err)
	}
	if d := oracle.Diff(oracle.Classify(recs), got); d != "" {
		t.Fatal(d)
	}
	g := short.GetMemoryGranted()
	if g <= 0 || g >= 1 {
		t.Errorf("a Classify beside a run holding half the budget was granted %v, want between 0 and 1", g)
	}
	if n, total := observed(t, tel, "venn.classify.memory.granted"); n != 2 || math.Abs(total-(1+g)) > 1e-9 {
		t.Errorf("venn.classify.memory.granted: %d points of %v in all, want 1 and %v", n, total, g)
	}
}

// TestShare_memory_usage_of_a_known_reservation_for_a_known_time holds
// known memory for known times, in a bubble whose clock moves only when
// every goroutine waits: venn.run.memory.usage is their product, summed.
func TestShare_memory_usage_of_a_known_reservation_for_a_known_time(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tel := humustest.NewTelemetry()
		e := newReportEnv(t, meterProvider(t, tel), &recorder{})
		_, r := e.create(t)
		recs := ingested(t, r, 7, 500, 200, 100)
		if _, err := r.Seal(); err != nil {
			t.Fatal(err)
		}
		held := r.acct.Used()
		// 1 MiB more of the run's for 10 s, then what it holds for 5 s.
		if err := r.acct.Reserve(1 << 20); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		r.acct.Release(1 << 20)
		time.Sleep(5 * time.Second)
		got, _, err := classifyReport(t, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		if d := oracle.Diff(oracle.Classify(recs), got); d != "" {
			t.Fatal(d)
		}
		want := float64(held+1<<20)*10 + float64(held)*5
		if n, total := observed(t, tel, "venn.run.memory.usage"); n != 1 || math.Abs(total-want) > 1e-9*want {
			t.Errorf("venn.run.memory.usage: %d points of %v By.s, want one of %v: %d bytes for 15 s and 1 MiB for 10", n, total, want, held)
		}
		if n, total := observed(t, tel, "venn.run.memory.peak"); n != 1 || total != float64(r.acct.Peak()) || r.acct.Peak() < held+1<<20 {
			t.Errorf("venn.run.memory.peak: %d points of %v, want the run's peak %d, with the 1 MiB", n, total, r.acct.Peak())
		}
	})
}

// TestShare_concurrency is 0 for every phase of a run alone, and 1 for
// each phase of two runs that exist the whole time.
func TestShare_concurrency(t *testing.T) {
	tel := humustest.NewTelemetry()
	e := newMetricsEnv(t, meterProvider(t, tel), &recorder{})
	phases := func(s *vennv1.SealReport, c *vennv1.ClassifyReport) [3]float64 {
		return [3]float64{s.GetIngest().GetConcurrency(), s.GetSeal().GetConcurrency(), c.GetUsage().GetConcurrency()}
	}

	id, alone := e.create(t)
	recs := ingested(t, alone, 8, 1000, 300, 100)
	if got := phases(sealAndClassify(t, alone, recs)); got != [3]float64{} {
		t.Errorf("a run alone: concurrency %v at ingest, seal and classify, want 0", got)
	}
	if err := e.m.Delete(id); err != nil {
		t.Fatal(err)
	}

	_, b := e.create(t)
	_, c := e.create(t)
	bRecs := ingested(t, b, 9, 1000, 300, 100)
	cRecs := ingested(t, c, 10, 1000, 300, 100)
	bSeal, bClassify := sealAndClassify(t, b, bRecs)
	cSeal, cClassify := sealAndClassify(t, c, cRecs)
	for name, got := range map[string][3]float64{"b": phases(bSeal, bClassify), "c": phases(cSeal, cClassify)} {
		for i, v := range got {
			if math.Abs(v-1) > 1e-6 {
				t.Errorf("run %s, phase %d: concurrency %v, want 1: the other run exists throughout", name, i, v)
			}
		}
	}
	for _, phase := range []string{metrics.PhaseIngest, metrics.PhaseSeal, metrics.PhaseClassify} {
		n, total := observed(t, tel, "venn.run.concurrency", attribute.String(string(metrics.PhaseKey), phase))
		if n != 3 || math.Abs(total-2) > 1e-5 {
			t.Errorf("venn.run.concurrency{%s}: %d points of %v in all, want 3 runs: 0, 1 and 1", phase, n, total)
		}
	}
}
