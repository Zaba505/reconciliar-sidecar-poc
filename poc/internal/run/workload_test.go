package run

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/z5labs/humus/humustest"
	"go.opentelemetry.io/otel/attribute"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/engine/sortmerge"
	"poc/internal/metrics"
	"poc/internal/record"
	"poc/internal/workload"
)

// createLabelled creates a run labelled label, and returns it.
func (e *env) createLabelled(t *testing.T, label string) (string, *Run) {
	t.Helper()
	id, _, err := e.m.Create(sortmerge.Defaults(), label)
	if err != nil {
		t.Fatalf("Create(%q): %v", label, err)
	}
	r, err := e.m.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return id, r
}

func TestCreate_refuses_a_malformed_workload(t *testing.T) {
	e := newMetricsEnv(t, meterProvider(t, humustest.NewTelemetry()), &recorder{})
	for _, label := range []string{strings.Repeat("a", 33), "card settlement", "payments/eu", "réglés"} {
		_, _, err := e.m.Create(sortmerge.Defaults(), label)
		wantReason(t, fmt.Sprintf("Create(%q)", label), err, vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
		if err != nil && !strings.HasPrefix(err.Error(), "workload ") {
			t.Errorf("Create(%q): detail %q, want it to name the workload field", label, err)
		}
	}
	if n := e.m.Counts(); n != (metrics.RunCounts{}) {
		t.Errorf("runs after the refused Creates: %+v, want none", n)
	}
	e.createLabelled(t, strings.Repeat("a", 32))
}

func TestCreate_records_the_listed_workloads(t *testing.T) {
	tel := humustest.NewTelemetry()
	logs := &recorder{}
	e := newMetricsEnv(t, meterProvider(t, tel), logs)
	// As VENN_WORKLOADS=payments,card_settlement sets it.
	e.m.workloads = workload.NewRecorder([]string{"payments", "card_settlement"}, slog.New(logs))

	runs := map[string]*Run{}
	for _, label := range []string{"payments", "refunds", "card_settlement", "refunds", "chargebacks", ""} {
		id, r := e.createLabelled(t, label)
		runs[id] = r
	}
	created := func(w string) int64 {
		return sum(t, tel, "venn.run.created", metrics.AlgorithmKey.String("sort_merge"), metrics.WorkloadKey.String(w))
	}
	for w, want := range map[string]int64{"payments": 1, "card_settlement": 1, workload.Other: 3, "": 1, "refunds": 0, "chargebacks": 0} {
		if n := created(w); n != want {
			t.Errorf("venn.run.created{venn.workload=%q} = %d, want %d", w, n, want)
		}
	}
	// Each label recorded as other is logged once.
	var logged []string
	for _, rec := range logs.find("workload label recorded as other") {
		logged = append(logged, rec[workload.LabelKey].String())
	}
	if want := []string{"refunds", "chargebacks"}; strings.Join(logged, ",") != strings.Join(want, ",") {
		t.Errorf("logged %q, want %q", logged, want)
	}

	// Every log record of a run carries the label as recorded.
	for id, r := range runs {
		ingest(t, r, records(record.Left, "a", "b"), records(record.Right, "b", "c"))
		if _, err := r.Seal(); err != nil {
			t.Fatal(err)
		}
		if _, err := classifyAll(r); err != nil {
			t.Fatal(err)
		}
		want := r.Attrs().Workload
		for _, msg := range []string{"run created", "run sealed", "classify finished"} {
			found := false
			for _, rec := range logs.find(msg) {
				if rec["venn.run_id"].String() != id {
					continue
				}
				found = true
				if v, ok := rec["venn.workload"]; !ok || v.String() != want {
					t.Errorf("%s of a run recorded as %q: venn.workload %v, want %q", msg, want, v, want)
				}
				// "run created" of a run recorded as other also carries
				// the client's label; no record of any other run does.
				label, ok := rec[workload.LabelKey]
				if wantLabel := msg == "run created" && want == workload.Other; ok != wantLabel {
					t.Errorf("%s of a run recorded as %q: %s %v, want it only on run created of a run recorded as other", msg, want, workload.LabelKey, label)
				} else if ok && label.String() != "refunds" && label.String() != "chargebacks" {
					t.Errorf("%s: %s = %q, want the client's label", msg, workload.LabelKey, label)
				}
			}
			if !found {
				t.Errorf("no %s record for run %s", msg, id)
			}
		}
	}
	// The run's metrics carry it to the run's end.
	if n := sum(t, tel, "venn.run.ended"); n != 0 {
		t.Fatalf("venn.run.ended = %d before any run was deleted", n)
	}
	for id := range runs {
		if err := e.m.Delete(id); err != nil {
			t.Fatal(err)
		}
	}
	if n := sum(t, tel, "venn.run.ended", metrics.WorkloadKey.String(workload.Other), outcome(metrics.Classified)); n != 3 {
		t.Errorf("venn.run.ended{venn.workload=other, classified} = %d, want 3", n)
	}
}

func TestCreate_records_the_first_8_workloads(t *testing.T) {
	tel := humustest.NewTelemetry()
	logs := &recorder{}
	e := newMetricsEnv(t, meterProvider(t, tel), logs)
	// MaxRuns is 8: delete each run, so the 9th fits.
	for i := range 10 {
		id, r := e.createLabelled(t, fmt.Sprintf("w%d", i))
		want := fmt.Sprintf("w%d", i)
		if i >= workload.FirstSeen {
			want = workload.Other
		}
		if got := r.Attrs().Workload; got != want {
			t.Errorf("label %d: recorded as %q, want %q", i+1, got, want)
		}
		if err := e.m.Delete(id); err != nil {
			t.Fatal(err)
		}
	}
	for _, kv := range []attribute.KeyValue{metrics.WorkloadKey.String("w0"), metrics.WorkloadKey.String("w7")} {
		if n := sum(t, tel, "venn.run.created", kv); n != 1 {
			t.Errorf("venn.run.created{%v} = %d, want 1", kv, n)
		}
	}
	if n := sum(t, tel, "venn.run.created", metrics.WorkloadKey.String(workload.Other)); n != 2 {
		t.Errorf("venn.run.created{venn.workload=other} = %d, want 2, the 9th and 10th labels", n)
	}
}
