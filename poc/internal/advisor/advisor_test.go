package advisor

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestQuantile(t *testing.T) {
	inf := math.Inf(1)
	cases := []struct {
		q         float64
		bs        []bucket
		v, lo, hi float64
		ok        bool
	}{
		// 10 observations: 4 up to 1 KiB, 4 more up to 4 KiB, 2 above.
		{0.5, []bucket{{1024, 4}, {4096, 8}, {inf, 10}}, 1024 + 3072*0.25, 1024, 4096, true},
		{0.2, []bucket{{1024, 4}, {4096, 8}, {inf, 10}}, 512, 0, 1024, true},
		// In the unbounded bucket: its lower bound, as histogram_quantile.
		{0.95, []bucket{{1024, 4}, {4096, 8}, {inf, 10}}, 4096, 4096, inf, true},
		// An empty bucket before the quantile's is skipped.
		{0.5, []bucket{{1024, 0}, {4096, 0}, {16384, 2}, {inf, 2}}, 4096 + 12288*0.5, 4096, 16384, true},
		{0.95, []bucket{{1024, 0}, {inf, 0}}, 0, 0, 0, false},
		{0.95, nil, 0, 0, 0, false},
	}
	for _, c := range cases {
		v, lo, hi, ok := quantile(c.q, c.bs)
		if v != c.v || lo != c.lo || hi != c.hi || ok != c.ok {
			t.Errorf("quantile(%v, %v) = %v in [%v, %v] (%v), want %v in [%v, %v] (%v)", c.q, c.bs, v, lo, hi, ok, c.v, c.lo, c.hi, c.ok)
		}
	}
}

func TestBudgetRatio(t *testing.T) {
	for _, c := range []struct {
		data, budget float64
		want         string
	}{
		{0, 100, "under_1"}, {99, 100, "under_1"}, {100, 100, "1_to_10"}, {999, 100, "1_to_10"},
		{1000, 100, "10_to_100"}, {10000, 100, "over_100"}, {5, 0, "unknown"},
	} {
		if got := budgetRatio(c.data, c.budget); got != c.want {
			t.Errorf("budgetRatio(%v, %v) = %q, want %q", c.data, c.budget, got, c.want)
		}
	}
}

func TestClusterInterval(t *testing.T) {
	// Two sidecars: 10 s over 1 GiB and 30 s over 1 GiB. The cost is 20
	// s/GiB; the residuals are -10 and 10, so the variance is
	// 2/1 × 200 / 2² = 100, the standard error 10, and t at one degree of
	// freedom 12.706.
	a := &armStats{seconds: 40, gib: 2, cost: 20, sidecars: map[string][2]float64{"a": {10, 1}, "b": {30, 1}}}
	lo, hi := clusterInterval(a)
	if lo == nil || hi == nil || math.Abs(*lo-(20-127.06)) > 1e-9 || math.Abs(*hi-(20+127.06)) > 1e-9 {
		t.Errorf("interval = %v, %v; want 20 ± 127.06", deref(lo), deref(hi))
	}
	// One sidecar has no interval: its runs aren't independent.
	a.sidecars = map[string][2]float64{"a": {40, 2}}
	if lo, hi := clusterInterval(a); lo != nil || hi != nil {
		t.Errorf("one sidecar: interval %v, %v; want none", deref(lo), deref(hi))
	}
}

func deref(f *float64) any {
	if f == nil {
		return nil
	}
	return *f
}

func TestArmRule_counts_fallbacks_against_their_arm(t *testing.T) {
	var runs []*run
	for i := range 4 {
		side := fmt.Sprintf("s%d", i%2)
		runs = append(runs,
			&run{id: "m" + strconv.Itoa(i), arm: "sort_merge", algorithm: "sort_merge", sidecar: side, data: 1 << 30, wall: 10, classified: true},
			// hash's runs that fell back cost more, and count against hash.
			&run{id: "h" + strconv.Itoa(i), arm: "hash", algorithm: "hash", sidecar: side, data: 1 << 30, wall: 20 + float64(i%2), fallback: true, classified: true},
		)
	}
	r := armRule("payments", "under_1", runs, 2)
	if len(r.Settings) != 1 || r.Settings[0].Value != "sort_merge" {
		t.Fatalf("settings %v, want sort_merge", r.Settings)
	}
	var fellBack float64
	for _, e := range r.Evidence {
		if e.Arm == "hash" && e.Name == "fallbacks" {
			fellBack = e.Value
		}
	}
	if fellBack != 4 {
		t.Errorf("hash's fallbacks = %v, want 4", fellBack)
	}
}

// lokiServer serves records at times, a page at a time, as Loki does.
func lokiServer(times []int64, requests *int) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*requests++
		start, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
		var values [][]string
		for i, ts := range times {
			if ts >= start && len(values) < lokiPage {
				values = append(values, []string{strconv.FormatInt(ts, 10), "run sealed", strconv.Itoa(i)})
			}
		}
		result := []map[string]any{}
		for _, v := range values {
			result = append(result, map[string]any{"stream": map[string]string{"venn_run_id": v[2]}, "values": [][]string{v[:2]}})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "streams", "result": result}})
	}))
}

// TestRecords_pages reads more records than a page holds, two sharing the
// time a page ends on, and checks every one is read.
func TestRecords_pages(t *testing.T) {
	defer func(n int) { lokiPage = n }(lokiPage)
	lokiPage = 3
	times := []int64{10, 20, 20, 30, 40}
	var requests int
	srv := lokiServer(times, &requests)
	defer srv.Close()
	src := &Source{Loki: srv.URL, LokiPath: DefaultLokiPath}
	got, err := src.records(t.Context(), `{service_name="x"}`, time.Unix(0, 0), time.Unix(0, 100))
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]int{}
	for _, e := range got {
		ids[e.labels["venn_run_id"]]++
	}
	// Records at the time a page ended on are read again, and the caller
	// drops the repeats: every record must be there at least once.
	for i := range times {
		if ids[strconv.Itoa(i)] == 0 {
			t.Errorf("record %d (time %d) never read; read %v in %d requests", i, times[i], ids, requests)
		}
	}

	// More records at one instant than a page holds can't be paged past
	// without dropping some: that is an error, not a silent loss.
	lokiPage = 2
	srv2 := lokiServer([]int64{10, 20, 20, 20}, &requests)
	defer srv2.Close()
	src.Loki = srv2.URL
	if _, err := src.records(t.Context(), `{service_name="x"}`, time.Unix(0, 0), time.Unix(0, 100)); err == nil {
		t.Error("3 records at one instant, pages of 2: no error")
	}
}

func TestSource_tenant(t *testing.T) {
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Header.Get("X-Scope-OrgID"))
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
	}))
	defer srv.Close()
	for _, tenant := range []string{"", "team-a"} {
		src := &Source{Mimir: srv.URL, MimirPath: DefaultMimirPath, Tenant: tenant}
		if _, err := src.query(t.Context(), "up", time.Unix(0, 0)); err != nil {
			t.Fatal(err)
		}
	}
	if strings.Join(got, ",") != ",team-a" {
		t.Errorf("X-Scope-OrgID sent %q, want none without a tenant and team-a with it", got)
	}
}

func TestSource_errors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.RawQuery, "bad") {
			_, _ = w.Write([]byte(`{"status":"error","errorType":"bad_data","error":"parse error"}`))
			return
		}
		http.Error(w, "no org id", http.StatusUnauthorized)
	}))
	defer srv.Close()
	src := &Source{Mimir: srv.URL, MimirPath: DefaultMimirPath}
	if _, err := src.query(t.Context(), "bad", time.Unix(0, 0)); err == nil || !strings.Contains(err.Error(), "parse error") {
		t.Errorf("an error response: %v, want it named", err)
	}
	if _, err := src.query(t.Context(), "up", time.Unix(0, 0)); err == nil || !strings.Contains(err.Error(), "no org id") {
		t.Errorf("a 401: %v, want it named", err)
	}
}

func TestGrowth(t *testing.T) {
	got := growth(`c{a="b"}`, "60s")
	want := `(last_over_time(c{a="b"}[60s]) - (last_over_time(c{a="b"}[60s] offset 60s) or last_over_time(c{a="b"}[60s]) * 0) >= 0) or increase(c{a="b"}[60s])`
	if got != want {
		t.Errorf("growth = %s\nwant %s", got, want)
	}
}

// setting returns the value r advises for name.
func setting(r Recommendation, name string) string {
	for _, s := range r.Settings {
		if s.Name == name {
			return s.Value
		}
	}
	return ""
}

func TestMemoryRule(t *testing.T) {
	inf := math.Inf(1)
	base := func() *metrics {
		return &metrics{budget: 40 * MiB, workers: 4, goMemLimit: 50 * MiB, runs: 100,
			sizes: []bucket{{256 * MiB, 0}, {1024 * MiB, 100}, {inf, 100}}}
	}
	// A need of about 33 MiB rounds the limit up to 64 MiB, whose 70% is
	// 44.8 MiB: the budget is rounded up, never below the need.
	m := base()
	m.budget = 20 * MiB
	r := memoryRule(m, 10)
	if got := setting(r, "VENN_MEMORY_LIMIT_BYTES"); got != "45MiB" {
		t.Errorf("raised budget %s, want 45MiB, 70%% of 64 MiB rounded up", got)
	}
	// GOMEMLIMIT is never lowered: the limit holds it at 90%, and it is
	// raised with the limit.
	m.goMemLimit = 100 * MiB
	r = memoryRule(m, 10)
	if got := setting(r, "GOMEMLIMIT"); got != "115MiB" {
		t.Errorf("GOMEMLIMIT %s, want 115MiB, 90%% of the 128 MiB limit, above the 100 MiB it was", got)
	}
	if got := setting(r, "container memory limit, at least"); got != "128MiB" {
		t.Errorf("limit %s, want 128MiB, the 64 MiB step holding 100 MiB at 90%%", got)
	}
	// Kept: every value is what it was.
	m = base()
	m.budget = 700 * MiB
	r = memoryRule(m, 10)
	for _, s := range r.Settings {
		if s.Value != s.Current {
			t.Errorf("kept, but %s advised %s, now %s", s.Name, s.Value, s.Current)
		}
	}
	// The percentile past the last bucket: a lower bound, low confidence,
	// and the advice still encodes as JSON.
	m = base()
	m.sizes = []bucket{{256 * MiB, 0}, {1024 * MiB, 10}, {inf, 100}}
	r = memoryRule(m, 10)
	if r.Confidence != Low || !strings.Contains(r.Reason, "at least") {
		t.Errorf("unbounded percentile: %s, %q; want low, a lower bound", r.Confidence, r.Reason)
	}
	if _, err := json.Marshal(r); err != nil {
		t.Errorf("unbounded percentile: %v", err)
	}
}

func TestCodecRule(t *testing.T) {
	disk := func(codec map[[3]string]float64) *metrics {
		return &metrics{runs: 100, codec: codec, time: map[[2]string]float64{
			{"ingest", "compute"}: 10, {"ingest", "disk_write"}: 30, {"ingest", "client"}: 100}}
	}
	for _, c := range []struct {
		name  string
		codec map[[3]string]float64
		want  string
	}{
		{"compresses well", map[[3]string]float64{{"s2", "true", "in"}: 100, {"s2", "true", "out"}: 60}, "s2"},
		{"barely compresses", map[[3]string]float64{{"s2", "true", "in"}: 100, {"s2", "true", "out"}: 95}, "none"},
		{"zstd already", map[[3]string]float64{{"zstd", "false", "in"}: 100, {"zstd", "false", "out"}: 50}, "zstd"},
	} {
		if got := setting(codecRule(disk(c.codec), 10), "VENN_SPILL_CODEC"); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
}

func TestParallelismRule(t *testing.T) {
	joins := func() *metrics {
		return &metrics{runs: 100, workers: 4, procs: 16,
			durations: map[string]float64{"ingest": 10, "classify": 30},
			time:      map[[2]string]float64{{"classify", "compute"}: 100, {"classify", "client"}: 10},
			limits:    map[string]float64{"none": 10}}
	}
	if got := setting(parallelismRule(joins(), 10), "VENN_JOIN_PARALLELISM"); got != "8" {
		t.Errorf("joins dominate, workers saturated, cores idle: %s, want 8", got)
	}
	for name, edit := range map[string]func(*metrics){
		"client-bound":     func(m *metrics) { m.time[[2]string{"classify", "client"}] = 200 },
		"no idle cores":    func(m *metrics) { m.procs = 4 },
		"limited":          func(m *metrics) { m.limits = map[string]float64{"read_buffer": 10} },
		"no worker data":   func(m *metrics) { m.limits = map[string]float64{} },
		"ingest dominates": func(m *metrics) { m.durations["ingest"] = 100 },
	} {
		m := joins()
		edit(m)
		if r := parallelismRule(m, 10); setting(r, "VENN_JOIN_PARALLELISM") != "4" {
			t.Errorf("%s: %s (%s), want 4 kept", name, setting(r, "VENN_JOIN_PARALLELISM"), r.Reason)
		}
	}
}

func TestArmRule_confidence(t *testing.T) {
	runs := func(arm string, wall float64, sidecars, n int) []*run {
		var rs []*run
		for i := range n {
			rs = append(rs, &run{id: fmt.Sprintf("%s%d", arm, i), arm: arm, algorithm: arm, sidecar: fmt.Sprintf("s%d", i%sidecars),
				data: 1 << 30, wall: wall + float64(i%2)*0.1, classified: true})
		}
		return rs
	}
	// Clearly cheaper on 3 sidecars: medium with 10 runs each, high with 30.
	for n, want := range map[int]Confidence{10: Medium, 30: High} {
		r := armRule("w", "under_1", append(runs("a", 10, 3, n), runs("b", 20, 3, n)...), 10)
		if setting(r, "join_algorithm") != "a" || r.Confidence != want {
			t.Errorf("%d runs an arm: %s, %s (%s); want a, %s", n, setting(r, "join_algorithm"), r.Confidence, r.Reason, want)
		}
	}
	// On one sidecar there are no intervals.
	r := armRule("w", "under_1", append(runs("a", 10, 1, 10), runs("b", 20, 1, 10)...), 10)
	if r.Confidence != Low || !strings.Contains(r.Reason, "2 sidecars") {
		t.Errorf("one sidecar: %s (%s), want low for want of intervals", r.Confidence, r.Reason)
	}
}

func TestAlgorithmRules_leave_out_runs_of_unknown_settings(t *testing.T) {
	var rs []*run
	for i := range 12 {
		rs = append(rs, &run{id: fmt.Sprint(i), arm: `{"sort_merge":{"max_join_files":4}}`, algorithm: "sort_merge", sidecar: "s", data: 1 << 20, budget: 1 << 30, wall: 1, classified: true})
	}
	// Created before the window: its settings are unknown.
	rs = append(rs, &run{id: "x", algorithm: "sort_merge", sidecar: "s", data: 1 << 20, budget: 1 << 30, wall: 1, classified: true})
	r := algorithmRules(rs, 10)[0]
	var out float64
	for _, e := range r.Evidence {
		if e.Arm == "sort_merge" {
			t.Errorf("a run of unknown settings counted as an arm of its own: %+v", e)
		}
		if e.Name == "runs_without_settings" {
			out = e.Value
		}
	}
	if out != 1 {
		t.Errorf("runs left out = %v, want 1", out)
	}
}
