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
