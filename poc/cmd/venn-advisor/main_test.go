package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"poc/internal/advisor"
)

var update = flag.Bool("update", false, "rewrite the golden files from the recorded responses")

// Each directory in testdata is a case: Mimir's and Loki's responses,
// recorded by running the advisor with -record against the local stack
// (compose.yaml) after driving runs through it, the arguments it ran with,
// one per line, and the advice it gives in text and in JSON. README.md
// there says how each was made.
func cases(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir("testdata")
	if err != nil {
		t.Fatal(err)
	}
	var dirs []string
	for _, e := range entries {
		if e.IsDir() {
			dirs = append(dirs, filepath.Join("testdata", e.Name()))
		}
	}
	if len(dirs) == 0 {
		t.Fatal("no cases in testdata")
	}
	return dirs
}

// advise runs the command on dir's recorded responses, in format, and
// returns its output and the requests each server served.
func advise(t *testing.T, dir, format string) (out []byte, served map[string]map[string]bool) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "args"))
	if err != nil {
		t.Fatal(err)
	}
	args := strings.Fields(string(b))
	served = map[string]map[string]bool{}
	urls := map[string]string{}
	for _, name := range []string{"mimir", "loki"} {
		h, hits, err := advisor.Replay(filepath.Join(dir, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		urls[name] = srv.URL
		defer func() { served[name] = hits() }()
	}
	args = append(args, "-mimir", urls["mimir"], "-loki", urls["loki"], "-format", format)
	var buf bytes.Buffer
	// The clock is never read: every case's arguments set -end.
	never := func() time.Time { t.Fatal("the advisor read the clock"); return time.Time{} }
	if err := run(t.Context(), args, &buf, never); err != nil {
		t.Fatalf("%s %v: %v", dir, args, err)
	}
	return buf.Bytes(), served
}

func TestGolden(t *testing.T) {
	for _, dir := range cases(t) {
		t.Run(filepath.Base(dir), func(t *testing.T) {
			for format, file := range map[string]string{"text": "advice.txt", "json": "advice.json"} {
				got, served := advise(t, dir, format)
				golden := filepath.Join(dir, file)
				if *update {
					if err := os.WriteFile(golden, got, 0o644); err != nil {
						t.Fatal(err)
					}
				}
				want, err := os.ReadFile(golden)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, want) {
					t.Errorf("%s output differs from %s; rerun with -update if the change is meant:\n%s", format, golden, got)
				}
				// A recorded response the advisor no longer asks for is
				// stale: the case would no longer test what it recorded.
				for _, name := range []string{"mimir", "loki"} {
					b, err := os.ReadFile(filepath.Join(dir, name+".json"))
					if err != nil {
						t.Fatal(err)
					}
					var recorded map[string]json.RawMessage
					if err := json.Unmarshal(b, &recorded); err != nil {
						t.Fatal(err)
					}
					for key := range recorded {
						if !served[name][key] {
							t.Errorf("%s.json holds a response the advisor never asked for: %s", name, key)
						}
					}
				}
			}
		})
	}
}

// TestDeterministic runs each case twice in each format: the same responses
// must give the same output, byte for byte.
func TestDeterministic(t *testing.T) {
	for _, dir := range cases(t) {
		for _, format := range []string{"text", "json"} {
			a, _ := advise(t, dir, format)
			for range 3 {
				if b, _ := advise(t, dir, format); !bytes.Equal(a, b) {
					t.Fatalf("%s, %s: two runs on the same responses differ:\n%s\n---\n%s", dir, format, a, b)
				}
			}
		}
	}
}

// TestCoverage checks that the cases, between them, take every rule both
// ways, and say "not enough runs", so that re-recording a case can't
// silently drop what the goldens test.
func TestCoverage(t *testing.T) {
	seen := map[string]bool{}
	for _, dir := range cases(t) {
		b, err := os.ReadFile(filepath.Join(dir, "advice.json"))
		if err != nil {
			t.Fatal(err)
		}
		var a advisor.Advice
		if err := json.Unmarshal(b, &a); err != nil {
			t.Fatal(err)
		}
		for _, r := range a.Recommendations {
			if r.Confidence == advisor.NotEnoughRuns {
				seen[r.Rule+": not enough runs"] = true
				continue
			}
			seen[r.Rule+": "+outcome(r)] = true
			seen["confidence "+string(r.Confidence)] = true
		}
	}
	for _, want := range []string{
		"memory: keep", "memory: raise", "memory: not enough runs",
		"spill_codec: none", "spill_codec: s2", "spill_codec: not enough runs",
		"join_parallelism: keep", "join_parallelism: raise", "join_parallelism: not enough runs",
		"join_algorithm: compared", "join_algorithm: one arm", "join_algorithm: not enough runs",
		"hash_fit: yes", "hash_fit: no", "hash_fit: not enough runs",
		"confidence low", "confidence medium",
	} {
		if !seen[want] {
			t.Errorf("no case covers %q", want)
		}
	}
	if t.Failed() {
		var got []string
		for k := range seen {
			got = append(got, k)
		}
		slices.Sort(got)
		t.Logf("the cases cover %q", got)
	}
}

// outcome names which way a rule went.
func outcome(r advisor.Recommendation) string {
	setting := func(name string) advisor.Setting {
		for _, s := range r.Settings {
			if s.Name == name {
				return s
			}
		}
		return advisor.Setting{}
	}
	switch r.Rule {
	case "memory":
		if s := setting("VENN_MEMORY_LIMIT_BYTES"); s.Value != s.Current {
			return "raise"
		}
		return "keep"
	case "spill_codec":
		return setting("VENN_SPILL_CODEC").Value
	case "join_parallelism":
		if s := setting("VENN_JOIN_PARALLELISM"); s.Value != s.Current {
			return "raise"
		}
		return "keep"
	case "join_algorithm":
		if r.Confidence == advisor.Low && strings.Contains(r.Reason, "nothing to compare") {
			return "one arm"
		}
		return "compared"
	case "hash_fit":
		return setting("try hash").Value
	}
	return ""
}
