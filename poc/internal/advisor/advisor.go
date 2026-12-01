// Package advisor recommends a sidecar's configuration from its telemetry:
// its metrics in Mimir, queried with PromQL, and its run reports in Loki,
// queried with LogQL. Each recommendation comes with the figures behind it
// and a confidence, and says "not enough runs" rather than guess.
//
// The rules, each from something documented or measured:
//
//   - Memory: the sizing rule, a budget of at least sqrt(0.3 MiB × workers
//     × data), applied to the 95th percentile of run size. The container's
//     limit, the budget and GOMEMLIMIT are raised together.
//   - Codec: s2 only when reading and writing run files take most of the
//     runs' time.
//   - Parallelism: raised only when joining takes most of the runs' time,
//     the joins ran every worker they were allowed, and cores are idle.
//   - Algorithm and settings: the arm, an algorithm with its settings, of
//     lowest cost per GiB, compared within one workload and one
//     venn.run.budget_ratio, from the run reports, with intervals that count
//     sidecars. A run that fell back counts against the arm that named it.
//   - Whether hash would fit: from sort_merge runs' need_bytes["hash"]
//     against half the budget, and what it would save from their sort time.
//
// The same responses always give the same advice: every figure is sorted,
// and the window ends where Options.End says, not when the advisor runs.
package advisor

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Options are what the advice is about.
type Options struct {
	// End is the end of the window, and Window its length.
	End    time.Time
	Window time.Duration
	// Workload, if set, restricts the advice to runs with that label.
	Workload string
	// MinRuns is the fewest runs a rule decides on, and the fewest an arm
	// needs to be compared.
	MinRuns int
	// Job is the job label of the sidecar's series in Mimir: its
	// service.name.
	Job string
	// LokiSelector is the stream selector of the sidecar's records in
	// Loki.
	LokiSelector string
}

// DefaultOptions returns the defaults, ending at end.
func DefaultOptions(end time.Time) Options {
	return Options{
		End:          end,
		Window:       24 * time.Hour,
		MinRuns:      10,
		Job:          "venn-sidecar",
		LokiSelector: `{service_name="venn-sidecar"}`,
	}
}

// Advice is the advisor's output.
type Advice struct {
	Start    time.Time `json:"start"`
	End      time.Time `json:"end"`
	Workload *string   `json:"workload,omitempty"`
	// Runs is the runs Mimir counted at their end in the window.
	Runs float64 `json:"runs"`
	// Reports is the runs whose reports Loki holds, and Sidecars the
	// sidecars that served them.
	Reports  int      `json:"reports"`
	Sidecars []string `json:"sidecars"`
	// Recommendations are in a fixed order: memory, codec, parallelism,
	// then each workload's algorithm and whether hash would fit it.
	Recommendations []Recommendation `json:"recommendations"`
}

// Recommendation is one rule's advice.
type Recommendation struct {
	// Rule is memory, spill_codec, join_parallelism, join_algorithm or
	// hash_fit.
	Rule string `json:"rule"`
	// Workload and BudgetRatio are what an algorithm's advice is about.
	Workload    *string `json:"workload,omitempty"`
	BudgetRatio string  `json:"budget_ratio,omitempty"`
	// Settings are the values advised. There are none when there isn't
	// enough data.
	Settings   []Setting  `json:"settings,omitempty"`
	Confidence Confidence `json:"confidence"`
	// Reason says why, in a sentence.
	Reason   string     `json:"reason"`
	Evidence []Evidence `json:"evidence"`
}

// Setting is a value advised for one setting, and its value now, where it
// is known.
type Setting struct {
	Name    string `json:"name"`
	Value   string `json:"value"`
	Current string `json:"current,omitempty"`
}

// Evidence is one figure behind a recommendation.
type Evidence struct {
	// Name identifies the figure; Label describes it.
	Name  string `json:"name"`
	Label string `json:"label"`
	// Arm is the arm the figure is of, for a comparison of arms.
	Arm   string  `json:"arm,omitempty"`
	Value float64 `json:"value"`
	// Low and High bound a 95% confidence interval of Value, where there
	// is one.
	Low  *float64 `json:"low,omitempty"`
	High *float64 `json:"high,omitempty"`
	// Unit is UCUM: By, s, s/GiBy, 1 (a ratio), or a count in braces.
	Unit string `json:"unit"`
}

// Confidence is how far a recommendation can be trusted.
type Confidence string

const (
	High          Confidence = "high"
	Medium        Confidence = "medium"
	Low           Confidence = "low"
	NotEnoughRuns Confidence = "not enough runs"
)

// byCount is the confidence of a rule decided on n runs: not enough below
// min, then low, medium from 3 × min and high from 10 × min.
func byCount(n float64, min int) Confidence {
	switch m := float64(min); {
	case n < m:
		return NotEnoughRuns
	case n < 3*m:
		return Low
	case n < 10*m:
		return Medium
	}
	return High
}

// Advise reads the window's metrics and run reports from src, and applies
// every rule to them.
func Advise(ctx context.Context, src *Source, o Options) (*Advice, error) {
	if o.Window <= 0 {
		return nil, fmt.Errorf("window %v: want a positive window", o.Window)
	}
	if o.MinRuns < 1 {
		return nil, fmt.Errorf("min runs %d: want at least 1", o.MinRuns)
	}
	m, err := readMetrics(ctx, src, o)
	if err != nil {
		return nil, err
	}
	runs, err := readReports(ctx, src, o)
	if err != nil {
		return nil, err
	}
	a := &Advice{Start: o.End.Add(-o.Window).UTC(), End: o.End.UTC(), Runs: m.runs, Reports: len(runs)}
	if o.Workload != "" {
		a.Workload = &o.Workload
	}
	seen := map[string]bool{}
	for _, r := range runs {
		if r.sidecar != "" && !seen[r.sidecar] {
			seen[r.sidecar] = true
			a.Sidecars = append(a.Sidecars, r.sidecar)
		}
	}
	slices.Sort(a.Sidecars)
	if a.Sidecars == nil {
		a.Sidecars = []string{}
	}
	a.Recommendations = append(a.Recommendations,
		memoryRule(m, o.MinRuns),
		codecRule(m, o.MinRuns),
		parallelismRule(m, o.MinRuns),
	)
	a.Recommendations = append(a.Recommendations, algorithmRules(runs, o.MinRuns)...)
	return a, nil
}

// matcher returns the label matchers of o's workload, for PromQL and LogQL
// alike, with a separator before them if sep: empty without a workload.
func (o Options) matcher(sep string) string {
	if o.Workload == "" {
		return ""
	}
	return sep + `venn_workload="` + escape(o.Workload) + `"`
}

// escape escapes s for a double-quoted string of PromQL or LogQL.
func escape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s)
}

// duration returns d as a PromQL duration, in whole seconds.
func duration(d time.Duration) string {
	return fmt.Sprintf("%ds", int64(d/time.Second))
}
