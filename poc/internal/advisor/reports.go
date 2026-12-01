package advisor

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// run is one run's figures, from its "run created", "run sealed" and
// first "classify finished" records. Loki keeps an OTLP record's
// attributes as structured metadata, flattened: the report's
// data.left.key_bytes is venn_report_data_left_key_bytes, and its
// need_bytes["hash"] venn_report_need_bytes_hash.
type run struct {
	id, workload, sidecar string
	// algorithm is the one CreateRun named; arm is that algorithm with its
	// settings, as "run created" logged them, or empty if the run was
	// created before the window, so that its settings are unknown.
	algorithm, arm string
	fallback       bool
	// data is both sides' key and value bytes, larger the larger side's,
	// and budget the sidecar's memory budget.
	data, larger, budget float64
	// wall is the run's wall seconds: its ingest, the SealRun that sealed
	// it, and its first Classify that ended OK.
	wall       float64
	classified bool
	// needHash is need_bytes["hash"]; ingestSort the seconds sort_merge
	// sorted blocks during ingest, and ingestCompute the ingest's compute.
	needHash, ingestSort, ingestCompute float64
}

// The records a run's figures come from.
const (
	msgCreated    = "run created"
	msgSealed     = "run sealed"
	msgClassified = "classify finished"
)

// sealedLabels are the labels of "run sealed" the rules read.
var sealedLabels = []string{
	"venn_workload",
	"venn_join_algorithm",
	"venn_join_fallback",
	"venn_report_data_left_key_bytes",
	"venn_report_data_left_value_bytes",
	"venn_report_data_right_key_bytes",
	"venn_report_data_right_value_bytes",
	"venn_report_sidecar_id",
	"venn_report_sidecar_memory_budget_bytes",
	"venn_report_ingest_wall_seconds",
	"venn_report_seal_wall_seconds",
	"venn_report_ingest_seconds_compute",
	"venn_report_need_bytes_hash",
	"venn_report_diagnostics_sort_merge_sort_seconds",
	"venn_report_diagnostics_sort_merge_seal_sort_seconds",
}

// readReports returns the runs sealed in the window, by run ID.
func readReports(ctx context.Context, src *Source, o Options) ([]*run, error) {
	start := o.End.Add(-o.Window)
	// Each query keeps only the labels the rules read.
	query := func(msg string, keep ...string) string {
		return fmt.Sprintf(`%s |= "%s" | venn_run_id != ""%s | keep venn_run_id, %s`,
			o.LokiSelector, escape(msg), o.matcher(" | "), strings.Join(keep, ", "))
	}
	sealed, err := src.records(ctx, query(msgSealed, sealedLabels...), start, o.End)
	if err != nil {
		return nil, err
	}
	created, err := src.records(ctx, query(msgCreated, "venn_join_settings"), start, o.End)
	if err != nil {
		return nil, err
	}
	classified, err := src.records(ctx, query(msgClassified, "venn_report_usage_wall_seconds"), start, o.End)
	if err != nil {
		return nil, err
	}

	runs := map[string]*run{}
	for _, e := range sealed {
		l := e.labels
		id := l["venn_run_id"]
		if e.line != msgSealed || runs[id] != nil {
			continue
		}
		left := num(l, "venn_report_data_left_key_bytes") + num(l, "venn_report_data_left_value_bytes")
		right := num(l, "venn_report_data_right_key_bytes") + num(l, "venn_report_data_right_value_bytes")
		r := &run{
			id:            id,
			workload:      l["venn_workload"],
			sidecar:       l["venn_report_sidecar_id"],
			algorithm:     l["venn_join_algorithm"],
			fallback:      l["venn_join_fallback"] == "true",
			data:          left + right,
			larger:        max(left, right),
			budget:        num(l, "venn_report_sidecar_memory_budget_bytes"),
			wall:          num(l, "venn_report_ingest_wall_seconds") + num(l, "venn_report_seal_wall_seconds"),
			needHash:      num(l, "venn_report_need_bytes_hash"),
			ingestSort:    num(l, "venn_report_diagnostics_sort_merge_sort_seconds") - num(l, "venn_report_diagnostics_sort_merge_seal_sort_seconds"),
			ingestCompute: num(l, "venn_report_ingest_seconds_compute"),
		}
		runs[id] = r
	}
	for _, e := range created {
		if r := runs[e.labels["venn_run_id"]]; r != nil && e.line == msgCreated {
			if s := e.labels["venn_join_settings"]; s != "" {
				r.arm = s
			}
		}
	}
	for _, e := range classified {
		if r := runs[e.labels["venn_run_id"]]; r != nil && e.line == msgClassified && !r.classified {
			r.classified = true
			r.wall += num(e.labels, "venn_report_usage_wall_seconds")
		}
	}
	out := make([]*run, 0, len(runs))
	for _, r := range runs {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b *run) int { return strings.Compare(a.id, b.id) })
	return out, nil
}

// num returns the number labels hold at key, 0 if none.
func num(labels map[string]string, key string) float64 {
	f, err := strconv.ParseFloat(labels[key], 64)
	if err != nil {
		return 0
	}
	return f
}

// budgetRatio returns a run's venn.run.budget_ratio: its data over the
// budget, in classes that include their lower bounds.
func budgetRatio(data, budget float64) string {
	switch r := data / budget; {
	case budget <= 0:
		return "unknown"
	case r < 1:
		return "under_1"
	case r < 10:
		return "1_to_10"
	case r < 100:
		return "10_to_100"
	}
	return "over_100"
}

var ratioOrder = []string{"under_1", "1_to_10", "10_to_100", "over_100", "unknown"}

// algorithmRules returns, for each workload, the arm to name at CreateRun
// within each budget ratio its runs had, and whether hash would fit it.
func algorithmRules(runs []*run, minRuns int) []Recommendation {
	byWorkload := map[string][]*run{}
	for _, r := range runs {
		byWorkload[r.workload] = append(byWorkload[r.workload], r)
	}
	workloads := make([]string, 0, len(byWorkload))
	for w := range byWorkload {
		workloads = append(workloads, w)
	}
	slices.Sort(workloads)
	var out []Recommendation
	for _, w := range workloads {
		byRatio := map[string][]*run{}
		for _, r := range byWorkload[w] {
			if r.classified && r.data > 0 {
				ratio := budgetRatio(r.data, r.budget)
				byRatio[ratio] = append(byRatio[ratio], r)
			}
		}
		for _, ratio := range ratioOrder {
			// A run created before the window has no "run created" in it,
			// so its settings, and its arm, are unknown: it is left out
			// rather than taken for the algorithm's defaults.
			var known []*run
			for _, r := range byRatio[ratio] {
				if r.arm != "" {
					known = append(known, r)
				}
			}
			if len(byRatio[ratio]) > 0 {
				rec := armRule(w, ratio, known, minRuns)
				if n := len(byRatio[ratio]) - len(known); n > 0 {
					rec.Evidence = append(rec.Evidence, ev("runs_without_settings", "runs left out, created before the window, so their settings are unknown", float64(n), "{run}"))
				}
				out = append(out, rec)
			}
		}
		out = append(out, hashFitRule(w, byWorkload[w], minRuns))
	}
	return out
}

// arm is one arm's runs in a comparison.
type armStats struct {
	name     string
	runs     int
	fellBack int
	// seconds and gib are the runs' totals, and per sidecar.
	seconds, gib float64
	sidecars     map[string][2]float64
	// cost is seconds over GiB; low and high its interval, if it has one.
	cost      float64
	low, high *float64
}

// armRule compares the arms of one workload's runs of one budget ratio by
// cost per GiB: total seconds over total GiB, with a 95% interval that
// treats each sidecar as a cluster.
func armRule(workload, ratio string, rs []*run, minRuns int) Recommendation {
	w := workload
	r := Recommendation{Rule: "join_algorithm", Workload: &w, BudgetRatio: ratio}
	arms := map[string]*armStats{}
	for _, run := range rs {
		a := arms[run.arm]
		if a == nil {
			a = &armStats{name: run.arm, sidecars: map[string][2]float64{}}
			arms[run.arm] = a
		}
		gib := run.data / (1 << 30)
		a.runs++
		if run.fallback {
			a.fellBack++
		}
		a.seconds += run.wall
		a.gib += gib
		c := a.sidecars[run.sidecar]
		a.sidecars[run.sidecar] = [2]float64{c[0] + run.wall, c[1] + gib}
	}
	names := make([]string, 0, len(arms))
	for n := range arms {
		names = append(names, n)
	}
	slices.Sort(names)
	var eligible []*armStats
	for _, n := range names {
		a := arms[n]
		a.cost = a.seconds / a.gib
		a.low, a.high = clusterInterval(a)
		r.Evidence = append(r.Evidence,
			Evidence{Name: "runs", Label: "runs", Arm: n, Value: float64(a.runs), Unit: "{run}"},
			Evidence{Name: "sidecars", Label: "sidecars", Arm: n, Value: float64(len(a.sidecars)), Unit: "{sidecar}"},
			Evidence{Name: "fallbacks", Label: "runs that fell back", Arm: n, Value: float64(a.fellBack), Unit: "{run}"},
			Evidence{Name: "cost_per_gib", Label: "wall seconds per GiB", Arm: n, Value: a.cost, Low: a.low, High: a.high, Unit: "s/GiBy"},
		)
		if a.runs >= minRuns {
			eligible = append(eligible, a)
		}
	}
	switch len(eligible) {
	case 0:
		r.Confidence = NotEnoughRuns
		r.Reason = fmt.Sprintf("not enough runs: no arm has the %d runs a comparison needs", minRuns)
		return r
	case 1:
		a := eligible[0]
		r.Confidence = Low
		r.Settings = []Setting{{Name: "join_algorithm", Value: a.name}}
		r.Reason = fmt.Sprintf("only %s has the %d runs a comparison needs: there is nothing to compare it with yet; run other arms on a share of runs", a.name, minRuns)
		return r
	}
	best := eligible[0]
	for _, a := range eligible[1:] {
		if a.cost < best.cost {
			best = a
		}
	}
	r.Settings = []Setting{{Name: "join_algorithm", Value: best.name}}
	separated, intervals, plenty := true, true, true
	for _, a := range eligible {
		if a.low == nil {
			intervals = false
			continue
		}
		if a.runs < 3*minRuns {
			plenty = false
		}
		if a != best && best.high != nil && *best.high >= *a.low {
			separated = false
		}
	}
	switch {
	case !intervals:
		r.Confidence = Low
		r.Reason = fmt.Sprintf("%s costs least per GiB, but an interval needs an arm's runs on at least 2 sidecars, since runs on one sidecar aren't independent", best.name)
	case !separated:
		r.Confidence = Low
		r.Reason = fmt.Sprintf("%s costs least per GiB, but its interval overlaps another arm's: keep comparing", best.name)
	case !plenty:
		r.Confidence = Medium
		r.Reason = fmt.Sprintf("%s costs least per GiB, and its interval is clear of every other arm's", best.name)
	default:
		r.Confidence = High
		r.Reason = fmt.Sprintf("%s costs least per GiB, and its interval is clear of every other arm's", best.name)
	}
	return r
}

// clusterInterval returns the 95% interval of a's cost per GiB, a ratio
// of totals, treating each sidecar as a cluster: the ratio's variance from
// each sidecar's residual, seconds less the ratio times its GiB, with
// Student's t on one fewer degree of freedom than sidecars. With fewer
// than 2 sidecars there is none.
func clusterInterval(a *armStats) (low, high *float64) {
	k := len(a.sidecars)
	if k < 2 || a.gib == 0 {
		return nil, nil
	}
	ids := make([]string, 0, k)
	for id := range a.sidecars {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var ss float64
	for _, id := range ids {
		c := a.sidecars[id]
		e := c[0] - a.cost*c[1]
		ss += e * e
	}
	se := math.Sqrt(float64(k)/float64(k-1)*ss) / a.gib
	t := tQuantile(k - 1)
	lo, hi := a.cost-t*se, a.cost+t*se
	return &lo, &hi
}

// tTable is Student's t at 0.975 for 1 to 30 degrees of freedom.
var tTable = []float64{
	12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228,
	2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086,
	2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042,
}

// tQuantile returns Student's t at 0.975 for df degrees of freedom: the
// normal's 1.96 past 30.
func tQuantile(df int) float64 {
	if df >= 1 && df <= len(tTable) {
		return tTable[df-1]
	}
	return 1.96
}

// hashFitRule tells, from a workload's sort_merge runs, how often hash
// would fit in half the budget, and what it would save of the ingest's
// compute: the time sort_merge spent sorting blocks during ingest
// (docs/proposal/v2/experiments.md, Example).
func hashFitRule(workload string, rs []*run, minRuns int) Recommendation {
	w := workload
	r := Recommendation{Rule: "hash_fit", Workload: &w}
	var n, fit, hashRuns int
	var sort, compute, larger float64
	for _, run := range rs {
		if run.algorithm == "hash" {
			hashRuns++
		}
		if run.algorithm != "sort_merge" || run.budget == 0 || run.needHash == 0 {
			continue
		}
		n++
		if run.needHash <= run.budget/2 {
			fit++
		}
		sort += run.ingestSort
		compute += run.ingestCompute
		larger += run.larger
	}
	r.Confidence = byCount(float64(n), minRuns)
	r.Evidence = append(r.Evidence,
		ev("sort_merge_runs", "runs that named sort_merge", float64(n), "{run}"),
		ev("hash_runs", "runs that named hash already", float64(hashRuns), "{run}"),
	)
	if r.Confidence == NotEnoughRuns {
		r.Reason = fmt.Sprintf("not enough runs: %d named sort_merge, and the rule needs %d", n, minRuns)
		return r
	}
	fitShare := float64(fit) / float64(n)
	var sortShare float64
	if compute > 0 {
		sortShare = sort / compute
	}
	r.Evidence = append(r.Evidence,
		ev("fit_share", "the share whose need_bytes[\"hash\"] is within half the budget", fitShare, "1"),
		ev("ingest_sort_seconds", "seconds sorting blocks during ingest, which hash wouldn't spend", sort, "s"),
		ev("ingest_sort_share", "their share of the ingest's compute", sortShare, "1"),
		ev("larger_side_bytes_mean", "the larger side, which hash reads a second time, on average", larger/float64(n), "By"),
	)
	value := "no"
	switch {
	case fitShare < 0.5:
		r.Reason = fmt.Sprintf("hash would fit only %s of the runs, and the rest would fall back", percent(fitShare))
	case sortShare < 0.1:
		r.Reason = fmt.Sprintf("hash would fit %s of the runs, but sorting is only %s of the ingest's compute, so it would save little", percent(fitShare), percent(sortShare))
	default:
		value = "yes"
		r.Reason = fmt.Sprintf("hash would fit %s of the runs and save the %s of the ingest's compute spent sorting: run it on a share of runs to compare", percent(fitShare), percent(sortShare))
	}
	r.Settings = []Setting{{Name: "try hash", Value: value}}
	return r
}
