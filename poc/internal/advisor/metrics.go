package advisor

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// The metrics' names in Mimir. Mimir's OTLP ingestion translates them, with
// otel_metric_suffixes_enabled: dots become underscores, and the unit, and
// _total on counters, are added, so venn.time becomes
// venn_time_seconds_total. A unit of 1 on a gauge becomes _ratio, and a
// unit in braces is left out.
const (
	metricConfig      = "venn_config_ratio"
	metricRunData     = "venn_run_data_bytes_bucket"
	metricTime        = "venn_time_seconds_total"
	metricDuration    = "venn_run_duration_seconds_sum"
	metricJoinWorkers = "venn_sort_merge_join_workers_count"
	metricCodecBytes  = "venn_codec_bytes_total"
	metricProcessors  = "go_processor_limit"
	metricGoMemLimit  = "go_memory_limit_bytes"
)

// MiB is a mebibyte.
const MiB = 1 << 20

// metrics are the figures the advisor reads from Mimir, summed over the
// window and, but for the settings, over every sidecar.
type metrics struct {
	// budget and workers are VENN_MEMORY_LIMIT_BYTES and
	// VENN_JOIN_PARALLELISM, the largest any sidecar had; 0 if none
	// reported them.
	budget, workers float64
	// procs is GOMAXPROCS, and goMemLimit GOMEMLIMIT, the largest any
	// sidecar had; 0 if none reported them.
	procs, goMemLimit float64
	// runs is the runs that ended in the window, and sizes the cumulative
	// buckets of their sizes.
	runs  float64
	sizes []bucket
	// time is seconds by phase and activity; durations wall seconds by
	// phase; limits Classify calls by what limited their workers.
	time      map[[2]string]float64
	durations map[string]float64
	limits    map[string]float64
	// codec is bytes by codec, trial and stage.
	codec map[[3]string]float64
}

// bucket is a cumulative histogram bucket: the observations up to le.
type bucket struct {
	le    float64
	count float64
}

// selector returns the series selector of name with matchers, which may
// be empty.
func selector(name string, matchers ...string) string {
	var ms []string
	for _, m := range matchers {
		if m != "" {
			ms = append(ms, m)
		}
	}
	if len(ms) == 0 {
		return name
	}
	return name + "{" + strings.Join(ms, ",") + "}"
}

// readMetrics queries Mimir for every figure the metric rules use.
func readMetrics(ctx context.Context, src *Source, o Options) (*metrics, error) {
	w := duration(o.Window)
	wl := o.matcher("")
	job := `job="` + escape(o.Job) + `"`
	m := &metrics{
		time:      map[[2]string]float64{},
		durations: map[string]float64{},
		limits:    map[string]float64{},
		codec:     map[[3]string]float64{},
	}
	queries := []struct {
		q   string
		use func([]sample) error
	}{
		{
			fmt.Sprintf(`max by (venn_setting) (max_over_time(%s[%s]))`, selector(metricConfig, job, `venn_setting=~"memory_budget|join_parallelism"`), w),
			func(ss []sample) error {
				for _, s := range ss {
					switch s.labels["venn_setting"] {
					case "memory_budget":
						m.budget = s.value
					case "join_parallelism":
						m.workers = s.value
					}
				}
				return nil
			},
		},
		{
			fmt.Sprintf(`max(max_over_time(%s[%s]))`, selector(metricProcessors, job), w),
			func(ss []sample) error { m.procs = first(ss); return nil },
		},
		{
			fmt.Sprintf(`max(max_over_time(%s[%s]))`, selector(metricGoMemLimit, job), w),
			func(ss []sample) error { m.goMemLimit = first(ss); return nil },
		},
		{
			fmt.Sprintf(`sum by (le) (%s)`, growth(selector(metricRunData, job, wl), w)),
			func(ss []sample) error {
				for _, s := range ss {
					le, err := strconv.ParseFloat(s.labels["le"], 64)
					if err != nil {
						return fmt.Errorf("bucket le %q: %w", s.labels["le"], err)
					}
					m.sizes = append(m.sizes, bucket{le: le, count: s.value})
				}
				slices.SortFunc(m.sizes, func(a, b bucket) int { return cmpFloat(a.le, b.le) })
				if n := len(m.sizes); n > 0 {
					m.runs = math.Round(m.sizes[n-1].count)
				}
				return nil
			},
		},
		{
			fmt.Sprintf(`sum by (venn_phase, venn_activity) (%s)`, growth(selector(metricTime, job, wl), w)),
			func(ss []sample) error {
				for _, s := range ss {
					m.time[[2]string{s.labels["venn_phase"], s.labels["venn_activity"]}] += s.value
				}
				return nil
			},
		},
		{
			fmt.Sprintf(`sum by (venn_phase) (%s)`, growth(selector(metricDuration, job, wl), w)),
			func(ss []sample) error {
				for _, s := range ss {
					m.durations[s.labels["venn_phase"]] += s.value
				}
				return nil
			},
		},
		{
			fmt.Sprintf(`sum by (venn_limit_reason) (%s)`, growth(selector(metricJoinWorkers, job, wl), w)),
			func(ss []sample) error {
				for _, s := range ss {
					m.limits[s.labels["venn_limit_reason"]] += s.value
				}
				return nil
			},
		},
		{
			fmt.Sprintf(`sum by (venn_spill_codec, venn_codec_trial, venn_codec_stage) (%s)`, growth(selector(metricCodecBytes, job, wl), w)),
			func(ss []sample) error {
				for _, s := range ss {
					m.codec[[3]string{s.labels["venn_spill_codec"], s.labels["venn_codec_trial"], s.labels["venn_codec_stage"]}] += s.value
				}
				return nil
			},
		},
	}
	for _, q := range queries {
		ss, err := src.query(ctx, q.q, o.End)
		if err != nil {
			return nil, err
		}
		if err := q.use(ss); err != nil {
			return nil, fmt.Errorf("mimir: %s: %w", q.q, err)
		}
	}
	return m, nil
}

// growth returns the PromQL of what each counter series selects grew by
// in the window w. increase() misses a series' first sample, so a series
// born in the window, such as a new pod's, which may have a single sample
// in it, would count nothing. So growth is the series' last value less its
// value before the window, 0 for a series born in it; and, for a series
// whose counter reset, as a restarted sidecar's does, increase().
func growth(series, w string) string {
	last := fmt.Sprintf("last_over_time(%s[%s])", series, w)
	return fmt.Sprintf("(%s - (last_over_time(%s[%s] offset %s) or %s * 0) >= 0) or increase(%s[%s])", last, series, w, w, last, series, w)
}

// sortedKeys returns m's keys in order, so that sums over them are the
// same from run to run: a float sum depends on its order.
func sortedKeys[K interface {
	~string | ~[2]string | ~[3]string
}, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b K) int { return strings.Compare(fmt.Sprint(a), fmt.Sprint(b)) })
	return keys
}

// first returns the first sample's value, or 0 if there is none.
func first(ss []sample) float64 {
	if len(ss) == 0 {
		return 0
	}
	return ss[0].value
}

func cmpFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// quantile returns the q-quantile of the cumulative buckets bs, as
// PromQL's histogram_quantile interpolates it, with the bounds of the
// bucket it falls in. A quantile in the last, unbounded bucket is that
// bucket's lower bound. ok is false if bs holds no observation.
func quantile(q float64, bs []bucket) (v, lo, hi float64, ok bool) {
	if len(bs) == 0 || bs[len(bs)-1].count <= 0 {
		return 0, 0, 0, false
	}
	rank := q * bs[len(bs)-1].count
	prevLE, prevCount := 0.0, 0.0
	for _, b := range bs {
		if b.count >= rank && b.count > prevCount {
			if math.IsInf(b.le, 1) {
				return prevLE, prevLE, b.le, true
			}
			return prevLE + (b.le-prevLE)*(rank-prevCount)/(b.count-prevCount), prevLE, b.le, true
		}
		prevLE, prevCount = b.le, b.count
	}
	return prevLE, prevLE, prevLE, true
}

// The sizing rule's constant: a join at full speed needs
// sqrt(sizingPerWorker × workers × data) of budget (PROPOSAL.md §8.4).
const sizingPerWorker = 0.3 * MiB

// The shares of the container's memory the sidecar's defaults take: the
// budget is 70% of the cgroup's limit, and GOMEMLIMIT should be about 90%
// (docs/operations.md).
const (
	budgetShare     = 0.7
	goMemLimitShare = 0.9
)

// limitStep is the step a raised container limit is rounded up to.
const limitStep = 64 * MiB

// memoryRule applies the sizing rule to the 95th percentile of run size.
func memoryRule(m *metrics, minRuns int) Recommendation {
	r := Recommendation{Rule: "memory", Confidence: byCount(m.runs, minRuns)}
	r.Evidence = append(r.Evidence, ev("runs", "runs that ended in the window", m.runs, "{run}"))
	p95, lo, hi, ok := quantile(0.95, m.sizes)
	if r.Confidence == NotEnoughRuns || !ok {
		r.Confidence = NotEnoughRuns
		r.Reason = fmt.Sprintf("not enough runs: %s ended in the window, and the sizing rule needs %d", plural(m.runs, "run"), minRuns)
		return r
	}
	if m.workers == 0 || m.budget == 0 {
		r.Confidence = NotEnoughRuns
		r.Reason = "no sidecar reported venn.config, which holds the budget and the join parallelism"
		return r
	}
	unbounded := math.IsInf(hi, 1)
	need := math.Sqrt(sizingPerWorker * m.workers * p95)
	r.Evidence = append(r.Evidence,
		ev("run_bytes_p95", "95th percentile of run size", p95, "By"),
		ev("run_bytes_p95_bucket_low", "its histogram bucket's lower bound", lo, "By"),
	)
	if !unbounded {
		r.Evidence = append(r.Evidence, ev("run_bytes_p95_bucket_high", "its histogram bucket's upper bound", hi, "By"))
	}
	r.Evidence = append(r.Evidence,
		ev("join_parallelism", "VENN_JOIN_PARALLELISM", m.workers, "{worker}"),
		ev("budget_needed", "the budget sqrt(0.3 MiB × workers × data) asks", need, "By"),
		ev("budget", "VENN_MEMORY_LIMIT_BYTES now", m.budget, "By"),
	)
	goMemSet := m.goMemLimit > 0 && m.goMemLimit < 1<<62
	current := "unset"
	if goMemSet {
		current = bytesSetting(m.goMemLimit)
	}
	if need <= m.budget {
		// Keep: nothing changes, and the container's limit, which Mimir
		// doesn't hold, isn't advised at all.
		goMem := current
		if !goMemSet {
			goMem = bytesSetting(math.Floor(m.budget/budgetShare*goMemLimitShare/MiB) * MiB)
		}
		r.Settings = []Setting{
			{Name: "VENN_MEMORY_LIMIT_BYTES", Value: bytesSetting(m.budget), Current: bytesSetting(m.budget)},
			{Name: "GOMEMLIMIT", Value: goMem, Current: current},
		}
		r.Reason = fmt.Sprintf("the budget, %s, already holds what the sizing rule asks at the 95th percentile of run size, %s: keep it, the container's limit and GOMEMLIMIT",
			mib(m.budget), mib(need))
	} else {
		// The container's limit isn't in Mimir: it is at least what the
		// budget needs over its 70% share, and at least what GOMEMLIMIT
		// already implies, so that nothing is lowered.
		limit := math.Ceil(need/budgetShare/limitStep) * limitStep
		if goMemSet {
			limit = max(limit, math.Ceil(m.goMemLimit/goMemLimitShare/limitStep)*limitStep)
		}
		budget := math.Ceil(max(need, limit*budgetShare)/MiB) * MiB
		goMem := math.Floor(limit*goMemLimitShare/MiB) * MiB
		if goMemSet {
			goMem = max(goMem, m.goMemLimit)
		}
		r.Settings = []Setting{
			{Name: "container memory limit, at least", Value: bytesSetting(limit)},
			{Name: "VENN_MEMORY_LIMIT_BYTES", Value: bytesSetting(budget), Current: bytesSetting(m.budget)},
			{Name: "GOMEMLIMIT", Value: bytesSetting(goMem), Current: current},
		}
		r.Reason = fmt.Sprintf("the sizing rule asks a budget of %s at the 95th percentile of run size, more than the %s it has: raise the container's limit, the budget and GOMEMLIMIT together",
			mib(need), mib(m.budget))
	}
	if unbounded {
		// The percentile is past the last bucket: it is only a lower bound.
		r.Confidence = Low
		r.Reason += fmt.Sprintf("; but the 95th percentile is past the histogram's last bucket, so it is at least %s, and the need may be more", mib(lo))
	}
	return r
}

// codecRule recommends s2 only when run files take most of the time.
func codecRule(m *metrics, minRuns int) Recommendation {
	r := Recommendation{Rule: "spill_codec", Confidence: byCount(m.runs, minRuns)}
	var busy, disk, codecTime float64
	for _, k := range sortedKeys(m.time) {
		s := m.time[k]
		switch k[1] {
		case "client":
			continue
		case "disk_read", "disk_write":
			disk += s
		case "codec":
			codecTime += s
		}
		busy += s
	}
	r.Evidence = append(r.Evidence, ev("runs", "runs that ended in the window", m.runs, "{run}"))
	if r.Confidence == NotEnoughRuns || busy == 0 {
		r.Confidence = NotEnoughRuns
		r.Reason = fmt.Sprintf("not enough runs: %s ended in the window, and the rule needs %d", plural(m.runs, "run"), minRuns)
		return r
	}
	current, ratio, trial := m.codecs()
	share := disk / busy
	r.Evidence = append(r.Evidence,
		ev("busy_seconds", "the runs' time, but for waiting on the client", busy, "s"),
		ev("disk_seconds", "of it, reading and writing run files", disk, "s"),
		ev("disk_share", "their share", share, "1"),
		ev("codec_seconds", "of it, encoding and decoding", codecTime, "s"),
	)
	if ratio > 0 {
		label := "s2's ratio of bytes out to bytes in"
		if trial {
			label += ", from the codec trial"
		}
		r.Evidence = append(r.Evidence, ev("s2_ratio", label, ratio, "1"))
	}
	value := "none"
	switch {
	case share > 0.5 && current != "none" && current != "s2":
		value = current
		r.Reason = fmt.Sprintf("reading and writing run files take %s of the runs' time, and the files are written with %s already: keep it, since there is no trial of s2 to compare it with", percent(share), current)
	case share <= 0.5:
		r.Reason = fmt.Sprintf("reading and writing run files take %s of the runs' time, not most of it: a codec's CPU would cost more than its IO saves", percent(share))
	case ratio > 0.9:
		r.Reason = fmt.Sprintf("reading and writing run files take %s of the runs' time, but s2 would save under a tenth of their bytes", percent(share))
	default:
		value = "s2"
		r.Reason = fmt.Sprintf("reading and writing run files take %s of the runs' time: s2 writes fewer bytes, for a little CPU", percent(share))
	}
	r.Settings = []Setting{{Name: "VENN_SPILL_CODEC", Value: value, Current: current}}
	return r
}

// codecs returns the codec the sidecars' files are written with, "none"
// if no file was compressed, and s2's ratio of bytes out to bytes in: from
// the files themselves if s2 is on, else from the trial; 0 if there are
// none.
func (m *metrics) codecs() (current string, ratio float64, trial bool) {
	current = "none"
	var most float64
	for _, k := range sortedKeys(m.codec) {
		b := m.codec[k]
		if k[1] == "false" && k[2] == "in" && b > most {
			current, most = k[0], b
		}
	}
	trial = current != "s2"
	t := strconv.FormatBool(trial)
	in, out := m.codec[[3]string{"s2", t, "in"}], m.codec[[3]string{"s2", t, "out"}]
	if in > 0 {
		ratio = out / in
	}
	return current, ratio, trial
}

// parallelismRule raises VENN_JOIN_PARALLELISM only when joining takes
// most of the runs' wall time, the joins ran every worker they were
// allowed, the client doesn't hold them up, and cores are idle.
func parallelismRule(m *metrics, minRuns int) Recommendation {
	r := Recommendation{Rule: "join_parallelism", Confidence: byCount(m.runs, minRuns)}
	r.Evidence = append(r.Evidence, ev("runs", "runs that ended in the window", m.runs, "{run}"))
	var wall float64
	for _, k := range sortedKeys(m.durations) {
		wall += m.durations[k]
	}
	if r.Confidence == NotEnoughRuns || wall == 0 {
		r.Confidence = NotEnoughRuns
		r.Reason = fmt.Sprintf("not enough runs: %s ended in the window, and the rule needs %d", plural(m.runs, "run"), minRuns)
		return r
	}
	if m.workers == 0 {
		r.Confidence = NotEnoughRuns
		r.Reason = "no sidecar reported venn.config, which holds the join parallelism"
		return r
	}
	classify := m.durations["classify"]
	var busy, client float64
	for _, k := range sortedKeys(m.time) {
		s := m.time[k]
		if k[0] != "classify" {
			continue
		}
		if k[1] == "client" {
			client += s
		} else {
			busy += s
		}
	}
	var calls float64
	for _, k := range sortedKeys(m.limits) {
		calls += m.limits[k]
	}
	share := classify / wall
	var clientShare, full, used float64
	if busy+client > 0 {
		clientShare = client / (busy + client)
	}
	if calls > 0 {
		full = m.limits["none"] / calls
	}
	if classify > 0 {
		used = busy / classify
	}
	r.Evidence = append(r.Evidence,
		ev("classify_share", "the share of the runs' wall time spent joining, in Classify", share, "1"),
		ev("classify_client_share", "the share of Classify's time waiting for the client to take results", clientShare, "1"),
		ev("full_parallelism_share", "the share of Classify calls that ran every worker allowed", full, "1"),
		ev("classify_parallelism", "the goroutines busy in Classify, on average", used, "{worker}"),
		ev("join_parallelism", "VENN_JOIN_PARALLELISM", m.workers, "{worker}"),
		ev("processors", "GOMAXPROCS", m.procs, "{thread}"),
	)
	value := m.workers
	switch {
	case share <= 0.5:
		r.Reason = fmt.Sprintf("joining takes %s of the runs' time, not most of it: more workers wouldn't shorten the runs much", percent(share))
	case calls == 0:
		r.Reason = "no Classify recorded how many workers it ran: venn.sort_merge.join.workers is recorded by sort_merge's joins only, so whether more would run is unknown"
	case full < 0.5:
		r.Reason = fmt.Sprintf("only %s of Classify calls ran every worker allowed: the budget, the tasks or the matches limited the rest, so more wouldn't run", percent(full))
	case clientShare >= 0.5:
		r.Reason = fmt.Sprintf("Classify waits on the client %s of its time: the client is the limit, not the workers", percent(clientShare))
	case m.procs <= m.workers:
		r.Reason = fmt.Sprintf("joining takes %s of the runs' time, but every core already has a worker", percent(share))
	default:
		value = min(m.procs, 2*m.workers)
		r.Reason = fmt.Sprintf("joining takes %s of the runs' time, every worker allowed ran, and %s cores serve %s workers: raise it", percent(share), count(m.procs), count(m.workers))
	}
	r.Settings = []Setting{{Name: "VENN_JOIN_PARALLELISM", Value: count(value), Current: count(m.workers)}}
	return r
}

// ev returns a figure without an interval.
func ev(name, label string, v float64, unit string) Evidence {
	return Evidence{Name: name, Label: label, Value: v, Unit: unit}
}

// bytesSetting formats b as a setting's value: whole MiB where it is one,
// else bytes.
func bytesSetting(b float64) string {
	if b == math.Trunc(b/MiB)*MiB {
		return fmt.Sprintf("%.0fMiB", b/MiB)
	}
	return fmt.Sprintf("%.0f", b)
}

// mib formats b in MiB, to one decimal.
func mib(b float64) string { return fmt.Sprintf("%.1f MiB", b/MiB) }

// percent formats a share as a whole percentage.
func percent(f float64) string { return fmt.Sprintf("%.0f%%", 100*f) }

// count formats a count.
func count(f float64) string { return strconv.FormatFloat(math.Round(f), 'f', -1, 64) }
