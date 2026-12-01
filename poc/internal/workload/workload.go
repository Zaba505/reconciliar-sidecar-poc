// Package workload checks the client's workload label of a run, and decides
// what a sidecar records it as: itself, or Other. Each label it records
// multiplies the series of every run metric, so it records few: those
// VENN_WORKLOADS lists, or, with it unset, the first FirstSeen distinct
// labels it sees.
package workload

import (
	"fmt"
	"log/slog"
	"strings"
	"sync"
)

const (
	// MaxBytes is the longest label.
	MaxBytes = 32
	// Other is what a label the sidecar doesn't record is recorded as.
	Other = "other"
	// FirstSeen is how many distinct labels a sidecar records with
	// VENN_WORKLOADS unset.
	FirstSeen = 8
	// maxLogged bounds the labels logged as recorded as Other, and so the
	// memory that remembers them: a client could send any number.
	maxLogged = 1024
)

// LabelKey is the attribute of the log record about a label recorded as
// Other that carries the label as the client sent it. venn.workload, on
// every record and metric about a run, is the label as recorded.
const LabelKey = "venn.workload.label"

// Check returns nil if label is a well-formed workload label: at most
// MaxBytes bytes of ASCII letters, digits, '_', '-' and '.'. The empty label
// is well formed, and means the run has none. Its error says what is wrong
// without quoting the label whole, which may be long.
func Check(label string) error {
	if len(label) > MaxBytes {
		return fmt.Errorf("is %d bytes, more than %d", len(label), MaxBytes)
	}
	for i := 0; i < len(label); i++ {
		if !allowed(label[i]) {
			return fmt.Errorf("holds %q at byte %d: a label is ASCII letters, digits, '_', '-' and '.'", label[i:i+1], i)
		}
	}
	return nil
}

func allowed(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '_' || c == '-' || c == '.'
}

// ParseList parses VENN_WORKLOADS: labels separated by commas, each
// trimmed of spaces. Every label must be well formed and not empty, so an
// empty value, or a stray comma, is an error rather than a list that
// records nothing.
func ParseList(s string) ([]string, error) {
	var labels []string
	for i, label := range strings.Split(s, ",") {
		label = strings.TrimSpace(label)
		if label == "" {
			return nil, fmt.Errorf("label %d is empty: list the labels to record separated by commas, or unset it to record the first %d the sidecar sees", i+1, FirstSeen)
		}
		if err := Check(label); err != nil {
			return nil, fmt.Errorf("label %d %w", i+1, err)
		}
		labels = append(labels, label)
	}
	return labels, nil
}

// Recorder decides what a sidecar records each label as. It is safe for
// concurrent use.
type Recorder struct {
	log *slog.Logger
	// listed is VENN_WORKLOADS's labels, or nil if it is unset.
	listed map[string]bool

	mu sync.Mutex
	// seen is the labels recorded as themselves with VENN_WORKLOADS unset,
	// at most FirstSeen.
	seen map[string]bool
	// logged is the labels logged as recorded as Other, at most maxLogged;
	// full says it reached maxLogged, and that no more are logged.
	logged map[string]bool
	full   bool
}

// NewRecorder returns a Recorder that records the labels listed, or, if
// listed is nil, the first FirstSeen distinct labels it is given. It logs
// each label it records as Other once, to log; a nil log discards.
func NewRecorder(listed []string, log *slog.Logger) *Recorder {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	r := &Recorder{log: log, seen: map[string]bool{}, logged: map[string]bool{}}
	if listed != nil {
		r.listed = map[string]bool{}
		for _, l := range listed {
			r.listed[l] = true
		}
	}
	return r
}

// Record returns what label, which Check accepted, is recorded as: label
// itself, or Other. The empty label, a run without one, is recorded as
// itself, and takes none of the FirstSeen places. So does Other: a client's
// label "other" is the overflow's series whatever VENN_WORKLOADS says, so it
// spends no place and is not logged.
func (r *Recorder) Record(label string) string {
	if label == "" || label == Other || r.listed[label] {
		return label
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.listed == nil {
		if r.seen[label] {
			return label
		}
		if len(r.seen) < FirstSeen {
			r.seen[label] = true
			return label
		}
	}
	r.logOther(label)
	return Other
}

// logOther logs, once, that label is recorded as Other. Past maxLogged
// labels it logs once that it logs no more.
func (r *Recorder) logOther(label string) {
	if r.logged[label] || r.full {
		return
	}
	if len(r.logged) == maxLogged {
		r.full = true
		r.log.Warn("workload labels recorded as other are no longer logged",
			"venn.workload.logged", maxLogged)
		return
	}
	r.logged[label] = true
	why := "VENN_WORKLOADS doesn't list it"
	if r.listed == nil {
		why = fmt.Sprintf("VENN_WORKLOADS is unset, and the first %d labels are recorded already", FirstSeen)
	}
	r.log.Warn("workload label recorded as other", LabelKey, label, "venn.workload.reason", why)
}
