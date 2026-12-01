package workload

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestCheck_accepts(t *testing.T) {
	for _, label := range []string{
		"",                      // no label
		strings.Repeat("a", 32), // the longest
		"payments",              // lower case
		"PAYMENTS",              // upper case
		"0123456789",            // digits
		"card_settlement",       // '_'
		"card-settlement",       // '-'
		"payments.eu",           // '.'
		"_", "-", ".",           // each alone
		"a-Z_0.9",
	} {
		if err := Check(label); err != nil {
			t.Errorf("Check(%q) = %v, want nil", label, err)
		}
	}
}

func TestCheck_rejects(t *testing.T) {
	for _, c := range []struct {
		label string
		want  string // in the error
	}{
		{strings.Repeat("a", 33), "33 bytes"},
		{strings.Repeat("a", 1000), "1000 bytes"},
		{"card settlement", `" " at byte 4`},
		{"payments/eu", `"/" at byte 8`},
		{"paiements-réglés", `"\xc3" at byte 11`},
		{"\x00", `"\x00" at byte 0`},
		{"a,b", `"," at byte 1`},
		{"a\nb", `"\n" at byte 1`},
	} {
		err := Check(c.label)
		if err == nil {
			t.Errorf("Check(%q) = nil, want an error", c.label)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("Check(%q) = %q, want it to say %q", c.label, err, c.want)
		}
	}
}

func TestParseList(t *testing.T) {
	for _, c := range []struct {
		s    string
		want []string
	}{
		{"payments", []string{"payments"}},
		{"payments,card_settlement", []string{"payments", "card_settlement"}},
		{" payments , card_settlement ", []string{"payments", "card_settlement"}},
		{"other,payments", []string{"other", "payments"}},
	} {
		got, err := ParseList(c.s)
		if err != nil || !slices.Equal(got, c.want) {
			t.Errorf("ParseList(%q) = %q, %v; want %q", c.s, got, err, c.want)
		}
	}
	for _, c := range []struct {
		s    string
		want string // in the error
	}{
		{"", "label 1 is empty"},
		{"payments,", "label 2 is empty"},
		{"payments,,card_settlement", "label 2 is empty"},
		{"payments,card settlement", `label 2 holds " "`},
		{"payments/eu", `label 1 holds "/"`},
		{strings.Repeat("a", 33), "label 1 is 33 bytes"},
	} {
		got, err := ParseList(c.s)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("ParseList(%q) = %q, %v; want an error saying %q", c.s, got, err, c.want)
		}
	}
}

func TestRecorder_listed(t *testing.T) {
	logs := &logs{}
	r := NewRecorder([]string{"payments", "card_settlement"}, slog.New(logs))
	for _, c := range []struct{ label, want string }{
		{"payments", "payments"},
		{"card_settlement", "card_settlement"},
		{"refunds", Other},
		{"payments", "payments"},
		{"refunds", Other},
		{"chargebacks", Other},
		{"", ""},
		{"refunds", Other},
	} {
		if got := r.Record(c.label); got != c.want {
			t.Errorf("Record(%q) = %q, want %q", c.label, got, c.want)
		}
	}
	// Logged once per label, and only those recorded as other.
	if got, want := logs.labels(), []string{"refunds", "chargebacks"}; !slices.Equal(got, want) {
		t.Errorf("logged %q, want %q", got, want)
	}
	if why := logs.reasons(); !strings.Contains(why[0], "doesn't list it") {
		t.Errorf("logged why %q, want that VENN_WORKLOADS doesn't list it", why[0])
	}
}

func TestRecorder_listed_takes_no_first_labels(t *testing.T) {
	// With VENN_WORKLOADS set, a label it doesn't list is other even when
	// fewer than 8 labels were seen.
	r := NewRecorder([]string{"payments"}, nil)
	if got := r.Record("refunds"); got != Other {
		t.Errorf("Record(refunds) = %q, want %q", got, Other)
	}
}

func TestRecorder_unset_records_the_first_8(t *testing.T) {
	logs := &logs{}
	r := NewRecorder(nil, slog.New(logs))
	// No label takes none of the places.
	if got := r.Record(""); got != "" {
		t.Errorf("Record(\"\") = %q, want \"\"", got)
	}
	for i := range FirstSeen {
		label := fmt.Sprintf("w%d", i)
		if got := r.Record(label); got != label {
			t.Errorf("label %d: Record(%q) = %q, want itself", i+1, label, got)
		}
		// Seen again, still itself, and it takes no second place.
		if got := r.Record(label); got != label {
			t.Errorf("label %d again: Record(%q) = %q, want itself", i+1, label, got)
		}
	}
	if got := r.Record("w8"); got != Other {
		t.Errorf("the 9th label: Record(w8) = %q, want %q", got, Other)
	}
	if got := r.Record("w9"); got != Other {
		t.Errorf("the 10th label: Record(w9) = %q, want %q", got, Other)
	}
	for _, label := range []string{"w0", "w7", ""} {
		if got := r.Record(label); got != label {
			t.Errorf("after the 9th: Record(%q) = %q, want itself", label, got)
		}
	}
	r.Record("w8")
	if got, want := logs.labels(), []string{"w8", "w9"}; !slices.Equal(got, want) {
		t.Errorf("logged %q, want %q", got, want)
	}
	if why := logs.reasons(); !strings.Contains(why[0], "unset") {
		t.Errorf("logged why %q, want that VENN_WORKLOADS is unset", why[0])
	}
}

func TestRecorder_other_takes_no_place(t *testing.T) {
	// A client's "other" is the overflow's series: with VENN_WORKLOADS
	// unset it takes none of the 8 places, and it is never logged.
	logs := &logs{}
	r := NewRecorder(nil, slog.New(logs))
	if got := r.Record(Other); got != Other {
		t.Errorf("Record(other) = %q, want %q", got, Other)
	}
	for i := range FirstSeen {
		label := fmt.Sprintf("w%d", i)
		if got := r.Record(label); got != label {
			t.Errorf("label %d after other: Record(%q) = %q, want itself", i+1, label, got)
		}
	}
	listed := NewRecorder([]string{"payments"}, slog.New(logs))
	if got := listed.Record(Other); got != Other {
		t.Errorf("listed: Record(other) = %q, want %q", got, Other)
	}
	if got := logs.labels(); len(got) != 0 {
		t.Errorf("logged %q, want nothing", got)
	}
}

func TestRecorder_concurrent_first_labels(t *testing.T) {
	// Sixteen labels at once: exactly 8 are recorded as themselves, and
	// each keeps what it was first recorded as.
	r := NewRecorder(nil, nil)
	got := make([]string, 16)
	var wg sync.WaitGroup
	for i := range got {
		wg.Go(func() { got[i] = r.Record(fmt.Sprintf("w%d", i)) })
	}
	wg.Wait()
	n := 0
	for i, g := range got {
		if g != Other {
			n++
		}
		if again := r.Record(fmt.Sprintf("w%d", i)); again != g {
			t.Errorf("w%d recorded as %q, then %q", i, g, again)
		}
	}
	if n != FirstSeen {
		t.Errorf("%d labels recorded as themselves, want %d", n, FirstSeen)
	}
}

func TestRecorder_logs_a_bounded_number_of_labels(t *testing.T) {
	logs := &logs{}
	r := NewRecorder([]string{"payments"}, slog.New(logs))
	for i := range maxLogged + 10 {
		r.Record(fmt.Sprintf("w%d", i))
	}
	if n := len(logs.labels()); n != maxLogged {
		t.Errorf("%d labels logged, want %d", n, maxLogged)
	}
	if n := logs.count("workload labels recorded as other are no longer logged"); n != 1 {
		t.Errorf("logged that it stopped logging %d times, want once", n)
	}
	if got := r.Record("another"); got != Other {
		t.Errorf("past the bound: Record(another) = %q, want %q", got, Other)
	}
}

// logs keeps the log records a Recorder writes.
type logs struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (h *logs) Enabled(context.Context, slog.Level) bool { return true }
func (h *logs) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *logs) WithGroup(string) slog.Handler            { return h }

func (h *logs) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recs = append(h.recs, r)
	return nil
}

// attr returns the values of key on the "workload label recorded as other"
// records, in order.
func (h *logs) attr(key string) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, r := range h.recs {
		if r.Message != "workload label recorded as other" {
			continue
		}
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == key {
				out = append(out, a.Value.String())
			}
			return true
		})
	}
	return out
}

func (h *logs) labels() []string  { return h.attr(LabelKey) }
func (h *logs) reasons() []string { return h.attr("venn.workload.reason") }

func (h *logs) count(msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, r := range h.recs {
		if r.Message == msg {
			n++
		}
	}
	return n
}
