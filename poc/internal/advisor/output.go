package advisor

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"
)

// WriteJSON writes a as indented JSON.
func WriteJSON(w io.Writer, a *Advice) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(a)
}

// titles are the rules' headings in text.
var titles = map[string]string{
	"memory":           "Memory",
	"spill_codec":      "Spill codec",
	"join_parallelism": "Join parallelism",
	"join_algorithm":   "Join algorithm",
	"hash_fit":         "Would hash fit?",
}

// WriteText writes a for a person to read.
func WriteText(w io.Writer, a *Advice) error {
	var b strings.Builder
	scope := "every workload"
	if a.Workload != nil {
		scope = "workload " + label(*a.Workload)
	}
	fmt.Fprintf(&b, "Advice from %s to %s (%s), %s.\n", a.Start.Format(time.RFC3339), a.End.Format(time.RFC3339), a.End.Sub(a.Start), scope)
	fmt.Fprintf(&b, "Mimir counted %s. Loki holds %s, from %s", plural(a.Runs, "run"), plural(float64(a.Reports), "run report"), plural(float64(len(a.Sidecars)), "sidecar"))
	if len(a.Sidecars) > 0 {
		fmt.Fprintf(&b, ": %s", strings.Join(a.Sidecars, ", "))
	}
	b.WriteString(".\n")
	for _, r := range a.Recommendations {
		b.WriteString("\n")
		title := titles[r.Rule]
		if r.Workload != nil {
			title += ", workload " + label(*r.Workload)
		}
		if r.BudgetRatio != "" {
			title += ", budget ratio " + r.BudgetRatio
		}
		fmt.Fprintf(&b, "%s: %s\n", title, r.Confidence)
		if len(r.Settings) > 0 {
			tw := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
			for _, s := range r.Settings {
				fmt.Fprintf(tw, "  %s\t%s", s.Name, s.Value)
				if s.Current != "" {
					fmt.Fprintf(tw, "\t(now %s)", s.Current)
				}
				fmt.Fprintln(tw)
			}
			if err := tw.Flush(); err != nil {
				return err
			}
		}
		fmt.Fprintf(&b, "  %s.\n", capitalize(r.Reason))
		arm := ""
		for _, e := range r.Evidence {
			if e.Arm != arm {
				arm = e.Arm
				if arm != "" {
					fmt.Fprintf(&b, "  %s:\n", arm)
				}
			}
			indent := "  - "
			if e.Arm != "" {
				indent = "    - "
			}
			fmt.Fprintf(&b, "%s%s: %s\n", indent, e.Label, formatValue(e))
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// plural formats n of a noun.
func plural(n float64, noun string) string {
	if count(n) == "1" {
		return "1 " + noun
	}
	return count(n) + " " + noun + "s"
}

// label quotes a workload label, naming the empty one.
func label(w string) string {
	if w == "" {
		return "(none)"
	}
	return w
}

func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

// formatValue formats a figure by its unit, with its interval if it has
// one.
func formatValue(e Evidence) string {
	f := func(v float64) string {
		switch e.Unit {
		case "By":
			return mib(v)
		case "s":
			return fmt.Sprintf("%.3f s", v)
		case "s/GiBy":
			return fmt.Sprintf("%.2f s/GiB", v)
		case "1":
			return fmt.Sprintf("%.1f%%", 100*v)
		}
		return count(v)
	}
	s := f(e.Value)
	if e.Low != nil && e.High != nil {
		s += fmt.Sprintf(" (95%% interval %s to %s)", f(*e.Low), f(*e.High))
	}
	return s
}
