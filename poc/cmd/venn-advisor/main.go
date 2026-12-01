// Command venn-advisor recommends a configuration for the sidecar from its
// telemetry: its metrics in Mimir and its run reports in Loki. Each value
// comes with the figures behind it and a confidence, and a rule without
// enough runs says so instead of guessing.
//
//	venn-advisor -mimir http://127.0.0.1:9009 -loki http://127.0.0.1:3100 -window 1h
//
// It advises the container's memory limit, VENN_MEMORY_LIMIT_BYTES,
// GOMEMLIMIT, VENN_SPILL_CODEC and VENN_JOIN_PARALLELISM, and, per
// workload, the join algorithm and settings to name at CreateRun, and
// whether hash would fit. See docs/operations.md, "The advisor".
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"poc/internal/advisor"
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout, time.Now); err != nil {
		fmt.Fprintln(os.Stderr, "venn-advisor:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer, now func() time.Time) error {
	fs := flag.NewFlagSet("venn-advisor", flag.ContinueOnError)
	def := advisor.DefaultOptions(time.Time{})
	var (
		mimir     = fs.String("mimir", "http://127.0.0.1:9009", "Mimir's base `URL`")
		mimirPath = fs.String("mimir-path", advisor.DefaultMimirPath, "the `path` of Mimir's Prometheus-compatible instant query API")
		loki      = fs.String("loki", "http://127.0.0.1:3100", "Loki's base `URL`")
		lokiPath  = fs.String("loki-path", advisor.DefaultLokiPath, "the `path` of Loki's range query API")
		tenant    = fs.String("tenant", "", "the `tenant` to send as X-Scope-OrgID; leave it empty where multitenancy is off")
		window    = fs.Duration("window", def.Window, "how far back to look")
		end       = fs.String("end", "", "the window's end, in RFC 3339 (default now)")
		workload  = fs.String("workload", "", "advise on the runs with this workload `label` only")
		minRuns   = fs.Int("min-runs", def.MinRuns, "the fewest `runs` a rule decides on, and an arm is compared on")
		job       = fs.String("job", def.Job, "the sidecar's `job` label in Mimir, its service.name")
		selector  = fs.String("loki-selector", def.LokiSelector, "the LogQL stream `selector` of the sidecar's records")
		format    = fs.String("format", "text", "the output's `format`: text or json")
		record    = fs.String("record", "", "write every response to mimir.json and loki.json in this `directory`, for the tests to replay")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	if *format != "text" && *format != "json" {
		return fmt.Errorf("-format %q: want text or json", *format)
	}
	o := def
	if *end == "" {
		o.End = now()
	} else {
		t, err := time.Parse(time.RFC3339, *end)
		if err != nil {
			return fmt.Errorf("-end: %w", err)
		}
		o.End = t
	}
	o.End = o.End.Truncate(time.Second)
	o.Window, o.Workload, o.MinRuns, o.Job, o.LokiSelector = *window, *workload, *minRuns, *job, *selector

	src := &advisor.Source{Mimir: *mimir, MimirPath: *mimirPath, Loki: *loki, LokiPath: *lokiPath, Tenant: *tenant}
	var rec *advisor.Recorder
	if *record != "" {
		rec = &advisor.Recorder{Next: http.DefaultTransport}
		src.Client = &http.Client{Transport: rec}
	}
	a, err := advisor.Advise(ctx, src, o)
	if err != nil {
		return err
	}
	if rec != nil {
		names := map[string]string{}
		for base, name := range map[string]string{*mimir: "mimir.json", *loki: "loki.json"} {
			u, err := url.Parse(base)
			if err != nil {
				return err
			}
			names[u.Host] = name
		}
		if len(names) != 2 {
			return errors.New("-record needs Mimir and Loki at different hosts")
		}
		if err := rec.Write(*record, names); err != nil {
			return err
		}
	}
	if *format == "json" {
		return advisor.WriteJSON(out, a)
	}
	return advisor.WriteText(out, a)
}
