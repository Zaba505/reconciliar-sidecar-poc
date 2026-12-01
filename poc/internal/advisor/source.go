package advisor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Source is where the advisor reads: Mimir's Prometheus-compatible query
// API for the metrics, and Loki's for the run reports.
type Source struct {
	// Mimir is Mimir's base URL, such as http://127.0.0.1:9009, and
	// MimirPath its instant query API under it.
	Mimir, MimirPath string
	// Loki is Loki's base URL, such as http://127.0.0.1:3100, and LokiPath
	// its range query API under it.
	Loki, LokiPath string
	// Tenant, if set, is sent to both as X-Scope-OrgID. Leave it empty
	// where multitenancy is off.
	Tenant string
	// Client makes the requests: http.DefaultClient if nil.
	Client *http.Client
}

// The APIs' default paths.
const (
	DefaultMimirPath = "/prometheus/api/v1/query"
	DefaultLokiPath  = "/loki/api/v1/query_range"
)

// sample is one element of an instant vector.
type sample struct {
	labels map[string]string
	value  float64
}

// query evaluates promql in Mimir at t, which must be an instant vector.
func (s *Source) query(ctx context.Context, promql string, t time.Time) ([]sample, error) {
	params := url.Values{"query": {promql}, "time": {strconv.FormatInt(t.Unix(), 10)}}
	var resp struct {
		Status    string `json:"status"`
		Error     string `json:"error"`
		ErrorType string `json:"errorType"`
		Data      struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := s.get(ctx, s.Mimir, s.MimirPath, params, &resp); err != nil {
		return nil, fmt.Errorf("mimir: %s: %w", promql, err)
	}
	if resp.Status != "success" {
		return nil, fmt.Errorf("mimir: %s: %s: %s", promql, resp.ErrorType, resp.Error)
	}
	if resp.Data.ResultType != "vector" {
		return nil, fmt.Errorf("mimir: %s: a %s, want a vector", promql, resp.Data.ResultType)
	}
	out := make([]sample, 0, len(resp.Data.Result))
	for _, r := range resp.Data.Result {
		str, ok := r.Value[1].(string)
		if !ok {
			return nil, fmt.Errorf("mimir: %s: a value of %v, want a string", promql, r.Value[1])
		}
		v, err := strconv.ParseFloat(str, 64)
		if err != nil {
			return nil, fmt.Errorf("mimir: %s: %w", promql, err)
		}
		out = append(out, sample{labels: r.Metric, value: v})
	}
	return out, nil
}

// entry is one log record: its time, its line and its labels, structured
// metadata included, as Loki returns them.
type entry struct {
	time   int64
	line   string
	labels map[string]string
}

// lokiPage is how many records each request asks Loki for: at most its
// default max_entries_limit_per_query. A variable for the tests.
var lokiPage = 5000

// records returns every record logql matches from start, inclusive, to
// end, exclusive, oldest first. It pages forward through Loki, each page
// starting at the last one's latest time, so that records sharing it are
// read again rather than missed; the caller drops the repeats.
func (s *Source) records(ctx context.Context, logql string, start, end time.Time) ([]entry, error) {
	var out []entry
	from := start.UnixNano()
	for {
		params := url.Values{
			"query":     {logql},
			"start":     {strconv.FormatInt(from, 10)},
			"end":       {strconv.FormatInt(end.UnixNano(), 10)},
			"limit":     {strconv.Itoa(lokiPage)},
			"direction": {"forward"},
		}
		var resp struct {
			Status string `json:"status"`
			Error  string `json:"error"`
			Data   struct {
				ResultType string `json:"resultType"`
				Result     []struct {
					Stream map[string]string `json:"stream"`
					Values [][]string        `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := s.get(ctx, s.Loki, s.LokiPath, params, &resp); err != nil {
			return nil, fmt.Errorf("loki: %s: %w", logql, err)
		}
		if resp.Status != "success" {
			return nil, fmt.Errorf("loki: %s: %s", logql, resp.Error)
		}
		if resp.Data.ResultType != "streams" {
			return nil, fmt.Errorf("loki: %s: a %s, want streams", logql, resp.Data.ResultType)
		}
		n := 0
		last := from
		for _, st := range resp.Data.Result {
			for _, v := range st.Values {
				if len(v) < 2 {
					return nil, fmt.Errorf("loki: %s: an entry of %d fields", logql, len(v))
				}
				ts, err := strconv.ParseInt(v[0], 10, 64)
				if err != nil {
					return nil, fmt.Errorf("loki: %s: %w", logql, err)
				}
				out = append(out, entry{time: ts, line: v[1], labels: st.Stream})
				last = max(last, ts)
				n++
			}
		}
		if n < lokiPage {
			break
		}
		if last == from {
			// A full page of one instant: paging by time can't get past it
			// without dropping records.
			return nil, fmt.Errorf("loki: %s: more than %d records at %d ns", logql, lokiPage, last)
		}
		from = last
	}
	slices.SortStableFunc(out, func(a, b entry) int {
		if a.time != b.time {
			return cmpInt(a.time, b.time)
		}
		return strings.Compare(a.labels["venn_run_id"], b.labels["venn_run_id"])
	})
	return out, nil
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// get requests base+path with params and decodes the JSON response into v.
func (s *Source) get(ctx context.Context, base, path string, params url.Values, v any) error {
	u, err := url.Parse(strings.TrimSuffix(base, "/") + path)
	if err != nil {
		return err
	}
	u.RawQuery = params.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	if s.Tenant != "" {
		req.Header.Set("X-Scope-OrgID", s.Tenant)
	}
	c := s.Client
	if c == nil {
		c = http.DefaultClient
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<30))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(body))
	}
	return json.Unmarshal(body, v)
}

// Recorder is an http.RoundTripper that keeps every response it passes on,
// keyed by the request's path and query, so that a run of the advisor can be
// replayed (Replay): that is how the tests' recorded responses are made.
type Recorder struct {
	Next http.RoundTripper

	mu    sync.Mutex
	hosts map[string]map[string]json.RawMessage // host -> key -> response
}

// RecordKey is the key of a request in a recording: its path and its
// query, the parameters sorted.
func RecordKey(u *url.URL) string {
	return u.Path + "?" + u.Query().Encode()
}

// RoundTrip passes req on and records its response, if it is a JSON
// response of status 200.
func (r *Recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := r.Next.RoundTrip(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		return resp, err
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	if json.Valid(body) {
		body = dropStats(body)
		r.mu.Lock()
		if r.hosts == nil {
			r.hosts = map[string]map[string]json.RawMessage{}
		}
		if r.hosts[req.URL.Host] == nil {
			r.hosts[req.URL.Host] = map[string]json.RawMessage{}
		}
		r.hosts[req.URL.Host][RecordKey(req.URL)] = body
		r.mu.Unlock()
	}
	return resp, nil
}

// dropStats returns a response without Loki's data.stats, which says how
// the query ran, and which the advisor doesn't read: it would only swell a
// recording.
func dropStats(body []byte) []byte {
	var resp map[string]json.RawMessage
	if json.Unmarshal(body, &resp) != nil {
		return body
	}
	var data map[string]json.RawMessage
	if json.Unmarshal(resp["data"], &data) != nil || data["stats"] == nil {
		return body
	}
	delete(data, "stats")
	b, err := json.Marshal(data)
	if err != nil {
		return body
	}
	resp["data"] = b
	if b, err = json.Marshal(resp); err != nil {
		return body
	}
	return b
}

// Write writes the responses recorded from each host to a file in dir:
// names maps a host to its file's name, such as mimir.json.
func (r *Recorder) Write(dir string, names map[string]string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for host, name := range names {
		b, err := json.MarshalIndent(r.hosts[host], "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, name), append(b, '\n'), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// Replay returns a handler serving the responses a Recorder wrote to file,
// and 404 for any request it doesn't hold, so that a query the recording
// lacks fails rather than reading as no data. served counts the keys it
// served.
func Replay(file string) (h http.Handler, served func() map[string]bool, err error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, nil, err
	}
	var recorded map[string]json.RawMessage
	if err := json.Unmarshal(b, &recorded); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", file, err)
	}
	var mu sync.Mutex
	hit := map[string]bool{}
	h = http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		key := RecordKey(req.URL)
		body, ok := recorded[key]
		if !ok {
			http.Error(w, "not recorded: "+key, http.StatusNotFound)
			return
		}
		mu.Lock()
		hit[key] = true
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
	return h, func() map[string]bool {
		mu.Lock()
		defer mu.Unlock()
		return maps.Clone(hit)
	}, nil
}
