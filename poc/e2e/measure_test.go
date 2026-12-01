//go:build e2e && measure

package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"poc/e2e/gen"
	"poc/e2e/gen/stats"
	"poc/e2e/harness"
	vennv1 "poc/gen/venn/v1"
)

// sampleBytes is about how many spill-format bytes of a run's records a
// measurement compresses to report their ratios.
const sampleBytes = 64 << 20

// TestMeasure takes the measurements of docs/PLAN.md §8.5 for docs/POC-RESULTS.md:
// one run per scenario and join algorithm, ingested over 4 streams and
// joined, in a 512 MiB container without swap. It prints a RESULT line of
// JSON per scenario and algorithm. Each scenario runs every algorithm the
// proto has, one after another on the same data, whatever
// VENN_E2E_ALGORITHM names, so that the performance docs can compare them
// (docs/proposal/v2/testing.md).
//
// Run it on its own, so that nothing else competes for the machine, with
// the data directories on a filesystem that doesn't compress them, such
// as a btrfs directory made with chattr +m:
//
//	VENN_E2E_IMAGE=venn-sidecar:dev VENN_E2E_DATA_ROOT=/var/tmp/venn-e2e-nocomp go test -tags e2e,measure -run TestMeasure -timeout 3h -v ./e2e/
//
// A scenario's name is its encoding, its profiles (left-right, or one for
// both sides), its size in key and value bytes, its budget and its
// GOMEMLIMIT, such as protobuf/Payment-BankLine/10GiB/budget=default/GOMEMLIMIT=483183820,
// and the run's is the scenario's and its algorithm, such as
// protobuf/Payment-BankLine/10GiB/budget=default/GOMEMLIMIT=483183820/algorithm=hash,
// so that -run can pick scenarios and algorithms.
func TestMeasure(t *testing.T) {
	const (
		memory   = "512m"
		goMemMax = "483183820" // 90% of 512 MiB
	)
	type scenario struct {
		cfg        gen.Config // its Keys is picked for target, unless set
		size       string
		target     int64  // key and value bytes
		budget     string // VENN_MEMORY_LIMIT_BYTES, "" for the default of 70%
		goMemLimit string // GOMEMLIMIT, "" for none
	}
	var scenarios []scenario
	add := func(cfg gen.Config, size string, target int64, budgets, limits []string) {
		for _, budget := range budgets {
			for _, limit := range limits {
				scenarios = append(scenarios, scenario{cfg, size, target, budget, limit})
			}
		}
	}
	defaultOnly, limitOnly := []string{""}, []string{goMemMax}

	// The grid of the earlier results, so that the memory figures stay
	// comparable.
	for _, size := range []struct {
		name  string
		bytes int64
	}{{"1GiB", 1 << 30}, {"10GiB", 10 << 30}} {
		add(profiles(gen.Payment, gen.BankLine, gen.Protobuf), size.name, size.bytes, []string{"128MiB", ""}, []string{"", goMemMax})
	}
	for _, enc := range []gen.Encoding{gen.Avro, gen.JSON} {
		add(profiles(gen.Payment, gen.BankLine, enc), "10GiB", 10<<30, defaultOnly, limitOnly)
	}
	for _, p := range []*gen.Schema{gen.CardSettlement, gen.Envelope} {
		add(profiles(p, p, gen.Protobuf), "10GiB", 10<<30, defaultOnly, limitOnly)
	}
	// Small records, whose cost per record dominates.
	add(profiles(gen.Tiny, gen.Tiny, gen.Protobuf), "275MiB", 275<<20, []string{"128MiB"}, []string{"", goMemMax})
	// Runs that fit the default budget, which hash's share holds, so that it
	// joins as hash, without falling back, and the algorithms' own
	// mechanics are compared: the larger runs above have both sides about
	// as large, many times the budget, and every hash run falls back.
	for _, size := range []struct {
		name  string
		bytes int64
	}{{"128MiB", 128 << 20}, {"256MiB", 256 << 20}} {
		add(profiles(gen.Payment, gen.BankLine, gen.Protobuf), size.name, size.bytes, defaultOnly, limitOnly)
	}
	add(profiles(gen.Tiny, gen.Tiny, gen.Protobuf), "64MiB", 64<<20, defaultOnly, limitOnly)
	// The old generator with the old settings, to compare with the earlier
	// results: about 10 GiB of 1000-byte values in the stress mix. In the
	// spill format they compress about 52 times with zstd level 1.
	add(gen.Config{Seed: 20, Keys: 3_500_000, ValueSize: 1000}, "10GiB", 10<<30, defaultOnly, limitOnly)

	for _, sc := range scenarios {
		name := fmt.Sprintf("%s/%s/budget=%s/GOMEMLIMIT=%s", dataName(sc.cfg), sc.size, or(sc.budget, "default"), or(sc.goMemLimit, "unset"))
		opts := []harness.Option{harness.Memory(memory)}
		if sc.budget != "" {
			opts = append(opts, harness.Env("VENN_MEMORY_LIMIT_BYTES", sc.budget))
		}
		if sc.goMemLimit != "" {
			opts = append(opts, harness.Env("GOMEMLIMIT", sc.goMemLimit))
		}
		cfg := sc.cfg
		if cfg.Keys == 0 {
			cfg.Keys = cfg.KeysFor(sc.target)
		}
		for _, algo := range harness.Algorithms() {
			name := name + "/algorithm=" + algo
			t.Run(name, func(t *testing.T) { measure(t, name, algo, cfg, sc.target, opts...) })
		}
	}
}

// profiles returns the Config of seed 20 with the left and right profiles'
// records marshaled as enc, in the Typical mix with RF keys. Its Keys is
// unset.
func profiles(left, right *gen.Schema, enc gen.Encoding) gen.Config {
	return gen.Config{
		Seed:      20,
		Left:      gen.Values{Schema: left, Encoding: enc},
		Right:     gen.Values{Schema: right, Encoding: enc},
		Mix:       gen.Typical,
		KeyFormat: gen.RFKeys,
	}
}

// dataName names cfg's data in a scenario's name: legacy and the value
// size, or the encoding and the profiles, one if both sides have it.
func dataName(cfg gen.Config) string {
	l, r := cfg.Left, cfg.Right
	switch {
	case l.Schema == nil:
		return fmt.Sprintf("legacy/%dB", cfg.ValueSize)
	case l.Schema == r.Schema && l.Encoding == r.Encoding:
		return l.Encoding.String() + "/" + l.Schema.Name
	case l.Encoding == r.Encoding:
		return l.Encoding.String() + "/" + l.Schema.Name + "-" + r.Schema.Name
	}
	return l.Encoding.String() + "-" + r.Encoding.String() + "/" + l.Schema.Name + "-" + r.Schema.Name
}

// sideOf returns the profile and encoding of a side's values, or legacy and
// no encoding.
func sideOf(v gen.Values) (profile, encoding string) {
	if v.Schema == nil {
		return "legacy", ""
	}
	return v.Schema.Name, v.Encoding.String()
}

func or(s, otherwise string) string {
	if s == "" {
		return otherwise
	}
	return s
}

// measurement is one scenario's RESULT.
type measurement struct {
	Scenario string

	// The algorithm CreateRun named, with its default settings; the one
	// SealRun reported every Classify uses, which is sort_merge if the run
	// fell back; and why it fell back, as stage/reason, or "".
	Algorithm, SealedAlgorithm string
	Fallback                   string

	// The data: each side's profile and encoding, or legacy, no encoding
	// and ValueSize.
	LeftProfile, LeftEncoding   string
	RightProfile, RightEncoding string
	ValueSize                   int // of legacy values, else 0
	Mix                         gen.Mix
	KeyFormat                   gen.KeyFormat
	Seed                        uint64
	Keys                        int
	TargetBytes                 int64 // the key and value bytes Keys was picked for

	Records        uint64  // of the run, both sides
	KeyBytes       int64   // of the records the Ingest streams were given
	ValueBytes     int64   // of the same records
	MeanValueBytes float64 // ValueBytes over those records
	RecordBytes    int64   // KeyBytes plus ValueBytes

	// A sample of the run's first records, about sampleBytes in the spill
	// format, taken before the container started: their ratios
	// compressed in 64 KiB blocks, and their value sizes.
	SampleSpillBytes int64
	SampleS2Ratio    float64
	SampleZstdRatio  float64 // zstd level 1
	SampleValueSizes stats.Sizes

	DataFS harness.Filesystem // of the container's data directory

	IngestSeconds    float64
	SealSeconds      float64 // a run that spilled writes its last file and may merge files
	JoinSeconds      float64
	SpillFiles       int // run files after Seal
	SpillBytes       int64
	BudgetBytes      int64
	Parallelism      int64
	RunSealed        map[string]any // the run sealed record's attributes
	ClassifyFinished map[string]any // the classify finished record's attributes
	VmHWMBytes       int64          // the sidecar's peak resident set
	CgroupPeak       int64          // memory.peak of the container's cgroup, page cache included
	OOMKilled        bool
	Running          bool
	IngestError      string
	JoinError        string
	ContainerUsage   int64 // the harness's sampled peak, page cache included
}

// sent counts the records an Ingest stream was given.
type sent struct {
	records      uint64
	keys, values int64
}

// counting yields the records of seq, counting them in n.
func counting(seq iter.Seq[harness.Record], n *sent) iter.Seq[harness.Record] {
	return func(yield func(harness.Record) bool) {
		for r := range seq {
			n.records++
			n.keys += int64(len(r.Key))
			n.values += int64(len(r.Value))
			if !yield(r) {
				return
			}
		}
	}
}

// measure takes the measurement of a run of algo, with its default
// settings, on cfg's data.
func measure(t *testing.T, name, algo string, cfg gen.Config, target int64, opts ...harness.Option) {
	m := measurement{Scenario: name, Algorithm: algo, Mix: cfg.Mix, KeyFormat: cfg.KeyFormat, Seed: cfg.Seed, Keys: cfg.Keys, TargetBytes: target}
	settings, err := harness.ParseAlgorithm(algo)
	if err != nil {
		t.Fatal(err)
	}
	m.LeftProfile, m.LeftEncoding = sideOf(cfg.Left)
	m.RightProfile, m.RightEncoding = sideOf(cfg.Right)
	if cfg.Left.Schema == nil {
		m.ValueSize = cfg.ValueSize
	}
	left, right := cfg.Totals()
	m.Records = left + right
	// Before the container starts, so that it doesn't compete with the run.
	sample := stats.Sample(cfg.Records(0, 1), sampleBytes)
	m.SampleSpillBytes, m.SampleS2Ratio, m.SampleZstdRatio, m.SampleValueSizes = sample.SpillBytes, sample.S2Ratio, sample.ZstdRatio, sample.Value

	c := harness.Start(t, opts...)
	ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
	defer cancel()
	limits, _ := c.Log("effective limits")
	m.BudgetBytes, _ = limits.Int("venn.memory_limit_bytes")
	m.Parallelism, _ = limits.Int("venn.join_parallelism")
	m.DataFS, err = harness.DescribeFilesystem(c.DataDir)
	if err != nil {
		t.Logf("describe the data directory's filesystem: %v", err)
	}
	if m.DataFS.Compresses {
		t.Logf("%s is on %s mounted %s, which may compress the spill files; set VENN_E2E_DATA_ROOT to a directory where it doesn't", c.DataDir, m.DataFS.Type, m.DataFS.Options)
	}

	// A sidecar that is OOM-killed is a result, not a failure of the test.
	defer func() {
		st := c.State()
		m.OOMKilled, m.Running = st.OOMKilled, st.Running
		if st.Running {
			m.VmHWMBytes = vmHWM(t, c)
			m.CgroupPeak = cgroupPeak(t, c)
		}
		m.ContainerUsage = c.PeakMemory()
		out, _ := json.Marshal(m)
		t.Logf("RESULT %s", out)
	}()

	created, err := c.Client.CreateRun(ctx, &vennv1.CreateRunRequest{JoinAlgorithm: settings})
	if err != nil {
		t.Fatalf("CreateRun of %s: %v", algo, err)
	}
	if got := harness.AlgorithmOf(created.GetJoinAlgorithm()); got != algo {
		t.Errorf("CreateRun's join_algorithm %v names %q, want %q", created.GetJoinAlgorithm(), got, algo)
	}
	id := created.GetRunId()
	start := time.Now()
	const streams = 4
	var counts [streams]sent
	errs := make(chan error, streams)
	for p := range streams {
		go func() { errs <- harness.Ingest(ctx, c.Client, id, counting(cfg.Records(p, streams), &counts[p])) }()
	}
	for range streams {
		if err := <-errs; err != nil && m.IngestError == "" {
			m.IngestError = err.Error()
		}
	}
	m.IngestSeconds = time.Since(start).Seconds()
	// Every stream has sent its error, so its counts are final.
	var records uint64
	for _, n := range counts {
		records += n.records
		m.KeyBytes += n.keys
		m.ValueBytes += n.values
	}
	m.RecordBytes = m.KeyBytes + m.ValueBytes
	if records > 0 {
		m.MeanValueBytes = float64(m.ValueBytes) / float64(records)
	}
	if m.IngestError != "" {
		return
	}
	if records != m.Records {
		t.Errorf("the Ingest streams were given %d records, want the run's %d", records, m.Records)
	}
	start = time.Now()
	sealed, err := c.Client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
	if err != nil {
		t.Fatalf("SealRun: %v", err)
	}
	m.SealSeconds = time.Since(start).Seconds()
	m.SealedAlgorithm = harness.AlgorithmOf(sealed.GetJoinAlgorithm())
	if fb := sealed.GetFallback(); fb != nil {
		m.Fallback = fb.GetStage() + "/" + fb.GetReason()
	}
	// The run joins as the algorithm it named, or as sort_merge once it fell
	// back, which sort_merge never does.
	switch {
	case m.Fallback == "" && m.SealedAlgorithm != algo,
		m.Fallback != "" && (algo == "sort_merge" || m.SealedAlgorithm != "sort_merge"):
		t.Errorf("SealRun's join_algorithm %v with fallback %v, for a run of %s", sealed.GetJoinAlgorithm(), sealed.GetFallback(), algo)
	}
	m.SpillFiles, m.SpillBytes = spillFiles(t, c, id)
	// The record can reach the container's log a moment after SealRun
	// returns.
	for wait := time.Now().Add(10 * time.Second); m.RunSealed == nil; time.Sleep(100 * time.Millisecond) {
		for _, r := range c.Logs() {
			if r.Body == "run sealed" && r.Attributes["venn.run_id"] == id.GetValue() {
				m.RunSealed = r.Attributes
			}
		}
		if m.RunSealed == nil && time.Now().After(wait) {
			t.Errorf("no run sealed record for run %s", id.GetValue())
			break
		}
	}

	start = time.Now()
	v := gen.NewVerifier(cfg)
	err = harness.Classify(ctx, c.Client, &vennv1.ClassifyRequest{RunId: id}, v.Add)
	m.JoinSeconds = time.Since(start).Seconds()
	if err == nil {
		err = v.Finish()
	}
	if err != nil {
		m.JoinError = err.Error()
	}
	if rec, ok := lastClassifyFinished(c, id); ok {
		m.ClassifyFinished = rec.Attributes
	}
}

// inspect returns a field of the container's inspect output.
func inspect(t *testing.T, c *harness.Container, format string) string {
	engine := or(os.Getenv("VENN_E2E_ENGINE"), "podman")
	out, err := exec.Command(engine, "inspect", "--format", format, c.ID).Output()
	if err != nil {
		t.Logf("inspect %s: %v", format, err)
		return ""
	}
	return strings.TrimSpace(string(out))
}

// vmHWM returns the peak resident set of the container's process, from
// the host's /proc, or -1.
func vmHWM(t *testing.T, c *harness.Container) int64 {
	f, err := os.Open(filepath.Join("/proc", inspect(t, c, "{{.State.Pid}}"), "status"))
	if err != nil {
		t.Logf("VmHWM: %v", err)
		return -1
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if rest, ok := strings.CutPrefix(sc.Text(), "VmHWM:"); ok {
			kb, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimSpace(rest), " kB"), 10, 64)
			if err == nil {
				return kb << 10
			}
		}
	}
	return -1
}

// cgroupPeak returns the container cgroup's memory.peak, or -1.
func cgroupPeak(t *testing.T, c *harness.Container) int64 {
	path := inspect(t, c, "{{.State.CgroupPath}}")
	b, err := os.ReadFile(filepath.Join("/sys/fs/cgroup", path, "memory.peak"))
	if err != nil {
		t.Logf("memory.peak: %v", err)
		return -1
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return -1
	}
	return n
}
