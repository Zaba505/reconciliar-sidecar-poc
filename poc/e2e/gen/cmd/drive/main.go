// Command drive drives reconciliations through a running sidecar, so that
// the local stack (compose.yaml) has metrics and run reports to show. Each
// run draws a workload and an arm at random, as an experiment would
// (docs/proposal/v2/experiments.md), and a size, generates its records
// with the e2e generator, ingests them, seals and classifies the run, and
// deletes it. It checks nothing: the e2e tests do.
//
//	drive -addr 127.0.0.1:7443,127.0.0.1:7444 -ca .local/stack/tls/ca.pem -runs 40
//
// Each run goes to one of the sidecars -addr lists, drawn at random.
//
// An arm is an algorithm with its settings, written as the algorithm's
// name, then a colon and its settings as name=value pairs, separated by
// commas, if any differ from the defaults:
//
//	-arms 'sort_merge;hash;sort_merge:max_join_files=4;hash:memory_percent=75'
//
// A workload is a label and a profile of data: payments are the Payment
// and BankLine schemas, card_settlement the CardSettlement schema on both
// sides.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/reflect/protoreflect"

	"poc/e2e/gen"
	"poc/e2e/harness"
	vennv1 "poc/gen/venn/v1"
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "drive:", err)
		os.Exit(1)
	}
}

// workloads are the labels drive can give a run, with the data each makes.
var workloads = map[string]func(seed uint64) gen.Config{
	"payments": func(seed uint64) gen.Config {
		return gen.Config{
			Seed: seed, Mix: gen.Typical, KeyFormat: gen.RFKeys,
			Left:  gen.Values{Schema: gen.Payment, Encoding: gen.Protobuf},
			Right: gen.Values{Schema: gen.BankLine, Encoding: gen.Protobuf},
		}
	},
	"card_settlement": func(seed uint64) gen.Config {
		return gen.Config{
			Seed: seed, Mix: gen.Typical, KeyFormat: gen.RFKeys,
			Left:  gen.Values{Schema: gen.CardSettlement, Encoding: gen.Protobuf},
			Right: gen.Values{Schema: gen.CardSettlement, Encoding: gen.Avro},
		}
	},
}

func run(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("drive", flag.ContinueOnError)
	var (
		addrs    = fs.String("addr", "127.0.0.1:7443", "the sidecars' API `addresses`, separated by commas")
		caFile   = fs.String("ca", ".local/stack/tls/ca.pem", "the `file` of the CA that signed the sidecar's certificate")
		runs     = fs.Int("runs", 20, "how many runs to drive")
		armList  = fs.String("arms", "sort_merge;hash", "the arms to draw from, separated by semicolons")
		wlList   = fs.String("workloads", "payments,card_settlement", "the workloads to draw from, separated by commas: payments, card_settlement")
		minBytes = fs.String("min-bytes", "1MiB", "the smallest run, in key and value bytes")
		maxBytes = fs.String("max-bytes", "64MiB", "the largest run, in key and value bytes")
		streams  = fs.Int("streams", 2, "Ingest streams per run")
		seed     = fs.Uint64("seed", 1, "the seed of every draw")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}
	arms, err := parseArms(*armList)
	if err != nil {
		return err
	}
	var labels []string
	for _, w := range strings.Split(*wlList, ",") {
		if _, ok := workloads[w]; !ok {
			return fmt.Errorf("unknown workload %q: want payments or card_settlement", w)
		}
		labels = append(labels, w)
	}
	lo, err := parseBytes(*minBytes)
	if err != nil {
		return fmt.Errorf("-min-bytes: %w", err)
	}
	hi, err := parseBytes(*maxBytes)
	if err != nil {
		return fmt.Errorf("-max-bytes: %w", err)
	}
	if lo < 1 || hi < lo {
		return fmt.Errorf("-min-bytes %d and -max-bytes %d: want 1 <= min <= max", lo, hi)
	}
	if *runs < 1 || *streams < 1 {
		return errors.New("-runs and -streams must be at least 1")
	}

	pem, err := os.ReadFile(*caFile)
	if err != nil {
		return err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return fmt.Errorf("%s holds no certificate", *caFile)
	}
	var clients []vennv1.VennClient
	for _, addr := range strings.Split(*addrs, ",") {
		conn, err := grpc.NewClient("passthrough:///"+addr,
			grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: pool, ServerName: "localhost"})))
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		clients = append(clients, vennv1.NewVennClient(conn))
	}

	r := rand.New(rand.NewPCG(*seed, *seed^0x9e3779b97f4a7c15))
	for i := range *runs {
		c := clients[r.IntN(len(clients))]
		w := labels[r.IntN(len(labels))]
		arm := arms[r.IntN(len(arms))]
		// Sizes drawn uniformly on a log scale, so that small and large
		// runs are both common.
		size := int64(float64(lo) * math.Pow(float64(hi)/float64(lo), r.Float64()))
		cfg := workloads[w](*seed + uint64(i) + 1)
		cfg.Keys = cfg.KeysFor(size)
		start := time.Now()
		fallback, err := drive(ctx, c, w, arm, cfg, *streams)
		if err != nil {
			return fmt.Errorf("run %d (%s, %s, %d keys): %w", i+1, w, arm.name, cfg.Keys, err)
		}
		_, _ = fmt.Fprintf(out, "run %d/%d: %s, %s, %d keys, %.1f MiB, %.1fs%s\n",
			i+1, *runs, w, arm.name, cfg.Keys, float64(size)/(1<<20), time.Since(start).Seconds(), fallback)
	}
	return nil
}

// drive takes one run through its life: create, ingest, seal, classify
// and delete. It returns ", fell back" if the run fell back.
func drive(ctx context.Context, c vennv1.VennClient, workload string, a arm, cfg gen.Config, streams int) (string, error) {
	created, err := c.CreateRun(ctx, &vennv1.CreateRunRequest{JoinAlgorithm: a.algorithm, Workload: workload})
	if err != nil {
		return "", err
	}
	id := created.GetRunId()
	defer func() { _, _ = c.DeleteRun(context.WithoutCancel(ctx), &vennv1.DeleteRunRequest{RunId: id}) }()
	errs := make(chan error, streams)
	for part := range streams {
		go func() { errs <- harness.Ingest(ctx, c, id, cfg.Records(part, streams)) }()
	}
	for range streams {
		if e := <-errs; e != nil && err == nil {
			err = e
		}
	}
	if err != nil {
		return "", fmt.Errorf("ingest: %w", err)
	}
	sealed, err := c.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
	if err != nil {
		return "", fmt.Errorf("seal: %w", err)
	}
	if err := harness.Classify(ctx, c, &vennv1.ClassifyRequest{RunId: id}, func(*vennv1.ClassifyResult) error { return nil }); err != nil {
		return "", fmt.Errorf("classify: %w", err)
	}
	if sealed.GetFallback() != nil {
		return ", fell back", nil
	}
	return "", nil
}

// arm is an algorithm with its settings.
type arm struct {
	name      string
	algorithm *vennv1.JoinAlgorithm
}

// parseArms parses arms separated by semicolons, each the algorithm's name,
// and then a colon and its settings as name=value pairs separated by
// commas, if any.
func parseArms(s string) ([]arm, error) {
	var arms []arm
	for _, spec := range strings.Split(s, ";") {
		spec = strings.TrimSpace(spec)
		name, settings, _ := strings.Cut(spec, ":")
		ja, err := harness.ParseAlgorithm(name)
		if err != nil {
			return nil, err
		}
		m := ja.ProtoReflect()
		msg := m.Get(m.WhichOneof(m.Descriptor().Oneofs().ByName("algorithm"))).Message()
		for _, kv := range strings.Split(settings, ",") {
			if kv == "" {
				continue
			}
			k, v, ok := strings.Cut(kv, "=")
			fd := msg.Descriptor().Fields().ByName(protoreflect.Name(k))
			if !ok || fd == nil || fd.Kind() != protoreflect.Uint32Kind {
				return nil, fmt.Errorf("arm %q: %q is not a setting of %s", spec, kv, name)
			}
			n, err := strconv.ParseUint(v, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("arm %q: %s: %w", spec, k, err)
			}
			msg.Set(fd, protoreflect.ValueOfUint32(uint32(n)))
		}
		arms = append(arms, arm{name: spec, algorithm: ja})
	}
	return arms, nil
}

// parseBytes parses a plain integer or one with an IEC suffix: KiB, MiB or
// GiB.
func parseBytes(s string) (int64, error) {
	mult := int64(1)
	for _, u := range []struct {
		suffix string
		mult   int64
	}{{"KiB", 1 << 10}, {"MiB", 1 << 20}, {"GiB", 1 << 30}} {
		if rest, ok := strings.CutSuffix(s, u.suffix); ok {
			s, mult = rest, u.mult
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, err
	}
	return n * mult, nil
}
