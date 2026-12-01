package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"

	"github.com/z5labs/humus"
	"github.com/z5labs/humus/grpc/grpcserver/grpcservertest"
	"github.com/z5labs/humus/humustest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/measure"
	"poc/internal/oracle"
	"poc/internal/record"
)

// testApp is the App running in-process on a humustest Host, inside the
// calling test's synctest bubble.
type testApp struct {
	env    *testEnv
	tel    *humustest.Telemetry
	client vennv1.VennClient
	stop   func(t *testing.T)
}

func startApp(t *testing.T, changes map[string]string) *testApp {
	t.Helper()
	e := newTestEnv(t)
	env := map[string]string{"VENN_LISTEN": ":7443"}
	maps.Copy(env, changes)
	tel := humustest.NewTelemetry()
	p, exit := humustest.Start(t, initForTest(e.cgroup),
		humustest.WithApp(humus.WithHost(e.host.Host()), humus.WithTelemetry(tel.Builder())),
		humustest.WithEnv(e.with(env)),
	)
	synctest.Wait()
	return &testApp{
		env:    e,
		tel:    tel,
		client: vennv1.NewVennClient(grpcservertest.NewClient(t, e.host, "localhost:7443", e.ca.Pool())),
		stop: func(t *testing.T) {
			t.Helper()
			p.Signal(syscall.SIGTERM)
			if st := <-exit; st.Code() != 0 {
				t.Errorf("exit %d: %v", st.Code(), st.Cause())
			}
		},
	}
}

// sortMerge names sort_merge with its default settings, as a client
// does.
func sortMerge() *vennv1.JoinAlgorithm {
	return &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: &vennv1.SortMerge{}}}
}

// createRequest is a CreateRunRequest naming sort_merge.
func createRequest() *vennv1.CreateRunRequest {
	return &vennv1.CreateRunRequest{JoinAlgorithm: sortMerge()}
}

func (a *testApp) create(t *testing.T) *vennv1.RunId {
	t.Helper()
	resp, err := a.client.CreateRun(t.Context(), createRequest())
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(resp.GetJoinAlgorithm(), sortMerge()) {
		t.Errorf("CreateRun's join_algorithm %v, want sort_merge with its defaults", resp.GetJoinAlgorithm())
	}
	return resp.GetRunId()
}

func (a *testApp) runDir(id *vennv1.RunId) string {
	return a.env.host.Path("data/runs/" + id.GetValue())
}

// batch returns an IngestRequest of records for side.
func batch(id *vennv1.RunId, side oracle.Side, records ...oracle.Record) *vennv1.IngestRequest {
	rb := &vennv1.RecordBatch{}
	for _, r := range records {
		rb.Records = append(rb.Records, &vennv1.Record{Key: r.Key, Value: r.Value})
	}
	if side == oracle.Left {
		return &vennv1.IngestRequest{RunId: id, Batch: &vennv1.IngestRequest_Left{Left: rb}}
	}
	return &vennv1.IngestRequest{RunId: id, Batch: &vennv1.IngestRequest_Right{Right: rb}}
}

// batches splits records into IngestRequests of up to n records of one
// side each.
func batches(id *vennv1.RunId, records []oracle.Record, n int) []*vennv1.IngestRequest {
	var out []*vennv1.IngestRequest
	for start := 0; start < len(records); {
		end := start + 1
		for end < len(records) && end-start < n && records[end].Side == records[start].Side {
			end++
		}
		out = append(out, batch(id, records[start].Side, records[start:end]...))
		start = end
	}
	return out
}

// ingest sends msgs over one Ingest stream and returns its status.
func (a *testApp) ingest(ctx context.Context, msgs ...*vennv1.IngestRequest) error {
	stream, err := a.client.Ingest(ctx)
	if err != nil {
		return err
	}
	for _, m := range msgs {
		if err := stream.Send(m); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
	}
	_, err = stream.CloseAndRecv()
	return err
}

// classify returns the results of req, as classifyReport does.
func (a *testApp) classify(ctx context.Context, req *vennv1.ClassifyRequest) ([]*vennv1.ClassifyResult, error) {
	out, _, err := a.classifyReport(ctx, req)
	return out, err
}

// errReport is a Classify whose report is missing or misplaced.
var errReport = errors.New("misplaced report")

// classifyReport returns the results and the report of req, and checks
// where the report is: a Classify that ends OK ends with a message that
// carries its report and no results, and no other message carries one. It
// returns an error wrapping errReport if not.
func (a *testApp) classifyReport(ctx context.Context, req *vennv1.ClassifyRequest) ([]*vennv1.ClassifyResult, *vennv1.ClassifyReport, error) {
	stream, err := a.client.Classify(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	var out []*vennv1.ClassifyResult
	var report *vennv1.ClassifyReport
	for {
		resp, err := stream.Recv()
		switch {
		case errors.Is(err, io.EOF) && report == nil:
			return out, nil, fmt.Errorf("%w: the Classify ended OK without a report", errReport)
		case errors.Is(err, io.EOF):
			return out, report, nil
		case err != nil && report != nil:
			return out, nil, fmt.Errorf("%w: the Classify sent a report, then failed: %w", errReport, err)
		case err != nil:
			return out, nil, err
		case report != nil:
			return out, nil, fmt.Errorf("%w: a message after the report", errReport)
		case resp.GetReport() != nil && len(resp.GetResults()) > 0:
			return out, nil, fmt.Errorf("%w: the report came with %d results", errReport, len(resp.GetResults()))
		}
		report = resp.GetReport()
		out = append(out, resp.GetResults()...)
	}
}

// wantErr checks err's code and, unless reason is UNSPECIFIED, its
// ErrorDetail reason.
func wantErr(t *testing.T, what string, err error, code codes.Code, reason vennv1.ErrorReason) {
	t.Helper()
	st := status.Convert(err)
	var got *vennv1.ErrorDetail
	for _, d := range st.Details() {
		if re, ok := d.(*vennv1.ErrorDetail); ok {
			got = re
		}
	}
	if st.Code() != code || got.GetReason() != reason {
		t.Errorf("%s: %v with reason %v, want %v with %v", what, err, got.GetReason(), code, reason)
	}
	if reason != vennv1.ErrorReason_ERROR_REASON_UNSPECIFIED && got.GetDetail() == "" {
		t.Errorf("%s: ErrorDetail has no detail", what)
	}
}

// testRecords returns records with duplicates on both sides, one-sided
// keys and empty keys.
func testRecords(n int) []oracle.Record {
	var out []oracle.Record
	for i := range n {
		side := oracle.Side(i % 3 % 2)
		key := fmt.Appendf(nil, "key-%d", i%(n/3+1))
		if i%11 == 0 {
			key = nil
		}
		out = append(out, oracle.Record{Side: side, Key: key, Value: fmt.Appendf(nil, "value-%d", i)})
	}
	return out
}

// grow counts a size of n bytes in classes, by log2 size class: class 0
// is 0 bytes, and class i is 2^(i-1) up to 2^i - 1.
func grow(classes *[]uint64, n int) {
	c := 0
	for ; n > 0; n >>= 1 {
		c++
	}
	for len(*classes) <= c {
		*classes = append(*classes, 0)
	}
	(*classes)[c]++
}

func TestAPI_lifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, map[string]string{
			"HOSTNAME":              "venn-0",
			"VENN_JOIN_PARALLELISM": "3",
			"VENN_MAX_RUNS":         "5",
			"VENN_SPILL_CODEC":      "s2",
		})
		defer a.stop(t)
		ctx := t.Context()
		id := a.create(t)
		if _, err := os.Stat(a.runDir(id)); err != nil {
			t.Fatalf("run directory: %v", err)
		}

		records := testRecords(3000)
		msgs := batches(id, records, 50)
		errs := make(chan error, 2)
		go func() { errs <- a.ingest(ctx, msgs[:len(msgs)/2]...) }()
		go func() { errs <- a.ingest(ctx, msgs[len(msgs)/2:]...) }()
		for range 2 {
			if err := <-errs; err != nil {
				t.Fatalf("Ingest: %v", err)
			}
		}

		var want vennv1.SealRunResponse
		want.Left, want.Right, want.CommittedIngests = &vennv1.SideTotals{}, &vennv1.SideTotals{}, 2
		// The algorithm every Classify uses: the one CreateRun named, which
		// never falls back.
		want.JoinAlgorithm = sortMerge()
		shape := &vennv1.DataShape{Left: &vennv1.SideShape{}, Right: &vennv1.SideShape{}, Streams: 2}
		for _, r := range records {
			st, ss := want.Left, shape.Left
			if r.Side == oracle.Right {
				st, ss = want.Right, shape.Right
			}
			st.Records++
			if len(r.Key) == 0 {
				st.EmptyKeyRecords++
			}
			ss.Records++
			ss.KeyBytes += uint64(len(r.Key))
			ss.ValueBytes += uint64(len(r.Value))
			grow(&ss.KeySizes, len(r.Key))
			grow(&ss.ValueSizes, len(r.Value))
		}
		// Order breaks are counted per stream and side.
		for _, stream := range [][]*vennv1.IngestRequest{msgs[:len(msgs)/2], msgs[len(msgs)/2:]} {
			var last [2][]byte
			var seen [2]bool
			for _, m := range stream {
				side, ss := 0, shape.Left
				if m.GetRight() != nil {
					side, ss = 1, shape.Right
				}
				for _, r := range append(m.GetLeft().GetRecords(), m.GetRight().GetRecords()...) {
					if seen[side] && string(r.GetKey()) < string(last[side]) {
						ss.OrderBreaks++
					}
					last[side], seen[side] = r.GetKey(), true
				}
			}
		}
		keyShape(t, shape, records)
		// The sidecar's settings: the budget is 70% of the cgroup's limit.
		sidecar := &vennv1.Sidecar{
			Id:                "venn-0",
			MemoryBudgetBytes: testCgroupLimit * 7 / 10,
			DiskLimitBytes:    1 << 30,
			JoinParallelism:   3,
			MaxRuns:           5,
			SpillCodec:        "s2",
		}
		dir := dataDirOf(t, a.env.env["VENN_DATA_DIR"])
		sidecar.DataDirFsType, sidecar.DataDirDirectIo = dir.FSType, dir.DirectIO
		var first *vennv1.SealRunResponse
		for i := range 2 {
			sealed, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
			if err != nil {
				t.Fatal(err)
			}
			report := sealed.GetReport()
			totals := proto.CloneOf(sealed)
			totals.Report = nil
			if !proto.Equal(totals, &want) {
				t.Errorf("Seal %d = %v, want %v", i+1, totals, &want)
			}
			// How the two streams interleaved is up to the scheduler.
			data := proto.CloneOf(report.GetData())
			if m := data.GetStreamsMaxConcurrent(); m < 1 || m > 2 {
				t.Errorf("Seal %d: %d streams open at once, want 1 or 2", i+1, m)
			}
			if o := data.GetSidesOverlap(); o < 0 || o > 1 {
				t.Errorf("Seal %d: sides_overlap %v, want a share", i+1, o)
			}
			data.StreamsMaxConcurrent, data.SidesOverlap = 0, 0
			if !proto.Equal(data, shape) {
				t.Errorf("Seal %d: report's data %v, want %v", i+1, data, shape)
			}
			if !proto.Equal(report.GetSidecar(), sidecar) {
				t.Errorf("Seal %d: report's sidecar %v, want %v", i+1, report.GetSidecar(), sidecar)
			}
			if report.GetIngest() == nil || report.GetSeal() == nil {
				t.Errorf("Seal %d: report's ingest %v and seal %v, want both", i+1, report.GetIngest(), report.GetSeal())
			}
			if len(report.GetNeedBytes()) != 5 {
				t.Errorf("Seal %d: report's need_bytes %v, want 5 keys", i+1, report.GetNeedBytes())
			}
			for _, k := range []string{"sort_merge", "hash", "grace_64", "grace_256", "grace_1024"} {
				if _, ok := report.GetNeedBytes()[k]; !ok {
					t.Errorf("Seal %d: report's need_bytes %v, want %s", i+1, report.GetNeedBytes(), k)
				}
			}
			if first == nil {
				first = sealed
			} else if !proto.Equal(sealed, first) {
				t.Errorf("Seal %d = %v, want the first's %v", i+1, sealed, first)
			}
		}

		expected := oracle.Classify(records)
		for i := range 2 {
			got, report, err := a.classifyReport(ctx, &vennv1.ClassifyRequest{RunId: id})
			if err != nil {
				t.Fatalf("Classify %d: %v", i+1, err)
			}
			if d := oracle.Diff(expected, got); d != "" {
				t.Errorf("Classify %d: %s", i+1, d)
			}
			if w := report.GetWorkers(); w < 1 || w > 3 {
				t.Errorf("Classify %d: report's workers %d, want 1 to VENN_JOIN_PARALLELISM's 3", i+1, w)
			}
			if report.GetUsage() == nil {
				t.Errorf("Classify %d: report has no usage", i+1)
			}
		}

		if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(a.runDir(id)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("run directory after DeleteRun: %v", err)
		}
		_, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		wantErr(t, "Seal after DeleteRun", err, codes.NotFound, vennv1.ErrorReason_ERROR_REASON_RUN_NOT_FOUND)
		if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: id}); err != nil {
			t.Errorf("DeleteRun again: %v", err)
		}
	})
}

func TestAPI_states_filter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, nil)
		defer a.stop(t)
		id := a.create(t)
		records := testRecords(500)
		if err := a.ingest(t.Context(), batches(id, records, 40)...); err != nil {
			t.Fatal(err)
		}
		if _, err := a.client.SealRun(t.Context(), &vennv1.SealRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		breaks := []vennv1.Region{vennv1.Region_REGION_LEFT_ONLY, vennv1.Region_REGION_RIGHT_ONLY}
		got, err := a.classify(t.Context(), &vennv1.ClassifyRequest{RunId: id, Regions: breaks})
		if err != nil {
			t.Fatalf("a filtered Classify must still end OK: %v", err)
		}
		if d := oracle.Diff(oracle.Filter(oracle.Classify(records), breaks...), got); d != "" {
			t.Error(d)
		}
		_, err = a.classify(t.Context(), &vennv1.ClassifyRequest{RunId: id, Regions: []vennv1.Region{vennv1.Region_REGION_UNSPECIFIED}})
		wantErr(t, "Classify of UNSPECIFIED", err, codes.InvalidArgument, vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
		_, err = a.classify(t.Context(), &vennv1.ClassifyRequest{RunId: id, Regions: []vennv1.Region{7}})
		wantErr(t, "Classify of an unknown region", err, codes.InvalidArgument, vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
	})
}

func TestAPI_errors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, map[string]string{"VENN_MAX_RUNS": "2"})
		defer a.stop(t)
		ctx := t.Context()
		const (
			invalid  = vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST
			notFound = vennv1.ErrorReason_ERROR_REASON_RUN_NOT_FOUND
			wrong    = vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE
			failed   = vennv1.ErrorReason_ERROR_REASON_RUN_FAILED
		)
		rec := oracle.Record{Key: []byte("k"), Value: []byte("v")}

		id := a.create(t)
		for _, bad := range []*vennv1.RunId{nil, {Value: "not-a-uuid"}, {Value: fmt.Sprintf("%X", id.GetValue())}} {
			_, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: bad})
			wantErr(t, fmt.Sprintf("SealRun(%q)", bad.GetValue()), err, codes.InvalidArgument, invalid)
			_, err = a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: bad})
			wantErr(t, fmt.Sprintf("DeleteRun(%q)", bad.GetValue()), err, codes.InvalidArgument, invalid)
			_, err = a.classify(ctx, &vennv1.ClassifyRequest{RunId: bad})
			wantErr(t, fmt.Sprintf("Classify(%q)", bad.GetValue()), err, codes.InvalidArgument, invalid)
			err = a.ingest(ctx, batch(bad, oracle.Left, rec))
			wantErr(t, fmt.Sprintf("Ingest(%q)", bad.GetValue()), err, codes.InvalidArgument, invalid)
		}
		unknown := &vennv1.RunId{Value: "019a7a3e-5c4b-7d2e-8f10-3b6c9e2a4d51"}
		_, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: unknown})
		wantErr(t, "SealRun of an unknown run", err, codes.NotFound, notFound)
		err = a.ingest(ctx, batch(unknown, oracle.Left, rec))
		wantErr(t, "Ingest to an unknown run", err, codes.NotFound, notFound)
		_, err = a.classify(ctx, &vennv1.ClassifyRequest{RunId: unknown})
		wantErr(t, "Classify of an unknown run", err, codes.NotFound, notFound)

		err = a.ingest(ctx, &vennv1.IngestRequest{RunId: id})
		wantErr(t, "Ingest with no batch", err, codes.InvalidArgument, invalid)
		_, err = a.classify(ctx, &vennv1.ClassifyRequest{RunId: id})
		wantErr(t, "Classify before Seal", err, codes.FailedPrecondition, wrong)

		// A stream that is open, with its first message received, holds the
		// Seal off.
		stream, err := a.client.Ingest(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(batch(id, oracle.Left, rec)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		_, err = a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		wantErr(t, "SealRun with a stream open", err, codes.FailedPrecondition, vennv1.ErrorReason_ERROR_REASON_INGEST_IN_PROGRESS)
		if _, err := stream.CloseAndRecv(); err != nil {
			t.Fatal(err)
		}
		if _, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		err = a.ingest(ctx, batch(id, oracle.Left, rec))
		wantErr(t, "Ingest after Seal", err, codes.FailedPrecondition, wrong)

		other := a.create(t)
		_, err = a.client.CreateRun(ctx, createRequest())
		wantErr(t, "a third CreateRun", err, codes.ResourceExhausted, vennv1.ErrorReason_ERROR_REASON_TOO_MANY_RUNS)

		err = a.ingest(ctx, batch(other, oracle.Left, rec), batch(id, oracle.Right, rec))
		wantErr(t, "Ingest naming two runs", err, codes.InvalidArgument, invalid)
		_, err = a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: other})
		wantErr(t, "SealRun of the failed run", err, codes.FailedPrecondition, failed)
		_, err = a.classify(ctx, &vennv1.ClassifyRequest{RunId: other})
		wantErr(t, "Classify of the failed run", err, codes.FailedPrecondition, failed)
		err = a.ingest(ctx, batch(other, oracle.Left, rec))
		wantErr(t, "Ingest to the failed run", err, codes.FailedPrecondition, failed)
		if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: other}); err != nil {
			t.Errorf("DeleteRun of the failed run: %v", err)
		}
		if _, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id}); err != nil {
			t.Errorf("the run the stream named second must be unaffected: %v", err)
		}
	})
}

// joinAlgorithm returns the JoinAlgorithm b holds, unknown fields and all,
// as a client newer than the sidecar would send it.
func joinAlgorithm(t *testing.T, b []byte) *vennv1.JoinAlgorithm {
	t.Helper()
	var ja vennv1.JoinAlgorithm
	if err := proto.Unmarshal(b, &ja); err != nil {
		t.Fatal(err)
	}
	return &ja
}

func TestAPI_CreateRun_names_the_algorithm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, map[string]string{"VENN_MAX_RUNS": "1"})
		defer a.stop(t)
		ctx := t.Context()

		// Member 3 of the oneof, an algorithm this sidecar doesn't have.
		var other []byte
		other = protowire.AppendTag(other, 3, protowire.BytesType)
		other = protowire.AppendBytes(other, nil)
		// sort_merge's settings carrying field 7, a setting this sidecar
		// doesn't know.
		var setting []byte
		setting = protowire.AppendTag(setting, 7, protowire.VarintType)
		setting = protowire.AppendVarint(setting, 3)
		var unknownSetting []byte
		unknownSetting = protowire.AppendTag(unknownSetting, 1, protowire.BytesType)
		unknownSetting = protowire.AppendBytes(unknownSetting, setting)

		for _, c := range []struct {
			what string
			req  *vennv1.CreateRunRequest
			want []string // in the detail
		}{
			{"no algorithm", &vennv1.CreateRunRequest{}, []string{"hash", "sort_merge"}},
			{"an empty JoinAlgorithm", &vennv1.CreateRunRequest{JoinAlgorithm: &vennv1.JoinAlgorithm{}}, []string{"hash", "sort_merge"}},
			{"an unknown oneof member", &vennv1.CreateRunRequest{JoinAlgorithm: joinAlgorithm(t, other)}, []string{"3", "hash", "sort_merge"}},
			{"hash's memory_percent above 75", &vennv1.CreateRunRequest{JoinAlgorithm: hashWith(76)}, []string{"hash", "memory_percent"}},
			{"a setting the sidecar doesn't know", &vennv1.CreateRunRequest{JoinAlgorithm: joinAlgorithm(t, unknownSetting)}, []string{"sort_merge", "field 7"}},
		} {
			_, err := a.client.CreateRun(ctx, c.req)
			wantErr(t, "CreateRun with "+c.what, err, codes.InvalidArgument, vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
			detail := status.Convert(err).Message()
			for _, w := range c.want {
				if !strings.Contains(detail, w) {
					t.Errorf("CreateRun with %s: detail %q, want it to name %q", c.what, detail, w)
				}
			}
		}

		// Nothing was created: VENN_MAX_RUNS of 1 leaves room for this one.
		resp, err := a.client.CreateRun(ctx, &vennv1.CreateRunRequest{JoinAlgorithm: &vennv1.JoinAlgorithm{
			Algorithm: &vennv1.JoinAlgorithm_SortMerge{},
		}})
		if err != nil {
			t.Fatalf("CreateRun after the refused ones: %v", err)
		}
		if got := resp.GetJoinAlgorithm(); !proto.Equal(got, sortMerge()) || got.GetSortMerge() == nil {
			t.Errorf("CreateRun's join_algorithm %v, want sort_merge's settings resolved", got)
		}
		id := resp.GetRunId()
		if err := a.ingest(ctx, batches(id, testRecords(30), 10)...); err != nil {
			t.Fatal(err)
		}
		sealed, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(sealed.GetJoinAlgorithm(), resp.GetJoinAlgorithm()) || sealed.GetFallback() != nil {
			t.Errorf("SealRun's join_algorithm %v and fallback %v, want CreateRun's %v and none",
				sealed.GetJoinAlgorithm(), sealed.GetFallback(), resp.GetJoinAlgorithm())
		}
	})
}

// hashWith names hash with a memory_percent of pct, as a client does.
func hashWith(pct uint32) *vennv1.JoinAlgorithm {
	return &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_Hash{Hash: &vennv1.Hash{MemoryPercent: pct}}}
}

// TestAPI_CreateRun_accepts_hash creates runs of hash with its settings
// unset, 0, 1 and 75: CreateRun reports them resolved, memory_percent 50
// for the default, and so does SealRun, without a fallback; and the run
// joins like the oracle.
func TestAPI_CreateRun_accepts_hash(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, nil)
		defer a.stop(t)
		ctx := t.Context()
		records := testRecords(300)
		for _, c := range []struct {
			what string
			h    *vennv1.Hash
			want uint32
		}{
			{"unset settings", nil, 50},
			{"0", &vennv1.Hash{}, 50},
			{"1", &vennv1.Hash{MemoryPercent: 1}, 1},
			{"75", &vennv1.Hash{MemoryPercent: 75}, 75},
		} {
			resp, err := a.client.CreateRun(ctx, &vennv1.CreateRunRequest{JoinAlgorithm: &vennv1.JoinAlgorithm{
				Algorithm: &vennv1.JoinAlgorithm_Hash{Hash: c.h},
			}})
			if err != nil {
				t.Fatalf("CreateRun of hash with memory_percent %s: %v", c.what, err)
			}
			want := hashWith(c.want)
			if got := resp.GetJoinAlgorithm(); !proto.Equal(got, want) || got.GetHash() == nil {
				t.Errorf("CreateRun of hash with memory_percent %s reports %v, want %v", c.what, got, want)
			}
			id := resp.GetRunId()
			if err := a.ingest(ctx, batches(id, records, 10)...); err != nil {
				t.Fatal(err)
			}
			sealed, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(sealed.GetJoinAlgorithm(), want) || sealed.GetFallback() != nil {
				t.Errorf("SealRun of hash with memory_percent %s reports %v and fallback %v, want %v and none",
					c.what, sealed.GetJoinAlgorithm(), sealed.GetFallback(), want)
			}
			got, err := a.classify(ctx, &vennv1.ClassifyRequest{RunId: id})
			if err != nil {
				t.Fatal(err)
			}
			if d := oracle.DiffOrdered(oracle.Classify(records), got); d != "" {
				t.Errorf("hash with memory_percent %s: %s", c.what, d)
			}
			if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: id}); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// TestAPI_CreateRun_reports_max_join_files creates runs with sort_merge's
// max_join_files unset, 0 and set: CreateRun and SealRun report the value
// resolved, 0 for the default.
func TestAPI_CreateRun_reports_max_join_files(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, nil)
		defer a.stop(t)
		ctx := t.Context()
		for _, c := range []struct {
			what string
			sm   *vennv1.SortMerge
			want uint32
		}{
			{"unset settings", nil, 0},
			{"0", &vennv1.SortMerge{}, 0},
			{"1", &vennv1.SortMerge{MaxJoinFiles: 1}, 1},
			{"64", &vennv1.SortMerge{MaxJoinFiles: 64}, 64},
		} {
			resp, err := a.client.CreateRun(ctx, &vennv1.CreateRunRequest{JoinAlgorithm: &vennv1.JoinAlgorithm{
				Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: c.sm},
			}})
			if err != nil {
				t.Fatalf("CreateRun with max_join_files %s: %v", c.what, err)
			}
			want := &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: &vennv1.SortMerge{MaxJoinFiles: c.want}}}
			if got := resp.GetJoinAlgorithm(); !proto.Equal(got, want) || got.GetSortMerge() == nil {
				t.Errorf("CreateRun with max_join_files %s reports %v, want %v", c.what, got, want)
			}
			id := resp.GetRunId()
			if err := a.ingest(ctx, batches(id, testRecords(30), 10)...); err != nil {
				t.Fatal(err)
			}
			sealed, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(sealed.GetJoinAlgorithm(), want) {
				t.Errorf("SealRun with max_join_files %s reports %v, want %v", c.what, sealed.GetJoinAlgorithm(), want)
			}
			if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: id}); err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestAPI_CreateRun_workload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, map[string]string{"VENN_MAX_RUNS": "1"})
		defer a.stop(t)
		ctx := t.Context()

		for _, label := range []string{strings.Repeat("a", 33), "card settlement", "payments/eu", "r\xc3\xa9gl\xc3\xa9s"} {
			_, err := a.client.CreateRun(ctx, &vennv1.CreateRunRequest{JoinAlgorithm: sortMerge(), Workload: label})
			wantErr(t, fmt.Sprintf("CreateRun with workload %q", label), err, codes.InvalidArgument, vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
			if detail := status.Convert(err).Message(); !strings.Contains(detail, "workload") {
				t.Errorf("CreateRun with workload %q: detail %q, want it to name the field", label, detail)
			}
		}

		// Nothing was created: VENN_MAX_RUNS of 1 leaves room for this one,
		// at the longest a label can be.
		if _, err := a.client.CreateRun(ctx, &vennv1.CreateRunRequest{JoinAlgorithm: sortMerge(), Workload: strings.Repeat("a", 32)}); err != nil {
			t.Fatalf("CreateRun with a 32-byte workload: %v", err)
		}
	})
}

func TestAPI_CLASSIFY_IN_PROGRESS(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, nil)
		defer a.stop(t)
		ctx := t.Context()
		id := a.create(t)
		var records []oracle.Record
		for i := range 8000 {
			records = append(records, oracle.Record{Key: fmt.Appendf(nil, "%d", i), Value: make([]byte, 1000)})
		}
		if err := a.ingest(ctx, batches(id, records, 500)...); err != nil {
			t.Fatal(err)
		}
		if _, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		jctx, cancel := context.WithCancel(ctx)
		first, err := a.client.Classify(jctx, &vennv1.ClassifyRequest{RunId: id})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := first.Recv(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		_, err = a.classify(ctx, &vennv1.ClassifyRequest{RunId: id})
		wantErr(t, "a second Classify", err, codes.FailedPrecondition, vennv1.ErrorReason_ERROR_REASON_CLASSIFY_IN_PROGRESS)
		cancel()
		synctest.Wait()
		got, err := a.classify(ctx, &vennv1.ClassifyRequest{RunId: id})
		if err != nil {
			t.Fatalf("a Classify after the first was cancelled: %v", err)
		}
		if len(got) != len(records) {
			t.Errorf("Classify returned %d results, want %d", len(got), len(records))
		}
	})
}

func TestAPI_ingest_failures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, nil)
		defer a.stop(t)
		ctx := t.Context()
		rec := oracle.Record{Key: []byte("k"), Value: []byte("v")}

		// Cancelled after a batch was accepted: the run fails.
		id := a.create(t)
		sctx, cancel := context.WithCancel(ctx)
		stream, err := a.client.Ingest(sctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(batch(id, oracle.Left, rec)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		cancel()
		synctest.Wait()
		_, err = a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		wantErr(t, "SealRun after a cancelled stream", err, codes.FailedPrecondition, vennv1.ErrorReason_ERROR_REASON_RUN_FAILED)
		if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(a.runDir(id)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("run directory after DeleteRun: %v", err)
		}

		// Rejected before any record: the run stays OPEN.
		id = a.create(t)
		err = a.ingest(ctx, &vennv1.IngestRequest{RunId: id})
		wantErr(t, "Ingest with no batch", err, codes.InvalidArgument, vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
		if err := a.ingest(ctx); err != nil {
			t.Errorf("an empty Ingest stream: %v", err)
		}
		sealed, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		if err != nil {
			t.Fatalf("SealRun after rejected streams: %v", err)
		}
		if sealed.GetCommittedIngests() != 0 || sealed.GetLeft().GetRecords() != 0 {
			t.Errorf("Seal = %v, want nothing committed", sealed)
		}
	})
}

func TestAPI_DeleteRun_aborts_streams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, nil)
		defer a.stop(t)
		ctx := t.Context()

		// An idle Ingest stream, waiting for its next message.
		id := a.create(t)
		stream, err := a.client.Ingest(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(batch(id, oracle.Left, oracle.Record{Key: []byte("k")})); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		_, err = stream.CloseAndRecv()
		wantErr(t, "the idle Ingest stream", err, codes.Aborted, vennv1.ErrorReason_ERROR_REASON_UNSPECIFIED)

		// An active Classify, blocked on flow control.
		id = a.create(t)
		var records []oracle.Record
		for i := range 8000 {
			records = append(records, oracle.Record{Side: oracle.Side(i % 2), Key: fmt.Appendf(nil, "%d", i/2), Value: make([]byte, 1000)})
		}
		if err := a.ingest(ctx, batches(id, records, 500)...); err != nil {
			t.Fatal(err)
		}
		if _, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		classify, err := a.client.Classify(ctx, &vennv1.ClassifyRequest{RunId: id})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := classify.Recv(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		for err == nil {
			_, err = classify.Recv()
		}
		wantErr(t, "the active Classify", err, codes.Aborted, vennv1.ErrorReason_ERROR_REASON_UNSPECIFIED)
	})
}

func TestAPI_memory_exhausted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Room for a run's key sample and a stream's counters, about 105
		// KiB, and a little more.
		a := startApp(t, map[string]string{"VENN_MEMORY_LIMIT_BYTES": "256KiB"})
		defer a.stop(t)
		ctx := t.Context()
		id := a.create(t)
		err := a.ingest(ctx, batch(id, oracle.Left, oracle.Record{Key: []byte("k"), Value: make([]byte, 300<<10)}))
		wantErr(t, "Ingest of a message larger than the budget", err, codes.ResourceExhausted, vennv1.ErrorReason_ERROR_REASON_MEMORY_EXHAUSTED)
		if _, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id}); err != nil {
			t.Errorf("a message rejected before any record must leave the run OPEN: %v", err)
		}

		// A record that doesn't fit next to its message, even with every
		// buffer spilled, fails the stream after a record was accepted.
		id = a.create(t)
		big := batch(id, oracle.Left, oracle.Record{Key: []byte("a")}, oracle.Record{Key: []byte("b"), Value: make([]byte, 96<<10)})
		err = a.ingest(ctx, big)
		wantErr(t, "Ingest past the budget", err, codes.ResourceExhausted, vennv1.ErrorReason_ERROR_REASON_MEMORY_EXHAUSTED)
		_, err = a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		wantErr(t, "SealRun once records were accepted", err, codes.FailedPrecondition, vennv1.ErrorReason_ERROR_REASON_RUN_FAILED)
	})
}

// spillFiles counts the run files under dir.
func spillFiles(t *testing.T, dir string) int {
	t.Helper()
	var n int
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && strings.HasSuffix(path, ".run") {
			n++
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestAPI_ingest_past_the_budget_spills(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, map[string]string{"VENN_MEMORY_LIMIT_BYTES": "256KiB", "VENN_OUTPUT_BATCH_BYTES": "4KiB", "VENN_JOIN_PARALLELISM": "1"})
		defer a.stop(t)
		ctx := t.Context()
		id := a.create(t)
		var records []oracle.Record
		for i := range 200 {
			records = append(records, oracle.Record{Side: oracle.Side(i / 10 % 2), Key: fmt.Appendf(nil, "%d", i%60), Value: make([]byte, 2<<10)})
		}
		if err := a.ingest(ctx, batches(id, records, 4)...); err != nil {
			t.Fatalf("Ingest of 400 KiB with a 256 KiB budget: %v", err)
		}
		if n := spillFiles(t, a.runDir(id)); n == 0 {
			t.Fatal("no spill files after ingesting past the budget")
		}
		if _, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		got, err := a.classify(ctx, &vennv1.ClassifyRequest{RunId: id})
		if err != nil {
			t.Fatalf("Classify: %v", err)
		}
		if d := oracle.Diff(oracle.Classify(records), got); d != "" {
			t.Error(d)
		}
		if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(a.runDir(id)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("run directory after DeleteRun: %v", err)
		}
	})
}

func TestAPI_disk_exhausted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, map[string]string{"VENN_MEMORY_LIMIT_BYTES": "256KiB", "VENN_DISK_LIMIT_BYTES": "128KiB"})
		defer a.stop(t)
		ctx := t.Context()
		id := a.create(t)
		var records []oracle.Record
		for i := range 200 {
			records = append(records, oracle.Record{Key: fmt.Appendf(nil, "%d", i), Value: make([]byte, 2<<10)})
		}
		err := a.ingest(ctx, batches(id, records, 4)...)
		wantErr(t, "Ingest of 400 KiB with 128 KiB of disk", err, codes.ResourceExhausted, vennv1.ErrorReason_ERROR_REASON_DISK_EXHAUSTED)
		_, err = a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		wantErr(t, "SealRun of the run", err, codes.FailedPrecondition, vennv1.ErrorReason_ERROR_REASON_RUN_FAILED)
		if _, err := a.client.DeleteRun(ctx, &vennv1.DeleteRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(a.runDir(id)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("run directory after DeleteRun: %v", err)
		}

		// Deleting the run freed its disk.
		id = a.create(t)
		if err := a.ingest(ctx, batches(id, records[:50], 4)...); err != nil {
			t.Fatalf("Ingest of 100 KiB after the Delete: %v", err)
		}
	})
}

func TestAPI_hot_key(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, map[string]string{"VENN_MAX_MATCH_BYTES": "1KiB"})
		defer a.stop(t)
		ctx := t.Context()
		id := a.create(t)
		records := testRecords(30)
		for i := range 21 {
			records = append(records, oracle.Record{Side: oracle.Side(min(i, 1)), Key: []byte("N/A"), Value: make([]byte, 50)})
		}
		if err := a.ingest(ctx, batches(id, records, 3)...); err != nil {
			t.Fatal(err)
		}
		sealed, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		if err != nil {
			t.Fatal(err)
		}
		for range 2 { // a retry fails the same way
			_, err := a.classify(ctx, &vennv1.ClassifyRequest{RunId: id})
			wantErr(t, "Classify of a key whose Match exceeds 1 KiB", err, codes.ResourceExhausted, vennv1.ErrorReason_ERROR_REASON_HOT_KEY)
			var hot *vennv1.HotKey
			for _, d := range status.Convert(err).Details() {
				if re, ok := d.(*vennv1.ErrorDetail); ok {
					hot = re.GetHotKey()
				}
			}
			if want := (&vennv1.HotKey{Key: []byte("N/A"), LeftRecords: 1, RightRecords: 20}); !proto.Equal(hot, want) {
				t.Errorf("HotKey %v, want %v", hot, want)
			}
		}
		again, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		if err != nil || !proto.Equal(again, sealed) {
			t.Errorf("SealRun after HOT_KEY: %v, %v; want the run still SEALED with %v", again, err, sealed)
		}
	})
}

// TestAPI_reports_read_back_from_the_log reads the reports back from the
// records the sidecar writes to stdout, through its own telemetry, as a
// reader of its logs would.
func TestAPI_reports_read_back_from_the_log(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newTestEnv(t)
		p, exit := humustest.Start(t, initForTest(e.cgroup),
			humustest.WithApp(humus.WithHost(e.host.Host()), humus.WithTelemetry(Telemetry)),
			humustest.WithEnv(e.with(map[string]string{"VENN_LISTEN": ":7443", "HOSTNAME": "venn-0"})),
		)
		synctest.Wait()
		a := &testApp{env: e, client: vennv1.NewVennClient(grpcservertest.NewClient(t, e.host, "localhost:7443", e.ca.Pool()))}
		ctx := t.Context()
		id := a.create(t)
		if err := a.ingest(ctx, batches(id, testRecords(600), 50)...); err != nil {
			t.Fatal(err)
		}
		sealed, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		if err != nil {
			t.Fatal(err)
		}
		_, classified, err := a.classifyReport(ctx, &vennv1.ClassifyRequest{RunId: id})
		if err != nil {
			t.Fatal(err)
		}
		p.Signal(syscall.SIGTERM)
		if st := <-exit; st.Code() != 0 {
			t.Fatalf("exit %d: %v", st.Code(), st.Cause())
		}

		records := map[string]map[string]any{}
		dec := json.NewDecoder(strings.NewReader(p.Stdout()))
		dec.UseNumber()
		for {
			var rec struct {
				Body       string         `json:"body"`
				Attributes map[string]any `json:"attributes"`
			}
			if err := dec.Decode(&rec); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatalf("stdout is not JSON: %v", err)
			}
			if rec.Attributes["venn.run_id"] == id.GetValue() {
				records[rec.Body] = rec.Attributes
			}
		}
		if c := records["run created"]; c == nil || c["venn.join.algorithm"] != "sort_merge" {
			t.Errorf("run created record %v, want one naming the algorithm", c)
		} else {
			// The settings resolved, as CreateRunResponse returned them.
			b, _ := c["venn.join.settings"].(string)
			var got vennv1.JoinAlgorithm
			if err := protojson.Unmarshal([]byte(b), &got); err != nil || !proto.Equal(&got, sortMerge()) || got.GetSortMerge() == nil {
				t.Errorf("run created: venn.join.settings %q read back %v, %v; want sort_merge with its defaults", b, &got, err)
			}
		}
		for _, c := range []struct {
			msg  string
			got  proto.Message
			want proto.Message
		}{
			{"run sealed", &vennv1.SealReport{}, sealed.GetReport()},
			{"classify finished", &vennv1.ClassifyReport{}, classified},
		} {
			attrs := records[c.msg]
			if attrs == nil {
				t.Errorf("no %s record", c.msg)
				continue
			}
			if attrs["venn.join.algorithm"] != "sort_merge" || attrs["venn.join.fallback"] != false {
				t.Errorf("%s: %v, want the algorithm and venn.join.fallback false", c.msg, attrs)
			}
			b, err := json.Marshal(attrs["venn.report"])
			if err != nil {
				t.Fatal(err)
			}
			if err := protojson.Unmarshal(b, c.got); err != nil {
				t.Errorf("%s: read venn.report %s: %v", c.msg, b, err)
			} else if !proto.Equal(c.got, c.want) {
				t.Errorf("%s: venn.report read back %v, want %v", c.msg, c.got, c.want)
			}
		}
	})
}

// keyShape sets shape's figures of the key sample and the hash ranges,
// counted directly from records: fewer distinct keys than the sample holds,
// so the sample's figures are exact.
func keyShape(t *testing.T, shape *vennv1.DataShape, records []oracle.Record) {
	t.Helper()
	type counts struct{ records [2]uint64 }
	keys := map[string]*counts{}
	sides := [2]*vennv1.SideShape{shape.Left, shape.Right}
	var parts [2][1024]uint64
	for _, r := range records {
		parts[r.Side][record.Hash(r.Key)>>54] += uint64(len(r.Key) + len(r.Value))
		if len(r.Key) == 0 {
			continue
		}
		if keys[string(r.Key)] == nil {
			keys[string(r.Key)] = &counts{}
		}
		keys[string(r.Key)].records[r.Side]++
	}
	if len(keys) > measure.SampleKeys {
		t.Fatalf("%d distinct keys: more than the sample holds", len(keys))
	}
	var total [2]uint64
	var on [2]int
	for _, c := range keys {
		switch {
		case c.records[1] == 0:
			shape.KeysLeftOnly++
		case c.records[0] == 0:
			shape.KeysRightOnly++
		default:
			shape.KeysBoth++
		}
		for s, n := range c.records {
			if n > 0 {
				total[s] += n
				on[s]++
				sides[s].RecordsPerKeyMax = max(sides[s].RecordsPerKeyMax, n)
			}
		}
	}
	for s, ss := range sides {
		if on[s] > 0 {
			ss.RecordsPerKeyMean = float64(total[s]) / float64(on[s])
		}
		var bytes uint64
		for _, n := range parts[s] {
			bytes += n
		}
		if bytes == 0 {
			continue
		}
		for _, p := range measure.Partitions {
			var most uint64
			for i := range p {
				var n uint64
				for _, b := range parts[s][i*1024/p : (i+1)*1024/p] {
					n += b
				}
				most = max(most, n)
			}
			ss.PartitionSkew = append(ss.PartitionSkew, float64(most)*float64(p)/float64(bytes))
		}
	}
}
