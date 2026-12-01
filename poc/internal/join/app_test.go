package join_test

import (
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"syscall"
	"testing"
	"testing/synctest"

	"github.com/z5labs/humus"
	"github.com/z5labs/humus/grpc/grpcserver/grpcservertest"
	"github.com/z5labs/humus/humustest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/app"
	"poc/internal/join"
)

// TestApp_a_dropped_record_ends_the_Classify_INTERNAL runs the App in-process
// and joins with the test hook set. It lives here, in package join_test,
// because the hook is unexported in package join.
func TestApp_a_dropped_record_ends_the_Classify_INTERNAL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ca := humustest.NewCA(t)
		cert := ca.Issue(t, "localhost").TLS()
		key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
		if err != nil {
			t.Fatal(err)
		}
		h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{
			"cert.pem":   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}),
			"key.pem":    pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}),
			"data/.keep": nil,
		}))
		p, exit := humustest.Start(t, app.Init,
			humustest.WithApp(humus.WithHost(h.Host()), humus.WithTelemetry(humustest.NewTelemetry().Builder())),
			humustest.WithEnv(map[string]string{
				"VENN_LISTEN":             ":7443",
				"VENN_TLS_CERT_FILE":      h.Path("cert.pem"),
				"VENN_TLS_KEY_FILE":       h.Path("key.pem"),
				"VENN_DATA_DIR":           h.Path("data"),
				"VENN_MEMORY_LIMIT_BYTES": "64MiB",
				"VENN_DISK_LIMIT_BYTES":   "64MiB",
			}),
		)
		synctest.Wait()
		c := vennv1.NewVennClient(grpcservertest.NewClient(t, h, "localhost:7443", ca.Pool()))
		ctx := t.Context()

		created, err := c.CreateRun(ctx, &vennv1.CreateRunRequest{
			JoinAlgorithm: &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: &vennv1.SortMerge{}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		id := created.GetRunId()
		stream, err := c.Ingest(ctx)
		if err != nil {
			t.Fatal(err)
		}
		records := &vennv1.RecordBatch{Records: []*vennv1.Record{{Key: []byte("a")}, {Key: []byte("b")}}}
		if err := stream.Send(&vennv1.IngestRequest{RunId: id, Batch: &vennv1.IngestRequest_Left{Left: records}}); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.CloseAndRecv(); err != nil {
			t.Fatal(err)
		}
		if _, err := c.SealRun(ctx, &vennv1.SealRunRequest{RunId: id}); err != nil {
			t.Fatal(err)
		}

		join.DropRecord(t)
		js, err := c.Classify(ctx, &vennv1.ClassifyRequest{RunId: id})
		if err != nil {
			t.Fatal(err)
		}
		for err == nil {
			_, err = js.Recv()
		}
		if errors.Is(err, io.EOF) || status.Code(err) != codes.Internal {
			t.Errorf("Classify with a dropped record: %v, want INTERNAL", err)
		}

		p.Signal(syscall.SIGTERM)
		if st := <-exit; st.Code() != 0 {
			t.Errorf("exit %d: %v", st.Code(), st.Cause())
		}
	})
}
