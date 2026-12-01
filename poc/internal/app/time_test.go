package app

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/attribute"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/metrics"
)

// ingestSlowly sends msgs over one Ingest stream, as a client that takes
// pause to make each message after the first, and returns its status.
func (a *testApp) ingestSlowly(ctx context.Context, pause time.Duration, msgs ...*vennv1.IngestRequest) error {
	stream, err := a.client.Ingest(ctx)
	if err != nil {
		return err
	}
	for i, m := range msgs {
		if i > 0 {
			time.Sleep(pause)
		}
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

// TestTime_a_slow_client_at_Ingest sends a run's messages over gRPC in a
// bubble, whose clock moves only when every goroutine waits, from a client
// that takes 2 seconds to make each message after the first. Ingest spends
// that time waiting for the client: its client time is the time between
// the first message and the last, and, on one stream, its wall time.
func TestTime_a_slow_client_at_Ingest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startApp(t, nil)
		ctx := t.Context()
		id := a.create(t)
		msgs := batches(id, testRecords(300), 50)
		if len(msgs) < 3 {
			t.Fatalf("%d messages, want several", len(msgs))
		}
		if err := a.ingestSlowly(ctx, 2*time.Second, msgs...); err != nil {
			t.Fatalf("Ingest: %v", err)
		}
		sealed, err := a.client.SealRun(ctx, &vennv1.SealRunRequest{RunId: id})
		if err != nil {
			t.Fatal(err)
		}
		u := sealed.GetReport().GetIngest()
		want := float64(2 * (len(msgs) - 1))
		if u.GetWallSeconds() != want {
			t.Errorf("ingest wall time %v s, want %v", u.GetWallSeconds(), want)
		}
		for name, v := range u.GetSeconds() {
			if w := map[string]float64{"client": want}[name]; v != w {
				t.Errorf("ingest's %s time %v s, want %v: %v", name, v, w, u.GetSeconds())
			}
		}
		if len(u.GetSeconds()) != metrics.Activities {
			t.Errorf("ingest's seconds %v, want every activity's", u.GetSeconds())
		}

		a.stop(t)
		rm, err := a.tel.Metrics(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		m, ok := find(rm, "venn.time")
		if !ok {
			t.Fatal("venn.time not exported")
		}
		client := []attribute.KeyValue{metrics.PhaseKey.String(metrics.PhaseIngest), metrics.ActivityKey.String("client")}
		if got := value(m, client...); got != want {
			t.Errorf("venn.time{ingest, client} = %v s, want %v", got, want)
		}
		if got := value(m, metrics.PhaseKey.String(metrics.PhaseIngest)); got != want {
			t.Errorf("venn.time{ingest} = %v s, want the client's %v alone", got, want)
		}
	})
}
