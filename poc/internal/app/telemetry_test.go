package app

import (
	"os"
	"slices"
	"testing"

	"github.com/z5labs/bedrock"
	"github.com/z5labs/humus/telemetry"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

func TestTelemetrySettings(t *testing.T) {
	cases := []struct {
		env     map[string]string
		metrics telemetry.Exporter
		level   log.Severity
	}{
		{nil, telemetry.ExporterNone, log.SeverityInfo},
		{map[string]string{"VENN_METRICS_EXPORTER": "console", "VENN_LOG_LEVEL": "debug"}, telemetry.ExporterConsole, log.SeverityDebug},
		{map[string]string{"VENN_METRICS_EXPORTER": "otlp", "VENN_LOG_LEVEL": "warn"}, telemetry.ExporterOTLP, log.SeverityWarn},
		{map[string]string{"VENN_LOG_LEVEL": "error"}, telemetry.ExporterNone, log.SeverityError},
	}
	for _, c := range cases {
		s, err := telemetrySettings(t.Context(), bedrock.NewStaticEnvironment(c.env))
		if err != nil {
			t.Errorf("%v: %v", c.env, err)
			continue
		}
		if s.ServiceName != "venn-sidecar" || s.Metrics != c.metrics || s.LogLevel != c.level || s.Logs != telemetry.ExporterConsole {
			t.Errorf("%v: service %q, metrics %q, level %v, logs %q; want venn-sidecar, %q, %v, console",
				c.env, s.ServiceName, s.Metrics, s.LogLevel, s.Logs, c.metrics, c.level)
		}
	}
}

func TestTelemetrySettings_rejects_a_bad_value(t *testing.T) {
	for name, value := range map[string]string{
		"VENN_METRICS_EXPORTER": "prometheus",
		"VENN_LOG_LEVEL":        "verbose",
	} {
		_, err := telemetrySettings(t.Context(), bedrock.NewStaticEnvironment(map[string]string{name: value}))
		if got := failedNames(err); !slices.Equal(got, []string{name}) {
			t.Errorf("%s=%s: failed variables = %q, want [%s]: %v", name, value, got, name, err)
		}
	}
}

func TestInstanceID(t *testing.T) {
	env := bedrock.NewStaticEnvironment(map[string]string{"HOSTNAME": "venn-7d9f8-x2bqc"})
	if got := instanceID(env); got != "venn-7d9f8-x2bqc" {
		t.Errorf("instanceID = %q, want HOSTNAME's, the pod's name", got)
	}
	if host, err := os.Hostname(); err == nil {
		if got := instanceID(bedrock.NewStaticEnvironment(nil)); got != host {
			t.Errorf("instanceID without HOSTNAME = %q, want the host's name %q", got, host)
		}
	}

	// Logs and traces have it too: humus builds their resource from the
	// settings' ResourceOptions.
	s, err := telemetrySettings(t.Context(), env)
	if err != nil {
		t.Fatal(err)
	}
	res, err := resource.New(t.Context(), s.ResourceOptions...)
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := res.Set().Value(semconv.ServiceInstanceIDKey); !ok || v.AsString() != "venn-7d9f8-x2bqc" {
		t.Errorf("service.instance.id = %v (%v), want HOSTNAME's", v.Emit(), ok)
	}
}
