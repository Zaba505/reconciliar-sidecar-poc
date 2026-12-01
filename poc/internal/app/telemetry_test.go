package app

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/z5labs/bedrock"
	"github.com/z5labs/humus/telemetry"
	"go.opentelemetry.io/otel/attribute"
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

func TestTelemetrySettings_logs_traces_and_the_collector(t *testing.T) {
	s, err := telemetrySettings(t.Context(), bedrock.NewStaticEnvironment(nil))
	if err != nil {
		t.Fatal(err)
	}
	if s.Logs != telemetry.ExporterConsole || s.Traces != telemetry.ExporterNone || s.OTLP.Endpoint != "localhost:4317" {
		t.Errorf("by default: logs %q, traces %q, endpoint %q; want console, none, localhost:4317", s.Logs, s.Traces, s.OTLP.Endpoint)
	}
	s, err = telemetrySettings(t.Context(), bedrock.NewStaticEnvironment(map[string]string{
		"VENN_LOGS_EXPORTER":   "otlp",
		"VENN_TRACES_EXPORTER": "otlp",
		"VENN_OTLP_ENDPOINT":   "collector:4317",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if s.Logs != telemetry.ExporterOTLP || s.Traces != telemetry.ExporterOTLP || s.OTLP.Endpoint != "collector:4317" {
		t.Errorf("set: logs %q, traces %q, endpoint %q; want otlp, otlp, collector:4317", s.Logs, s.Traces, s.OTLP.Endpoint)
	}
}

func TestTelemetrySettings_rejects_a_bad_value(t *testing.T) {
	for name, value := range map[string]string{
		"VENN_METRICS_EXPORTER": "prometheus",
		"VENN_LOGS_EXPORTER":    "file",
		"VENN_TRACES_EXPORTER":  "jaeger",
		"VENN_OTLP_ENDPOINT":    "collector",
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

func TestTelemetrySettings_describe_the_data_directory(t *testing.T) {
	dir := t.TempDir()
	want := dataDirOf(t, dir)
	s, err := telemetrySettings(t.Context(), bedrock.NewStaticEnvironment(map[string]string{"VENN_DATA_DIR": dir}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := resource.New(t.Context(), s.ResourceOptions...)
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := res.Set().Value(dataDirFSTypeKey); !ok || v.AsString() != want.FSType {
		t.Errorf("venn.data_dir.fs_type = %v (%v), want %q, the file system holding %s", v.Emit(), ok, want.FSType, dir)
	}
	if v, ok := res.Set().Value(dataDirDirectIOKey); !ok || v.AsBool() != want.DirectIO {
		t.Errorf("venn.data_dir.direct_io = %v (%v), want %v", v.Emit(), ok, want.DirectIO)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Errorf("data dir holds %v after the probe (%v), want nothing", entries, err)
	}

	// A directory that can't be written leaves them out, for Init's check
	// to fail on.
	s, err = telemetrySettings(t.Context(), bedrock.NewStaticEnvironment(map[string]string{"VENN_DATA_DIR": filepath.Join(dir, "missing")}))
	if err != nil {
		t.Fatal(err)
	}
	res, err = resource.New(t.Context(), s.ResourceOptions...)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.Set().Value(dataDirFSTypeKey); ok {
		t.Errorf("resource %v describes a data directory that doesn't exist", res.Set().Encoded(attribute.DefaultEncoder()))
	}
}
