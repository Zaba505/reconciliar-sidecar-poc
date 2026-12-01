package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/z5labs/bedrock"
	"github.com/z5labs/bedrock/config"
	"github.com/z5labs/humus"
	"github.com/z5labs/humus/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/stdout/stdoutmetric"
	"go.opentelemetry.io/otel/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/exemplar"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"poc/internal/spill"
)

// serviceName is the service.name of the sidecar's telemetry.
const serviceName = "venn-sidecar"

// logLevels maps VENN_LOG_LEVEL's values onto OpenTelemetry severities.
var logLevels = map[string]log.Severity{
	"debug": log.SeverityDebug,
	"info":  log.SeverityInfo,
	"warn":  log.SeverityWarn,
	"error": log.SeverityError,
}

// Telemetry is the sidecar's telemetry.Builder. VENN_METRICS_EXPORTER,
// VENN_LOGS_EXPORTER and VENN_TRACES_EXPORTER set where each signal goes:
// by default, logs to stdout as JSON and nothing else. VENN_OTLP_ENDPOINT
// is the collector the otlp ones send to, and VENN_LOG_LEVEL the lowest
// severity logged. The resource is service.name,
// service.instance.id (instanceID), and the data directory's
// venn.data_dir.fs_type and venn.data_dir.direct_io (dataDirAttributes).
func Telemetry(ctx context.Context, p bedrock.Process, dial telemetry.Dialer) (telemetry.SDK, error) {
	s, err := telemetrySettings(ctx, p.Environment)
	if err != nil {
		return telemetry.SDK{}, err
	}
	return newTelemetry(ctx, s, dial, p.Stdout)
}

// The periodic metric reader's settings, as humus's telemetry.New sets
// them.
const (
	metricExportInterval   = time.Minute
	metricExportTimeout    = 30 * time.Second
	metricCardinalityLimit = 2000
)

// newTelemetry builds the SDK telemetry.New builds from s, but for its
// MeterProvider. The Go runtime's go.schedule.duration comes only from a
// metric producer (runtime.NewProducer), which is added to a reader, and
// humus v0.16.0 has no way to add one to the reader it builds. So humus
// builds the traces and logs, and newTelemetry the metrics, as humus
// would, with the producer. The runtime's other metrics are instruments,
// which Init starts.
//
// Like humus, it pins every choice the SDK would otherwise read from an
// OTEL_ variable: the temporality, the histogram aggregation, which keeps
// each histogram's explicit boundaries, and the exemplar filter. The
// resource is built as humus builds its own: from s.ResourceOptions, which
// telemetrySettings sets to service.instance.id alone, and then
// service.name.
func newTelemetry(ctx context.Context, s telemetry.Settings, dial telemetry.Dialer, stdout io.Writer) (telemetry.SDK, error) {
	exporter := s.Metrics
	s.Metrics = telemetry.ExporterNone
	// Metrics and logs both write to stdout, so their writes are
	// serialized here: humus serializes its own only among themselves.
	out := stdout
	if stdout != nil {
		out = &syncWriter{w: stdout}
	}
	sdk, err := telemetry.New(ctx, s, dial, out)
	if err != nil || exporter == telemetry.ExporterNone {
		return sdk, err
	}

	exp, closeExp, err := metricExporter(exporter, s.OTLP, dial, out)
	if err != nil {
		_ = sdk.Shutdown(ctx)
		return telemetry.SDK{}, fmt.Errorf("telemetry: building metrics: %w", err)
	}
	res, err := resource.New(ctx, append(slices.Clone(s.ResourceOptions), resource.WithAttributes(semconv.ServiceName(s.ServiceName)))...)
	if err != nil {
		_ = closeExp()
		_ = sdk.Shutdown(ctx)
		return telemetry.SDK{}, fmt.Errorf("telemetry: building the resource: %w", err)
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(
			resourceExporter{Exporter: exp, res: res},
			sdkmetric.WithInterval(metricExportInterval),
			sdkmetric.WithTimeout(metricExportTimeout),
			sdkmetric.WithProducer(runtime.NewProducer()),
		)),
		sdkmetric.WithExemplarFilter(exemplar.TraceBasedFilter),
		sdkmetric.WithCardinalityLimit(metricCardinalityLimit),
	)
	shutdown := sdk.Shutdown
	sdk.MeterProvider = mp
	sdk.Shutdown = func(ctx context.Context) error {
		return shutdownAll(ctx, s.ShutdownTimeout,
			func(ctx context.Context) error { return errors.Join(mp.Shutdown(ctx), closeExp()) },
			shutdown)
	}
	return sdk, nil
}

// shutdownAll runs every shutdown at once, and returns their errors,
// joined, once they have all returned or timeout has passed, whichever is
// first. Like humus's own, it returns by the deadline even when one of them
// doesn't, such as a console exporter blocked writing to stdout.
func shutdownAll(ctx context.Context, timeout time.Duration, shutdowns ...func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	errs := make(chan error, len(shutdowns))
	for _, f := range shutdowns {
		go func() { errs <- f(ctx) }()
	}
	var all []error
	for range shutdowns {
		select {
		case err := <-errs:
			all = append(all, err)
		case <-ctx.Done():
			return errors.Join(append(all, ctx.Err())...)
		}
	}
	return errors.Join(all...)
}

// metricExporter returns the exporter of e, and what releases its
// connection once the exporter is shut down. Over OTLP it is gRPC, the
// protocol the sidecar's settings always have, dialled through dial.
func metricExporter(e telemetry.Exporter, s telemetry.OTLPSettings, dial telemetry.Dialer, stdout io.Writer) (sdkmetric.Exporter, func() error, error) {
	none := func() error { return nil }
	switch e {
	case telemetry.ExporterConsole:
		exp, err := stdoutmetric.New(
			stdoutmetric.WithWriter(stdout),
			stdoutmetric.WithTemporalitySelector(sdkmetric.DefaultTemporalitySelector),
			stdoutmetric.WithAggregationSelector(sdkmetric.DefaultAggregationSelector),
		)
		return exp, none, err
	case telemetry.ExporterOTLP:
		if s.Protocol != telemetry.ProtocolGRPC {
			return nil, none, fmt.Errorf("OTLP protocol %q: the sidecar exports metrics over grpc only", s.Protocol)
		}
		creds := insecure.NewCredentials()
		if s.TLS != nil {
			creds = credentials.NewTLS(s.TLS)
		}
		// The passthrough resolver hands the endpoint to dial as it is, as
		// humus does, so that the Host resolves it.
		conn, err := grpc.NewClient("passthrough:///"+s.Endpoint,
			grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
				return dial(ctx, "tcp", addr)
			}),
			grpc.WithTransportCredentials(creds),
			grpc.WithNoProxy(),
		)
		if err != nil {
			return nil, none, err
		}
		exp, err := otlpmetricgrpc.New(context.Background(),
			otlpmetricgrpc.WithGRPCConn(conn),
			otlpmetricgrpc.WithHeaders(s.Headers),
			otlpmetricgrpc.WithTimeout(s.Timeout),
			// Without these, the exporter reads the temporality and the
			// histogram aggregation from OTEL_ variables, and an
			// exponential aggregation would drop the boundaries.
			otlpmetricgrpc.WithTemporalitySelector(sdkmetric.DefaultTemporalitySelector),
			otlpmetricgrpc.WithAggregationSelector(sdkmetric.DefaultAggregationSelector),
		)
		if err != nil {
			_ = conn.Close()
			return nil, none, err
		}
		return exp, conn.Close, nil
	default:
		return nil, none, fmt.Errorf("unknown metrics exporter %q", e)
	}
}

// resourceExporter exports every collection with res as its resource.
// WithResource merges OTEL_RESOURCE_ATTRIBUTES into the resource it is
// given, and humus's telemetry reads no variables, so neither do the
// sidecar's metrics.
type resourceExporter struct {
	sdkmetric.Exporter
	res *resource.Resource
}

func (e resourceExporter) Export(ctx context.Context, rm *metricdata.ResourceMetrics) error {
	out := *rm
	out.Resource = e.res
	return e.Exporter.Export(ctx, &out)
}

// syncWriter serializes writes to w.
type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.w.Write(p)
}

// telemetrySettings reads the telemetry variables over telemetry's defaults.
func telemetrySettings(ctx context.Context, env bedrock.Environment) (telemetry.Settings, error) {
	type vars struct {
		metrics, logs, traces telemetry.Exporter
		endpoint              string
		level                 log.Severity
	}
	exporter := func(name string, def telemetry.Exporter) config.Value[telemetry.Exporter] {
		return config.Env(env, name).
			Map(func(s string) telemetry.Exporter { return telemetry.Exporter(s) }).
			Default(def).
			Validate(telemetry.CheckExporter)
	}
	def := telemetry.DefaultSettings()
	v, err := config.Struct(func(r *config.Resolver) vars {
		return vars{
			metrics:  r.Get(exporter("VENN_METRICS_EXPORTER", telemetry.ExporterNone)),
			logs:     r.Get(exporter("VENN_LOGS_EXPORTER", telemetry.ExporterConsole)),
			traces:   r.Get(exporter("VENN_TRACES_EXPORTER", telemetry.ExporterNone)),
			endpoint: r.Get(config.Env(env, "VENN_OTLP_ENDPOINT").Default(def.OTLP.Endpoint).Validate(telemetry.CheckOTLPEndpoint)),
			level: r.Get(config.Env(env, "VENN_LOG_LEVEL").
				Parse(config.OneOf("debug", "info", "warn", "error")).
				Map(func(s string) log.Severity { return logLevels[s] }).
				Default(log.SeverityInfo)),
		}
	}).Read(ctx)
	if err != nil {
		return telemetry.Settings{}, err
	}
	s := def
	s.ServiceName = serviceName
	var attrs []attribute.KeyValue
	if id := instanceID(env); id != "" {
		attrs = append(attrs, semconv.ServiceInstanceID(id))
	}
	attrs = append(attrs, dataDirAttributes(env, humus.OSHost().FS)...)
	if len(attrs) > 0 {
		s.ResourceOptions = []resource.Option{resource.WithAttributes(attrs...)}
	}
	s.Metrics = v.metrics
	s.Logs = v.logs
	s.Traces = v.traces
	s.OTLP.Endpoint = v.endpoint
	s.LogLevel = v.level
	return s, nil
}

// The resource attributes describing the data directory.
const (
	dataDirFSTypeKey   = attribute.Key("venn.data_dir.fs_type")
	dataDirDirectIOKey = attribute.Key("venn.data_dir.direct_io")
)

// dataDirAttributes returns venn.data_dir.fs_type and
// venn.data_dir.direct_io of VENN_DATA_DIR on fsys. humus builds the
// resource before Init runs, so the directory is probed here as well as by
// Init's check of it. If the probe fails there are none: Init's check
// fails too, and stops startup naming VENN_DATA_DIR.
func dataDirAttributes(env bedrock.Environment, fsys humus.FS) []attribute.KeyValue {
	dir, err := env.Value("VENN_DATA_DIR")
	if err != nil || dir == "" {
		dir = defaultDataDir
	}
	d, err := spill.ProbeDir(fsys, dir)
	if err != nil {
		return nil
	}
	return []attribute.KeyValue{dataDirFSTypeKey.String(d.FSType), dataDirDirectIOKey.Bool(d.DirectIO)}
}

// instanceID returns the sidecar's service.instance.id, which run reports
// carry as the sidecar's ID: HOSTNAME, which Kubernetes sets to the pod's
// name and container engines to the container's, or else the host's name.
// It is empty only when neither can be read.
func instanceID(env bedrock.Environment) string {
	if h, err := env.Value("HOSTNAME"); err == nil && h != "" {
		return h
	}
	h, _ := os.Hostname()
	return h
}
