// Package metrics holds the sidecar's own instruments, and the conventions
// every one of them follows (docs/proposal/v2/metrics.md, Conventions):
// names lowercase and dotted under venn., UCUM units, and explicit
// histogram boundaries, one set per unit.
//
// Settings are never attributes, and neither is a run ID: either would
// make a series per run. Every metric about a run carries the run's
// attributes, venn.join.algorithm and venn.workload.
package metrics

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// ScopeName is the instrumentation scope of the sidecar's instruments.
const ScopeName = "poc/internal/metrics"

// The attribute keys of the sidecar's instruments.
const (
	AlgorithmKey = attribute.Key("venn.join.algorithm")
	WorkloadKey  = attribute.Key("venn.workload")
	OutcomeKey   = attribute.Key("venn.run.outcome")
	StateKey     = attribute.Key("venn.run.state")
	SettingKey   = attribute.Key("venn.setting")
	MethodKey    = attribute.Key("rpc.method")
	ReasonKey    = attribute.Key("venn.error.reason")
)

// Run is the attributes every metric about a run carries.
type Run struct {
	Algorithm string // venn.join.algorithm: the algorithm CreateRun named
	Workload  string // venn.workload: the client's label, or empty
}

func (r Run) attrs(extra ...attribute.KeyValue) metric.MeasurementOption {
	return metric.WithAttributes(append([]attribute.KeyValue{AlgorithmKey.String(r.Algorithm), WorkloadKey.String(r.Workload)}, extra...)...)
}

// Outcome is how a run ended, for venn.run.ended.
type Outcome string

const (
	// Classified is a run a Classify of which ended OK.
	Classified Outcome = "classified"
	// Failed is a run that went FAILED, or every Classify of which failed.
	Failed Outcome = "failed"
	// Unclassified is a run deleted without a Classify.
	Unclassified Outcome = "unclassified"
)

// Memory is the pool, as venn.memory.* observe it.
type Memory interface {
	Used() int64     // bytes reserved, idle buffers' included
	Idle() int64     // bytes reserved for idle buffers
	TakePeak() int64 // the most reserved since the last TakePeak
}

// Disk is the disk accounting, as venn.disk.* observe it.
type Disk interface {
	Used() int64     // bytes of run files reserved
	TakePeak() int64 // the most reserved since the last TakePeak
}

// RunCounts is the runs in each state, for venn.run.count.
type RunCounts struct {
	Open, Sealed, Failed int64
}

// Setting is one numeric setting, for venn.config.
type Setting struct {
	Name  string // venn.setting, such as memory_budget
	Value int64
}

// Sources are what the observable instruments read when they are
// exported.
type Sources struct {
	Memory   Memory
	Disk     Disk
	Runs     func() RunCounts
	Settings []Setting
}

// Instruments are the sidecar's synchronous instruments. Their methods are
// safe for concurrent use.
type Instruments struct {
	meter    metric.Meter
	observed atomic.Bool

	runCreated    metric.Int64Counter
	runEnded      metric.Int64Counter
	errors        metric.Int64Counter
	workersActive metric.Int64UpDownCounter
}

// New creates the sidecar's synchronous instruments on a meter of mp.
// Observe adds the observable ones once their sources exist.
func New(mp metric.MeterProvider) (*Instruments, error) {
	in := &Instruments{meter: mp.Meter(ScopeName)}
	var errs [4]error
	in.runCreated, errs[0] = in.meter.Int64Counter("venn.run.created",
		metric.WithUnit("{run}"), metric.WithDescription("Runs created."))
	in.runEnded, errs[1] = in.meter.Int64Counter("venn.run.ended",
		metric.WithUnit("{run}"), metric.WithDescription("Runs deleted, at DeleteRun or at shutdown, by how they ended."))
	in.errors, errs[2] = in.meter.Int64Counter("venn.errors",
		metric.WithUnit("{error}"), metric.WithDescription("RPCs that ended with an ErrorDetail, by method and reason."))
	in.workersActive, errs[3] = in.meter.Int64UpDownCounter("venn.workers.active",
		metric.WithUnit("{worker}"), metric.WithDescription("Join workers running, across every Classify."))
	if err := errors.Join(errs[:]...); err != nil {
		return nil, fmt.Errorf("metrics: %w", err)
	}
	return in, nil
}

// Discard returns Instruments that record nothing.
func Discard() *Instruments {
	in, err := New(noop.NewMeterProvider())
	if err != nil {
		panic(err) // a no-op meter doesn't fail
	}
	return in
}

// Observe registers the observable instruments, which read src each time
// they are exported. src's Memory, Disk and Runs must be set. Observe may
// be called once.
//
// venn.memory.peak and venn.disk.peak take the peak since the last export
// from src, so they assume one reader collects them, as the sidecar's
// MeterProvider has.
func (in *Instruments) Observe(src Sources) error {
	if src.Memory == nil || src.Disk == nil || src.Runs == nil {
		return errors.New("metrics: Observe needs a Memory, a Disk and Runs")
	}
	// A second callback would take the peaks first, and leave the other
	// an empty window.
	if !in.observed.CompareAndSwap(false, true) {
		return errors.New("metrics: Observe was called already")
	}
	m := in.meter
	var errs [7]error
	var (
		memReserved, memIdle, diskUsed, runCount metric.Int64ObservableUpDownCounter
		memPeak, diskPeak, config                metric.Int64ObservableGauge
	)
	memReserved, errs[0] = m.Int64ObservableUpDownCounter("venn.memory.reserved",
		metric.WithUnit("By"), metric.WithDescription("Bytes reserved from the memory pool, idle buffers' included."))
	memIdle, errs[1] = m.Int64ObservableUpDownCounter("venn.memory.idle",
		metric.WithUnit("By"), metric.WithDescription("Bytes reserved for the memory pool's idle buffers."))
	memPeak, errs[2] = m.Int64ObservableGauge("venn.memory.peak",
		metric.WithUnit("By"), metric.WithDescription("The most bytes reserved from the memory pool since the last export."))
	diskUsed, errs[3] = m.Int64ObservableUpDownCounter("venn.disk.used",
		metric.WithUnit("By"), metric.WithDescription("Bytes of run files reserved against the disk limit."))
	diskPeak, errs[4] = m.Int64ObservableGauge("venn.disk.peak",
		metric.WithUnit("By"), metric.WithDescription("The most bytes of run files reserved since the last export."))
	runCount, errs[5] = m.Int64ObservableUpDownCounter("venn.run.count",
		metric.WithUnit("{run}"), metric.WithDescription("Runs, by state."))
	config, errs[6] = m.Int64ObservableGauge("venn.config",
		metric.WithUnit("1"), metric.WithDescription("The sidecar's numeric settings, one series per setting."))
	if err := errors.Join(errs[:]...); err != nil {
		return fmt.Errorf("metrics: %w", err)
	}

	states := [3]metric.ObserveOption{
		metric.WithAttributes(StateKey.String("open")),
		metric.WithAttributes(StateKey.String("sealed")),
		metric.WithAttributes(StateKey.String("failed")),
	}
	settings := make([]metric.ObserveOption, len(src.Settings))
	for i, s := range src.Settings {
		settings[i] = metric.WithAttributes(SettingKey.String(s.Name))
	}
	_, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		o.ObserveInt64(memReserved, src.Memory.Used())
		o.ObserveInt64(memIdle, src.Memory.Idle())
		o.ObserveInt64(memPeak, src.Memory.TakePeak())
		o.ObserveInt64(diskUsed, src.Disk.Used())
		o.ObserveInt64(diskPeak, src.Disk.TakePeak())
		c := src.Runs()
		o.ObserveInt64(runCount, c.Open, states[0])
		o.ObserveInt64(runCount, c.Sealed, states[1])
		o.ObserveInt64(runCount, c.Failed, states[2])
		for i, s := range src.Settings {
			o.ObserveInt64(config, s.Value, settings[i])
		}
		return nil
	}, memReserved, memIdle, memPeak, diskUsed, diskPeak, runCount, config)
	if err != nil {
		return fmt.Errorf("metrics: %w", err)
	}
	return nil
}

// RunCreated counts a run created.
func (in *Instruments) RunCreated(ctx context.Context, r Run) {
	in.runCreated.Add(ctx, 1, r.attrs())
}

// RunEnded counts a run deleted, by how it ended. It is called once per
// run.
func (in *Instruments) RunEnded(ctx context.Context, r Run, o Outcome) {
	in.runEnded.Add(ctx, 1, r.attrs(OutcomeKey.String(string(o))))
}

// Error counts an RPC that ended with an ErrorDetail: its method, as
// otelgrpc names it (venn.v1.Venn/CreateRun), and its reason without the
// ERROR_REASON_ prefix. r is the run's attributes when the run is known,
// or nil.
func (in *Instruments) Error(ctx context.Context, method, reason string, r *Run) {
	kvs := []attribute.KeyValue{MethodKey.String(method), ReasonKey.String(strings.TrimPrefix(reason, "ERROR_REASON_"))}
	if r == nil {
		in.errors.Add(ctx, 1, metric.WithAttributes(kvs...))
		return
	}
	in.errors.Add(ctx, 1, r.attrs(kvs...))
}

// Workers adds delta to the join workers running: 1 when one starts, -1
// when it stops.
func (in *Instruments) Workers(ctx context.Context, delta int64) {
	in.workersActive.Add(ctx, delta)
}
