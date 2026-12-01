// Package metricstest helps tests check the sidecar's metrics against the
// cost rule of the Conventions: no instrument call per record. Work done
// per record goes into plain counters, flushed into instruments once per
// message, block, file, task, spill, stream or run, so a test that handles
// many records can assert that the instruments were called a number of
// times that doesn't grow with them.
package metricstest

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel/metric"
)

// Calls is a metric.MeterProvider that counts the calls of every
// synchronous instrument its meters create, Add and Record, by instrument
// name, and passes every call on to the MeterProvider it wraps. Callbacks
// of observable instruments are run by the reader at export, not per
// record, so they are passed on and not counted. It is safe for concurrent
// use.
type Calls struct {
	metric.MeterProvider

	mu    sync.Mutex
	calls map[string]int
}

// Count returns a Calls that wraps mp.
func Count(mp metric.MeterProvider) *Calls {
	return &Calls{MeterProvider: mp, calls: map[string]int{}}
}

// Meter returns mp's meter, whose synchronous instruments are counted.
func (c *Calls) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return &meter{Meter: c.MeterProvider.Meter(name, opts...), c: c}
}

// Of returns the calls of the instruments named name so far.
func (c *Calls) Of(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[name]
}

// Total returns the calls of every instrument so far.
func (c *Calls) Total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var n int
	for _, k := range c.calls {
		n += k
	}
	return n
}

// Reset forgets the calls so far, so that a test can count those of one
// phase.
func (c *Calls) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.calls)
}

func (c *Calls) count(name string) func() {
	return func() {
		c.mu.Lock()
		c.calls[name]++
		c.mu.Unlock()
	}
}

type meter struct {
	metric.Meter
	c *Calls
}

func (m *meter) Int64Counter(name string, opts ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	i, err := m.Meter.Int64Counter(name, opts...)
	return int64Counter{i, m.c.count(name)}, err
}

func (m *meter) Int64UpDownCounter(name string, opts ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	i, err := m.Meter.Int64UpDownCounter(name, opts...)
	return int64UpDownCounter{i, m.c.count(name)}, err
}

func (m *meter) Int64Histogram(name string, opts ...metric.Int64HistogramOption) (metric.Int64Histogram, error) {
	i, err := m.Meter.Int64Histogram(name, opts...)
	return int64Histogram{i, m.c.count(name)}, err
}

func (m *meter) Int64Gauge(name string, opts ...metric.Int64GaugeOption) (metric.Int64Gauge, error) {
	i, err := m.Meter.Int64Gauge(name, opts...)
	return int64Gauge{i, m.c.count(name)}, err
}

func (m *meter) Float64Counter(name string, opts ...metric.Float64CounterOption) (metric.Float64Counter, error) {
	i, err := m.Meter.Float64Counter(name, opts...)
	return float64Counter{i, m.c.count(name)}, err
}

func (m *meter) Float64UpDownCounter(name string, opts ...metric.Float64UpDownCounterOption) (metric.Float64UpDownCounter, error) {
	i, err := m.Meter.Float64UpDownCounter(name, opts...)
	return float64UpDownCounter{i, m.c.count(name)}, err
}

func (m *meter) Float64Histogram(name string, opts ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	i, err := m.Meter.Float64Histogram(name, opts...)
	return float64Histogram{i, m.c.count(name)}, err
}

func (m *meter) Float64Gauge(name string, opts ...metric.Float64GaugeOption) (metric.Float64Gauge, error) {
	i, err := m.Meter.Float64Gauge(name, opts...)
	return float64Gauge{i, m.c.count(name)}, err
}

type int64Counter struct {
	metric.Int64Counter
	count func()
}

func (i int64Counter) Add(ctx context.Context, v int64, opts ...metric.AddOption) {
	i.count()
	i.Int64Counter.Add(ctx, v, opts...)
}

type int64UpDownCounter struct {
	metric.Int64UpDownCounter
	count func()
}

func (i int64UpDownCounter) Add(ctx context.Context, v int64, opts ...metric.AddOption) {
	i.count()
	i.Int64UpDownCounter.Add(ctx, v, opts...)
}

type int64Histogram struct {
	metric.Int64Histogram
	count func()
}

func (i int64Histogram) Record(ctx context.Context, v int64, opts ...metric.RecordOption) {
	i.count()
	i.Int64Histogram.Record(ctx, v, opts...)
}

type int64Gauge struct {
	metric.Int64Gauge
	count func()
}

func (i int64Gauge) Record(ctx context.Context, v int64, opts ...metric.RecordOption) {
	i.count()
	i.Int64Gauge.Record(ctx, v, opts...)
}

type float64Counter struct {
	metric.Float64Counter
	count func()
}

func (i float64Counter) Add(ctx context.Context, v float64, opts ...metric.AddOption) {
	i.count()
	i.Float64Counter.Add(ctx, v, opts...)
}

type float64UpDownCounter struct {
	metric.Float64UpDownCounter
	count func()
}

func (i float64UpDownCounter) Add(ctx context.Context, v float64, opts ...metric.AddOption) {
	i.count()
	i.Float64UpDownCounter.Add(ctx, v, opts...)
}

type float64Histogram struct {
	metric.Float64Histogram
	count func()
}

func (i float64Histogram) Record(ctx context.Context, v float64, opts ...metric.RecordOption) {
	i.count()
	i.Float64Histogram.Record(ctx, v, opts...)
}

type float64Gauge struct {
	metric.Float64Gauge
	count func()
}

func (i float64Gauge) Record(ctx context.Context, v float64, opts ...metric.RecordOption) {
	i.count()
	i.Float64Gauge.Record(ctx, v, opts...)
}
