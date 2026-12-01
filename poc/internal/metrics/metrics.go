// Package metrics holds the sidecar's own instruments, and the conventions
// every one of them follows (docs/proposal/v2/metrics.md, Conventions):
// names lowercase and dotted under venn., UCUM units, and explicit
// histogram boundaries, one set per unit.
//
// Settings are never attributes, and neither is a run ID: either would
// make a series per run. Every metric about a run carries the run's
// attributes, venn.join.algorithm and venn.workload. Histograms recorded
// once per run, at Seal or at the run's end, also carry venn.join.fallback
// and venn.run.budget_ratio, which are final by then: the data shape's at
// Seal, and the rest at the run's end. Metrics recorded during a run, per
// message or per stream, carry neither.
package metrics

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// ScopeName is the instrumentation scope of the sidecar's instruments.
const ScopeName = "poc/internal/metrics"

// The attribute keys of the sidecar's instruments.
const (
	AlgorithmKey  = attribute.Key("venn.join.algorithm")
	WorkloadKey   = attribute.Key("venn.workload")
	OutcomeKey    = attribute.Key("venn.run.outcome")
	StateKey      = attribute.Key("venn.run.state")
	SettingKey    = attribute.Key("venn.setting")
	MethodKey     = attribute.Key("rpc.method")
	ReasonKey     = attribute.Key("venn.error.reason")
	FallbackKey   = attribute.Key("venn.join.fallback")
	RatioKey      = attribute.Key("venn.run.budget_ratio")
	PhaseKey      = attribute.Key("venn.phase")
	SideKey       = attribute.Key("venn.side")
	SmallerKey    = attribute.Key("venn.side.smaller")
	PartKey       = attribute.Key("venn.data.part")
	ClassKey      = attribute.Key("venn.size.class")
	ScopeKey      = attribute.Key("venn.scope")
	StatKey       = attribute.Key("venn.stat")
	RegionKey     = attribute.Key("venn.region")
	PartitionsKey = attribute.Key("venn.partitions")
	EstimateKey   = attribute.Key("venn.estimate.algorithm")
	LimitKey      = attribute.Key("venn.limit.reason")
	MergeKey      = attribute.Key("venn.outcome")
	DirectionKey  = attribute.Key("disk.io.direction")
	IOSizeKey     = attribute.Key("venn.io.size")
	PatternKey    = attribute.Key("venn.io.pattern")
	FSOpKey       = attribute.Key("venn.fs.operation")
	CodecKey      = attribute.Key("venn.spill.codec")
	StageKey      = attribute.Key("venn.codec.stage")
	TrialKey      = attribute.Key("venn.codec.trial")
	CodecOpKey    = attribute.Key("venn.codec.op")
	TriggerKey    = attribute.Key("venn.spill.trigger")
	TriggerAlgKey = attribute.Key("venn.spill.trigger_algorithm")
	ActivityKey   = attribute.Key("venn.activity")
	WaitCauseKey  = attribute.Key("venn.memory.wait.cause")
	CostKindKey   = attribute.Key("venn.cost.kind")
	FbStageKey    = attribute.Key("venn.fallback.stage")
	FbReasonKey   = attribute.Key("venn.fallback.reason")
)

// The activities of venn.time, as Times indexes them
// (docs/proposal/v2/metrics.md, Time).
const (
	// Compute is the time spent copying, hashing, sorting, merging,
	// building, probing and emitting, timed by the clock: what is left of
	// a phase's time once every other activity is taken out.
	Compute = iota
	// DiskRead and DiskWrite are the time inside the run files' read and
	// write calls.
	DiskRead
	DiskWrite
	// Codec is the time compressing and decompressing the run files'
	// blocks, a codec trial's included.
	Codec
	// Client is the time Ingest waits for the client's next message, and a
	// Classify waits to send.
	Client
	// MemoryWaitOwn and MemoryWaitOther are the time waiting for a
	// reservation from the pool, while it spilled only the run's own
	// buffers or another run's too.
	MemoryWaitOwn
	MemoryWaitOther
	// Queue is the time a spill waits for the sidecar's one write buffer.
	Queue
	// Activities is the number of activities.
	Activities
)

// ActivityNames are the keys of a run report's Usage.seconds, one per
// activity, in the order of Times.
var ActivityNames = [Activities]string{
	"compute", "disk_read", "disk_write", "codec", "client",
	"memory_wait_own_spill", "memory_wait_other_spill", "queue",
}

// activityAttrs are the venn.activity, and for a memory wait the
// venn.memory.wait.cause, of each activity in venn.time.
var activityAttrs = [Activities][]attribute.KeyValue{
	{ActivityKey.String("compute")},
	{ActivityKey.String("disk_read")},
	{ActivityKey.String("disk_write")},
	{ActivityKey.String("codec")},
	{ActivityKey.String("client")},
	{ActivityKey.String("memory_wait"), WaitCauseKey.String("own_spill")},
	{ActivityKey.String("memory_wait"), WaitCauseKey.String("other_spill")},
	{ActivityKey.String("queue")},
}

// Times is time by activity.
type Times [Activities]time.Duration

// The values of venn.cost.kind.
const (
	CostWall    = "wall"
	CostCompute = "compute"
)

// The values of venn.spill.trigger: what made a spill of a run.
const (
	// TriggerOwn is a reservation of the run's own Ingest.
	TriggerOwn = "own"
	// TriggerOther is a reservation of another run's, in any phase.
	TriggerOther = "other"
	// TriggerSeal is the run's own Seal: the spill of what it still held,
	// or a reservation of its merges.
	TriggerSeal = "seal"
	// TriggerClassify is a reservation of the run's own Classify.
	TriggerClassify = "classify"
)

// The values of disk.io.direction, venn.io.pattern and venn.fs.operation.
const (
	DirectionRead     = "read"
	DirectionWrite    = "write"
	PatternRandom     = "random"
	PatternSequential = "sequential"
	FSCreate          = "create"
	FSOpen            = "open"
	FSRemove          = "remove"
	FSTruncate        = "truncate"
)

// IOSizes are the values of venn.io.size: log2 classes of a read or write
// call, each named by its smallest size, from 4 KiB, which holds every
// call below 8 KiB, to 1 MiB, which holds every call of 1 MiB and more.
var IOSizes = [...]string{"4KiB", "8KiB", "16KiB", "32KiB", "64KiB", "128KiB", "256KiB", "512KiB", "1MiB"}

// The values of venn.spill.codec, venn.codec.stage and venn.codec.op.
const (
	CodecS2     = "s2"
	CodecZstd   = "zstd"
	StageIn     = "in"
	StageOut    = "out"
	CodecEncode = "encode"
	CodecDecode = "decode"
)

// directions, fsOps, codecs, stages and codecOps are the values of
// disk.io.direction, venn.fs.operation, venn.spill.codec, venn.codec.stage
// and venn.codec.op, in the order of IO's arrays.
var (
	directions = [2]string{DirectionRead, DirectionWrite}
	fsOps      = [4]string{FSCreate, FSOpen, FSRemove, FSTruncate}
	codecs     = [2]string{CodecS2, CodecZstd}
	stages     = [2]string{StageIn, StageOut}
	codecOps   = [2]string{CodecEncode, CodecDecode}
)

// The values of venn.data.part, venn.scope and venn.stat.
const (
	PartKeys          = "key"
	PartValues        = "value"
	ScopeStream       = "stream"
	ScopeRun          = "run"
	StatTotal         = "total"
	StatMaxConcurrent = "max_concurrent"
)

// The values of venn.region.
const (
	RegionLeftOnly  = "left_only"
	RegionRightOnly = "right_only"
	RegionBoth      = "both"
)

// The values of venn.outcome, of a merge Seal considers.
const (
	MergeMerged  = "merged"
	MergeSkipped = "skipped"
)

// Run is the attributes every metric about a run carries.
type Run struct {
	Algorithm string // venn.join.algorithm: the algorithm CreateRun named
	Workload  string // venn.workload: the client's label, or empty
}

func (r Run) attrs(extra ...attribute.KeyValue) metric.MeasurementOption {
	return metric.WithAttributes(append([]attribute.KeyValue{AlgorithmKey.String(r.Algorithm), WorkloadKey.String(r.Workload)}, extra...)...)
}

// Final is the attributes of a histogram recorded once per run, at Seal or
// at the run's end: the run's, and two that are final by then.
type Final struct {
	Run
	Fallback    bool   // venn.join.fallback: the run fell back
	BudgetRatio string // venn.run.budget_ratio: BudgetRatio's
}

func (f Final) attrs(extra ...attribute.KeyValue) metric.MeasurementOption {
	return f.Run.attrs(append([]attribute.KeyValue{FallbackKey.Bool(f.Fallback), RatioKey.String(f.BudgetRatio)}, extra...)...)
}

// BudgetRatio returns venn.run.budget_ratio: a run's data, the key and
// value bytes of both sides, over the memory budget, as under_1, 1_to_10,
// 10_to_100 or over_100. Each class includes its lower bound.
func BudgetRatio(data, budget uint64) string {
	b := max(budget, 1)
	switch {
	case data < b:
		return "under_1"
	case data/10 < b:
		return "1_to_10"
	case data/100 < b:
		return "10_to_100"
	default:
		return "over_100"
	}
}

// The phases of a run, for venn.phase.
const (
	PhaseIngest   = "ingest"
	PhaseSeal     = "seal"
	PhaseClassify = "classify"
)

// RunEnd is what a run measured by its end, for venn.run.*.
type RunEnd struct {
	Data uint64 // the key and value bytes of both sides
	// Each phase's wall time: from the first Ingest message to the end of
	// the last stream, the SealRun that sealed the run, and its first
	// Classify that ended OK.
	Ingest, Seal, Classify time.Duration
	// The bytes the run's files were read and written, by direction, and
	// the files it created, in every phase.
	IO    [2]uint64
	Files uint64
	// The run's own memory and files at their most, and its memory summed
	// over time, in byte-seconds, from its creation.
	MemoryPeak, DiskPeak int64
	MemoryUsage          float64
	// The mean number of other runs active during each phase: ingest,
	// seal, classify.
	Concurrency [3]float64
	// The run's compute time in each phase: ingest, seal, and its first
	// Classify that ended OK.
	Compute [3]time.Duration
}

// IO is what a run's calls to its files did in one phase since the last
// time it was recorded: once a file was closed, or a task done.
type IO struct {
	Bytes [2]uint64 // by direction: read, write
	// Calls by direction, size class (IOSizes), and pattern: random,
	// sequential; and the time inside them by direction and size class.
	Ops  [2][len(IOSizes)][2]uint64
	Time [2][len(IOSizes)]time.Duration
	// File operations, and the time they took: create, open, remove,
	// truncate.
	FS     [4]uint64
	FSTime [4]time.Duration
	// What the codecs did, by codec (s2, zstd) and by whether it was a
	// trial's (false, true): the bytes of the blocks encoded, by stage (in,
	// out), and the time, by operation (encode, decode).
	CodecBytes [2][2][2]uint64
	CodecTime  [2][2][2]time.Duration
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
	runData       metric.Int64Histogram
	runDuration   metric.Float64Histogram
	dataRecords   metric.Int64Histogram
	dataBytes     metric.Int64Histogram
	dataSizes     metric.Int64Counter
	orderBreaks   metric.Int64Histogram
	streams       metric.Int64Histogram
	sidesOverlap  metric.Float64Histogram
	messageSize   metric.Int64Histogram
	dataKeys      metric.Int64Histogram
	recordsPerKey metric.Int64Histogram
	matchSize     metric.Int64Histogram
	keySize       metric.Int64Histogram
	skew          metric.Float64Histogram
	estimateFit   metric.Float64Histogram

	// The results' totals.
	classifyRecords metric.Int64Counter
	classifyBytes   metric.Int64Counter
	classifyMatches metric.Int64Counter
	matchMax        metric.Int64Histogram
	classifySent    metric.Int64Counter

	// sort_merge's diagnostics.
	sortTime       metric.Float64Counter
	spillMergeTime metric.Float64Counter
	sealMerges     metric.Int64Counter
	joinWorkers    metric.Int64Histogram

	// Fallbacks, and hash's diagnostics.
	fallbacks metric.Int64Counter
	hashNeed  metric.Int64Histogram

	// Disk and IO.
	diskIO      metric.Int64Counter
	diskOps     metric.Int64Counter
	diskOpTime  metric.Float64Counter
	fsOps       metric.Int64Counter
	fsOpTime    metric.Float64Counter
	readStreams metric.Int64Histogram
	runIO       metric.Int64Histogram
	runFiles    metric.Int64Histogram

	// The codec.
	codecBytes metric.Int64Counter
	codecTime  metric.Float64Counter

	// Memory, disk and other runs.
	spills         metric.Int64Counter
	memoryGranted  metric.Float64Histogram
	runMemoryPeak  metric.Int64Histogram
	runMemoryUsage metric.Float64Histogram
	runDiskPeak    metric.Int64Histogram
	runConcurrency metric.Float64Histogram

	// Time.
	spent      metric.Float64Counter // venn.time
	runCompute metric.Float64Histogram
	runCost    metric.Float64Histogram
}

// New creates the sidecar's synchronous instruments on a meter of mp.
// Observe adds the observable ones once their sources exist.
func New(mp metric.MeterProvider) (*Instruments, error) {
	in := &Instruments{meter: mp.Meter(ScopeName)}
	var errs [49]error
	in.runCreated, errs[0] = in.meter.Int64Counter("venn.run.created",
		metric.WithUnit("{run}"), metric.WithDescription("Runs created."))
	in.runEnded, errs[1] = in.meter.Int64Counter("venn.run.ended",
		metric.WithUnit("{run}"), metric.WithDescription("Runs deleted, at DeleteRun or at shutdown, by how they ended."))
	in.errors, errs[2] = in.meter.Int64Counter("venn.errors",
		metric.WithUnit("{error}"), metric.WithDescription("RPCs that ended with an ErrorDetail, by method and reason."))
	in.workersActive, errs[3] = in.meter.Int64UpDownCounter("venn.workers.active",
		metric.WithUnit("{worker}"), metric.WithDescription("Join workers running, across every Classify."))
	in.runData, errs[4] = Int64Histogram(in.meter, "venn.run.data", "By",
		"The key and value bytes of both sides of each run, at its end.")
	in.runDuration, errs[5] = Float64Histogram(in.meter, "venn.run.duration", "s",
		"Each run's wall time in each phase, at its end.")
	in.dataRecords, errs[6] = Int64Histogram(in.meter, "venn.data.records", "{record}",
		"The records of each side of each run, at Seal.")
	in.dataBytes, errs[7] = Int64Histogram(in.meter, "venn.data.bytes", "By",
		"The key bytes and the value bytes of each side of each run, at Seal.")
	in.dataSizes, errs[8] = in.meter.Int64Counter("venn.data.sizes",
		metric.WithUnit("{record}"), metric.WithDescription("Keys and values by log2 size class, at the end of each Ingest stream that committed."))
	in.orderBreaks, errs[9] = Int64Histogram(in.meter, "venn.data.order.breaks", "{record}",
		"Records whose key sorted before the previous key on its stream and side: each committed stream's, and each run's at Seal.")
	in.streams, errs[10] = Int64Histogram(in.meter, "venn.ingest.streams", "{stream}",
		"Each run's committed Ingest streams, and the most open at once, at Seal.")
	in.sidesOverlap, errs[11] = Float64Histogram(in.meter, "venn.ingest.sides.overlap", "1",
		"The share of each run's bytes that arrived while both sides were arriving, at Seal.")
	in.messageSize, errs[12] = Int64Histogram(in.meter, "venn.ingest.message.size", "By",
		"The size of each Ingest message, as decoded.")
	in.dataKeys, errs[13] = Int64Histogram(in.meter, "venn.data.keys", "{key}",
		"Each run's distinct non-empty keys on the left only, the right only and both sides, estimated from its key sample at Seal.")
	in.recordsPerKey, errs[14] = Int64Histogram(in.meter, "venn.data.records_per_key", "{record}",
		"The records of each side of each key in a run's key sample, 0 included, at Seal.")
	in.matchSize, errs[15] = Int64Histogram(in.meter, "venn.data.match.size", "By",
		"The size of the Match of each key on both sides in a run's key sample, as HOT_KEY measures it, at Seal.")
	in.keySize, errs[16] = Int64Histogram(in.meter, "venn.data.key.size", "By",
		"The size of each key in a run's key sample, at Seal.")
	in.skew, errs[17] = Float64Histogram(in.meter, "venn.data.partition.skew", "1",
		"The largest partition's bytes over the mean, of each side of each run with bytes, at 64, 256 and 1,024 partitions of the hash, at Seal.")
	in.estimateFit, errs[18] = Float64Histogram(in.meter, "venn.estimate.fit", "1",
		"The memory each algorithm would need for each run, estimated at Seal, over what it gets with its default settings: below 1, it fits.")
	in.sortTime, errs[19] = in.meter.Float64Counter("venn.sort_merge.sort.time",
		metric.WithUnit("s"), metric.WithDescription("Time sorting blocks, by phase: each block's, whenever it is sorted, by the writer that filled it or the spill or Seal that takes it partly full."))
	in.spillMergeTime, errs[20] = in.meter.Float64Counter("venn.sort_merge.spill.merge.time",
		metric.WithUnit("s"), metric.WithDescription("Time merging a run's blocks into the file each spill writes, which the merge writes as it goes."))
	in.sealMerges, errs[21] = in.meter.Int64Counter("venn.sort_merge.seal.merges",
		metric.WithUnit("{merge}"), metric.WithDescription("Merges of run files Seal considered, merged or skipped for want of memory."))
	in.joinWorkers, errs[22] = Int64Histogram(in.meter, "venn.sort_merge.join.workers", "{worker}",
		"The join workers each Classify planned, by what kept them below VENN_JOIN_PARALLELISM, if anything.")
	in.classifyRecords, errs[23] = in.meter.Int64Counter("venn.classify.records",
		metric.WithUnit("{record}"), metric.WithDescription("The records of each side in each region of each run's results, at the run's end, counted before the request's region filter."))
	in.classifyBytes, errs[24] = in.meter.Int64Counter("venn.classify.bytes",
		metric.WithUnit("By"), metric.WithDescription("The value bytes of each side in each region of each run's results, at the run's end, counted before the request's region filter."))
	in.classifyMatches, errs[25] = in.meter.Int64Counter("venn.classify.matches",
		metric.WithUnit("{match}"), metric.WithDescription("The Matches of each run's results, its distinct keys on both sides, at the run's end."))
	in.matchMax, errs[26] = Int64Histogram(in.meter, "venn.classify.match.max", "By",
		"The largest Match of each run with any, as HOT_KEY measures it, at the run's end.")
	in.classifySent, errs[27] = in.meter.Int64Counter("venn.classify.sent",
		metric.WithUnit("By"), metric.WithDescription("The encoded bytes of the batches of results every Classify sent, filtered or not, once per join task."))
	in.diskIO, errs[28] = in.meter.Int64Counter("venn.disk.io",
		metric.WithUnit("By"), metric.WithDescription("Bytes the run files' read and write calls asked for, by phase and direction, counted when a file is closed and at the end of each task. Reads go through the page cache, so the device may have served fewer."))
	in.diskOps, errs[29] = in.meter.Int64Counter("venn.disk.operations",
		metric.WithUnit("{operation}"), metric.WithDescription("Read and write calls to the run files, by phase, direction, log2 size class and pattern."))
	in.diskOpTime, errs[30] = in.meter.Float64Counter("venn.disk.operation_time",
		metric.WithUnit("s"), metric.WithDescription("Time inside the run files' read and write calls, by phase, direction and log2 size class."))
	in.fsOps, errs[31] = in.meter.Int64Counter("venn.fs.operations",
		metric.WithUnit("{operation}"), metric.WithDescription("Run files created, opened, removed and truncated, by phase."))
	in.fsOpTime, errs[32] = in.meter.Float64Counter("venn.fs.operation_time",
		metric.WithUnit("s"), metric.WithDescription("Time creating, opening, removing and truncating run files, by phase."))
	in.readStreams, errs[33] = Int64Histogram(in.meter, "venn.disk.read_streams", "{stream}",
		"The run files each Seal's merges and each Classify read at once, when planned: files times workers.")
	in.runIO, errs[34] = Int64Histogram(in.meter, "venn.run.io", "By",
		"Bytes each run read from and wrote to its files in every phase, at its end.")
	in.runFiles, errs[35] = Int64Histogram(in.meter, "venn.run.files", "{file}",
		"The files each run created, at its end.")
	in.codecBytes, errs[36] = in.meter.Int64Counter("venn.codec.bytes",
		metric.WithUnit("By"), metric.WithDescription("Bytes of run files' blocks a codec encoded, by codec, stage and trial: in, their records; out, what each block stores, or with a trial would store. Counted per block and flushed per file."))
	in.codecTime, errs[37] = in.meter.Float64Counter("venn.codec.time",
		metric.WithUnit("s"), metric.WithDescription("Time encoding and decoding run files' blocks, by codec, operation and trial. Flushed per file, and per task for decoding."))
	in.spills, errs[38] = in.meter.Int64Counter("venn.memory.spills",
		metric.WithUnit("{spill}"), metric.WithDescription("Spills of runs, by the algorithm of the run spilled, what made the spill, and the algorithm of the run whose reservation made it."))
	in.memoryGranted, errs[39] = Float64Histogram(in.meter, "venn.classify.memory.granted", "1",
		"The memory each Classify planned for its workers and their read buffers, over what it would have if no other run held memory, when planned.")
	in.runMemoryPeak, errs[40] = Int64Histogram(in.meter, "venn.run.memory.peak", "By",
		"The most memory each run had reserved at once, at its end.")
	in.runMemoryUsage, errs[41] = Float64Histogram(in.meter, "venn.run.memory.usage", "By.s",
		"The memory each run had reserved, summed over time from its creation, at its end.")
	in.runDiskPeak, errs[42] = Int64Histogram(in.meter, "venn.run.disk.peak", "By",
		"The most bytes each run's files held at once, at its end.")
	in.runConcurrency, errs[43] = Float64Histogram(in.meter, "venn.run.concurrency", "{run}",
		"The mean number of other runs active during each phase of each run, weighted by time, at its end.")
	in.spent, errs[44] = in.meter.Float64Counter("venn.time",
		metric.WithUnit("s"), metric.WithDescription("Where each phase of every run spent its time, by activity, and for memory_wait by whether the spills it waited on were the run's own or other runs'. Flushed at the end of each stream, spill, Seal and join task."))
	in.runCompute, errs[45] = Float64Histogram(in.meter, "venn.run.compute", "s",
		"Each run's compute time in each phase, at its end: the compute activity of venn.time.")
	in.runCost, errs[46] = Float64Histogram(in.meter, "venn.run.cost", "s/GiBy",
		"Each run's wall or compute time in each phase over its data in GiB, at its end.")
	in.fallbacks, errs[47] = in.meter.Int64Counter("venn.join.fallbacks",
		metric.WithUnit("{run}"), metric.WithDescription("Runs that fell back to sort_merge because their algorithm's precondition failed, by where and why, when they fell back."))
	in.hashNeed, errs[48] = Int64Histogram(in.meter, "venn.hash.need", "By",
		"What a hash Classify of each run would hold, as its probe pass measured it at Seal, whether it fit or not.")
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

// RecordRunEnd records what a run measured, at its end: the end of its first
// Classify that ended OK. venn.run.data, venn.run.duration, venn.run.io,
// venn.run.files, venn.run.memory.peak, venn.run.memory.usage,
// venn.run.disk.peak, venn.run.concurrency, venn.run.compute and, for a run
// with data, venn.run.cost. It is called once per run.
func (in *Instruments) RecordRunEnd(ctx context.Context, f Final, e RunEnd) {
	in.runData.Record(ctx, clamp(e.Data), f.attrs())
	for _, p := range [...]struct {
		phase string
		d     time.Duration
	}{{PhaseIngest, e.Ingest}, {PhaseSeal, e.Seal}, {PhaseClassify, e.Classify}} {
		in.runDuration.Record(ctx, p.d.Seconds(), f.attrs(PhaseKey.String(p.phase)))
	}
	for dir, n := range e.IO {
		in.runIO.Record(ctx, clamp(n), f.attrs(DirectionKey.String(directions[dir])))
	}
	in.runFiles.Record(ctx, clamp(e.Files), f.attrs())
	in.runMemoryPeak.Record(ctx, max(e.MemoryPeak, 0), f.attrs())
	in.runMemoryUsage.Record(ctx, max(e.MemoryUsage, 0), f.attrs())
	in.runDiskPeak.Record(ctx, max(e.DiskPeak, 0), f.attrs())
	gib := float64(e.Data) / (1 << 30)
	for i, p := range [...]struct {
		phase string
		wall  time.Duration
	}{{PhaseIngest, e.Ingest}, {PhaseSeal, e.Seal}, {PhaseClassify, e.Classify}} {
		phase := PhaseKey.String(p.phase)
		in.runConcurrency.Record(ctx, max(e.Concurrency[i], 0), f.attrs(phase))
		compute := max(e.Compute[i], 0).Seconds()
		in.runCompute.Record(ctx, compute, f.attrs(phase))
		// A run of no data has no cost per GiB.
		if e.Data > 0 {
			in.runCost.Record(ctx, max(p.wall, 0).Seconds()/gib, f.attrs(phase, CostKindKey.String(CostWall)))
			in.runCost.Record(ctx, compute/gib, f.attrs(phase, CostKindKey.String(CostCompute)))
		}
	}
}

// AddTime adds t, the time a run spent in phase by activity since the last
// call, to venn.time. It is called at the end of each stream, spill, Seal
// and join task, and once a file is closed: a few calls of the instrument,
// and none per record.
func (in *Instruments) AddTime(ctx context.Context, r Run, phase string, t *Times) {
	p := PhaseKey.String(phase)
	for a, d := range t {
		if d > 0 {
			in.spent.Add(ctx, d.Seconds(), r.attrs(append([]attribute.KeyValue{p}, activityAttrs[a]...)...))
		}
	}
}

// Spilled counts one spill of a run r in venn.memory.spills: trigger is
// what made it, one of the Trigger constants, and by the algorithm of the
// run whose reservation made it, empty if no run's did. It is called once
// per spill.
func (in *Instruments) Spilled(ctx context.Context, r Run, trigger, by string) {
	in.spills.Add(ctx, 1, r.attrs(TriggerKey.String(trigger), TriggerAlgKey.String(by)))
}

// MemoryGranted records, in venn.classify.memory.granted, the memory a
// Classify of r planned over what it would have if no other run held
// memory. It is called once per Classify, when planned.
func (in *Instruments) MemoryGranted(ctx context.Context, r Run, granted float64) {
	in.memoryGranted.Record(ctx, granted, r.attrs())
}

// RecordIO adds what a run's calls to its files did in phase to venn.disk.io,
// venn.disk.operations, venn.disk.operation_time, venn.fs.operations and
// venn.fs.operation_time, and what their blocks' codecs did to
// venn.codec.bytes and venn.codec.time, which carry no phase. It is called
// once a file is closed, or a task done, with the calls since: a few calls
// of the instruments, and none per read, write or block.
func (in *Instruments) RecordIO(ctx context.Context, r Run, phase string, c *IO) {
	p := PhaseKey.String(phase)
	for dir, n := range c.Bytes {
		d := DirectionKey.String(directions[dir])
		if n > 0 {
			in.diskIO.Add(ctx, clamp(n), r.attrs(p, d))
		}
		for size, name := range IOSizes {
			ops := c.Ops[dir][size]
			if ops[0]+ops[1] == 0 {
				continue
			}
			s := IOSizeKey.String(name)
			for pattern, name := range [2]string{PatternRandom, PatternSequential} {
				if ops[pattern] > 0 {
					in.diskOps.Add(ctx, clamp(ops[pattern]), r.attrs(p, d, s, PatternKey.String(name)))
				}
			}
			in.diskOpTime.Add(ctx, c.Time[dir][size].Seconds(), r.attrs(p, d, s))
		}
	}
	for op, n := range c.FS {
		if n > 0 {
			o := FSOpKey.String(fsOps[op])
			in.fsOps.Add(ctx, clamp(n), r.attrs(p, o))
			in.fsOpTime.Add(ctx, c.FSTime[op].Seconds(), r.attrs(p, o))
		}
	}
	for i, codec := range codecs {
		for trial := range c.CodecBytes[i] {
			kc, kt := CodecKey.String(codec), TrialKey.Bool(trial == 1)
			for stage, n := range c.CodecBytes[i][trial] {
				if n > 0 {
					in.codecBytes.Add(ctx, clamp(n), r.attrs(kc, StageKey.String(stages[stage]), kt))
				}
			}
			for op, d := range c.CodecTime[i][trial] {
				if d > 0 {
					in.codecTime.Add(ctx, d.Seconds(), r.attrs(kc, CodecOpKey.String(codecOps[op]), kt))
				}
			}
		}
	}
}

// ReadStreams records the run files a Seal's merges or a Classify read at
// once in venn.disk.read_streams: files times workers. It is called once
// per Seal that merged and per Classify, when planned.
func (in *Instruments) ReadStreams(ctx context.Context, r Run, phase string, streams int) {
	in.readStreams.Record(ctx, int64(max(streams, 0)), r.attrs(PhaseKey.String(phase)))
}

// StreamSide is what one committed Ingest stream gathered of one side.
type StreamSide struct {
	Side        string // venn.side: left or right
	Records     uint64
	OrderBreaks uint64
	// Keys and values per log2 size class: element i is class i.
	KeySizes, ValueSizes []uint64
}

// RecordStream records what a committed Ingest stream gathered: its keys and
// values per size class in venn.data.sizes, and, for each side it had
// records of, its order breaks in venn.data.order.breaks. It is called once
// per stream, at its end.
func (in *Instruments) RecordStream(ctx context.Context, r Run, sides [2]StreamSide) {
	for _, s := range sides {
		if s.Records == 0 {
			continue
		}
		in.orderBreaks.Record(ctx, clamp(s.OrderBreaks), r.attrs(SideKey.String(s.Side), ScopeKey.String(ScopeStream)))
		for _, p := range [...]struct {
			part   string
			counts []uint64
		}{{PartKeys, s.KeySizes}, {PartValues, s.ValueSizes}} {
			for class, n := range p.counts {
				if n > 0 {
					in.dataSizes.Add(ctx, clamp(n), r.attrs(SideKey.String(s.Side), PartKey.String(p.part), ClassKey.Int(class)))
				}
			}
		}
	}
}

// IngestMessage records the size of one Ingest message of side, as
// decoded, in venn.ingest.message.size.
func (in *Instruments) IngestMessage(ctx context.Context, r Run, side string, size int64) {
	in.messageSize.Record(ctx, size, r.attrs(SideKey.String(side)))
}

// SealSide is one side's data shape at Seal.
type SealSide struct {
	Side                 string // venn.side: left or right
	Smaller              bool   // venn.side.smaller: fewer bytes, or the left on a tie
	Records              uint64
	KeyBytes, ValueBytes uint64
	OrderBreaks          uint64
	// The partition skew at each partition count, none for a side with no
	// bytes.
	Skew []PartitionSkew
}

// PartitionSkew is the largest of a number of partitions' bytes over their
// mean.
type PartitionSkew struct {
	Partitions int // venn.partitions
	Skew       float64
}

// SampledKey is what a run's key sample counted of one key.
type SampledKey struct {
	KeySize    uint64
	Records    [2]uint64 // per side, in the order of Seal.Sides
	ValueBytes [2]uint64 // per side
	// The size of the key's Match, as sort_merge measures it for HOT_KEY.
	// 0 unless the key is on both sides.
	MatchSize uint64
}

// Seal is a run's data shape at Seal.
type Seal struct {
	Sides [2]SealSide
	// The committed Ingest streams, and the most of them open at once.
	Streams, MaxConcurrent uint64
	// The share of bytes that arrived while both sides were arriving.
	Overlap float64
	// Distinct non-empty keys, estimated from the key sample.
	LeftOnly, RightOnly, Both uint64
	// Every key in the key sample.
	Sampled []SampledKey
	// Each algorithm's estimated need over what it gets by default.
	Fits []EstimateFit
}

// EstimateFit is the memory an algorithm would need for a run over what it
// gets with its default settings.
type EstimateFit struct {
	Algorithm  string // venn.estimate.algorithm: sort_merge, hash or grace
	Partitions int    // venn.partitions, for grace; 0 for the others
	Fit        float64
}

// RecordSeal records a run's data shape, once, when it is sealed:
// venn.data.records, venn.data.bytes, venn.data.order.breaks of scope
// run, venn.ingest.streams, venn.ingest.sides.overlap, venn.data.keys,
// venn.data.partition.skew, venn.estimate.fit, and, per sampled key, venn.data.key.size,
// venn.data.records_per_key and venn.data.match.size: a few calls per
// sampled key, and none per record.
func (in *Instruments) RecordSeal(ctx context.Context, f Final, s Seal) {
	var perSide [2]metric.MeasurementOption
	for i, d := range s.Sides {
		side := []attribute.KeyValue{SideKey.String(d.Side), SmallerKey.Bool(d.Smaller)}
		in.dataRecords.Record(ctx, clamp(d.Records), f.attrs(side...))
		in.dataBytes.Record(ctx, clamp(d.KeyBytes), f.attrs(append(side, PartKey.String(PartKeys))...))
		in.dataBytes.Record(ctx, clamp(d.ValueBytes), f.attrs(append(side, PartKey.String(PartValues))...))
		in.orderBreaks.Record(ctx, clamp(d.OrderBreaks), f.attrs(SideKey.String(d.Side), ScopeKey.String(ScopeRun)))
		for _, p := range d.Skew {
			in.skew.Record(ctx, p.Skew, f.attrs(SideKey.String(d.Side), PartitionsKey.Int(p.Partitions)))
		}
		perSide[i] = f.attrs(SideKey.String(d.Side))
	}
	in.streams.Record(ctx, clamp(s.Streams), f.attrs(StatKey.String(StatTotal)))
	in.streams.Record(ctx, clamp(s.MaxConcurrent), f.attrs(StatKey.String(StatMaxConcurrent)))
	in.sidesOverlap.Record(ctx, s.Overlap, f.attrs())
	for _, r := range [...]struct {
		region string
		keys   uint64
	}{{RegionLeftOnly, s.LeftOnly}, {RegionRightOnly, s.RightOnly}, {RegionBoth, s.Both}} {
		in.dataKeys.Record(ctx, clamp(r.keys), f.attrs(RegionKey.String(r.region)))
	}
	for _, e := range s.Fits {
		kvs := []attribute.KeyValue{EstimateKey.String(e.Algorithm)}
		if e.Partitions > 0 {
			kvs = append(kvs, PartitionsKey.Int(e.Partitions))
		}
		in.estimateFit.Record(ctx, e.Fit, f.attrs(kvs...))
	}
	final := f.attrs()
	for _, k := range s.Sampled {
		in.keySize.Record(ctx, clamp(k.KeySize), final)
		for i, n := range k.Records {
			in.recordsPerKey.Record(ctx, clamp(n), perSide[i])
		}
		if k.MatchSize > 0 {
			in.matchSize.Record(ctx, clamp(k.MatchSize), final)
		}
	}
}

// BlockSorted adds the time one block's sort took, in phase, to
// venn.sort_merge.sort.time. It is called once per block.
func (in *Instruments) BlockSorted(ctx context.Context, r Run, phase string, d time.Duration) {
	in.sortTime.Add(ctx, d.Seconds(), r.attrs(PhaseKey.String(phase)))
}

// SpillMerged adds the time one spill's merge took to
// venn.sort_merge.spill.merge.time. It is called once per spill.
func (in *Instruments) SpillMerged(ctx context.Context, r Run, d time.Duration) {
	in.spillMergeTime.Add(ctx, d.Seconds(), r.attrs())
}

// SealMerges counts the merges a Seal considered in
// venn.sort_merge.seal.merges: merged, those it wrote, and skipped, those
// it left undone for want of memory. It is called once per Seal that
// considered merges.
func (in *Instruments) SealMerges(ctx context.Context, r Run, merged, skipped int) {
	if merged > 0 {
		in.sealMerges.Add(ctx, int64(merged), r.attrs(MergeKey.String(MergeMerged)))
	}
	if skipped > 0 {
		in.sealMerges.Add(ctx, int64(skipped), r.attrs(MergeKey.String(MergeSkipped)))
	}
}

// JoinPlanned records the join workers a Classify planned, and what kept
// them below the parallelism it wanted, in venn.sort_merge.join.workers.
// It is called once per Classify, when it is planned.
func (in *Instruments) JoinPlanned(ctx context.Context, r Run, workers int, reason string) {
	in.joinWorkers.Record(ctx, int64(max(workers, 0)), r.attrs(LimitKey.String(reason)))
}

// FellBack counts a run that fell back, in venn.join.fallbacks, by the
// stage, ingest or seal, and the reason, such as build_too_large. It is
// called once per run that falls back, when it does.
func (in *Instruments) FellBack(ctx context.Context, r Run, stage, reason string) {
	in.fallbacks.Add(ctx, 1, r.attrs(FbStageKey.String(stage), FbReasonKey.String(reason)))
}

// HashNeed records what a hash Classify of the run would hold, bytes, as
// its probe pass measured it, in venn.hash.need. It is called once per
// probe pass, whether the run fits or not.
func (in *Instruments) HashNeed(ctx context.Context, r Run, bytes int64) {
	in.hashNeed.Record(ctx, max(bytes, 0), r.attrs())
}

// RegionTotals is the records and value bytes of one side in one region of
// a run's results.
type RegionTotals struct {
	Side                string // venn.side: left or right
	Region              string // venn.region: left_only, right_only or both
	Records, ValueBytes uint64
}

// Results is a run's results' totals, counted before the request's region
// filter.
type Results struct {
	// left_only of the left, right_only of the right, and both of each.
	Regions      [4]RegionTotals
	Matches      uint64
	LargestMatch uint64 // bytes, as HOT_KEY measures a Match
}

// RecordResults records a run's results' totals, at its end:
// venn.classify.records and venn.classify.bytes per side and region,
// venn.classify.matches, and, if the run has a Match, its largest in
// venn.classify.match.max. It is called once per run.
func (in *Instruments) RecordResults(ctx context.Context, f Final, r Results) {
	for _, t := range r.Regions {
		attrs := f.Run.attrs(SideKey.String(t.Side), RegionKey.String(t.Region))
		in.classifyRecords.Add(ctx, clamp(t.Records), attrs)
		in.classifyBytes.Add(ctx, clamp(t.ValueBytes), attrs)
	}
	in.classifyMatches.Add(ctx, clamp(r.Matches), f.Run.attrs())
	if r.Matches > 0 {
		in.matchMax.Record(ctx, clamp(r.LargestMatch), f.attrs())
	}
}

// ClassifySent adds the encoded bytes of the batches a Classify sent to
// venn.classify.sent. It is called once per join task that sent any.
func (in *Instruments) ClassifySent(ctx context.Context, r Run, bytes int64) {
	in.classifySent.Add(ctx, bytes, r.attrs())
}

// clamp returns n as an int64, at most MaxInt64.
func clamp(n uint64) int64 { return int64(min(n, math.MaxInt64)) }
