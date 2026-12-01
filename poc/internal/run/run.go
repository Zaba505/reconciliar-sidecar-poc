// Package run manages runs: their IDs, states and limits, and the
// operations of each state (§5.2, §6.2). A run's storage, and its join,
// are its algorithm's, which the manager reaches only through the engine
// interface (internal/engine). CreateRun names the algorithm, with its
// settings, which the manager resolves before it creates the run.
//
// A run is OPEN until it is sealed (SEALED) or an ingest stream that had
// records accepted fails (FAILED). The state is guarded by a per-run
// mutex. Deleting a run cancels the contexts of its open streams, and of
// a Classify in progress, with ErrAborted, so that they end.
//
// Each run reserves its memory through an Account of the pool, and its
// disk through an account of the Disk, so that its peaks and its memory
// over time are its own. Each run is one Spillable of the pool, which
// spills it through its Store, into its directory, runs/<run_id> in the
// data directory, through the Manager's one aligned write buffer. The
// manager measures each run's data shape as its records arrive, which no
// algorithm does.
package run

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/z5labs/humus"
	"google.golang.org/protobuf/encoding/protojson"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/engine"
	"poc/internal/engine/hash"
	"poc/internal/engine/sortmerge"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/metrics"
	"poc/internal/record"
	"poc/internal/spill"
	"poc/internal/workload"
)

// Error is a failure with a reason of the API's (§6.4).
type Error struct {
	Reason vennv1.ErrorReason
	Detail string
}

func (e *Error) Error() string { return e.Detail }

func errorf(reason vennv1.ErrorReason, format string, args ...any) *Error {
	return &Error{Reason: reason, Detail: fmt.Sprintf(format, args...)}
}

// SettingsKey is the attribute of "run created" that carries the run's
// algorithm with its settings resolved, as CreateRunResponse returns them:
// their JSON form, a string, such as {"sort_merge":{"max_join_files":0}}.
// Not a group, as the reports are, because a group drops a message with no
// field set, as sort_merge's default settings are, and with it the
// algorithm.
const SettingsKey = "venn.join.settings"

// SettingsErrorKey is the attribute of "run created", in place of
// SettingsKey, that says why the settings couldn't be logged.
const SettingsErrorKey = "venn.join.settings_error"

// settingsAttr returns the attribute of "run created" that carries
// settings: SettingsKey, their JSON form with the fields' names in
// venn.proto and every setting, zero or not. If they can't be marshalled,
// it is SettingsErrorKey instead, carrying why, so that a reader of the
// logs never takes the error for the settings.
func settingsAttr(settings *vennv1.JoinAlgorithm) slog.Attr {
	b, err := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(settings)
	if err != nil {
		return slog.String(SettingsErrorKey, err.Error())
	}
	// protojson varies its spacing from build to build.
	var buf bytes.Buffer
	if err := json.Compact(&buf, b); err != nil {
		return slog.String(SettingsErrorKey, err.Error())
	}
	return slog.String(SettingsKey, buf.String())
}

// ErrAborted ends the open streams of a run that was deleted.
var ErrAborted = errors.New("the run was deleted")

// ParseID returns the run ID id holds, or an INVALID_REQUEST Error unless
// it is a UUIDv7 in canonical lowercase form.
func ParseID(id *vennv1.RunId) (string, error) {
	s := id.GetValue()
	u, err := uuid.Parse(s)
	if err != nil || u.Version() != 7 || u.Variant() != uuid.RFC4122 || u.String() != s {
		return "", invalid("run_id is not a UUIDv7 in canonical lowercase form")
	}
	return s, nil
}

// Config is the Manager's share of the settings.
type Config struct {
	DataDir          string
	MaxRuns          int
	OutputBatchBytes int64
	JoinParallelism  int
	MaxMatchBytes    int64                // 0 means a worker's share of the budget
	SpillCodec       spill.Codec          // of run files' blocks; None writes no blocks
	Workloads        []string             // VENN_WORKLOADS: the workload labels recorded; nil, the first 8 distinct
	InstanceID       string               // the sidecar's service.instance.id, for run reports
	Dir              spill.Dir            // the data directory, as spill.ProbeDir described it, for run reports
	Logger           *slog.Logger         // nil discards
	Metrics          *metrics.Instruments // nil records nothing
}

// Manager holds every run. It is safe for concurrent use.
type Manager struct {
	fsys humus.FS
	pool *mem.Pool
	disk *spill.Disk
	cfg  Config
	log  *slog.Logger
	inst *metrics.Instruments
	// sidecar is the sidecar every run report carries. Nothing changes it.
	sidecar *vennv1.Sidecar
	// hash hashes a key: record.Hash, which a test may count the calls of.
	hash func(key []byte) uint64
	// noShape makes Ingest count only what v1 did, so that a benchmark can
	// tell what gathering data shape costs.
	noShape bool

	// spill is the write buffer of every spill, reserved for the Manager's
	// life.
	spill *engine.SpillBuffer
	// algos is every algorithm the sidecar has, by name: one per member of
	// JoinAlgorithm's oneof.
	algos map[string]engine.Algorithm
	// workloads decides what each run's workload label is recorded as.
	workloads *workload.Recorder

	// activity counts the runs, from their creation to their deletion, for
	// each phase's concurrency.
	activity *measure.Activity

	mu   sync.Mutex
	runs map[string]*Run
}

// NewManager returns a Manager whose runs reserve memory from pool and
// keep their files in cfg.DataDir/runs on fsys, spilled through disk. It
// makes pool spill the runs' buffers. It fails if pool can't hold the
// write buffer and its encoder, or its codec trial.
func NewManager(fsys humus.FS, pool *mem.Pool, disk *spill.Disk, cfg Config) (*Manager, error) {
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	inst := cfg.Metrics
	if inst == nil {
		inst = metrics.Discard()
	}
	algos := map[string]engine.Algorithm{}
	for _, a := range []engine.Algorithm{sortmerge.Algorithm{}, hash.Algorithm{}} {
		algos[a.Name()] = a
	}
	wb, err := engine.NewSpillBuffer(pool, cfg.SpillCodec, sortmerge.BlockSize(pool.Limit()))
	if err != nil {
		return nil, err
	}
	sidecar := &vennv1.Sidecar{
		Id:                cfg.InstanceID,
		MemoryBudgetBytes: uint64(pool.Limit()),
		DiskLimitBytes:    uint64(disk.Limit()),
		JoinParallelism:   uint32(cfg.JoinParallelism),
		MaxRuns:           uint32(cfg.MaxRuns),
		SpillCodec:        wb.Format().Codec.String(),
		DataDirFsType:     cfg.Dir.FSType,
		DataDirDirectIo:   cfg.Dir.DirectIO,
	}
	m := &Manager{fsys: fsys, pool: pool, disk: disk, cfg: cfg, log: log, inst: inst, sidecar: sidecar, hash: record.Hash, spill: wb,
		algos: algos, workloads: workload.NewRecorder(cfg.Workloads, log), activity: &measure.Activity{}, runs: map[string]*Run{}}
	pool.SetSource(m.spillable)
	return m, nil
}

// settingsOf returns the sidecar's settings a run's storage uses.
func (m *Manager) settingsOf() engine.Settings {
	return engine.Settings{
		OutputBatchBytes: m.cfg.OutputBatchBytes,
		JoinParallelism:  m.cfg.JoinParallelism,
		MaxMatchBytes:    m.cfg.MaxMatchBytes,
	}
}

// spillable returns every run not being deleted.
func (m *Manager) spillable() []mem.Spillable {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []mem.Spillable
	for _, r := range m.runs {
		if !r.isDeleted() {
			out = append(out, r)
		}
	}
	return out
}

// Counts returns the runs in each state, but those being deleted.
func (m *Manager) Counts() metrics.RunCounts {
	m.mu.Lock()
	runs := slices.Collect(maps.Values(m.runs))
	m.mu.Unlock()
	var c metrics.RunCounts
	for _, r := range runs {
		r.mu.Lock()
		switch {
		case r.deleted:
		case r.state == Open:
			c.Open++
		case r.state == Sealed:
			c.Sealed++
		case r.state == Failed:
			c.Failed++
		}
		r.mu.Unlock()
	}
	return c
}

// Algorithms returns the names of the algorithms the sidecar has, sorted.
func (m *Manager) Algorithms() []string { return slices.Sorted(maps.Keys(m.algos)) }

// resolve returns the algorithm settings names and its settings, resolved:
// with every setting left unset filled in with its default. It returns an
// INVALID_REQUEST Error if settings names no algorithm, or one the sidecar
// doesn't have, listing those it has, or if the algorithm refuses its
// settings, naming the field.
func (m *Manager) resolve(settings *vennv1.JoinAlgorithm) (engine.Algorithm, *vennv1.JoinAlgorithm, error) {
	has := strings.Join(m.Algorithms(), ", ")
	if settings == nil {
		return nil, nil, invalid("join_algorithm is required: name one of the algorithms this sidecar has: %s", has)
	}
	msg := settings.ProtoReflect()
	fd := msg.WhichOneof(msg.Descriptor().Oneofs().ByName("algorithm"))
	if fd == nil {
		// A member of the oneof this sidecar doesn't have arrives as an
		// unknown field, with no member set.
		if err := engine.CheckUnknown("join_algorithm", settings); err != nil {
			if se, ok := errors.AsType[*engine.SettingError](err); ok {
				return nil, nil, invalid("join_algorithm names algorithm %s, which this sidecar doesn't have: it has %s", se.Field, has)
			}
			return nil, nil, invalid("join_algorithm names an algorithm this sidecar doesn't have (%v): it has %s", err, has)
		}
		return nil, nil, invalid("join_algorithm names no algorithm: name one of the algorithms this sidecar has: %s", has)
	}
	algo, ok := m.algos[string(fd.Name())]
	if !ok {
		return nil, nil, invalid("join_algorithm names %s, which this sidecar doesn't have: it has %s", fd.Name(), has)
	}
	resolved, err := algo.Resolve(settings)
	if err != nil {
		// The error names the field: "sort_merge settings: field 7 is
		// unknown to this sidecar".
		return nil, nil, invalid("%v", err)
	}
	return algo, resolved, nil
}

func invalid(format string, args ...any) *Error {
	return errorf(vennv1.ErrorReason_ERROR_REASON_INVALID_REQUEST, format, args...)
}

// Create creates an OPEN run of the algorithm settings names, labelled
// label, and returns its ID and the settings resolved. Settings the sidecar
// refuses, and a malformed label, are an INVALID_REQUEST Error, before
// anything is created. The run's metrics and log records carry the label as
// the sidecar records it (venn.workload): itself, or "other". It counts the
// run in venn.run.created and logs "run created", and its deletion counts
// it in venn.run.ended.
func (m *Manager) Create(settings *vennv1.JoinAlgorithm, label string) (string, *vennv1.JoinAlgorithm, error) {
	algo, resolved, err := m.resolve(settings)
	if err != nil {
		return "", nil, err
	}
	if err := workload.Check(label); err != nil {
		return "", nil, invalid("workload %v", err)
	}
	u, err := uuid.NewV7()
	if err != nil {
		return "", nil, err
	}
	id := u.String()
	// A label takes one of the first 8 places here, even if the run is
	// then refused as TOO_MANY_RUNS: the client's retry carries it again.
	rec := measure.New(m.inst, metrics.Run{Algorithm: algo.Name(), Workload: m.workloads.Record(label)}, m.sidecar, m.cfg.OutputBatchBytes, m.activity)
	dacct := m.disk.Account()
	r := &Run{
		m:     m,
		id:    id,
		dir:   engine.NewDir(m.fsys, filepath.Join(m.cfg.DataDir, "runs", id), dacct),
		rec:   rec,
		dacct: dacct,
		// Until Create counts it, so that a Delete before then doesn't
		// count an end the run never had a start for.
		uncounted: true,
		cancels:   map[int]context.CancelCauseFunc{},
	}
	r.acct = m.pool.NewAccount(r)
	r.store = algo.NewRun(engine.Env{
		Memory:   r.acct,
		Disk:     dacct,
		Dir:      r.dir,
		Spill:    m.spill,
		Settings: m.settingsOf,
		Recorder: rec,
		Spilling: r.spilling,
		FellBack: r.fellBack,
	}, resolved)

	m.mu.Lock()
	if len(m.runs) >= m.cfg.MaxRuns {
		m.mu.Unlock()
		return "", nil, errorf(vennv1.ErrorReason_ERROR_REASON_TOO_MANY_RUNS, "%d runs exist, the most VENN_MAX_RUNS allows", len(m.runs))
	}
	m.runs[id] = r
	m.activity.Add(1)
	m.mu.Unlock()

	if err := r.dir.Create(); err != nil {
		_ = m.Delete(id)
		return "", nil, fmt.Errorf("create run directory: %w", err)
	}
	r.mu.Lock()
	if !r.deleted { // else Close deleted it already, and it is gone
		r.uncounted = false
		m.inst.RunCreated(context.Background(), r.Attrs())
		args := []any{"venn.run_id", id, "venn.join.algorithm", r.Attrs().Algorithm, "venn.workload", r.Attrs().Workload}
		if r.Attrs().Workload != label {
			// Recorded as other: the client's label, which logs can carry,
			// so that the run can still be found by it.
			args = append(args, workload.LabelKey, label)
		}
		m.log.Info("run created", append(args, settingsAttr(resolved))...)
	}
	r.mu.Unlock()
	return id, resolved, nil
}

// Get returns the run with id, which ParseID returned, or a RUN_NOT_FOUND
// Error.
func (m *Manager) Get(id string) (*Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.runs[id]
	if !ok {
		return nil, errNotFound()
	}
	return r, nil
}

func errNotFound() *Error {
	return errorf(vennv1.ErrorReason_ERROR_REASON_RUN_NOT_FOUND, "no such run")
}

// Delete deletes the run with id, if there is one: it aborts the run's
// streams, frees its memory and removes its files. A Delete of a run that
// is already being deleted returns once that deletion is done.
func (m *Manager) Delete(id string) error {
	m.mu.Lock()
	r := m.runs[id]
	m.mu.Unlock()
	if r == nil {
		return nil
	}
	// The run stays listed until its files are gone, so that a concurrent
	// Delete finds it and waits.
	err := r.delete()
	m.mu.Lock()
	if m.runs[id] == r {
		delete(m.runs, id)
		m.activity.Add(-1)
	}
	m.mu.Unlock()
	return err
}

// Close deletes every run. It is the App's OnStop function.
func (m *Manager) Close(context.Context) error {
	m.mu.Lock()
	ids := slices.Collect(maps.Keys(m.runs))
	m.mu.Unlock()
	var errs []error
	for _, id := range ids {
		errs = append(errs, m.Delete(id))
	}
	return errors.Join(errs...)
}

// Pool returns the Manager's memory pool.
func (m *Manager) Pool() *mem.Pool { return m.pool }

// State is a run's state.
type State int

const (
	Open State = iota
	Sealed
	Failed
)

// sideTotals is one side's data shape, and its records with an empty
// key.
type sideTotals struct {
	measure.Side
	empty uint64
}

// Run is one run. It is safe for concurrent use. It is the Spillable the
// pool spills its records through.
type Run struct {
	m   *Manager
	id  string
	dir *engine.Dir
	rec *measure.Recorder // the run's attributes, report and end metrics
	// store is the run's storage, its algorithm's, and join the Join its
	// Seal returned, set once the run is SEALED.
	store engine.Store
	join  engine.Join
	// acct is the run's memory, and dacct its files': every reservation of
	// the run's goes through them.
	acct  *mem.Account
	dacct *spill.DiskAccount
	// The run's memory and files at their most before Seal, over every
	// SealRun that failed too, guarded by sealMu.
	ingestMem, ingestDisk int64
	// waited is the time the run's reservations had waited, by cause, when
	// a span of the run last took it.
	waitMu sync.Mutex
	waited [2]time.Duration

	deleteOnce sync.Once
	deleteErr  error

	sealMu sync.Mutex // held while Seal writes
	keysMu sync.Mutex // held while the key sample is reserved

	// mu guards what follows. Nothing reserves memory while holding it: a
	// reservation may spill runs, which takes their mu, this run's
	// included, and counts a spill another run's reservation made in that
	// run's sink, under its mu, while the pool's spillMu is held.
	mu         sync.Mutex
	state      State
	deleted    bool
	cancels    map[int]context.CancelCauseFunc // of the contexts from WithContext
	nextCancel int
	streams    int  // open ingest streams
	sealing    bool // Seal is writing
	committed  uint32
	totals     [2]sideTotals
	// keys is the run's key sample and hash ranges, from its first Ingest
	// message, which reserves them under keysMu, to its Seal, its failure
	// or its deletion, which release them.
	keys        *measure.Keys
	sealed      *vennv1.SealRunResponse
	classifying bool
	// classifyIO counts the calls to the run's files of the Classify in
	// progress, if any.
	classifyIO *measure.ClassifyIO
	// For venn.run.ended: a Classify ended OK, a Classify began, and the
	// run is not counted in venn.run.created (yet), so its end isn't
	// either.
	classified, classifyBegan, uncounted bool
}

// Attrs returns the attributes of every metric about the run.
func (r *Run) Attrs() metrics.Run { return r.rec.Attrs() }

// WithContext returns a context derived from parent that is also
// cancelled, with cause ErrAborted, when the run is deleted. The run's
// deletion cancels it before returning.
func (r *Run) WithContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(parent)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.deleted {
		cancel(ErrAborted)
		return ctx, func() { cancel(nil) }
	}
	key := r.nextCancel
	r.nextCancel++
	r.cancels[key] = cancel
	return ctx, func() {
		r.mu.Lock()
		delete(r.cancels, key)
		r.mu.Unlock()
		cancel(nil)
	}
}

// stateErr returns the Error for an operation that needs the run to be in
// want, or nil if it is. r.mu must be held.
func (r *Run) stateErr(want State) error {
	switch {
	case r.deleted:
		return errNotFound()
	case r.state == want && !(want == Open && r.sealing):
		return nil
	case r.state == Failed:
		return errorf(vennv1.ErrorReason_ERROR_REASON_RUN_FAILED, "the run failed; delete it and rerun")
	case r.state == Open && r.sealing && want == Open:
		return errorf(vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE, "the run is being sealed")
	case r.state == Open:
		return errorf(vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE, "the run is not sealed")
	default:
		return errorf(vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE, "the run is sealed")
	}
}

// delete deletes the run, once. Concurrent calls return when it is done.
func (r *Run) delete() error {
	r.deleteOnce.Do(func() { r.deleteErr = r.remove() })
	return r.deleteErr
}

func (r *Run) remove() error {
	r.mu.Lock()
	r.deleted = true
	for _, cancel := range r.cancels {
		cancel(ErrAborted)
	}
	classifying := r.classifying
	// A Classify in progress counts the run's end when it ends, so that
	// its outcome is known.
	if !classifying {
		r.ended()
	}
	r.freeKeys()
	r.mu.Unlock()

	// Once no file of the run is being written: a Seal's merge in progress
	// still replaces the Store's files until it ends. A Classify still reads
	// the run's memory until it sees the abort, so it frees it when it ends.
	// Otherwise the pool would credit memory the Classify still holds.
	var free func()
	if !classifying {
		free = r.store.Free
	}
	return r.dir.Remove(free)
}

// ended counts the run's end in venn.run.ended, once it is deleted and no
// Classify is in progress. r.mu must be held.
func (r *Run) ended() {
	if r.uncounted {
		return
	}
	outcome := metrics.Unclassified
	switch {
	case r.classified:
		outcome = metrics.Classified
	case r.state == Failed || r.classifyBegan:
		outcome = metrics.Failed
	}
	r.m.inst.RunEnded(context.Background(), r.Attrs(), outcome)
}

func (r *Run) isDeleted() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deleted
}

// SpillSize returns the memory spilling the run would release now.
func (r *Run) SpillSize() int64 { return r.store.SpillSize() }

// takeWaits returns the time the run's reservations waited since the last
// takeWaits, by cause: mem.WaitOwn, mem.WaitOther. A span of the run takes
// them when it ends, once its reservations are done: every reservation of
// the run's is made in one of its spans, and its phases follow one
// another, so the waits a span takes are of its phase.
func (r *Run) takeWaits() [2]time.Duration {
	w := r.acct.Waits()
	r.waitMu.Lock()
	defer r.waitMu.Unlock()
	var d [2]time.Duration
	for c := range d {
		d[c] = w[c].Time - r.waited[c]
		r.waited[c] = w[c].Time
	}
	return d
}

// takePeaks returns the run's memory and files at their most since the
// last takePeaks, and starts a new window: a phase's.
func (r *Run) takePeaks() measure.Peaks {
	return measure.Peaks{MemoryPeak: r.acct.TakePeak(), DiskPeak: r.dacct.TakePeak()}
}

// spillCause is what made a spill of the run: its trigger, one of
// metrics' Trigger constants, the algorithm of the run whose reservation
// made it, and that run, if it is another.
type spillCause struct {
	trigger, by string
	other       *Run
}

// Spill spills the run's Store, unless the run was deleted: the pool spills
// it for by's reservation.
func (r *Run) Spill(by *mem.Account) error { return r.store.Spill(by) }

// spilling returns what makes a spill of the run now, for by's
// reservation, and false if the run was deleted: the Store's
// Env.Spilling.
func (r *Run) spilling(by *mem.Account) (engine.Spill, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.deleted {
		return engine.Spill{}, false
	}
	c := r.causeOf(by)
	sp := engine.Spill{Trigger: c.trigger, By: c.by, Sink: r.ioSink()}
	if o := c.other; o != nil {
		// On the other run's goroutine, which holds the pool's spillMu:
		// taking its r.mu is safe because no run reserves memory while
		// holding its r.mu (see Run.mu).
		sp.Caused = func() { o.sink().Caused() }
	}
	return sp, true
}

// causeOf returns the cause of a spill of the run for by's reservation.
// r.mu must be held.
func (r *Run) causeOf(by *mem.Account) spillCause {
	if by == nil {
		return spillCause{trigger: metrics.TriggerOther}
	}
	if by.Owner() == mem.Spillable(r) {
		c := spillCause{trigger: metrics.TriggerOwn, by: r.Attrs().Algorithm}
		switch {
		case r.classifyIO != nil || r.state == Sealed:
			c.trigger = metrics.TriggerClassify
		case r.sealing:
			c.trigger = metrics.TriggerSeal
		}
		return c
	}
	c := spillCause{trigger: metrics.TriggerOther}
	if o, ok := by.Owner().(*Run); ok {
		c.by, c.other = o.Attrs().Algorithm, o
	}
	return c
}

// sink returns where the run's calls to its files and its spills are
// counted now.
func (r *Run) sink() measure.Sink {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ioSink()
}

// ioSink returns where the calls to the run's files are counted now, and
// its spills: in the phase the run is in, and in the Classify in progress,
// if any. r.mu must be held.
func (r *Run) ioSink() measure.Sink {
	switch {
	case r.classifyIO != nil:
		return r.classifyIO
	case r.state == Sealed:
		return r.rec.IO(metrics.PhaseClassify)
	case r.sealing:
		return r.rec.IO(metrics.PhaseSeal)
	}
	return r.rec.IO(metrics.PhaseIngest)
}

// Ingest is one open ingest stream of a run. It gathers the stream's data
// shape in plain counters of its own, reserved from the pool while it is
// open, and merges them into the run's when it commits. The run's key
// sample it adds to as records are accepted, a message's records under one
// lock, or a few.
type Ingest struct {
	r      *Run
	stream measure.Stream
	totals [2]sideTotals
	// ranges is each side's bytes per range of the hash.
	ranges [2]measure.Ranges
	// pending holds the records of the message being appended whose hash
	// passed the sample's cutoff, np of them, until they are added to the
	// sample.
	pending [128]candidate
	np      int
	// last holds a copy of the last key of each side, to which the next
	// message's first key is compared, while seen says there is one.
	// lastBytes is reserved for them.
	last      [2][]byte
	seen      [2]bool
	lastBytes int64
	accepted  bool // a record was appended
	failRun   bool // the disk limit was hit
	done      bool // committed or abandoned
	released  bool // the stream's reservation was released
	// begun is when the stream began, and client the time it waited for
	// the client's messages since, until timed, once its time is counted.
	begun  time.Time
	client time.Duration
	timed  bool
}

// candidate is a record of a message, the i-th, of hash hash, whose hash
// passed the key sample's cutoff.
type candidate struct {
	hash uint64
	i    int
}

// streamBytes is what an open stream reserves for its counters.
const streamBytes = int64(unsafe.Sizeof(Ingest{}))

// BeginIngest opens an ingest stream on an OPEN run. The caller must call
// Commit or Abandon. It reserves the stream's counters from the pool, and
// fails with the error of the reservation. If making room for them hit the
// disk limit, the run fails, as it does when an Append hits it.
func (r *Run) BeginIngest() (*Ingest, error) {
	r.mu.Lock()
	err := r.stateErr(Open)
	r.mu.Unlock()
	if err != nil {
		return nil, err
	}
	// The stream's time begins before its counters are reserved, so that
	// the reservation's wait is in its span. A stream that doesn't open
	// counts that time too.
	begun := time.Now()
	notOpened := func() {
		r.rec.IO(metrics.PhaseIngest).AddTime(&measure.Time{Span: time.Since(begun), Wait: r.takeWaits()})
	}
	// Reserving may spill this run, which takes r.mu: never reserve while
	// holding it.
	if err := r.acct.Reserve(streamBytes); err != nil {
		notOpened()
		if errors.Is(err, spill.ErrDiskExhausted) {
			r.mu.Lock()
			if r.state == Open && !r.deleted {
				r.state = Failed
				r.freeKeys()
			}
			r.mu.Unlock()
		}
		return nil, err
	}
	r.mu.Lock()
	// The run may have changed while the counters were reserved.
	if err := r.stateErr(Open); err != nil {
		r.mu.Unlock()
		r.acct.Release(streamBytes)
		notOpened()
		return nil, err
	}
	r.streams++
	in := &Ingest{r: r, stream: r.rec.StreamBegan(), begun: begun}
	r.mu.Unlock()
	return in, nil
}

// Waited adds d to the time the stream waited for the client's next
// message. The caller times each receive after the first, whose wait came
// before the stream began.
func (in *Ingest) Waited(d time.Duration) { in.client += d }

// countTime counts the stream's time in the run's ingest, once: its span
// from its beginning, the part it waited for the client, and the waits of
// the run's reservations since a span last took them. It is called before
// the stream's end lets the run be sealed.
func (in *Ingest) countTime() {
	if in.timed {
		return
	}
	in.timed = true
	r := in.r
	r.rec.IO(metrics.PhaseIngest).AddTime(&measure.Time{Span: time.Since(in.begun), Client: in.client, Wait: r.takeWaits()})
}

// release gives back the stream's reservation, once.
func (in *Ingest) release() {
	if !in.released {
		in.released = true
		in.r.acct.Release(streamBytes + in.lastBytes)
	}
}

// Append appends one message's records to side. size is the decoded
// message's size, which is reserved while its records are copied: at least
// its keys' bytes. The run's first message reserves its key sample and
// hash ranges too. Each key is hashed once, here, and its hash handed to the
// run's Store.
func (in *Ingest) Append(side record.Side, records []*vennv1.Record, size int64) error {
	r := in.r
	r.mu.Lock()
	err := r.stateErr(Open)
	deleted := r.deleted
	keys := r.keys
	r.mu.Unlock()
	if deleted {
		return ErrAborted
	}
	if err != nil {
		return err
	}
	shape := !r.m.noShape
	// Every message is recorded, accepted or not: its size is what
	// VENN_MAX_RECV_MESSAGE_BYTES is set against.
	if shape {
		r.rec.Message(context.Background(), side, size)
	}

	// The copy of the message's last key, if it is larger than the copy
	// the stream holds, is reserved with the message.
	grow := int64(0)
	if n := len(records); shape && n > 0 {
		grow = max(int64(len(records[n-1].GetKey()))-int64(cap(in.last[side])), 0)
		// The message's reservation covers the copies of keys it admits to
		// the key sample, which it keeps: size must be at least its keys'
		// bytes, as a decoded message's size is.
		var keyBytes int64
		for _, rec := range records {
			keyBytes += int64(len(rec.GetKey()))
		}
		size = max(size, keyBytes)
	}
	if shape && keys == nil {
		var err error
		if keys, err = r.installKeys(); err != nil {
			in.failOnDisk(err)
			return err
		}
	}
	pool := r.acct
	if err := pool.Reserve(size + grow); err != nil {
		in.failOnDisk(err)
		return err
	}
	// kept is what the copies of keys this message's records admitted to
	// the sample take, less what the keys they evicted took: kept from the
	// message's reservation, which covers them, rather than released. It
	// is at most the message's keys' bytes, and so at most size.
	var kept int64
	defer func() { pool.Release(size + grow - kept) }()
	hash := r.m.hash
	// The Store may ask for a record more than once, in order, so the
	// last hash is kept. Asking for record i means every record before it
	// was accepted.
	hashed, h := -1, uint64(0)
	// skipped is the first record of a non-empty key above the sample's
	// cutoff, or -1.
	skipped := -1
	n, err := r.store.Append(side, len(records), func(i int) (uint64, []byte, []byte) {
		k, v := records[i].GetKey(), records[i].GetValue()
		if i != hashed {
			hashed, h = i, hash(k)
			if shape {
				in.ranges[side][measure.HashRange(h)] += uint64(len(k) + len(v))
				switch {
				case len(k) == 0 || keys == nil:
				case h <= keys.Cutoff():
					if in.np == len(in.pending) {
						kept += in.flush(keys, side, records)
					}
					in.pending[in.np] = candidate{hash: h, i: i}
					in.np++
				case skipped < 0:
					skipped = i
				}
			}
		}
		return h, k, v
	})
	if shape {
		if hashed >= n {
			// The record the Store refused was counted when it was asked
			// for: take it out.
			k, v := records[hashed].GetKey(), records[hashed].GetValue()
			in.ranges[side][measure.HashRange(h)] -= uint64(len(k) + len(v))
			if in.np > 0 && in.pending[in.np-1].i >= n {
				in.np--
			}
		}
		kept += in.flush(keys, side, records)
		if skipped >= 0 && skipped < n {
			// An accepted key the sample left out: the run has more keys
			// than it holds.
			keys.Skipped()
		}
	}
	if n > 0 {
		in.accepted = true
		if shape {
			r.rec.Arrived(side, in.count(side, records[:n]))
			if n == len(records) {
				// A failed Append ends the stream, so the last key is kept
				// only when every record was accepted.
				in.keepLast(side, records[n-1].GetKey(), grow)
				grow = 0
			}
		} else {
			in.countV1(side, records[:n])
		}
	}
	switch {
	case errors.Is(err, engine.ErrFreed):
		return ErrAborted
	case errors.Is(err, engine.ErrSealed):
		return errorf(vennv1.ErrorReason_ERROR_REASON_RUN_WRONG_STATE, "the run is sealed")
	case err != nil:
		in.failOnDisk(err)
		return err
	}
	return nil
}

// installKeys reserves the run's key sample and hash ranges and gives them
// to the run, if it has none yet, and returns the run's: nil if the run was
// deleted. Streams whose first messages arrive at once reserve them once.
// It fails with the error of the reservation.
func (r *Run) installKeys() (*measure.Keys, error) {
	r.keysMu.Lock()
	defer r.keysMu.Unlock()
	r.mu.Lock()
	keys := r.keys
	r.mu.Unlock()
	if keys != nil {
		return keys, nil
	}
	// Reserving may spill this run, which takes r.mu: never reserve while
	// holding it.
	if err := r.acct.Reserve(measure.KeysBytes); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.deleted || r.state != Open {
		r.acct.Release(measure.KeysBytes)
		return r.keys, nil
	}
	r.keys = measure.NewKeys()
	return r.keys, nil
}

// freeKeys releases the run's key sample and hash ranges, if it has them.
// r.mu must be held.
func (r *Run) freeKeys() {
	if r.keys != nil {
		r.acct.Release(r.keys.Free())
		r.keys = nil
	}
}

// flush adds the pending records of side, which were accepted, to the key
// sample, and returns what the copies of keys it admitted take, less those
// it evicted.
func (in *Ingest) flush(keys *measure.Keys, side record.Side, records []*vennv1.Record) int64 {
	if in.np == 0 {
		return 0
	}
	p := in.pending[:in.np]
	in.np = 0
	return keys.Add(side, len(p), func(j int) (uint64, []byte, int) {
		rec := records[p[j].i]
		return p[j].hash, rec.GetKey(), len(rec.GetValue())
	})
}

// count adds recs, records of side that were accepted, to the stream's
// data shape, and returns their key and value bytes.
func (in *Ingest) count(side record.Side, recs []*vennv1.Record) uint64 {
	t := &in.totals[side]
	var prev []byte
	seen := in.seen[side]
	if seen {
		prev = in.last[side]
	}
	before := t.Bytes()
	for _, rec := range recs {
		k, v := rec.GetKey(), rec.GetValue()
		t.Add(k, v)
		if len(k) == 0 {
			t.empty++
		}
		if seen && bytes.Compare(k, prev) < 0 {
			t.OrderBreaks++
		}
		prev, seen = k, true
	}
	return t.Bytes() - before
}

// countV1 counts only what v1 did, records and empty keys, so that the
// benchmark can tell what gathering data shape costs.
func (in *Ingest) countV1(side record.Side, recs []*vennv1.Record) {
	t := &in.totals[side]
	for _, rec := range recs {
		t.Records++
		if len(rec.GetKey()) == 0 {
			t.empty++
		}
	}
}

// keepLast copies key, the last key of side, which the next message's first
// is compared to. grow is reserved for the copy if it must be larger.
func (in *Ingest) keepLast(side record.Side, key []byte, grow int64) {
	if grow > 0 {
		in.lastBytes += grow
		in.last[side] = make([]byte, 0, len(key))
	}
	in.last[side] = append(in.last[side][:0], key...)
	in.seen[side] = true
}

// failOnDisk makes Abandon fail the run if err is the disk limit's.
func (in *Ingest) failOnDisk(err error) {
	if errors.Is(err, spill.ErrDiskExhausted) {
		in.failRun = true
	}
}

// Commit adds the stream's counts to the run's totals, records the
// stream's metrics and closes it.
func (in *Ingest) Commit() error {
	r := in.r
	in.countTime()
	r.mu.Lock()
	if r.deleted {
		r.mu.Unlock()
		return ErrAborted
	}
	if err := r.stateErr(Open); err != nil {
		r.mu.Unlock()
		return err
	}
	for s := range r.totals {
		r.totals[s].Merge(&in.totals[s].Side)
		r.totals[s].empty += in.totals[s].empty
		// A stream had keys installed by the time it accepted a record.
		if r.keys != nil {
			r.keys.Ranges[s].Merge(&in.ranges[s])
		}
	}
	r.committed++
	r.streams--
	in.done = true
	// Under r.mu, so that a Seal that follows counts the stream; its
	// metrics are recorded once r.mu is released.
	r.rec.StreamCommitted(in.stream)
	r.mu.Unlock()
	sides := [2]measure.Side{in.totals[record.Left].Side, in.totals[record.Right].Side}
	r.rec.RecordStream(context.Background(), &sides)
	in.release()
	return nil
}

// Abandon closes a stream that didn't commit: what it counted is dropped.
// If it had records accepted, or hit the disk limit, the run fails (§8.3,
// §10). Abandon after Commit does nothing.
func (in *Ingest) Abandon() {
	if in.done {
		return
	}
	in.done = true
	r := in.r
	in.countTime()
	r.mu.Lock()
	r.streams--
	r.rec.StreamEnded()
	if (in.accepted || in.failRun) && r.state == Open {
		r.state = Failed
		// A failed run is never sealed: it needs its key sample no more.
		r.freeKeys()
	}
	r.mu.Unlock()
	in.release()
}

// fellBack logs "run fell back", once, when the run's algorithm falls
// back to sort_merge: where, why, and the numbers the check that failed
// compared (docs/proposal/v2/run-report.md, Logs). The algorithm counts
// it. It may be called inside a spill of the run, so it takes no lock.
func (r *Run) fellBack(fb *vennv1.Fallback, compared []slog.Attr) {
	args := []any{
		"venn.run_id", r.id,
		"venn.join.algorithm", r.Attrs().Algorithm,
		"venn.workload", r.Attrs().Workload,
		"venn.fallback.stage", fb.GetStage(),
		"venn.fallback.reason", fb.GetReason(),
	}
	for _, a := range compared {
		args = append(args, a)
	}
	r.m.log.Info("run fell back", args...)
}

// Seal seals an OPEN run and returns its totals and its report. Sealing a
// SEALED run returns the same totals and report.
//
// The run's Store writes what it must and checks its algorithm's
// preconditions. If that fails, the run stays OPEN, with every record it
// had, and Seal may be called again.
func (r *Run) Seal() (*vennv1.SealRunResponse, error) {
	r.sealMu.Lock()
	defer r.sealMu.Unlock()
	r.mu.Lock()
	if r.state == Sealed && !r.deleted {
		defer r.mu.Unlock()
		return r.sealed, nil
	}
	if err := r.stateErr(Open); err != nil {
		r.mu.Unlock()
		return nil, err
	}
	if r.streams > 0 {
		defer r.mu.Unlock()
		return nil, errorf(vennv1.ErrorReason_ERROR_REASON_INGEST_IN_PROGRESS, "%d ingest streams are open", r.streams)
	}
	r.sealing = true
	r.mu.Unlock()

	// The run's peaks so far are its ingest's.
	r.ingestMem = max(r.ingestMem, r.acct.TakePeak())
	r.ingestDisk = max(r.ingestDisk, r.dacct.TakePeak())
	from := r.rec.Mark()
	start := time.Now()
	// Deleting the run cancels the Seal.
	ctx, cancel := r.WithContext(context.Background())
	j, err := r.store.Seal(ctx)
	cancel()
	wall := time.Since(start)
	// Seal runs on one goroutine: its span is its wall time, whether it
	// sealed the run or not.
	r.rec.IO(metrics.PhaseSeal).AddTime(&measure.Time{Span: wall, Wait: r.takeWaits()})
	sealFP := measure.Footprint{Peaks: r.takePeaks(), Concurrency: measure.Concurrency(from, r.rec.Mark())}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.sealing = false
	if r.deleted {
		return nil, errNotFound()
	}
	if err != nil {
		// The run is still OPEN: what this SealRun held is its ingest's.
		r.ingestMem = max(r.ingestMem, sealFP.MemoryPeak)
		r.ingestDisk = max(r.ingestDisk, sealFP.DiskPeak)
		return nil, err
	}
	sealed := j.Sealed()
	report := r.rec.Sealed([2]measure.Side{r.totals[record.Left].Side, r.totals[record.Right].Side}, r.keys, wall,
		sealed.Diagnostics, measure.Peaks{MemoryPeak: r.ingestMem, DiskPeak: r.ingestDisk}, sealFP)
	// The sample's figures are in the report: no Ingest can follow.
	r.freeKeys()
	args := []any{
		"venn.run_id", r.id,
		"venn.join.algorithm", r.Attrs().Algorithm,
		"venn.workload", r.Attrs().Workload,
		"venn.join.fallback", j.Fallback() != nil,
	}
	for _, a := range sealed.Log {
		args = append(args, a)
	}
	args = append(args, "venn.seal_seconds", wall.Seconds(), slog.Any(measure.ReportKey, measure.LogValue(report)))
	r.m.log.Info("run sealed", args...)
	r.state = Sealed
	r.join = j
	r.sealed = &vennv1.SealRunResponse{
		Left:             &vennv1.SideTotals{Records: r.totals[record.Left].Records, EmptyKeyRecords: r.totals[record.Left].empty},
		Right:            &vennv1.SideTotals{Records: r.totals[record.Right].Records, EmptyKeyRecords: r.totals[record.Right].empty},
		CommittedIngests: r.committed,
		JoinAlgorithm:    j.Algorithm(),
		Fallback:         j.Fallback(),
		Report:           report,
	}
	return r.sealed, nil
}

// Classify streams the results of a SEALED run to send: the full outer
// join of its sides, in batches, through the Join its Seal returned, then a
// message of its own carrying the Classify's report and no results. Workers
// send their batches concurrently, so the report is sent only once every
// batch has been. A Classify that fails sends no report. Only one Classify
// runs at a time. Deleting the run ends it with ErrAborted.
func (r *Run) Classify(ctx context.Context, filter engine.Filter, send func(*vennv1.ClassifyResponse) error) (err error) {
	r.mu.Lock()
	if err := r.stateErr(Sealed); err != nil {
		r.mu.Unlock()
		return err
	}
	if r.classifying {
		r.mu.Unlock()
		return errorf(vennv1.ErrorReason_ERROR_REASON_CLASSIFY_IN_PROGRESS, "another Classify of the run is in progress")
	}
	r.classifying = true
	r.classifyBegan = true
	cio := r.rec.ClassifyIO()
	r.classifyIO = cio
	totals := [2]uint64{r.totals[record.Left].Records, r.totals[record.Right].Records}
	j := r.join
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.classifying = false
		r.classifyIO = nil
		r.classified = r.classified || err == nil
		deleted := r.deleted
		if deleted {
			r.ended()
		}
		r.mu.Unlock()
		if deleted {
			r.store.Free()
		}
	}()

	ctx, cancel := r.WithContext(ctx)
	defer cancel()
	// The Classify's peaks are from its start.
	r.acct.TakePeak()
	r.dacct.TakePeak()
	from := r.rec.Mark()
	start := time.Now()
	stats, err := j.Classify(ctx, engine.Options{
		Filter: filter,
		Totals: totals,
		IO:     cio,
		Time: func(span, client time.Duration) {
			cio.AddTime(&measure.Time{Span: span, Client: client, Wait: r.takeWaits()})
		},
	}, send)
	if err != nil {
		return err
	}
	wall := time.Since(start)
	io := cio.Totals()
	spills, caused := cio.Spills()
	measured := measure.Classify{
		Wall: wall, Workers: stats.Workers, Diagnostics: stats.Diagnostics, Results: stats.Results, IO: &io, Time: cio.Time(),
		Spills: spills, SpillsCaused: caused,
		Footprint:     measure.Footprint{Peaks: r.takePeaks(), Concurrency: measure.Concurrency(from, r.rec.Mark())},
		MemoryGranted: stats.Granted,
		Account:       measure.Account{MemoryPeak: r.acct.Peak(), DiskPeak: r.dacct.Peak(), MemorySeconds: r.acct.ByteSeconds()},
	}
	report := r.rec.Classified(measured)
	if err := send(&vennv1.ClassifyResponse{Report: report}); err != nil {
		return err
	}
	r.rec.ClassifyOK(ctx, measured)
	args := []any{
		"venn.run_id", r.id,
		"venn.join.algorithm", r.Attrs().Algorithm,
		"venn.workload", r.Attrs().Workload,
		"venn.join.fallback", j.Fallback() != nil,
	}
	for _, a := range stats.Log {
		args = append(args, a)
	}
	args = append(args,
		"venn.join_seconds", measured.Wall.Seconds(),
		// The run's own peaks, since its creation.
		"venn.pool_peak_bytes", r.acct.Peak(),
		"venn.disk_peak_bytes", r.dacct.Peak(),
		slog.Any(measure.ReportKey, measure.LogValue(report)),
	)
	r.m.log.InfoContext(ctx, "classify finished", args...)
	return nil
}
