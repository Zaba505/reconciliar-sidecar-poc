// Package join streams the full outer join of a sealed run as
// Venn-labelled results (§8.4, §8.5).
//
// A run's records are in sorted run files, and, if it never spilled, in
// sorted blocks in memory. The join never loads anything: each of its
// workers merges a range of fences of every file and block with a loser
// tree, in (hash, key, side, ingest) order, through one read buffer per
// file, and emits results as the records stream by. A key's left records
// are held, in the worker's arena, until its first right record, or the
// next key, shows whether they are a Match or left_only results; a right
// record with no left ones held is a right_only result at once. Empty keys
// hash to 0, sort first, and are one-sided results.
//
// So a Join holds one key at a time. A key is limited only by its Match:
// a Match larger than the maximum match size fails the Join with a
// HotKeyError naming the key. A key on one side only streams at any size:
// once its records held reach the maximum, the worker scans to the end of
// the key without keeping it, and if the scan finds no right record, emits
// the held ones, goes back to where the scan began, and streams the rest.
//
// The fences are planned into tasks of about equal bytes, several per
// worker; a worker takes the next task once it is done with one. Each
// worker fills an output batch of its own and hands it to the goroutine
// that called Run, which sends every batch, one at a time, so a slow
// client holds up the workers and memory doesn't grow. The batches of a
// task depend on the data and the plan alone, not on which worker took the
// task; batches of different tasks interleave.
package join

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/z5labs/humus"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/buffer"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/merge"
	"poc/internal/record"
	"poc/internal/spill"
)

const (
	// maxReadBuf is the largest read buffer of a cursor.
	maxReadBuf = 256 << 10
	// goodReadBuf is the smallest read buffer a Join takes before it gives
	// up workers instead.
	goodReadBuf = 32 << 10
	// minReadBuf is the smallest read buffer a Join or merge works with.
	minReadBuf = spill.Align
	// mergeReadBuf is the read buffer Compact merges files down to: until
	// one worker could read them all with buffers of this size.
	mergeReadBuf = 16 << 10
	// readSharePct is the share of the budget read buffers may take.
	readSharePct = 50
	// tasksPerWorker is how many tasks the plan has per worker.
	tasksPerWorker = 8
	// sourceBytes is the memory a merge source takes besides its buffer.
	sourceBytes = 256
)

// ErrControlTotals is returned when the join accounted for a different
// number of records per side than the run sealed with (§9).
var ErrControlTotals = errors.New("control totals mismatch")

// dropRecord makes the next join leave one record out, so that tests can
// reach the ErrControlTotals path.
var dropRecord atomic.Bool

// errStopped ends the tasks after one that failed.
var errStopped = errors.New("join: an earlier task failed")

// Filter is the set of regions a Classify returns.
type Filter [4]bool

// NewFilter returns the Filter of regions, all of them when regions is
// empty. The regions must be valid, non-UNSPECIFIED values.
func NewFilter(regions []vennv1.Region) Filter {
	var f Filter
	if len(regions) == 0 {
		return Filter{false, true, true, true}
	}
	for _, s := range regions {
		f[s] = true
	}
	return f
}

// oneSided reports whether f returns the one-sided results of side.
func (f Filter) oneSided(side record.Side) bool {
	if side == record.Left {
		return f[vennv1.Region_REGION_LEFT_ONLY]
	}
	return f[vennv1.Region_REGION_RIGHT_ONLY]
}

// HotKeyError is the failure of a Join because one key's Match would be
// larger than the maximum match size (§8.4).
type HotKeyError struct {
	Key         []byte
	Left, Right uint64 // the key's records per side
	Size, Limit int64  // the Match's encoded size, and the most it may be
}

func (e *HotKeyError) Error() string {
	return fmt.Sprintf("a key's Match of %d left and %d right values is %d bytes, more than the maximum match size of %d bytes",
		e.Left, e.Right, e.Size, e.Limit)
}

func hotKey(key []byte, left, right uint64, size, limit int64) *HotKeyError {
	return &HotKeyError{Key: bytes.Clone(key), Left: left, Right: right, Size: size, Limit: limit}
}

// Options configure Run and Compact.
type Options struct {
	Filter Filter
	// OutputBatchBytes is the size at which a batch is sent.
	OutputBatchBytes int64
	// Totals is the number of records per side the run sealed with.
	Totals [2]uint64
	// Parallelism is the number of workers a Join wants.
	Parallelism int
	// MaxMatchBytes is the largest Match a Join may send; 0 means a
	// worker's share of the budget, a quarter of it.
	MaxMatchBytes int64
	// Workers, if not nil, is told each time one of Run's workers starts,
	// with 1, and stops, with -1.
	Workers func(ctx context.Context, delta int64)
	// Planned, if not nil, is told once Run has planned its workers: how
	// many will run, what kept them below Parallelism, if anything, and the
	// memory they were granted over what they wanted (Stats.Granted).
	Planned func(ctx context.Context, workers int, limit Limit, granted float64)
	// Sent, if not nil, is told at the end of each of Run's tasks, whether
	// it failed or not, the encoded bytes of the batches it sent, if any.
	// Each worker calls it on its own goroutine, so it must be safe for
	// concurrent use.
	Sent func(ctx context.Context, bytes int64)
	// IO, if not nil, takes the counts of the run files' reads and file
	// operations: once a Run has opened its files, at the end of each of
	// its tasks, and once per merge of Compact, whose Files count their
	// writes themselves.
	IO spill.IOSink
	// ReadStreams, if not nil, is told once Run has planned its workers
	// the files it reads at once: its files times its workers.
	ReadStreams func(ctx context.Context, streams int)
	// Time, if not nil, is told where Run's goroutines spent their time:
	// at the end of each task, after IO is told its counts, the task's span
	// on its worker and the part of it the worker waited for its batches to
	// be sent; and as Run returns, the span of Run's own goroutine, less
	// the time it spent sending the workers' batches, which they count as
	// their wait. Each worker calls it on its own goroutine, so it must be
	// safe for concurrent use.
	Time func(span, send time.Duration)
}

// Limit is what kept a Join's workers below the parallelism it wanted: the
// rule that cut their number last, and so set it.
type Limit string

const (
	// LimitNone is a Join that runs the workers it wanted.
	LimitNone Limit = "none"
	// LimitMatch is a Join whose workers would take more than three
	// quarters of the budget, each with room for its largest Match and its
	// output batch: maxWorkers' rule.
	LimitMatch Limit = "match"
	// LimitTasks is a Join of fewer tasks than the workers it wanted: a run
	// of too few bytes, or of too few fences with any.
	LimitTasks Limit = "tasks"
	// LimitReadBuffer is a Join that gave up workers rather than read its
	// files through small buffers.
	LimitReadBuffer Limit = "read_buffer"
)

// MaxMatch returns the largest Match a Join may send under a budget of
// limit bytes.
func MaxMatch(limit int64, opts Options) int64 {
	if opts.MaxMatchBytes > 0 {
		return opts.MaxMatchBytes
	}
	return max(limit/int64(4*max(opts.Parallelism, 1)), opts.OutputBatchBytes)
}

// Stats describe a finished Run.
type Stats struct {
	Files, Blocks  int // merged by each worker
	Workers, Tasks int
	ReadBuffer     int   // bytes of one cursor's read buffer
	ReadBytes      int64 // reserved for read buffers, and to decode blocks
	Reads          int64 // preads
	BytesRead      int64 // by the preads
	Batches        int64
	Streamed       int64 // one-sided keys too large for a Match, streamed
	MaxMatch       int64
	Limit          Limit // what kept Workers below Parallelism
	// Granted is the memory the plan took for its workers and their read
	// buffers, over what it would have taken if no other run held memory:
	// 1 for a Join that got what it wanted, and below 1 for one that other
	// runs left short.
	Granted float64
	// The results' totals, counted before the filter. Set only when Run
	// returns no error.
	Results measure.Results
}

// Diagnostics returns the figures of the Join, as sort_merge's diagnostics
// of a ClassifyReport: the run files and blocks each worker merged, its
// tasks, the size of one cursor's read buffer, the bytes reserved for read
// buffers and decoding, the reads and the bytes they read, the batches,
// the one-sided keys streamed, and the maximum match size.
func (st Stats) Diagnostics() map[string]float64 {
	return map[string]float64{
		"sort_merge.join_files":          float64(st.Files),
		"sort_merge.join_blocks":         float64(st.Blocks),
		"sort_merge.join_tasks":          float64(st.Tasks),
		"sort_merge.read_buffer_bytes":   float64(st.ReadBuffer),
		"sort_merge.read_reserved_bytes": float64(st.ReadBytes),
		"sort_merge.reads":               float64(st.Reads),
		"sort_merge.bytes_read":          float64(st.BytesRead),
		"sort_merge.batches":             float64(st.Batches),
		"sort_merge.streamed_keys":       float64(st.Streamed),
		"sort_merge.max_match_bytes":     float64(st.MaxMatch),
	}
}

// granted returns got over wanted, at most 1: 1 if nothing was wanted.
func granted(got, wanted int64) float64 {
	if wanted <= 0 || got >= wanted {
		return 1
	}
	return float64(got) / float64(wanted)
}

// task is fences lo to hi-1, merged by one worker.
type task struct{ lo, hi int }

// plan cuts the fences into at most n tasks of about equal bytes, given the
// bytes of each fence. It depends only on its arguments.
func plan(sizes []int64, n int) []task {
	var total int64
	for _, s := range sizes {
		total += s
	}
	if total == 0 || n < 1 {
		return nil
	}
	var tasks []task
	var lo int
	var sum, part int64 // bytes so far, and of the task being filled
	for i, s := range sizes {
		sum += s
		part += s
		// Cut after fence i once the tasks so far hold their share.
		if last := i == len(sizes)-1; last || part > 0 && sum*int64(n) >= total*int64(len(tasks)+1) {
			if part > 0 || len(tasks) == 0 {
				tasks = append(tasks, task{lo, i + 1})
			} else {
				tasks[len(tasks)-1].hi = i + 1 // empty fences at the end
			}
			lo, part = i+1, 0
		}
	}
	return tasks
}

// workerBytes is what a worker may take besides its read buffers and the
// batch reserved for it: room for its largest Match, its emitter's structs
// and slack. A Match is held once, in arena chunks, with a slice of 24
// bytes per value besides: twice the maximum match size covers values of
// 22 bytes and more, and a worker holds no more than that.
func workerBytes(maxMatch, batch int64) int64 { return 2*maxMatch + emitterBytes(batch) }

// maxWorkers returns how many of want workers a budget of limit bytes
// runs: no more than whose batches and largest Matches take three quarters
// of it, and at least one.
func maxWorkers(limit int64, want int, maxMatch, batch int64) int {
	for want > 1 && int64(want)*(batch+workerBytes(maxMatch, batch)) > limit*3/4 {
		want--
	}
	return want
}

// readBudget returns the bytes the read buffers of workers workers may
// take: the share of the budget set for them, less if the pool's memory is
// held by what it can't spill, or if the workers' largest Matches wouldn't
// fit next to them with an eighth of the budget to spare, but at least a
// quarter of the budget. The floor lets a Join run while other runs hold
// memory, at the risk of running out if every worker meets a Match of the
// largest size at once.
func readBudget(pool mem.Reserver, workers int, maxMatch, batch int64) int64 {
	return readBudgetOf(pool.Limit(), pool.Free(), workers, maxMatch, batch)
}

// readBudgetOf is readBudget, under a budget of limit bytes of which a
// reservation could have free.
func readBudgetOf(limit, free int64, workers int, maxMatch, batch int64) int64 {
	free -= int64(workers)*workerBytes(maxMatch, batch) + limit/8
	return min(max(free, limit/4), limit*readSharePct/100)
}

// readBuffer returns the size of a read buffer when workers workers each
// read files files, and each takes dec bytes besides to decode their
// blocks.
func readBuffer(pool mem.Reserver, workers, files int, dec, maxMatch, batch int64) int {
	return readBufferOf(pool.Limit(), pool.Free(), workers, files, dec, maxMatch, batch)
}

// readBufferOf is readBuffer, under a budget of limit bytes of which a
// reservation could have free.
func readBufferOf(limit, free int64, workers, files int, dec, maxMatch, batch int64) int {
	return int(min((readBudgetOf(limit, free, workers, maxMatch, batch)-int64(workers)*dec)/int64(workers*files), maxReadBuf)) &^ (spill.Align - 1)
}

// Run streams the full outer join of buf, which is sealed, and sends the
// results in batches of about opts.OutputBatchBytes.
//
// The workers' memory is reserved from pool before buf is pinned: if it
// doesn't fit next to the blocks of a run still in memory, the reservation
// spills them, and the Join reads the file instead. Fewer workers run than
// opts.Parallelism if their largest Matches together would take more than
// three quarters of the budget. Then each worker gets a read buffer per
// file, as large as the budget allows, and fewer workers run before the
// buffers get small. Run fails with the error of pool.Reserve when even
// one worker can't have read buffers of minReadBuf bytes.
//
// A batch is valid only until send returns: its memory is used for the
// next one. grpc-go's SendMsg encodes the message before it returns.
//
// It returns context.Cause(ctx) once ctx is done, the error of a failed
// send, a *HotKeyError, or ErrControlTotals. When tasks fail, the error is
// that of the first of them in the plan, so it doesn't depend on which
// worker got there first.
func Run(ctx context.Context, pool mem.Reserver, fsys humus.FS, buf *buffer.Buffer, opts Options, send func(*vennv1.ClassifyResponse) error) (Stats, error) {
	begun := time.Now()
	var sending time.Duration // in the send loop, while the workers ran
	if opts.Time != nil {
		defer func() { opts.Time(time.Since(begun)-sending, 0) }()
	}
	batch := opts.OutputBatchBytes
	maxMatch := MaxMatch(pool.Limit(), opts)
	want := maxWorkers(pool.Limit(), max(opts.Parallelism, 1), maxMatch, batch)
	limit := LimitNone
	if want < max(opts.Parallelism, 1) {
		limit = LimitMatch
	}
	var reserved int64
	defer func() { pool.Release(reserved) }()
	reserve := func(n int64) error {
		if err := pool.Reserve(n); err != nil {
			return err
		}
		reserved += n
		return nil
	}

	// The probe is what the workers will take besides their arenas: their
	// Matches, and read buffers of a good size for the files there are,
	// and one more if the run is spilled to make room.
	arenas := int64(want) * batch
	nfiles := int64(len(buf.Files()) + 1)
	room := min(int64(want)*(workerBytes(maxMatch, batch)+nfiles*goodReadBuf), pool.Limit()*3/4)
	if err := reserve(arenas + room); err != nil {
		// Only a probe: whatever it couldn't spill, the Join may still have
		// room for, reading the run where it is.
		room = 0
		if err := reserve(arenas); err != nil {
			return Stats{}, err
		}
	}
	snap := buf.Pin()
	defer buf.Unpin()
	pool.Release(room)
	reserved -= room

	files := snap.Files
	var sizes [record.Fences]int64
	for _, f := range files {
		for i := range sizes {
			sizes[i] += f.RawSize(i)
		}
	}
	snap.AddFenceBytes(&sizes)
	tasks := plan(sizes[:], want*tasksPerWorker)
	st := Stats{Files: len(files), Blocks: snap.Blocks(), Tasks: len(tasks), MaxMatch: maxMatch}
	workers := min(want, len(tasks))
	if workers < want {
		limit = LimitTasks
	}
	var opened []*os.File
	defer func() {
		for _, f := range opened {
			_ = f.Close()
		}
	}()
	var opens spill.IO
	defer opens.Flush(opts.IO)
	// What the Classify wanted: the plan it would make if no other run held
	// memory. What it was granted is the plan it makes.
	wanted := workers
	var wantedRead int64
	if len(files) > 0 && workers > 0 {
		least := max(minReadBuf, spill.MinBuffer(files))
		dec := spill.DecoderBytes(files)
		alone := pool.FreeAlone()
		for wanted > 1 && readBufferOf(pool.Limit(), alone, wanted, len(files), dec, maxMatch, batch) < max(goodReadBuf, least) {
			wanted--
		}
		wantedRead = int64(wanted) * (int64(len(files))*int64(readBufferOf(pool.Limit(), alone, wanted, len(files), dec, maxMatch, batch)) + dec)
		for workers > 1 && readBuffer(pool, workers, len(files), dec, maxMatch, batch) < max(goodReadBuf, least) {
			workers--
			limit = LimitReadBuffer
		}
		st.ReadBuffer = readBuffer(pool, workers, len(files), dec, maxMatch, batch)
		if st.ReadBuffer < least {
			return st, fmt.Errorf("%w: a Join of %d run files needs read buffers of %d bytes each, and %d to decode them, and may take %d bytes",
				mem.ErrExhausted, len(files), least, dec, readBudget(pool, 1, maxMatch, batch))
		}
		st.ReadBytes = int64(workers) * (int64(len(files))*int64(st.ReadBuffer) + dec)
		if err := reserve(st.ReadBytes); err != nil {
			return st, err
		}
		for _, f := range files {
			r, err := spill.Open(fsys, f, &opens)
			if err != nil {
				if ctx.Err() != nil { // the run was deleted, its files with it
					return st, context.Cause(ctx)
				}
				return st, err
			}
			opened = append(opened, r)
		}
	}
	// The arenas of the workers the plan left out.
	if extra := int64(want-workers) * batch; extra > 0 {
		pool.Release(extra)
		reserved -= extra
	}
	st.Workers, st.Limit = workers, limit
	perWorker := batch + workerBytes(maxMatch, batch)
	st.Granted = granted(int64(workers)*perWorker+st.ReadBytes, int64(wanted)*perWorker+wantedRead)
	if opts.Planned != nil {
		opts.Planned(ctx, workers, limit, st.Granted)
	}
	if opts.ReadStreams != nil {
		opts.ReadStreams(ctx, len(files)*workers)
	}
	opens.Flush(opts.IO)
	fan := len(files) + snap.Blocks()
	if err := reserve(int64(workers)*(merge.Bytes(fan)+int64(fan)*sourceBytes) + int64(len(tasks))*16); err != nil {
		return st, err
	}

	sends := make(chan sendRequest)
	sched := newSchedule(ctx, len(tasks))
	// The workers' totals, merged once per task that succeeded.
	var resMu sync.Mutex
	var res measure.Results
	ws := make([]*worker, workers)
	var wg sync.WaitGroup
	// The record left out is the first any worker meets, so that it is
	// left out whichever worker takes which task.
	drop := new(atomic.Bool)
	drop.Store(dropRecord.Swap(false))
	for i := range ws {
		w := &worker{
			pool:     pool,
			snap:     snap,
			files:    files,
			f:        opts.Filter,
			maxMatch: maxMatch,
			e:        newEmitter(pool, opts.Filter, batch, sends, batch),
			save:     make([]int64, fan),
			dec:      spill.NewDecoder(files),
			drop:     drop,
		}
		reserved -= batch // the emitter's to release
		srcs := make([]merge.Source, fan)
		if len(files) > 0 {
			slab := make([]byte, len(files)*st.ReadBuffer)
			for r := range files {
				rb := slab[r*st.ReadBuffer : (r+1)*st.ReadBuffer : (r+1)*st.ReadBuffer]
				c := spill.NewFileCursor(opened[r], files[r], uint64(r), rb, w.grow, w.dec)
				c.CountIn(&w.io)
				w.cursors = append(w.cursors, c)
				srcs[r] = c
			}
		}
		w.m = merge.New(srcs)
		ws[i] = w
		wg.Go(func() {
			if opts.Workers != nil {
				opts.Workers(ctx, 1)
				defer opts.Workers(ctx, -1)
			}
			for {
				t, tctx, ok := sched.take()
				if !ok {
					return
				}
				w.ctx, w.e.ctx = tctx, tctx
				start := time.Now()
				err := w.run(tasks[t])
				if err != nil && tctx.Err() != nil {
					err = context.Cause(tctx)
				}
				w.io.Flush(opts.IO)
				if waited := w.e.takeWaited(); opts.Time != nil {
					opts.Time(time.Since(start), waited)
				}
				if n := w.e.takeSent(); n > 0 && opts.Sent != nil {
					opts.Sent(ctx, n)
				}
				if r := w.e.takeResults(); err == nil {
					resMu.Lock()
					res.Merge(&r)
					resMu.Unlock()
				}
				sched.done(t, err)
			}
		})
	}
	go func() {
		wg.Wait()
		close(sends)
	}()
	// grpc-go doesn't allow concurrent sends on a stream. After a failed
	// send every batch fails the same way, and the workers stop. Once ctx
	// is done nothing more is sent, though a worker had a batch queued.
	var sendErr error
	loop := time.Now()
	for r := range sends {
		if sendErr == nil && ctx.Err() != nil {
			sendErr = context.Cause(ctx)
		}
		if sendErr == nil {
			sendErr = send(r.resp)
		}
		r.sent <- sendErr
	}
	sending = time.Since(loop)

	var counts [2]uint64
	for _, w := range ws {
		w.e.release()
		pool.Release(w.extra)
		counts[record.Left] += w.counts[record.Left]
		counts[record.Right] += w.counts[record.Right]
		st.Batches += w.e.batches
		st.Streamed += w.streamed
		for _, c := range w.cursors {
			st.Reads += c.Reads()
			st.BytesRead += c.BytesRead()
		}
		w.dec.Close()
	}
	if sched.err != nil {
		return st, sched.err
	}
	if counts != opts.Totals {
		return st, fmt.Errorf("%w: joined %d left and %d right records, sealed with %d and %d",
			ErrControlTotals, counts[record.Left], counts[record.Right], opts.Totals[record.Left], opts.Totals[record.Right])
	}
	st.Results = res
	return st, nil
}

// schedule hands out tasks in order and keeps the error of the first one
// in that order that failed. Once a task fails, no task starts, and the
// tasks after it are cancelled; those before it run on, since one of them
// may fail too.
type schedule struct {
	ctx context.Context

	mu      sync.Mutex
	next    int
	failed  int   // the first failed task, or the number of tasks
	err     error // of task failed; read once every task is done
	cancels map[int]context.CancelCauseFunc
}

func newSchedule(ctx context.Context, tasks int) *schedule {
	return &schedule{ctx: ctx, failed: tasks, cancels: map[int]context.CancelCauseFunc{}}
}

// take returns the next task and its context, or false when no task is
// left to start.
func (s *schedule) take() (int, context.Context, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.next >= s.failed || s.ctx.Err() != nil {
		if s.ctx.Err() != nil && s.err == nil && s.next < s.failed {
			s.failed, s.err = s.next, context.Cause(s.ctx)
		}
		return 0, nil, false
	}
	i := s.next
	s.next++
	ctx, cancel := context.WithCancelCause(s.ctx)
	s.cancels[i] = cancel
	return i, ctx, true
}

// done records the end of task i, which returned err.
func (s *schedule) done(i int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancels[i](nil)
	delete(s.cancels, i)
	if err == nil || i > s.failed || errors.Is(err, errStopped) {
		return
	}
	s.failed, s.err = i, err
	for k, cancel := range s.cancels {
		if k > i {
			cancel(errStopped)
		}
	}
}

// worker merges tasks, one after another, into its emitter. Its methods run
// on its goroutine.
type worker struct {
	pool     mem.Reserver
	ctx      context.Context // of the task in progress
	snap     *buffer.Snapshot
	files    []*spill.File
	cursors  []*spill.Cursor
	dec      *spill.Decoder // of the cursors' blocks
	m        *merge.Merger
	e        *emitter
	f        Filter
	maxMatch int64
	save     []int64      // the sources' positions, for a rewind
	extra    int64        // reserved for read buffers that grew
	drop     *atomic.Bool // shared by the Join's workers
	io       spill.IO     // its cursors' preads, flushed per task

	// A key with more left records than a Match may hold, and no right
	// ones, is streamed: its records are left_only results one by one.
	streaming bool
	shash     uint64
	skey      []byte
	// unbound is set for a group that is a Match within the maximum size
	// whose values take more memory than a worker holds one in: it is held
	// anyway, as far as the pool allows.
	unbound bool

	counts   [2]uint64
	streamed int64
}

// grow returns a reserved buffer of n bytes, for a cursor whose record's
// header and key don't fit its read buffer.
func (w *worker) grow(n int) ([]byte, error) {
	if err := w.pool.Reserve(int64(n)); err != nil {
		return nil, err
	}
	w.extra += int64(n)
	return make([]byte, n), nil
}

// open points the worker's sources at the task's fences.
func (w *worker) open(t task) error {
	for i, c := range w.cursors {
		off, end := w.files[i].Segment(t.lo, t.hi)
		if err := c.Reset(off, end); err != nil {
			return err
		}
	}
	srcs := w.m.Sources()
	base := uint64(len(w.files)) << 32
	for b := range w.snap.Blocks() {
		srcs[len(w.files)+b] = w.snap.Source(b, t.lo, t.hi, base)
	}
	w.m.Init()
	return nil
}

// run joins one task: it merges the task's records and emits results as
// they go by. The batch is sent at the end of the task, so that the
// batches depend on the plan alone, not on which worker took which task.
func (w *worker) run(t task) error {
	if err := w.open(t); err != nil {
		return err
	}
	m, e := w.m, w.e
	for n := 1; ; n++ {
		src := m.Top()
		if src == nil {
			break
		}
		if n&4095 == 0 && w.ctx.Err() != nil {
			return context.Cause(w.ctx)
		}
		head := src.Head()
		h, _ := record.ParseHeader(head)
		key := head[h.Len : h.Len+h.KeyLen]
		if w.drop.Load() && w.drop.CompareAndSwap(true, false) {
			if err := m.Pop(); err != nil {
				return err
			}
			continue
		}
		var err error
		switch {
		case len(key) == 0:
			// An empty key never matches: a one-sided result per record.
			if err = e.finish(w.maxMatch); err == nil {
				err = w.single(src, h, key)
			}
		case w.streaming && h.Hash == w.shash && bytes.Equal(key, w.skey):
			err = w.single(src, h, key)
		case e.matching(h.Hash, key):
			if e.hold && (e.gsize+bytesField(h.ValLen) > w.maxMatch || !w.unbound && e.held(h.ValLen) > 2*w.maxMatch) {
				if err := w.overflow(); err != nil {
					return err
				}
				continue // the merge is back at this record, or past the key
			}
			err = e.add(h.Side, h.ValLen, src)
		default:
			w.streaming, w.unbound = false, false
			if err = e.finish(w.maxMatch); err != nil {
				break
			}
			if h.Side == record.Right {
				// Left records sort first: this key has none.
				err = w.single(src, h, key)
				break
			}
			if err = e.start(h.Hash, key, w.f[vennv1.Region_REGION_BOTH] || w.f[vennv1.Region_REGION_LEFT_ONLY]); err == nil {
				err = e.add(h.Side, h.ValLen, src)
			}
		}
		if err != nil {
			return err
		}
		w.counts[h.Side]++
		if err := m.Pop(); err != nil {
			return err
		}
	}
	w.streaming = false
	if err := e.finish(w.maxMatch); err != nil {
		return err
	}
	return e.flush()
}

// single emits the head of src as a one-sided result, if the filter
// returns it, and counts it either way.
func (w *worker) single(src merge.Source, h record.Header, key []byte) error {
	e := w.e
	if !w.f.oneSided(h.Side) {
		e.skip(h.Side, h.ValLen)
		return nil
	}
	if err := e.start(h.Hash, key, true); err != nil {
		return err
	}
	if err := e.add(h.Side, h.ValLen, src); err != nil {
		return err
	}
	return e.finish(w.maxMatch)
}

// overflow handles a key whose values held no longer fit a Match, or the
// memory a worker holds one in, when the head of the merge is one more
// record of it. It scans the rest of the key without keeping it, and goes
// back to where the scan began. If the key has right records and its Match
// is larger than the maximum, the Join fails with a HotKeyError; if its
// Match is within the maximum, its many small values are held on, as far
// as the pool allows. If it has only left ones, they are left_only
// results, however many: the ones held are emitted, and the rest are
// streamed.
func (w *worker) overflow() error {
	m, e := w.m, w.e
	key := e.key() // in the arena, which the scan doesn't touch
	left, right, size := e.nl, e.nr, e.gsize
	for i, s := range m.Sources() {
		w.save[i] = s.Pos()
	}
	for n := 1; ; n++ {
		src := m.Top()
		if src == nil {
			break
		}
		head := src.Head()
		h, _ := record.ParseHeader(head)
		if h.Hash != e.ghash || !bytes.Equal(head[h.Len:h.Len+h.KeyLen], key) {
			break
		}
		if h.Side == record.Left {
			left++
		} else {
			right++
		}
		size += bytesField(h.ValLen)
		if n&4095 == 0 && w.ctx.Err() != nil {
			return context.Cause(w.ctx)
		}
		if err := m.Pop(); err != nil {
			return err
		}
	}
	rewind := func() error {
		for i, s := range m.Sources() {
			if err := s.Rewind(w.save[i]); err != nil {
				return err
			}
		}
		m.Init()
		return nil
	}
	switch {
	case right > 0 && size > w.maxMatch:
		return hotKey(key, left, right, size, w.maxMatch)
	case right > 0:
		w.unbound = true
		return rewind()
	}
	if cap(w.skey) < len(key) {
		if err := e.reserve(int64(len(key))); err != nil {
			return err
		}
		w.skey = make([]byte, 0, len(key))
	}
	w.skey = append(w.skey[:0], key...)
	w.shash, w.streaming = e.ghash, true
	w.streamed++
	if err := e.finish(w.maxMatch); err != nil {
		return err
	}
	return rewind()
}
