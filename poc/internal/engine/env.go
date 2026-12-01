package engine

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/z5labs/humus"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/record"
	"poc/internal/spill"
)

// Env is what a run's storage may use: the run's own accounts of the
// memory pool and of the disk, its directory in the data directory, the
// sidecar's one spill write buffer, the sidecar's settings, and the run's
// recorder for metrics and its report, which carries the run's attributes.
type Env struct {
	// Memory is the run's account of the pool. Every reservation of the
	// run's goes through it, so that the run's peaks and its memory over
	// time are its own.
	Memory *mem.Account
	// Disk is the run's account of the disk, through which its files
	// reserve what they take.
	Disk *spill.DiskAccount
	// Dir is the run's directory, which exists until the run is deleted.
	Dir *Dir
	// Spill is the sidecar's one write buffer, shared by every run.
	Spill *SpillBuffer
	// Settings returns the sidecar's settings, which the run's storage
	// reads as it uses them.
	Settings func() Settings
	// Recorder is the run's.
	Recorder *measure.Recorder
	// Spilling returns what makes a spill of the run now, for the
	// reservation of the account by: another run's, the run's own (for a
	// spill the run makes itself, as its Seal does), or nil, the pool's.
	// It returns false if the run was deleted, and must not spill.
	Spilling func(by *mem.Account) (Spill, bool)
	// FellBack, if not nil, is told once, when the run falls back to
	// sort_merge (docs/proposal/v2/fallback.md, The fallback rule): where,
	// why, and the numbers the check that failed compared. The run manager
	// counts it and logs it. It may be called inside a spill, and must not
	// reserve memory or wait for the run's own locks.
	FellBack func(fb *vennv1.Fallback, compared []slog.Attr)
}

// Settings are the sidecar's settings a run's storage and join use.
type Settings struct {
	// OutputBatchBytes is the size at which a Classify sends a batch.
	OutputBatchBytes int64
	// JoinParallelism is the number of workers a Classify wants.
	JoinParallelism int
	// MaxMatchBytes is the largest Match a Classify may send; 0 means a
	// worker's share of the budget.
	MaxMatchBytes int64
}

// Spill is what made one spill of a run, and where it is counted.
type Spill struct {
	// Trigger is one of metrics' Trigger constants, and By the algorithm of
	// the run whose reservation made the spill.
	Trigger, By string
	// Sink counts the spill and its calls to the run's files: in the phase
	// the run is in, and in its Classify in progress, if any.
	Sink measure.Sink
	// Caused, if not nil, counts the spill in the sink of the other run
	// whose reservation made it. It may take that run's lock.
	Caused func()
}

// Dir is a run's directory in the data directory, where its storage keeps
// its files, and the disk those take. It is safe for concurrent use.
type Dir struct {
	fs   humus.FS
	path string
	disk *spill.DiskAccount

	// mu is held for reading while a file of the run is written, and for
	// writing while Remove removes the directory, so that nothing creates
	// files in it again.
	mu    sync.RWMutex
	seq   atomic.Int64 // of the next file
	bytes atomic.Int64 // of the files, reserved through disk
}

// NewDir returns the directory at path on fs, whose files reserve their
// bytes through disk. It doesn't create it.
func NewDir(fs humus.FS, path string, disk *spill.DiskAccount) *Dir {
	return &Dir{fs: fs, path: path, disk: disk}
}

// Create creates the directory.
func (d *Dir) Create() error { return d.fs.MkdirAll(d.path, 0o700) }

// FS returns the file system the directory is on.
func (d *Dir) FS() humus.FS { return d.fs }

// Path returns the directory's path.
func (d *Dir) Path() string { return d.path }

// Next returns the path of the run's next file.
func (d *Dir) Next() string {
	return filepath.Join(d.path, fmt.Sprintf("%06d.run", d.seq.Add(1)-1))
}

// Hold keeps Remove from removing the directory until Release, while a file
// of the run is written.
func (d *Dir) Hold() { d.mu.RLock() }

// Release undoes a Hold.
func (d *Dir) Release() { d.mu.RUnlock() }

// Add adds n, which may be negative, to the bytes of the run's files, which
// the caller reserved, or released, through the run's disk account. Remove
// releases what they hold then.
func (d *Dir) Add(n int64) { d.bytes.Add(n) }

// Remove removes the directory and every file in it, once no file is being
// written, and releases the bytes they took. It calls free, if not nil,
// first, once no file is being written: what frees the run's memory, which
// a Seal's merge in progress may still be replacing files in.
func (d *Dir) Remove(free func()) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if free != nil {
		free()
	}
	if err := d.fs.RemoveAll(d.path); err != nil {
		return fmt.Errorf("remove run directory: %w", err)
	}
	d.disk.Release(d.bytes.Swap(0))
	return nil
}

// SpillBuffer is the sidecar's one aligned write buffer, with its encoder,
// or, of a sidecar configured without a codec, its codec trial: every spill
// of every run writes through it. It is reserved from the pool for the
// sidecar's life. The pool spills one run at a time, and Seal spills
// through it too, so it is rarely waited for.
type SpillBuffer struct {
	mu       sync.Mutex
	buf      []byte
	format   spill.Format
	enc      *spill.Encoder
	trial    *spill.Trial
	reserved int64
}

// NewSpillBuffer reserves from pool, and returns, the write buffer of
// spills encoded with codec, of size bytes rounded down to spill.Align: the
// size of the blocks spills write. It fails if pool can't hold it, with its
// encoder or its codec trial.
func NewSpillBuffer(pool *mem.Pool, codec spill.Codec, size int) (*SpillBuffer, error) {
	size &^= spill.Align - 1
	format := spill.FormatFor(codec, pool.Limit())
	reserved := int64(size) + spill.Align + format.EncoderBytes()
	trial := codec == spill.None
	if trial {
		// The codec trial (docs/proposal/v2/metrics.md, Codec), of a sidecar
		// configured without a codec, not of one whose codec's floor its
		// budget is under.
		reserved += spill.TrialBytes(pool.Limit())
	}
	if err := pool.Reserve(reserved); err != nil {
		return nil, fmt.Errorf("reserve the spill write buffer: %w", err)
	}
	b := &SpillBuffer{buf: spill.AlignedBuffer(size), format: format, enc: spill.NewEncoder(format), reserved: reserved}
	if trial {
		b.trial = spill.NewTrial(pool.Limit())
	}
	return b, nil
}

// Format returns the format spills are written in.
func (b *SpillBuffer) Format() spill.Format { return b.format }

// Trial returns the codec trial spills are tried with, or nil.
func (b *SpillBuffer) Trial() *spill.Trial { return b.trial }

// Reserved returns what the buffer reserved from the pool.
func (b *SpillBuffer) Reserved() int64 { return b.reserved }

// Lock holds the buffer, as a spill writing through it does, until Unlock.
func (b *SpillBuffer) Lock() { b.mu.Lock() }

// Unlock undoes a Lock.
func (b *SpillBuffer) Unlock() { b.mu.Unlock() }

// WriteUnsorted writes an unsorted file of side, of blocks blocks holding
// raw bytes of records in stretches stretches, as the next file of the
// run's directory dir, through the buffer, which fill fills, and counts its
// calls in sink. It reserves through disk the most the file may take, and
// keeps what it takes, which dir counts. It returns the file, how long it
// waited for the buffer, and how long it held it. If fill or the write
// fails, the file is removed.
func (b *SpillBuffer) WriteUnsorted(dir *Dir, disk *spill.DiskAccount, side record.Side, raw int64, blocks, stretches int, sink spill.IOSink,
	fill func(w *spill.UnsortedWriter) error) (f *spill.Unsorted, queued, held time.Duration, err error) {
	most := b.format.UnsortedMaxBytes(raw, blocks, stretches)
	if err := disk.Reserve(most); err != nil {
		return nil, 0, 0, err
	}
	dir.Hold()
	defer dir.Release()
	waiting := time.Now()
	b.mu.Lock()
	start := time.Now()
	queued = start.Sub(waiting)
	w, err := spill.CreateUnsorted(dir.FS(), dir.Next(), side, b.buf, b.enc)
	if err == nil {
		w.CountTo(sink)
		if b.trial != nil {
			w.Try(b.trial)
		}
		if err = fill(w); err == nil {
			err = w.Err()
		}
		if err != nil {
			w.Abort()
		} else {
			f, err = w.Finish()
		}
	}
	b.mu.Unlock()
	held = time.Since(start)
	if err != nil {
		disk.Release(most)
		return nil, queued, held, err
	}
	disk.Release(most - f.Bytes)
	dir.Add(f.Bytes)
	return f, queued, held, nil
}

// Write creates the file at path through the buffer, holding it until
// write returns, and tries the file's blocks with the codec trial, if
// there is one. It returns how long it waited for the buffer, and how long
// it held it: the file's creation and write.
func (b *SpillBuffer) Write(fs humus.FS, path string, write func(w *spill.Writer, err error)) (queued, held time.Duration) {
	waiting := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	start := time.Now()
	queued = start.Sub(waiting)
	w, err := spill.Create(fs, path, b.buf, b.enc)
	if err == nil && b.trial != nil {
		w.Try(b.trial)
	}
	write(w, err)
	return queued, time.Since(start)
}
