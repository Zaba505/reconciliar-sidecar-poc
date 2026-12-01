package spill

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/z5labs/humus"
)

// ErrDiskExhausted is returned by Reserve when a run file would take the
// spill files past the disk limit.
var ErrDiskExhausted = errors.New("disk exhausted")

// Disk keeps the total size of the run files under a limit. A file's bytes
// are reserved before it is written and released once it is removed. It
// is safe for concurrent use.
type Disk struct {
	fsys  humus.FS
	limit int64
	used  atomic.Int64
	peak  atomic.Int64
	// window is the most reserved since the last TakePeak. It is never
	// below used.
	window atomic.Int64
}

// NewDisk returns a Disk on fsys that holds at most limit bytes of run
// files.
func NewDisk(fsys humus.FS, limit int64) *Disk {
	return &Disk{fsys: fsys, limit: limit}
}

// FS returns the filesystem the files are on.
func (d *Disk) FS() humus.FS { return d.fsys }

// Limit returns the most bytes of run files the Disk holds.
func (d *Disk) Limit() int64 { return d.limit }

// Used returns the bytes of run files reserved.
func (d *Disk) Used() int64 { return d.used.Load() }

// Peak returns the most bytes of run files that were ever reserved at once.
func (d *Disk) Peak() int64 { return d.peak.Load() }

// Reserve reserves n bytes for a file about to be written. It fails with an
// error wrapping ErrDiskExhausted if they would exceed the limit.
func (d *Disk) Reserve(n int64) error {
	for {
		used := d.used.Load()
		if used+n > d.limit {
			return fmt.Errorf("%w: spilling %d bytes with %d of %d in use", ErrDiskExhausted, n, used, d.limit)
		}
		if d.used.CompareAndSwap(used, used+n) {
			raise(&d.peak, used+n)
			raise(&d.window, used+n)
			return nil
		}
	}
}

// raise raises peak to used, unless it is already higher.
func raise(peak *atomic.Int64, used int64) {
	for {
		p := peak.Load()
		if used <= p || peak.CompareAndSwap(p, used) {
			return
		}
	}
}

// TakePeak returns the most bytes of run files reserved at once since the
// last TakePeak, or since the Disk was made, and starts a new window from
// what is reserved now. venn.disk.peak reads it at each export.
func (d *Disk) TakePeak() int64 {
	for {
		p := d.window.Load()
		if d.window.CompareAndSwap(p, d.used.Load()) {
			// A Reserve between the Load of used and the swap may have
			// found the old window high enough to leave alone, so the new
			// window is raised to what is reserved now.
			raise(&d.window, d.used.Load())
			return p
		}
	}
}

// Release gives back n bytes of files that were removed, or that were
// reserved and not written.
func (d *Disk) Release(n int64) {
	if d.used.Add(-n) < 0 {
		panic(fmt.Sprintf("spill: Release(%d) of more than was reserved", n))
	}
}

// DiskAccount is one run's share of a Disk: it passes the run's
// reservations to the Disk and counts them, so that the run's disk, at its
// most, is its own. It is safe for concurrent use.
type DiskAccount struct {
	d *Disk

	mu     sync.Mutex
	used   int64
	peak   int64
	window int64 // the most held since the last TakePeak; never below used
}

// Account returns a new DiskAccount of d.
func (d *Disk) Account() *DiskAccount { return &DiskAccount{d: d} }

// Reserve reserves n bytes of the Disk, as Disk.Reserve does.
func (a *DiskAccount) Reserve(n int64) error {
	if err := a.d.Reserve(n); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.used += n
	a.peak = max(a.peak, a.used)
	a.window = max(a.window, a.used)
	return nil
}

// Release gives back n bytes the DiskAccount reserved.
func (a *DiskAccount) Release(n int64) {
	a.mu.Lock()
	if n > a.used {
		a.mu.Unlock()
		panic(fmt.Sprintf("spill: DiskAccount.Release(%d) with only %d reserved", n, a.used))
	}
	a.used -= n
	a.mu.Unlock()
	a.d.Release(n)
}

// Used returns the bytes the DiskAccount holds.
func (a *DiskAccount) Used() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.used
}

// Peak returns the most bytes the DiskAccount held at once.
func (a *DiskAccount) Peak() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.peak
}

// TakePeak returns the most bytes the DiskAccount held at once since the
// last TakePeak, or since it was made, and starts a new window from what it
// holds now.
func (a *DiskAccount) TakePeak() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := a.window
	a.window = a.used
	return n
}
