// Package mem accounts for the sidecar's memory against one global budget
// (§8.2). Every ingest block, decoded message, join read buffer, arena and
// output batch reserves its size from the Pool before it is allocated and
// releases it once it is freed.
//
// The Pool also keeps idle buffers: blocks a spill emptied, kept for the
// next records instead of being left to the garbage collector. They stay
// reserved while they are idle, so the budget covers them, and every run
// sharing the pool can take them. A reservation that doesn't fit drops
// idle buffers first.
//
// When a reservation still doesn't fit, the reserving goroutine spills
// runs' buffers to disk, largest first, until usage, less the idle
// buffers, is below a low-water mark, and then retries the reservation
// once.
//
// Each run reserves through an Account of its own, which passes its
// reservations to the pool and counts them: so that a run's memory, at its
// most and over time, is its own and not the pool's, and so that a spill
// knows whose reservation made it.
package mem

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// ErrExhausted is returned by Reserve when the budget can't cover a
// reservation, even after spilling.
var ErrExhausted = errors.New("memory exhausted")

// lowWaterPercent is the share of the limit that spilling brings usage
// under, so that the next reservations don't each spill again.
const lowWaterPercent = 80

// Spillable is memory the pool may write to disk to free it: a run's
// buffer.
type Spillable interface {
	// SpillSize returns the bytes spilling would release now, or 0 when it
	// can't be spilled, for example because a join is reading it.
	SpillSize() int64
	// Spill writes the records to disk and releases their memory. by is the
	// Account whose reservation needs the memory, or nil for a reservation
	// made on the Pool itself.
	Spill(by *Account) error
}

// Reserver reserves memory: the Pool itself, or an Account of it.
type Reserver interface {
	Limit() int64
	// Free returns the bytes a reservation could have now.
	Free() int64
	// FreeAlone returns the bytes a reservation could have now if no other
	// Account held any memory: Free for the Pool itself.
	FreeAlone() int64
	Reserve(n int64) error
	TryReserve(n int64) bool
	Release(n int64)
	TakeIdle(size int) ([]byte, int64)
	PutIdle(buf []byte, reserved int64)
}

// Pool is the global memory budget. It is safe for concurrent use.
type Pool struct {
	limit  int64
	source func() []Spillable

	mu   sync.Mutex // guards the accounting; never held during I/O
	used int64
	peak int64
	// window is the most reserved since the last TakePeak. It is never
	// below used.
	window int64
	idle   []idleBuf
	idled  int64 // reserved by idle

	// accounted is what every Account holds, idle buffers aside, guarded
	// by mu with used, so that FreeAlone reads the two together.
	accounted int64

	// spillMu serializes spilling, so that goroutines that fail to reserve
	// together don't each spill down to the low-water mark.
	spillMu sync.Mutex
	// spilled is what the last spill spilled, guarded by spillMu, and
	// spillGen counts the spills: what a reservation that waited for
	// spillMu waited on, if a spill happened while it waited.
	spilled  []Spillable
	spillGen atomic.Uint64
}

// idleBuf is an idle buffer and the bytes reserved for it.
type idleBuf struct {
	buf      []byte
	reserved int64
}

// NewPool returns a Pool with a budget of limit bytes.
func NewPool(limit int64) *Pool {
	return &Pool{limit: limit}
}

// SetSource makes the pool spill the buffers source returns when a
// reservation fails. It must be called before the pool is used
// concurrently.
func (p *Pool) SetSource(source func() []Spillable) {
	p.source = source
}

// Limit returns the budget.
func (p *Pool) Limit() int64 { return p.limit }

// Used returns the bytes currently reserved, idle buffers' included.
func (p *Pool) Used() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.used
}

// Idle returns the bytes reserved for idle buffers.
func (p *Pool) Idle() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.idled
}

// PutIdle keeps buf, for which reserved bytes are reserved, for TakeIdle.
// The reservation passes to the pool, which drops the buffer when a
// reservation needs the room.
func (p *Pool) PutIdle(buf []byte, reserved int64) { p.putIdle(buf, reserved, false) }

// putIdle is PutIdle, of an Account's reservation if acct.
func (p *Pool) putIdle(buf []byte, reserved int64, acct bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if acct {
		p.accounted -= reserved
	}
	p.idle = append(p.idle, idleBuf{buf, reserved})
	p.idled += reserved
}

// TakeIdle returns an idle buffer of exactly size bytes and the bytes
// reserved for it, whose reservation passes to the caller, or nil.
func (p *Pool) TakeIdle(size int) ([]byte, int64) { return p.takeIdle(size, false) }

// takeIdle is TakeIdle, for an Account if acct.
func (p *Pool) takeIdle(size int, acct bool) ([]byte, int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := len(p.idle) - 1; i >= 0; i-- {
		if b := p.idle[i]; len(b.buf) == size {
			p.idle = slices.Delete(p.idle, i, i+1)
			p.idled -= b.reserved
			if acct {
				p.accounted += b.reserved
			}
			return b.buf, b.reserved
		}
	}
	return nil, 0
}

// DropIdle drops every idle buffer and releases its reservation.
func (p *Pool) DropIdle() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dropIdle(p.limit)
}

// dropIdle drops idle buffers until n more bytes fit, or none is left.
// p.mu must be held.
func (p *Pool) dropIdle(n int64) {
	for len(p.idle) > 0 && p.used+n > p.limit {
		b := p.idle[len(p.idle)-1]
		p.idle[len(p.idle)-1] = idleBuf{}
		p.idle = p.idle[:len(p.idle)-1]
		p.idled -= b.reserved
		p.used -= b.reserved
	}
}

// Peak returns the most bytes that were ever reserved at once.
func (p *Pool) Peak() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.peak
}

// TakePeak returns the most bytes reserved at once since the last
// TakePeak, or since the pool was made, and starts a new window from what
// is reserved now. venn.memory.peak reads it at each export, which a value
// read at export would miss.
func (p *Pool) TakePeak() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := p.window
	p.window = p.used
	return n
}

// Reserve reserves n bytes. If they don't fit, it drops idle buffers, and
// then spills the largest spillable buffers until usage is below the
// low-water mark, or low enough for n to fit, and retries once. It fails with an error wrapping
// ErrExhausted when n still doesn't fit, or with the error of a spill that
// failed.
func (p *Pool) Reserve(n int64) error {
	_, err := p.reserve(n, nil)
	return err
}

// Wait is what a reservation that didn't fit at once waited for: the
// spills that made room for it, or that it waited on to try again, and the
// time from its first try to its last.
type Wait struct {
	Time time.Duration
	// The spills it waited on: of its own Account's Spillable, and of
	// others.
	Own, Other int
	// Spilling is the part of Time the reserving goroutine spent spilling
	// its own Account's Spillable. That is the run's own work, which its
	// spill counts as such, not a wait.
	Spilling time.Duration
}

// reserve is Reserve on behalf of by, or of nobody if by is nil, and
// returns what the reservation waited for: nothing if it fit at once.
func (p *Pool) reserve(n int64, by *Account) (w Wait, err error) {
	if n < 0 {
		panic(fmt.Sprintf("mem: Reserve(%d)", n))
	}
	acct := by != nil
	gen := p.spillGen.Load()
	if p.tryReserve(n, acct) {
		return Wait{}, nil
	}
	if n > p.limit || p.source == nil {
		return Wait{}, p.exhausted(n)
	}
	start := time.Now()
	defer func() { w.Time = time.Since(start) }()
	p.spillMu.Lock()
	defer p.spillMu.Unlock()
	if p.tryReserve(n, acct) { // another goroutine's spill, or a release, made room
		if p.spillGen.Load() != gen {
			w.count(p.spilled, by)
		}
		return w, nil
	}
	var spilled []Spillable
	spilled, w.Spilling, err = p.spill(min(p.limit*lowWaterPercent/100, p.limit-n), by)
	p.spilled = spilled
	p.spillGen.Add(1)
	w.count(spilled, by)
	if p.tryReserve(n, acct) {
		return w, nil
	}
	if err != nil {
		return w, err
	}
	return w, p.exhausted(n)
}

// count counts spilled in w: those of by's owner as its own.
func (w *Wait) count(spilled []Spillable, by *Account) {
	for _, s := range spilled {
		if by != nil && by.owner != nil && s == by.owner {
			w.Own++
		} else {
			w.Other++
		}
	}
}

// TryReserve reserves n bytes if they fit once idle buffers are dropped,
// without spilling. It is for a Spillable, which can't Reserve while the
// pool spills it.
func (p *Pool) TryReserve(n int64) bool {
	if n < 0 {
		panic(fmt.Sprintf("mem: TryReserve(%d)", n))
	}
	return p.tryReserve(n, false)
}

// tryReserve reserves n bytes if they fit once idle buffers are dropped,
// for an Account if acct.
func (p *Pool) tryReserve(n int64, acct bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dropIdle(n)
	if p.used+n > p.limit {
		return false
	}
	p.used += n
	if acct {
		p.accounted += n
	}
	p.peak = max(p.peak, p.used)
	p.window = max(p.window, p.used)
	return true
}

func (p *Pool) exhausted(n int64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return fmt.Errorf("%w: reserving %d bytes with %d of %d in use", ErrExhausted, n, p.used, p.limit)
}

// spill spills the largest spillable buffers until usage, less the idle
// buffers, is at most target, or nothing is left to spill, telling each
// that by's reservation needs the memory. It stops at the first failed
// spill. It returns those it spilled, and the time it spent spilling by's
// owner.
func (p *Pool) spill(target int64, by *Account) (spilled []Spillable, own time.Duration, err error) {
	type candidate struct {
		s    Spillable
		size int64
	}
	var cands []candidate
	for _, s := range p.source() {
		if size := s.SpillSize(); size > 0 {
			cands = append(cands, candidate{s, size})
		}
	}
	slices.SortStableFunc(cands, func(a, b candidate) int { return cmp.Compare(b.size, a.size) })
	for _, c := range cands {
		if p.inUse() <= target {
			return spilled, own, nil
		}
		start := time.Now()
		err := c.s.Spill(by)
		if by != nil && by.owner != nil && c.s == by.owner {
			own += time.Since(start)
		}
		if err != nil {
			return spilled, own, err
		}
		spilled = append(spilled, c.s)
	}
	return spilled, own, nil
}

// Reclaimable returns the bytes a reservation could make room for without
// failing: the idle buffers', and what spilling would release now.
func (p *Pool) Reclaimable() int64 {
	n := p.Idle()
	if p.source != nil {
		for _, s := range p.source() {
			n += s.SpillSize()
		}
	}
	return n
}

// Free returns the bytes a reservation could have now: those not reserved,
// and those it could reclaim.
func (p *Pool) Free() int64 {
	return p.limit - p.Used() + p.Reclaimable()
}

// FreeAlone is Free: a reservation on the Pool itself is nobody's.
func (p *Pool) FreeAlone() int64 { return p.Free() }

// inUse returns the bytes reserved other than for idle buffers.
func (p *Pool) inUse() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.used - p.idled
}

// Release returns n bytes reserved earlier.
func (p *Pool) Release(n int64) { p.release(n, false) }

// release is Release, of an Account's reservation if acct.
func (p *Pool) release(n int64, acct bool) {
	if n < 0 {
		panic(fmt.Sprintf("mem: Release(%d)", n))
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if n > p.used-p.idled {
		panic(fmt.Sprintf("mem: Release(%d) with only %d reserved", n, p.used-p.idled))
	}
	p.used -= n
	if acct {
		p.accounted -= n
	}
}
