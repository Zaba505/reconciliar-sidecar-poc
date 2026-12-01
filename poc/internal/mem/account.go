package mem

import (
	"fmt"
	"sync"
	"time"
)

// Account is one run's share of the pool: a thin wrapper that passes its
// reservations to the Pool and counts them, so that the run's memory is
// its own. It keeps what the run holds now, at its most, in a window a
// phase of the run can take, and summed over time; and, of its
// reservations that didn't fit at once, whether the spills they waited on
// were the run's own or other runs'. It is safe for concurrent use.
//
// An idle buffer is the pool's: PutIdle takes its bytes off the Account,
// and TakeIdle puts them on the Account that takes it.
type Account struct {
	pool  *Pool
	owner Spillable // the run whose spills are the Account's own, or nil

	mu     sync.Mutex
	used   int64
	peak   int64
	window int64 // the most held since the last TakePeak; never below used
	// byteNanos is what was held, summed over time to last.
	byteNanos float64
	last      time.Time
	waits     [2]Waits // by WaitOwn, WaitOther
}

// The causes of a wait, as Account.Waits indexes them.
const (
	// WaitOwn is a reservation that waited on spills of the Account's
	// owner only.
	WaitOwn = iota
	// WaitOther is a reservation that waited on a spill of another run.
	WaitOther
)

// Waits is the reservations of an Account that waited on spills of one
// cause, and the time they waited.
type Waits struct {
	N    int64
	Time time.Duration
}

// NewAccount returns an Account of p for owner, the Spillable whose spills
// are the Account's own: the run whose memory it counts. owner may be nil.
func (p *Pool) NewAccount(owner Spillable) *Account {
	return &Account{pool: p, owner: owner, last: time.Now()}
}

// Owner returns the Spillable the Account was made for.
func (a *Account) Owner() Spillable { return a.owner }

// Limit returns the pool's budget.
func (a *Account) Limit() int64 { return a.pool.Limit() }

// Free returns the bytes a reservation could have now: the pool's Free.
func (a *Account) Free() int64 { return a.pool.Free() }

// FreeAlone returns the bytes a reservation could have now if no other
// Account held any memory: the budget, less what is reserved on the pool
// itself and what the Account holds, and plus what spilling its owner would
// release.
func (a *Account) FreeAlone() int64 {
	p := a.pool
	p.mu.Lock()
	own := p.used - p.idled - p.accounted
	p.mu.Unlock()
	n := p.limit - own - a.Used()
	if a.owner != nil {
		n += a.owner.SpillSize()
	}
	return n
}

// Reserve reserves n bytes of the pool, as Pool.Reserve does, telling a
// spill it makes that this Account's reservation needs the memory.
func (a *Account) Reserve(n int64) error {
	w, err := a.pool.reserve(n, a)
	a.mu.Lock()
	defer a.mu.Unlock()
	waited := max(w.Time-w.Spilling, 0)
	switch {
	case w.Other > 0:
		a.waits[WaitOther].N++
		a.waits[WaitOther].Time += waited
	case w.Own > 0:
		a.waits[WaitOwn].N++
		a.waits[WaitOwn].Time += waited
	}
	if err == nil {
		a.add(n)
	}
	return err
}

// TryReserve reserves n bytes if they fit without spilling, as
// Pool.TryReserve does.
func (a *Account) TryReserve(n int64) bool {
	if n < 0 {
		panic(fmt.Sprintf("mem: TryReserve(%d)", n))
	}
	if !a.pool.tryReserve(n, true) {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.add(n)
	return true
}

// Release returns n bytes the Account reserved.
func (a *Account) Release(n int64) {
	if n < 0 {
		panic(fmt.Sprintf("mem: Account.Release(%d)", n))
	}
	a.mu.Lock()
	if n > a.used {
		a.mu.Unlock()
		panic(fmt.Sprintf("mem: Account.Release(%d) with only %d reserved", n, a.used))
	}
	a.add(-n)
	a.mu.Unlock()
	a.pool.release(n, true)
}

// TakeIdle takes an idle buffer of the pool's, as Pool.TakeIdle does: its
// reservation passes to the Account.
func (a *Account) TakeIdle(size int) ([]byte, int64) {
	buf, reserved := a.pool.takeIdle(size, true)
	if buf != nil {
		a.mu.Lock()
		a.add(reserved)
		a.mu.Unlock()
	}
	return buf, reserved
}

// PutIdle gives buf, for which the Account reserved reserved bytes, to the
// pool's idle buffers: its reservation passes to the pool.
func (a *Account) PutIdle(buf []byte, reserved int64) {
	a.mu.Lock()
	if reserved > a.used {
		a.mu.Unlock()
		panic(fmt.Sprintf("mem: Account.PutIdle of %d bytes with only %d reserved", reserved, a.used))
	}
	a.add(-reserved)
	a.mu.Unlock()
	a.pool.putIdle(buf, reserved, true)
}

// add adds n to what the Account holds. a.mu must be held.
func (a *Account) add(n int64) {
	now := time.Now()
	a.byteNanos += float64(a.used) * float64(now.Sub(a.last))
	a.last = now
	a.used += n
	a.peak = max(a.peak, a.used)
	a.window = max(a.window, a.used)
}

// Used returns the bytes the Account holds.
func (a *Account) Used() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.used
}

// Peak returns the most bytes the Account held at once.
func (a *Account) Peak() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.peak
}

// TakePeak returns the most bytes the Account held at once since the last
// TakePeak, or since it was made, and starts a new window from what it
// holds now: a phase of the run takes its own.
func (a *Account) TakePeak() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := a.window
	a.window = a.used
	return n
}

// ByteSeconds returns what the Account held, summed over time, from when
// it was made until now.
func (a *Account) ByteSeconds() float64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	return (a.byteNanos + float64(a.used)*float64(now.Sub(a.last))) / float64(time.Second)
}

// Waits returns the Account's reservations that waited on spills, and the
// time they waited, by cause: WaitOwn, those that waited on spills of the
// Account's owner only, and WaitOther, those that waited on a spill of
// another run. A reservation that waited for another goroutine's spill
// counts what that spill spilled. The time a reservation spent spilling
// the owner itself is not counted: that is the owner's own work, which its
// spill counts, and only the rest of the reservation's time is a wait.
func (a *Account) Waits() [2]Waits {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.waits
}
