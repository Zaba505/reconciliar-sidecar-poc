package mem

import (
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"
)

// owned is a Spillable whose memory an Account holds, and which records
// the Account whose reservation spilled it.
type owned struct {
	a    *Account
	size int64
	by   []*Account
	// delay is how long a spill takes.
	delay time.Duration
}

func (o *owned) SpillSize() int64 { return o.size }

func (o *owned) Spill(by *Account) error {
	time.Sleep(o.delay)
	o.by = append(o.by, by)
	o.a.Release(o.size)
	o.size = 0
	return nil
}

// newOwned returns a Spillable of p holding size bytes through an Account
// of its own.
func newOwned(t *testing.T, p *Pool, size int64) *owned {
	t.Helper()
	o := &owned{size: size}
	o.a = p.NewAccount(o)
	if err := o.a.Reserve(size); err != nil {
		t.Fatal(err)
	}
	return o
}

func TestAccount_counts_its_own_reservations(t *testing.T) {
	p := NewPool(1000)
	a, b := p.NewAccount(nil), p.NewAccount(nil)
	if err := a.Reserve(300); err != nil {
		t.Fatal(err)
	}
	if err := b.Reserve(500); err != nil {
		t.Fatal(err)
	}
	a.Release(200)
	if !a.TryReserve(50) || a.TryReserve(1000) {
		t.Fatal("TryReserve: want 50 to fit and 1000 not to")
	}
	if a.Used() != 150 || a.Peak() != 300 || b.Used() != 500 || b.Peak() != 500 || p.Used() != 650 || p.Peak() != 800 {
		t.Errorf("a holds %d at most %d, b %d at most %d, the pool %d at most %d; want 150 and 300, 500 and 500, 650 and 800",
			a.Used(), a.Peak(), b.Used(), b.Peak(), p.Used(), p.Peak())
	}

	// A window per phase: the most since the last TakePeak, starting from
	// what is held then.
	if n := a.TakePeak(); n != 300 {
		t.Errorf("first window %d, want 300", n)
	}
	a.Release(100)
	if n := a.TakePeak(); n != 150 {
		t.Errorf("second window %d, want 150: what was held when it began", n)
	}

	// An idle buffer is the pool's: it leaves the Account that puts it,
	// and joins the one that takes it.
	a.PutIdle(make([]byte, 10), 50)
	if a.Used() != 0 || p.Idle() != 50 || p.Used() != 550 {
		t.Errorf("after PutIdle: a holds %d, the pool %d idle of %d; want 0, 50 and 550", a.Used(), p.Idle(), p.Used())
	}
	if buf, n := b.TakeIdle(10); buf == nil || n != 50 || b.Used() != 550 || p.Idle() != 0 {
		t.Errorf("TakeIdle: %d bytes reserved, b holds %d, the pool %d idle; want 50, 550 and 0", n, b.Used(), p.Idle())
	}
}

func TestAccount_Release_of_more_than_it_holds_panics(t *testing.T) {
	p := NewPool(100)
	a, b := p.NewAccount(nil), p.NewAccount(nil)
	if err := a.Reserve(10); err != nil {
		t.Fatal(err)
	}
	if err := b.Reserve(10); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if recover() == nil {
			t.Error("Release of another Account's reservation didn't panic")
		}
	}()
	a.Release(20)
}

// TestAccount_ByteSeconds_of_a_known_reservation_for_a_known_time holds
// known reservations for known times, in a bubble whose clock moves only
// when every goroutine waits.
func TestAccount_ByteSeconds_of_a_known_reservation_for_a_known_time(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPool(1 << 30)
		a := p.NewAccount(nil)
		time.Sleep(time.Second) // nothing held
		if err := a.Reserve(1 << 20); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		if err := a.Reserve(1 << 20); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		a.Release(2 << 20)
		time.Sleep(time.Second)
		want := float64(1<<20)*3 + float64(2<<20)*2
		if got := a.ByteSeconds(); math.Abs(got-want) > 1e-6*want {
			t.Errorf("ByteSeconds %v, want 1 MiB for 3 s and 2 MiB for 2 s: %v", got, want)
		}
		// What is held now counts up to now.
		if err := a.Reserve(1 << 10); err != nil {
			t.Fatal(err)
		}
		time.Sleep(4 * time.Second)
		want += float64(1<<10) * 4
		if got := a.ByteSeconds(); math.Abs(got-want) > 1e-6*want {
			t.Errorf("ByteSeconds %v with 1 KiB held for 4 s more, want %v", got, want)
		}
	})
}

// TestAccount_spills_know_whose_reservation_made_them checks that a spill
// is told the Account whose reservation needed the memory, and that the
// reservation records whether it waited on its own run's spills or on
// another's.
func TestAccount_spills_know_whose_reservation_made_them(t *testing.T) {
	p := NewPool(1000)
	x, y := newOwned(t, p, 600), newOwned(t, p, 300)
	p.SetSource(func() []Spillable { return []Spillable{x, y} })

	// y's reservation doesn't fit: the largest, x, is spilled for it.
	if err := y.a.Reserve(200); err != nil {
		t.Fatal(err)
	}
	if len(x.by) != 1 || x.by[0] != y.a || len(y.by) != 0 {
		t.Fatalf("x spilled for %v, y for %v; want x once, for y's Account", x.by, y.by)
	}
	if w := y.a.Waits(); w[WaitOther].N != 1 || w[WaitOwn].N != 0 {
		t.Errorf("y's waits %+v, want one on another run's spill", w)
	}

	// Now y is the largest: its own reservation spills it.
	if err := y.a.Reserve(400); err != nil {
		t.Fatal(err)
	}
	if err := y.a.Reserve(200); err != nil {
		t.Fatal(err)
	}
	if len(y.by) != 1 || y.by[0] != y.a {
		t.Fatalf("y spilled for %v, want once, for its own Account", y.by)
	}
	if w := y.a.Waits(); w[WaitOwn].N != 1 || w[WaitOther].N != 1 {
		t.Errorf("y's waits %+v, want one on its own spill and one on another's", w)
	}
	if w := x.a.Waits(); w[WaitOwn].N+w[WaitOther].N != 0 {
		t.Errorf("x's waits %+v, want none: it never waited", w)
	}

	// A reservation on the pool itself is nobody's.
	y.a.Release(y.a.Used())
	if err := x.a.Reserve(300); err != nil {
		t.Fatal(err)
	}
	x.size = 300
	if err := p.Reserve(800); err != nil {
		t.Fatal(err)
	}
	if n := len(x.by); n != 2 || x.by[1] != nil {
		t.Errorf("x spilled for %v, want last for no Account", x.by)
	}
}

// TestAccount_a_wait_leaves_out_spilling_its_own_run times reservations in
// a bubble, whose clock moves only when every goroutine waits, where each
// spill takes a known time. A reservation that spills another run waits for
// that spill. One that spills its own run does the run's own work, which
// the run's spill counts, and doesn't wait.
func TestAccount_a_wait_leaves_out_spilling_its_own_run(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewPool(1000)
		x, y := newOwned(t, p, 600), newOwned(t, p, 300)
		x.delay, y.delay = 3*time.Second, 5*time.Second
		p.SetSource(func() []Spillable { return []Spillable{x, y} })

		// x is the largest: y's reservation spills it, and waits 3 s.
		if err := y.a.Reserve(200); err != nil {
			t.Fatal(err)
		}
		if w := y.a.Waits(); w[WaitOther] != (Waits{N: 1, Time: 3 * time.Second}) || w[WaitOwn] != (Waits{}) {
			t.Errorf("y's waits %+v, want one of 3 s on x's spill", w)
		}

		// Now y is the largest: its own reservation spills it, which takes
		// 5 s of y's own work, and no wait.
		if err := y.a.Reserve(400); err != nil {
			t.Fatal(err)
		}
		if err := y.a.Reserve(200); err != nil {
			t.Fatal(err)
		}
		if len(y.by) != 1 {
			t.Fatalf("y spilled %d times, want once", len(y.by))
		}
		if w := y.a.Waits(); w[WaitOwn] != (Waits{N: 1}) || w[WaitOther].Time != 3*time.Second {
			t.Errorf("y's waits %+v, want one on its own spill that took no time of waiting, and the 3 s on x's", w)
		}
	})
}

func TestAccount_FreeAlone_leaves_out_other_Accounts(t *testing.T) {
	p := NewPool(1000)
	x, y := newOwned(t, p, 100), newOwned(t, p, 400)
	if err := p.Reserve(50); err != nil { // the pool's own, such as a write buffer
		t.Fatal(err)
	}
	if err := x.a.Reserve(150); err != nil { // x's, which it can't spill
		t.Fatal(err)
	}
	p.SetSource(func() []Spillable { return []Spillable{x, y} })
	// Free counts what spilling either would release; FreeAlone what the
	// pool would have with no other run: less its own 50 and x's 250, and
	// plus x's 100 it could spill.
	if got, want := p.Free(), int64(1000-50-250-400+100+400); got != want {
		t.Errorf("Free %d, want %d", got, want)
	}
	if got, want := x.a.FreeAlone(), int64(1000-50-250+100); got != want {
		t.Errorf("FreeAlone %d, want %d", got, want)
	}
	if got := p.FreeAlone(); got != p.Free() {
		t.Errorf("the Pool's FreeAlone %d, want its Free %d", got, p.Free())
	}
	if err := y.a.Reserve(2000); !errors.Is(err, ErrExhausted) {
		t.Errorf("an Account's Reserve past the limit: %v, want ErrExhausted", err)
	}
}
