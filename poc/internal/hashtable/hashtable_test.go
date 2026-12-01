package hashtable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/mem"
	"poc/internal/record"
)

// side is a build side held in slices: record i's key, its value's length
// and its place in ingest order.
type side struct {
	keys   [][]byte
	hashes []uint64
	vals   []int
	orders []uint64
}

func (s *side) Key(rec uint32) []byte   { return s.keys[rec] }
func (s *side) Order(rec uint32) uint64 { return s.orders[rec] }

// add adds a record of key, whose hash is hash, with a value of n bytes,
// and returns its number.
func (s *side) add(hash uint64, key []byte, n int) uint32 {
	s.keys = append(s.keys, key)
	s.hashes = append(s.hashes, hash)
	s.vals = append(s.vals, n)
	s.orders = append(s.orders, uint64(len(s.orders)))
	return uint32(len(s.keys) - 1)
}

// build returns the table of s, built through r, inserting its records in
// the order order gives, or in number order if it is nil.
func build(t testing.TB, r mem.Reserver, s *side, order []uint32) *Table {
	t.Helper()
	tab, err := New(r, s, len(s.keys))
	if err != nil {
		t.Fatal(err)
	}
	if order == nil {
		for i := range s.keys {
			order = append(order, uint32(i))
		}
	}
	for _, i := range order {
		if err := tab.Insert(i, s.hashes[i], s.keys[i], s.vals[i]); err != nil {
			t.Fatal(err)
		}
	}
	return tab
}

// emitted is a key as Emit gave it.
type emitted struct {
	hash   uint64
	key    string
	build  []uint32
	held   []Held
	size   int64
	probed uint64
}

// emitAll emits every part of tab, in fence order.
func emitAll(t testing.TB, tab *Table) []emitted {
	t.Helper()
	var out []emitted
	for f := range record.Fences {
		err := tab.Emit(f, func(g Group) error {
			e := emitted{hash: g.Hash(), key: string(g.Key()), build: slices.Collect(g.Build()), size: g.Size(), probed: g.Probed()}
			for h := range g.Held() {
				h.Value = bytes.Clone(h.Value)
				e.held = append(e.held, h)
			}
			out = append(out, e)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// fenced returns a hash in fence f whose low bits are low.
func fenced(f int, low uint64) uint64 { return uint64(f)<<56 | low&(1<<56-1) }

func TestTable_finds_keys_that_collide_or_differ_in_their_last_byte(t *testing.T) {
	s := &side{}
	want := map[string][]uint32{} // build records by key
	add := func(hash uint64, key string) {
		want[key] = append(want[key], s.add(hash, []byte(key), len(key)))
	}
	for f := range record.Fences {
		// Three keys of one hash, each twice.
		h := fenced(f, 0xc011de)
		for _, k := range []string{"a", "b", "c"} {
			add(h, fmt.Sprintf("collide-%03d-%s", f, k))
			add(h, fmt.Sprintf("collide-%03d-%s", f, k))
		}
		// Keys that differ only in their last byte, with their real hashes.
		for _, last := range []byte{'0', '1'} {
			k := fmt.Sprintf("last-%03d-%c", f, last)
			add(fenced(f, record.Hash([]byte(k))), k)
		}
	}
	tab := build(t, mem.NewPool(1<<30), s, nil)
	defer tab.Free()

	for k := range want {
		i := want[k][0]
		if !tab.Contains(s.hashes[i], []byte(k)) {
			t.Errorf("the table doesn't hold %q", k)
		}
	}
	for f := range record.Fences {
		// The same hash as keys in the table, or one byte off one, but not in it.
		if k := fmt.Sprintf("collide-%03d-d", f); tab.Contains(fenced(f, 0xc011de), []byte(k)) {
			t.Errorf("the table holds %q, which collides with its keys", k)
		}
		k := fmt.Sprintf("last-%03d-2", f)
		if tab.Contains(fenced(f, record.Hash([]byte(fmt.Sprintf("last-%03d-0", f)))), []byte(k)) {
			t.Errorf("the table holds %q, one byte off its key", k)
		}
	}

	got := emitAll(t, tab)
	if len(got) != len(want) {
		t.Fatalf("emitted %d keys, want %d", len(got), len(want))
	}
	for _, e := range got {
		if w := want[e.key]; !slices.Equal(e.build, w) {
			t.Errorf("%q: build records %v, want %v", e.key, e.build, w)
		}
		if w := MatchBytes(len(e.key)) + int64(len(want[e.key]))*MatchBytes(len(e.key)); e.size != w {
			t.Errorf("%q: size %d, want %d", e.key, e.size, w)
		}
	}
}

func TestTable_never_holds_an_empty_key(t *testing.T) {
	s := &side{}
	s.add(0, nil, 3)
	s.add(record.Hash([]byte("k")), []byte("k"), 3)
	tab := build(t, mem.NewPool(1<<20), s, nil)
	defer tab.Free()
	w := tab.NewWorker()
	if tab.Contains(0, nil) || tab.Contains(0, []byte{}) {
		t.Error("the table holds the empty key")
	}
	if tab.Measure(0, nil, 3) {
		t.Error("Measure found the empty key")
	}
	if ok, err := w.Hold(0, nil, 1, 0, []byte("v")); ok || err != nil {
		t.Errorf("Hold of the empty key: %v, %v; want false, nil", ok, err)
	}
	if got := emitAll(t, tab); len(got) != 1 || got[0].key != "k" {
		t.Errorf("emitted %v, want only k", got)
	}
}

// probe is a value of the larger side.
type probe struct {
	key    []byte
	hash   uint64
	ticket uint64
	place  uint32
	in     bool // whether its key is on the build side
}

func (p probe) value() []byte {
	return fmt.Appendf(nil, "%s/%d/%d", p.key, p.ticket, p.place)
}

// probes returns n values of the larger side over the keys of s and as
// many keys not on it, in ingest order, from stretches of up to 8.
func probes(r *rand.Rand, s *side, n int) []probe {
	var ps []probe
	var ticket uint64
	var place uint32
	for len(ps) < n {
		if place == 0 || r.IntN(8) == 0 {
			ticket, place = ticket+1+uint64(r.IntN(3)), 0
		}
		p := probe{ticket: ticket, place: place}
		place++
		if i := r.IntN(2 * len(s.keys)); i < len(s.keys) {
			p.key, p.hash, p.in = s.keys[i], s.hashes[i], true
		} else {
			p.key = fmt.Appendf(nil, "absent-%d", i)
			p.hash = record.Hash(p.key)
		}
		ps = append(ps, p)
	}
	return ps
}

// keys returns a build side of n distinct keys with real hashes, some
// twice, and some differing from another only in their last byte.
func keys(r *rand.Rand, n int) *side {
	s := &side{}
	for i := range n {
		k := fmt.Appendf(nil, "key-%d-%c", i/2, 'a'+i%2)
		h := record.Hash(k)
		s.add(h, k, 1+r.IntN(20))
		if r.IntN(3) == 0 {
			s.add(h, k, 1+r.IntN(20))
		}
	}
	return s
}

// hold holds ps with workers goroutines, each through a Worker of its own,
// taking them in the order order gives.
func hold(t testing.TB, tab *Table, ps []probe, order []int, workers int) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for g := range workers {
		w := tab.NewWorker()
		wg.Go(func() {
			for j := g; j < len(order); j += workers {
				p := ps[order[j]]
				ok, err := w.Hold(p.hash, p.key, p.ticket, p.place, p.value())
				if err != nil {
					errs <- err
					return
				}
				if ok != p.in {
					errs <- fmt.Errorf("Hold of %q: %v, want %v", p.key, ok, p.in)
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestTable_concurrent_holds_lose_no_value_and_emit_in_ingest_order(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	s := keys(r, 600)
	ps := probes(r, s, 20000)
	tab := build(t, mem.NewPool(1<<30), s, nil)
	defer tab.Free()
	order := r.Perm(len(ps))
	hold(t, tab, ps, order, 8)

	want := map[string][]Held{}
	for _, p := range ps {
		if p.in {
			want[string(p.key)] = append(want[string(p.key)], Held{Ticket: p.ticket, Place: p.place, Value: p.value()})
		}
	}
	total := 0
	for _, e := range emitAll(t, tab) {
		total += len(e.held)
		if w := want[e.key]; !slices.EqualFunc(e.held, w, func(a, b Held) bool {
			return a.Ticket == b.Ticket && a.Place == b.Place && bytes.Equal(a.Value, b.Value)
		}) {
			t.Errorf("%q: held %d values, want %d in ingest order", e.key, len(e.held), len(w))
		}
		if !slices.IsSortedFunc(e.build, func(a, b uint32) int { return int(s.orders[a]) - int(s.orders[b]) }) {
			t.Errorf("%q: build records %v, not in ingest order", e.key, e.build)
		}
	}
	n := 0
	for _, w := range want {
		n += len(w)
	}
	if total != n {
		t.Errorf("held %d values, want %d", total, n)
	}
}

func TestTable_concurrent_measures_beside_holds_count_every_value(t *testing.T) {
	r := rand.New(rand.NewPCG(13, 14))
	s := keys(r, 500)
	ps := probes(r, s, 20000)
	tab := build(t, mem.NewPool(1<<30), s, nil)
	defer tab.Free()

	// What each key's Match measures before the probe pass: its key and
	// its build records.
	size := map[string]int64{}
	for i, k := range s.keys {
		if _, ok := size[string(k)]; !ok {
			size[string(k)] = MatchBytes(len(k))
		}
		size[string(k)] += MatchBytes(s.vals[i])
	}
	probed := map[string]uint64{}
	for _, p := range ps {
		if p.in {
			probed[string(p.key)]++
			size[string(p.key)] += MatchBytes(len(p.value()))
		}
	}

	const measurers = 4
	var wg sync.WaitGroup
	errs := make(chan error, measurers)
	for g := range measurers {
		wg.Go(func() {
			for j := g; j < len(ps); j += measurers {
				p := ps[j]
				if ok := tab.Measure(p.hash, p.key, len(p.value())); ok != p.in {
					errs <- fmt.Errorf("Measure of %q: %v, want %v", p.key, ok, p.in)
					return
				}
			}
		})
	}
	hold(t, tab, ps, r.Perm(len(ps)), 4)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	for _, e := range emitAll(t, tab) {
		if e.size != size[e.key] {
			t.Errorf("%q: size %d, want %d", e.key, e.size, size[e.key])
		}
		if e.probed != probed[e.key] || len(e.held) != int(probed[e.key]) {
			t.Errorf("%q: measured %d values and held %d, want %d", e.key, e.probed, len(e.held), probed[e.key])
		}
	}
}

func TestTable_emits_in_hash_and_key_order_whatever_the_push_order(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	s := keys(r, 400)
	// Keys of one hash, in every part, so that the key orders them.
	for f := range record.Fences {
		for _, k := range []string{"z", "m", "a"} {
			s.add(fenced(f, 7), fmt.Appendf(nil, "same-%d-%s", f, k), 4)
		}
	}
	ps := probes(r, s, 5000)

	var outs [][]emitted
	for i, workers := range []int{1, 3, 8} {
		// Insert the build side in a different order each time too.
		ins := make([]uint32, len(s.keys))
		for j, k := range r.Perm(len(s.keys)) {
			ins[j] = uint32(k)
		}
		if i == 0 {
			ins = nil
		}
		tab := build(t, mem.NewPool(1<<30), s, ins)
		hold(t, tab, ps, r.Perm(len(ps)), workers)
		out := emitAll(t, tab)
		tab.Free()
		if !slices.IsSortedFunc(out, func(a, b emitted) int {
			if a.hash != b.hash {
				if a.hash < b.hash {
					return -1
				}
				return 1
			}
			return bytes.Compare([]byte(a.key), []byte(b.key))
		}) {
			t.Errorf("with %d workers, keys not emitted in (hash, key) order", workers)
		}
		outs = append(outs, out)
	}
	for i := 1; i < len(outs); i++ {
		if !slices.EqualFunc(outs[0], outs[i], func(a, b emitted) bool {
			return a.hash == b.hash && a.key == b.key && slices.Equal(a.build, b.build) &&
				slices.EqualFunc(a.held, b.held, func(x, y Held) bool {
					return x.Ticket == y.Ticket && x.Place == y.Place && bytes.Equal(x.Value, y.Value)
				})
		}) {
			t.Errorf("push order %d emitted differently from push order 0", i)
		}
	}
}

func TestTable_size_is_what_it_reserved_and_the_formula(t *testing.T) {
	// 3 distinct keys in each part, each with 2 build records: each part's
	// slots are 4, at most three quarters full.
	const perPart, perKey = 3, 2
	s := &side{}
	for f := range record.Fences {
		for i := range perPart {
			k := fmt.Appendf(nil, "k-%03d-%d", f, i)
			for range perKey {
				s.add(fenced(f, uint64(i)), k, 8)
			}
		}
	}
	pool := mem.NewPool(1 << 30)
	acct := pool.NewAccount(nil)
	tab := build(t, acct, s, nil)
	distinct := int64(record.Fences * perPart)
	records := int64(len(s.keys))
	entries := int64(record.Fences) * 4 * EntryBytes
	if got, want := tab.Size(), entries+LinkBytes*records; got != want || acct.Used() != got {
		t.Fatalf("built: size %d, reserved %d; want %d", got, acct.Used(), want)
	}
	// Three quarters full, the best case: 53 bytes per distinct key.
	if per := float64(entries) / float64(distinct); per < 50 || per > 56 {
		t.Errorf("%.1f bytes per distinct key, want about 53", per)
	}

	// 2048 values of 40 bytes, 64 with their headers, from one worker:
	// exactly two chunks.
	const values, valueLen = 2048, 40
	need := tab.Need(values, values*valueLen, 1)
	w := tab.NewWorker()
	for i := range values {
		f, k := i%record.Fences, i/record.Fences%perPart
		if ok, err := w.Hold(fenced(f, uint64(k)), fmt.Appendf(nil, "k-%03d-%d", f, k), uint64(i), 0, make([]byte, valueLen)); !ok || err != nil {
			t.Fatalf("Hold: %v, %v", ok, err)
		}
	}
	want := entries + LinkBytes*records + values*(HeaderBytes+valueLen)
	if got := tab.Size(); got != want || acct.Used() != got {
		t.Errorf("held: size %d, reserved %d; want %d = %d entries of %d bytes, %d links of %d and %d values of %d+%d",
			got, acct.Used(), want, record.Fences*4, EntryBytes, records, LinkBytes, values, HeaderBytes, valueLen)
	}
	if tab.Size() > need {
		t.Errorf("held: size %d, over its need %d", tab.Size(), need)
	}
	tab.Free()
	if acct.Used() != 0 || pool.Used() != 0 {
		t.Errorf("freed: the account holds %d, the pool %d; want 0", acct.Used(), pool.Used())
	}
}

func TestTable_entries_take_their_slots_between_three_eighths_and_three_quarters_full(t *testing.T) {
	for perPart := 1; perPart <= 25; perPart++ {
		s := &side{}
		for f := range record.Fences {
			for i := range perPart {
				s.add(fenced(f, uint64(i)), fmt.Appendf(nil, "k-%03d-%d", f, i), 8)
			}
		}
		pool := mem.NewPool(1 << 30)
		tab := build(t, pool, s, nil)
		slots := minPart
		for perPart*4 > slots*3 {
			slots *= 2
		}
		var got int
		for f := range tab.parts {
			if n := len(tab.parts[f].slots); n != slots {
				t.Errorf("%d keys a part: part %d has %d slots, want %d", perPart, f, n, slots)
			}
			got += len(tab.parts[f].slots)
		}
		entries := int64(got) * EntryBytes
		if want := entries + LinkBytes*int64(len(s.keys)); tab.Size() != want || pool.Used() != want {
			t.Errorf("%d keys a part: size %d, reserved %d; want %d", perPart, tab.Size(), pool.Used(), want)
		}
		// Past minPart's floor, between three eighths and three quarters
		// full: about 53 to 107 bytes per distinct key.
		if per := float64(entries) / float64(record.Fences*perPart); perPart >= minPart*3/4 &&
			(per < float64(EntryBytes)*4/3 || per > float64(EntryBytes)*8/3) {
			t.Errorf("%d keys a part: %.1f bytes per distinct key, want 53 to 107", perPart, per)
		}
		tab.Free()
	}
}

func TestTable_need_bounds_its_size(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	s := keys(r, 300)
	pool := mem.NewPool(1 << 30)
	tab := build(t, pool, s, nil)
	defer tab.Free()
	const workers = 4
	var ws []*Worker
	for range workers {
		ws = append(ws, tab.NewWorker())
	}
	var values, size int64
	type pending struct {
		w     *Worker
		i     int
		value []byte
	}
	var hs []pending
	for range 30000 {
		k := r.IntN(len(s.keys))
		// Mostly small values, and a few too large for a chunk's tail.
		n := r.IntN(200)
		if r.IntN(100) == 0 {
			n = ownChunk + r.IntN(4*ownChunk)
		}
		hs = append(hs, pending{ws[r.IntN(workers)], k, make([]byte, n)})
		values++
		size += int64(n)
	}
	need := tab.Need(values, size, workers)
	for _, h := range hs {
		if _, err := h.w.Hold(s.hashes[h.i], s.keys[h.i], 0, 0, h.value); err != nil {
			t.Fatal(err)
		}
	}
	if tab.Size() > need {
		t.Errorf("size %d, over its need %d", tab.Size(), need)
	}
	if tab.Size() != pool.Used() {
		t.Errorf("size %d, reserved %d", tab.Size(), pool.Used())
	}
}

func TestTable_out_of_memory_is_an_error_and_free_releases_everything(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	s := keys(r, 2000)

	t.Run("its build chains", func(t *testing.T) {
		pool := mem.NewPool(LinkBytes*int64(len(s.keys)) - 1)
		if _, err := New(pool, s, len(s.keys)); !errors.Is(err, mem.ErrExhausted) {
			t.Errorf("New: %v, want mem.ErrExhausted", err)
		}
		if pool.Used() != 0 {
			t.Errorf("the pool holds %d, want 0", pool.Used())
		}
	})

	t.Run("its entries", func(t *testing.T) {
		pool := mem.NewPool(LinkBytes*int64(len(s.keys)) + 50<<10)
		tab, err := New(pool, s, len(s.keys))
		if err != nil {
			t.Fatal(err)
		}
		failed := -1
		for i := range s.keys {
			if err = tab.Insert(uint32(i), s.hashes[i], s.keys[i], s.vals[i]); err != nil {
				failed = i
				break
			}
		}
		if !errors.Is(err, mem.ErrExhausted) {
			t.Fatalf("Insert: %v, want mem.ErrExhausted", err)
		}
		// The table is as it was: every key before holds its records, and
		// the key that failed isn't in it.
		inserted := map[string]int{}
		for i := range failed {
			inserted[string(s.keys[i])]++
			if !tab.Contains(s.hashes[i], s.keys[i]) {
				t.Errorf("after the failure, the table doesn't hold %q, inserted before", s.keys[i])
			}
		}
		if _, ok := inserted[string(s.keys[failed])]; !ok && tab.Contains(s.hashes[failed], s.keys[failed]) {
			t.Errorf("after the failure, the table holds %q, which failed", s.keys[failed])
		}
		if tab.links[failed] != 0 {
			t.Errorf("the failed record's link is %d, want it untouched", tab.links[failed])
		}
		for f := range tab.parts {
			p := &tab.parts[f]
			for i := range p.slots {
				if e := p.slots[i]; e.key != 0 {
					g := Group{t: tab, e: &e}
					if n := g.BuildCount(); n != inserted[string(g.Key())] {
						t.Errorf("after the failure, %q has %d build records, want %d", g.Key(), n, inserted[string(g.Key())])
					}
				}
			}
		}
		if tab.Size() != pool.Used() {
			t.Errorf("size %d, reserved %d", tab.Size(), pool.Used())
		}
		tab.Free()
		if pool.Used() != 0 || tab.Size() != 0 {
			t.Errorf("freed: the pool holds %d, the table %d; want 0", pool.Used(), tab.Size())
		}
	})

	t.Run("its arenas", func(t *testing.T) {
		pool := mem.NewPool(1 << 30)
		tab := build(t, pool, s, nil)
		// Room for the table and three chunks, which four workers can't
		// all have.
		limited := mem.NewPool(tab.Size() + 3*ChunkSize)
		tab.Free()
		tab = build(t, limited, s, nil)
		ps := probes(r, s, 4000)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var failed []error
		for g := range 4 {
			w := tab.NewWorker()
			wg.Go(func() {
				for j := g; j < len(ps); j += 4 {
					p := ps[j]
					if _, err := w.Hold(p.hash, p.key, p.ticket, p.place, p.value()); err != nil {
						mu.Lock()
						failed = append(failed, err)
						mu.Unlock()
						return
					}
				}
			})
		}
		wg.Wait()
		if len(failed) == 0 {
			t.Fatal("no Hold failed")
		}
		for _, err := range failed {
			if !errors.Is(err, mem.ErrExhausted) {
				t.Errorf("Hold: %v, want mem.ErrExhausted", err)
			}
		}
		if tab.Size() != limited.Used() {
			t.Errorf("size %d, reserved %d", tab.Size(), limited.Used())
		}
		tab.Free()
		tab.Free()
		if limited.Used() != 0 || tab.Size() != 0 {
			t.Errorf("freed: the pool holds %d, the table %d; want 0", limited.Used(), tab.Size())
		}
	})
}

func TestTable_measures_matches_as_sort_merge_does(t *testing.T) {
	s := &side{}
	big, small := []byte("big"), []byte("small")
	hb, hs := record.Hash(big), record.Hash(small)
	s.add(hb, big, 100)
	s.add(hb, big, 200)
	s.add(hs, small, 1)
	tab := build(t, mem.NewPool(1<<20), s, nil)
	defer tab.Free()

	right := [][]byte{make([]byte, 300), make([]byte, 5)}
	for _, v := range right {
		if !tab.Measure(hb, big, len(v)) {
			t.Fatal("Measure didn't find big")
		}
	}
	match := &vennv1.Match{Key: big, Left: [][]byte{make([]byte, 100), make([]byte, 200)}, Right: right}
	want := int64(proto.Size(match))

	g, ok := tab.Hot(want - 1)
	if !ok || string(g.Key()) != "big" || g.Size() != want || g.BuildCount() != 2 || g.Probed() != 2 {
		t.Fatalf("Hot(%d): %v; want big, of %d bytes, with 2 records on each side", want-1, ok, want)
	}
	if _, ok := tab.Hot(want); ok {
		t.Errorf("Hot(%d) found a key; a Match of exactly the limit isn't hot", want)
	}
	// small has no Match, since nothing of the larger side has its key.
	if g, ok := tab.Hot(0); !ok || string(g.Key()) != "big" {
		t.Errorf("Hot(0) named a key with no Match")
	}

	// Of two hot keys, the first in (hash, key) order.
	s2 := &side{}
	for _, k := range []string{"y", "x"} {
		s2.add(fenced(9, 1), []byte(k), 10)
	}
	s2.add(fenced(200, 0), []byte("w"), 10)
	tab2 := build(t, mem.NewPool(1<<20), s2, nil)
	defer tab2.Free()
	for _, k := range []string{"y", "x"} {
		tab2.Measure(fenced(9, 1), []byte(k), 10)
	}
	tab2.Measure(fenced(200, 0), []byte("w"), 10)
	if g, ok := tab2.Hot(0); !ok || string(g.Key()) != "x" {
		t.Errorf("Hot(0) named %q, want x", g.Key())
	}
}

func TestSortList_is_stable(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	for n := range 40 {
		// Nodes 1..n, linked in order, sorted by a key with ties.
		next := make([]uint32, n+1)
		key := make([]int, n+1)
		for i := 1; i <= n; i++ {
			key[i] = r.IntN(4)
			if i < n {
				next[i] = uint32(i + 1)
			}
		}
		var head uint32
		if n > 0 {
			head = 1
		}
		head = sortList(head, func(r uint32) uint32 { return next[r] }, func(r, x uint32) { next[r] = x },
			func(a, b uint32) bool { return key[a] < key[b] })
		var got []uint32
		for r := head; r != 0; r = next[r] {
			got = append(got, r)
		}
		if len(got) != n {
			t.Fatalf("n=%d: sorted %d nodes", n, len(got))
		}
		if !slices.IsSortedFunc(got, func(a, b uint32) int {
			if key[a] != key[b] {
				return key[a] - key[b]
			}
			return int(a) - int(b)
		}) {
			t.Errorf("n=%d: %v not sorted stably", n, got)
		}
	}
}

func BenchmarkTable_build_and_probe(b *testing.B) {
	const buildKeys, probeRecords, workers = 100_000, 400_000, 4
	s := &side{}
	for i := range buildKeys {
		k := binary.BigEndian.AppendUint64([]byte("key-"), uint64(i))
		s.add(record.Hash(k), k, 32)
	}
	type rec struct {
		key  []byte
		hash uint64
	}
	ps := make([]rec, probeRecords)
	r := rand.New(rand.NewPCG(11, 12))
	for i := range ps {
		// Half the larger side's keys are on the build side.
		k := binary.BigEndian.AppendUint64([]byte("key-"), uint64(r.IntN(2*buildKeys)))
		ps[i] = rec{k, record.Hash(k)}
	}
	value := make([]byte, 32)
	pool := mem.NewPool(1 << 30)
	b.ReportAllocs()
	n := 0
	for b.Loop() {
		n++
		tab := build(b, pool, s, nil)
		var wg sync.WaitGroup
		for g := range workers {
			w := tab.NewWorker()
			wg.Go(func() {
				for j := g; j < len(ps); j += workers {
					if _, err := w.Hold(ps[j].hash, ps[j].key, uint64(j), 0, value); err != nil {
						panic(err)
					}
				}
			})
		}
		wg.Wait()
		for f := range record.Fences {
			if err := tab.Emit(f, func(Group) error { return nil }); err != nil {
				b.Fatal(err)
			}
		}
		tab.Free()
	}
	b.ReportMetric(float64(buildKeys+probeRecords)*float64(n)/b.Elapsed().Seconds(), "records/s")
}
