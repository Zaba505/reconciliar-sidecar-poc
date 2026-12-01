// Package hashtable is the table a hash join fills from its build side and
// probes with its larger side (docs/proposal/v2/hash.md, "The table").
//
// It answers one question for each record of the larger side, whether its
// key is on the build side, and gathers what each key's Match will carry.
// Each key has one entry and two chains, linked lists of its records: the
// build chain, of its records on the build side, and the held chain, of the
// values held for it from the larger side.
//
// Nothing is allocated per record. The table is a few large arrays and
// arenas, each reserved from the pool through the run's account before it
// is allocated, and its links are offsets into them, not Go pointers, so
// the garbage collector doesn't trace them and Size is exactly what the
// table reserved:
//
//   - EntryBytes per slot of the entries' arrays. A part's slots are a
//     power of two, at least minPart once it holds a key, doubled when they
//     would pass three quarters full, so they are between three eighths
//     and three quarters full: between about 53 and 107 bytes per distinct
//     key of the build side, and at least minPart slots for each part that
//     holds a key. Size gives the exact figure once Insert is done. A part
//     growing holds its old and new slots at once, for a moment: 1.5 times
//     the new slots;
//   - LinkBytes per record of the build side, whose records stay where
//     they are, in the build side's blocks: the table reads their keys and
//     their places in ingest order through Build;
//   - the workers' arenas, which hold each held value behind a header of
//     HeaderBytes.
//
// The entries are split by fence into record.Fences parts, each an
// open-addressing table of its own, so that each part can be emitted as one
// task.
//
// A table is used in three phases, which the caller orders. Insert indexes
// the build side, from one goroutine. Then any number of goroutines Measure
// keys, for the probe pass, or Hold values, each through a Worker of its
// own: they share the table without locks, pushing values onto a key's
// chain by compare-and-swap of its head. Then Emit emits each part, one
// part per goroutine at most.
package hashtable

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"iter"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"

	"google.golang.org/protobuf/encoding/protowire"

	"poc/internal/mem"
	"poc/internal/record"
)

// entry is one distinct key of the build side. A slot whose key is 0 is
// empty.
type entry struct {
	hash uint64
	// held is the head of the key's held chain, a ref, or 0. Workers push
	// onto it by compare-and-swap.
	held uint64
	// size is the encoded size the key's Match would have, as sort_merge
	// measures it for HOT_KEY: its key's field and every value's, of both
	// sides. Measure adds to it atomically.
	size int64
	// probed counts the values of the larger side Measure found the key
	// for.
	probed uint64
	// key is the build record, plus one, whose key bytes are the key's.
	key uint32
	// build is the head of the build chain, a build record plus one, or 0.
	build uint32
}

const (
	// EntryBytes is what one slot of a part's entries takes.
	EntryBytes = int64(unsafe.Sizeof(entry{}))
	// LinkBytes is what the build chain takes per record of the build
	// side.
	LinkBytes = 4
	// HeaderBytes is the header in front of each held value: its ingest
	// ticket, its place, its length and the link to the key's previous held
	// value.
	HeaderBytes = 24
	// ChunkSize is the size of a worker's arena chunks.
	ChunkSize = 64 << 10
	// ownChunk is the smallest held value, with its header, that gets a
	// chunk of its own, rather than a chunk's tail. A chunk then wastes
	// less than a 64th, at its tail, of what it holds.
	ownChunk = ChunkSize / 64 // 1 KiB
	// minPart is the size of a part's first array of entries.
	minPart = 4
)

// A ref names a held value: its worker, plus one, in the top 16 bits, then
// the chunk of that worker's arena it is in, in 24 bits, and its offset in
// the chunk, in the low 24. 0 is the end of a chain.
const (
	refWorkerShift = 48
	refChunkShift  = 24
	refMask        = 1<<24 - 1
	maxWorkers     = 1<<16 - 1
	maxChunks      = 1 << 24
)

// Build is the build side, as the table reads it: its records numbered from
// 0, in any order, each where Ingest left it. It must be safe for
// concurrent reads, which Measure and Hold make.
type Build interface {
	// Key returns the key of build record rec.
	Key(rec uint32) []byte
	// Order returns build record rec's place in ingest order: a larger one
	// came later.
	Order(rec uint32) uint64
}

// Table is the table of one build side.
type Table struct {
	acct  mem.Reserver
	build Build

	links []uint32 // of the build chains, by build record: the next, plus one
	parts [record.Fences]part

	reserved atomic.Int64

	mu      sync.Mutex
	workers []*Worker
	freed   bool
}

// part is one fence's entries.
type part struct {
	slots   []entry // len a power of two, or 0
	n       int     // slots in use
	emitted bool    // its slots are sorted, and it can't be looked up
}

// New reserves through acct, and returns, the table of build, which has
// records records. It fails, with an error wrapping mem.ErrExhausted, if
// acct can't give it their build chain.
func New(acct mem.Reserver, build Build, records int) (*Table, error) {
	if records < 0 || int64(records) >= math.MaxUint32 {
		return nil, fmt.Errorf("hashtable: %d build records", records)
	}
	t := &Table{acct: acct, build: build}
	n := int64(records) * LinkBytes
	if err := t.reserve(n); err != nil {
		return nil, fmt.Errorf("hashtable: reserve the build chains of %d records: %w", records, err)
	}
	t.links = make([]uint32, records)
	return t, nil
}

func (t *Table) reserve(n int64) error {
	if n == 0 {
		return nil
	}
	if err := t.acct.Reserve(n); err != nil {
		return err
	}
	t.reserved.Add(n)
	return nil
}

func (t *Table) release(n int64) {
	if n == 0 {
		return
	}
	t.acct.Release(n)
	t.reserved.Add(-n)
}

// Keys returns the number of distinct keys in the table: of the build
// side's non-empty keys.
func (t *Table) Keys() int {
	n := 0
	for f := range t.parts {
		n += t.parts[f].n
	}
	return n
}

// Size returns the bytes the table holds, all of which it reserved: its
// entries, its build chains and its workers' arenas.
func (t *Table) Size() int64 { return t.reserved.Load() }

// Need returns the most the table can hold once workers workers have held
// values values of bytes bytes in all: what it holds now, and in the
// arenas, the values with their headers, the tails of chunks that a value
// didn't fit, less than a 63rd of those, and each worker's last chunk,
// which it may not fill. It is what a Classify that holds those values
// reserves.
func (t *Table) Need(values, bytes int64, workers int) int64 {
	held := HeaderBytes*values + bytes
	return t.Size() + held + held/63 + int64(workers)*ChunkSize
}

// MatchBytes returns what a value or key of n bytes adds to the encoded
// size of a Match: a bytes field whose tag takes one byte, as sort_merge's
// emitter counts it for HOT_KEY.
func MatchBytes(n int) int64 { return 1 + int64(protowire.SizeVarint(uint64(n))) + int64(n) }

// Insert indexes build record rec, whose key's hash is hash, and whose
// value is valueLen bytes, adding it to its key's build chain, and its
// key to the table if it is new. An empty key is never in the table, and
// Insert ignores it. Insert must not run concurrently with any other method
// but Size. It fails, with an error wrapping mem.ErrExhausted, if the
// key's part needs more slots and the pool can't give them; the table is
// then as it was.
func (t *Table) Insert(rec uint32, hash uint64, key []byte, valueLen int) error {
	if len(key) == 0 {
		return nil
	}
	if int(rec) >= len(t.links) {
		panic(fmt.Sprintf("hashtable: Insert of build record %d of %d", rec, len(t.links)))
	}
	f := record.Fence(hash)
	p := &t.parts[f]
	if p.emitted {
		panic(fmt.Sprintf("hashtable: Insert into part %d, emitted", f))
	}
	if i, ok := t.find(p, hash, key); ok {
		e := &p.slots[i]
		t.links[rec] = e.build
		e.build = rec + 1
		e.size += MatchBytes(valueLen)
		return nil
	}
	if (p.n+1)*4 > len(p.slots)*3 {
		if err := t.grow(p); err != nil {
			return fmt.Errorf("hashtable: grow part %d: %w", f, err)
		}
	}
	i, _ := t.find(p, hash, key)
	t.links[rec] = 0
	p.slots[i] = entry{hash: hash, key: rec + 1, build: rec + 1, size: MatchBytes(len(key)) + MatchBytes(valueLen)}
	p.n++
	return nil
}

// grow doubles p's slots, reserving the new ones before it lets the old go.
func (t *Table) grow(p *part) error {
	n := max(minPart, 2*len(p.slots))
	if err := t.reserve(int64(n) * EntryBytes); err != nil {
		return err
	}
	old := p.slots
	p.slots = make([]entry, n)
	mask := uint64(n - 1)
	for _, e := range old {
		if e.key == 0 {
			continue
		}
		i := e.hash & mask
		for p.slots[i].key != 0 {
			i = (i + 1) & mask
		}
		p.slots[i] = e
	}
	t.release(int64(len(old)) * EntryBytes)
	return nil
}

// find returns the slot of p holding key, whose hash is hash, and true, or
// the empty slot where it would go, and false. p must have an empty slot,
// or no slots at all.
func (t *Table) find(p *part, hash uint64, key []byte) (uint64, bool) {
	if len(p.slots) == 0 {
		return 0, false
	}
	mask := uint64(len(p.slots) - 1)
	for i := hash & mask; ; i = (i + 1) & mask {
		e := &p.slots[i]
		if e.key == 0 {
			return i, false
		}
		if e.hash == hash && bytes.Equal(t.build.Key(e.key-1), key) {
			return i, true
		}
	}
}

// lookup returns the entry of key, whose hash is hash, or nil.
func (t *Table) lookup(hash uint64, key []byte) *entry {
	if len(key) == 0 {
		return nil
	}
	p := &t.parts[record.Fence(hash)]
	if p.emitted {
		panic(fmt.Sprintf("hashtable: lookup in part %d, emitted", record.Fence(hash)))
	}
	i, ok := t.find(p, hash, key)
	if !ok {
		return nil
	}
	return &p.slots[i]
}

// Contains reports whether key, whose hash is hash, is on the build side.
func (t *Table) Contains(hash uint64, key []byte) bool { return t.lookup(hash, key) != nil }

// Measure adds a value of valueLen bytes of the larger side, whose key is
// key and its hash hash, to the size of the key's Match, if key is in the
// table, and reports whether it is. It holds nothing, and is safe to call
// concurrently with Measure and Hold.
func (t *Table) Measure(hash uint64, key []byte, valueLen int) bool {
	e := t.lookup(hash, key)
	if e == nil {
		return false
	}
	atomic.AddInt64(&e.size, MatchBytes(valueLen))
	atomic.AddUint64(&e.probed, 1)
	return true
}

// Worker is one goroutine's arena of held values. It is not safe for
// concurrent use; each goroutine that holds values needs its own.
type Worker struct {
	t   *Table
	id  uint64 // its index in t.workers, plus one
	buf [][]byte
	cur int // the chunk values go into, or -1
	n   int // bytes of buf[cur] in use
}

// NewWorker returns a new Worker of the table.
func (t *Table) NewWorker() *Worker {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.workers) == maxWorkers {
		panic("hashtable: too many workers")
	}
	w := &Worker{t: t, id: uint64(len(t.workers) + 1), cur: -1}
	t.workers = append(t.workers, w)
	return w
}

// alloc returns room for n bytes in w's arena and its ref.
func (w *Worker) alloc(n int) ([]byte, uint64, error) {
	if len(w.buf) == maxChunks {
		return nil, 0, fmt.Errorf("hashtable: a worker's arena is full at %d chunks", maxChunks)
	}
	if n >= ownChunk {
		if err := w.t.reserve(int64(n)); err != nil {
			return nil, 0, err
		}
		w.buf = append(w.buf, make([]byte, n))
		return w.buf[len(w.buf)-1], w.id<<refWorkerShift | uint64(len(w.buf)-1)<<refChunkShift, nil
	}
	if w.cur < 0 || ChunkSize-w.n < n {
		if err := w.t.reserve(ChunkSize); err != nil {
			return nil, 0, err
		}
		w.buf = append(w.buf, make([]byte, ChunkSize))
		w.cur, w.n = len(w.buf)-1, 0
	}
	off := w.n
	w.n += n
	return w.buf[w.cur][off:w.n:w.n], w.id<<refWorkerShift | uint64(w.cur)<<refChunkShift | uint64(off), nil
}

// Hold copies value, of the larger side, whose key is key and its hash
// hash, into w's arena, and pushes it onto its key's held chain, if key is
// in the table, and reports whether it is. ticket and place are its place
// in ingest order: its Append stretch's ticket and its place in the
// stretch. Hold is safe to call concurrently with Measure and Hold, each
// goroutine through its own Worker. It fails, with an error wrapping
// mem.ErrExhausted, if the pool can't give w another chunk; the value is
// then not held.
func (w *Worker) Hold(hash uint64, key []byte, ticket uint64, place uint32, value []byte) (bool, error) {
	e := w.t.lookup(hash, key)
	if e == nil {
		return false, nil
	}
	if int64(len(value)) > math.MaxUint32 {
		return false, fmt.Errorf("hashtable: a value of %d bytes", len(value))
	}
	b, ref, err := w.alloc(HeaderBytes + len(value))
	if err != nil {
		return false, fmt.Errorf("hashtable: hold a value of %d bytes: %w", len(value), err)
	}
	binary.LittleEndian.PutUint64(b, ticket)
	binary.LittleEndian.PutUint32(b[8:], place)
	binary.LittleEndian.PutUint32(b[12:], uint32(len(value)))
	copy(b[HeaderBytes:], value)
	for {
		head := atomic.LoadUint64(&e.held)
		binary.LittleEndian.PutUint64(b[16:], head)
		if atomic.CompareAndSwapUint64(&e.held, head, ref) {
			return true, nil
		}
	}
}

// heldAt returns the header and value of the held value ref names, among
// workers.
func heldAt(workers []*Worker, ref uint64) []byte {
	w := workers[ref>>refWorkerShift-1]
	c := w.buf[ref>>refChunkShift&refMask]
	off := ref & refMask
	n := uint64(binary.LittleEndian.Uint32(c[off+12:]))
	return c[off : off+HeaderBytes+n]
}

func heldNext(h []byte) uint64 { return binary.LittleEndian.Uint64(h[16:]) }

func heldOrder(h []byte) (uint64, uint32) {
	return binary.LittleEndian.Uint64(h), binary.LittleEndian.Uint32(h[8:])
}

// Held is a held value of the larger side, as Group.Held gives it.
type Held struct {
	Ticket uint64
	Place  uint32
	// Value aliases the worker's arena: it is valid until the table is
	// freed, and must not be changed.
	Value []byte
}

// Group is one key of the table: its entry, and its chains.
type Group struct {
	t       *Table
	e       *entry
	workers []*Worker
}

// Hash returns the key's hash.
func (g Group) Hash() uint64 { return g.e.hash }

// Key returns the key. It aliases the build side.
func (g Group) Key() []byte { return g.t.build.Key(g.e.key - 1) }

// Size returns the encoded size of the key's Match, as the probe pass
// measured it: the key's field, and every value's of the build side and
// of those Measure found the key for.
func (g Group) Size() int64 { return atomic.LoadInt64(&g.e.size) }

// Probed returns how many values of the larger side Measure found the key
// for.
func (g Group) Probed() uint64 { return atomic.LoadUint64(&g.e.probed) }

// Build returns the key's records on the build side: in ingest order once
// Emit has sorted them, and in the reverse of their insertion order before.
func (g Group) Build() iter.Seq[uint32] {
	return func(yield func(uint32) bool) {
		for r := g.e.build; r != 0; r = g.t.links[r-1] {
			if !yield(r - 1) {
				return
			}
		}
	}
}

// BuildCount returns how many records the key has on the build side.
func (g Group) BuildCount() int {
	n := 0
	for range g.Build() {
		n++
	}
	return n
}

// Held returns the values held for the key: in ingest order once Emit has
// sorted them, and in no order before.
func (g Group) Held() iter.Seq[Held] {
	return func(yield func(Held) bool) {
		for r := g.e.held; r != 0; {
			h := heldAt(g.workers, r)
			ticket, place := heldOrder(h)
			if !yield(Held{Ticket: ticket, Place: place, Value: h[HeaderBytes:len(h):len(h)]}) {
				return
			}
			r = heldNext(h)
		}
	}
}

// snapshot returns the table's workers.
func (t *Table) snapshot() []*Worker {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.workers
}

// Emit sorts part's entries by (hash, key), and each key's chains by ingest
// order, and calls fn with each key in that order, stopping at the first
// error fn returns, which it returns. The order depends only on what the
// table holds, never on the order in which workers pushed it. Emit must be
// called once every Hold has returned, and once per part: a part emitted
// can't be looked up again. Parts may be emitted concurrently.
func (t *Table) Emit(part int, fn func(Group) error) error {
	p := &t.parts[part]
	if p.emitted {
		panic(fmt.Sprintf("hashtable: part %d emitted twice", part))
	}
	p.emitted = true
	j := 0
	for i := range p.slots {
		if p.slots[i].key != 0 {
			p.slots[j] = p.slots[i]
			j++
		}
	}
	clear(p.slots[j:])
	ents := p.slots[:j]
	slices.SortFunc(ents, func(a, b entry) int {
		return cmp.Or(cmp.Compare(a.hash, b.hash), bytes.Compare(t.build.Key(a.key-1), t.build.Key(b.key-1)))
	})
	workers := t.snapshot()
	links := t.links
	for i := range ents {
		e := &ents[i]
		e.build = sortList(e.build,
			func(r uint32) uint32 { return links[r-1] },
			func(r, next uint32) { links[r-1] = next },
			func(a, b uint32) bool { return t.build.Order(a-1) < t.build.Order(b-1) })
		e.held = sortList(e.held,
			func(r uint64) uint64 { return heldNext(heldAt(workers, r)) },
			func(r, next uint64) { binary.LittleEndian.PutUint64(heldAt(workers, r)[16:], next) },
			func(a, b uint64) bool {
				at, ap := heldOrder(heldAt(workers, a))
				bt, bp := heldOrder(heldAt(workers, b))
				return at < bt || at == bt && ap < bp
			})
		if err := fn(Group{t: t, e: e, workers: workers}); err != nil {
			return err
		}
	}
	return nil
}

// Hot returns, of the keys whose Match the probe pass measured as larger
// than limit bytes, the first in (hash, key) order: the key sort_merge's
// HOT_KEY error would name. A key Measure never found for has no Match,
// whatever its size. Hot must not run concurrently with Insert, Measure or
// Emit.
func (t *Table) Hot(limit int64) (Group, bool) {
	var hot *entry
	for f := range t.parts {
		p := &t.parts[f]
		if p.emitted {
			panic(fmt.Sprintf("hashtable: Hot after part %d was emitted", f))
		}
		for i := range p.slots {
			e := &p.slots[i]
			if e.key == 0 || e.probed == 0 || e.size <= limit {
				continue
			}
			if hot == nil || e.hash < hot.hash ||
				e.hash == hot.hash && bytes.Compare(t.build.Key(e.key-1), t.build.Key(hot.key-1)) < 0 {
				hot = e
			}
		}
		if hot != nil {
			// Parts are in fence order, and a fence is the top of the hash.
			break
		}
	}
	if hot == nil {
		return Group{}, false
	}
	return Group{t: t, e: hot, workers: t.snapshot()}, true
}

// Free releases everything the table reserved. The table, and every Group
// and Held value it gave, must not be used again. Free may be called more
// than once.
func (t *Table) Free() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.freed {
		return
	}
	t.freed = true
	n := int64(len(t.links)) * LinkBytes
	t.links = nil
	for f := range t.parts {
		n += int64(len(t.parts[f].slots)) * EntryBytes
		t.parts[f] = part{}
	}
	for _, w := range t.workers {
		for _, c := range w.buf {
			n += int64(len(c)) // what alloc reserved for it
		}
		w.buf, w.cur = nil, -1
	}
	t.workers = nil
	t.release(n)
}

// sortList sorts the list that starts at head, linked by next and setNext
// and ended by 0, by less, stably, in place, and returns its new head. It
// allocates nothing but its stack, of a depth logarithmic in the list's
// length.
func sortList[R uint32 | uint64](head R, next func(R) R, setNext func(R, R), less func(a, b R) bool) R {
	if head == 0 || next(head) == 0 {
		return head
	}
	// Split after the middle, found by a slow and a fast walk.
	slow, fast := head, next(head)
	for fast != 0 && next(fast) != 0 {
		slow, fast = next(slow), next(next(fast))
	}
	second := next(slow)
	setNext(slow, 0)
	a := sortList(head, next, setNext, less)
	b := sortList(second, next, setNext, less)
	// Merge, taking from a on ties to keep it stable.
	var first, last R
	push := func(r R) {
		if first == 0 {
			first = r
		} else {
			setNext(last, r)
		}
		last = r
	}
	for a != 0 && b != 0 {
		if less(b, a) {
			r := b
			b = next(b)
			push(r)
		} else {
			r := a
			a = next(a)
			push(r)
		}
	}
	for _, rest := range [2]R{a, b} {
		if rest != 0 {
			push(rest)
		}
	}
	return first
}
