package measure

import (
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"unsafe"

	"poc/internal/metrics"
	"poc/internal/record"
)

// SampleKeys is the number of keys in a run's key sample. It is fixed, and
// not a setting (docs/proposal/v2/open-questions.md, question 4).
const SampleKeys = 1024

// HashRanges is the number of equal ranges of the hash each side's bytes
// are counted in.
const HashRanges = 1024

// rangeShift makes a hash's top bits its range, as its top byte is its fence
// (record.Fence), so that ranges nest in fences, and a partition at any
// power-of-two count up to HashRanges is a run of whole ranges.
const rangeShift = 64 - 10

// Partitions are the partition counts partition skew is reported at.
var Partitions = [...]int{64, 256, 1024}

// HashRange returns the range of hash.
func HashRange(hash uint64) int { return int(hash >> rangeShift) }

// Ranges is one side's key and value bytes in each range of the hash, empty
// keys' included, whose hash is 0.
type Ranges [HashRanges]uint64

// Merge adds o's bytes to r's.
func (r *Ranges) Merge(o *Ranges) {
	for i := range r {
		r[i] += o[i]
	}
}

// Partition returns the bytes of partition i of p, a power of two up to
// HashRanges: those of hashes whose top log2(p) bits are i.
func (r *Ranges) Partition(p, i int) uint64 {
	per := HashRanges / p
	var n uint64
	for _, b := range r[i*per : (i+1)*per] {
		n += b
	}
	return n
}

// Skew returns the largest of p partitions' bytes over their mean, or 0 if
// there are no bytes.
func (r *Ranges) Skew(p int) float64 {
	var total, most uint64
	for i := range p {
		n := r.Partition(p, i)
		total += n
		most = max(most, n)
	}
	if total == 0 {
		return 0
	}
	return float64(most) * float64(p) / float64(total)
}

// sampled is one key of a sample.
type sampled struct {
	hash    uint64
	key     string
	records [2]uint64 // per side
	values  [2]uint64 // value bytes per side
	// The bytes the key's values add to its Match beyond the values: each
	// field's tag and length.
	fields uint64
}

// tableSlots is the size of a sample's hash table: twice the keys, so that
// probes stay short.
const tableSlots = 2 * SampleKeys

// Sample is a run's bottom-k sample of its keys: the SampleKeys distinct
// non-empty keys with the smallest hashes, two keys of the same hash told
// apart by their bytes. For each it counts, per side, records and value
// bytes. Every stream of a run adds to the one sample. It is safe for
// concurrent use.
//
// The cutoff only falls, as keys of smaller hashes arrive, so a key that is
// in the sample at the end had every one of its records counted: a record
// whose hash is above the cutoff is of a key the sample can never hold
// again. A caller compares each record's hash with Cutoff, hands Add only
// those at or below it, and calls Skipped for a non-empty key above it.
type Sample struct {
	cutoff atomic.Uint64
	// skipped says a caller left out a key above the cutoff, which is set
	// only once the sample is full: so the run has more keys than it.
	skipped atomic.Bool

	mu sync.Mutex
	n  int
	// dropped says a key was left out, so the sample holds fewer keys than
	// the run has, and its figures are estimates.
	dropped bool
	freed   bool
	// held is the bytes of the copies of the sample's keys.
	held int64
	// heap orders the keys by (hash, key), largest first: the one a smaller
	// key evicts. table finds a key: slot i holds the key's index plus 1, or
	// 0 if empty, by linear probing from its hash's low bits.
	heap  [SampleKeys]uint16
	table [tableSlots]uint16
	keys  [SampleKeys]sampled
}

// Keys is a run's key sample and its hash ranges, kept from the run's first
// Ingest message to its Seal, for which they are reserved from the pool.
type Keys struct {
	Sample
	// Ranges is each side's hash ranges: those of the run's committed
	// streams, merged. The run manager guards it.
	Ranges [2]Ranges
}

// KeysBytes is the memory a run's Keys takes, but for the copies of its
// sampled keys, which Add accounts for.
const KeysBytes = int64(unsafe.Sizeof(Keys{}))

// NewKeys returns an empty Keys.
func NewKeys() *Keys {
	k := &Keys{}
	k.cutoff.Store(math.MaxUint64)
	return k
}

// Free empties the sample and returns the bytes it held: KeysBytes and its
// keys' copies. An Add that follows adds nothing. Free after Free returns 0.
func (k *Keys) Free() int64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.freed {
		return 0
	}
	k.freed = true
	n := KeysBytes + k.held
	k.held = 0
	for i := range k.n {
		k.keys[i] = sampled{}
	}
	k.n, k.dropped = 0, false
	k.table = [tableSlots]uint16{}
	return n
}

// Cutoff returns the largest hash the sample may still admit. Reading it
// takes no lock.
func (s *Sample) Cutoff() uint64 { return s.cutoff.Load() }

// Skipped records that a caller left out a non-empty key whose hash is
// above the cutoff. A sample whose first keys were the run's smallest
// admits no other, and only this tells it the run had more. It takes no
// lock, and writes only the first time.
func (s *Sample) Skipped() {
	if !s.skipped.Load() {
		s.skipped.Store(true)
	}
}

// fieldOverhead is what a value of n bytes adds to a Match beyond its bytes:
// a one-byte tag and its length, as sort_merge measures a Match for
// HOT_KEY (internal/join, bytesField).
func fieldOverhead(n int) uint64 { return 1 + uint64(bits.Len64(uint64(n)|1)+6)/7 }

// Add adds n records of side, under one lock: rec(j) returns the j-th's
// hash, key and value size. Records of empty keys are skipped. It returns
// the change in the bytes of the sample's copies of keys: what keys it
// admitted take, less what keys it evicted took. The caller accounts for
// them: a copy is never larger than the message whose record it copies.
func (s *Sample) Add(side record.Side, n int, rec func(j int) (hash uint64, key []byte, value int)) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.freed {
		return 0
	}
	var delta int64
	for j := range n {
		h, key, value := rec(j)
		if len(key) == 0 {
			continue
		}
		e := s.find(h, key)
		if e == nil {
			var d int64
			if e, d = s.admit(h, key); e == nil {
				continue
			}
			delta += d
		}
		e.records[side]++
		e.values[side] += uint64(value)
		e.fields += fieldOverhead(value)
	}
	s.held += delta
	return delta
}

// before reports whether the key of hash h sorts before e's key, by hash
// and then by bytes.
func before(h uint64, key []byte, e *sampled) bool {
	if h != e.hash {
		return h < e.hash
	}
	return string(key) < e.key
}

// find returns the sampled key of hash h, or nil.
func (s *Sample) find(h uint64, key []byte) *sampled {
	for i := h & (tableSlots - 1); ; i = (i + 1) & (tableSlots - 1) {
		t := s.table[i]
		if t == 0 {
			return nil
		}
		if e := &s.keys[t-1]; e.hash == h && e.key == string(key) {
			return e
		}
	}
}

// admit adds key, of hash h, which the sample doesn't hold, and returns its
// entry and the bytes its copy changes the held keys by, less those of the
// key it evicted. It returns nil if the sample is full and key sorts after
// every key in it.
func (s *Sample) admit(h uint64, key []byte) (*sampled, int64) {
	var idx uint16
	var delta int64
	if s.n == SampleKeys {
		s.dropped = true
		top := &s.keys[s.heap[0]]
		if !before(h, key, top) {
			return nil, 0
		}
		idx = s.heap[0]
		delta -= int64(len(top.key))
		s.unlink(idx)
		s.keys[idx] = sampled{hash: h, key: string(key)}
		s.siftDown(0)
	} else {
		idx = uint16(s.n)
		s.keys[idx] = sampled{hash: h, key: string(key)}
		s.heap[s.n] = idx
		s.n++
		s.siftUp(s.n - 1)
	}
	s.link(idx)
	if s.n == SampleKeys {
		s.cutoff.Store(s.keys[s.heap[0]].hash)
	}
	return &s.keys[idx], delta + int64(len(key))
}

// link puts key idx in the table.
func (s *Sample) link(idx uint16) {
	i := s.keys[idx].hash & (tableSlots - 1)
	for s.table[i] != 0 {
		i = (i + 1) & (tableSlots - 1)
	}
	s.table[i] = idx + 1
}

// unlink takes key idx out of the table, shifting back the keys that
// probed past it.
func (s *Sample) unlink(idx uint16) {
	i := s.keys[idx].hash & (tableSlots - 1)
	for s.table[i] != idx+1 {
		i = (i + 1) & (tableSlots - 1)
	}
	for j := i; ; {
		j = (j + 1) & (tableSlots - 1)
		t := s.table[j]
		if t == 0 {
			break
		}
		// t stays if its home slot is cyclically in (i, j].
		home := s.keys[t-1].hash & (tableSlots - 1)
		if (i < j && i < home && home <= j) || (i > j && (i < home || home <= j)) {
			continue
		}
		s.table[i] = t
		i = j
	}
	s.table[i] = 0
}

// above reports whether heap element a sorts after element b.
func (s *Sample) above(a, b int) bool {
	x, y := &s.keys[s.heap[a]], &s.keys[s.heap[b]]
	if x.hash != y.hash {
		return x.hash > y.hash
	}
	return x.key > y.key
}

func (s *Sample) siftUp(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !s.above(i, p) {
			return
		}
		s.heap[i], s.heap[p] = s.heap[p], s.heap[i]
		i = p
	}
}

func (s *Sample) siftDown(i int) {
	for {
		c := 2*i + 1
		if c >= s.n {
			return
		}
		if c+1 < s.n && s.above(c+1, c) {
			c++
		}
		if !s.above(c, i) {
			return
		}
		s.heap[i], s.heap[c] = s.heap[c], s.heap[i]
		i = c
	}
}

// SampledKey is what the sample counted of one key.
type SampledKey = metrics.SampledKey

// KeyShape is what a run's sample estimates of its keys.
type KeyShape struct {
	// Distinct non-empty keys on the left only, the right only and both
	// sides: exact if the run had no more than SampleKeys of them, and
	// otherwise estimated to about ±3%.
	LeftOnly, RightOnly, Both uint64
	// Records per key of each side, over the sampled keys on that side.
	RecordsPerKeyMean [2]float64
	RecordsPerKeyMax  [2]uint64
	// Every sampled key, in no particular order.
	Keys []SampledKey
	// Scale is the run's keys each sampled key stands for: 1 if the sample
	// holds every one, and otherwise the factor that scales the sample's
	// counts to the run's estimates.
	Scale float64
}

// Shape returns what the sample estimates. It is called once ingest is
// over. After Free it is empty.
func (s *Sample) Shape() KeyShape {
	s.mu.Lock()
	defer s.mu.Unlock()
	shape := KeyShape{Keys: make([]SampledKey, 0, s.n), Scale: 1}
	var regions [3]uint64 // left only, right only, both
	var records [2]uint64
	var keys [2]int
	for _, e := range s.keys[:s.n] {
		k := SampledKey{KeySize: uint64(len(e.key)), Records: e.records, ValueBytes: e.values}
		switch {
		case e.records[record.Right] == 0:
			regions[0]++
		case e.records[record.Left] == 0:
			regions[1]++
		default:
			regions[2]++
			k.MatchSize = fieldSize(uint64(len(e.key))) + e.values[record.Left] + e.values[record.Right] + e.fields
		}
		for side, r := range e.records {
			if r > 0 {
				records[side] += r
				keys[side]++
				shape.RecordsPerKeyMax[side] = max(shape.RecordsPerKeyMax[side], r)
			}
		}
		shape.Keys = append(shape.Keys, k)
	}
	for side := range keys {
		if keys[side] > 0 {
			shape.RecordsPerKeyMean[side] = float64(records[side]) / float64(keys[side])
		}
	}
	shape.LeftOnly, shape.RightOnly, shape.Both = regions[0], regions[1], regions[2]
	if (s.dropped || s.skipped.Load()) && s.n > 0 {
		// The k-th smallest of D uniform hashes, as a share of the hash's
		// range, is about k/D, so the run has about (k-1)/u distinct keys,
		// u the largest sampled hash's share; the estimate's relative
		// standard error is about 1/sqrt(k-2), 3.1% for 1,024. Each region
		// has its share of the sample's keys.
		u := (float64(s.keys[s.heap[0]].hash) + 1) / (1 << 64)
		scale := float64(SampleKeys-1) / u / float64(s.n)
		shape.Scale = scale
		shape.LeftOnly = uint64(math.Round(float64(regions[0]) * scale))
		shape.RightOnly = uint64(math.Round(float64(regions[1]) * scale))
		shape.Both = uint64(math.Round(float64(regions[2]) * scale))
	}
	return shape
}

// fieldSize is the encoded size of a bytes field of n bytes with a one-byte
// tag.
func fieldSize(n uint64) uint64 { return 1 + uint64(bits.Len64(n|1)+6)/7 + n }
