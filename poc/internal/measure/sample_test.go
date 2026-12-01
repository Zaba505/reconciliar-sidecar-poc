package measure

import (
	"cmp"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"poc/internal/record"
)

// rec is one record given to a Sample.
type rec struct {
	side  record.Side
	key   []byte
	value int
}

// add hands recs to s as the run manager does: only those whose hash is at
// or below the cutoff, a batch at a time, telling it of a key above.
func add(s *Sample, recs []rec) {
	const batch = 64
	for len(recs) > 0 {
		n := min(batch, len(recs))
		var pass []rec
		for _, r := range recs[:n] {
			switch h := record.Hash(r.key); {
			case len(r.key) == 0:
			case h <= s.Cutoff():
				pass = append(pass, r)
			default:
				s.Skipped()
			}
		}
		for len(pass) > 0 {
			// One side per call, as one message is.
			side := pass[0].side
			i := 0
			for i < len(pass) && pass[i].side == side {
				i++
			}
			part := pass[:i]
			s.Add(side, len(part), func(j int) (uint64, []byte, int) {
				return record.Hash(part[j].key), part[j].key, part[j].value
			})
			pass = pass[i:]
		}
		recs = recs[n:]
	}
}

// truth is the exact figures of a run's keys.
type truth struct {
	regions [3]int // left only, right only, both
	mean    [2]float64
	sd      [2]float64 // of records per key, per side
	keys    map[string]*sampled
}

func truthOf(recs []rec) truth {
	t := truth{keys: map[string]*sampled{}}
	for _, r := range recs {
		if len(r.key) == 0 {
			continue
		}
		k := t.keys[string(r.key)]
		if k == nil {
			k = &sampled{hash: record.Hash(r.key), key: string(r.key)}
			t.keys[string(r.key)] = k
		}
		k.records[r.side]++
		k.values[r.side] += uint64(r.value)
		k.fields += fieldOverhead(r.value)
	}
	var sum, sq [2]float64
	var on [2]int
	for _, k := range t.keys {
		switch {
		case k.records[record.Right] == 0:
			t.regions[0]++
		case k.records[record.Left] == 0:
			t.regions[1]++
		default:
			t.regions[2]++
		}
		for s, n := range k.records {
			if n > 0 {
				sum[s] += float64(n)
				sq[s] += float64(n) * float64(n)
				on[s]++
			}
		}
	}
	for s := range on {
		t.mean[s] = sum[s] / float64(on[s])
		t.sd[s] = math.Sqrt(sq[s]/float64(on[s]) - t.mean[s]*t.mean[s])
	}
	return t
}

// generate returns the records of keys distinct keys, a share of them on
// the left only, a share on the right only and the rest on both, each with
// 1 to most records per side it is on, in random order.
func generate(rng *rand.Rand, keys int, leftOnly, rightOnly float64, most int) []rec {
	var out []rec
	for i := range keys {
		key := fmt.Appendf(nil, "key-%d-%d", rng.Uint64(), i)
		u := rng.Float64()
		for s := range 2 {
			if (s == 0 && u >= 1-rightOnly) || (s == 1 && u < leftOnly) {
				continue
			}
			for range 1 + rng.IntN(most) {
				out = append(out, rec{side: record.Side(s), key: key, value: rng.IntN(300)})
			}
		}
	}
	rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// TestSample_estimates_within_their_stated_error checks the sample's
// estimates against exact counts, on runs of known distinct keys, overlap
// and records per key, generated from fixed seeds.
//
// The bounds: the distinct keys estimate has a relative standard error of
// σ = 1/sqrt(k-2), 3.1% for k = 1,024 keys, which is the proposal's "about
// ±3%". The root mean square error over the 20 runs must be within 1.25σ,
// 3.9%, which a correct estimator exceeds less than 5% of the time. Each
// figure of each run must be within 4 of its standard errors, which a
// correct estimator exceeds about once in 16,000 figures: each run's
// distinct keys within 4σ, 12.5%; a region with a share p of the keys, whose
// relative standard error is about 1/sqrt(kp), within 4 of those; and the
// mean records per key of each side within 4 standard errors of the mean of
// about kq keys, q the share of keys on that side. With a sample of 1,024,
// some run is 3 standard errors off in one of these 120 figures about one
// time in three, so a bound of 3 would fail on a correct estimator.
func TestSample_estimates_within_their_stated_error(t *testing.T) {
	const runs = 20
	sigma := 1 / math.Sqrt(SampleKeys-2)
	var sq float64
	for seed := range uint64(runs) {
		rng := rand.New(rand.NewPCG(seed, 16))
		keys := 20_000 + rng.IntN(80_000)
		leftOnly, rightOnly := 0.05+0.4*rng.Float64(), 0.05+0.4*rng.Float64()
		recs := generate(rng, keys, leftOnly, rightOnly, 1+rng.IntN(6))
		want := truthOf(recs)
		s := &NewKeys().Sample
		add(s, recs)
		got := s.Shape()

		est := [3]uint64{got.LeftOnly, got.RightOnly, got.Both}
		var total uint64
		for _, n := range est {
			total += n
		}
		rel := float64(total)/float64(keys) - 1
		sq += rel * rel
		if math.Abs(rel) > 4*sigma {
			t.Errorf("seed %d: %d distinct keys estimated, want %d within %.1f%%: off by %.1f%%", seed, total, keys, 400*sigma, 100*rel)
		}
		for i, name := range []string{"left only", "right only", "both"} {
			p := float64(want.regions[i]) / float64(keys)
			bound := 4 / math.Sqrt(SampleKeys*p)
			if rel := float64(est[i])/float64(want.regions[i]) - 1; math.Abs(rel) > bound {
				t.Errorf("seed %d: %d keys %s estimated, want %d within %.1f%%: off by %.1f%%", seed, est[i], name, want.regions[i], 100*bound, 100*rel)
			}
		}
		for side := range 2 {
			on := float64(want.regions[side] + want.regions[2])
			n := SampleKeys * on / float64(keys) // sampled keys on the side, about
			bound := 4 * want.sd[side] / math.Sqrt(n)
			if d := got.RecordsPerKeyMean[side] - want.mean[side]; math.Abs(d) > bound {
				t.Errorf("seed %d: side %d has %.3f records per key, want %.3f within %.3f", seed, side, got.RecordsPerKeyMean[side], want.mean[side], bound)
			}
		}
	}
	if rms := math.Sqrt(sq / runs); rms > 1.25*sigma {
		t.Errorf("root mean square error of the distinct keys over %d runs %.2f%%, want at most %.2f%%", runs, 100*rms, 125*sigma)
	} else {
		t.Logf("root mean square error of the distinct keys over %d runs: %.2f%%, σ %.2f%%", runs, 100*rms, 100*sigma)
	}
}

// TestSample_estimates_dont_depend_on_the_order_keys_arrive_in gives the
// same records shuffled and in the order of their hashes, in which the
// sample's first keys are its last, so that the cutoff leaves every later
// key out before Add: the sample, and so the estimates, are the same.
func TestSample_estimates_dont_depend_on_the_order_keys_arrive_in(t *testing.T) {
	recs := generate(rand.New(rand.NewPCG(5, 6)), 40_000, 0.3, 0.2, 4)
	shuffled := &NewKeys().Sample
	add(shuffled, recs)
	sorted := slices.Clone(recs)
	slices.SortStableFunc(sorted, func(a, b rec) int { return cmp.Compare(record.Hash(a.key), record.Hash(b.key)) })
	inOrder := &NewKeys().Sample
	add(inOrder, sorted)
	a, b := shuffled.Shape(), inOrder.Shape()
	if a.LeftOnly != b.LeftOnly || a.RightOnly != b.RightOnly || a.Both != b.Both || a.RecordsPerKeyMean != b.RecordsPerKeyMean {
		t.Errorf("in hash order: %d, %d, %d keys and %v records per key; shuffled: %d, %d, %d and %v", b.LeftOnly, b.RightOnly, b.Both, b.RecordsPerKeyMean, a.LeftOnly, a.RightOnly, a.Both, a.RecordsPerKeyMean)
	}
	if total := b.LeftOnly + b.RightOnly + b.Both; total <= SampleKeys {
		t.Errorf("%d distinct keys estimated from records in hash order, for 40,000", total)
	}
}

// bottomK returns the SampleKeys keys of want of the smallest hashes, two of
// a hash in byte order.
func bottomK(want truth) []*sampled {
	all := make([]*sampled, 0, len(want.keys))
	for _, k := range want.keys {
		all = append(all, k)
	}
	slices.SortFunc(all, func(a, b *sampled) int {
		return cmp.Or(cmp.Compare(a.hash, b.hash), strings.Compare(a.key, b.key))
	})
	return all[:min(len(all), SampleKeys)]
}

// held returns the sample's keys, by key.
func held(s *Sample) map[string]sampled {
	out := map[string]sampled{}
	for _, e := range s.keys[:s.n] {
		out[e.key] = e
	}
	return out
}

// TestSample_a_sampled_key_has_every_record_counted adds runs of keys that
// arrive in every order, from goroutines at once, and checks that the sample
// ends holding exactly the keys of the smallest hashes, each with every one
// of its records and value bytes counted, and the keys' copies' bytes.
func TestSample_a_sampled_key_has_every_record_counted(t *testing.T) {
	cases := []struct {
		name string
		recs func(rng *rand.Rand) []rec
	}{
		{"shuffled", func(rng *rand.Rand) []rec { return generate(rng, 30_000, 0.3, 0.2, 5) }},
		{"one key after another", func(rng *rand.Rand) []rec {
			recs := generate(rng, 30_000, 0.3, 0.2, 5)
			slices.SortStableFunc(recs, func(a, b rec) int { return strings.Compare(string(a.key), string(b.key)) })
			return recs
		}},
		{"smallest hashes first", func(rng *rand.Rand) []rec {
			// The first keys are the sample's: every later one is left out
			// by the cutoff, and never reaches Add.
			recs := generate(rng, 30_000, 0.3, 0.2, 5)
			slices.SortStableFunc(recs, func(a, b rec) int { return cmp.Compare(record.Hash(a.key), record.Hash(b.key)) })
			return recs
		}},
		{"largest hashes first", func(rng *rand.Rand) []rec {
			// Every key is admitted, and then evicted by a smaller one.
			recs := generate(rng, 30_000, 0.3, 0.2, 5)
			slices.SortStableFunc(recs, func(a, b rec) int { return cmp.Compare(record.Hash(b.key), record.Hash(a.key)) })
			return recs
		}},
		{"fewer keys than the sample", func(rng *rand.Rand) []rec { return generate(rng, 700, 0.3, 0.2, 40) }},
		{"empty keys", func(rng *rand.Rand) []rec {
			recs := generate(rng, 2000, 0.3, 0.2, 3)
			for i := range 500 {
				recs = append(recs, rec{side: record.Side(i % 2), value: i})
			}
			rng.Shuffle(len(recs), func(i, j int) { recs[i], recs[j] = recs[j], recs[i] })
			return recs
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			recs := c.recs(rand.New(rand.NewPCG(3, 4)))
			want := truthOf(recs)
			s := &NewKeys().Sample
			// Four streams at once, each a quarter of the records.
			var wg sync.WaitGroup
			var mu sync.Mutex
			var delta int64
			for g := range 4 {
				wg.Go(func() {
					var part []rec
					for i := g; i < len(recs); i += 4 {
						part = append(part, recs[i])
					}
					// add, but summing what Add returns.
					for _, r := range part {
						h := record.Hash(r.key)
						if len(r.key) == 0 {
							continue
						}
						if h > s.Cutoff() {
							s.Skipped()
							continue
						}
						d := s.Add(r.side, 1, func(int) (uint64, []byte, int) { return h, r.key, r.value })
						mu.Lock()
						delta += d
						mu.Unlock()
					}
				})
			}
			wg.Wait()

			got := held(s)
			wantKeys := bottomK(want)
			if len(got) != len(wantKeys) {
				t.Fatalf("the sample holds %d keys, want %d", len(got), len(wantKeys))
			}
			var bytes int64
			for _, w := range wantKeys {
				g, ok := got[w.key]
				if !ok {
					t.Fatalf("key %q, of one of the smallest hashes, isn't in the sample", w.key)
				}
				if g.records != w.records || g.values != w.values || g.fields != w.fields {
					t.Errorf("key %q: %d records and %d value bytes counted, want %d and %d", w.key, g.records, g.values, w.records, w.values)
				}
				bytes += int64(len(w.key))
			}
			if _, ok := got[""]; ok {
				t.Error("an empty key is in the sample")
			}
			if delta != bytes || s.held != bytes {
				t.Errorf("Add returned %d bytes of copies of keys in all, and holds %d; want the %d of the keys held", delta, s.held, bytes)
			}
			if dropped := len(want.keys) > SampleKeys; (s.dropped || s.skipped.Load()) != dropped {
				t.Errorf("dropped %v, skipped %v, with %d distinct keys", s.dropped, s.skipped.Load(), len(want.keys))
			}
			if len(want.keys) <= SampleKeys {
				shape := s.Shape()
				if r := want.regions; shape.LeftOnly != uint64(r[0]) || shape.RightOnly != uint64(r[1]) || shape.Both != uint64(r[2]) {
					t.Errorf("regions %d, %d, %d; want exactly %v", shape.LeftOnly, shape.RightOnly, shape.Both, r)
				}
			}
		})
	}
}

// TestSample_keys_of_one_hash_are_told_apart_by_their_bytes gives keys of
// the same hash, which the sample counts apart, and orders by their bytes
// when it must evict one.
func TestSample_keys_of_one_hash_are_told_apart_by_their_bytes(t *testing.T) {
	s := &NewKeys().Sample
	addAt := func(side record.Side, h uint64, key string, value int) {
		s.Add(side, 1, func(int) (uint64, []byte, int) { return h, []byte(key), value })
	}
	// Fill the sample with hashes 1 to SampleKeys-1, and two keys of hash
	// 1<<40, the largest.
	for i := 1; i < SampleKeys-1; i++ {
		addAt(record.Left, uint64(i), fmt.Sprint(i), 1)
	}
	addAt(record.Left, 1<<40, "b", 10)
	addAt(record.Right, 1<<40, "c", 20)
	addAt(record.Left, 1<<40, "b", 5)
	got := held(s)
	if b, c := got["b"], got["c"]; b.records != [2]uint64{2, 0} || b.values != [2]uint64{15, 0} || c.records != [2]uint64{0, 1} || c.values != [2]uint64{0, 20} {
		t.Fatalf("keys of one hash counted together: b %v %v, c %v %v", b.records, b.values, c.records, c.values)
	}
	if s.Cutoff() != 1<<40 {
		t.Fatalf("cutoff %d, want the largest hash", s.Cutoff())
	}
	// "a" sorts before both: it evicts "c", the largest by its bytes, and
	// the cutoff stays. "d" sorts after both, and isn't admitted.
	addAt(record.Left, 1<<40, "a", 1)
	addAt(record.Left, 1<<40, "d", 1)
	got = held(s)
	if _, ok := got["a"]; !ok {
		t.Error(`"a" wasn't admitted`)
	}
	if _, ok := got["c"]; ok {
		t.Error(`"c" wasn't evicted`)
	}
	if _, ok := got["d"]; ok {
		t.Error(`"d", after every key of the full sample, was admitted`)
	}
	// "c" can't come back: a record of it now is of a key the sample left
	// out.
	addAt(record.Right, 1<<40, "c", 1)
	if _, ok := held(s)["c"]; ok {
		t.Error(`"c" came back`)
	}
	if s.n != SampleKeys || s.Cutoff() != 1<<40 {
		t.Errorf("%d keys, cutoff %d", s.n, s.Cutoff())
	}
}

func TestSample_empty_keys_never_enter(t *testing.T) {
	s := &NewKeys().Sample
	if d := s.Add(record.Left, 3, func(int) (uint64, []byte, int) { return 0, nil, 5 }); d != 0 || s.n != 0 {
		t.Errorf("empty keys: %d keys held, %d bytes", s.n, d)
	}
	if shape := s.Shape(); shape.LeftOnly+shape.RightOnly+shape.Both != 0 || len(shape.Keys) != 0 {
		t.Errorf("shape of empty keys only: %+v", shape)
	}
}

// TestRanges_partition_sizes_match_a_direct_count adds random records'
// bytes to ranges, and checks every partition, at every power-of-two count,
// against the bytes of the records whose hash's top bits are its number.
func TestRanges_partition_sizes_match_a_direct_count(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var r Ranges
	type added struct{ hash, bytes uint64 }
	var recs []added
	for range 50_000 {
		key := fmt.Appendf(nil, "%d", rng.Uint64())
		if rng.IntN(20) == 0 {
			key = nil // hash 0
		}
		a := added{record.Hash(key), uint64(len(key) + rng.IntN(500))}
		recs = append(recs, a)
		r[HashRange(a.hash)] += a.bytes
	}
	for bits := 0; 1<<bits <= HashRanges; bits++ {
		p := 1 << bits
		direct := make([]uint64, p)
		var total uint64
		for _, a := range recs {
			i := 0
			if bits > 0 {
				i = int(a.hash >> (64 - bits))
			}
			direct[i] += a.bytes
			total += a.bytes
		}
		for i := range p {
			if got := r.Partition(p, i); got != direct[i] {
				t.Fatalf("partition %d of %d: %d bytes, want %d", i, p, got, direct[i])
			}
		}
		if want := float64(slices.Max(direct)) * float64(p) / float64(total); r.Skew(p) != want {
			t.Errorf("skew at %d partitions %v, want %v", p, r.Skew(p), want)
		}
	}
	var empty Ranges
	if s := empty.Skew(64); s != 0 {
		t.Errorf("skew of no bytes %v, want 0", s)
	}
}

// TestKeys_Free releases the sample and its keys' copies once.
func TestKeys_Free(t *testing.T) {
	k := NewKeys()
	k.Add(record.Left, 2, func(j int) (uint64, []byte, int) {
		key := []byte{"ab"[j], 'x'}
		return record.Hash(key), key, 0
	})
	if n := k.Free(); n != KeysBytes+4 {
		t.Errorf("Free returned %d, want KeysBytes and the 4 bytes of keys", n)
	}
	if n := k.Free(); n != 0 {
		t.Errorf("second Free returned %d", n)
	}
	if d := k.Add(record.Left, 1, func(int) (uint64, []byte, int) { return 1, []byte("z"), 0 }); d != 0 {
		t.Errorf("Add after Free returned %d", d)
	}
	if shape := k.Shape(); len(shape.Keys) != 0 || shape.LeftOnly+shape.RightOnly+shape.Both != 0 {
		t.Errorf("Shape after Free: %+v, want it empty", shape)
	}
	if KeysBytes > 90<<10 {
		t.Errorf("a run's key sample and hash ranges take %d bytes, want about 86 KiB", KeysBytes)
	}
}
