package measure

import (
	"math"
	"math/rand/v2"
	"testing"

	"poc/internal/record"
)

// sidesOf counts recs's sides as the run manager does, and their hash
// ranges, and returns their key sample's shape.
func sidesOf(recs []rec) ([2]Side, [2]Ranges, KeyShape) {
	var sides [2]Side
	var ranges [2]Ranges
	for _, r := range recs {
		sides[r.side].Add(r.key, make([]byte, r.value))
		ranges[r.side][HashRange(record.Hash(r.key))] += uint64(len(r.key) + r.value)
	}
	s := &NewKeys().Sample
	add(s, recs)
	return sides, ranges, s.Shape()
}

// workers are the settings of the tests' estimates.
var workers = Workers{N: 2, BatchBytes: 1000}

// buffers is what workers' buffers take: a read buffer and a batch each.
const buffers = 2 * (256<<10 + 1000)

func TestSide_BlockBytes_is_each_records_encoding_and_entry(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var s Side
	var want uint64
	add := func(kl, vl int) {
		s.Add(make([]byte, kl), make([]byte, vl))
		want += uint64(record.Len(kl, vl) + 16)
	}
	// Every size up to two varint bytes and past, and every class's ends.
	for n := range 300 {
		add(n, 0)
		add(0, n)
	}
	for c := 1; c < 22; c++ {
		add(1<<(c-1), 1<<c-1)
		add(1<<c-1, 1<<(c-1))
	}
	for range 1000 {
		add(rng.IntN(1<<rng.IntN(16)), rng.IntN(1<<rng.IntN(22)))
	}
	if got := s.BlockBytes(); got != want {
		t.Errorf("BlockBytes() = %d, want %d", got, want)
	}
}

// keyed returns n records of side of key, each with a value of size bytes.
func keyed(side record.Side, key string, size ...int) []rec {
	var out []rec
	for _, n := range size {
		out = append(out, rec{side: side, key: []byte(key), value: n})
	}
	return out
}

// TestTableOf_known_answers works each table out by hand. Each record's
// blocks take 8 bytes of hash, a byte for each of its key's and value's
// sizes at these sizes, its bytes, and a 16-byte entry.
func TestTableOf_known_answers(t *testing.T) {
	cat := func(parts ...[]rec) []rec {
		var out []rec
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}
	mirror := func(recs []rec) []rec {
		out := make([]rec, len(recs))
		for i, r := range recs {
			r.side = 1 - r.side
			out[i] = r
		}
		return out
	}
	// The left is smaller, 12 bytes to 353: a of 10 bytes and b of none.
	// Blocks of 37 and 27 bytes; 2 records; a and b, 2 keys; and a's 2
	// records on the right, of 150 bytes.
	leftSmaller := cat(keyed(record.Left, "a", 10), keyed(record.Left, "b", 0),
		keyed(record.Right, "a", 100, 50), keyed(record.Right, "c", 200))
	leftSmallerWant := Table{BuildBlocks: 64, BuildRecords: 2, BuildKeys: 2, HeldRecords: 2, HeldBytes: 150}
	cases := []struct {
		name  string
		recs  []rec
		want  Table
		bytes float64
	}{
		{"the left is smaller", leftSmaller, leftSmallerWant, 64 + 4*2 + 53*2 + 24*2 + 150},
		{"the right is smaller", mirror(leftSmaller), leftSmallerWant, 64 + 4*2 + 53*2 + 24*2 + 150},
		// 5 bytes a side. The left builds: a of 3 bytes and b of none,
		// blocks of 30 and 27; a's 1 record on the right, of 4 bytes.
		// Built from the right, it would be 31 + 4 + 53 + 24 + 3.
		{"a tie builds the left",
			cat(keyed(record.Left, "a", 3), keyed(record.Left, "b", 0), keyed(record.Right, "a", 4)),
			Table{BuildBlocks: 57, BuildRecords: 2, BuildKeys: 2, HeldRecords: 1, HeldBytes: 4},
			57 + 4*2 + 53*2 + 24 + 4},
		// No key on both sides holds nothing of the larger side. The empty
		// key's record is in the blocks, 26 bytes, but not in the table, so
		// it has no link.
		{"no keys on both sides",
			cat(keyed(record.Left, "a", 1), keyed(record.Left, "", 0), keyed(record.Right, "b", 2), keyed(record.Right, "c", 0)),
			Table{BuildBlocks: 28 + 26, BuildRecords: 1, BuildKeys: 1},
			54 + 4 + 53},
		{"no records", nil, Table{}, 0},
	}
	for _, c := range cases {
		sides, _, shape := sidesOf(c.recs)
		got := TableOf(&sides, &shape)
		if got != c.want || got.Bytes() != c.bytes {
			t.Errorf("%s: TableOf = %+v of %v bytes, want %+v of %v", c.name, got, got.Bytes(), c.want, c.bytes)
		}
	}
}

// TestEstimate_known_answers checks each need: the table's, and the
// workers' buffers, which no partition shares.
func TestEstimate_known_answers(t *testing.T) {
	recs := append(append(keyed(record.Left, "a", 10), keyed(record.Left, "b", 0)...), keyed(record.Right, "a", 100, 50)...)
	recs = append(recs, keyed(record.Right, "c", 200)...)
	// The table: 178 bytes of the build side, and 198 held.
	const build, held = 64 + 4*2 + 53*2, 24*2 + 150
	data := float64(12 + 353)
	sortMerge := uint64(math.Ceil(math.Sqrt(0.3 * (1 << 20) * 2 * data)))

	// The build side's bytes all in the first range, so in the first
	// partition, and the larger side's spread evenly.
	var even [2]Ranges
	even[record.Left][0] = 12
	for i := range even[record.Right] {
		even[record.Right][i] = 1
	}
	// The build side's in the first range and the larger side's in the
	// last: the largest partition is the larger side's.
	var apart [2]Ranges
	apart[record.Left][0] = 12
	apart[record.Right][HashRanges-1] = 353
	// The same run with its sides swapped, the right the smaller: the same
	// needs, the build side's ranges being the right's.
	mirrored := make([]rec, len(recs))
	for i, r := range recs {
		r.side = 1 - r.side
		mirrored[i] = r
	}
	swap := func(r [2]Ranges) [2]Ranges { return [2]Ranges{r[1], r[0]} }
	cases := []struct {
		name   string
		recs   []rec
		ranges [2]Ranges
		grace  func(p int) float64
	}{
		{"the build side in one partition", recs, even, func(p int) float64 { return build + held/float64(p) }},
		{"the sides in different partitions", recs, apart, func(int) float64 { return held }},
		// No bytes: only empty keys and values, all in the first partition.
		{"no bytes", recs, [2]Ranges{}, func(int) float64 { return build + held }},
		{"the right smaller, in one partition", mirrored, swap(even), func(p int) float64 { return build + held/float64(p) }},
		{"the right smaller, the sides in different partitions", mirrored, swap(apart), func(int) float64 { return held }},
	}
	for _, c := range cases {
		sides, _, shape := sidesOf(c.recs)
		got := Estimate(&sides, &shape, &c.ranges, workers)
		want := Needs{SortMerge: sortMerge, Hash: build + held + buffers}
		for j, p := range Partitions {
			want.Grace[j] = uint64(math.Ceil(c.grace(p) + buffers))
		}
		if got != want {
			t.Errorf("%s: Estimate = %+v, want %+v", c.name, got, want)
		}
	}

	// A tie builds the left: a of 3 bytes and b of none, 57 bytes of blocks,
	// and a's 4-byte value on the right held; 5 bytes a side, the right's in
	// the last partition. And a run with no key on both sides holds nothing
	// of the larger side, which the largest partition is then empty of.
	tie := append(append(keyed(record.Left, "a", 3), keyed(record.Left, "b", 0)...), keyed(record.Right, "a", 4)...)
	oneSided := append(append(keyed(record.Left, "a", 1), keyed(record.Left, "", 0)...), keyed(record.Right, "b", 2)...)
	var tieRanges, oneRanges [2]Ranges
	tieRanges[record.Left][0], tieRanges[record.Right][HashRanges-1] = 5, 5
	oneRanges[record.Left][0], oneRanges[record.Right][HashRanges-1] = 2, 3
	for _, c := range []struct {
		name           string
		recs           []rec
		ranges         [2]Ranges
		data           float64
		build, held    float64
		graceAtLargest float64
	}{
		{"a tie", tie, tieRanges, 10, 57 + 4*2 + 53*2, 24 + 4, 57 + 4*2 + 53*2},
		{"no keys on both sides", oneSided, oneRanges, 5, 28 + 26 + 4 + 53, 0, 28 + 26 + 4 + 53},
	} {
		sides, _, shape := sidesOf(c.recs)
		got := Estimate(&sides, &shape, &c.ranges, workers)
		want := Needs{
			SortMerge: uint64(math.Ceil(math.Sqrt(0.3 * (1 << 20) * 2 * c.data))),
			Hash:      uint64(c.build + c.held + buffers),
		}
		for j := range Partitions {
			want.Grace[j] = uint64(max(c.graceAtLargest, c.held) + buffers)
		}
		if got != want {
			t.Errorf("%s: Estimate = %+v, want %+v", c.name, got, want)
		}
	}

	// v1 §8.4's example: about 110 MiB for 10 GiB with 4 workers.
	big := [2]Side{{KeyBytes: 5 << 30}, {ValueBytes: 5 << 30}}
	n := Estimate(&big, &KeyShape{}, &[2]Ranges{}, Workers{N: 4})
	if mib := float64(n.SortMerge) / (1 << 20); mib < 110 || mib > 111 {
		t.Errorf("sort_merge needs %.1f MiB for 10 GiB with 4 workers, want about 110", mib)
	}
}

func TestNeeds_Map_and_Fits(t *testing.T) {
	n := Needs{SortMerge: 100, Hash: 30, Grace: [3]uint64{40, 20, 10}}
	m := n.Map()
	want := map[string]uint64{"sort_merge": 100, "hash": 30, "grace_64": 40, "grace_256": 20, "grace_1024": 10}
	if len(m) != len(want) {
		t.Errorf("Map() = %v, want %v", m, want)
	}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("Map()[%q] = %d, want %d", k, m[k], v)
		}
	}
	// sort_merge against the whole budget, the others against half.
	fits := n.Fits(80)
	wantFits := []struct {
		alg   string
		parts int
		fit   float64
	}{{"sort_merge", 0, 1.25}, {"hash", 0, 0.75}, {"grace", 64, 1}, {"grace", 256, 0.5}, {"grace", 1024, 0.25}}
	if len(fits) != len(wantFits) {
		t.Fatalf("Fits(80) = %+v, want %+v", fits, wantFits)
	}
	for i, w := range wantFits {
		if f := fits[i]; f.Algorithm != w.alg || f.Partitions != w.parts || f.Fit != w.fit {
			t.Errorf("Fits(80)[%d] = %+v, want %+v", i, f, w)
		}
	}
}

// TestEstimate_within_the_samples_error compares the estimates with the
// same formulas applied to exact counts, on runs generated from fixed
// seeds, of many more keys than the sample holds.
//
// The bounds are 4 standard errors of each figure the sample estimates, as
// in TestSample_estimates_within_their_stated_error: the build side's
// distinct keys, of a share p of the run's keys, about 1/sqrt(kp); and the
// larger side's records and bytes in keys on both sides, sums over a share
// q of the keys, about sqrt((2 + cv²)/(kq)), cv the coefficient of
// variation of a key's figure, the 2 for the estimate of the distinct keys
// it is scaled by. The needs may differ by the sum of the three bounds,
// in bytes: every other figure is exact, and a partition's figures are
// shares of the run's, so the largest partition is no further off.
func TestEstimate_within_the_samples_error(t *testing.T) {
	var worst float64 // the largest error, in bounds
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, 17))
		keys := 20_000 + rng.IntN(80_000)
		recs := generate(rng, keys, 0.05+0.4*rng.Float64(), 0.05+0.4*rng.Float64(), 1+rng.IntN(6))
		sides, ranges, shape := sidesOf(recs)
		build := Smaller(&sides)
		larger := 1 - build

		truth := truthOf(recs)
		exact := TableOf(&sides, &KeyShape{})
		var heldRecs, heldBytes []float64
		for _, k := range truth.keys {
			on := k.records[build] > 0
			if on {
				exact.BuildKeys++
			}
			if on && k.records[larger] > 0 {
				heldRecs = append(heldRecs, float64(k.records[larger]))
				heldBytes = append(heldBytes, float64(k.values[larger]))
				exact.HeldRecords += float64(k.records[larger])
				exact.HeldBytes += float64(k.values[larger])
			}
		}
		if len(heldRecs) == 0 {
			t.Fatalf("seed %d: no keys on both sides, which leaves the held figures unchecked", seed)
		}
		est := TableOf(&sides, &shape)

		k := float64(SampleKeys)
		p := exact.BuildKeys / float64(keys)
		q := float64(len(heldRecs)) / float64(keys)
		bounds := Table{
			BuildKeys:   4 / math.Sqrt(k*p) * exact.BuildKeys,
			HeldRecords: 4 * math.Sqrt((2+cv2(heldRecs))/(k*q)) * exact.HeldRecords,
			HeldBytes:   4 * math.Sqrt((2+cv2(heldBytes))/(k*q)) * exact.HeldBytes,
		}
		for _, f := range []struct {
			name              string
			got, want, within float64
		}{
			{"the build side's keys", est.BuildKeys, exact.BuildKeys, bounds.BuildKeys},
			{"the held records", est.HeldRecords, exact.HeldRecords, bounds.HeldRecords},
			{"the held bytes", est.HeldBytes, exact.HeldBytes, bounds.HeldBytes},
		} {
			worst = max(worst, math.Abs(f.got-f.want)/f.within)
			if math.Abs(f.got-f.want) > f.within {
				t.Errorf("seed %d: %s %.0f, want %.0f within %.0f", seed, f.name, f.got, f.want, f.within)
			}
		}
		if est.BuildBlocks != exact.BuildBlocks || est.BuildRecords != exact.BuildRecords {
			t.Errorf("seed %d: the build side's blocks and records %v and %v, want the exact %v and %v", seed, est.BuildBlocks, est.BuildRecords, exact.BuildBlocks, exact.BuildRecords)
		}

		within := TableKeyBytes*bounds.BuildKeys + HeldHeaderBytes*bounds.HeldRecords + bounds.HeldBytes + 1
		got := Estimate(&sides, &shape, &ranges, workers)
		want := needsOf(&sides, exact, &ranges, workers)
		if got.SortMerge != want.SortMerge {
			t.Errorf("seed %d: sort_merge needs %d, want the exact %d", seed, got.SortMerge, want.SortMerge)
		}
		for _, c := range []struct {
			name      string
			got, want uint64
		}{
			{"hash", got.Hash, want.Hash},
			{GraceKey(64), got.Grace[0], want.Grace[0]},
			{GraceKey(256), got.Grace[1], want.Grace[1]},
			{GraceKey(1024), got.Grace[2], want.Grace[2]},
		} {
			d := math.Abs(float64(c.got) - float64(c.want))
			worst = max(worst, d/within)
			if d > within {
				t.Errorf("seed %d: %s needs %d, want %d within %.0f: off by %.0f", seed, c.name, c.got, c.want, within, d)
			}
		}
	}
	// A quarter of a bound is about a standard error.
	t.Logf("the largest error: %.2f of its bound", worst)
}

// cv2 returns the square of xs's coefficient of variation.
func cv2(xs []float64) float64 {
	var sum, sq float64
	for _, x := range xs {
		sum += x
		sq += x * x
	}
	n := float64(len(xs))
	mean := sum / n
	return (sq/n - mean*mean) / (mean * mean)
}
