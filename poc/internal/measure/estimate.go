package measure

import (
	"math"
	"strconv"

	"poc/internal/metrics"
	"poc/internal/record"
)

// What a hash table holds per key, record and held value
// (docs/proposal/v2/hash.md, The table), and the figures of the other
// estimates (docs/proposal/v2/metrics.md, Estimates).
const (
	// TableKeyBytes is the table's entry per distinct key of the build
	// side: about 40 bytes, at a load factor of 0.75.
	TableKeyBytes = 53
	// BuildLinkBytes is the build chain's link per record of the build
	// side.
	BuildLinkBytes = 4
	// HeldHeaderBytes is the header of each value held from the larger
	// side.
	HeldHeaderBytes = 24
	// EntryBytes is the entry Ingest writes for each record in a block,
	// beside its encoding (internal/buffer).
	EntryBytes = 16
	// HashReadBuffer is the read buffer each worker of a hash join streams
	// the larger side through: the largest sort_merge's join takes
	// (internal/join).
	HashReadBuffer = 256 << 10
	// sortMergeBytes is the 0.3 MiB per worker and byte of data whose
	// square root is the budget at which sort_merge's join runs at full
	// speed (v1 §8.4).
	sortMergeBytes = 0.3 * (1 << 20)
)

// The keys of SealReport.need_bytes, and the values of
// venn.estimate.algorithm. A grace key adds its partitions: grace_64.
const (
	NeedSortMerge = "sort_merge"
	NeedHash      = "hash"
	NeedGrace     = "grace"
)

// GraceKey returns the need_bytes key of grace at p partitions.
func GraceKey(p int) string { return NeedGrace + "_" + strconv.Itoa(p) }

// BlockBytes returns what s's records take in a run's blocks: each record's
// encoding (record.Len) and its entry. It is exact: the varints of a
// record's encoding depend on its key's and value's sizes only through
// their size classes.
func (s *Side) BlockBytes() uint64 {
	n := s.Records*(8+EntryBytes) + s.KeyBytes + s.ValueBytes
	for c := range SizeClasses {
		// A key's size is stored shifted left by one, so it takes a bit
		// more than its class; an empty value's size still takes a byte.
		n += s.KeySizes[c] * uint64((c+1+6)/7)
		n += s.ValueSizes[c] * uint64((max(c, 1)+6)/7)
	}
	return n
}

// Table is what a hash table of a run's keys holds, in the terms of
// docs/proposal/v2/hash.md, The table: of a whole run, or of one partition
// of it. The build side is the smaller.
type Table struct {
	BuildBlocks  float64 // the build side's records and entries, as its blocks hold them
	BuildRecords float64 // the build side's records of non-empty keys, which the build chain links
	BuildKeys    float64 // the build side's distinct non-empty keys
	HeldRecords  float64 // the larger side's records whose key is on both sides
	HeldBytes    float64 // their values' bytes
}

// Bytes returns what the table holds: the build side's blocks, a link per
// record of the build side in the table, an entry per distinct key of it, and a header
// and the value of each value held from the larger side.
func (t Table) Bytes() float64 {
	return t.BuildBlocks + BuildLinkBytes*t.BuildRecords + TableKeyBytes*t.BuildKeys + HeldHeaderBytes*t.HeldRecords + t.HeldBytes
}

// part returns t's share in a partition holding a share build of the build
// side's bytes and larger of the larger side's.
func (t Table) part(build, larger float64) Table {
	return Table{
		BuildBlocks:  t.BuildBlocks * build,
		BuildRecords: t.BuildRecords * build,
		BuildKeys:    t.BuildKeys * build,
		HeldRecords:  t.HeldRecords * larger,
		HeldBytes:    t.HeldBytes * larger,
	}
}

// Smaller returns the side with fewer key and value bytes, the left on a
// tie: a hash join's build side.
func Smaller(sides *[2]Side) record.Side {
	if sides[record.Right].Bytes() < sides[record.Left].Bytes() {
		return record.Right
	}
	return record.Left
}

// TableOf returns the table of a run with sides, whose key sample
// estimated keys. The build side's distinct keys and the larger side's held
// records and bytes are estimated from the sample; the rest is exact.
func TableOf(sides *[2]Side, keys *KeyShape) Table {
	build := Smaller(sides)
	larger := 1 - build
	t := Table{
		BuildBlocks: float64(sides[build].BlockBytes()),
		// Empty keys never go in the table: their records are in the
		// blocks, and in no chain. Size class 0 counts them.
		BuildRecords: float64(sides[build].Records - sides[build].KeySizes[0]),
		BuildKeys:    float64(keys.Both),
	}
	if build == record.Left {
		t.BuildKeys += float64(keys.LeftOnly)
	} else {
		t.BuildKeys += float64(keys.RightOnly)
	}
	var held, bytes uint64
	for _, k := range keys.Keys {
		if k.Records[record.Left] > 0 && k.Records[record.Right] > 0 {
			held += k.Records[larger]
			bytes += k.ValueBytes[larger]
		}
	}
	scale := keys.Scale
	if scale == 0 {
		scale = 1
	}
	t.HeldRecords = float64(held) * scale
	t.HeldBytes = float64(bytes) * scale
	return t
}

// Workers are the settings an estimate depends on besides the run.
type Workers struct {
	N          int   // join workers: VENN_JOIN_PARALLELISM, at least 1
	BatchBytes int64 // each one's batch: VENN_OUTPUT_BATCH_BYTES
}

// buffers returns what the workers of a hash join hold besides the table:
// each one's read buffer and batch.
func (w Workers) buffers() float64 {
	return float64(max(w.N, 1)) * float64(HashReadBuffer+max(w.BatchBytes, 0))
}

// Needs is the memory each algorithm would need for a run, in bytes.
type Needs struct {
	// SortMerge is the budget at which its join runs at full speed,
	// sqrt(0.3 MiB × workers × data).
	SortMerge uint64
	// Hash is what a hash Classify would hold: its table and its workers'
	// buffers.
	Hash uint64
	// Grace is the same for the largest partition, at each of Partitions.
	Grace [len(Partitions)]uint64
}

// Estimate returns the needs of a run with sides, whose key sample
// estimated keys, and whose hash ranges are ranges.
func Estimate(sides *[2]Side, keys *KeyShape, ranges *[2]Ranges, w Workers) Needs {
	return needsOf(sides, TableOf(sides, keys), ranges, w)
}

// needsOf returns the needs of a run with sides, whose table is t, and
// whose hash ranges are ranges.
func needsOf(sides *[2]Side, t Table, ranges *[2]Ranges, w Workers) Needs {
	data := float64(sides[record.Left].Bytes() + sides[record.Right].Bytes())
	buffers := w.buffers()
	n := Needs{
		SortMerge: ceil(math.Sqrt(sortMergeBytes * float64(max(w.N, 1)) * data)),
		Hash:      ceil(t.Bytes() + buffers),
	}
	build := Smaller(sides)
	for j, p := range Partitions {
		var most float64
		for i := range p {
			most = max(most, t.part(share(&ranges[build], p, i), share(&ranges[1-build], p, i)).Bytes())
		}
		n.Grace[j] = ceil(most + buffers)
	}
	return n
}

// share returns partition i of p's share of r's bytes. A side with no bytes
// has only records of an empty key and value, whose hash is 0: partition 0
// has all of it.
func share(r *Ranges, p, i int) float64 {
	var total uint64
	for _, b := range r {
		total += b
	}
	if total == 0 {
		if i == 0 {
			return 1
		}
		return 0
	}
	return float64(r.Partition(p, i)) / float64(total)
}

// ceil returns x rounded up, as a uint64.
func ceil(x float64) uint64 {
	if x >= math.MaxUint64 {
		return math.MaxUint64
	}
	return uint64(math.Ceil(x))
}

// Map returns n as SealReport.need_bytes holds it.
func (n Needs) Map() map[string]uint64 {
	m := map[string]uint64{NeedSortMerge: n.SortMerge, NeedHash: n.Hash}
	for j, p := range Partitions {
		m[GraceKey(p)] = n.Grace[j]
	}
	return m
}

// Fits returns each need over what its algorithm gets with its default
// settings from a memory budget of budget bytes: the whole budget for
// sort_merge, and half of it for hash and grace. Below 1, it fits.
func (n Needs) Fits(budget uint64) []metrics.EstimateFit {
	whole := float64(max(budget, 1))
	half := whole / 2
	fits := []metrics.EstimateFit{
		{Algorithm: NeedSortMerge, Fit: float64(n.SortMerge) / whole},
		{Algorithm: NeedHash, Fit: float64(n.Hash) / half},
	}
	for j, p := range Partitions {
		fits = append(fits, metrics.EstimateFit{Algorithm: NeedGrace, Partitions: p, Fit: float64(n.Grace[j]) / half})
	}
	return fits
}
