package measure

import (
	vennv1 "poc/gen/venn/v1"
	"poc/internal/metrics"
	"poc/internal/record"
)

// Results is the shared counter of a Classify's results
// (docs/proposal/v2/metrics.md, Results): every algorithm's emitter calls
// it for every result, before the request's region filter, so that its
// totals don't depend on the filter, and mean the same whatever the
// algorithm (engine rule 5). It is plain counters: each join worker keeps
// its own and merges them into the Classify's once per task.
type Results struct {
	// Distinct keys on both sides: the Matches.
	Matches uint64
	// The largest Match's encoded size, as HOT_KEY measures it.
	LargestMatch uint64
	LeftOnly     Totals
	RightOnly    Totals
	// The values of each side in Matches.
	BothLeft, BothRight Totals
}

// Totals is the records and value bytes of one region of one side.
type Totals struct {
	Records    uint64
	ValueBytes uint64
}

// Add adds o to t.
func (t *Totals) Add(o Totals) {
	t.Records += o.Records
	t.ValueBytes += o.ValueBytes
}

// Match counts one Match of left and right, whose encoding is size bytes.
func (r *Results) Match(left, right Totals, size uint64) {
	r.Matches++
	r.LargestMatch = max(r.LargestMatch, size)
	r.BothLeft.Add(left)
	r.BothRight.Add(right)
}

// OneSided counts one-sided results of side: records of valueBytes in all.
func (r *Results) OneSided(side record.Side, records, valueBytes uint64) {
	t := Totals{Records: records, ValueBytes: valueBytes}
	if side == record.Left {
		r.LeftOnly.Add(t)
	} else {
		r.RightOnly.Add(t)
	}
}

// Merge adds o's counts to r's.
func (r *Results) Merge(o *Results) {
	r.Matches += o.Matches
	r.LargestMatch = max(r.LargestMatch, o.LargestMatch)
	r.LeftOnly.Add(o.LeftOnly)
	r.RightOnly.Add(o.RightOnly)
	r.BothLeft.Add(o.BothLeft)
	r.BothRight.Add(o.BothRight)
}

// Proto returns r as a ClassifyReport's results.
func (r *Results) Proto() *vennv1.ResultTotals {
	region := func(t Totals) *vennv1.RegionTotals {
		return &vennv1.RegionTotals{Records: t.Records, ValueBytes: t.ValueBytes}
	}
	return &vennv1.ResultTotals{
		Matches:           r.Matches,
		LargestMatchBytes: r.LargestMatch,
		LeftOnly:          region(r.LeftOnly),
		RightOnly:         region(r.RightOnly),
		BothLeft:          region(r.BothLeft),
		BothRight:         region(r.BothRight),
	}
}

// metrics returns r as the metrics record it.
func (r *Results) metrics() metrics.Results {
	left, right := record.Left.String(), record.Right.String()
	region := func(side, region string, t Totals) metrics.RegionTotals {
		return metrics.RegionTotals{Side: side, Region: region, Records: t.Records, ValueBytes: t.ValueBytes}
	}
	return metrics.Results{
		Regions: [4]metrics.RegionTotals{
			region(left, metrics.RegionLeftOnly, r.LeftOnly),
			region(right, metrics.RegionRightOnly, r.RightOnly),
			region(left, metrics.RegionBoth, r.BothLeft),
			region(right, metrics.RegionBoth, r.BothRight),
		},
		Matches:      r.Matches,
		LargestMatch: r.LargestMatch,
	}
}
