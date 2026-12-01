// Package oracle is a naive full outer join that tests compare the engine
// against (§17). It holds everything in memory and shares no code with
// the engine.
package oracle

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
)

// Side is the side of a run a record belongs to.
type Side int

const (
	Left Side = iota
	Right
)

// Record is one ingested record.
type Record struct {
	Side       Side
	Key, Value []byte
}

// Classify returns what the Classify RPC must return for records, from
// their full outer join: a both Match per key with records on both sides,
// holding their values in input order, and a one-sided result for every
// other record, including every empty-key one.
func Classify(records []Record) []*vennv1.ClassifyResult {
	type group struct {
		key         []byte
		left, right [][]byte
	}
	groups := map[string]*group{}
	var order []string
	var out []*vennv1.ClassifyResult
	for _, r := range records {
		if len(r.Key) == 0 {
			out = append(out, oneSided(r.Side, r.Key, r.Value))
			continue
		}
		g, ok := groups[string(r.Key)]
		if !ok {
			g = &group{key: r.Key}
			groups[string(r.Key)] = g
			order = append(order, string(r.Key))
		}
		if r.Side == Left {
			g.left = append(g.left, r.Value)
		} else {
			g.right = append(g.right, r.Value)
		}
	}
	for _, k := range order {
		g := groups[k]
		switch {
		case len(g.left) > 0 && len(g.right) > 0:
			out = append(out, &vennv1.ClassifyResult{Result: &vennv1.ClassifyResult_Both{Both: &vennv1.Match{Key: g.key, Left: g.left, Right: g.right}}})
		default:
			for _, v := range g.left {
				out = append(out, oneSided(Left, g.key, v))
			}
			for _, v := range g.right {
				out = append(out, oneSided(Right, g.key, v))
			}
		}
	}
	return out
}

func oneSided(side Side, key, value []byte) *vennv1.ClassifyResult {
	rec := &vennv1.Record{Key: key, Value: value}
	if side == Left {
		return &vennv1.ClassifyResult{Result: &vennv1.ClassifyResult_LeftOnly{LeftOnly: rec}}
	}
	return &vennv1.ClassifyResult{Result: &vennv1.ClassifyResult_RightOnly{RightOnly: rec}}
}

// Region returns r's region.
func Region(r *vennv1.ClassifyResult) vennv1.Region {
	switch r.GetResult().(type) {
	case *vennv1.ClassifyResult_LeftOnly:
		return vennv1.Region_REGION_LEFT_ONLY
	case *vennv1.ClassifyResult_RightOnly:
		return vennv1.Region_REGION_RIGHT_ONLY
	case *vennv1.ClassifyResult_Both:
		return vennv1.Region_REGION_BOTH
	}
	return vennv1.Region_REGION_UNSPECIFIED
}

// Canonical encodes r so that two results are equal exactly when their
// encodings are: its region, key and values, with the values of a Match
// sorted, since their order follows ingest order (§8.3), which concurrent
// streams interleave.
func Canonical(r *vennv1.ClassifyResult) []byte { return canonical(r, true) }

// Ordered encodes r as Canonical does, but with the values of a Match in
// their order: for runs ingested on one stream, whose order is defined.
func Ordered(r *vennv1.ClassifyResult) []byte { return canonical(r, false) }

func canonical(r *vennv1.ClassifyResult, sorted bool) []byte {
	b := []byte{byte(Region(r))}
	field := func(v []byte) {
		b = binary.AppendUvarint(b, uint64(len(v)))
		b = append(b, v...)
	}
	values := func(vs [][]byte) {
		if sorted {
			vs = slices.Clone(vs)
			slices.SortFunc(vs, bytes.Compare)
		}
		b = binary.AppendUvarint(b, uint64(len(vs)))
		for _, v := range vs {
			field(v)
		}
	}
	switch res := r.GetResult().(type) {
	case *vennv1.ClassifyResult_LeftOnly:
		field(res.LeftOnly.GetKey())
		field(res.LeftOnly.GetValue())
	case *vennv1.ClassifyResult_RightOnly:
		field(res.RightOnly.GetKey())
		field(res.RightOnly.GetValue())
	case *vennv1.ClassifyResult_Both:
		field(res.Both.GetKey())
		values(res.Both.GetLeft())
		values(res.Both.GetRight())
	}
	return b
}

// Filter returns the results in regions, or all of them if regions is
// empty.
func Filter(results []*vennv1.ClassifyResult, regions ...vennv1.Region) []*vennv1.ClassifyResult {
	if len(regions) == 0 {
		return results
	}
	var out []*vennv1.ClassifyResult
	for _, r := range results {
		if slices.Contains(regions, Region(r)) {
			out = append(out, r)
		}
	}
	return out
}

// Totals returns the totals a ClassifyReport must carry for results, all
// of a run's, unfiltered: the records and value bytes of each region and
// side, the Matches, and the largest Match's encoded size.
func Totals(results []*vennv1.ClassifyResult) *vennv1.ResultTotals {
	t := &vennv1.ResultTotals{
		LeftOnly: &vennv1.RegionTotals{}, RightOnly: &vennv1.RegionTotals{},
		BothLeft: &vennv1.RegionTotals{}, BothRight: &vennv1.RegionTotals{},
	}
	add := func(r *vennv1.RegionTotals, values ...[]byte) {
		for _, v := range values {
			r.Records++
			r.ValueBytes += uint64(len(v))
		}
	}
	for _, r := range results {
		switch r := r.GetResult().(type) {
		case *vennv1.ClassifyResult_LeftOnly:
			add(t.LeftOnly, r.LeftOnly.GetValue())
		case *vennv1.ClassifyResult_RightOnly:
			add(t.RightOnly, r.RightOnly.GetValue())
		case *vennv1.ClassifyResult_Both:
			t.Matches++
			t.LargestMatchBytes = max(t.LargestMatchBytes, uint64(proto.Size(r.Both)))
			add(t.BothLeft, r.Both.GetLeft()...)
			add(t.BothRight, r.Both.GetRight()...)
		}
	}
	return t
}

// Diff compares want and got as multisets of canonical results, and
// describes how they differ, or returns "" if they are equal.
func Diff(want, got []*vennv1.ClassifyResult) string { return diff(want, got, Canonical) }

// DiffOrdered is Diff with the values of each Match in order, as Ordered
// encodes them.
func DiffOrdered(want, got []*vennv1.ClassifyResult) string { return diff(want, got, Ordered) }

func diff(want, got []*vennv1.ClassifyResult, enc func(*vennv1.ClassifyResult) []byte) string {
	counts := map[string]int{}
	for _, r := range want {
		counts[string(enc(r))]++
	}
	for _, r := range got {
		counts[string(enc(r))]--
	}
	var missing, extra int
	var examples []string
	for _, k := range slices.Sorted(maps.Keys(counts)) {
		n := counts[k]
		switch {
		case n > 0:
			missing += n
		case n < 0:
			extra -= n
		default:
			continue
		}
		if len(examples) < 5 {
			examples = append(examples, fmt.Sprintf("  %+d × %q", -n, k))
		}
	}
	if missing == 0 && extra == 0 {
		return ""
	}
	return fmt.Sprintf("%d of %d wanted results missing, %d of %d got results unwanted; for example (+ unwanted, - missing):\n%s",
		missing, len(want), extra, len(got), strings.Join(examples, "\n"))
}
