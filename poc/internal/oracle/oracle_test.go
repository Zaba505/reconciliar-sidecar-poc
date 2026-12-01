package oracle

import (
	"testing"

	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
)

func r(side Side, key, value string) Record {
	return Record{Side: side, Key: []byte(key), Value: []byte(value)}
}

func left(key, value string) *vennv1.ClassifyResult {
	return &vennv1.ClassifyResult{Result: &vennv1.ClassifyResult_LeftOnly{LeftOnly: &vennv1.Record{Key: []byte(key), Value: []byte(value)}}}
}

func right(key, value string) *vennv1.ClassifyResult {
	return &vennv1.ClassifyResult{Result: &vennv1.ClassifyResult_RightOnly{RightOnly: &vennv1.Record{Key: []byte(key), Value: []byte(value)}}}
}

func both(key string, l, rt []string) *vennv1.ClassifyResult {
	m := &vennv1.Match{Key: []byte(key)}
	for _, v := range l {
		m.Left = append(m.Left, []byte(v))
	}
	for _, v := range rt {
		m.Right = append(m.Right, []byte(v))
	}
	return &vennv1.ClassifyResult{Result: &vennv1.ClassifyResult_Both{Both: m}}
}

func TestClassify(t *testing.T) {
	got := Classify([]Record{
		r(Left, "a", "1"), r(Right, "a", "2"), r(Left, "a", "3"),
		r(Left, "b", "4"), r(Left, "b", "4"),
		r(Right, "c", "5"),
		r(Left, "", "6"), r(Right, "", "7"),
	})
	want := []*vennv1.ClassifyResult{
		both("a", []string{"3", "1"}, []string{"2"}), // value order doesn't matter
		left("b", "4"), left("b", "4"),
		right("c", "5"),
		left("", "6"), right("", "7"),
	}
	if d := Diff(want, got); d != "" {
		t.Error(d)
	}
}

func TestDiff_counts_multiplicity(t *testing.T) {
	if Diff([]*vennv1.ClassifyResult{left("b", "4"), left("b", "4")}, []*vennv1.ClassifyResult{left("b", "4")}) == "" {
		t.Error("a missing duplicate went unnoticed")
	}
	if Diff([]*vennv1.ClassifyResult{left("k", "v")}, []*vennv1.ClassifyResult{right("k", "v")}) == "" {
		t.Error("a wrong region went unnoticed")
	}
	if Diff([]*vennv1.ClassifyResult{both("k", []string{"1"}, []string{"2"})}, []*vennv1.ClassifyResult{both("k", []string{"2"}, []string{"1"})}) == "" {
		t.Error("swapped sides went unnoticed")
	}
}

func TestFilter(t *testing.T) {
	all := []*vennv1.ClassifyResult{left("a", "1"), right("b", "2"), both("c", []string{"3"}, []string{"4"})}
	got := Filter(all, vennv1.Region_REGION_BOTH, vennv1.Region_REGION_RIGHT_ONLY)
	if d := Diff(all[1:], got); d != "" {
		t.Error(d)
	}
	if len(Filter(all)) != 3 {
		t.Error("an empty filter must keep every result")
	}
}

func TestDiffOrdered_sees_value_order(t *testing.T) {
	ab := []*vennv1.ClassifyResult{{Result: &vennv1.ClassifyResult_Both{Both: &vennv1.Match{Key: []byte("k"), Left: [][]byte{[]byte("a"), []byte("b")}, Right: [][]byte{nil}}}}}
	ba := []*vennv1.ClassifyResult{{Result: &vennv1.ClassifyResult_Both{Both: &vennv1.Match{Key: []byte("k"), Left: [][]byte{[]byte("b"), []byte("a")}, Right: [][]byte{nil}}}}}
	if d := Diff(ab, ba); d != "" {
		t.Errorf("Diff sees value order: %s", d)
	}
	if d := DiffOrdered(ab, ba); d == "" {
		t.Error("DiffOrdered doesn't see value order")
	}
}

func TestTotals(t *testing.T) {
	all := []*vennv1.ClassifyResult{
		left("a", "12"), left("", "3"), right("b", "456"),
		both("c", []string{"7", "89"}, []string{""}),
		both("dd", []string{"0"}, []string{"1"}),
	}
	want := &vennv1.ResultTotals{
		Matches: 2,
		// "c": the key's field, 3 bytes, two values', 3 and 4, and an empty
		// one's, 2.
		LargestMatchBytes: 12,
		LeftOnly:          &vennv1.RegionTotals{Records: 2, ValueBytes: 3},
		RightOnly:         &vennv1.RegionTotals{Records: 1, ValueBytes: 3},
		BothLeft:          &vennv1.RegionTotals{Records: 3, ValueBytes: 4},
		BothRight:         &vennv1.RegionTotals{Records: 2, ValueBytes: 1},
	}
	if got := Totals(all); !proto.Equal(got, want) {
		t.Errorf("Totals = %v, want %v", got, want)
	}
}
