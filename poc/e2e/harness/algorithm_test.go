package harness

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
)

func TestParseAlgorithm(t *testing.T) {
	got, err := ParseAlgorithm("sort_merge")
	want := &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: &vennv1.SortMerge{}}}
	if err != nil || !proto.Equal(got, want) || got.GetSortMerge() == nil {
		t.Errorf("ParseAlgorithm(sort_merge) = %v, %v; want sort_merge with empty settings", got, err)
	}
	if name := AlgorithmOf(got); name != "sort_merge" {
		t.Errorf("AlgorithmOf(%v) = %q, want sort_merge", got, name)
	}
	if got, err := ParseAlgorithm("bogo_join"); err == nil || !strings.Contains(err.Error(), "sort_merge") {
		t.Errorf("ParseAlgorithm(bogo_join) = %v, %v; want an error listing sort_merge", got, err)
	}
	for _, ja := range []*vennv1.JoinAlgorithm{nil, {}} {
		if name := AlgorithmOf(ja); name != "" {
			t.Errorf("AlgorithmOf(%v) = %q, want none", ja, name)
		}
	}
}
