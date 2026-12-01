package sortmerge

import (
	"errors"
	"math"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/engine"
)

func TestResolve_fills_in_the_defaults(t *testing.T) {
	for name, settings := range map[string]*vennv1.JoinAlgorithm{
		"empty settings": {Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: &vennv1.SortMerge{}}},
		"unset settings": {Algorithm: &vennv1.JoinAlgorithm_SortMerge{}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := Algorithm{}.Resolve(settings)
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(got, Defaults()) || got.GetSortMerge() == nil {
				t.Errorf("Resolve(%v) = %v, want sort_merge with its defaults", settings, got)
			}
		})
	}
}

func TestResolve_keeps_max_join_files(t *testing.T) {
	for _, n := range []uint32{0, 1, 64, math.MaxUint32} {
		settings := &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: &vennv1.SortMerge{MaxJoinFiles: n}}}
		got, err := Algorithm{}.Resolve(settings)
		if err != nil {
			t.Fatalf("max_join_files %d: %v", n, err)
		}
		if got.GetSortMerge().GetMaxJoinFiles() != n || got.GetSortMerge() == nil {
			t.Errorf("Resolve with max_join_files %d = %v, want it resolved as %d", n, got, n)
		}
		if got == settings || got.GetSortMerge() == settings.GetSortMerge() {
			t.Errorf("Resolve with max_join_files %d returned the request's message, want a copy", n)
		}
	}
}

// settingsWith returns the bytes of a JoinAlgorithm whose sort_merge
// settings carry field num, a varint, which SortMerge doesn't have: as a
// newer client would send a setting this sidecar doesn't know.
func settingsWith(num protowire.Number) []byte {
	var sm []byte
	sm = protowire.AppendTag(sm, num, protowire.VarintType)
	sm = protowire.AppendVarint(sm, 3)
	var b []byte
	b = protowire.AppendTag(b, 1, protowire.BytesType)
	return protowire.AppendBytes(b, sm)
}

func TestResolve_rejects_a_setting_it_does_not_know(t *testing.T) {
	for _, c := range []struct {
		num  protowire.Number
		want string
	}{{2, "2"}, {7, "7"}, {1 << 20, "1048576"}} {
		var settings vennv1.JoinAlgorithm
		if err := proto.Unmarshal(settingsWith(c.num), &settings); err != nil {
			t.Fatal(err)
		}
		if settings.GetSortMerge() == nil {
			t.Fatalf("field %d: the settings don't name sort_merge", c.num)
		}
		got, err := Algorithm{}.Resolve(&settings)
		se, ok := errors.AsType[*engine.SettingError](err)
		if !ok || se.Algorithm != Name || se.Field != c.want || got != nil {
			t.Errorf("Resolve of settings with field %d = %v, %v; want a SettingError naming sort_merge's field %s", c.num, got, err, c.want)
		}
	}
}

// TestResolve_rejects_an_algorithm_it_does_not_have sends a JoinAlgorithm
// naming member 3 of the oneof, as a newer client naming an algorithm this
// sidecar doesn't have would: it arrives as an unknown field of
// JoinAlgorithm, with no member set, and is named by its number.
func TestResolve_rejects_an_algorithm_it_does_not_have(t *testing.T) {
	var b []byte
	b = protowire.AppendTag(b, 3, protowire.BytesType)
	b = protowire.AppendBytes(b, nil)
	var settings vennv1.JoinAlgorithm
	if err := proto.Unmarshal(b, &settings); err != nil {
		t.Fatal(err)
	}
	got, err := Algorithm{}.Resolve(&settings)
	se, ok := errors.AsType[*engine.SettingError](err)
	if !ok || se.Field != "3" || got != nil {
		t.Errorf("Resolve of an algorithm numbered 3 = %v, %v; want a SettingError naming field 3", got, err)
	}
}

func TestResolve_rejects_settings_naming_no_algorithm(t *testing.T) {
	if got, err := (Algorithm{}).Resolve(&vennv1.JoinAlgorithm{}); err == nil {
		t.Errorf("Resolve of settings naming no algorithm = %v, want an error", got)
	}
}
