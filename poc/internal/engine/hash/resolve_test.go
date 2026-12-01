package hash

import (
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/engine"
)

func TestResolve_memory_percent(t *testing.T) {
	for _, c := range []struct {
		set, want uint32
	}{
		{0, 50},
		{1, 1},
		{50, 50},
		{75, 75},
	} {
		got, err := Algorithm{}.Resolve(With(c.set))
		if err != nil {
			t.Errorf("Resolve of memory_percent %d: %v", c.set, err)
			continue
		}
		if !proto.Equal(got, With(c.want)) {
			t.Errorf("Resolve of memory_percent %d = %v, want %v", c.set, got, With(c.want))
		}
	}
	// Unset settings are the defaults.
	got, err := Algorithm{}.Resolve(&vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_Hash{}})
	if err != nil || !proto.Equal(got, With(50)) {
		t.Errorf("Resolve of hash without settings = %v, %v; want memory_percent 50", got, err)
	}
	for _, bad := range []uint32{76, 100, 1 << 31} {
		got, err := Algorithm{}.Resolve(With(bad))
		se, ok := errors.AsType[*engine.SettingError](err)
		if !ok || se.Algorithm != Name || se.Field != "memory_percent" || got != nil {
			t.Errorf("Resolve of memory_percent %d = %v, %v; want a SettingError naming hash's memory_percent", bad, got, err)
			continue
		}
		if msg := err.Error(); !strings.Contains(msg, "memory_percent") || !strings.Contains(msg, "75") {
			t.Errorf("Resolve of memory_percent %d: %q, want it to name the field and the most it may be", bad, msg)
		}
	}
}

func TestResolve_rejects_a_setting_it_does_not_know(t *testing.T) {
	var b []byte
	b = protowire.AppendTag(b, 7, protowire.VarintType)
	b = protowire.AppendVarint(b, 3)
	var h vennv1.Hash
	if err := proto.Unmarshal(b, &h); err != nil {
		t.Fatal(err)
	}
	got, err := Algorithm{}.Resolve(&vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_Hash{Hash: &h}})
	se, ok := errors.AsType[*engine.SettingError](err)
	if !ok || se.Algorithm != Name || se.Field != "7" || got != nil {
		t.Errorf("Resolve of hash settings with field 7 = %v, %v; want a SettingError naming field 7", got, err)
	}
}

func TestResolve_rejects_another_algorithm(t *testing.T) {
	sm := &vennv1.JoinAlgorithm{Algorithm: &vennv1.JoinAlgorithm_SortMerge{SortMerge: &vennv1.SortMerge{}}}
	for _, s := range []*vennv1.JoinAlgorithm{sm, {}} {
		if got, err := (Algorithm{}).Resolve(s); err == nil {
			t.Errorf("Resolve(%v) = %v, want an error", s, got)
		}
	}
}
