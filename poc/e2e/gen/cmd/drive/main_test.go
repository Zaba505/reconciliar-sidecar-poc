package main

import (
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
)

func TestParseArms(t *testing.T) {
	arms, err := parseArms("sort_merge; hash:memory_percent=75 ;sort_merge:max_join_files=4")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`{"sortMerge":{}}`, `{"hash":{"memoryPercent":75}}`, `{"sortMerge":{"maxJoinFiles":4}}`}
	if len(arms) != len(want) {
		t.Fatalf("%d arms, want %d", len(arms), len(want))
	}
	for i, a := range arms {
		b, err := protojson.Marshal(a.algorithm)
		if err != nil {
			t.Fatal(err)
		}
		if got := compact(string(b)); got != want[i] {
			t.Errorf("arm %d (%s) = %s, want %s", i, a.name, got, want[i])
		}
	}
	for _, bad := range []string{"merge", "hash:memory_percent", "hash:max_join_files=4", "hash:memory_percent=x"} {
		if _, err := parseArms(bad); err == nil {
			t.Errorf("parseArms(%q): no error", bad)
		}
	}
}

func compact(s string) string {
	out := make([]rune, 0, len(s))
	for _, r := range s {
		if r != ' ' {
			out = append(out, r)
		}
	}
	return string(out)
}

func TestParseBytes(t *testing.T) {
	for in, want := range map[string]int64{"10": 10, "4KiB": 4 << 10, "64MiB": 64 << 20, "2GiB": 2 << 30} {
		if got, err := parseBytes(in); err != nil || got != want {
			t.Errorf("parseBytes(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	if _, err := parseBytes("1TB"); err == nil {
		t.Error("parseBytes(1TB): no error")
	}
}
