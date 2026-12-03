package petri

import (
	"os"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

// root is the repository's root, from this package's directory.
const root = "../../.."

func page(t *testing.T) *Spec {
	t.Helper()
	b, err := os.ReadFile(root + "/docs/petri-net.html")
	if err != nil {
		t.Fatal(err)
	}
	s, err := Extract(b)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The net of docs/petri-net.html keeps its invariants in every marking it
// can reach, reservations that fail never leave a request stuck, and
// reservations that wait do. Each variant explores in under a second, and
// counts what the page says the Go check counts.
func TestPage_explores_every_reachable_marking(t *testing.T) {
	s := page(t)
	for _, v := range s.Variants {
		t.Run(v.ID, func(t *testing.T) {
			n, err := s.Net(v.ID)
			if err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			res, err := n.Explore(1 << 20)
			took := time.Since(start)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%d places, %d transitions: %d markings, %d stuck, in %v", len(n.Places), len(n.Transitions), res.Markings, res.Stuck, took)
			if res.Broken != nil {
				t.Fatalf("after %s: %s", strings.Join(res.BrokenPath, " "), strings.Join(res.Invariants, "; "))
			}
			if took > time.Second {
				t.Errorf("exploring took %v, want under a second", took)
			}
			want, ok := s.Expect[v.ID]
			if !ok {
				t.Fatalf("the page expects nothing of variant %s", v.ID)
			}
			got := Explore{Markings: res.Markings, Stuck: res.Stuck, Shortest: len(res.Path)}
			if got != want {
				t.Errorf("explored %+v, the page's expect says %+v: update it, and check the page counts the same", got, want)
			}
			switch v.ID {
			case "fail":
				if res.Stuck > 0 {
					t.Errorf("stuck after %s", strings.Join(res.Path, " "))
				}
			case "wait":
				if res.Stuck == 0 {
					t.Error("no stuck marking: reservations that wait should be able to deadlock")
				}
				t.Logf("stuck after %s", strings.Join(res.Path, " "))
			}
		})
	}
}

// Every transition of the page can fire in a reachable marking of a
// variant it belongs to: one that can't is a dead transition, which the
// page would draw with nothing it could ever show.
func TestPage_has_no_dead_transitions(t *testing.T) {
	dead, err := page(t).Dead(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(dead) > 0 {
		t.Errorf("these transitions can't fire in any variant they belong to: %s", strings.Join(dead, ", "))
	}
}

func TestDead_finds_a_transition_that_cant_fire(t *testing.T) {
	s := tiny()
	// stuck needs two tokens on busy, which never holds more than one.
	s.Transitions = append(s.Transitions, Transition{ID: "stuck", In: map[string]int{"busy": 2}, Out: map[string]int{"busy": 2}})
	// fail fires only in the fail variant, which is the only one it
	// belongs to, so it isn't dead.
	dead, err := s.Dead(100)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(dead, []string{"stuck"}) {
		t.Errorf("dead %q, want [stuck]", dead)
	}
	// A transition that needs the pool's token and a request at once, of
	// a variant or not, is dead: a request holds the pool's token.
	s = tiny()
	s.Transitions[2].Variant = "wait"
	s.Transitions[2].In = map[string]int{"busy": 1, "pool": 1}
	s.Transitions[2].Inhibit = nil
	if dead, err := s.Dead(100); err != nil || !slices.Equal(dead, []string{"fail"}) {
		t.Errorf("dead %q, %v; want [fail]", dead, err)
	}
}

// Every transition of the page names a package that exists under poc/, or
// a section of docs/design.md that does.
func TestPage_names_what_exists(t *testing.T) {
	for _, err := range page(t).Check(os.DirFS(root)) {
		t.Error(err)
	}
}

func TestCheck_reports_a_missing_package_or_section(t *testing.T) {
	fsys := fstest.MapFS{
		"poc/internal/mem/pool.go":     {Data: []byte("package mem\n")},
		"poc/internal/empty/README.md": {Data: []byte("not Go\n")},
		"docs/design.md":               {Data: []byte("# Design\n\n## Run states\n\n```\n## Not a heading\n```\n")},
	}
	s := &Spec{Transitions: []Transition{
		{ID: "ok", Package: "internal/mem", Doc: "run-states"},
		{ID: "gone", Package: "internal/gone"},
		{ID: "empty", Package: "internal/empty"},
		{ID: "fenced", Doc: "not-a-heading"},
		{ID: "neither"},
		{ID: "outside", Package: "../poc/internal/mem"},
		{ID: "absolute", Package: "/poc/internal/mem"},
	}}
	errs := s.Check(fsys)
	var got []string
	for _, err := range errs {
		got = append(got, err.Error())
	}
	for _, want := range []string{"transition gone: no package poc/internal/gone", "transition empty: no package poc/internal/empty", "transition fenced: docs/design.md has no section #not-a-heading", "transition neither names neither", `transition outside: package "../poc/internal/mem" is not a path under poc/`, `transition absolute: package "/poc/internal/mem" is not a path under poc/`} {
		if !slices.ContainsFunc(got, func(s string) bool { return strings.HasPrefix(s, want) }) {
			t.Errorf("no error %q in %q", want, got)
		}
	}
	if len(errs) != 6 {
		t.Errorf("%d errors, want 6: %q", len(errs), got)
	}
}

// A net that breaks an invariant fails the check: here, the page's own
// net with a Classify's release that forgets to give its token back to
// the pool.
func TestExplore_finds_a_broken_invariant(t *testing.T) {
	s := page(t)
	i := slices.IndexFunc(s.Transitions, func(t Transition) bool { return t.ID == "release" })
	if i < 0 {
		t.Fatal("the page has no release transition")
	}
	s.Transitions[i].Out = map[string]int{"cl_end": 1}
	n, err := s.Net("fail")
	if err != nil {
		t.Fatal(err)
	}
	res, err := n.Explore(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if res.Broken == nil || !slices.ContainsFunc(res.Invariants, func(s string) bool { return strings.HasPrefix(s, "budget:") }) {
		t.Fatalf("explored %d markings and found no broken budget: %q", res.Markings, res.Invariants)
	}
	if last := res.BrokenPath[len(res.BrokenPath)-1]; last != "release" {
		t.Errorf("the path to the broken marking ends with %s, want a release", last)
	}
}

// tiny is a net of a pool and a request that holds its one token, for the
// rules of firing.
func tiny() *Spec {
	return &Spec{
		Variants: []Variant{{ID: "fail"}, {ID: "wait"}},
		Places:   []Place{{ID: "pool", Tokens: 1}, {ID: "idle", Tokens: 1}, {ID: "busy"}, {ID: "held"}},
		Transitions: []Transition{
			{ID: "take", In: map[string]int{"idle": 1, "pool": 1}, Out: map[string]int{"busy": 1, "held": 1}},
			{ID: "give", In: map[string]int{"busy": 1, "held": 1}, Out: map[string]int{"idle": 1, "pool": 1}},
			// Fail a request while the pool is empty.
			{ID: "fail", Variant: "fail", In: map[string]int{"busy": 1}, Out: map[string]int{"busy": 1}, Inhibit: map[string]int{"pool": 1}},
		},
		Invariants: []Invariant{{Name: "pool", Sum: map[string]int{"pool": 1, "held": 1}, Equals: 1}},
		Stuck:      StuckSpec{Requests: []string{"busy"}},
	}
}

func TestNet_reads_the_variant(t *testing.T) {
	n, err := tiny().Net("wait")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"pool", "idle", "busy", "held"}; !slices.Equal(n.Places, want) {
		t.Errorf("places %q, want %q", n.Places, want)
	}
	var ids []string
	for _, a := range n.Transitions {
		ids = append(ids, a.ID)
	}
	if want := []string{"take", "give"}; !slices.Equal(ids, want) {
		t.Errorf("transitions of wait %q, want %q: fail belongs to the other variant", ids, want)
	}
	f, err := tiny().Net("fail")
	if err != nil {
		t.Fatal(err)
	}
	last := f.Transitions[len(f.Transitions)-1]
	if last.ID != "fail" || !slices.Equal(last.Inhibit, []Arc{{Place: 0, Weight: 1}}) {
		t.Errorf("%s inhibited by %v, want the pool", last.ID, last.Inhibit)
	}
}

func TestNet_fires_by_its_arcs(t *testing.T) {
	n, err := tiny().Net("fail")
	if err != nil {
		t.Fatal(err)
	}
	m := n.Initial
	take := slices.IndexFunc(n.Transitions, func(a Arcs) bool { return a.ID == "take" })
	fail := slices.IndexFunc(n.Transitions, func(a Arcs) bool { return a.ID == "fail" })
	if n.Enabled(m, fail) {
		t.Error("fail enabled with busy empty")
	}
	m, err = n.Fire(m, take)
	if err != nil {
		t.Fatal(err)
	}
	if want := (Marking{0, 0, 1, 1}); !slices.Equal(m, want) {
		t.Errorf("after take: %v, want %v", m, want)
	}
	if n.Enabled(m, take) {
		t.Error("take enabled with idle empty")
	}
	if !n.Enabled(m, fail) {
		t.Error("fail not enabled with busy holding a token and the pool empty")
	}
	m[0] = 1
	if n.Enabled(m, fail) {
		t.Error("fail enabled while the pool holds a token: its inhibitor should stop it")
	}
}

func TestExplore_finds_the_shortest_path_to_a_stuck_marking(t *testing.T) {
	s := tiny()
	// give needs a second token on held, which nothing provides: whoever
	// takes the pool's token is stuck.
	s.Transitions[1].In = map[string]int{"busy": 1, "held": 2}
	n, err := s.Net("wait")
	if err != nil {
		t.Fatal(err)
	}
	res, err := n.Explore(100)
	if err != nil {
		t.Fatal(err)
	}
	if res.Markings != 2 || res.Stuck != 1 || !slices.Equal(res.Path, []string{"take"}) {
		t.Errorf("got %d markings, %d stuck, path %q; want 2, 1 and [take]", res.Markings, res.Stuck, res.Path)
	}
	if !slices.Equal(res.Fired, []bool{true, false}) {
		t.Errorf("fired %v, want take only", res.Fired)
	}
	if _, err := n.Explore(1); err == nil {
		t.Error("Explore past its limit didn't fail")
	}
}

func TestSpec_rejects_what_it_cant_expand(t *testing.T) {
	for name, edit := range map[string]func(*Spec){
		"unknown place":     func(s *Spec) { s.Transitions[0].In = map[string]int{"nowhere": 1} },
		"unknown variant":   func(s *Spec) { s.Transitions[2].Variant = "maybe" },
		"zero weight":       func(s *Spec) { s.Transitions[0].Out = map[string]int{"busy": 0} },
		"place twice":       func(s *Spec) { s.Places[1].ID = "pool" },
		"transition twice":  func(s *Spec) { s.Transitions[1].ID = "take" },
		"unknown except":    func(s *Spec) { s.Stuck.Except = []string{"nothing"} },
		"unknown request":   func(s *Spec) { s.Stuck.Requests = []string{"nowhere"} },
		"unknown invariant": func(s *Spec) { s.Invariants[0].Sum = map[string]int{"nowhere": 1} },
	} {
		s := tiny()
		edit(s)
		if _, err := s.Net("fail"); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if _, err := tiny().Net("sometimes"); err == nil {
		t.Error("an unknown variant: no error")
	}
}

func TestExtract(t *testing.T) {
	if _, err := Extract([]byte("<html></html>")); err == nil {
		t.Error("a page without the net: no error")
	}
	if _, err := Extract([]byte(`<script type="application/json" id="net">{"title": "x"`)); err == nil {
		t.Error("an unclosed script: no error")
	}
	if _, err := Extract([]byte(`<script type="application/json" id="net">{"colour": "x"}</script>`)); err == nil {
		t.Error("an unknown field: no error")
	}
	if _, err := Extract([]byte(`<script type="application/json" id="net">{"title": "x"} {"title": "y"}</script>`)); err == nil {
		t.Error("trailing content after the net: no error")
	}
	s, err := Extract([]byte(`<p></p><script type="application/json" id="net">{"title": "x"}</script>`))
	if err != nil || s.Title != "x" {
		t.Errorf("got %+v, %v", s, err)
	}
}
