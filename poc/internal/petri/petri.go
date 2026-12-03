// Package petri checks the Petri net of docs/petri-net.html: the sidecar's
// runs, its memory pool and a Classify's workers, as places and
// transitions. The page draws the net and lets you fire it; this package
// reads the same net from the page, explores every marking it can reach,
// and checks that the invariants the design rests on hold in each.
//
// The net is one JSON block in the page, <script type="application/json"
// id="net">. Its runs are built from one template: a run's places and
// transitions are named by their template id, prefixed with the run's
// name, A.open say. In the template, an arc to a place of the net itself,
// the pool, names it as it is, and an arc to "*.mem" goes to the mem place
// of every run.
//
// An inhibitor arc of weight w lets its transition fire only while its
// place holds fewer than w tokens. A transition with a variant belongs to
// that variant of the net only.
package petri

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
	"unicode"
)

// Spec is the net as the page holds it.
type Spec struct {
	Title       string       `json:"title"`
	Variants    []Variant    `json:"variants"`
	Runs        []Run        `json:"runs"`
	Places      []Place      `json:"places"`
	Transitions []Transition `json:"transitions"`
	Template    struct {
		Labels      []Label      `json:"labels"`
		Places      []Place      `json:"places"`
		Transitions []Transition `json:"transitions"`
	} `json:"template"`
	Invariants []Invariant        `json:"invariants"`
	Stuck      StuckSpec          `json:"stuck"`
	Expect     map[string]Explore `json:"expect"`
}

// Variant is one variant of the net.
type Variant struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	About string `json:"about"`
}

// Run is one run built from the template, drawn at X, mirrored if Mirror.
type Run struct {
	Name   string  `json:"name"`
	X      float64 `json:"x"`
	Mirror bool    `json:"mirror"`
}

// Label is a heading the page draws on each run.
type Label struct {
	Text string  `json:"text"`
	X    float64 `json:"x"`
	Y    float64 `json:"y"`
}

// Place is a place and its initial tokens.
type Place struct {
	ID     string  `json:"id"`
	Label  string  `json:"label"`
	Tokens int     `json:"tokens"`
	X      float64 `json:"x"`
	Y      float64 `json:"y"`
	About  string  `json:"about"`
}

// Transition is a transition and its arcs, by place and weight. Package
// is the directory under poc/ of the code it stands for, Doc the section
// of docs/design.md.
type Transition struct {
	ID      string         `json:"id"`
	Label   string         `json:"label"`
	X       float64        `json:"x"`
	Y       float64        `json:"y"`
	Op      string         `json:"op"`
	In      map[string]int `json:"in"`
	Out     map[string]int `json:"out"`
	Inhibit map[string]int `json:"inhibit"`
	Package string         `json:"package"`
	Doc     string         `json:"doc"`
	About   string         `json:"about"`
	Variant string         `json:"variant"`
}

// Invariant is a weighted sum of places that every reachable marking must
// keep equal to Equals. With Each, it is a template invariant that holds
// for each run.
type Invariant struct {
	Name   string         `json:"name"`
	About  string         `json:"about"`
	Each   bool           `json:"each"`
	Sum    map[string]int `json:"sum"`
	Equals int            `json:"equals"`
}

// StuckSpec says what a stuck marking is: one where a request is under
// way, a token on one of Requests, and no transition can fire but those
// of Except. Both name template ids.
type StuckSpec struct {
	About    string   `json:"about"`
	Requests []string `json:"requests"`
	Except   []string `json:"except"`
}

// Explore is what an exploration of one variant found: the reachable
// markings, the stuck ones, and the length of the shortest path to one.
type Explore struct {
	Markings int `json:"markings"`
	Stuck    int `json:"stuck"`
	Shortest int `json:"shortest"`
}

// Extract reads the net from the page.
func Extract(page []byte) (*Spec, error) {
	const open = `<script type="application/json" id="net">`
	i := bytes.Index(page, []byte(open))
	if i < 0 {
		return nil, errors.New(`petri: the page has no <script type="application/json" id="net">`)
	}
	body := page[i+len(open):]
	j := bytes.Index(body, []byte("</script>"))
	if j < 0 {
		return nil, errors.New("petri: the net's <script> is not closed")
	}
	var s Spec
	dec := json.NewDecoder(bytes.NewReader(body[:j]))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("petri: the net: %w", err)
	}
	// The page's JSON.parse rejects anything after the object, so this
	// must too.
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("petri: the net's <script> holds more than one JSON object")
	}
	return &s, nil
}

// Net is a variant of the net, its runs expanded from the template.
type Net struct {
	Places []string
	// Views are where the page draws each place, in the order of Places.
	Views       []View
	Initial     Marking
	Transitions []Arcs
	Invariants  []Sum
	// requests are the places a request under way holds a token on.
	requests []int
	// except are the transitions a stuck marking may still fire.
	except []bool
}

// Arcs is a transition of a Net, its arcs by place index.
type Arcs struct {
	ID      string
	Op      string
	Package string
	Doc     string
	Variant string
	View    View
	In      []Arc
	Out     []Arc
	Inhibit []Arc
}

// View is where the page draws a place or a transition: its run, "" for a
// node of the net itself, its label, and its centre, mirrored for a
// mirrored run.
type View struct {
	Run   string
	Label string
	X, Y  float64
}

// Arc is an arc to a place of a Net.
type Arc struct {
	Place  int
	Weight int
}

// Sum is an invariant of a Net.
type Sum struct {
	Name   string
	Terms  []Arc
	Equals int
}

// Marking is the tokens on each place of a Net.
type Marking []uint8

// Net expands the variant of the spec.
func (s *Spec) Net(variant string) (*Net, error) {
	if !slices.ContainsFunc(s.Variants, func(v Variant) bool { return v.ID == variant }) {
		return nil, fmt.Errorf("petri: no variant %q", variant)
	}
	n := &Net{}
	index := map[string]int{}
	shared := map[string]bool{}
	addPlace := func(id string, tokens int, v View) error {
		if _, ok := index[id]; ok {
			return fmt.Errorf("petri: place %s defined twice", id)
		}
		if tokens < 0 || tokens > maxTokens {
			return fmt.Errorf("petri: place %s starts with %d tokens", id, tokens)
		}
		index[id] = len(n.Places)
		n.Places = append(n.Places, id)
		n.Views = append(n.Views, v)
		n.Initial = append(n.Initial, uint8(tokens))
		return nil
	}
	for _, p := range s.Places {
		shared[p.ID] = true
		if err := addPlace(p.ID, p.Tokens, View{Label: p.Label, X: p.X, Y: p.Y}); err != nil {
			return nil, err
		}
	}
	for _, r := range s.Runs {
		for _, p := range s.Template.Places {
			if shared[p.ID] {
				return nil, fmt.Errorf("petri: template place %s shadows a place of the net", p.ID)
			}
			if err := addPlace(r.Name+"."+p.ID, p.Tokens, View{Run: r.Name, Label: p.Label, X: r.at(p.X), Y: p.Y}); err != nil {
				return nil, err
			}
		}
	}
	// resolve names the places a reference in run's template stands for;
	// run is "" outside the template.
	resolve := func(run, ref string) ([]int, error) {
		var ids []string
		switch {
		case strings.HasPrefix(ref, "*."):
			for _, r := range s.Runs {
				ids = append(ids, r.Name+"."+ref[2:])
			}
		case shared[ref] || run == "":
			ids = []string{ref}
		default:
			ids = []string{run + "." + ref}
		}
		var out []int
		for _, id := range ids {
			i, ok := index[id]
			if !ok {
				return nil, fmt.Errorf("petri: no place %s", id)
			}
			out = append(out, i)
		}
		return out, nil
	}
	arcs := func(run string, m map[string]int) ([]Arc, error) {
		var out []Arc
		for _, ref := range slices.Sorted(maps.Keys(m)) {
			w := m[ref]
			if w < 1 || w > maxTokens {
				return nil, fmt.Errorf("petri: arc to %s has weight %d", ref, w)
			}
			ps, err := resolve(run, ref)
			if err != nil {
				return nil, err
			}
			for _, p := range ps {
				out = append(out, Arc{Place: p, Weight: w})
			}
		}
		return out, nil
	}
	ids := map[string]bool{}
	addTransition := func(run string, t Transition, x float64) error {
		if t.Variant != "" && !slices.ContainsFunc(s.Variants, func(v Variant) bool { return v.ID == t.Variant }) {
			return fmt.Errorf("petri: transition %s belongs to no variant %q", t.ID, t.Variant)
		}
		id := t.ID
		if run != "" {
			id = run + "." + t.ID
		}
		if ids[id] {
			return fmt.Errorf("petri: transition %s defined twice", id)
		}
		ids[id] = true
		if t.Variant != "" && t.Variant != variant {
			return nil
		}
		a := Arcs{ID: id, Op: t.Op, Package: t.Package, Doc: t.Doc, Variant: t.Variant, View: View{Run: run, Label: t.Label, X: x, Y: t.Y}}
		var err error
		if a.In, err = arcs(run, t.In); err != nil {
			return fmt.Errorf("%w, in %s", err, id)
		}
		if a.Out, err = arcs(run, t.Out); err != nil {
			return fmt.Errorf("%w, in %s", err, id)
		}
		if a.Inhibit, err = arcs(run, t.Inhibit); err != nil {
			return fmt.Errorf("%w, in %s", err, id)
		}
		n.Transitions = append(n.Transitions, a)
		return nil
	}
	for _, t := range s.Transitions {
		if err := addTransition("", t, t.X); err != nil {
			return nil, err
		}
	}
	for _, r := range s.Runs {
		for _, t := range s.Template.Transitions {
			if err := addTransition(r.Name, t, r.at(t.X)); err != nil {
				return nil, err
			}
		}
	}
	for _, inv := range s.Invariants {
		runs := []string{""}
		if inv.Each {
			runs = runs[:0]
			for _, r := range s.Runs {
				runs = append(runs, r.Name)
			}
		}
		for _, r := range runs {
			terms, err := arcs(r, inv.Sum)
			if err != nil {
				return nil, fmt.Errorf("%w, in invariant %s", err, inv.Name)
			}
			name := inv.Name
			if r != "" {
				name = r + ": " + name
			}
			n.Invariants = append(n.Invariants, Sum{Name: name, Terms: terms, Equals: inv.Equals})
		}
	}
	n.except = make([]bool, len(n.Transitions))
	for _, r := range s.Runs {
		for _, p := range s.Stuck.Requests {
			ps, err := resolve(r.Name, p)
			if err != nil {
				return nil, fmt.Errorf("%w, in stuck", err)
			}
			n.requests = append(n.requests, ps...)
		}
		for _, id := range s.Stuck.Except {
			i := slices.IndexFunc(n.Transitions, func(a Arcs) bool { return a.ID == r.Name+"."+id })
			if i < 0 {
				return nil, fmt.Errorf("petri: stuck names no transition %s.%s", r.Name, id)
			}
			n.except[i] = true
		}
	}
	return n, nil
}

// at is where the page draws x of the template in run r.
func (r Run) at(x float64) float64 {
	if r.Mirror {
		return r.X - x
	}
	return r.X + x
}

// maxTokens is the most tokens a place may hold: a Marking holds a byte
// per place.
const maxTokens = 255

// Enabled reports whether transition t can fire in m.
func (n *Net) Enabled(m Marking, t int) bool {
	a := &n.Transitions[t]
	for _, in := range a.In {
		if int(m[in.Place]) < in.Weight {
			return false
		}
	}
	for _, h := range a.Inhibit {
		if int(m[h.Place]) >= h.Weight {
			return false
		}
	}
	return true
}

// Fire returns the marking firing t in m leads to. t must be enabled.
func (n *Net) Fire(m Marking, t int) (Marking, error) {
	next := slices.Clone(m)
	a := &n.Transitions[t]
	for _, in := range a.In {
		next[in.Place] -= uint8(in.Weight)
	}
	for _, out := range a.Out {
		v := int(next[out.Place]) + out.Weight
		if v > maxTokens {
			return nil, fmt.Errorf("petri: firing %s puts %d tokens on %s: the net is unbounded", a.ID, v, n.Places[out.Place])
		}
		next[out.Place] = uint8(v)
	}
	return next, nil
}

// Broken returns the invariants m breaks.
func (n *Net) Broken(m Marking) []string {
	var out []string
	for _, inv := range n.Invariants {
		sum := 0
		for _, t := range inv.Terms {
			sum += t.Weight * int(m[t.Place])
		}
		if sum != inv.Equals {
			out = append(out, fmt.Sprintf("%s: %d, want %d", inv.Name, sum, inv.Equals))
		}
	}
	return out
}

// Stuck reports whether m is stuck: a request is under way and nothing but
// the transitions of the spec's Except can fire.
func (n *Net) Stuck(m Marking) bool {
	if !slices.ContainsFunc(n.requests, func(p int) bool { return m[p] > 0 }) {
		return false
	}
	for t := range n.Transitions {
		if !n.except[t] && n.Enabled(m, t) {
			return false
		}
	}
	return true
}

// Result is what Explore found.
type Result struct {
	// Markings is how many markings are reachable, the initial one
	// included.
	Markings int
	// Stuck is how many of them are stuck.
	Stuck int
	// Path is the shortest sequence of transitions from the initial
	// marking to a stuck one, empty if none is stuck. Of the shortest, it
	// is the first the search finds, trying transitions in the net's
	// order, as the page's search does.
	Path []string
	// Broken is the first marking found to break an invariant, the path to
	// it and the invariants it breaks.
	Broken     Marking
	BrokenPath []string
	Invariants []string
}

// Explore visits every marking reachable from the initial one, breadth
// first, and checks the invariants in each. It stops at the first marking
// that breaks one, and fails if more than limit markings are reachable.
func (n *Net) Explore(limit int) (Result, error) {
	type node struct {
		parent int32
		via    int32
	}
	seen := map[string]int32{string(n.Initial): 0}
	queue := []Marking{n.Initial}
	nodes := []node{{parent: -1, via: -1}}
	path := func(i int32) []string {
		var p []string
		for ; nodes[i].parent >= 0; i = nodes[i].parent {
			p = append(p, n.Transitions[nodes[i].via].ID)
		}
		slices.Reverse(p)
		return p
	}
	var res Result
	for i := 0; i < len(queue); i++ {
		m := queue[i]
		if broken := n.Broken(m); len(broken) > 0 {
			res.Markings = len(queue)
			res.Broken, res.BrokenPath, res.Invariants = m, path(int32(i)), broken
			return res, nil
		}
		if n.Stuck(m) {
			res.Stuck++
			if res.Stuck == 1 {
				res.Path = path(int32(i))
			}
		}
		for t := range n.Transitions {
			if !n.Enabled(m, t) {
				continue
			}
			next, err := n.Fire(m, t)
			if err != nil {
				return res, err
			}
			k := string(next)
			if _, ok := seen[k]; ok {
				continue
			}
			if len(queue) >= limit {
				return res, fmt.Errorf("petri: more than %d markings are reachable", limit)
			}
			seen[k] = int32(len(queue))
			queue = append(queue, next)
			nodes = append(nodes, node{parent: int32(i), via: int32(t)})
		}
	}
	res.Markings = len(queue)
	return res, nil
}

// Check returns what the spec names that the repository doesn't have.
// fsys is the repository's root: a transition's Package must be a
// directory of Go files under poc/, and its Doc a section of
// docs/design.md. Every transition must name one or the other.
func (s *Spec) Check(fsys fs.FS) []error {
	sections, err := anchors(fsys, "docs/design.md")
	if err != nil {
		return []error{err}
	}
	var errs []error
	ts := slices.Concat(s.Transitions, s.Template.Transitions)
	for _, t := range ts {
		if t.Package == "" && t.Doc == "" {
			errs = append(errs, fmt.Errorf("transition %s names neither a package nor a section of docs/design.md", t.ID))
		}
		if t.Package != "" {
			// A package is named from poc/: an absolute name, or one with
			// a ".." in it, could name a directory outside it.
			if !fs.ValidPath(t.Package) || t.Package == "." {
				errs = append(errs, fmt.Errorf("transition %s: package %q is not a path under poc/", t.ID, t.Package))
			} else if err := isPackage(fsys, path.Join("poc", t.Package)); err != nil {
				errs = append(errs, fmt.Errorf("transition %s: %w", t.ID, err))
			}
		}
		if t.Doc != "" && !sections[t.Doc] {
			errs = append(errs, fmt.Errorf("transition %s: docs/design.md has no section #%s", t.ID, t.Doc))
		}
	}
	return errs
}

// isPackage returns an error unless dir holds a Go file.
func isPackage(fsys fs.FS, dir string) error {
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return fmt.Errorf("no package %s: %w", dir, err)
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".go") {
			return nil
		}
	}
	return fmt.Errorf("no package %s: it holds no Go file", dir)
}

// anchors returns the anchors GitHub gives the headings of a Markdown file,
// outside fenced code.
func anchors(fsys fs.FS, name string) (map[string]bool, error) {
	f, err := fsys.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]bool{}
	fenced := false
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "```") {
			fenced = !fenced
			continue
		}
		if fenced || !strings.HasPrefix(line, "#") {
			continue
		}
		heading := strings.TrimSpace(strings.TrimLeft(line, "#"))
		out[slug(heading)] = true
	}
	return out, sc.Err()
}

// slug is GitHub's anchor for a heading: lower case, with spaces made
// hyphens and everything but letters, digits, hyphens and underscores
// dropped.
func slug(heading string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(heading) {
		switch {
		case r == ' ':
			b.WriteRune('-')
		case r == '-' || r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r):
			b.WriteRune(r)
		}
	}
	return b.String()
}
