package petri

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
)

// The animation's timing, in seconds: the initial marking holds for
// holdSec, each step takes stepSec, and the last marking holds for endSec
// before the animation starts again. In each step, the tokens a transition
// takes travel to it for travel of the step, then the tokens it puts
// travel to their places for as long again.
const (
	holdSec = 3.0
	stepSec = 2.0
	endSec  = 4.0
	travel  = 0.3
)

// The page's sizes: a place's radius, and a transition's width and height.
// Then the caption's: the height above its note, a line of the note, and
// the width a character of it takes, wide enough for any.
const (
	placeR   = 15.0
	transW   = 8.0
	transH   = 26.0
	captionH = 130.0
	noteLine = 32.0
	noteChar = 13.0
)

// SVG draws the net of sc's variant as docs/petri-net.html draws it, and
// animates sc's steps on it, looping: for each step, its tokens move along
// its arcs, the transition is highlighted, and a caption names it. The
// animation is CSS alone, so it plays where an SVG is shown as an image,
// which runs no script. The SVG paints its own background, in the page's
// light colours or, if the viewer prefers, its dark ones. It fails if a
// step can't fire.
func (s *Spec) SVG(sc Scenario) ([]byte, error) {
	n, err := s.Net(sc.Variant)
	if err != nil {
		return nil, err
	}
	marks, fired, err := n.Play(sc.Steps)
	if err != nil {
		return nil, err
	}
	steps := len(sc.Steps)
	total := holdSec + float64(steps)*stepSec + endSec
	start := func(i int) float64 { return holdSec + float64(i)*stepSec }

	// The timeline, as spans each showing one marking's tokens and the
	// transitions another enables: while a step's tokens travel, its
	// places show the tokens it took gone, and the transitions enabled
	// before it; then the marking after it.
	var spans []span
	spans = append(spans, span{0, holdSec, marks[0], marks[0]})
	for i, t := range fired {
		mid := taken(n, marks[i], t)
		arrive := start(i) + 2*travel*stepSec
		end := start(i + 1)
		if i == steps-1 {
			end = total
		}
		spans = append(spans, span{start(i), arrive, mid, marks[i]}, span{arrive, end, marks[i+1], marks[i+1]})
	}

	d := &drawing{total: total, frames: map[string]string{}}
	b := &d.body

	// The bounds, as the page computes them, with room above for the
	// caption.
	minX, maxX, minY, maxY := math.Inf(1), math.Inf(-1), math.Inf(1), math.Inf(-1)
	bound := func(v View) {
		minX, maxX = min(minX, v.X), max(maxX, v.X)
		minY, maxY = min(minY, v.Y), max(maxY, v.Y)
	}
	for _, v := range n.Views {
		bound(v)
	}
	for _, a := range n.Transitions {
		bound(a.View)
	}
	minX, maxX, minY, maxY = minX-60, maxX+60, minY-60, maxY+50

	// The caption: what the net is, then a line per step, its note
	// wrapped to the net's width.
	intro := fmt.Sprintf("%d steps: one run, from CreateRun to DeleteRun.", steps)
	if p := slices.Index(n.Places, "pool"); p >= 0 {
		intro = fmt.Sprintf("%d steps: one run, from CreateRun to DeleteRun, in a pool of %d blocks of memory.", steps, n.Initial[p])
	}
	perLine := int((maxX - minX - 60) / noteChar)
	notes := [][]string{wrap(intro, perLine)}
	for _, st := range sc.Steps {
		notes = append(notes, wrap(st.Note, perLine))
	}
	lines := 1
	for _, l := range notes {
		lines = max(lines, len(l))
	}
	capH := captionH + noteLine*float64(lines-1)
	top := minY - capH
	width, height := maxX-minX, maxY-top

	fmt.Fprintf(b, `<rect class="bg" x="%s" y="%s" width="%s" height="%s" rx="12"/>`+"\n", num(minX), num(top), num(width), num(height))

	captionY := top + 50
	caption := func(iv [][2]float64, head string, note []string) {
		fmt.Fprintf(b, `<g class="a" %s><text class="cap" x="%s" y="%s">%s</text>`, d.show(iv), num(minX+30), num(captionY), esc(head))
		for k, line := range note {
			fmt.Fprintf(b, `<text class="note2" x="%s" y="%s">%s</text>`, num(minX+30), num(captionY+40+noteLine*float64(k)), esc(line))
		}
		b.WriteString("</g>\n")
	}
	caption([][2]float64{{0, holdSec}}, s.Title, notes[0])
	for i := range sc.Steps {
		end := start(i + 1)
		if i == steps-1 {
			end = total
		}
		a := n.Transitions[fired[i]]
		caption([][2]float64{{start(i), end}}, fmt.Sprintf("%d/%d  %s: %s", i+1, steps, a.ID, a.View.Label), notes[i+1])
	}
	// A bar under the caption, filling as the animation goes.
	fmt.Fprintf(b, `<rect class="bar" x="%s" y="%s" width="%s" height="4" style="animation-name:bar"/>`+"\n", num(minX+30), num(top+capH-14), num(width-60))

	for _, l := range s.Labels {
		fmt.Fprintf(b, `<text class="note" x="%s" y="%s">%s</text>`+"\n", num(l.X), num(l.Y), esc(l.Text))
	}

	// When each transition fires, and when it is enabled.
	hot := make([][][2]float64, len(n.Transitions))
	for i, t := range fired {
		end := start(i + 1)
		if i == steps-1 {
			end = total
		}
		hot[t] = merge(append(hot[t], [2]float64{start(i), end}))
	}

	// The arcs, as the page draws them.
	b.WriteString("<g>\n")
	for t := range n.Transitions {
		arcs(b, n, t, false)
	}
	b.WriteString("</g>\n")
	// The arcs of each transition that fires, highlighted while it does.
	for t := range n.Transitions {
		if hot[t] == nil {
			continue
		}
		fmt.Fprintf(b, "<g class=\"a\" %s>\n", d.show(hot[t]))
		arcs(b, n, t, true)
		b.WriteString("</g>\n")
	}

	// The tokens travelling: those a step takes, to its transition, then
	// those it puts, to their places.
	for i, t := range fired {
		a := &n.Transitions[t]
		s := start(i)
		for _, in := range a.In {
			if weight(a.Out, in.Place) != in.Weight {
				d.mover(n.Views[in.Place], a.View, s, s+travel*stepSec)
			}
		}
		for _, out := range a.Out {
			if weight(a.In, out.Place) != out.Weight {
				d.mover(a.View, n.Views[out.Place], s+travel*stepSec, s+2*travel*stepSec)
			}
		}
	}

	// The places and their tokens.
	requests := map[int]bool{}
	for _, p := range n.requests {
		requests[p] = true
	}
	for p, v := range n.Views {
		class := "pl"
		if requests[p] {
			class += " rq"
		}
		fmt.Fprintf(b, `<g class="%s" transform="translate(%s,%s)"><circle class="b" r="%s"/>`, class, num(v.X), num(v.Y), num(placeR))
		counts := map[uint8][][2]float64{}
		for _, sp := range spans {
			c := sp.tokens[p]
			counts[c] = merge(append(counts[c], [2]float64{sp.from, sp.to}))
		}
		for _, c := range slices.Sorted(maps.Keys(counts)) {
			if c == 0 {
				continue
			}
			if len(counts) == 1 {
				b.WriteString("<g>")
			} else {
				fmt.Fprintf(b, "<g class=\"a\" %s>", d.show(counts[c]))
			}
			tokens(b, int(c))
			b.WriteString("</g>")
		}
		fmt.Fprintf(b, `<text class="lb" y="%s">%s</text></g>`+"\n", num(placeR+11), esc(v.Label))
	}

	// The transitions: grey, green while enabled, blue while firing.
	for t, a := range n.Transitions {
		class := "tr"
		if a.Variant != "" {
			class += " v"
		}
		var on [][2]float64
		for _, sp := range spans {
			if n.Enabled(sp.enabled, t) {
				on = merge(append(on, [2]float64{sp.from, sp.to}))
			}
		}
		rect := fmt.Sprintf(`x="%s" y="%s" width="%s" height="%s" rx="1"`, num(-transW/2), num(-transH/2), num(transW), num(transH))
		fmt.Fprintf(b, `<g transform="translate(%s,%s)"><rect class="%s" %s/>`, num(a.View.X), num(a.View.Y), class, rect)
		if on != nil {
			fmt.Fprintf(b, `<rect class="%s en a" %s %s/>`, class, rect, d.show(on))
		}
		if hot[t] != nil {
			fmt.Fprintf(b, `<rect class="%s hot a" %s %s/>`, class, rect, d.show(hot[t]))
		}
		fmt.Fprintf(b, `<text class="lb" y="%s">%s</text></g>`+"\n", num(-transH/2-3), esc(a.View.Label))
	}

	var out bytes.Buffer
	fmt.Fprintf(&out, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="%s %s %s %s" width="%s" height="%s" role="img" aria-label="%s">`+"\n",
		num(minX), num(top), num(width), num(height), num(width), num(height), esc(s.Title+", playing a scenario"))
	fmt.Fprintf(&out, "<title>%s</title>\n", esc(s.Title))
	out.WriteString("<!-- Generated by poc/internal/petri from docs/petri-net.html. Do not edit: run go test ./internal/petri -update in poc/. -->\n")
	out.WriteString("<defs>\n")
	out.WriteString(`<marker id="head" viewBox="0 0 10 10" refX="10" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" class="head"/></marker>` + "\n")
	out.WriteString(`<marker id="head-hot" viewBox="0 0 10 10" refX="10" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" class="head-hot"/></marker>` + "\n")
	out.WriteString("<style>\n")
	out.WriteString(style)
	fmt.Fprintf(&out, ".a{animation-duration:%ss;animation-timing-function:step-end;animation-iteration-count:infinite}\n", num(total))
	fmt.Fprintf(&out, ".bar{transform-box:fill-box;transform-origin:0 0;animation:bar %ss linear infinite}\n", num(total))
	out.WriteString("@keyframes bar{from{transform:scaleX(0)}to{transform:scaleX(1)}}\n")
	for _, name := range sortedFrames(d.frames) {
		fmt.Fprintf(&out, "@keyframes %s{%s}\n", name, d.frames[name])
	}
	out.WriteString("</style>\n</defs>\n")
	out.Write(d.body.Bytes())
	out.WriteString("</svg>\n")
	return out.Bytes(), nil
}

// style is the page's look, in its light colours and its dark ones.
const style = `svg{--bg:#ffffff;--fg:#1f2328;--muted:#656d76;--line:#d0d7de;--arc:#8c959f;--place:#ffffff;--token:#1f2328;--on:#1a7f37;--on-fill:#2da44e;--off:#d0d7de;--hot:#0969da}
@media (prefers-color-scheme:dark){svg{--bg:#0d1117;--fg:#e6edf3;--muted:#8d96a0;--line:#30363d;--arc:#6e7681;--place:#0d1117;--token:#e6edf3;--on:#3fb950;--on-fill:#2ea043;--off:#30363d;--hot:#4493f8}}
text{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Helvetica,Arial,sans-serif;fill:var(--fg)}
.bg{fill:var(--bg);stroke:var(--line)}
.cap{font-size:36px;font-weight:600}
.note2{font-size:26px;fill:var(--muted)}
.bar{fill:var(--hot)}
.note{fill:var(--muted);font-size:12px;font-weight:600}
.pl .b{fill:var(--place);stroke:var(--fg);stroke-width:1.5}
.pl.rq .b{stroke-dasharray:3 2}
.lb{font-size:9px;text-anchor:middle}
.tk{fill:var(--token)}
.cnt{font-size:12px;font-weight:600;text-anchor:middle}
.tr{fill:var(--off);stroke:var(--muted);stroke-width:1}
.tr.v{stroke-dasharray:2 2;stroke-width:1.5}
.tr.en{fill:var(--on-fill);stroke:var(--on)}
.tr.hot{fill:var(--hot);stroke:var(--hot)}
.arc{stroke:var(--arc);stroke-width:1;fill:none;opacity:.35}
.arc.ih{stroke-dasharray:4 2}
.arc.hot{stroke:var(--hot);opacity:1;stroke-width:2}
.wt{fill:var(--muted);font-size:9px}
.wt.hot{fill:var(--hot);font-weight:700}
.mv{fill:var(--hot)}
.head{fill:var(--arc)}
.head-hot{fill:var(--hot)}
`

// span is a stretch of the animation, from and to in seconds, showing the
// tokens of one marking and the transitions another enables.
type span struct {
	from, to float64
	tokens   Marking
	enabled  Marking
}

// taken is m less the tokens t takes and doesn't put back, as the page
// shows it while they travel.
func taken(n *Net, m Marking, t int) Marking {
	a := &n.Transitions[t]
	mid := append(Marking(nil), m...)
	for _, in := range a.In {
		if weight(a.Out, in.Place) != in.Weight {
			mid[in.Place] -= uint8(in.Weight)
		}
	}
	return mid
}

// wrap breaks s into lines of at most n characters, at spaces. A word
// longer than n has a line of its own.
func wrap(s string, n int) []string {
	var lines []string
	line := ""
	for _, w := range strings.Fields(s) {
		switch {
		case line == "":
			line = w
		case len(line)+1+len(w) <= n:
			line += " " + w
		default:
			lines = append(lines, line)
			line = w
		}
	}
	if line != "" || lines == nil {
		lines = append(lines, line)
	}
	return lines
}

// weight is the weight of the arc to place p, 0 if there is none.
func weight(arcs []Arc, p int) int {
	for _, a := range arcs {
		if a.Place == p {
			return a.Weight
		}
	}
	return 0
}

// merge joins the last interval of iv, just appended, to the one before it
// if they touch.
func merge(iv [][2]float64) [][2]float64 {
	if k := len(iv); k >= 2 && iv[k-2][1] == iv[k-1][0] {
		iv[k-2][1] = iv[k-1][1]
		return iv[:k-1]
	}
	return iv
}

// drawing is an SVG being written, and the keyframes its elements use.
type drawing struct {
	body   bytes.Buffer
	total  float64
	frames map[string]string // by name
	names  map[string]string // by body
}

// show returns the attributes that make an element of class "a" visible
// during the intervals iv of the animation, and hidden otherwise.
func (d *drawing) show(iv [][2]float64) string {
	var f strings.Builder
	visible := len(iv) > 0 && iv[0][0] == 0
	fmt.Fprintf(&f, "0%%{opacity:%d}", b2i(visible))
	for _, v := range iv {
		if v[0] > 0 {
			fmt.Fprintf(&f, "%s{opacity:1}", d.pct(v[0]))
		}
		if v[1] < d.total {
			fmt.Fprintf(&f, "%s{opacity:0}", d.pct(v[1]))
		}
	}
	name := d.frame(f.String())
	return fmt.Sprintf(`style="animation-name:%s" opacity="%d"`, name, b2i(visible))
}

// mover adds a token travelling from one node to another between from and
// to seconds.
func (d *drawing) mover(a, b View, from, to float64) {
	at := func(v View) string { return fmt.Sprintf("transform:translate(%spx,%spx)", num(v.X), num(v.Y)) }
	gone := min(to+0.05, d.total)
	f := fmt.Sprintf("0%%{opacity:0;%s}%s{opacity:1;%s;animation-timing-function:linear}%s{opacity:1;%s}%s{opacity:0}",
		at(a), d.pct(from), at(a), d.pct(to), at(b), d.pct(gone))
	fmt.Fprintf(&d.body, `<circle class="mv a" r="4" style="animation-name:%s" opacity="0"/>`+"\n", d.frame(f))
}

// frame returns the name of the keyframes with body f, adding them if
// they are new.
func (d *drawing) frame(f string) string {
	if d.names == nil {
		d.names = map[string]string{}
	}
	if name, ok := d.names[f]; ok {
		return name
	}
	name := "k" + strconv.Itoa(len(d.names))
	d.names[f] = name
	d.frames[name] = f
	return name
}

// pct is t seconds as a keyframe selector.
func (d *drawing) pct(t float64) string {
	return strconv.FormatFloat(math.Round(t/d.total*100000)/1000, 'f', -1, 64) + "%"
}

// arcs writes transition t's arcs as the page draws them: an arc that takes
// tokens and puts as many back is a test arc, with a head at each end. hot
// draws them highlighted.
func arcs(b *bytes.Buffer, n *Net, t int, hot bool) {
	a := &n.Transitions[t]
	line := func(p int, kind string, w int) {
		pl := n.Views[p]
		toTrans := kind != "out"
		from, to := a.View, pl
		if toTrans {
			from, to = pl, a.View
		}
		x1, y1, x2, y2 := edge(from, to, toTrans)
		class, head := "arc", "head"
		if hot {
			class, head = "arc hot", "head-hot"
		}
		if kind == "inhibit" {
			l := math.Hypot(x2-x1, y2-y1)
			if l == 0 {
				l = 1
			}
			ux, uy := (x2-x1)/l, (y2-y1)/l
			fmt.Fprintf(b, `<line class="%s ih" x1="%s" y1="%s" x2="%s" y2="%s"/><circle class="%s ih" cx="%s" cy="%s" r="4"/>`,
				class, num(x1), num(y1), num(x2-ux*8), num(y2-uy*8), class, num(x2-ux*4), num(y2-uy*4))
		} else {
			markers := fmt.Sprintf(` marker-end="url(#%s)"`, head)
			if kind == "test" {
				markers += fmt.Sprintf(` marker-start="url(#%s)"`, head)
			}
			fmt.Fprintf(b, `<line class="%s" x1="%s" y1="%s" x2="%s" y2="%s"%s/>`, class, num(x1), num(y1), num(x2), num(y2), markers)
		}
		if w > 1 {
			wc := "wt"
			if hot {
				wc = "wt hot"
			}
			fmt.Fprintf(b, `<text class="%s" x="%s" y="%s">%d</text>`, wc, num((x1+x2)/2+4), num((y1+y2)/2-3), w)
		}
		b.WriteString("\n")
	}
	for _, in := range a.In {
		if weight(a.Out, in.Place) == in.Weight {
			line(in.Place, "test", in.Weight)
		} else {
			line(in.Place, "in", in.Weight)
		}
	}
	for _, out := range a.Out {
		if weight(a.In, out.Place) != out.Weight {
			line(out.Place, "out", out.Weight)
		}
	}
	for _, h := range a.Inhibit {
		line(h.Place, "inhibit", h.Weight)
	}
}

// edge is the arc from one node to another, cut at the edges of their
// shapes, as the page cuts it: fromPlace says which of them is the place.
func edge(from, to View, fromPlace bool) (x1, y1, x2, y2 float64) {
	dx, dy := to.X-from.X, to.Y-from.Y
	l := math.Hypot(dx, dy)
	if l == 0 {
		l = 1
	}
	nz := func(v float64) float64 {
		if v == 0 {
			return 1e-9
		}
		return v
	}
	cut := func(place bool) float64 {
		if place {
			return placeR
		}
		return min(math.Abs(transW/2/nz(dx/l)), math.Abs(transH/2/nz(dy/l)))
	}
	ca, cb := cut(fromPlace), cut(!fromPlace)
	return from.X + dx/l*ca, from.Y + dy/l*ca, to.X - dx/l*cb, to.Y - dy/l*cb
}

// tokens writes c tokens as the page does: up to five as dots, more as a
// number.
func tokens(b *bytes.Buffer, c int) {
	spots := [][][2]float64{
		{{0, 0}},
		{{-5, 0}, {5, 0}},
		{{-5, 4}, {5, 4}, {0, -5}},
		{{-5, -5}, {5, -5}, {-5, 5}, {5, 5}},
		{{-6, -6}, {6, -6}, {0, 0}, {-6, 6}, {6, 6}},
	}
	if c > len(spots) {
		fmt.Fprintf(b, `<text class="cnt" y="4">%d</text>`, c)
		return
	}
	for _, s := range spots[c-1] {
		fmt.Fprintf(b, `<circle class="tk" cx="%s" cy="%s" r="3.2"/>`, num(s[0]), num(s[1]))
	}
}

// num formats a coordinate to two decimals at most.
func num(v float64) string {
	v = math.Round(v*100) / 100
	if v == 0 {
		v = 0 // turns -0 into 0
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// esc escapes text for XML.
func esc(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func b2i(v bool) int {
	if v {
		return 1
	}
	return 0
}

// sortedFrames orders keyframe names by number, k0 first.
func sortedFrames(m map[string]string) []string {
	names := make([]string, len(m))
	for name := range m {
		i, _ := strconv.Atoi(name[1:])
		names[i] = name
	}
	return names
}
