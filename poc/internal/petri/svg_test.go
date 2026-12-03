package petri

import (
	"bytes"
	"encoding/xml"
	"errors"
	"flag"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "rewrite docs/petri-net.svg from the page's net and the story")

const svgPath = root + "/docs/petri-net.svg"

// Every step of the story fires a transition the net enables at that
// point.
func TestStory_fires_only_enabled_transitions(t *testing.T) {
	n, err := page(t).Net(Story.Variant)
	if err != nil {
		t.Fatal(err)
	}
	marks, fired, err := n.Play(Story.Steps)
	if err != nil {
		t.Fatal(err)
	}
	if len(fired) != len(Story.Steps) || len(marks) != len(Story.Steps)+1 {
		t.Fatalf("%d markings and %d firings for %d steps", len(marks), len(fired), len(Story.Steps))
	}
	if broken := n.Broken(marks[len(marks)-1]); broken != nil {
		t.Errorf("the story ends breaking %q", broken)
	}
}

func TestPlay_fails_at_a_step_that_cant_fire(t *testing.T) {
	n, err := tiny().Net("wait")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := n.Play([]Step{{ID: "take"}, {ID: "give"}, {ID: "take"}}); err != nil {
		t.Errorf("a story that can fire: %v", err)
	}
	_, _, err = n.Play([]Step{{ID: "take"}, {ID: "take"}})
	if err == nil || !strings.Contains(err.Error(), "step 2: take can't fire") {
		t.Errorf("take while a request holds the pool: got %v", err)
	}
	_, _, err = n.Play([]Step{{ID: "nothing"}})
	if err == nil || !strings.Contains(err.Error(), "step 1: no transition nothing") {
		t.Errorf("an unknown transition: got %v", err)
	}
	// The generator plays the story too, so it can't draw one that the
	// net can't fire.
	s := tiny()
	if _, err := s.SVG(Scenario{Variant: "wait", Steps: []Step{{ID: "give"}}}); err == nil {
		t.Error("SVG of a story that can't fire: no error")
	}
}

// docs/petri-net.svg is what the generator writes. go test
// ./internal/petri -update rewrites it.
func TestSVG_is_up_to_date(t *testing.T) {
	got, err := page(t).SVG(Story)
	if err != nil {
		t.Fatal(err)
	}
	if *update {
		if err := os.WriteFile(svgPath, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(svgPath)
	if err != nil {
		t.Fatalf("%v: run go test ./internal/petri -update", err)
	}
	if !bytes.Equal(got, want) {
		t.Error("docs/petri-net.svg is stale: run go test ./internal/petri -update")
	}
}

// The SVG is well-formed XML, runs no script, which an image can't, and is
// small enough for a README.
func TestSVG_is_a_small_image_without_scripts(t *testing.T) {
	b, err := page(t).SVG(Story)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) >= 300<<10 {
		t.Errorf("%d bytes, want under 300 KB", len(b))
	}
	captions := 0
	dec := xml.NewDecoder(bytes.NewReader(b))
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		el, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch strings.ToLower(el.Name.Local) {
		case "script", "foreignobject", "iframe":
			t.Errorf("a <%s> element", el.Name.Local)
		}
		seen := map[string]bool{}
		for _, a := range el.Attr {
			// encoding/xml accepts an attribute given twice, which a
			// browser refuses to draw at all.
			if seen[a.Name.Local] {
				t.Errorf("<%s> has two %s attributes", el.Name.Local, a.Name.Local)
			}
			seen[a.Name.Local] = true
			name, val := strings.ToLower(a.Name.Local), strings.ToLower(a.Value)
			if strings.HasPrefix(name, "on") {
				t.Errorf("an event handler, %s, on <%s>", a.Name.Local, el.Name.Local)
			}
			if name == "href" || strings.Contains(val, "javascript:") {
				t.Errorf("a link or script URL, %s=%q, on <%s>", a.Name.Local, a.Value, el.Name.Local)
			}
			if name == "class" && a.Value == "cap" {
				captions++
			}
		}
	}
	// One caption for the start, then one naming each step.
	if want := len(Story.Steps) + 1; captions != want {
		t.Errorf("%d captions, want %d", captions, want)
	}
	if strings.Contains(string(b), "<script") {
		t.Error("the SVG holds <script")
	}
	t.Logf("%d bytes", len(b))
}

// A step's caption names its transition, and is shown only while it fires.
func TestSVG_names_each_step(t *testing.T) {
	b, err := page(t).SVG(Story)
	if err != nil {
		t.Fatal(err)
	}
	for i, st := range Story.Steps {
		if !bytes.Contains(b, []byte(" "+st.ID+": ")) {
			t.Errorf("step %d: no caption names %s", i+1, st.ID)
		}
	}
}

func TestWrap(t *testing.T) {
	for _, c := range []struct {
		s    string
		n    int
		want []string
	}{
		{"", 10, []string{""}},
		{"one two three", 20, []string{"one two three"}},
		{"one two three", 7, []string{"one two", "three"}},
		{"one  two\tthree", 3, []string{"one", "two", "three"}},
		{"a longword b", 4, []string{"a", "longword", "b"}},
	} {
		if got := wrap(c.s, c.n); !slices.Equal(got, c.want) {
			t.Errorf("wrap(%q, %d) = %q, want %q", c.s, c.n, got, c.want)
		}
	}
}

func TestDrawing_shows_an_element_only_in_its_intervals(t *testing.T) {
	d := &drawing{total: 10, frames: map[string]string{}}
	attrs := d.show([][2]float64{{0, 2}, {5, 10}})
	if !strings.Contains(attrs, `opacity="1"`) || strings.Contains(attrs, "class=") {
		t.Errorf("visible at the start, but %s", attrs)
	}
	if got, want := d.frames["k0"], "0%{opacity:1}20%{opacity:0}50%{opacity:1}"; got != want {
		t.Errorf("keyframes %q, want %q", got, want)
	}
	d.show([][2]float64{{1, 3}})
	if got, want := d.frames["k1"], "0%{opacity:0}10%{opacity:1}30%{opacity:0}"; got != want {
		t.Errorf("keyframes %q, want %q", got, want)
	}
	if again := d.show([][2]float64{{1, 3}}); !strings.Contains(again, "animation-name:k1") || len(d.frames) != 2 {
		t.Errorf("the same intervals again: %s, and %d keyframes, want k1 reused", again, len(d.frames))
	}
}
