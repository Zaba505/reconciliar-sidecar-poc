package spill

import (
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/z5labs/humus"

	"poc/internal/record"
)

// sink keeps every IO it is handed, as a run's account would.
type sink struct {
	mu      sync.Mutex
	flushes int
	io      IO
}

func (s *sink) AddIO(c *IO) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushes++
	s.io.Merge(c)
}

func TestIOSize_classes(t *testing.T) {
	for _, c := range []struct{ n, class int }{
		{0, 0}, {1, 0}, {4095, 0}, {4096, 0}, {8191, 0},
		{8192, 1}, {16 << 10, 2}, {32 << 10, 3}, {64 << 10, 4}, {128 << 10, 5}, {256 << 10, 6},
		{512 << 10, 7}, {1<<20 - 1, 7}, {1 << 20, 8}, {64 << 20, 8},
	} {
		if got := IOSize(c.n); got != c.class {
			t.Errorf("IOSize(%d) = %d, want %d", c.n, got, c.class)
		}
	}
}

// TestWriter_counts_its_calls writes a file through a buffer of 4 pages
// and checks what the Writer hands its sink when the file is closed: one
// create, a write per buffer, all sequential, of the file's bytes, and a
// truncate if the last write was padded for direct I/O.
func TestWriter_counts_its_calls(t *testing.T) {
	fsys, dir := newHost(t)
	w, err := Create(fsys, filepath.Join(dir, "0.run"), AlignedBuffer(4*Align), nil)
	if err != nil {
		t.Fatal(err)
	}
	var s sink
	w.CountTo(&s)
	for i := range 300 {
		w.Add(uint64(i)<<40, record.Append(nil, uint64(i)<<40, record.Left, []byte("key"), make([]byte, 100)))
	}
	if s.flushes != 0 {
		t.Fatalf("%d flushes before the file was closed, want none", s.flushes)
	}
	f, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if s.flushes != 1 {
		t.Fatalf("%d flushes once the file was closed, want 1", s.flushes)
	}
	full := f.Bytes / (4 * Align)
	last := f.Bytes - full*4*Align
	written := f.Bytes
	padded := w.Direct() && last%Align != 0
	if padded {
		written = full*4*Align + (last+Align-1)&^(Align-1)
	}
	if s.io.Bytes[Write] != uint64(written) || s.io.Bytes[Read] != 0 {
		t.Errorf("wrote %d bytes and read %d, want the file's %d (direct %v) and none", s.io.Bytes[Write], s.io.Bytes[Read], written, w.Direct())
	}
	ops, seq, _ := s.io.Calls(Write)
	if ops != uint64(w.Writes()) || seq != ops {
		t.Errorf("%d writes, %d sequential; want the Writer's %d, all sequential", ops, seq, w.Writes())
	}
	if n := s.io.Ops[Write][IOSize(4*Align)][Sequential]; n != uint64(full) {
		t.Errorf("%d writes of a full buffer, in class %d, want %d", n, IOSize(4*Align), full)
	}
	var truncates uint64
	if padded {
		truncates = 1
	}
	if s.io.FS != [FSOps]uint64{FSCreate: 1, FSTruncate: truncates} {
		t.Errorf("file operations %v, want a create and %d truncates", s.io.FS, truncates)
	}

	// An aborted file counts its removal.
	w, err = Create(fsys, filepath.Join(dir, "1.run"), AlignedBuffer(Align), nil)
	if err != nil {
		t.Fatal(err)
	}
	var aborted sink
	w.CountTo(&aborted)
	w.Abort()
	if aborted.flushes != 1 || aborted.io.FS != [FSOps]uint64{FSCreate: 1, FSRemove: 1} {
		t.Errorf("an aborted file: %d flushes of %v, want one of a create and a remove", aborted.flushes, aborted.io.FS)
	}
}

// TestCursor_counts_sequential_and_random_reads reads a file from its
// start, which is sequential, and then a segment elsewhere, which is a
// seek: random.
func TestCursor_counts_sequential_and_random_reads(t *testing.T) {
	fsys, dir := newHost(t)
	var recs [][]byte
	// A third of the records in the first fence, a third in the middle one
	// and a third in the last, so that reading the last after the first
	// skips the middle.
	for i := range 3000 {
		h := uint64(i/1000) * (record.Fences - 1) / 2 << 56
		if i >= 2000 {
			h = (record.Fences - 1) << 56
		}
		h |= uint64(i)
		recs = append(recs, record.Append(nil, h, record.Left, []byte("key"), make([]byte, 100)))
	}
	f := write(t, fsys, filepath.Join(dir, "0.run"), Align, recs)
	var io IO
	r, err := Open(fsys, f, &io)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if io.FS != [FSOps]uint64{FSOpen: 1} {
		t.Errorf("file operations %v, want an open", io.FS)
	}
	c := NewCursor(r, 0, make([]byte, Align), nil)
	c.CountIn(&io)

	// The first fence's records, from the start of the file.
	off, end := f.Segment(0, 1)
	if off != 0 || end <= 2*Align {
		t.Fatalf("fence 0 is %d to %d, want several pages from the start", off, end)
	}
	if err := c.Reset(off, end); err != nil {
		t.Fatal(err)
	}
	for {
		if _, ok := c.Peek(); !ok {
			break
		}
		if err := c.Next(); err != nil {
			t.Fatal(err)
		}
	}
	ops, seq, _ := io.Calls(Read)
	if ops != uint64(c.Reads()) || seq != ops || ops < 2 || io.Bytes[Read] != uint64(c.BytesRead()) || c.BytesRead() != end {
		t.Errorf("%d reads of %d bytes, %d sequential; want the cursor's %d of %d, all sequential, the fence's %d bytes",
			ops, io.Bytes[Read], seq, c.Reads(), c.BytesRead(), end)
	}

	// The buffer is a page, so no read is larger: every one is in the
	// smallest class.
	if n := io.Ops[Read][0][Random] + io.Ops[Read][0][Sequential]; n != ops {
		t.Errorf("%d of %d reads through a buffer of a page in class %d, want all", n, ops, 0)
	}

	// A seek to the last fence: its first read is random, the rest go on
	// from it.
	before := c.Reads()
	off, end = f.Segment(record.Fences-1, record.Fences)
	if err := c.Reset(off, end); err != nil {
		t.Fatal(err)
	}
	for {
		if _, ok := c.Peek(); !ok {
			break
		}
		if err := c.Next(); err != nil {
			t.Fatal(err)
		}
	}
	ops, seq, _ = io.Calls(Read)
	if random := ops - seq; random != 1 || ops != uint64(c.Reads()) || c.Reads() == before {
		t.Errorf("%d reads, %d random, after a seek; want the cursor's %d, one random", ops, random, c.Reads())
	}

	var s sink
	io.Flush(&s)
	if !io.IsZero() || s.flushes != 1 {
		t.Errorf("Flush left %v and flushed %d times, want nothing left and once", io, s.flushes)
	}
	io.Flush(&s)
	if s.flushes != 1 {
		t.Error("an empty IO was flushed")
	}
}

func TestProbeDir(t *testing.T) {
	fsys, dir := newHost(t)
	d, err := ProbeDir(fsys, dir)
	if err != nil || d.FSType == "" {
		t.Fatalf("ProbeDir = %+v, %v; want the file system named", d, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != ".keep" {
			t.Errorf("data dir holds %q after the probe", e.Name())
		}
	}
	if _, err := ProbeDir(fsys, filepath.Join(dir, "missing")); err == nil {
		t.Error("ProbeDir of a missing directory succeeded")
	}
	file := filepath.Join(dir, ".keep")
	if _, err := ProbeDir(fsys, file); err == nil {
		t.Error("ProbeDir of a file succeeded")
	}
}

// noDirect is a file system that refuses direct I/O as Linux does on one
// without it: it creates the file, and only then fails with EINVAL.
type noDirect struct{ humus.FS }

func (n noDirect) OpenFile(name string, flag int, perm os.FileMode) (*os.File, error) {
	if oDirect != 0 && flag&oDirect != 0 {
		f, err := n.FS.OpenFile(name, flag&^oDirect, perm)
		if err == nil {
			_ = f.Close()
			return nil, &os.PathError{Op: "open", Path: name, Err: errInvalid}
		}
		return nil, err
	}
	return n.FS.OpenFile(name, flag, perm)
}

func TestCreate_and_ProbeDir_without_direct_IO(t *testing.T) {
	if oDirect == 0 {
		t.Skip("no direct I/O on this platform")
	}
	fsys, dir := newHost(t)
	nd := noDirect{fsys}
	d, err := ProbeDir(nd, dir)
	if err != nil || d.DirectIO {
		t.Fatalf("ProbeDir = %+v, %v; want a directory without direct I/O", d, err)
	}
	f := write(t, nd, filepath.Join(dir, "0.run"), Align, [][]byte{record.Append(nil, 1, record.Left, []byte("k"), []byte("v"))})
	if f.Records != 1 {
		t.Errorf("wrote %d records, want 1", f.Records)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if !slices.Equal(names, []string{".keep", "0.run"}) {
		t.Errorf("data dir holds %v, want the run file and no probe", names)
	}
}
