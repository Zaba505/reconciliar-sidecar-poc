package buffer

import (
	"errors"
	"fmt"
	"testing"

	"github.com/z5labs/humus"
	"github.com/z5labs/humus/humustest"

	"poc/internal/mem"
	"poc/internal/record"
	"poc/internal/spill"
)

// unsortedFile writes an unsorted file of side holding blocks of n
// records each, one stretch per block, the tickets falling from block to
// block, as blocks Append sections filled side by side would hold them.
func unsortedFile(t *testing.T, fsys humus.FS, path string, side record.Side, blocks, n int) *spill.Unsorted {
	t.Helper()
	w, err := spill.CreateUnsorted(fsys, path, side, spill.AlignedBuffer(spill.Align), nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range blocks {
		var recs [][]byte
		size := 0
		for j := range n {
			// Every block holds the same keys: a key's records are in
			// every block, and its values say their block.
			key := fmt.Appendf(nil, "key-%d", j)
			recs = append(recs, record.Append(nil, record.Hash(key), side, key, fmt.Appendf(nil, "%d", blocks-i)))
			size += len(recs[j])
		}
		w.Block()
		w.Stretch(uint32(blocks-i), size)
		for _, r := range recs {
			w.Add(r)
		}
	}
	f, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// unsortedHost returns a file system, and the path of a file in it.
func unsortedHost(t *testing.T) (humus.FS, string) {
	h := humustest.NewHost(t, humustest.WithFiles(map[string][]byte{"data/.keep": nil}))
	return h.FS(), h.Path("data/0.run")
}

func openUnsorted(t *testing.T, fsys humus.FS, f *spill.Unsorted) *spill.UnsortedReader {
	t.Helper()
	r, err := spill.OpenUnsorted(fsys, f, spill.AlignedBuffer(spill.Align), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// TestBuffer_ReadUnsorted_converts_ahead_of_the_files_spilled_since reads
// an unsorted file whose blocks hold every key, with tickets falling from
// block to block, into a buffer that spilled a file of its own since: the
// next spill writes the converted run ahead of that file, holding each
// key's values in the order of their tickets, and the buffer's own blocks
// after it.
func TestBuffer_ReadUnsorted_converts_ahead_of_the_files_spilled_since(t *testing.T) {
	pool := mem.NewPool(1 << 20)
	b := New(pool)
	s := &spiller{}
	if err := appendAll(t, b, record.Left, rec{record.Left, []byte("key-0"), []byte("own")}); err != nil {
		t.Fatal(err)
	}
	if err := b.Spill(s.write); err != nil {
		t.Fatal(err)
	}
	if err := appendAll(t, b, record.Left, rec{record.Left, []byte("key-0"), []byte("later")}); err != nil {
		t.Fatal(err)
	}
	fsys, path := unsortedHost(t)
	f := unsortedFile(t, fsys, path, record.Left, 3, 50)
	before := pool.Used()
	if err := b.ReadUnsorted(openUnsorted(t, fsys, f), f, 0); err != nil {
		t.Fatal(err)
	}
	read := pool.Used() - before
	if read <= 0 || b.SpillSize() < read {
		t.Errorf("ReadUnsorted reserved %d bytes, and the buffer can spill %d: want its blocks spillable", read, b.SpillSize())
	}
	if spilled, err := b.Seal(); err != nil || !spilled {
		t.Fatalf("Seal: %v, %v; want a buffer that must spill", spilled, err)
	}
	if err := b.Spill(s.write); err != nil {
		t.Fatal(err)
	}
	if b.Converted() != 1 || len(b.Files()) != 3 {
		t.Fatalf("%d files, %d converted; want the converted run, the own file and the last", len(b.Files()), b.Converted())
	}
	got := s.contents(b)
	if conv := got[0]; len(conv) != 150 || !sortedRecs(conv) {
		t.Fatalf("the converted run holds %d records, sorted %v; want the file's 150, sorted", len(conv), sortedRecs(conv))
	} else if v := string(conv[0].value) + string(conv[1].value) + string(conv[2].value); v != "123" {
		t.Errorf("the first key's values %q in the converted run, want them in ticket order, 123", v)
	}
	if string(got[1][0].value) != "own" || string(got[2][0].value) != "later" {
		t.Errorf("the run's own records after the converted run: %q then %q", got[1][0].value, got[2][0].value)
	}

	// A merge of the converted run with the file after it keeps the
	// converted runs' end.
	b.Replace(0, 2, &spill.File{})
	if b.Converted() != 1 {
		t.Errorf("after a merge of the converted run and the next file, %d converted", b.Converted())
	}
}

// TestBuffer_ReadUnsorted_short_of_memory_keeps_nothing reads an unsorted
// file into a pool with room for one of its blocks, not two: the read fails with
// the pool's error, gives back every block it took, and leaves nothing to
// spill, the file still holding the records.
func TestBuffer_ReadUnsorted_short_of_memory_keeps_nothing(t *testing.T) {
	pool := mem.NewPool(64 << 10)
	b := New(pool)
	fsys, path := unsortedHost(t)
	f := unsortedFile(t, fsys, path, record.Right, 4, 1000)
	err := b.ReadUnsorted(openUnsorted(t, fsys, f), f, 0)
	if !errors.Is(err, mem.ErrExhausted) {
		t.Fatalf("ReadUnsorted into a pool of %d bytes: %v, want ErrExhausted", pool.Limit(), err)
	}
	if pool.Used() != pool.Idle() || b.SpillSize() != 0 {
		t.Errorf("after the failed read: %d bytes in use, %d to spill; want none", pool.Used()-pool.Idle(), b.SpillSize())
	}
	if spilled, _ := b.Seal(); spilled {
		t.Error("Seal of a buffer that read nothing says it spilled")
	}
}
