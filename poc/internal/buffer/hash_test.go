package buffer

import (
	"bytes"
	"fmt"
	"testing"

	"poc/internal/mem"
	"poc/internal/record"
	"poc/internal/spill"
)

// TestUnsorted_blocks_hold_one_side_and_spill_unsorted appends records of
// both sides, in sections that interleave, to a buffer that keeps its
// blocks unsorted, and seals it. SpillUnsorted writes every block of the side with more
// bytes in memory, and only those, as one unsorted file; read back, its
// records are each section's in the order they were appended, and ToSorted
// hands the file back with its memory.
func TestUnsorted_blocks_hold_one_side_and_spill_unsorted(t *testing.T) {
	pool := mem.NewPool(1 << 20)
	b := NewUnsorted(pool, nil)

	var want [2][]rec
	for i := range 300 {
		side := record.Side(i % 2)
		n := 1 + i%3
		if side == record.Right {
			n = 3 // the right side has more bytes
		}
		var recs []rec
		for j := range n {
			r := rec{side, fmt.Appendf(nil, "key-%d", (i*7+j)%50), bytes.Repeat([]byte{byte(i)}, 40)}
			recs = append(recs, r)
		}
		if err := appendAll(t, b, side, recs...); err != nil {
			t.Fatal(err)
		}
		want[side] = append(want[side], recs...)
	}
	held := b.InMemory()
	if held[record.Right] <= held[record.Left] {
		t.Fatalf("held %v; the test wants more of the right side", held)
	}
	// Sealed, as a run is when Seal spills what it holds of the larger
	// side, the blocks stay unsorted.
	if spilled, err := b.Seal(); err != nil || spilled {
		t.Fatalf("Seal = %v, %v; want a buffer that hasn't spilled", spilled, err)
	}
	snap := b.Pin()
	for _, side := range []record.Side{record.Left, record.Right} {
		got := snap.Records(b, side)
		if got.Len() != len(want[side]) {
			t.Errorf("%v side: %d records in memory, want %d", side, got.Len(), len(want[side]))
		}
	}
	b.Unpin()

	fsys, path := unsortedHost(t)
	var file *spill.Unsorted
	err := b.SpillUnsorted(func(held [2]int64) (record.Side, bool) {
		side := record.Left
		if held[record.Right] > held[record.Left] {
			side = record.Right
		}
		return side, true
	}, func(side record.Side, raw int64, blocks, stretches int, fill func(w *spill.UnsortedWriter) error) (*spill.Unsorted, error) {
		w, err := spill.CreateUnsorted(fsys, path, side, spill.AlignedBuffer(spill.Align), nil)
		if err != nil {
			return nil, err
		}
		if err := fill(w); err != nil {
			return nil, err
		}
		file, err = w.Finish()
		if err == nil && (file.Raw != raw || len(file.Blocks) != blocks) {
			t.Errorf("SpillUnsorted said %d bytes in %d blocks, and wrote %d in %d", raw, blocks, file.Raw, len(file.Blocks))
		}
		return file, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if file == nil || file.Side != record.Right || file.Records != int64(len(want[record.Right])) {
		t.Fatalf("SpillUnsorted wrote %+v, want every record of the right side", file)
	}
	if held := b.InMemory(); held[record.Right] != 0 || held[record.Left] == 0 {
		t.Errorf("held %v after the spill, want the left side's only", held)
	}
	if fs := b.UnsortedFiles(); len(fs) != 1 || len(fs[0].IDs) != len(file.Blocks) {
		t.Errorf("UnsortedFiles %v, want the file, with an id per block", fs)
	}
	if got := b.SideBlocks(record.Right); len(got) != len(file.Blocks) || got[0].File != 0 {
		t.Errorf("SideBlocks of the right %v, want the file's blocks", got)
	}

	// Read back, the file's records are the right side's, each block's in
	// ingest order: by the order of their tickets, then their place.
	r, err := spill.OpenUnsorted(fsys, file, spill.AlignedBuffer(spill.Align), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	recs := (&Snapshot{}).Records(b, record.Right)
	if err := recs.ReadBack(r, b.UnsortedFiles()[0]); err != nil {
		t.Fatal(err)
	}
	if recs.Len() != len(want[record.Right]) {
		t.Fatalf("read back %d records, want %d", recs.Len(), len(want[record.Right]))
	}
	type ordered struct {
		order uint64
		rec   rec
	}
	var got []ordered
	if err := recs.Each(func(i uint32, h uint64, key, value []byte) error {
		if h != record.Hash(key) || !bytes.Equal(recs.Key(i), key) {
			t.Errorf("record %d: hash %x key %q, Key %q", i, h, key, recs.Key(i))
		}
		got = append(got, ordered{recs.Order(i), rec{record.Right, bytes.Clone(key), bytes.Clone(value)}})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Sorted by Order, the records are in the order they were appended.
	for i := 1; i < len(got); i++ {
		for j := i; j > 0 && got[j].order < got[j-1].order; j-- {
			got[j], got[j-1] = got[j-1], got[j]
		}
	}
	for i, g := range got {
		if w := want[record.Right][i]; !bytes.Equal(g.rec.key, w.key) || !bytes.Equal(g.rec.value, w.value) {
			t.Fatalf("record %d in ingest order is %q=%x, want %q=%x", i, g.rec.key, g.rec.value[:1], w.key, w.value[:1])
		}
	}
	recs.Release()

	used := pool.Used()
	handed := b.ToSorted(false)
	if len(handed) != 1 || handed[0] != file {
		t.Errorf("ToSorted handed back %v, want the file", handed)
	}
	if b.Unsorted() {
		t.Error("the buffer is unsorted after ToSorted")
	}
	if pool.Used() >= used {
		t.Errorf("%d bytes reserved after ToSorted, %d before: want the files' ids released", pool.Used(), used)
	}
	pool.Release(file.Mem())
	b.Free()
	if n := pool.Used() - pool.Idle(); n != 0 {
		t.Errorf("%d bytes reserved after Free", n)
	}
}
