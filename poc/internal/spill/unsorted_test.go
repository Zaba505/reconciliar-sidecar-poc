package spill

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/z5labs/humus"
	"pgregory.net/rapid"

	"poc/internal/record"
)

// stretch is one stretch of a block of an unsorted file, as a test wrote
// it or read it back.
type stretch struct {
	ticket uint32
	recs   [][]byte
}

// drawBlocks draws the blocks of an unsorted file of side: each a few
// stretches of records, in no order of their keys, some empty-keyed, some
// with values larger than a block of the file, whose tickets are those of
// Append sections that ran at once, so that they don't rise from block to
// block.
func drawBlocks(t *rapid.T, side record.Side, big int) [][]stretch {
	noise := rand.New(rand.NewPCG(rapid.Uint64().Draw(t, "seed"), 0))
	blocks := make([][]stretch, rapid.IntRange(0, 6).Draw(t, "blocks"))
	var ticket uint32
	for i := range blocks {
		for range rapid.IntRange(1, 4).Draw(t, "stretches") {
			ticket += uint32(rapid.IntRange(1, 3).Draw(t, "ticket step"))
			s := stretch{ticket: ticket}
			for range rapid.IntRange(1, 40).Draw(t, "records") {
				key := rapid.SliceOfN(rapid.Byte(), 0, 12).Draw(t, "key")
				vl := rapid.IntRange(0, 300).Draw(t, "value size")
				if big > 0 && rapid.IntRange(0, 15).Draw(t, "big") == 0 {
					vl = big
				}
				value := make([]byte, vl)
				for j := range value {
					if noise.IntN(2) == 0 {
						value[j] = byte(noise.Uint32())
					}
				}
				s.recs = append(s.recs, record.Append(nil, record.Hash(key), side, key, value))
			}
			blocks[i] = append(blocks[i], s)
		}
	}
	// Sections that ran at once fill blocks side by side.
	rand.New(rand.NewPCG(noise.Uint64(), 0)).Shuffle(len(blocks), func(i, j int) { blocks[i], blocks[j] = blocks[j], blocks[i] })
	return blocks
}

func stretchBytes(s stretch) int {
	n := 0
	for _, r := range s.recs {
		n += len(r)
	}
	return n
}

// writeUnsorted writes blocks as an unsorted file of side.
func writeUnsorted(t testing.TB, fsys humus.FS, path string, side record.Side, bufSize int, format Format, blocks [][]stretch) *Unsorted {
	t.Helper()
	w, err := CreateUnsorted(fsys, path, side, AlignedBuffer(bufSize), NewEncoder(format))
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range blocks {
		w.Block()
		for _, s := range b {
			w.Stretch(s.ticket, stretchBytes(s))
			for _, r := range s.recs {
				w.Add(r)
			}
		}
	}
	f, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// readUnsorted reads every block of f back through a read buffer of
// bufSize bytes, counting its calls in io.
func readUnsorted(t testing.TB, fsys humus.FS, f *Unsorted, bufSize int, io *IO) ([][]stretch, error) {
	t.Helper()
	d := NewFormatDecoder(f.Format)
	defer d.Close()
	r, err := OpenUnsorted(fsys, f, AlignedBuffer(bufSize), d, io)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var out [][]stretch
	for i, b := range f.Blocks {
		var got []stretch
		err := r.ReadBlock(i, make([]byte, b.Raw), func(ticket uint32, recs []byte) error {
			s := stretch{ticket: ticket}
			for len(recs) > 0 {
				n, ok := record.Size(recs)
				if !ok || n > len(recs) {
					return errors.New("a stretch that ends inside a record")
				}
				s.recs = append(s.recs, bytes.Clone(recs[:n]))
				recs = recs[n:]
			}
			got = append(got, s)
			return nil
		})
		if err != nil {
			return nil, err
		}
		out = append(out, got)
	}
	return out, nil
}

// TestUnsorted_property_round_trips draws unsorted files, of each codec,
// and reads them back: the same blocks, of the same stretches, with the
// same tickets and records in the same order. The file takes no more than
// UnsortedMaxBytes says, and its Unsorted counts what it holds.
func TestUnsorted_property_round_trips(t *testing.T) {
	fsys, dir := newHost(t)
	n := 0
	rapid.Check(t, func(rt *rapid.T) {
		n++
		format := drawFormat(rt)
		side := record.Side(rapid.IntRange(0, 1).Draw(rt, "side"))
		blocks := drawBlocks(rt, side, 20<<10)
		bufSize := rapid.SampledFrom([]int{Align, 2 * Align, 64 << 10}).Draw(rt, "write buffer")
		f := writeUnsorted(t, fsys, filepath.Join(dir, fmt.Sprintf("%d", n), "0.run"), side, bufSize, format, blocks)

		var raw, records int64
		stretches := 0
		for i, b := range blocks {
			var blockRaw int64
			blockRecords := 0
			for _, s := range b {
				blockRaw += int64(stretchBytes(s))
				blockRecords += len(s.recs)
			}
			stretches += len(b)
			if got := f.Blocks[i]; got.Raw != blockRaw || got.Records != blockRecords {
				rt.Fatalf("block %d: Unsorted says %d bytes in %d records, want %d in %d", i, got.Raw, got.Records, blockRaw, blockRecords)
			}
			raw += blockRaw
			records += int64(blockRecords)
		}
		if len(f.Blocks) != len(blocks) || f.Raw != raw || f.Records != records || f.Side != side || f.Format != format {
			rt.Fatalf("Unsorted of %d blocks, %d bytes of %d records, %v side, %v; want %d blocks, %d bytes of %d records, %v side, %v",
				len(f.Blocks), f.Raw, f.Records, f.Side, f.Format, len(blocks), raw, records, side, format)
		}
		if most := format.UnsortedMaxBytes(raw, len(blocks), stretches); f.Bytes > most {
			rt.Fatalf("a file of %d bytes of records is %d bytes, more than UnsortedMaxBytes's %d", raw, f.Bytes, most)
		}
		if st, err := os.Stat(f.Path); err != nil || st.Size() != f.Bytes {
			rt.Fatalf("the file is %v bytes (%v), want %d", st.Size(), err, f.Bytes)
		}

		readBuf := format.UnsortedMinBuffer()
		readBuf = rapid.SampledFrom([]int{readBuf, readBuf + 2*Align, 256 << 10}).Draw(rt, "read buffer")
		var io IO
		got, err := readUnsorted(t, fsys, f, readBuf, &io)
		if err != nil {
			rt.Fatal(err)
		}
		if len(got) != len(blocks) {
			rt.Fatalf("read %d blocks, wrote %d", len(got), len(blocks))
		}
		for i := range blocks {
			if len(got[i]) != len(blocks[i]) {
				rt.Fatalf("block %d: read %d stretches, wrote %d", i, len(got[i]), len(blocks[i]))
			}
			for j, s := range blocks[i] {
				g := got[i][j]
				if g.ticket != s.ticket || len(g.recs) != len(s.recs) {
					rt.Fatalf("block %d, stretch %d: read ticket %d with %d records, wrote ticket %d with %d", i, j, g.ticket, len(g.recs), s.ticket, len(s.recs))
				}
				for k := range s.recs {
					if !bytes.Equal(g.recs[k], s.recs[k]) {
						rt.Fatalf("block %d, stretch %d: record %d differs", i, j, k)
					}
				}
			}
		}
		// Read in order, the file is one stream: each byte read once, and
		// every read sequential, the first at the start of the file.
		ops, sequential, _ := io.Calls(Read)
		if io.Bytes[Read] != uint64(f.Bytes) || sequential != ops || io.FS[FSOpen] != 1 {
			rt.Fatalf("read %d bytes of a file of %d, in %d reads, %d of them sequential, after %d opens; want each byte once, in sequence, after one",
				io.Bytes[Read], f.Bytes, ops, sequential, io.FS[FSOpen])
		}
	})
}

// TestUnsorted_reads_a_unit_of_blocks reads blocks 2 to 4 of a file of 6,
// as a hash Classify reads a unit: the records of those blocks, and only
// the bytes of the file they take.
func TestUnsorted_reads_a_unit_of_blocks(t *testing.T) {
	fsys, dir := newHost(t)
	for _, format := range []Format{{}, FormatFor(S2, 64<<20), FormatFor(Zstd, 64<<20)} {
		t.Run(format.Codec.String(), func(t *testing.T) {
			var blocks [][]stretch
			for i := range 6 {
				var b []stretch
				for j := range 3 {
					s := stretch{ticket: uint32(10*i + j + 1)}
					for k := range 50 {
						key := fmt.Appendf(nil, "key-%d-%d-%d", i, j, k)
						s.recs = append(s.recs, record.Append(nil, record.Hash(key), record.Right, key, bytes.Repeat([]byte{byte(k)}, 300)))
					}
					b = append(b, s)
				}
				blocks = append(blocks, b)
			}
			f := writeUnsorted(t, fsys, filepath.Join(dir, format.Codec.String()+".run"), record.Right, 64<<10, format, blocks)
			d := NewFormatDecoder(f.Format)
			defer d.Close()
			var io IO
			r, err := OpenUnsorted(fsys, f, AlignedBuffer(max(format.UnsortedMinBuffer(), 16<<10)), d, &io)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			for i := 2; i < 4; i++ {
				var got []uint32
				err := r.ReadBlock(i, make([]byte, f.Blocks[i].Raw), func(ticket uint32, recs []byte) error {
					got = append(got, ticket)
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				if len(got) != 3 || got[0] != uint32(10*i+1) {
					t.Errorf("block %d: stretches of tickets %v", i, got)
				}
			}
			// The unit's bytes, and at most a read buffer more, read ahead.
			unit := f.Blocks[4].Off - f.Blocks[2].Off
			if io.Bytes[Read] < uint64(unit) || io.Bytes[Read] > uint64(unit)+uint64(len(r.buf)) {
				t.Errorf("read %d bytes for a unit of %d", io.Bytes[Read], unit)
			}
		})
	}
}

// TestUnsorted_a_corrupt_file_fails_without_a_panic flips a byte of an
// unsorted file, of each codec, and reads it back: an error or the same
// lengths, never a panic.
func TestUnsorted_a_corrupt_file_fails_without_a_panic(t *testing.T) {
	fsys, dir := newHost(t)
	n := 0
	rapid.Check(t, func(rt *rapid.T) {
		n++
		format := drawFormat(rt)
		blocks := drawBlocks(rt, record.Left, 0)
		f := writeUnsorted(t, fsys, filepath.Join(dir, fmt.Sprintf("%d.run", n)), record.Left, Align, format, blocks)
		if f.Bytes == 0 {
			return
		}
		data, err := os.ReadFile(f.Path)
		if err != nil {
			rt.Fatal(err)
		}
		at := rapid.IntRange(0, len(data)-1).Draw(rt, "at")
		data[at] ^= byte(rapid.IntRange(1, 255).Draw(rt, "flip"))
		if err := os.WriteFile(f.Path, data, 0o600); err != nil {
			rt.Fatal(err)
		}
		_, _ = readUnsorted(t, fsys, f, format.UnsortedMinBuffer(), nil)
	})
}

// TestUnsortedWriter_refuses_a_record_of_the_other_side checks that a file
// holds the records of its side only.
func TestUnsortedWriter_refuses_a_record_of_the_other_side(t *testing.T) {
	fsys, dir := newHost(t)
	w, err := CreateUnsorted(fsys, filepath.Join(dir, "0.run"), record.Left, AlignedBuffer(Align), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	rec := record.Append(nil, record.Hash([]byte("k")), record.Right, []byte("k"), nil)
	w.Block()
	w.Stretch(1, len(rec))
	defer func() {
		if recover() == nil {
			t.Error("Add of a right record to a left file didn't panic")
		}
	}()
	w.Add(rec)
}
