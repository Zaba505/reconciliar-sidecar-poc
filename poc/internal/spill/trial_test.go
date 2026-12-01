package spill

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"poc/internal/record"
)

// codecRecords returns n records, sorted, over every fence, whose values
// compress about as realistic ones do: words from a small vocabulary, with
// random bytes between them, so that some blocks compress and some may
// not. Every 97th is larger than a block of 4 KiB to 32 KiB, and is a
// block of its own.
func codecRecords(rng *rand.Rand, n int) [][]byte {
	words := []string{"payment", "account", "EUR", "USD", "settled", "pending", "2026-12-01", "ref", "amount", "id"}
	var recs [][]byte
	for i := range n {
		var v []byte
		size := 40 + rng.IntN(400)
		if i%97 == 96 {
			size = 40 << 10
		}
		for len(v) < size {
			if rng.IntN(3) == 0 {
				v = append(v, byte(rng.Uint32()))
			} else {
				v = append(v, words[rng.IntN(len(words))]...)
			}
		}
		key := fmt.Appendf(nil, "key-%d", rng.IntN(n))
		h := record.Hash(key)
		recs = append(recs, record.Append(nil, h, record.Side(i&1), key, v[:size]))
	}
	slices.SortStableFunc(recs, record.Compare)
	return recs
}

// block is one block of a file of blocks, as its header says.
type block struct {
	kind        int
	raw, stored int64
}

// blocksOf returns the blocks of the file of blocks at path, in order.
func blocksOf(t testing.TB, path string) []block {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []block
	for at := 0; at < len(data); {
		kind, raw, stored := parseBlockHeader(data[at:])
		out = append(out, block{kind, raw, stored})
		at += blockHeader + int(stored)
	}
	return out
}

// TestWriter_and_Cursor_count_what_the_codec_did writes a file of blocks
// with each codec, and checks that the bytes its Writer counts as encoded
// are the file's blocks of records, in and as stored, and that a cursor
// reading it counts time decoding exactly when a block was compressed.
func TestWriter_and_Cursor_count_what_the_codec_did(t *testing.T) {
	fsys, dir := newHost(t)
	recs := codecRecords(rand.New(rand.NewPCG(1, 2)), 3000)
	for _, codec := range []Codec{S2, Zstd} {
		t.Run(codec.String(), func(t *testing.T) {
			format := FormatFor(codec, 8<<20)
			w, err := Create(fsys, filepath.Join(dir, codec.String()+".run"), AlignedBuffer(1<<20), NewEncoder(format))
			if err != nil {
				t.Fatal(err)
			}
			var s sink
			w.CountTo(&s)
			for _, r := range recs {
				h, _ := record.ParseHeader(r)
				w.Add(h.Hash, r)
			}
			f, err := w.Finish()
			if err != nil {
				t.Fatal(err)
			}
			var in, out int64
			var compressed, large int
			for _, b := range blocksOf(t, f.Path) {
				switch b.kind {
				case blockLarge:
					large++
					continue
				case blockCompressed:
					compressed++
				}
				in += b.raw
				out += b.stored
			}
			if compressed == 0 || large == 0 || out >= in {
				t.Fatalf("%d blocks compressed and %d large, %d bytes stored of %d: want both kinds, and some saved", compressed, large, out, in)
			}
			i := int(codec) - 1
			if got := s.io.CodecBytes[i][0]; got != [2]uint64{uint64(in), uint64(out)} {
				t.Errorf("encoded %v bytes in and out, want the blocks' %d of records and %d stored", got, in, out)
			}
			if s.io.CodecNanos[i][0][Encode] <= 0 || s.io.CodecNanos[i][0][Decode] != 0 {
				t.Errorf("encode and decode time %v, want some encoding and no decoding", s.io.CodecNanos[i][0])
			}
			if s.io.CodecBytes[i][1] != [2]uint64{} || s.io.CodecBytes[1-i] != [2][2]uint64{} {
				t.Errorf("codec counts %v, want only %v's, and no trial's", s.io.CodecBytes, codec)
			}

			// Reading it decodes the compressed blocks, and counts the time
			// in the cursor's IO.
			r, err := Open(fsys, f, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			d := NewDecoder([]*File{f})
			defer d.Close()
			var io IO
			c := NewFileCursor(r, f, 0, make([]byte, 4*format.Block), func(n int) ([]byte, error) { return make([]byte, n), nil }, d)
			c.CountIn(&io)
			if err := c.Reset(f.Segment(0, record.Fences)); err != nil {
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
			if io.CodecNanos[i][0][Decode] <= 0 || io.CodecNanos[i][0][Encode] != 0 || io.CodecBytes != [2][2][2]uint64{} {
				t.Errorf("a cursor counted %v of time and %v of bytes, want time decoding only", io.CodecNanos, io.CodecBytes)
			}
		})
	}
}

// TestTrial_encodes_the_blocks_a_codec_would_write writes the same records
// as two files without blocks, with a trial, and as two files of s2's
// Format. The trial's files are the same, byte for byte, as without it;
// and the trial encodes exactly the blocks of s2's files that it samples,
// one in 64 counted across both files, with what s2's files stored for
// them, and, where the budget meets zstd's floor, one in 256 with zstd.
func TestTrial_encodes_the_blocks_a_codec_would_write(t *testing.T) {
	fsys, dir := newHost(t)
	rng := rand.New(rand.NewPCG(3, 4))
	files := [][][]byte{codecRecords(rng, 6000), codecRecords(rng, 9000)}
	for _, limit := range []int64{512 << 10, 8 << 20, 64 << 20} {
		t.Run(fmt.Sprint(limit>>10, "KiB"), func(t *testing.T) {
			sub := filepath.Join(dir, fmt.Sprint(limit))
			trial := NewTrial(limit)
			if trial.Zstd() != (limit >= Zstd.MinLimit()) {
				t.Fatalf("a trial under a budget of %d encodes with zstd: %v", limit, trial.Zstd())
			}
			var s sink
			var blocks []block
			for i, recs := range files {
				plain := writeAs(t, fsys, filepath.Join(sub, fmt.Sprintf("plain-%d.run", i)), 1<<20, Format{}, recs)
				w, err := Create(fsys, filepath.Join(sub, fmt.Sprintf("trial-%d.run", i)), AlignedBuffer(1<<20), nil)
				if err != nil {
					t.Fatal(err)
				}
				w.CountTo(&s)
				w.Try(trial)
				for _, r := range recs {
					h, _ := record.ParseHeader(r)
					w.Add(h.Hash, r)
				}
				tried, err := w.Finish()
				if err != nil {
					t.Fatal(err)
				}
				a, _ := os.ReadFile(plain.Path)
				b, _ := os.ReadFile(tried.Path)
				if !bytes.Equal(a, b) || tried.Fences != plain.Fences || tried.Bytes != plain.Bytes {
					t.Errorf("file %d: with the trial, %d bytes, without, %d: want the same bytes", i, len(b), len(a))
				}
				s2 := writeAs(t, fsys, filepath.Join(sub, fmt.Sprintf("s2-%d.run", i)), 1<<20, FormatFor(S2, limit), recs)
				for _, b := range blocksOf(t, s2.Path) {
					if b.kind != blockLarge {
						blocks = append(blocks, b)
					}
				}
			}
			if len(blocks) < 2*TrialZstd {
				t.Fatalf("%d blocks, want more than %d, so that zstd samples more than one", len(blocks), 2*TrialZstd)
			}
			var in, out, zin int64
			for n, b := range blocks {
				if n%TrialS2 == 0 {
					in += b.raw
					out += b.stored
				}
				if n%TrialZstd == 0 {
					zin += b.raw
				}
			}
			if got := s.io.CodecBytes[S2-1][1]; got != [2]uint64{uint64(in), uint64(out)} {
				t.Errorf("s2's trial encoded %v bytes in and out, want the sampled blocks' %d, and the %d s2 stored", got, in, out)
			}
			if s.io.CodecNanos[S2-1][1][Encode] <= 0 {
				t.Error("s2's trial took no time")
			}
			z := s.io.CodecBytes[Zstd-1][1]
			switch {
			case trial.Zstd() && (z[CodecIn] != uint64(zin) || z[CodecOut] == 0 || z[CodecOut] > z[CodecIn] || s.io.CodecNanos[Zstd-1][1][Encode] <= 0):
				t.Errorf("zstd's trial encoded %v bytes in and out, want the sampled blocks' %d, and some time", z, zin)
			case !trial.Zstd() && (z != [2]uint64{} || s.io.CodecNanos[Zstd-1][1] != [2]int64{}):
				t.Errorf("zstd's trial under its floor encoded %v bytes", z)
			}
			if s.io.CodecBytes[S2-1][0] != [2]uint64{} || s.io.CodecBytes[Zstd-1][0] != [2]uint64{} {
				t.Errorf("files without blocks counted a codec's own bytes: %v", s.io.CodecBytes)
			}
		})
	}
}

// TestTrial_drops_the_block_of_an_aborted_file checks that a file aborted
// part way through a block leaves the trial's next file to start a block
// of its own, and that the trial counts nothing of the aborted block.
func TestTrial_drops_the_block_of_an_aborted_file(t *testing.T) {
	fsys, dir := newHost(t)
	trial := NewTrial(512 << 10)
	w, err := Create(fsys, filepath.Join(dir, "0.run"), AlignedBuffer(Align), nil)
	if err != nil {
		t.Fatal(err)
	}
	var s sink
	w.CountTo(&s)
	w.Try(trial)
	w.Add(0, record.Append(nil, 0, record.Left, []byte("key"), make([]byte, 100)))
	w.Abort()
	if trial.fill != 0 || len(trial.s2.raw) != 0 || trial.n != 0 {
		t.Errorf("after Abort, the trial fills %d bytes (%d held) after %d blocks, want an empty first block", trial.fill, len(trial.s2.raw), trial.n)
	}
	if s.io.CodecBytes != [2][2][2]uint64{} {
		t.Errorf("an aborted block counted %v", s.io.CodecBytes)
	}
}

func TestTrialBytes_is_an_encoder_of_each_codec_it_uses(t *testing.T) {
	for _, c := range []struct {
		limit int64
		want  int64
	}{
		{512 << 10, FormatFor(S2, 512<<10).EncoderBytes()},
		{8<<20 - 1, FormatFor(S2, 8<<20-1).EncoderBytes()},
		{8 << 20, FormatFor(S2, 8<<20).EncoderBytes() + FormatFor(Zstd, 8<<20).EncoderBytes()},
	} {
		if got := TrialBytes(c.limit); got != c.want || got <= 0 {
			t.Errorf("TrialBytes(%d) = %d, want %d", c.limit, got, c.want)
		}
	}
}
