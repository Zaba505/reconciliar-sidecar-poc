package spill

import "time"

// How often a Trial encodes a block with each codec: one block in TrialS2
// with s2, and one in TrialZstd with zstd. TrialZstd is a multiple of
// TrialS2, so every block zstd encodes s2 encodes too.
const (
	TrialS2   = 64
	TrialZstd = 256
)

// Trial measures what a codec would achieve on the records of files
// without blocks, without changing them (docs/proposal/v2/metrics.md,
// Codec). It splits a file's records into the blocks a file of s2's or
// zstd's Format would hold, by the same rules, encodes one block in TrialS2
// with s2, and one in TrialZstd with zstd where the budget meets zstd's
// floor, and discards what it encodes. What it encoded, and the time it
// took, are counted with the file's calls, as a trial's.
//
// One Writer uses a Trial at a time, and it is reused from one to the
// next: its blocks are counted across every file it is used for, so that a
// spill of fewer than TrialS2 blocks isn't sampled from its first block
// each time.
type Trial struct {
	block int      // the most bytes of records a block holds
	n     uint64   // blocks ended so far
	fill  int      // bytes of records of the block being filled
	large bool     // the record begun last is a block of its own
	s2    *Encoder // its raw holds the block being filled, when it is sampled
	zstd  *Encoder // nil under zstd's floor
}

// NewTrial returns the Trial of a sidecar whose budget is limit bytes.
func NewTrial(limit int64) *Trial {
	f := FormatFor(S2, limit)
	t := &Trial{block: f.Block, s2: NewEncoder(f)}
	if z := FormatFor(Zstd, limit); z.Blocked() {
		if z.Block != f.Block {
			panic("spill: s2 and zstd blocks of different sizes")
		}
		t.zstd = NewEncoder(z)
	}
	return t
}

// TrialBytes returns the memory NewTrial(limit) takes: an Encoder of s2's
// Format under limit, and one of zstd's where limit meets its floor.
func TrialBytes(limit int64) int64 {
	return FormatFor(S2, limit).EncoderBytes() + FormatFor(Zstd, limit).EncoderBytes()
}

// Zstd reports whether the Trial encodes with zstd as well as s2.
func (t *Trial) Zstd() bool { return t.zstd != nil }

// sampled reports whether the block being filled is encoded.
func (t *Trial) sampled() bool { return t.n%TrialS2 == 0 }

// begin starts a record of size bytes, which starts a fence if fence, as
// Writer.Begin does in a file of blocks: a fence, a record that doesn't
// fit the block being filled, and a record larger than a block end it.
func (t *Trial) begin(fence bool, size int, io *IO) {
	if fence || size > t.block || t.fill+size > t.block {
		t.end(io)
	}
	t.large = size > t.block
	if !t.large {
		t.fill += size
	}
}

// write adds bytes of the record begun last.
func (t *Trial) write(p []byte) {
	if !t.large && t.sampled() {
		t.s2.raw = append(t.s2.raw, p...)
	}
}

// end ends the block being filled, if it holds records, encoding it if it
// is sampled and counting that in io.
func (t *Trial) end(io *IO) {
	if t.fill == 0 {
		return
	}
	if t.sampled() {
		raw := t.s2.raw
		t.encode(t.s2, raw, io)
		if t.zstd != nil && t.n%TrialZstd == 0 {
			t.encode(t.zstd, raw, io)
		}
		t.s2.raw = raw[:0]
	}
	t.n++
	t.fill = 0
}

// encode encodes raw with e, counts it in io as a trial's, and discards
// the output.
func (t *Trial) encode(e *Encoder, raw []byte, io *IO) {
	start := time.Now()
	c := e.compress(raw)
	d := time.Since(start)
	out := len(raw)
	if saves(raw, c) {
		out = len(c)
	}
	io.encoded(e.format.Codec, true, len(raw), out, d)
}

// reset drops the block being filled, of a file that was aborted, without
// counting it.
func (t *Trial) reset() {
	t.fill, t.large, t.s2.raw = 0, false, t.s2.raw[:0]
}
