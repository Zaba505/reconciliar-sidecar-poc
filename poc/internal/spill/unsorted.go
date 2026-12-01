package spill

import (
	"encoding/binary"
	"fmt"
	"os"
	"time"
	"unsafe"

	"github.com/z5labs/humus"

	"poc/internal/record"
)

// An unsorted file holds records of one side as a run's blocks held them in
// memory, never sorted: the file hash writes when the pool asks a run for
// memory (docs/proposal/v2/hash.md, Ingest), and which a run that falls
// back to sort_merge converts to sorted runs.
//
// It is written as a run file is, through one aligned buffer, in the same
// Format, and read back through one buffer with pread. Its records are in
// the blocks it was written from, and each block in the stretches an
// Append section filled in one go, each behind a marker:
//
//	ticket u32 (little endian) | bytes u32 | bytes of records
//
// So the file holds each stretch's ingest ticket once, and a record's place
// in ingest order is its stretch's ticket, then its place in the stretch.
// The Unsorted keeps where each block starts, so that a block is the same
// records whether it is in memory or in the file. In a file of blocks each
// of the run's blocks starts a block of the file, as a fence does in a run
// file, so a group of the run's blocks is whole blocks of the file.

// stretchMarker is the size of a stretch's marker.
const stretchMarker = 8

// Unsorted is one unsorted file.
type Unsorted struct {
	Path    string
	Format  Format
	Side    record.Side
	Bytes   int64 // of the file
	Raw     int64 // of its records, without their markers
	Records int64
	// Blocks are the blocks it holds, in the order they were written.
	Blocks []UnsortedBlock
}

// UnsortedBlock is one of the blocks an unsorted file holds.
type UnsortedBlock struct {
	Off     int64 // of its first byte in the file
	Raw     int64 // of its records, without their markers
	Records int
}

// UnsortedBytes is the memory an Unsorted takes besides its Blocks.
const UnsortedBytes = int64(unsafe.Sizeof(Unsorted{})) + 128

// Mem returns the memory f takes, which its run reserves for as long as it
// keeps the file.
func (f *Unsorted) Mem() int64 {
	return UnsortedBytes + int64(cap(f.Blocks))*int64(unsafe.Sizeof(UnsortedBlock{}))
}

// end returns the offset of the end of block i in the file.
func (f *Unsorted) end(i int) int64 {
	if i+1 < len(f.Blocks) {
		return f.Blocks[i+1].Off
	}
	return f.Bytes
}

// UnsortedMaxBytes returns the most bytes an unsorted file of f takes
// holding blocks blocks of records of raw bytes, in stretches stretches: as
// MaxBytes, with a block of the file cut at the start of each of the run's
// blocks rather than at each fence.
func (f Format) UnsortedMaxBytes(raw int64, blocks, stretches int) int64 {
	raw += stretchMarker * int64(stretches)
	if !f.Blocked() {
		return raw
	}
	return raw + blockHeader*(4*raw/int64(f.Block)+int64(blocks)+1)
}

// UnsortedWriter writes one unsorted file: blocks, each stretches of
// records, through one aligned buffer.
type UnsortedWriter struct {
	w    *Writer
	file *Unsorted
	left int  // bytes of the stretch begun last not yet added
	open bool // a block is begun
}

// CreateUnsorted creates an unsorted file of side at path, as Create
// creates a run file, to be written through buf in the format of enc, or
// without blocks if enc is nil.
func CreateUnsorted(fsys humus.FS, path string, side record.Side, buf []byte, enc *Encoder) (*UnsortedWriter, error) {
	w, err := Create(fsys, path, buf, enc)
	if err != nil {
		return nil, err
	}
	w.unsorted = true
	return &UnsortedWriter{w: w, file: &Unsorted{Path: path, Format: w.file.Format, Side: side}}, nil
}

// CountTo makes the writer hand the counts of its calls to sink once the
// file is closed, as Writer.CountTo does.
func (u *UnsortedWriter) CountTo(sink IOSink) { u.w.CountTo(sink) }

// Try makes the writer, of a file without blocks, run t over the file, as
// Writer.Try does. Each of the run's blocks starts a block of the trial.
func (u *UnsortedWriter) Try(t *Trial) { u.w.Try(t) }

// Block begins the next of the run's blocks. Its records follow, in
// stretches.
func (u *UnsortedWriter) Block() {
	if u.left != 0 {
		panic("spill: Block before the last stretch was written whole")
	}
	u.w.cut()
	u.file.Blocks = append(u.file.Blocks, UnsortedBlock{Off: u.w.off})
	u.open = true
}

// Stretch begins a stretch of the block begun last, of bytes bytes of
// records which an Append section of ticket wrote in one go. Add then adds
// them.
func (u *UnsortedWriter) Stretch(ticket uint32, bytes int) {
	switch {
	case !u.open:
		panic("spill: Stretch before Block")
	case u.left != 0:
		panic("spill: Stretch before the last stretch was written whole")
	case bytes <= 0 || int64(bytes) > 1<<32-1:
		panic(fmt.Sprintf("spill: a stretch of %d bytes", bytes))
	}
	var m [stretchMarker]byte
	binary.LittleEndian.PutUint32(m[:], ticket)
	binary.LittleEndian.PutUint32(m[4:], uint32(bytes))
	u.w.Begin(0, stretchMarker)
	u.w.Write(m[:])
	u.left = bytes
}

// Add adds a whole record of the file's side, the next of the stretch begun
// last.
func (u *UnsortedWriter) Add(rec []byte) {
	h, ok := record.ParseHeader(rec)
	switch {
	case !ok || h.Size() != len(rec):
		panic("spill: Add of something that isn't one whole record")
	case h.Side != u.file.Side:
		panic(fmt.Sprintf("spill: Add of a %v record to an unsorted file of the %v side", h.Side, u.file.Side))
	case len(rec) > u.left:
		panic("spill: Add past the bytes of the stretch begun last")
	}
	u.left -= len(rec)
	u.w.Add(h.Hash, rec)
	b := &u.file.Blocks[len(u.file.Blocks)-1]
	b.Raw += int64(len(rec))
	b.Records++
	u.file.Raw += int64(len(rec))
	u.file.Records++
}

// Err returns the error of a write that failed.
func (u *UnsortedWriter) Err() error { return u.w.Err() }

// Finish writes what is left, closes the file and returns it. If a write
// failed, it removes the file and returns the error.
func (u *UnsortedWriter) Finish() (*Unsorted, error) {
	if u.left != 0 {
		panic("spill: Finish before the last stretch was written whole")
	}
	f, err := u.w.Finish()
	if err != nil {
		return nil, err
	}
	u.file.Bytes = f.Bytes
	return u.file, nil
}

// Abort closes and removes the file.
func (u *UnsortedWriter) Abort() { u.w.Abort() }

// UnsortedMinBuffer returns the smallest read buffer an UnsortedReader of
// a file of f takes: one that holds a block of the file and its header.
func (f Format) UnsortedMinBuffer() int {
	if !f.Blocked() {
		return Align
	}
	return (blockHeader + f.Block + Align - 1) &^ (Align - 1)
}

// UnsortedReader reads an unsorted file's blocks back through one buffer,
// with pread. Blocks read in order are read sequentially, a buffer at a
// time, and each byte of the file once: so a whole file, or a unit of its
// blocks, is read as one stream.
type UnsortedReader struct {
	f    *os.File
	file *Unsorted
	buf  []byte
	aw   int   // buf[:aw] holds the file's bytes aoff-aw to aoff
	aoff int64 // the offset after the bytes buf holds
	d    *Decoder
	io   *IO
	last int64 // the offset where the last pread ended
}

// OpenUnsorted opens file to read its blocks through buf, which holds at
// least file.Format.UnsortedMinBuffer() bytes, with d, a Decoder of its
// format, if it has blocks. It counts its calls in io, which may be nil,
// and which the caller flushes.
func OpenUnsorted(fsys humus.FS, file *Unsorted, buf []byte, d *Decoder, io *IO) (*UnsortedReader, error) {
	if len(buf) < file.Format.UnsortedMinBuffer() || file.Format.Blocked() && (d == nil || len(d.scratch) < file.Format.Block) {
		panic("spill: an UnsortedReader without room to read its file")
	}
	start := time.Now()
	f, err := fsys.Open(file.Path)
	io.fs(FSOpen, time.Since(start))
	if err != nil {
		return nil, fmt.Errorf("open unsorted file: %w", err)
	}
	noReadahead(f)
	return &UnsortedReader{f: f, file: file, buf: buf, d: d, io: io}, nil
}

// Close closes the file.
func (r *UnsortedReader) Close() error { return r.f.Close() }

// ReadBlock reads block i of the file: it decodes its records into dst,
// which is exactly as long as they are, and calls stretch with each of its
// stretches, once the stretch is in dst, in order: the ticket of the Append
// section that wrote it, and its records, which alias dst.
func (r *UnsortedReader) ReadBlock(i int, dst []byte, stretch func(ticket uint32, recs []byte) error) error {
	b := r.file.Blocks[i]
	if int64(len(dst)) != b.Raw {
		panic("spill: ReadBlock into a buffer of the wrong size")
	}
	s := stretches{dst: dst, fn: stretch}
	off, end := b.Off, r.file.end(i)
	if !r.file.Format.Blocked() {
		for off < end {
			n := int(min(int64(len(r.buf)), end-off))
			p, err := r.fetch(off, n)
			if err != nil {
				return err
			}
			if err := s.feed(p); err != nil {
				return r.corrupt(i, err)
			}
			off += int64(n)
		}
		return r.corrupt(i, s.end())
	}
	block := r.file.Format.Block
	for off < end {
		p, err := r.fetch(off, blockHeader)
		if err != nil {
			return err
		}
		kind, raw, stored := parseBlockHeader(p)
		next := off + blockHeader + stored
		if next > end || next < off {
			return r.corrupt(i, fmt.Errorf("a block that runs past the end of the run's block"))
		}
		switch kind {
		case blockRaw, blockCompressed:
			if raw == 0 || raw > int64(block) || stored > raw || kind == blockRaw && stored != raw {
				return r.corrupt(i, fmt.Errorf("a block of a bad size"))
			}
			p, err := r.fetch(off, blockHeader+int(stored))
			if err != nil {
				return err
			}
			body := p[blockHeader:]
			if kind == blockCompressed {
				out := r.d.scratch[:raw]
				start := time.Now()
				err := r.d.decode(r.file.Format.Codec, out, body)
				r.io.decoded(r.file.Format.Codec, time.Since(start))
				if err != nil {
					return r.corrupt(i, err)
				}
				body = out
			}
			if err := s.feed(body); err != nil {
				return r.corrupt(i, err)
			}
		case blockLarge:
			for at := off + blockHeader; at < next; {
				n := int(min(int64(len(r.buf)), next-at))
				p, err := r.fetch(at, n)
				if err != nil {
					return err
				}
				if err := s.feed(p); err != nil {
					return r.corrupt(i, err)
				}
				at += int64(n)
			}
		default:
			return r.corrupt(i, fmt.Errorf("a block of an unknown kind"))
		}
		off = next
	}
	return r.corrupt(i, s.end())
}

// corrupt returns err, if not nil, as the error of block i of a corrupt
// file.
func (r *UnsortedReader) corrupt(i int, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("unsorted file %s holds a corrupt block %d: %w", r.file.Path, i, err)
}

// fetch returns n bytes of the file at off, n at most the buffer's size,
// from the bytes the buffer holds, or else reading the file ahead from off,
// as far as the buffer holds and the file goes. They are valid until the
// next fetch.
func (r *UnsortedReader) fetch(off int64, n int) ([]byte, error) {
	if off+int64(n) > r.file.Bytes {
		return nil, fmt.Errorf("unsorted file %s ends at %d, before %d bytes at %d", r.file.Path, r.file.Bytes, n, off)
	}
	start := r.aoff - int64(r.aw)
	if off >= start && off+int64(n) <= r.aoff {
		i := int(off - start)
		return r.buf[i : i+n], nil
	}
	// Read ahead from off, keeping what the buffer holds of it.
	if off >= start && off < r.aoff {
		r.aw = copy(r.buf, r.buf[off-start:r.aw])
	} else {
		r.aw, r.aoff = 0, off
	}
	m := int(min(int64(len(r.buf)-r.aw), r.file.Bytes-r.aoff))
	if err := r.pread(r.buf[r.aw:r.aw+m], r.aoff); err != nil {
		r.aw = 0
		return nil, err
	}
	r.aoff += int64(m)
	r.aw += m
	return r.buf[:n], nil
}

// pread reads len(p) bytes of the file at off, and counts the call.
func (r *UnsortedReader) pread(p []byte, off int64) error {
	start := time.Now()
	_, err := r.f.ReadAt(p, off)
	r.io.call(Read, len(p), off == r.last, time.Since(start))
	r.last = off + int64(len(p))
	if err != nil {
		return fmt.Errorf("read unsorted file %s: %w", r.file.Path, err)
	}
	return nil
}

// stretches parses the bytes of a block, markers and records, as they are
// decoded: it copies the records into dst, and hands each stretch to fn
// once it is whole.
type stretches struct {
	dst    []byte
	n      int // bytes of dst filled
	marker [stretchMarker]byte
	nm     int    // bytes of the next marker taken
	left   int    // bytes of the stretch being read not yet taken
	start  int    // of the stretch being read in dst
	ticket uint32 // of the stretch being read
	fn     func(ticket uint32, recs []byte) error
}

func (s *stretches) feed(p []byte) error {
	for len(p) > 0 {
		if s.left == 0 {
			k := copy(s.marker[s.nm:], p)
			s.nm += k
			p = p[k:]
			if s.nm < stretchMarker {
				continue
			}
			s.nm = 0
			s.ticket = binary.LittleEndian.Uint32(s.marker[:])
			s.left = int(binary.LittleEndian.Uint32(s.marker[4:]))
			s.start = s.n
			if s.left == 0 || s.left > len(s.dst)-s.n {
				return fmt.Errorf("a stretch of %d bytes with %d of the block's left", s.left, len(s.dst)-s.n)
			}
			continue
		}
		k := min(len(p), s.left)
		copy(s.dst[s.n:], p[:k])
		s.n += k
		s.left -= k
		p = p[k:]
		if s.left == 0 {
			if err := s.fn(s.ticket, s.dst[s.start:s.n]); err != nil {
				return err
			}
		}
	}
	return nil
}

// end checks that the block ended where its last stretch did, and filled
// dst.
func (s *stretches) end() error {
	if s.nm != 0 || s.left != 0 || s.n != len(s.dst) {
		return fmt.Errorf("it ends inside a stretch, or holds %d bytes of records, not %d", s.n, len(s.dst))
	}
	return nil
}
