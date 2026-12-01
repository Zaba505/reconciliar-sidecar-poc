package spill

import (
	"fmt"
	"math/bits"
	"time"

	"github.com/z5labs/humus"
)

// The directions of a read or write call, the first index of IO's arrays.
const (
	Read  = 0
	Write = 1
)

// IOSizes is the number of size classes a read or write call is counted
// in: log2 classes from 4 KiB to 1 MiB and above. Class 0 is every call
// below 8 KiB, class i a call of 4 KiB<<i bytes up to twice that, and the
// last every call of 1 MiB and more.
const IOSizes = 9

// IOSize returns the size class of a call of n bytes.
func IOSize(n int) int { return min(max(bits.Len(uint(n))-13, 0), IOSizes-1) }

// The patterns of a call, the last index of IO.Ops.
const (
	Random     = 0
	Sequential = 1
)

// The stages of the bytes a codec encodes, and its operations: the
// innermost indexes of IO.CodecBytes and IO.CodecNanos.
const (
	CodecIn  = 0 // a block's records
	CodecOut = 1 // what the block stores, or would store: its encoding if that saves enough, else its records
	Encode   = 0
	Decode   = 1
)

// FSOp is a file operation, which costs a round trip to the file server on
// NFS.
type FSOp int

const (
	FSCreate FSOp = iota
	FSOpen
	FSRemove
	FSTruncate
	FSOps // the number of FSOps
)

// IO is plain counters of the calls one file or one task made: the bytes,
// calls and time of its reads and writes, by direction, size class and
// pattern, its file operations, and what its blocks' codecs did. A call is
// sequential when it begins where the last call of its reader or writer
// ended, or, its first, at the start of the file. Bytes are those a call asked for: reads go through
// the page cache, so the device may have served fewer. IO is not safe for
// concurrent use; whoever owns it hands it to an IOSink once the file is
// closed or the task is done.
type IO struct {
	Bytes   [2]uint64
	Ops     [2][IOSizes][2]uint64 // by direction, size class and pattern
	Nanos   [2][IOSizes]int64     // inside the calls, by direction and size class
	FS      [FSOps]uint64
	FSNanos [FSOps]int64
	// What codecs did, by codec (s2, zstd: the Codec less one), by whether
	// it was a Trial's (0 the file's codec, 1 a trial's), and by stage
	// (CodecIn, CodecOut) or operation (Encode, Decode): the bytes of the
	// blocks encoded, and the time encoding and decoding them.
	CodecBytes [2][2][2]uint64
	CodecNanos [2][2][2]int64
}

// IOSink takes counts of IO, each time a file is closed and each time a
// task is done. It must be safe for concurrent use.
type IOSink interface {
	AddIO(*IO)
}

// call counts one read or write call of n bytes, which took d.
func (c *IO) call(dir, n int, sequential bool, d time.Duration) {
	if c == nil {
		return
	}
	size, pattern := IOSize(n), Random
	if sequential {
		pattern = Sequential
	}
	c.Bytes[dir] += uint64(n)
	c.Ops[dir][size][pattern]++
	c.Nanos[dir][size] += int64(d)
}

// fs counts one file operation, which took d.
func (c *IO) fs(op FSOp, d time.Duration) {
	if c == nil {
		return
	}
	c.FS[op]++
	c.FSNanos[op] += int64(d)
}

// encoded counts one block of in bytes of records that codec encoded, in
// d, for a file or, if trial, for a Trial; out is what the block stores,
// or would.
func (c *IO) encoded(codec Codec, trial bool, in, out int, d time.Duration) {
	i, t := int(codec)-1, b2i(trial)
	c.CodecBytes[i][t][CodecIn] += uint64(in)
	c.CodecBytes[i][t][CodecOut] += uint64(out)
	c.CodecNanos[i][t][Encode] += int64(d)
}

// decoded counts one block codec decoded, in d. c may be nil.
func (c *IO) decoded(codec Codec, d time.Duration) {
	if c == nil {
		return
	}
	c.CodecNanos[int(codec)-1][0][Decode] += int64(d)
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Merge adds o's counts to c's.
func (c *IO) Merge(o *IO) {
	for dir := range c.Bytes {
		c.Bytes[dir] += o.Bytes[dir]
		for s := range IOSizes {
			c.Ops[dir][s][Random] += o.Ops[dir][s][Random]
			c.Ops[dir][s][Sequential] += o.Ops[dir][s][Sequential]
			c.Nanos[dir][s] += o.Nanos[dir][s]
		}
	}
	for op := range FSOps {
		c.FS[op] += o.FS[op]
		c.FSNanos[op] += o.FSNanos[op]
	}
	for i := range c.CodecBytes {
		for t := range c.CodecBytes[i] {
			for k := range c.CodecBytes[i][t] {
				c.CodecBytes[i][t][k] += o.CodecBytes[i][t][k]
				c.CodecNanos[i][t][k] += o.CodecNanos[i][t][k]
			}
		}
	}
}

// IsZero reports whether c counted nothing.
func (c *IO) IsZero() bool { return *c == IO{} }

// Calls returns the read or write calls c counted, all of them and the
// sequential ones, and the time inside them.
func (c *IO) Calls(dir int) (ops, sequential uint64, d time.Duration) {
	for s := range IOSizes {
		ops += c.Ops[dir][s][Random] + c.Ops[dir][s][Sequential]
		sequential += c.Ops[dir][s][Sequential]
		d += time.Duration(c.Nanos[dir][s])
	}
	return ops, sequential, d
}

// Flush hands c to sink, if it counted anything, and starts it over.
func (c *IO) Flush(sink IOSink) {
	if sink != nil && !c.IsZero() {
		sink.AddIO(c)
	}
	*c = IO{}
}

// Remove removes the file at path, counting the call in c, which may be
// nil.
func Remove(fsys humus.FS, path string, c *IO) error {
	start := time.Now()
	err := fsys.Remove(path)
	c.fs(FSRemove, time.Since(start))
	if err != nil {
		return fmt.Errorf("remove run file: %w", err)
	}
	return nil
}
