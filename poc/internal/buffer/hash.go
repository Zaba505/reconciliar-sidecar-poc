package buffer

import (
	"fmt"
	"slices"
	"sort"
	"unsafe"

	"poc/internal/mem"
	"poc/internal/record"
	"poc/internal/spill"
)

// A buffer made by NewUnsorted keeps its records as hash does
// (docs/proposal/v2/hash.md, Ingest): each block holds the records of one
// side, and is never sorted. SpillUnsorted writes the blocks of one side as
// an unsorted file of that side, the records as they are, in the stretches
// their Append sections filled. If the run falls back to sort_merge,
// ToSorted sorts the blocks in memory as sort_merge would have and hands
// back the unsorted files, which the run converts at Seal; from then on the
// buffer is sort_merge's, and Spill writes sorted runs.

// NewUnsorted returns an empty Buffer that keeps its blocks unsorted, one
// side each, as NewObserved returns a sorted one. obs is told of the sorts
// once ToSorted makes it sorted.
func NewUnsorted(pool mem.Reserver, obs Observer) *Buffer {
	b := NewObserved(pool, obs)
	b.unsorted = true
	return b
}

// UnsortedFile is an unsorted file the buffer wrote, and the ids of the
// blocks it holds, in the order the file holds them.
type UnsortedFile struct {
	File *spill.Unsorted
	IDs  []uint64
}

// mem returns the memory the buffer reserves for f while it keeps it.
func (f UnsortedFile) mem() int64 { return f.File.Mem() + int64(cap(f.IDs))*8 }

// UnsortedWriteFunc writes blocks blocks of side, holding raw bytes of
// records in stretches stretches, as a new unsorted file, which fill fills,
// and returns it.
type UnsortedWriteFunc func(side record.Side, raw int64, blocks, stretches int, fill func(w *spill.UnsortedWriter) error) (*spill.Unsorted, error)

// Unsorted reports whether the buffer keeps its blocks unsorted.
func (b *Buffer) Unsorted() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.unsorted
}

// InMemory returns the bytes of records each side holds in the buffer's
// blocks.
func (b *Buffer) InMemory() [2]int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	b.lmu.Lock()
	defer b.lmu.Unlock()
	return b.inMemory()
}

// inMemory is InMemory, with b.mu and b.lmu held.
func (b *Buffer) inMemory() [2]int64 {
	var n [2]int64
	for _, list := range [][]*block{b.open, b.full} {
		for _, blk := range list {
			if blk.ne > 0 {
				n[blk.side] += int64(blk.n)
			}
		}
	}
	return n
}

// UnsortedSpillSize returns the memory SpillUnsorted would release now,
// writing the side with more bytes of records in memory: that side's
// blocks', unless a Join reads them or the buffer is freed. Of a sorted
// buffer it is SpillSize.
func (b *Buffer) UnsortedSpillSize() int64 {
	b.mu.RLock()
	if !b.unsorted {
		b.mu.RUnlock()
		return b.SpillSize()
	}
	defer b.mu.RUnlock()
	if b.pins > 0 || b.freed {
		return 0
	}
	b.lmu.Lock()
	defer b.lmu.Unlock()
	held := b.inMemory()
	side := record.Left
	if held[record.Right] > held[record.Left] {
		side = record.Right
	}
	var n int64
	for _, list := range [][]*block{b.open, b.full} {
		for _, blk := range list {
			if blk.ne > 0 && blk.side == side {
				n += blk.reserved()
			}
		}
	}
	return n
}

// SpillUnsorted writes every block of one side, which pick picks from the
// bytes of records each side holds in memory, as one new unsorted file,
// which write writes, and gives back the blocks, keeping the file's memory
// from their reservation. If pick returns false, or the side holds nothing,
// nothing is written. While write runs, Appends go on into new blocks. If
// write fails, the records stay in memory. A pinned, freed or sorted
// buffer isn't spilled.
func (b *Buffer) SpillUnsorted(pick func(held [2]int64) (record.Side, bool), write UnsortedWriteFunc) error {
	b.spillMu.Lock()
	defer b.spillMu.Unlock()

	b.mu.Lock()
	if b.pins > 0 || b.freed || !b.unsorted {
		b.mu.Unlock()
		return nil
	}
	b.lmu.Lock()
	side, ok := pick(b.inMemory())
	var blocks []*block
	if ok {
		take := func(list []*block) []*block {
			return slices.DeleteFunc(list, func(blk *block) bool {
				if blk.ne > 0 && blk.side == side {
					blocks = append(blocks, blk)
					return true
				}
				return false
			})
		}
		b.open = take(b.open)
		b.full = take(b.full)
	}
	b.lmu.Unlock()
	b.mu.Unlock()
	if len(blocks) == 0 {
		return nil
	}
	slices.SortFunc(blocks, func(x, y *block) int { return cmpID(x.id, y.id) })

	var raw int64
	stretches := 0
	ids := make([]uint64, len(blocks))
	for i, blk := range blocks {
		ids[i] = blk.id
		raw += int64(blk.n)
		eachStretch(blk, func(uint32, int, []entry) { stretches++ })
	}
	f, err := write(side, raw, len(blocks), stretches, func(w *spill.UnsortedWriter) error {
		for _, blk := range blocks {
			w.Block()
			eachStretch(blk, func(ticket uint32, bytes int, ents []entry) {
				w.Stretch(ticket, bytes)
				for i := len(ents) - 1; i >= 0; i-- {
					off := int(ents[i].off)
					n, _ := record.Size(blk.buf[off:])
					w.Add(blk.buf[off : off+n])
				}
			})
		}
		return nil
	})
	if err != nil {
		b.mu.Lock()
		b.lmu.Lock()
		b.full = append(blocks, b.full...)
		b.lmu.Unlock()
		b.mu.Unlock()
		return err
	}
	uf := UnsortedFile{File: f, IDs: ids}
	b.mu.Lock()
	b.ufiles = append(b.ufiles, uf)
	b.umeta += uf.mem()
	b.mu.Unlock()
	// The file's memory is kept from the blocks' reservations: from as many
	// as it takes, since a file of many blocks may take more than one.
	keep := uf.mem()
	for _, blk := range blocks {
		if keep == 0 {
			b.drop(blk)
			continue
		}
		k := min(keep, blk.reserved())
		keep -= k
		b.pool.Release(blk.reserved() - k)
		blk.buf = nil
	}
	return nil
}

func cmpID(x, y uint64) int {
	switch {
	case x < y:
		return -1
	case x > y:
		return 1
	}
	return 0
}

// eachStretch calls fn with each stretch of an unsorted block, in the
// order its records were written: the ticket of the Append section that
// wrote it, its bytes of records, and its entries, the last record's
// first, as the block keeps them.
func eachStretch(blk *block, fn func(ticket uint32, bytes int, ents []entry)) {
	ents := blk.ents()
	for i := len(ents) - 1; i >= 0; {
		t := ents[i].ticket
		j, bytes := i, 0
		for ; j >= 0 && ents[j].ticket == t; j-- {
			n, _ := record.Size(blk.buf[ents[j].off:])
			bytes += n
		}
		fn(t, bytes, ents[j+1:i+1])
		i = j
	}
}

// UnsortedFiles returns the unsorted files the buffer wrote, in the order
// it wrote them.
func (b *Buffer) UnsortedFiles() []UnsortedFile {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return slices.Clone(b.ufiles)
}

// ToSorted makes the buffer sort_merge's, once a spill in progress ends,
// when its run falls back (docs/proposal/v2/hash.md, How hash falls back):
// it sorts every full block as sort_merge would have sorted it, telling the
// observer the sorts were Seal's if bySeal, and from then on Append sorts
// each block it fills and Spill writes sorted runs. It returns the unsorted
// files the buffer wrote, in the order it wrote them, whose memory, each
// file's Mem, the caller takes over: the buffer releases the rest of what
// it reserved for them. It returns nil if the buffer was sorted already.
func (b *Buffer) ToSorted(bySeal bool) []*spill.Unsorted {
	b.spillMu.Lock()
	defer b.spillMu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.unsorted || b.freed {
		return nil
	}
	b.unsorted = false
	b.lmu.Lock()
	for _, blk := range b.full {
		b.sort(blk, bySeal)
	}
	b.lmu.Unlock()
	files := make([]*spill.Unsorted, len(b.ufiles))
	for i, f := range b.ufiles {
		files[i] = f.File
		b.pool.Release(f.mem() - f.File.Mem())
	}
	b.ufiles, b.umeta = nil, 0
	return files
}

// BlockInfo is one of a side's blocks, wherever it is.
type BlockInfo struct {
	ID  uint64
	Raw int64 // bytes of its records
	// File is the index of the unsorted file that holds it, among
	// UnsortedFiles, or -1 if it is in memory.
	File int
}

// SideBlocks returns the blocks of side, wherever they are: those of its
// unsorted files, in the order the files were written and each file holds
// them, then those in memory, in the order they were made.
func (b *Buffer) SideBlocks(side record.Side) []BlockInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []BlockInfo
	for i, f := range b.ufiles {
		if f.File.Side != side {
			continue
		}
		for j, fb := range f.File.Blocks {
			out = append(out, BlockInfo{ID: f.IDs[j], Raw: fb.Raw, File: i})
		}
	}
	b.lmu.Lock()
	defer b.lmu.Unlock()
	var held []BlockInfo
	for _, list := range [][]*block{b.full, b.open} {
		for _, blk := range list {
			if blk.ne > 0 && blk.side == side {
				held = append(held, BlockInfo{ID: blk.id, Raw: int64(blk.n), File: -1})
			}
		}
	}
	slices.SortFunc(held, func(x, y BlockInfo) int { return cmpID(x.ID, y.ID) })
	return append(out, held...)
}

// Records are records of one side, in unsorted blocks, numbered from 0:
// block by block, in order of the blocks' ids, and in each block in the
// order they were written. A block keeps its id when it is spilled and read
// back, so the numbering is the same wherever the blocks are. They are what
// the table of a hash join reads its build side through (internal/
// hashtable's Build), and what its probe pass streams. They are safe for
// concurrent reads.
type Records struct {
	b      *Buffer
	blocks []*block
	start  []uint32 // the number of each block's first record
	n      uint32
	read   []*block // the blocks ReadBack read, which Release releases
}

// Records returns the records of side in the snapshot's blocks, of a buffer
// that keeps them unsorted. ReadBack adds more.
func (s *Snapshot) Records(b *Buffer, side record.Side) *Records {
	r := &Records{b: b}
	for _, blk := range s.blocks {
		if blk.side == side && blk.ne > 0 {
			r.blocks = append(r.blocks, blk)
		}
	}
	r.number()
	return r
}

// number orders the blocks by id and numbers their records.
func (r *Records) number() {
	slices.SortFunc(r.blocks, func(x, y *block) int { return cmpID(x.id, y.id) })
	r.start, r.n = r.start[:0], 0
	for _, blk := range r.blocks {
		r.start = append(r.start, r.n)
		r.n += uint32(blk.ne)
	}
}

// Len returns the number of records.
func (r *Records) Len() int { return int(r.n) }

// Blocks returns the number of blocks they are in.
func (r *Records) Blocks() int { return len(r.blocks) }

// Bytes returns what their blocks take from the pool.
func (r *Records) Bytes() int64 {
	var n int64
	for _, blk := range r.blocks {
		n += blk.reserved()
	}
	return n
}

// at returns the block of record rec, and its entry.
func (r *Records) at(rec uint32) (*block, entry, int) {
	i := sort.Search(len(r.start), func(k int) bool { return r.start[k] > rec }) - 1
	blk := r.blocks[i]
	k := int(rec - r.start[i])
	return blk, blk.ents()[blk.ne-1-k], k
}

// Key returns the key of record rec.
func (r *Records) Key(rec uint32) []byte {
	blk, e, _ := r.at(rec)
	_, key := record.SideKey(blk.buf[e.off:])
	return key
}

// Order returns record rec's place in ingest order: its Append section's
// ticket, then its place in the block, which holds every record of the
// section's stretch.
func (r *Records) Order(rec uint32) uint64 {
	_, e, k := r.at(rec)
	return uint64(e.ticket)<<32 | uint64(k)
}

// Each calls fn with each record, in order: its number, its key's hash, its
// key and its value, which alias the block. It stops at the first error fn
// returns, which it returns.
func (r *Records) Each(fn func(rec uint32, hash uint64, key, value []byte) error) error {
	for i, blk := range r.blocks {
		ents := blk.ents()
		for k := range blk.ne {
			e := ents[blk.ne-1-k]
			h, _, key, value := record.Decode(blk.buf[e.off:])
			if err := fn(r.start[i]+uint32(k), h, key, value); err != nil {
				return err
			}
		}
	}
	return nil
}

// Value returns the value of record rec.
func (r *Records) Value(rec uint32) []byte {
	blk, e, _ := r.at(rec)
	_, _, _, value := record.Decode(blk.buf[e.off:])
	return value
}

// ReadBack reads every block of f, an unsorted file of the records' side,
// back through rd into blocks reserved from the pool, as Append would have
// filled them, each with the id it had before it was spilled, and adds
// their records to r, numbering them all again. It fails with the error of
// a reservation or of a read, and then r is as it was. Release gives the
// blocks back.
func (r *Records) ReadBack(rd *spill.UnsortedReader, f UnsortedFile) error {
	b, file := r.b, f.File
	if len(f.IDs) != len(file.Blocks) {
		return fmt.Errorf("unsorted file %s holds %d blocks and names %d", file.Path, len(file.Blocks), len(f.IDs))
	}
	var got []*block
	for i, fb := range file.Blocks {
		if fb.Records == 0 {
			continue
		}
		blk, err := b.readBlock(rd, file, i)
		if err != nil {
			for _, g := range got {
				b.drop(g)
			}
			return err
		}
		blk.side = file.Side
		blk.id = f.IDs[i]
		got = append(got, blk)
	}
	r.blocks = append(r.blocks, got...)
	r.read = append(r.read, got...)
	r.number()
	return nil
}

// Release gives back the blocks ReadBack read.
func (r *Records) Release() {
	read := make(map[*block]bool, len(r.read))
	for _, blk := range r.read {
		read[blk] = true
	}
	r.blocks = slices.DeleteFunc(r.blocks, func(blk *block) bool { return read[blk] })
	for _, blk := range r.read {
		r.b.drop(blk)
	}
	r.read = nil
	r.number()
}

// EachInBlock calls fn with each record of the snapshot's block id, of a
// buffer that keeps its blocks unsorted, in the order they were written:
// its key's hash, its key and its value, which alias the block, and its
// place in ingest order, its Append stretch's ticket and its place in the
// block. It reports false if the snapshot holds no block id in memory. It
// stops at the first error fn returns, which it returns.
func (s *Snapshot) EachInBlock(id uint64, fn func(hash uint64, key, value []byte, ticket, place uint32) error) (bool, error) {
	for _, blk := range s.blocks {
		if blk.id != id {
			continue
		}
		ents := blk.ents()
		for k := range blk.ne {
			e := ents[blk.ne-1-k]
			h, _, key, value := record.Decode(blk.buf[e.off:])
			if err := fn(h, key, value, e.ticket, uint32(k)); err != nil {
				return true, err
			}
		}
		return true, nil
	}
	return false, nil
}

// readBlock reads block i of file back, through rd, into a block reserved
// from the pool, its records at the front and their entries, unsorted, at
// the back, as Append fills a block.
func (b *Buffer) readBlock(rd *spill.UnsortedReader, file *spill.Unsorted, i int) (*block, error) {
	fb := file.Blocks[i]
	need := fb.Raw + int64(fb.Records)*int64(entrySize)
	if need > 1<<32-1 {
		return nil, fmt.Errorf("unsorted file %s holds a block of %d bytes, more than a block of memory holds", file.Path, need)
	}
	blk, err := b.newBlock(max(b.blockSize, int(need+15)&^15))
	if err != nil {
		return nil, err
	}
	err = rd.ReadBlock(i, blk.buf[:fb.Raw], func(ticket uint32, recs []byte) error {
		for len(recs) > 0 {
			h, ok := record.ParseHeader(recs)
			if !ok || h.Size() > len(recs) {
				return fmt.Errorf("a stretch that ends inside a record")
			}
			if blk.ne == fb.Records {
				return fmt.Errorf("more than its %d records", fb.Records)
			}
			top := len(blk.buf) - blk.ne*entrySize
			*(*entry)(unsafe.Pointer(&blk.buf[top-entrySize])) = entry{hash: h.Hash, off: uint32(blk.n), ticket: ticket}
			blk.n += h.Size()
			blk.ne++
			recs = recs[h.Size():]
		}
		return nil
	})
	if err == nil && blk.ne != fb.Records {
		err = fmt.Errorf("unsorted file %s holds %d records in block %d, not %d", file.Path, blk.ne, i, fb.Records)
	}
	if err != nil {
		b.drop(blk)
		return nil, err
	}
	return blk, nil
}
