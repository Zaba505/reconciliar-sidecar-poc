package buffer

import (
	"fmt"
	"unsafe"

	"poc/internal/record"
	"poc/internal/spill"
)

// ReadUnsorted reads every block of file back, through r, into blocks of
// its own, as Append would have filled them: the same records, each
// block's in the order they were written, with the tickets of their
// stretches. It sorts each, as Append sorts a full block, and keeps them
// for the next spill, which writes them as a converted run, ahead of every
// file but the converted runs before it. ord orders file's records among
// those of the other unsorted files of a converted run: the unsorted files
// of a run are converted in the order they were written, which ord must
// follow.
//
// It reserves the blocks from the pool, as Append does, which may spill
// this buffer, or another, and fails with the error of the reservation, or
// of a read. Until file is read whole, its blocks can't be spilled: a
// converted run holds whole unsorted files, because the records of an
// unsorted file's blocks are in ingest order by their tickets only, and a
// merge orders a key's records in two files by the files' places. If it
// fails, it drops the blocks it read, and file still holds their records.
func (b *Buffer) ReadUnsorted(r *spill.UnsortedReader, file *spill.Unsorted, ord uint32) error {
	var got []*block
	defer func() {
		for _, blk := range got {
			b.drop(blk)
		}
	}()
	for i, fb := range file.Blocks {
		if fb.Records == 0 {
			continue
		}
		need := fb.Raw + int64(fb.Records)*int64(entrySize)
		if need > 1<<32-1 {
			return fmt.Errorf("unsorted file %s holds a block of %d bytes, more than a block of memory holds", file.Path, need)
		}
		blk, err := b.newBlock(max(b.blockSize, int(need+15)&^15))
		if err != nil {
			return err
		}
		got = append(got, blk)
		blk.base = uint64(ord) << 32
		err = r.ReadBlock(i, blk.buf[:fb.Raw], func(ticket uint32, recs []byte) error {
			for len(recs) > 0 {
				h, ok := record.ParseHeader(recs)
				if !ok || h.Size() > len(recs) {
					return fmt.Errorf("a stretch that ends inside a record")
				}
				if blk.ne == fb.Records {
					return fmt.Errorf("more than its %d records", fb.Records)
				}
				// The records are in place, at the front of the block: only
				// their entries are added, from its back.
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
			return err
		}
		b.sort(blk, true)
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.freed {
		return ErrFreed
	}
	b.lmu.Lock()
	b.conv = append(b.conv, got...)
	b.lmu.Unlock()
	got = nil
	return nil
}
