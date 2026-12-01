package buffer

import (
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
		blk, err := b.readBlock(r, file, i)
		if err != nil {
			return err
		}
		got = append(got, blk)
		blk.base = uint64(ord) << 32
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
