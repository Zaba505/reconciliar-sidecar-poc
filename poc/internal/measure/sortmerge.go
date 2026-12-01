package measure

import (
	"context"
	"sync/atomic"
	"time"

	"poc/internal/metrics"
)

// SortMerge keeps a sort_merge run's diagnostics (docs/proposal/v2/metrics.md,
// Diagnostics): what sorting its blocks, merging them at each spill, and
// merging its files at Seal took, and how each Classify planned its workers.
// It records each in its metric as it happens, once per block, spill, Seal
// or Classify, and adds the times up for the SealReport. Its methods are
// safe for concurrent use. It is the run's buffer's Observer.
type SortMerge struct {
	inst  *metrics.Instruments
	attrs metrics.Run

	sortNanos     atomic.Int64 // every block's sort
	sealSortNanos atomic.Int64 // the blocks Seal sorted
	spillNanos    atomic.Int64 // every spill's merge
}

// SortMerge returns the run's sort_merge diagnostics.
func (r *Recorder) SortMerge() *SortMerge { return &r.sortMerge }

// Sorted records one block's sort of records records, which took d: in
// phase seal if bySeal, else in phase ingest.
func (s *SortMerge) Sorted(bySeal bool, records int, d time.Duration) {
	phase := metrics.PhaseIngest
	if bySeal {
		phase = metrics.PhaseSeal
		s.sealSortNanos.Add(int64(d))
	}
	s.sortNanos.Add(int64(d))
	s.inst.BlockSorted(context.Background(), s.attrs, phase, d)
}

// SpillMerged records one spill's merge, which took d.
func (s *SortMerge) SpillMerged(d time.Duration) {
	s.spillNanos.Add(int64(d))
	s.inst.SpillMerged(context.Background(), s.attrs, d)
}

// SealMerges records the merges of run files a Seal considered: merged,
// those it wrote, and, if skipped, one it left undone for want of memory,
// after which it considers no more.
func (s *SortMerge) SealMerges(ctx context.Context, merged int, skipped bool) {
	s.inst.SealMerges(ctx, s.attrs, merged, skippedCount(skipped))
}

// JoinPlanned records the workers a Classify planned, and what kept them
// below the parallelism it wanted: none, match, tasks or read_buffer.
func (s *SortMerge) JoinPlanned(ctx context.Context, workers int, limit string) {
	s.inst.JoinPlanned(ctx, s.attrs, workers, limit)
}

// SealDiagnostics returns the SealReport's sort_merge diagnostics, once the
// run is sealed: the time its blocks' sorts took, all of them and those
// Seal did; the time its spills' merges took; and the merges of run files
// the Seal that sealed it wrote, merged, and left undone, skipped.
func (s *SortMerge) SealDiagnostics(merged int, skipped bool) map[string]float64 {
	return map[string]float64{
		"sort_merge.sort_seconds":        time.Duration(s.sortNanos.Load()).Seconds(),
		"sort_merge.seal_sort_seconds":   time.Duration(s.sealSortNanos.Load()).Seconds(),
		"sort_merge.spill_merge_seconds": time.Duration(s.spillNanos.Load()).Seconds(),
		"sort_merge.seal_merges":         float64(merged),
		"sort_merge.seal_merges_skipped": float64(skippedCount(skipped)),
	}
}

func skippedCount(skipped bool) int {
	if skipped {
		return 1
	}
	return 0
}
