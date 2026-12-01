package run

import (
	"poc/internal/engine/hash"
	"poc/internal/engine/sortmerge"
	"poc/internal/join"
)

// sm returns the run's sort_merge Store: the run's own, or, of a hash run,
// the one it fell back to.
func sm(r *Run) *sortmerge.Store {
	if h, ok := r.store.(*hash.Store); ok {
		return h.FallenBack()
	}
	return r.store.(*sortmerge.Store)
}

// joinOptions returns the options of the join of a Classify of the run, as
// its Store sets them.
func (r *Run) joinOptions(filter join.Filter, totals [2]uint64) join.Options {
	return sm(r).JoinOptions(filter, totals)
}
