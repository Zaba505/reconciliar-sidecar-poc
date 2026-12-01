package run

import (
	"poc/internal/engine/sortmerge"
	"poc/internal/join"
)

// sm returns the run's Store: sort_merge's, the algorithm of every run
// until CreateRun names one (#25).
func sm(r *Run) *sortmerge.Store { return r.store.(*sortmerge.Store) }

// joinOptions returns the options of the join of a Classify of the run, as
// its Store sets them.
func (r *Run) joinOptions(filter join.Filter, totals [2]uint64) join.Options {
	return sm(r).JoinOptions(filter, totals)
}
