package petri

import (
	"fmt"
	"slices"
)

// Step is one firing of a Scenario: a transition of the net, by id, and a
// note on what it shows.
type Step struct {
	ID   string
	Note string
}

// Scenario is a run of the net that docs/petri-net.svg plays, firing from
// the initial marking of its Variant.
type Scenario struct {
	Variant string
	Steps   []Step
}

// Story is the scenario the README shows: runs A and B ingest until the
// pool is full and A spills; both seal; A's Classify runs two workers
// through one sender while the client's window holds them back; and both
// runs are deleted.
var Story = Scenario{
	Variant: "fail",
	Steps: []Step{
		{"A.create", "CreateRun: run A is OPEN."},
		{"A.open_stream", "The client opens an Ingest stream on A."},
		{"A.batch_first", "A's first batch reserves a block from the pool."},
		{"A.batch", "A's second batch reserves another."},
		{"A.commit", "The client closes A's stream, which commits its batches."},
		{"B.create", "CreateRun: run B is OPEN."},
		{"B.open_stream", "The client opens an Ingest stream on B."},
		{"B.batch_first", "B's first batch reserves a block."},
		{"B.batch", "B's second batch takes the pool's last block: the pool is full."},
		{"A.spill_2", "Nothing more fits until something spills: A's two blocks go to one file, and back to the pool."},
		{"B.commit", "The client closes B's stream."},
		{"A.seal_files", "SealRun on A, which spilled and holds nothing in memory."},
		{"B.seal_mem", "SealRun on B, which never spilled: its blocks stay in memory."},
		{"A.classify", "The client calls Classify on A."},
		{"A.reserve_arena", "A's Classify reserves its workers' arenas."},
		{"A.pin_files", "It pins A, which is in files, so it needs read buffers."},
		{"A.reserve_read", "It reserves the read buffers: the pool is empty again."},
		{"B.spill_2", "The loser trees don't fit: the pool spills B, which is sealed and not pinned."},
		{"A.reserve_merge", "It reserves the loser trees, and hands out the plan's two tasks."},
		{"A.take", "A worker takes the first task."},
		{"A.take", "The second worker takes the second."},
		{"A.merged", "The first worker's batch is full: it waits for the sender."},
		{"A.merged", "So does the second's."},
		{"A.send", "The single sender takes one batch, and the client's window closes."},
		{"A.sent", "The send returns and frees its worker. The batch waits, unread."},
		{"A.read", "Until the client reads it, the other worker is held back. Now it does, and the window opens."},
		{"A.send", "The sender takes the second batch."},
		{"A.sent", "The send returns."},
		{"A.read", "The client reads it."},
		{"A.finish", "Every task is done and read: the Classify's stream ends OK."},
		{"A.release", "The Classify gives its arenas back to the pool."},
		{"A.release", "Then its read buffers."},
		{"A.release", "Then its loser trees."},
		{"A.ended", "The Classify has ended: A is SEALED again."},
		{"A.delete_sealed", "DeleteRun on A."},
		{"A.drop_files", "A's file is removed with its directory."},
		{"A.gone", "Run A is gone."},
		{"B.delete_sealed", "DeleteRun on B."},
		{"B.drop_files", "B's file is removed with its directory."},
		{"B.gone", "Run B is gone. The pool holds all four blocks again."},
	},
}

// Play fires the steps in order from n's initial marking. It returns the
// marking before each step followed by the one after the last, and the
// index in n.Transitions of each step's transition. It fails at the first
// step that names no transition of n, or one that n can't fire.
func (n *Net) Play(steps []Step) ([]Marking, []int, error) {
	m := n.Initial
	marks := []Marking{m}
	var ts []int
	for i, s := range steps {
		t := slices.IndexFunc(n.Transitions, func(a Arcs) bool { return a.ID == s.ID })
		if t < 0 {
			return nil, nil, fmt.Errorf("petri: step %d: no transition %s", i+1, s.ID)
		}
		if !n.Enabled(m, t) {
			return nil, nil, fmt.Errorf("petri: step %d: %s can't fire", i+1, s.ID)
		}
		var err error
		if m, err = n.Fire(m, t); err != nil {
			return nil, nil, fmt.Errorf("petri: step %d: %w", i+1, err)
		}
		marks = append(marks, m)
		ts = append(ts, t)
	}
	return marks, ts, nil
}
