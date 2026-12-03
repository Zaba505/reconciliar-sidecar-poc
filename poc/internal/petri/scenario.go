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

// Story is the scenario the README shows: one run, from CreateRun to
// DeleteRun. It ingests two batches and seals; its Classify's arenas
// empty the pool, which spills the run before it is pinned, so the
// Classify reads it from files; two workers send through one sender while
// the client's window holds them back; and the run is deleted.
var Story = Scenario{
	Variant: "fail",
	Steps: []Step{
		{"create", "CreateRun: the run is OPEN."},
		{"open_stream", "The client opens an Ingest stream."},
		{"batch_first", "The first batch reserves a block from the pool."},
		{"batch", "The second batch reserves another. The pool has one block left."},
		{"commit", "The client closes the stream, which commits its batches."},
		{"seal", "SealRun: the run is read-only. Its blocks stay in memory."},
		{"classify", "The client calls Classify."},
		{"reserve_arena", "The Classify reserves its workers' arenas, before it pins the run: the pool is empty."},
		{"spill", "The pool is empty and the run isn't pinned, so the pool spills it: its two blocks go to one file, and back to the pool."},
		{"pin_files", "The Classify pins the run, which is in files, so it needs read buffers."},
		{"reserve_read", "It reserves the read buffers."},
		{"reserve_merge", "It reserves the loser trees, the pool's last block, and hands out the plan's two tasks."},
		{"take", "A worker takes the first task."},
		{"take", "The second worker takes the second."},
		{"merged", "The first worker's batch is full: it waits for the sender."},
		{"merged", "So does the second's."},
		{"send", "The single sender takes one batch, and the client's window closes."},
		{"sent", "The send returns and frees its worker. The batch waits, unread."},
		{"read", "Until the client reads it, the other worker is held back. Now it does, and the window opens."},
		{"send", "The sender takes the second batch."},
		{"sent", "The send returns."},
		{"read", "The client reads it."},
		{"finish", "Every task is done and read: the Classify's stream ends OK."},
		{"release", "The Classify gives its arenas back to the pool."},
		{"release", "Then its read buffers."},
		{"release", "Then its loser trees."},
		{"ended", "The Classify has ended: the run is SEALED again."},
		{"delete_sealed", "DeleteRun."},
		{"drop_files", "The run's file is removed with its directory."},
		{"gone", "The run is gone. The pool holds all three blocks again."},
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
