package join

import (
	"context"
	"iter"
	"sync"
	"time"

	vennv1 "poc/gen/venn/v1"
	"poc/internal/measure"
	"poc/internal/mem"
	"poc/internal/record"
)

// The emitter and the sender are shared with join algorithms other than
// sort_merge's merge, which produce results without a merge: hash's
// Classify (internal/engine/hash) streams the larger side of a run past a
// table of the smaller, and then emits the table. RunTasks runs such an
// algorithm's tasks on workers, each with an Emitter, and sends their
// batches as Run sends its workers', so that the results' totals, the
// batches and their memory are counted alike whichever algorithm produced
// them (docs/proposal/v2/engine.md, rule 5).

// Emitter batches one worker's results, as a worker of Run batches them,
// and hands the batches to RunTasks's sender. Every byte it holds is
// reserved from the pool RunTasks was given. It is not safe for concurrent
// use: each worker has its own.
type Emitter struct {
	e *emitter
}

// OneSided emits a one-sided result of side, of key and value, counting it
// in the results' totals before the filter. If the filter keeps it and
// alias is false, key and value are copied into the emitter's arena; if
// alias is true they are used as they are, and must stay valid until
// RunTasks returns.
func (em *Emitter) OneSided(side record.Side, key, value []byte, alias bool) error {
	e := em.e
	if !e.f.OneSided(side) {
		e.skip(side, len(value))
		return nil
	}
	e.res.OneSided(side, 1, uint64(len(value)))
	if !alias {
		// Sent first if the result won't fit, so that the copies aren't in
		// chunks the send gives back; and active while it is built, so that
		// a send that frees memory to build it keeps them.
		if err := e.room(oneSidedBytes(key, value)); err != nil {
			return err
		}
		e.active, e.gfirst = true, max(e.lastChunk(), 0)
		k, err := e.alloc(len(key))
		if err == nil {
			copy(k, key)
			var v []byte
			if v, err = e.alloc(len(value)); err == nil {
				copy(v, value)
				err = em.oneSided(side, k, v)
			}
		}
		e.active = false
		if err != nil {
			return err
		}
	} else if err := em.oneSided(side, key, value); err != nil {
		return err
	}
	if e.full() {
		return e.flush()
	}
	return nil
}

// oneSidedBytes is the encoded size of a one-sided result of key and value.
func oneSidedBytes(key, value []byte) int64 {
	return bytesField(int(bytesField(int(optField(len(key)) + optField(len(value))))))
}

// oneSided adds a one-sided result of side to the batch.
func (em *Emitter) oneSided(side record.Side, key, value []byte) error {
	e := em.e
	return e.build(oneSidedBytes(key, value), func() (*vennv1.ClassifyResult, error) {
		r, err := e.jr.get(e)
		if err != nil {
			return nil, err
		}
		rec, err := e.rec.get(e)
		if err != nil {
			return nil, err
		}
		rec.Key, rec.Value = key, value
		if side == record.Left {
			w, err := e.lo.get(e)
			if err != nil {
				return nil, err
			}
			w.LeftOnly = rec
			r.Result = w
		} else {
			w, err := e.ro.get(e)
			if err != nil {
				return nil, err
			}
			w.RightOnly = rec
			r.Result = w
		}
		return r, nil
	})
}

// Match emits the Match of key, whose values are left's and right's, in
// that order, counting it in the results' totals before the filter. Its
// key and values are used as they are, and must stay valid until RunTasks
// returns; each sequence is iterated twice. A Match larger than maxMatch
// bytes, encoded, is a *HotKeyError, and nothing of it is counted.
func (em *Emitter) Match(key []byte, left, right iter.Seq[[]byte], maxMatch int64) error {
	e := em.e
	size := bytesField(len(key))
	var n, bytes [2]uint64
	for i, vs := range [2]iter.Seq[[]byte]{left, right} {
		for v := range vs {
			n[i]++
			bytes[i] += uint64(len(v))
			size += bytesField(len(v))
		}
	}
	if size > maxMatch {
		return hotKey(key, n[record.Left], n[record.Right], size, maxMatch)
	}
	e.res.Match(measure.Totals{Records: n[record.Left], ValueBytes: bytes[record.Left]},
		measure.Totals{Records: n[record.Right], ValueBytes: bytes[record.Right]}, uint64(size))
	if !e.f[vennv1.Region_REGION_BOTH] {
		return nil
	}
	wire := bytesField(int(bytesField(int(size))))
	if err := e.room(wire); err != nil {
		return err
	}
	total := int(n[record.Left] + n[record.Right])
	slice := int64(total) * sliceBytes
	if err := e.retry(func() error { return e.reserve(slice) }); err != nil {
		return err
	}
	vals := make([][]byte, 0, total)
	for _, vs := range [2]iter.Seq[[]byte]{left, right} {
		for v := range vs {
			vals = append(vals, v)
		}
	}
	nl := int(n[record.Left])
	err := e.retry(func() error {
		r, err := e.jr.get(e)
		if err != nil {
			return err
		}
		b, err := e.both.get(e)
		if err != nil {
			return err
		}
		m, err := e.match.get(e)
		if err != nil {
			return err
		}
		m.Key, m.Left, m.Right = key, vals[:nl:nl], vals[nl:]
		b.Both = m
		r.Result = b
		return e.push(r, wire)
	})
	if err != nil {
		e.free(slice)
		return err
	}
	e.pending += slice
	if e.full() {
		return e.flush()
	}
	return nil
}

// TaskStats describe a finished RunTasks.
type TaskStats struct {
	Workers, Tasks int
	Batches        int64
	// The results' totals, counted before the filter. Set only when
	// RunTasks returns no error.
	Results measure.Results
}

// TaskFunc runs task task on worker worker, emitting its results through
// e. ctx ends if the Join is cancelled, or an earlier task in order failed.
type TaskFunc func(ctx context.Context, worker, task int, e *Emitter) error

// RunTasks runs tasks tasks, in order, on at most workers workers, each
// with an Emitter of batches of about opts.OutputBatchBytes, and sends the
// batches, one at a time, on the goroutine that called it, as Run does. A
// worker sends its batch at the end of each task, so that the batches of a
// task depend only on what the task emits, not on which worker ran it or
// what it ran before; batches of different tasks interleave.
//
// Of opts it uses Filter, OutputBatchBytes, Workers, Sent and Time, as Run
// does; before each task's Time, it calls after, if not nil, with the
// worker, on the worker's goroutine. The emitters reserve from pool.
//
// It returns context.Cause(ctx) once ctx is done, the error of a failed
// send, or the error of the first task in order that failed, so that it
// doesn't depend on which worker got there first.
func RunTasks(ctx context.Context, pool mem.Reserver, tasks, workers int, opts Options, run TaskFunc, after func(worker int),
	send func(*vennv1.ClassifyResponse) error) (TaskStats, error) {
	begun := time.Now()
	var sending time.Duration
	if opts.Time != nil {
		defer func() { opts.Time(time.Since(begun)-sending, 0) }()
	}
	batch := opts.OutputBatchBytes
	workers = max(min(workers, tasks), 0)
	st := TaskStats{Workers: workers, Tasks: tasks}
	if workers == 0 {
		return st, context.Cause(ctx)
	}
	if err := pool.Reserve(int64(workers) * batch); err != nil {
		return st, err
	}

	sends := make(chan sendRequest)
	sched := newSchedule(ctx, tasks)
	var resMu sync.Mutex
	var res measure.Results
	ems := make([]*Emitter, workers)
	var wg sync.WaitGroup
	for i := range ems {
		em := &Emitter{e: newEmitter(pool, opts.Filter, batch, sends, batch)}
		ems[i] = em
		wg.Go(func() {
			if opts.Workers != nil {
				opts.Workers(ctx, 1)
				defer opts.Workers(ctx, -1)
			}
			e := em.e
			for {
				t, tctx, ok := sched.take()
				if !ok {
					return
				}
				e.ctx = tctx
				start := time.Now()
				err := run(tctx, i, t, em)
				if err == nil {
					err = e.flush()
				}
				if err != nil && tctx.Err() != nil {
					err = context.Cause(tctx)
				}
				if after != nil {
					after(i)
				}
				if waited := e.takeWaited(); opts.Time != nil {
					opts.Time(time.Since(start), waited)
				}
				if n := e.takeSent(); n > 0 && opts.Sent != nil {
					opts.Sent(ctx, n)
				}
				if r := e.takeResults(); err == nil {
					resMu.Lock()
					res.Merge(&r)
					resMu.Unlock()
				}
				sched.done(t, err)
			}
		})
	}
	go func() {
		wg.Wait()
		close(sends)
	}()
	var sendErr error
	loop := time.Now()
	for r := range sends {
		if sendErr == nil && ctx.Err() != nil {
			sendErr = context.Cause(ctx)
		}
		if sendErr == nil {
			sendErr = send(r.resp)
		}
		r.sent <- sendErr
	}
	sending = time.Since(loop)

	for _, em := range ems {
		st.Batches += em.e.batches
		em.e.release()
	}
	if sched.err != nil {
		return st, sched.err
	}
	st.Results = res
	return st, nil
}
