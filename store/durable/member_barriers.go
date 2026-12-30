package durable

import (
	"slices"
	"sync"
)

type memberPhase uint8

const (
	syncPrepare memberPhase = iota
	foldWAL
)

type memberOperation struct {
	phase   memberPhase
	prepare []NamedTable // caller already holds every writer during prepare
	group   *CheckpointGroup
}

type memberResult struct {
	err    error
	poison bool
}

// commitMu serializes dispatch and Close. Idle workers keep only their
// queue and cleared buffers, with no reference to a table, file or log.
type memberBarriers struct {
	queue   chan int
	workers int
	pending sync.WaitGroup
	op      memberOperation
	results []memberResult
}

func (b *memberBarriers) worker() {
	for i := range b.queue {
		b.results[i] = b.op.run(i)
		b.pending.Done()
	}
}

// Run one member inline. Join all submitted work before examining errors
// in member order, even when the caller's own operation failed.
func (l *TxnLog) runBarriersLocked(op memberOperation) error {
	n := len(op.prepare)
	serial := false
	if op.group != nil {
		n = len(op.group.members)
		if op.phase == foldWAL {
			serial = walBackedCheckpointAfterMemberFlushHook != nil
		}
	}
	if n <= 1 || serial {
		for i := 0; i < n; i++ {
			if result := op.run(i); result.err != nil {
				return op.finish(result)
			}
			if serial {
				if err := walBackedCheckpointAfterMemberFlushHook(op.group.members[i].name); err != nil {
					return op.group.poisonLocked(err)
				}
			}
		}
		return nil
	}
	if l.barriers == nil {
		l.barriers = &memberBarriers{queue: make(chan int, 3)}
	}
	b := l.barriers
	for b.workers < min(cap(b.queue), n-1) {
		b.workers++
		go b.worker()
	}
	b.op = op
	b.results = slices.Grow(b.results[:0], n)[:n]
	b.pending.Add(n - 1)
	for i := 1; i < n; i++ {
		b.queue <- i
	}
	b.results[0] = op.run(0)
	b.pending.Wait()
	b.op = memberOperation{}
	var first memberResult
	for _, result := range b.results {
		if result.err != nil {
			first = result
			break
		}
	}
	clear(b.results)
	return op.finish(first)
}

func (op memberOperation) finish(r memberResult) error {
	if r.poison {
		return op.group.poisonLocked(r.err)
	}
	return r.err
}

func (op memberOperation) run(i int) memberResult {
	if op.phase == syncPrepare {
		c := op.prepare[i].Table
		if err := c.journal.Sync(c.journalPowerSafe); err != nil {
			return memberResult{err: c.poisonJournalCommitOutcomeUnknown(err)}
		}
		return memberResult{}
	}
	g := op.group
	c := g.members[i].collection
	c.writer.Lock()
	defer c.writer.Unlock()
	switch op.phase {
	case foldWAL:
		if !c.hasPendingWALBackedStateLocked() {
			return memberResult{}
		}
		// Leaf removals and merges already ran inline after each transition
		// (reclaimPrimaryLeavesInlineLocked). Nothing may publish between this
		// flush and the root-vector capture.
		if err := c.checkpointBufferedLocked(); err != nil {
			return memberResult{err: err, poison: true}
		}
	default:
		panic("unknown checkpoint phase")
	}
	g.physicalCheckpoints.Add(1)
	return memberResult{}
}
