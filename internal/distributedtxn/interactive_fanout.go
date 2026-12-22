package distributedtxn

import (
	"context"
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// A transaction borrows up to three helpers. The caller always does work
// itself. Borrowing never waits, including during recursive intent recovery.
// Only multi-group transactions start helpers. They share no transaction
// state between calls and do no background maintenance.
const participantWidth = 4

type participantTask struct {
	visit        func(int)
	index        int
	ctx          context.Context
	ts           hlc.Timestamp
	group        uint64
	txn          *InteractiveTxn
	intents      []WriteIntent
	writes       WriteSet
	reads        [][]byte
	readSet      KeySet
	spans        ReadSpanSet
	validate     bool
	participants ParticipantStore
	id           uint64
	commit       bool
	cancel       context.CancelFunc
}

func (job participantTask) run() error {
	if job.visit != nil {
		job.visit(job.index)
		return nil
	}
	if job.txn == nil {
		return job.participants.ResolveIntent(job.ctx, job.group, job.id, job.ts, job.commit)
	}
	var err error
	if job.validate || job.reads != nil {
		err = job.txn.validateReadsGroupWithRetry(job.ctx, job.group, job.reads, job.readSet, job.spans, job.ts)
	} else {
		err = job.txn.stageGroupWithRetry(job.ctx, job.group, job.intents, job.writes, job.ts)
	}
	if err != nil {
		job.cancel()
	}
	return err
}

type participantHelper struct {
	work   chan participantTask
	result chan error
}

var availableParticipants chan *participantHelper
var startParticipants sync.Once

func startParticipantHelpers() {
	availableParticipants = make(chan *participantHelper, participantWidth-1)
	for range participantWidth - 1 {
		h := &participantHelper{make(chan participantTask, 1), make(chan error, 1)}
		go func() {
			for {
				job := <-h.work
				err := job.run()
				job = participantTask{}
				h.result <- err
			}
		}()
		availableParticipants <- h
	}
}

// SharedContext is a context whose owner keeps scratch state for one call at
// a time, such as a reply buffer. While it is entered, calls that use the
// context must not touch that state.
type SharedContext interface {
	EnterShared()
	LeaveShared()
}

type participantWindow struct {
	// shared holds each worker's context while the worker runs.
	shared  [participantWidth - 1]SharedContext
	workers [participantWidth - 1]*participantHelper
	used    int
}

// enqueue borrows slices until the window joins. The last job in each
// window runs on the caller, even if a helper is available.
func (w *participantWindow) enqueue(job participantTask, last bool) error {
	if !last && w.used < len(w.workers) {
		startParticipants.Do(startParticipantHelpers)
		select {
		case h := <-availableParticipants:
			if shared, ok := job.ctx.(SharedContext); ok {
				shared.EnterShared()
				w.shared[w.used] = shared
			}
			h.work <- job
			w.workers[w.used] = h
			w.used++
			return nil
		default:
		}
	}
	inline := job.run()
	var first error
	for i, h := range w.workers[:w.used] {
		err := <-h.result
		if w.shared[i] != nil {
			w.shared[i].LeaveShared()
			w.shared[i] = nil
		}
		availableParticipants <- h
		first = participantError(first, err)
	}
	w.used = 0
	return participantError(first, inline)
}

// Preserve participant order and never mask a refusal with sibling cancellation.
func participantError(first, next error) error {
	if first == nil || (next != nil && errors.Is(first, context.Canceled)) {
		return next
	}
	return first
}

// VisitParticipants dispatches independent work on the same bounded helpers
// as interactive decisions. It returns after every callback has completed.
// Callers own the indexed results and must tolerate serial execution. ctx is
// the context the callbacks call shards with; it is marked shared while more
// than one callback may use it.
func VisitParticipants(ctx context.Context, count int, visit func(int)) {
	var w participantWindow
	for i := range count {
		_ = w.enqueue(participantTask{visit: visit, index: i, ctx: ctx}, i == count-1)
	}
}
