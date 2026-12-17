package gatewayruntime

import (
	"context"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
)

// Each physical distribution has a FIFO. The empty key sequences publication
// of the single authenticated catalog head. Only the links are protected by
// mu. Callers perform work in their own goroutine and own cancellation.
type schemaJobs struct {
	mu         sync.Mutex
	tails      map[distribution.DistributionName]*schemaJob
	recovering bool
}
type schemaJob struct {
	queue      *schemaJobs
	key        distribution.DistributionName
	prev, next *schemaJob
	ready      chan struct{}
}

func (q *schemaJobs) startRecovery() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.recovering || len(q.tails) != 0 {
		return false
	}
	q.recovering = true
	return true
}

func (q *schemaJobs) endRecovery() {
	q.mu.Lock()
	q.recovering = false
	q.mu.Unlock()
}

func (q *schemaJobs) enter(ctx context.Context, key distribution.DistributionName) (*schemaJob, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	q.mu.Lock()
	if q.recovering {
		q.mu.Unlock()
		return nil, gateway.ErrSchemaRolloutConflict
	}
	if q.tails == nil {
		q.tails = make(map[distribution.DistributionName]*schemaJob)
	}
	j := &schemaJob{queue: q, key: key, prev: q.tails[key]}
	q.tails[key] = j
	if j.prev == nil {
		q.mu.Unlock()
		return j, nil
	}
	j.prev.next = j
	j.ready = make(chan struct{})
	q.mu.Unlock()
	select {
	case <-j.ready:
	case <-ctx.Done():
	}
	if err := context.Cause(ctx); err != nil {
		j.leave()
		return nil, err
	}
	return j, nil
}

func (j *schemaJob) leave() {
	q := j.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	if j.prev != nil {
		j.prev.next = j.next
	}
	if j.next != nil {
		j.next.prev = j.prev
		if j.prev == nil {
			close(j.next.ready)
		}
	} else if j.prev != nil {
		q.tails[j.key] = j.prev
	} else {
		delete(q.tails, j.key)
	}
	j.next, j.prev = nil, nil
}
