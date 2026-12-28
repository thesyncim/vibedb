package gatewayruntime

import (
	"context"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
)

// Each physical distribution has a FIFO. The empty key sequences publication
// of the single authenticated catalog head. Only the links are protected by
// mu. Callers perform work in their own goroutine and own cancellation.
type schemaJobTail struct {
	key  distribution.DistributionName
	tail *schemaJob
}

type schemaJobs struct {
	mu    sync.Mutex
	tails []schemaJobTail
}
type schemaJob struct {
	queue      *schemaJobs
	key        distribution.DistributionName
	prev, next *schemaJob
	ready      chan struct{}
}

func (q *schemaJobs) findTailLocked(key distribution.DistributionName) int {
	for i := range q.tails {
		if q.tails[i].key == key {
			return i
		}
	}
	return -1
}

func (q *schemaJobs) enter(ctx context.Context, key distribution.DistributionName) (*schemaJob, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	q.mu.Lock()
	idx := q.findTailLocked(key)
	var prev *schemaJob
	if idx >= 0 {
		prev = q.tails[idx].tail
	}
	j := &schemaJob{queue: q, key: key, prev: prev}
	if idx >= 0 {
		q.tails[idx].tail = j
	} else {
		q.tails = append(q.tails, schemaJobTail{key: key, tail: j})
	}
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
	} else if idx := q.findTailLocked(j.key); idx >= 0 {
		if j.prev != nil {
			q.tails[idx].tail = j.prev
		} else {
			last := len(q.tails) - 1
			q.tails[idx] = q.tails[last]
			q.tails[last] = schemaJobTail{}
			q.tails = q.tails[:last]
		}
	}
	j.next, j.prev = nil, nil
}
