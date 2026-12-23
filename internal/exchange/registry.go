package exchange

import (
	"context"
	"errors"
	"maps"
	"math/bits"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

const (
	DefaultMaxMailboxes           = 4096
	DefaultMaxReservedBufferBytes = 4 << 30
	MaxPartitions                 = 1 << 20
)

var (
	ErrRegistryLimit = errors.New("exchange: registry admission limit exceeded")
	ErrSpecConflict  = errors.New("exchange: mailbox identity has a different specification")
	ErrNotFound      = errors.New("exchange: mailbox was not found")
	ErrPartitions    = errors.New("exchange: partition count is invalid")
)

type RegistryOptions struct {
	MaxMailboxes           int
	MaxReservedBufferBytes uint64
}

const registryShards = 64

type registryShard struct {
	snap atomic.Pointer[map[Key]*Mailbox]
	_    [128 - unsafe.Sizeof(atomic.Pointer[map[Key]*Mailbox]{})]byte
}

func registryShardIndex(key Key) uint32 {
	return (uint32(key.Operation[0]) ^ key.Stage ^ key.Partition ^ key.Attempt) & (registryShards - 1)
}

// Registry owns the bounded mailbox directory for one worker. Open reserves
// buffer quota before publishing a key, so many empty mailboxes cannot promise
// more aggregate queue memory than the worker admitted.
//
// Lookup reads a wait-free sharded RCU snapshot isolated on its own cache line
// so concurrent workers never contend on a shared lock, while writers clone
// only the single shard they mutate.
type Registry struct {
	shards [registryShards]registryShard

	mu       sync.Mutex
	boxes    [registryShards]map[Key]*Mailbox
	count    int
	max      int
	maxBytes uint64
	reserved uint64
	closed   bool
}

func NewRegistry(options RegistryOptions) *Registry {
	if options.MaxMailboxes <= 0 {
		options.MaxMailboxes = DefaultMaxMailboxes
	}
	if options.MaxReservedBufferBytes == 0 {
		options.MaxReservedBufferBytes = DefaultMaxReservedBufferBytes
	}
	return &Registry{
		max:      options.MaxMailboxes,
		maxBytes: options.MaxReservedBufferBytes,
	}
}

// Open creates a mailbox or returns the existing mailbox for an identical
// retry. Reusing a key with different limits fails closed.
func (r *Registry) Open(spec Spec) (*Mailbox, error) {
	if r == nil || !spec.Valid() {
		return nil, ErrInvalidSpec
	}
	s := registryShardIndex(spec.Key)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	cur := r.boxes[s]
	if existing := cur[spec.Key]; existing != nil {
		if !sameOpenSpec(existing.spec, spec) {
			return nil, ErrSpecConflict
		}
		if existing.Err() != nil {
			return nil, ErrClosed
		}
		return existing, nil
	}
	if r.count >= r.max || spec.BufferedBytes > r.maxBytes-r.reserved {
		return nil, ErrRegistryLimit
	}
	box := newMailbox(spec)
	next := make(map[Key]*Mailbox, len(cur)+1)
	maps.Copy(next, cur)
	next[spec.Key] = box
	r.boxes[s] = next
	r.count++
	r.reserved += spec.BufferedBytes
	r.shards[s].snap.Store(&next)
	return box, nil
}

// sameOpenSpec deliberately ignores the locally-derived absolute deadline.
// A transport retry may arrive later and recompute that value, but it must not
// mutate or extend the lifetime admitted by the first successful Open.
func sameOpenSpec(a, b Spec) bool {
	a.DeadlineUnixNano = 0
	b.DeadlineUnixNano = 0
	return a == b
}

func (r *Registry) Lookup(key Key) (*Mailbox, bool) {
	if r == nil || !key.valid() {
		return nil, false
	}
	snap := r.shards[registryShardIndex(key)].snap.Load()
	if snap == nil {
		return nil, false
	}
	box := (*snap)[key]
	return box, box != nil
}

// Delete removes and cancels one mailbox, releasing its reserved buffer quota.
func (r *Registry) Delete(key Key, cause error) bool {
	if r == nil {
		return false
	}
	s := registryShardIndex(key)
	r.mu.Lock()
	cur := r.boxes[s]
	box := cur[key]
	if box != nil {
		var next map[Key]*Mailbox
		if len(cur) > 1 {
			next = make(map[Key]*Mailbox, len(cur)-1)
			for k, v := range cur {
				if k != key {
					next[k] = v
				}
			}
			r.boxes[s] = next
			r.shards[s].snap.Store(&next)
		} else {
			r.boxes[s] = nil
			r.shards[s].snap.Store(nil)
		}
		r.count--
		r.reserved -= box.spec.BufferedBytes
	}
	r.mu.Unlock()
	if box != nil {
		box.Cancel(cause)
		return true
	}
	return false
}

// Reap cancels expired mailboxes and returns their count. It allocates nothing
// when no mailbox is expired and is intended for a bounded control-loop tick,
// not a data-path goroutine.
func (r *Registry) Reap(now time.Time) int {
	if r == nil {
		return 0
	}
	nanos := now.UnixNano()
	reaped := 0
	var expiredBuf [8]*Mailbox
	expired := expiredBuf[:0]
	r.mu.Lock()
	for s := range r.boxes {
		cur := r.boxes[s]
		if len(cur) == 0 {
			continue
		}
		shardExpired := 0
		for _, box := range cur {
			deadline := box.spec.DeadlineUnixNano
			if deadline != 0 && nanos >= deadline {
				shardExpired++
			}
		}
		if shardExpired == 0 {
			continue
		}
		if shardExpired == len(cur) {
			for _, box := range cur {
				r.reserved -= box.spec.BufferedBytes
				expired = append(expired, box)
			}
			r.boxes[s] = nil
			r.shards[s].snap.Store(nil)
		} else {
			next := make(map[Key]*Mailbox, len(cur)-shardExpired)
			for key, box := range cur {
				deadline := box.spec.DeadlineUnixNano
				if deadline == 0 || nanos < deadline {
					next[key] = box
					continue
				}
				r.reserved -= box.spec.BufferedBytes
				expired = append(expired, box)
			}
			r.boxes[s] = next
			r.shards[s].snap.Store(&next)
		}
		r.count -= shardExpired
		reaped += shardExpired
	}
	for _, box := range expired {
		box.Cancel(context.DeadlineExceeded)
	}
	r.mu.Unlock()
	return reaped
}

// Close cancels every mailbox and permanently closes the directory.
func (r *Registry) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	var old [registryShards]map[Key]*Mailbox
	for s := range r.boxes {
		old[s] = r.boxes[s]
		r.boxes[s] = nil
		r.shards[s].snap.Store(nil)
	}
	r.count = 0
	r.reserved = 0
	for s := range old {
		for _, box := range old[s] {
			box.Cancel(ErrClosed)
		}
	}
	r.mu.Unlock()
}

// PartitionFor maps a canonical 64-bit key hash onto a fixed stage partition
// without modulo bias. The partition count is immutable for one stage attempt.
func PartitionFor(hash uint64, partitions uint32) (uint32, error) {
	if partitions == 0 || partitions > MaxPartitions {
		return 0, ErrPartitions
	}
	hi, _ := bits.Mul64(hash, uint64(partitions))
	return uint32(hi), nil
}
