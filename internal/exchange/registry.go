package exchange

import (
	"context"
	"encoding/binary"
	"errors"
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

const (
	registryShards    = 64
	registryLinearCap = 16
)

type registryEntry struct {
	key Key
	box *Mailbox
}

type registryShardSnap struct {
	entries []registryEntry
	table   []uint32 // open-addressed 1-based indices into entries; nil when len(entries) <= registryLinearCap
}

func registryKeyHashLoHi(lo, hi uint64, key Key) uint64 {
	h := lo ^ (hi * 0x9e3779b97f4a7c15) ^ (uint64(key.Stage) << 32) ^ uint64(key.Partition) ^ (uint64(key.Attempt) * 0xbf58476d1ce4e5b9)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

func registryKeyHash(key Key) uint64 {
	lo := binary.LittleEndian.Uint64(key.Operation[:8])
	hi := binary.LittleEndian.Uint64(key.Operation[8:])
	return registryKeyHashLoHi(lo, hi, key)
}

func newRegistryShardSnap(entries []registryEntry) *registryShardSnap {
	if len(entries) == 0 {
		return nil
	}
	snap := &registryShardSnap{entries: entries}
	if len(entries) > registryLinearCap {
		size := 1 << bits.Len(uint(len(entries)*2-1))
		table := make([]uint32, size)
		mask := uint64(size - 1)
		for i := range entries {
			pos := registryKeyHash(entries[i].key) & mask
			for table[pos] != 0 {
				pos = (pos + 1) & mask
			}
			table[pos] = uint32(i + 1)
		}
		snap.table = table
	}
	return snap
}

func (s *registryShardSnap) lookupHash(key Key, h uint64) *Mailbox {
	if s == nil {
		return nil
	}
	if s.table != nil {
		mask := uint64(len(s.table) - 1)
		for pos := h & mask; ; pos = (pos + 1) & mask {
			slot := s.table[pos]
			if slot == 0 {
				return nil
			}
			e := &s.entries[slot-1]
			if e.key == key {
				return e.box
			}
		}
	}
	for i := range s.entries {
		if s.entries[i].key == key {
			return s.entries[i].box
		}
	}
	return nil
}

func (s *registryShardSnap) lookup(key Key) *Mailbox {
	if s == nil {
		return nil
	}
	if s.table != nil {
		return s.lookupHash(key, registryKeyHash(key))
	}
	for i := range s.entries {
		if s.entries[i].key == key {
			return s.entries[i].box
		}
	}
	return nil
}

type registryShard struct {
	snap atomic.Pointer[registryShardSnap]
	_    [128 - unsafe.Sizeof(atomic.Pointer[registryShardSnap]{})]byte
}

func registryShardIndex(key Key) uint32 {
	return uint32(registryKeyHash(key)) & (registryShards - 1)
}

// Registry owns the bounded mailbox directory for one worker. Open reserves
// buffer quota before publishing a key, so many empty mailboxes cannot promise
// more aggregate queue memory than the worker admitted.
//
// Lookup reads a wait-free sharded RCU snapshot isolated on its own cache line
// so concurrent workers never contend on a shared lock, while writers clone
// only the single shard they mutate. Normal shards store a flat entry slice with
// zero extra allocations, promoting to a pointer-free open-addressed index
// above registryLinearCap.
type Registry struct {
	shards [registryShards]registryShard

	mu       sync.Mutex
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
	h := registryKeyHash(spec.Key)
	s := uint32(h) & (registryShards - 1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	cur := r.shards[s].snap.Load()
	if existing := cur.lookupHash(spec.Key, h); existing != nil {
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
	var curLen int
	if cur != nil {
		curLen = len(cur.entries)
	}
	entries := make([]registryEntry, curLen+1)
	if curLen > 0 {
		copy(entries, cur.entries)
	}
	entries[curLen] = registryEntry{key: spec.Key, box: box}
	next := newRegistryShardSnap(entries)
	r.count++
	r.reserved += spec.BufferedBytes
	r.shards[s].snap.Store(next)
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
	if r == nil {
		return nil, false
	}
	lo := binary.LittleEndian.Uint64(key.Operation[:8])
	hi := binary.LittleEndian.Uint64(key.Operation[8:])
	if lo|hi == 0 {
		return nil, false
	}
	h := registryKeyHashLoHi(lo, hi, key)
	box := r.shards[uint32(h)&(registryShards-1)].snap.Load().lookupHash(key, h)
	return box, box != nil
}

// Delete removes and cancels one mailbox, releasing its reserved buffer quota.
func (r *Registry) Delete(key Key, cause error) bool {
	if r == nil {
		return false
	}
	s := registryShardIndex(key)
	r.mu.Lock()
	cur := r.shards[s].snap.Load()
	var box *Mailbox
	if cur != nil {
		idx := -1
		for i := range cur.entries {
			if cur.entries[i].key == key {
				idx = i
				box = cur.entries[i].box
				break
			}
		}
		if idx >= 0 {
			if len(cur.entries) > 1 {
				entries := make([]registryEntry, 0, len(cur.entries)-1)
				entries = append(entries, cur.entries[:idx]...)
				entries = append(entries, cur.entries[idx+1:]...)
				next := newRegistryShardSnap(entries)
				r.shards[s].snap.Store(next)
			} else {
				r.shards[s].snap.Store(nil)
			}
			r.count--
			r.reserved -= box.spec.BufferedBytes
		}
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
	for s := range r.shards {
		cur := r.shards[s].snap.Load()
		if cur == nil {
			continue
		}
		shardExpired := 0
		for i := range cur.entries {
			deadline := cur.entries[i].box.spec.DeadlineUnixNano
			if deadline != 0 && nanos >= deadline {
				shardExpired++
			}
		}
		if shardExpired == 0 {
			continue
		}
		if shardExpired == len(cur.entries) {
			for i := range cur.entries {
				box := cur.entries[i].box
				r.reserved -= box.spec.BufferedBytes
				expired = append(expired, box)
			}
			r.shards[s].snap.Store(nil)
		} else {
			entries := make([]registryEntry, 0, len(cur.entries)-shardExpired)
			for i := range cur.entries {
				e := cur.entries[i]
				deadline := e.box.spec.DeadlineUnixNano
				if deadline == 0 || nanos < deadline {
					entries = append(entries, e)
					continue
				}
				r.reserved -= e.box.spec.BufferedBytes
				expired = append(expired, e.box)
			}
			next := newRegistryShardSnap(entries)
			r.shards[s].snap.Store(next)
		}
		r.count -= shardExpired
		reaped += shardExpired
	}
	r.mu.Unlock()
	for _, box := range expired {
		box.Cancel(context.DeadlineExceeded)
	}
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
	var old [registryShards]*registryShardSnap
	for s := range r.shards {
		old[s] = r.shards[s].snap.Load()
		r.shards[s].snap.Store(nil)
	}
	r.count = 0
	r.reserved = 0
	r.mu.Unlock()
	for s := range old {
		if old[s] == nil {
			continue
		}
		for i := range old[s].entries {
			old[s].entries[i].box.Cancel(ErrClosed)
		}
	}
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
