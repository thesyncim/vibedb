package shardservice

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	readFenceClosedBit  uint64 = 1 << 63
	readFenceSlowBit    uint64 = 1 << 62
	readFenceFastBit    uint64 = 1 << 63 // marks a lock-free fast-path writer token
	readFenceStripes           = 16
	readFenceStripeMask        = readFenceStripes - 1
)

type readFenceStripe struct {
	count atomic.Int64
	idx   uint64
	_     cpu.CacheLinePad
}

var (
	errReadFenceBusy     = errors.New("shardservice: coherent read fence intersects an admitted writer")
	errReadFenceCapacity = errors.New("shardservice: active coherent read-fence limit reached")
)

type readFence struct {
	deadline   time.Time
	bucketBits uint8
	scopes     []distributedtxn.IntentScope
}

type readFenceWriter struct {
	token      uint64
	bucketBits uint8
	scopes     []distributedtxn.IntentScope
}

type targetReservation = readFenceWriter

// readFenceSet is a short-lived, shard-local scoped reader/writer admission
// gate. Read fences are rare and writes stay allocation-free after the writer
// slice reaches its concurrency high-water mark. The gate is deliberately not
// durable: leases make an abandoned distributed read self-releasing.
type readFenceEntry struct {
	id    distributedtxn.ID
	fence readFence
}

type readFenceSet struct {
	// Hot read-only state on the fast path; written only by rare fence,
	// target-barrier, close, or slow-writer transitions.
	mode        atomic.Uint64
	_           cpu.CacheLinePad
	activeCount atomic.Int64
	_           cpu.CacheLinePad

	// Per-stripe active fast-path writer counts, padded to avoid false sharing.
	stripes    [readFenceStripes]readFenceStripe
	stripeNext atomic.Uint64
	stripePool memlife.Pool[readFenceStripe]

	mu        sync.Mutex
	active    []readFenceEntry
	writers   []readFenceWriter
	barriers  []targetReservation
	changed   chan struct{}
	nextToken uint64
	limit     int
	closed    bool
}

func newReadFenceSet(limit int) *readFenceSet {
	f := &readFenceSet{
		changed: make(chan struct{}), limit: limit,
	}
	f.stripePool = memlife.NewPool(func() *readFenceStripe {
		return &f.stripes[f.stripeNext.Add(1)&readFenceStripeMask]
	}, nil)
	for i := range f.stripes {
		f.stripes[i].idx = uint64(i)
	}
	return f
}

func (f *readFenceSet) findActiveLocked(id distributedtxn.ID) int {
	for i := range f.active {
		if f.active[i].id == id {
			return i
		}
	}
	return -1
}

func (f *readFenceSet) deleteActiveAtLocked(idx int) {
	last := len(f.active) - 1
	f.active[idx] = f.active[last]
	f.active[last] = readFenceEntry{}
	f.active = f.active[:last]
}

func (f *readFenceSet) fastWriterCount() int64 {
	var total int64
	for i := range f.stripes {
		total += f.stripes[i].count.Load()
	}
	return total
}

func (f *readFenceSet) syncModeLocked() {
	if f.closed {
		f.mode.Store(readFenceClosedBit)
		f.activeCount.Store(0)
		return
	}
	f.activeCount.Store(int64(len(f.active)))
	if len(f.active) != 0 || len(f.barriers) != 0 || len(f.writers) != 0 {
		f.mode.Store(readFenceSlowBit)
		return
	}
	f.mode.Store(0)
}

func (f *readFenceSet) notifyFastDrained() {
	f.mu.Lock()
	if !f.closed && len(f.barriers) != 0 && f.fastWriterCount() == 0 {
		f.signalLocked()
	}
	f.mu.Unlock()
}

func (f *readFenceSet) acquire(
	id distributedtxn.ID,
	lease time.Duration,
	bucketBits uint8,
	scopes []distributedtxn.IntentScope,
) error {
	if id.IsZero() || !distributedtxn.ValidateIntentScopes(scopes, bucketBits) {
		return distributedtxn.ErrJournalConflict
	}
	if lease <= 0 {
		lease = time.Second
	}
	if lease > 10*time.Minute {
		lease = 10 * time.Minute
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return distributedtxn.ErrJournalClosed
	}
	// Close the race with fast-path enterWrite: publish slowBit before summing
	// fast-path writer stripes.
	f.mode.Store(readFenceSlowBit)
	now := time.Now()
	f.expireLocked(now)
	fastBusy := f.fastWriterCount() > 0
	if idx := f.findActiveLocked(id); idx >= 0 {
		prior := f.active[idx].fence
		if prior.bucketBits != bucketBits || !slices.Equal(prior.scopes, scopes) {
			f.syncModeLocked()
			return distributedtxn.ErrJournalConflict
		}
		// Do not prolong a fence ahead of an already admitted writer. The first
		// lease remains valid, preserving idempotency without writer starvation.
		if !fastBusy && !f.writerConflictLocked(bucketBits, scopes) &&
			!f.barrierConflictLocked(bucketBits, scopes) {
			candidate := now.Add(lease)
			if candidate.After(prior.deadline) {
				f.active[idx].fence.deadline = candidate
			}
		}
		f.syncModeLocked()
		return nil
	}
	if len(f.active) >= f.limit {
		f.syncModeLocked()
		return errReadFenceCapacity
	}
	if fastBusy || f.writerConflictLocked(bucketBits, scopes) ||
		f.barrierConflictLocked(bucketBits, scopes) {
		f.syncModeLocked()
		return errReadFenceBusy
	}
	f.active = append(f.active, readFenceEntry{
		id: id,
		fence: readFence{
			deadline: now.Add(lease), bucketBits: bucketBits,
			scopes: append([]distributedtxn.IntentScope(nil), scopes...),
		},
	})
	f.syncModeLocked()
	return nil
}

func (f *readFenceSet) release(id distributedtxn.ID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return distributedtxn.ErrJournalClosed
	}
	if idx := f.findActiveLocked(id); idx >= 0 {
		f.deleteActiveAtLocked(idx)
		f.syncModeLocked()
		f.signalLocked()
	}
	return nil
}

func (f *readFenceSet) validate(
	id distributedtxn.ID,
	bucketBits uint8,
	scopes []distributedtxn.IntentScope,
) bool {
	if f.mode.Load()&readFenceClosedBit != 0 || f.activeCount.Load() == 0 {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return false
	}
	f.expireLocked(time.Now())
	f.syncModeLocked()
	idx := f.findActiveLocked(id)
	if idx < 0 {
		return false
	}
	fence := f.active[idx].fence
	return fence.bucketBits == bucketBits && slices.Equal(fence.scopes, scopes)
}

// enterWrite admits one scoped writer and returns a token that must be held
// through publication. Registering before checking active fences closes
// the race in which a reader could otherwise enter after admission but before
// the storage mutation becomes visible.
func (f *readFenceSet) enterWrite(
	ctx context.Context,
	bucketBits uint8,
	scopes []distributedtxn.IntentScope,
) (uint64, error) {
	if !distributedtxn.ValidateIntentScopes(scopes, bucketBits) {
		return 0, distributedtxn.ErrJournalConflict
	}
	mode := f.mode.Load()
	if mode&readFenceClosedBit != 0 {
		return 0, distributedtxn.ErrJournalClosed
	}
	if mode == 0 {
		stripe := f.stripePool.Get()
		stripe.count.Add(1)
		if f.mode.Load() == 0 {
			idx := stripe.idx
			f.stripePool.Put(stripe)
			return readFenceFastBit | (idx + 1), nil
		}
		rem := stripe.count.Add(-1)
		f.stripePool.Put(stripe)
		if rem == 0 {
			f.notifyFastDrained()
		}
	}
	return f.enterWriteSlow(ctx, bucketBits, scopes)
}

func (f *readFenceSet) enterWriteSlow(
	ctx context.Context,
	bucketBits uint8,
	scopes []distributedtxn.IntentScope,
) (uint64, error) {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return 0, distributedtxn.ErrJournalClosed
	}
	var token uint64
	for {
		f.expireLocked(time.Now())
		if token == 0 {
			if f.barrierConflictLocked(bucketBits, scopes) {
				changed := f.changed
				f.mu.Unlock()
				select {
				case <-changed:
				case <-ctx.Done():
					return 0, ctx.Err()
				}
				f.mu.Lock()
				if f.closed {
					f.mu.Unlock()
					return 0, distributedtxn.ErrJournalClosed
				}
				continue
			}
			token = f.nextTokenLocked()
			f.writers = append(f.writers, readFenceWriter{
				token: token, bucketBits: bucketBits, scopes: scopes,
			})
			f.mode.Store(readFenceSlowBit)
		}
		if !f.fenceConflictLocked(bucketBits, scopes) {
			f.mu.Unlock()
			return token, nil
		}
		changed := f.changed
		deadline := f.earliestFenceDeadlineLocked(bucketBits, scopes)
		wait := time.Until(deadline)
		f.mu.Unlock()
		if wait <= 0 {
			f.mu.Lock()
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-changed:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			f.leaveWrite(token)
			return 0, ctx.Err()
		}
		f.mu.Lock()
		if f.closed {
			f.removeWriterLocked(token)
			f.mu.Unlock()
			return 0, distributedtxn.ErrJournalClosed
		}
	}
}

// enterTarget reserves a scope while an in-flight ordinary writer drains,
// then holds it until the durable target barrier is published. New
// writers cannot cross the reservation; registered writers retain precedence.
func (f *readFenceSet) enterTarget(
	ctx context.Context,
	bucketBits uint8,
	scopes []distributedtxn.IntentScope,
) (uint64, error) {
	if !distributedtxn.ValidateIntentScopes(scopes, bucketBits) {
		return 0, distributedtxn.ErrJournalConflict
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return 0, distributedtxn.ErrJournalClosed
	}
	token := f.nextTokenLocked()
	f.barriers = append(f.barriers, targetReservation{
		token: token, bucketBits: bucketBits, scopes: scopes,
	})
	f.mode.Store(readFenceSlowBit)
	for {
		f.expireLocked(time.Now())
		writerConflict := f.fastWriterCount() > 0 || f.writerConflictLocked(bucketBits, scopes)
		fenceConflict := f.fenceConflictLocked(bucketBits, scopes)
		if !writerConflict && !fenceConflict {
			f.mu.Unlock()
			return token, nil
		}
		changed := f.changed
		deadline := f.earliestFenceDeadlineLocked(bucketBits, scopes)
		f.mu.Unlock()
		if writerConflict || deadline.IsZero() {
			select {
			case <-changed:
			case <-ctx.Done():
				f.leaveTarget(token)
				return 0, ctx.Err()
			}
		} else {
			wait := time.Until(deadline)
			if wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-changed:
					stopReadFenceTimer(timer)
				case <-timer.C:
				case <-ctx.Done():
					stopReadFenceTimer(timer)
					f.leaveTarget(token)
					return 0, ctx.Err()
				}
			}
		}
		f.mu.Lock()
		if f.closed {
			f.removeTargetLocked(token)
			f.mu.Unlock()
			return 0, distributedtxn.ErrJournalClosed
		}
	}
}

func (f *readFenceSet) leaveTarget(token uint64) {
	f.mu.Lock()
	f.removeTargetLocked(token)
	f.mu.Unlock()
}

func (f *readFenceSet) removeTargetLocked(token uint64) {
	for i := range f.barriers {
		if f.barriers[i].token != token {
			continue
		}
		last := len(f.barriers) - 1
		f.barriers[i] = f.barriers[last]
		f.barriers[last] = targetReservation{}
		f.barriers = f.barriers[:last]
		f.syncModeLocked()
		f.signalLocked()
		return
	}
}

func (f *readFenceSet) nextTokenLocked() uint64 {
	f.nextToken++
	if f.nextToken == 0 || f.nextToken&readFenceFastBit != 0 {
		f.nextToken = 1
	}
	return f.nextToken
}

func (f *readFenceSet) leaveWrite(token uint64) {
	if token&readFenceFastBit != 0 {
		idx := (token &^ readFenceFastBit) - 1
		if f.stripes[idx].count.Add(-1) == 0 && f.mode.Load()&readFenceSlowBit != 0 {
			f.notifyFastDrained()
		}
		return
	}
	f.mu.Lock()
	f.removeWriterLocked(token)
	f.mu.Unlock()
}

func (f *readFenceSet) removeWriterLocked(token uint64) {
	for i := range f.writers {
		if f.writers[i].token != token {
			continue
		}
		last := len(f.writers) - 1
		f.writers[i] = f.writers[last]
		f.writers[last] = readFenceWriter{}
		f.writers = f.writers[:last]
		f.syncModeLocked()
		if len(f.barriers) != 0 {
			f.signalLocked()
		}
		return
	}
}

func (f *readFenceSet) barrierConflictLocked(
	bucketBits uint8,
	scopes []distributedtxn.IntentScope,
) bool {
	for i := range f.barriers {
		barrier := &f.barriers[i]
		if readScopesConflict(bucketBits, scopes, barrier.bucketBits, barrier.scopes) {
			return true
		}
	}
	return false
}

func (f *readFenceSet) writerConflictLocked(
	bucketBits uint8,
	scopes []distributedtxn.IntentScope,
) bool {
	for i := range f.writers {
		writer := &f.writers[i]
		if readScopesConflict(bucketBits, scopes, writer.bucketBits, writer.scopes) {
			return true
		}
	}
	return false
}

func (f *readFenceSet) fenceConflictLocked(
	bucketBits uint8,
	scopes []distributedtxn.IntentScope,
) bool {
	for i := range f.active {
		fence := &f.active[i].fence
		if readScopesConflict(bucketBits, scopes, fence.bucketBits, fence.scopes) {
			return true
		}
	}
	return false
}

func (f *readFenceSet) earliestFenceDeadlineLocked(
	bucketBits uint8,
	scopes []distributedtxn.IntentScope,
) time.Time {
	earliest := time.Time{}
	for i := range f.active {
		fence := &f.active[i].fence
		if readScopesConflict(bucketBits, scopes, fence.bucketBits, fence.scopes) &&
			(earliest.IsZero() || fence.deadline.Before(earliest)) {
			earliest = fence.deadline
		}
	}
	return earliest
}

func readScopesConflict(
	aBits uint8,
	a []distributedtxn.IntentScope,
	bBits uint8,
	b []distributedtxn.IntentScope,
) bool {
	return len(a) == 0 || len(b) == 0 || aBits != bBits ||
		distributedtxn.IntentScopesOverlap(a, b)
}

func stopReadFenceTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func (f *readFenceSet) expireLocked(now time.Time) {
	changed := false
	for i := len(f.active) - 1; i >= 0; i-- {
		if !f.active[i].fence.deadline.After(now) {
			f.deleteActiveAtLocked(i)
			changed = true
		}
	}
	if changed {
		f.signalLocked()
	}
}

func (f *readFenceSet) signalLocked() {
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *readFenceSet) close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return
	}
	f.closed = true
	f.mode.Store(readFenceClosedBit)
	f.activeCount.Store(0)
	clear(f.active)
	f.active = f.active[:0]
	close(f.changed)
}
