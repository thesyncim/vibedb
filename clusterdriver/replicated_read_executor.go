package clusterdriver

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	replicatedReadReuseSlotCount = replread.ReadReuseSlotCount
	replicatedReadReuseMaxBytes  = replread.ReadReuseMaxBytes
)

var ErrReplicatedReadLeaseClosed = replread.ErrReadLeaseClosed

// ReplicatedReadLease owns one exclusive execution slot.
type ReplicatedReadLease struct {
	cache      *replicatedReadReuseCache
	slot       *replicatedReadReuseSlot
	generation uint64
}

func (l *ReplicatedReadLease) QueryInto(ctx context.Context, values []any, dst *sqldriver.Cursor) error {
	if err := l.live(); err != nil {
		return err
	}
	return l.slot.prepared.QueryInto(ctx, values, dst)
}

func (l *ReplicatedReadLease) QueryColumnsInto(
	ctx context.Context, values []any, sink query.ColumnSink, dst *sqldriver.Cursor,
) (streamed bool, err error) {
	if err := l.live(); err != nil {
		return false, err
	}
	return l.slot.prepared.QueryColumnsInto(ctx, values, sink, dst)
}

func (l *ReplicatedReadLease) QueryCandidateKeysInto(
	ctx context.Context, values []any, primaryPaths [][]byte, keys [][]byte, dst *sqldriver.Cursor,
) error {
	if err := l.live(); err != nil {
		return err
	}
	return l.slot.prepared.QueryCandidateKeysInto(ctx, values, primaryPaths, keys, dst)
}

func (l *ReplicatedReadLease) Columns() []string {
	if l == nil || l.live() != nil {
		return nil
	}
	return l.slot.prepared.Columns()
}

func (l *ReplicatedReadLease) Stats() query.ExecStats {
	if l == nil || l.live() != nil {
		return query.ExecStats{}
	}
	return l.slot.reader.conn.exec.Stats
}

func (l *ReplicatedReadLease) Finish(err error) error {
	if l == nil || l.cache == nil || l.slot == nil {
		return nil
	}
	return l.cache.finish(l, err)
}

func (l *ReplicatedReadLease) Release() error { return l.Finish(nil) }

func (l *ReplicatedReadLease) Abort(err error) error {
	if err == nil {
		err = ErrReplicatedReadLeaseClosed
	}
	return l.Finish(err)
}

func (l *ReplicatedReadLease) Close() error { return l.Release() }

func (l *ReplicatedReadLease) live() error {
	if l == nil || l.cache == nil || l.slot == nil || l.generation == 0 {
		return ErrReplicatedReadLeaseClosed
	}
	idx := l.slot.slotIdx
	if l.cache.closedAtomic.Load() || l.cache.liveLease[idx].Load() != l || l.cache.liveGen[idx].Load() != l.generation {
		return ErrReplicatedReadLeaseClosed
	}
	return nil
}

type replicatedReadReuseKey struct {
	sql              string
	paramTypes       []sqldriver.ParamType
	relation         replread.RelationID
	primaryPaths     [replread.KeyspaceWidth]string
	primaryPathCount uint8
	schemaGeneration uint64
	allocationGen    uint64
	// TODO(seam): catalogLayoutIdentity is unexported in sql/driver.
	layoutToken    *catalogLayoutIdentity
	manifestDigest [32]byte
}

func (k replicatedReadReuseKey) owned() replicatedReadReuseKey {
	k.sql = strings.Clone(k.sql)
	for i := uint8(0); i < k.primaryPathCount; i++ {
		k.primaryPaths[i] = strings.Clone(k.primaryPaths[i])
	}
	k.paramTypes = append([]sqldriver.ParamType(nil), k.paramTypes...)
	return k
}

func (k replicatedReadReuseKey) equal(other replicatedReadReuseKey) bool {
	if k.sql != other.sql || k.relation != other.relation ||
		k.primaryPathCount != other.primaryPathCount || k.primaryPaths != other.primaryPaths ||
		k.schemaGeneration != other.schemaGeneration ||
		k.allocationGen != other.allocationGen ||
		k.layoutToken != other.layoutToken ||
		k.manifestDigest != other.manifestDigest ||
		len(k.paramTypes) != len(other.paramTypes) {
		return false
	}
	for i := range k.paramTypes {
		if k.paramTypes[i] != other.paramTypes[i] {
			return false
		}
	}
	return true
}

const (
	readReuseSlotIdle    = replread.ReadReuseSlotIdle
	readReuseSlotParked  = replread.ReadReuseSlotParked
	readReuseSlotActive  = replread.ReadReuseSlotActive
	readReuseSlotClosing = replread.ReadReuseSlotClosing
)

type readReuseSlotState = replread.ReuseSlotState

type replicatedReadReuseSlot struct {
	slotIdx      uint8
	active       bool
	generation   uint64
	lease        *ReplicatedReadLease
	key          replicatedReadReuseKey
	reader       *ReplicatedReadSession
	prepared     *sqldriver.Prepared
	cacheable    bool
	retainedByte int64
}

type replicatedReadReuseCache struct {
	mu             sync.Mutex
	closed         bool
	closedAtomic   atomic.Bool
	retained       int64
	retainedAtomic atomic.Int64
	nextGen        atomic.Uint64
	hits           atomic.Uint64
	misses         atomic.Uint64
	evictions      atomic.Uint64
	slotState      [replicatedReadReuseSlotCount]readReuseSlotState
	liveGen        [replicatedReadReuseSlotCount]atomic.Uint64
	liveLease      [replicatedReadReuseSlotCount]atomic.Pointer[ReplicatedReadLease]
	slots          [replicatedReadReuseSlotCount]replicatedReadReuseSlot
}

type replicatedReadReuseStats = replread.ReuseStats

func (c *replicatedReadReuseCache) stats() replicatedReadReuseStats {
	if c == nil {
		return replicatedReadReuseStats{}
	}
	return replread.ReadStats(&c.hits, &c.misses, &c.evictions, &c.retainedAtomic, &c.slotState)
}

func (a *ReplicatedApply) replicatedReadReuseCache() *replicatedReadReuseCache {
	if a == nil {
		return nil
	}
	if c := a.readReuseAtomic.Load(); c != nil {
		return c
	}
	a.readReuseMu.Lock()
	defer a.readReuseMu.Unlock()
	if a.readReuse == nil {
		cache := new(replicatedReadReuseCache)
		for i := range cache.slots {
			cache.slots[i].slotIdx = uint8(i)
		}
		a.readReuse = cache
		a.readReuseAtomic.Store(cache)
	}
	return a.readReuse
}

func (a *ReplicatedApply) replicatedReadReuseStats() replicatedReadReuseStats {
	if a == nil {
		return replicatedReadReuseStats{}
	}
	return a.readReuseAtomic.Load().stats()
}

func (c *replicatedReadReuseCache) reserve(key replicatedReadReuseKey) (*replicatedReadReuseSlot, *ReplicatedReadLease, error) {
	return c.reserveInto(key, nil)
}

func (c *replicatedReadReuseCache) nextGeneration() uint64 {
	return replread.NextGeneration(&c.nextGen)
}

func (c *replicatedReadReuseCache) reserveInto(key replicatedReadReuseKey, dst *ReplicatedReadLease,
) (*replicatedReadReuseSlot, *ReplicatedReadLease, error) {
	if c.closedAtomic.Load() {
		return nil, nil, ErrReplicatedApplyClosed
	}
	for i := range c.slots {
		if c.slotState[i].V.Load() != readReuseSlotParked {
			continue
		}
		if !c.slotState[i].V.CompareAndSwap(readReuseSlotParked, readReuseSlotActive) {
			continue
		}
		slot := &c.slots[i]
		if c.closedAtomic.Load() {
			c.retireAndClose(slot)
			return nil, nil, ErrReplicatedApplyClosed
		}
		if slot.reader != nil && slot.key.equal(key) {
			c.hits.Add(1)
			return slot, c.leaseForInto(slot, dst), nil
		}
		c.slotState[i].V.Store(readReuseSlotParked)
		if c.closedAtomic.Load() && c.slotState[i].V.CompareAndSwap(readReuseSlotParked, readReuseSlotActive) {
			c.retireAndClose(slot)
			return nil, nil, ErrReplicatedApplyClosed
		}
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, nil, ErrReplicatedApplyClosed
	}
	if i := replread.TryClaimIdle(&c.slotState); i >= 0 {
		slot := &c.slots[i]
		c.misses.Add(1)
		slot.active, slot.generation, slot.key = true, c.nextGeneration(), key.owned()
		c.mu.Unlock()
		return slot, nil, nil
	}
	for i := range c.slots {
		if !c.slotState[i].V.CompareAndSwap(readReuseSlotParked, readReuseSlotActive) {
			continue
		}
		slot := &c.slots[i]
		if slot.reader == nil || slot.key.sql != key.sql || slot.key.relation != key.relation {
			c.slotState[i].V.Store(readReuseSlotParked)
			continue
		}
		oldReader := slot.reader
		c.detachSlotLocked(slot)
		c.misses.Add(1)
		slot.active, slot.generation, slot.key = true, c.nextGeneration(), key.owned()
		c.slotState[i].V.Store(readReuseSlotActive)
		c.mu.Unlock()
		oldReader.closeReuseSlot()
		return slot, nil, nil
	}
	c.mu.Unlock()
	return nil, nil, ErrReplicatedReadReuseUnsupported
}

func (c *replicatedReadReuseCache) leaseFor(slot *replicatedReadReuseSlot) *ReplicatedReadLease {
	return c.leaseForInto(slot, nil)
}

func (c *replicatedReadReuseCache) leaseForInto(slot *replicatedReadReuseSlot, dst *ReplicatedReadLease) *ReplicatedReadLease {
	gen := c.nextGeneration()
	slot.active, slot.generation = true, gen
	lease := dst
	if lease == nil {
		lease = &ReplicatedReadLease{}
	}
	*lease = ReplicatedReadLease{cache: c, slot: slot, generation: gen}
	slot.lease = lease
	c.liveGen[slot.slotIdx].Store(gen)
	c.liveLease[slot.slotIdx].Store(lease)
	return lease
}

func (c *replicatedReadReuseCache) install(
	slot *replicatedReadReuseSlot, key replicatedReadReuseKey, reader *ReplicatedReadSession, prepared *sqldriver.Prepared, cacheable bool,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || slot == nil || !slot.active || slot.reader != nil {
		return sqldriver.ErrReplicatedReadReuseUnsupported
	}
	slot.key = key.owned()
	slot.reader, slot.prepared = reader, prepared
	slot.cacheable = cacheable
	return nil
}

func (c *replicatedReadReuseCache) cancelReservation(slot *replicatedReadReuseSlot) {
	c.mu.Lock()
	if slot != nil && slot.active && slot.reader == nil {
		slot.active, slot.lease, slot.key = false, nil, replicatedReadReuseKey{}
		c.slotState[slot.slotIdx].V.Store(readReuseSlotIdle)
	}
	c.mu.Unlock()
}

func (c *replicatedReadReuseCache) retireAndClose(slot *replicatedReadReuseSlot) {
	c.retire(slot).closeReuseSlot()
}

func (c *replicatedReadReuseCache) retireLeaseOnPanic(slot *replicatedReadReuseSlot, lease *ReplicatedReadLease) {
	if cause := recover(); cause != nil {
		if lease != nil {
			lease.slot = nil
			lease.cache = nil
		}
		c.retireAndClose(slot)
		panic(cause)
	}
}

func (c *replicatedReadReuseCache) detachAndMeasureSlot(slot *replicatedReadReuseSlot) (retained int64, keep bool, err error) {
	defer c.retireLeaseOnPanic(slot, nil)
	if reader := slot.reader; reader != nil && reader.session.current != nil {
		err = reader.session.current.Close()
	}
	if slot.reader != nil && slot.reader.conn.open {
		err = errors.Join(err, sqldriver.ErrCursorOpen)
	}
	if err != nil {
		return 0, false, err
	}
	if !slot.cacheable {
		return 0, false, nil
	}
	if detachErr := slot.detach(); detachErr != nil {
		if errors.Is(detachErr, sqldriver.ErrReplicatedReadReuseUnsupported) {
			return 0, false, nil
		}
		return 0, false, detachErr
	}
	retained, ok := slot.retainedBytes()
	if !ok || retained > replicatedReadReuseMaxBytes {
		return 0, false, nil
	}
	return retained, true, nil
}

func (c *replicatedReadReuseCache) finish(lease *ReplicatedReadLease, executionErr error) error {
	if lease == nil || lease.cache != c || lease.slot == nil {
		return nil
	}
	slot := lease.slot
	gen := lease.generation
	idx := slot.slotIdx
	if gen == 0 || c.liveGen[idx].Load() != gen || !c.liveLease[idx].CompareAndSwap(lease, nil) {
		return ErrReplicatedReadLeaseClosed
	}
	c.liveGen[idx].Store(0)
	lease.slot = nil
	lease.cache = nil
	if executionErr != nil {
		c.retireAndClose(slot)
		return executionErr
	}
	retained, keep, detachErr := c.detachAndMeasureSlot(slot)
	if !keep {
		c.retireAndClose(slot)
		return detachErr
	}
	if !c.closedAtomic.Load() && slot.retainedByte == retained &&
		slot.active && slot.lease == lease && slot.generation == gen {
		slot.lease = nil
		slot.active = false
		c.slotState[idx].V.Store(readReuseSlotParked)
		if c.closedAtomic.Load() && c.slotState[idx].V.CompareAndSwap(readReuseSlotParked, readReuseSlotActive) {
			c.retireAndClose(slot)
		}
		return nil
	}
	c.mu.Lock()
	if c.closed || !slot.active || slot.lease != lease || slot.generation != gen ||
		!replread.UpdateRetainedLocked(&c.retained, &c.retainedAtomic, &slot.retainedByte, retained, replicatedReadReuseMaxBytes) {
		c.mu.Unlock()
		c.retireAndClose(slot)
		return nil
	}
	slot.lease = nil
	slot.active = false
	c.slotState[idx].V.Store(readReuseSlotParked)
	c.mu.Unlock()
	return nil
}

func (slot *replicatedReadReuseSlot) detach() error {
	if slot == nil || slot.reader == nil || slot.prepared == nil ||
		slot.prepared.statement == nil {
		return ErrReplicatedReadReuseUnsupported
	}
	if err := slot.prepared.statement.resetReadForReuse(); err != nil {
		return err
	}
	return slot.reader.resetForReadReuse()
}

func (slot *replicatedReadReuseSlot) retainedBytes() (int64, bool) {
	if slot == nil || slot.reader == nil || slot.prepared == nil ||
		slot.prepared.statement == nil {
		return 0, false
	}
	retained, ok := slot.prepared.statement.readReuseRetainedBytes()
	if !ok {
		return 0, false
	}
	if len(slot.reader.session.prepared) != 1 || !slot.reader.session.hasPrepared(slot.prepared) {
		return 0, false
	}
	const fixed = replicatedReadReuseFixedBytes
	if retained > math.MaxInt64-fixed {
		return 0, false
	}
	retained += fixed
	if !sqldriver.AddRetainedBytes(&retained, slot.reader.conn.exec.ReadReuseCapacityBytes()) ||
		!sqldriver.AddRetainedBytes(&retained, slot.reader.pointProof.retainedBytes()) ||
		!sqldriver.AddRetainedBytes(&retained, int64(cap(slot.reader.pointExecution.Key))+int64(cap(slot.reader.pointExecution.Raw))) ||
		!sqldriver.AddRetainedBytes(&retained, sqldriver.ConnReadReuseArgsBytes(&slot.reader.conn)) ||
		!sqldriver.AddRetainedBytes(&retained, int64(len(slot.key.sql))) {
		return 0, false
	}
	for i := uint8(0); i < slot.key.primaryPathCount; i++ {
		if !sqldriver.AddRetainedBytes(&retained, int64(len(slot.key.primaryPaths[i]))) {
			return 0, false
		}
	}
	return retained, sqldriver.AddRetainedCapacityBytes(&retained, cap(slot.key.paramTypes), sqldriver.ReadReuseParamTypeSize)
}

func (c *replicatedReadReuseCache) detachSlotLocked(slot *replicatedReadReuseSlot) {
	if slot == nil {
		return
	}
	replread.ReleaseRetainedLocked(&c.retained, &c.retainedAtomic, slot.retainedByte)
	c.evictions.Add(1)
	slot.active = false
	slot.generation = 0
	c.liveGen[slot.slotIdx].Store(0)
	c.liveLease[slot.slotIdx].Store(nil)
	slot.lease = nil
	slot.key = replicatedReadReuseKey{}
	slot.reader = nil
	slot.prepared = nil
	slot.cacheable = false
	slot.retainedByte = 0
	c.slotState[slot.slotIdx].V.Store(readReuseSlotIdle)
}

func (c *replicatedReadReuseCache) retire(slot *replicatedReadReuseSlot) *ReplicatedReadSession {
	if c == nil || slot == nil {
		return nil
	}
	c.mu.Lock()
	reader := slot.reader
	c.detachSlotLocked(slot)
	c.mu.Unlock()
	return reader
}

func (reader *ReplicatedReadSession) closeReuseSlot() {
	if reader != nil {
		_ = reader.conn.rowset.Close()
		_ = reader.Close()
	}
}

func (c *replicatedReadReuseCache) shutdown() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.closedAtomic.Store(true)
	var claimed [replicatedReadReuseSlotCount]int
	n := replread.ClaimParkedForShutdown(&c.slotState, &claimed)
	var retire [replicatedReadReuseSlotCount]*ReplicatedReadSession
	count := 0
	for k := 0; k < n; k++ {
		i := claimed[k]
		slot := &c.slots[i]
		if slot.reader == nil {
			c.slotState[i].V.Store(readReuseSlotIdle)
			continue
		}
		retire[count], count = slot.reader, count+1
		c.detachSlotLocked(slot)
	}
	c.mu.Unlock()
	for i := 0; i < count; i++ {
		retire[i].closeReuseSlot()
	}
}

func (reader *ReplicatedReadSession) resetForReadReuse() error {
	if reader == nil || reader.conn.db == nil {
		return ErrReplicatedReadLeaseClosed
	}
	// TODO(seam): Session/conn unexported fields (current, open, tx, state) and conn.resetForReadReuse (use ConnHost.ResetForReadReuse).
	if reader.session.current != nil || reader.conn.open {
		return sqldriver.ErrCursorOpen
	}
	if reader.conn.tx != nil {
		if err := reader.conn.tx.Rollback(); err != nil {
			return err
		}
		reader.conn.tx = nil
	}
	reader.session.state = sqldriver.SessionIdle
	reader.pointExecution.reset()
	return reader.conn.resetForReadReuse()
}
