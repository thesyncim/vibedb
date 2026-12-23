package driver

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// The reuse lane is intentionally small and private to one apply claim. It is
// a bounded optimization for RF3's repeated one-table reads, never a general
// prepared-statement cache. A request that cannot acquire a slot continues on
// the ordinary constructor/prepare path.
const (
	replicatedReadReuseSlotCount   = 16
	replicatedReadReuseMaxBytes    = 4 << 20
	replicatedReadReuseMaxSQL      = 64 << 10
	replicatedReadReuseMaxParams   = 32
	replicatedReadReuseMaxPath     = 256
	replicatedReadReuseMaxLimit    = 256
	replicatedReadReuseResultBytes = 128 << 10
)

var (
	// ErrReplicatedReadReuseUnsupported asks a caller to use the existing
	// replicated SQL path. It is not a SQL error and must never escape as an RF3
	// refusal on its own.
	ErrReplicatedReadReuseUnsupported = errors.New(
		"vibedb: replicated read reuse does not support this request",
	)
	ErrReplicatedReadLeaseClosed = errors.New(
		"vibedb: replicated read lease is closed",
	)
)

// ReplicatedReadReuseSource is the optional source interface used by the
// shard SQL adapter. A source may omit it and retain the original read path.
// The lease deliberately exposes query operations rather than its underlying
// Prepared or Session, so a caller cannot retain a cached object after release.
type ReplicatedReadReuseSource interface {
	AcquireReplicatedDataRead(
		context.Context, *replicatedstate.DataReadCut, string, []ParamType,
		bool, query.ExecOptions,
	) (*ReplicatedReadLease, error)
	AcquireReplicatedPointRead(
		context.Context, replication.RelationID, []byte, bool, []byte, [][]byte,
		string, []ParamType, bool, query.ExecOptions,
	) (*ReplicatedReadLease, error)
}

// ReplicatedReadLease owns one exclusive execution slot. Query methods are
// valid until Release, Abort, or Close. Callers should pass the execution error
// to Finish so a failed or panicking execution retires the slot.
type ReplicatedReadLease struct {
	cache      *replicatedReadReuseCache
	slot       *replicatedReadReuseSlot
	generation uint64
}

// QueryInto runs the prepared read against the current fresh cut.
func (l *ReplicatedReadLease) QueryInto(
	ctx context.Context, values []any, dst *Cursor,
) error {
	if err := l.live(); err != nil {
		return err
	}
	return l.slot.prepared.QueryInto(ctx, values, dst)
}

// QueryColumnsInto is QueryInto for a caller that takes stored columns; see
// [Prepared.QueryColumnsInto].
func (l *ReplicatedReadLease) QueryColumnsInto(
	ctx context.Context, values []any, sink query.ColumnSink, dst *Cursor,
) (streamed bool, err error) {
	if err := l.live(); err != nil {
		return false, err
	}
	return l.slot.prepared.QueryColumnsInto(ctx, values, sink, dst)
}

// QueryCandidateKeysInto runs the prepared read over caller-owned primary
// keys. The key bytes are borrowed only for this synchronous call.
func (l *ReplicatedReadLease) QueryCandidateKeysInto(
	ctx context.Context,
	values []any,
	primaryPaths [][]byte,
	keys [][]byte,
	dst *Cursor,
) error {
	if err := l.live(); err != nil {
		return err
	}
	return l.slot.prepared.QueryCandidateKeysInto(
		ctx, values, primaryPaths, keys, dst,
	)
}

// Columns returns borrowed immutable output names. They remain valid until
// Finish returns.
func (l *ReplicatedReadLease) Columns() []string {
	if l == nil || l.live() != nil {
		return nil
	}
	return l.slot.prepared.Columns()
}

// Stats reports the current execution counters without exposing the retained
// session. It is useful to diagnostics and remains valid until Finish.
func (l *ReplicatedReadLease) Stats() query.ExecStats {
	if l == nil || l.live() != nil {
		return query.ExecStats{}
	}
	return l.slot.reader.conn.exec.Stats
}

// Finish releases a successful lease into the fixed cache when err is nil.
// Any non-nil error retires its session and prepared statement. It is
// idempotent and safe to call from a defer.
func (l *ReplicatedReadLease) Finish(err error) error {
	if l == nil || l.cache == nil || l.slot == nil {
		return nil
	}
	return l.cache.finish(l, err)
}

// Release is the successful-execution spelling of Finish(nil).
func (l *ReplicatedReadLease) Release() error { return l.Finish(nil) }

// Abort retires the slot even when the caller has no execution error to pass.
func (l *ReplicatedReadLease) Abort(err error) error {
	if err == nil {
		err = ErrReplicatedReadLeaseClosed
	}
	return l.Finish(err)
}

// Close is a conservative alias for Release. Call Abort from error/panic
// cleanup when a query may have left state bound in the executor.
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
	paramTypes       []ParamType
	relation         replication.RelationID
	primaryPaths     [distribution.KeyspaceWidth]string
	primaryPathCount uint8
	schemaGeneration uint64
	allocationGen    uint64
	layoutToken      *catalogLayoutIdentity
	manifestDigest   [32]byte
}

func (k replicatedReadReuseKey) owned() replicatedReadReuseKey {
	k.sql = strings.Clone(k.sql)
	for i := uint8(0); i < k.primaryPathCount; i++ {
		k.primaryPaths[i] = strings.Clone(k.primaryPaths[i])
	}
	k.paramTypes = append([]ParamType(nil), k.paramTypes...)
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
	readReuseSlotIdle    uint32 = 0
	readReuseSlotParked  uint32 = 1
	readReuseSlotActive  uint32 = 2
	readReuseSlotClosing uint32 = 3
)

type readReuseSlotState struct {
	v atomic.Uint32
	_ [60]byte
}

type replicatedReadReuseSlot struct {
	slotIdx      uint8
	active       bool
	generation   uint64
	lease        *ReplicatedReadLease
	key          replicatedReadReuseKey
	reader       *ReplicatedReadSession
	prepared     *Prepared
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

type replicatedReadReuseStats struct {
	Hits, Misses, Evictions uint64
	RetainedSlots           int
	RetainedBytes           int64
}

func (c *replicatedReadReuseCache) stats() replicatedReadReuseStats {
	if c == nil {
		return replicatedReadReuseStats{}
	}
	stats := replicatedReadReuseStats{
		Hits:          c.hits.Load(),
		Misses:        c.misses.Load(),
		Evictions:     c.evictions.Load(),
		RetainedBytes: c.retainedAtomic.Load(),
	}
	for i := range c.slots {
		if c.slotState[i].v.Load() == readReuseSlotParked {
			stats.RetainedSlots++
		}
	}
	return stats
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

// AcquireReplicatedDataRead validates a fresh data cut, then either attaches
// it to an idle prepared slot or builds one ordinary session and preparation.
func (a *ReplicatedApply) AcquireReplicatedDataRead(
	ctx context.Context,
	cut *replicatedstate.DataReadCut,
	text string,
	parameterTypes []ParamType,
	partialAggregate bool,
	options query.ExecOptions,
) (*ReplicatedReadLease, error) {
	return a.acquireReplicatedDataRead(
		ctx, cut, text, parameterTypes, partialAggregate, options, nil,
	)
}

// AcquireReplicatedDataReadInto uses caller-owned lease storage. dst must be
// zero or finished, must not be copied while active, and must remain alive until
// Finish. The allocating API remains available for independently retained handles.
func (a *ReplicatedApply) AcquireReplicatedDataReadInto(
	ctx context.Context,
	cut *replicatedstate.DataReadCut,
	text string,
	parameterTypes []ParamType,
	partialAggregate bool,
	options query.ExecOptions,
	dst *ReplicatedReadLease,
) error {
	if dst == nil || dst.cache != nil || dst.slot != nil {
		return ErrReplicatedReadLeaseClosed
	}
	_, err := a.acquireReplicatedDataRead(
		ctx, cut, text, parameterTypes, partialAggregate, options, dst,
	)
	return err
}

func (a *ReplicatedApply) acquireReplicatedDataRead(
	ctx context.Context,
	cut *replicatedstate.DataReadCut,
	text string,
	parameterTypes []ParamType,
	partialAggregate bool,
	options query.ExecOptions,
	dst *ReplicatedReadLease,
) (*ReplicatedReadLease, error) {
	if partialAggregate || !replicatedReadReuseTextBound(text) ||
		!replicatedReadReuseParamTypesBound(parameterTypes) {
		return nil, ErrReplicatedReadReuseUnsupported
	}
	key, err := a.readReuseDataKey(text, parameterTypes, cutFenceDigest(cut))
	if err != nil {
		return nil, err
	}
	cache := a.replicatedReadReuseCache()
	if cache == nil {
		return nil, ErrReplicatedApplyClosed
	}
	slot, lease, err := cache.reserveInto(key, dst)
	if err != nil {
		return nil, err
	}
	if lease != nil {
		if bindErr := a.bindWarmDataReadSlot(ctx, cache, slot, lease, cut, key, options); bindErr != nil {
			_ = cache.finish(lease, bindErr)
			return nil, bindErr
		}
		return lease, nil
	}
	return a.acquireReplicatedDataReadCold(
		ctx, cache, slot, cut, text, parameterTypes, key, options, dst,
	)
}

func (a *ReplicatedApply) bindWarmDataReadSlot(
	ctx context.Context,
	cache *replicatedReadReuseCache,
	slot *replicatedReadReuseSlot,
	lease *ReplicatedReadLease,
	cut *replicatedstate.DataReadCut,
	key replicatedReadReuseKey,
	options query.ExecOptions,
) error {
	defer retireReplicatedReadLeaseOnPanic(cache, slot, lease)
	reader, constructErr := a.newDataReadSessionInto(
		ctx, cut, options, slot.reader,
	)
	if constructErr != nil {
		return constructErr
	}
	if reader != slot.reader {
		return ErrReplicatedReadReuseUnsupported
	}
	if _, bindErr := a.bindReplicatedReadReuseKey(key, slot.prepared); bindErr != nil {
		return bindErr
	}
	return nil
}

func (a *ReplicatedApply) acquireReplicatedDataReadCold(
	ctx context.Context,
	cache *replicatedReadReuseCache,
	slot *replicatedReadReuseSlot,
	cut *replicatedstate.DataReadCut,
	text string,
	parameterTypes []ParamType,
	key replicatedReadReuseKey,
	options query.ExecOptions,
	dst *ReplicatedReadLease,
) (*ReplicatedReadLease, error) {
	var pendingReader *ReplicatedReadSession
	defer func() {
		if cause := recover(); cause != nil {
			reader := cache.retire(slot)
			if pendingReader != reader {
				closeReplicatedReadSlot(pendingReader)
			}
			closeReplicatedReadSlot(reader)
			panic(cause)
		}
	}()

	reader, err := a.newDataReadSessionInto(ctx, cut, options, nil)
	if err != nil {
		cache.cancelReservation(slot)
		return nil, err
	}
	pendingReader = reader
	prepared, err := prepareReplicatedRead(
		ctx, reader, text, parameterTypes,
	)
	if err != nil {
		_ = reader.Close()
		cache.cancelReservation(slot)
		return nil, err
	}
	if !prepared.statement.replicatedReadReuseEligible() {
		// The bounded acquire already paid for ordinary preparation. Return a
		// one-shot lease so the adapter does not prepare the same unsupported
		// statement a second time on the fallback path; Finish always retires
		// this non-cacheable slot.
		if err := cache.install(slot, key, reader, prepared, false); err != nil {
			_ = reader.Close()
			cache.cancelReservation(slot)
			return nil, err
		}
		return cache.leaseForInto(slot, dst), nil
	}
	key, err = a.bindReplicatedReadReuseKey(key, prepared)
	if err != nil {
		if !errors.Is(err, ErrReplicatedReadReuseUnsupported) {
			_ = reader.Close()
			cache.cancelReservation(slot)
			return nil, err
		}
		if installErr := cache.install(slot, key, reader, prepared, false); installErr != nil {
			_ = reader.Close()
			cache.cancelReservation(slot)
			return nil, installErr
		}
		return cache.leaseForInto(slot, dst), nil
	}
	if err := cache.install(slot, key, reader, prepared, true); err != nil {
		_ = reader.Close()
		cache.cancelReservation(slot)
		return nil, err
	}
	return cache.leaseForInto(slot, dst), nil
}

// AcquireReplicatedPointRead is the point-read counterpart. Point bytes are
// copied only into the fresh transaction state and are released on Finish.
func (a *ReplicatedApply) AcquireReplicatedPointRead(
	ctx context.Context,
	relation replication.RelationID,
	keyBytes []byte,
	found bool,
	raw []byte,
	primaryPaths [][]byte,
	text string,
	parameterTypes []ParamType,
	partialAggregate bool,
	options query.ExecOptions,
) (*ReplicatedReadLease, error) {
	return a.acquireReplicatedPointRead(ctx, relation, keyBytes, found, raw, primaryPaths,
		text, parameterTypes, partialAggregate, options, nil, false, [32]byte{}, false)
}

// AcquireReplicatedPointReadInto uses caller-owned lease storage. dst must be
// zero or finished, must not be copied while active, and must remain alive until
// Finish. The allocating API remains available for independently retained handles.
func (a *ReplicatedApply) AcquireReplicatedPointReadInto(ctx context.Context,
	relation replication.RelationID, keyBytes []byte, found bool, raw []byte, primaryPaths [][]byte,
	text string, parameterTypes []ParamType, partialAggregate bool, options query.ExecOptions,
	dst *ReplicatedReadLease,
) error {
	if dst == nil || dst.cache != nil || dst.slot != nil {
		return ErrReplicatedReadLeaseClosed
	}
	_, err := a.acquireReplicatedPointRead(ctx, relation, keyBytes, found, raw, primaryPaths,
		text, parameterTypes, partialAggregate, options, dst, false, [32]byte{}, false)
	return err
}

// AcquireReplicatedTrustedPointReadInto is the trusted RF3 leader point-read
// fast path for a PointReadResult produced directly by Machine.PointReadInto.
// Because PointReadInto already validated key ownership against the live range
// and read a validated stored document, verifying the fence's manifest digest
// avoids re-parsing and re-validating the JSON payload before query execution.
func (a *ReplicatedApply) AcquireReplicatedTrustedPointReadInto(ctx context.Context,
	relation replication.RelationID, keyBytes []byte, point replicatedstate.PointReadResult, primaryPaths [][]byte,
	text string, parameterTypes []ParamType, partialAggregate bool, options query.ExecOptions,
	dst *ReplicatedReadLease,
) error {
	if dst == nil || dst.cache != nil || dst.slot != nil {
		return ErrReplicatedReadLeaseClosed
	}
	if point.Fence.Applied == 0 || point.Fence.RelationManifestDigest == ([32]byte{}) {
		return ErrReplicatedApplyMismatch
	}
	manifest, err := a.machine.RelationManifestDigest()
	if err != nil {
		return err
	}
	if point.Fence.RelationManifestDigest != manifest {
		return ErrReplicatedApplyMismatch
	}
	_, err = a.acquireReplicatedPointRead(ctx, relation, keyBytes, point.Found, point.Value, primaryPaths,
		text, parameterTypes, partialAggregate, options, dst, true, manifest, true)
	return err
}

func (a *ReplicatedApply) acquireReplicatedPointRead(ctx context.Context,
	relation replication.RelationID, keyBytes []byte, found bool, raw []byte, primaryPaths [][]byte,
	text string, parameterTypes []ParamType, partialAggregate bool, options query.ExecOptions,
	dst *ReplicatedReadLease, trustedPoint bool, knownManifest [32]byte, hasManifest bool,
) (*ReplicatedReadLease, error) {
	if partialAggregate || !replicatedReadReuseTextBound(text) ||
		!replicatedReadReuseParamTypesBound(parameterTypes) ||
		len(primaryPaths) == 0 || len(primaryPaths) > distribution.KeyspaceWidth {
		return nil, ErrReplicatedReadReuseUnsupported
	}
	for _, p := range primaryPaths {
		if len(p) == 0 || len(p) > replicatedReadReuseMaxPath {
			return nil, ErrReplicatedReadReuseUnsupported
		}
	}
	var manifest [32]byte
	if hasManifest {
		manifest = knownManifest
	}
	key, err := a.readReuseKey(
		relation, primaryPaths, text, parameterTypes, manifest,
	)
	if err != nil {
		return nil, err
	}
	cache := a.replicatedReadReuseCache()
	if cache == nil {
		return nil, ErrReplicatedApplyClosed
	}
	slot, lease, err := cache.reserveInto(key, dst)
	if err != nil {
		return nil, err
	}
	if lease != nil {
		if bindErr := a.bindWarmPointReadSlot(
			ctx, cache, slot, lease, relation, keyBytes, found,
			raw, primaryPaths, key, options, trustedPoint,
		); bindErr != nil {
			_ = cache.finish(lease, bindErr)
			return nil, bindErr
		}
		return lease, nil
	}
	return a.acquireReplicatedPointReadCold(
		ctx, cache, slot, relation, keyBytes, found, raw,
		primaryPaths, text, parameterTypes, key, options, dst,
	)
}

func (a *ReplicatedApply) bindWarmPointReadSlot(
	ctx context.Context,
	cache *replicatedReadReuseCache,
	slot *replicatedReadReuseSlot,
	lease *ReplicatedReadLease,
	relation replication.RelationID,
	keyBytes []byte,
	found bool,
	raw []byte,
	primaryPaths [][]byte,
	key replicatedReadReuseKey,
	options query.ExecOptions,
	trustedPoint bool,
) error {
	defer retireReplicatedReadLeaseOnPanic(cache, slot, lease)
	if constructErr := a.bindPointExecutionChecked(
		ctx, relation, keyBytes, found, raw, primaryPaths,
		options, slot.reader, trustedPoint,
	); constructErr != nil {
		return constructErr
	}
	if _, bindErr := a.bindReplicatedReadReuseKey(key, slot.prepared); bindErr != nil {
		return bindErr
	}
	return nil
}

func (a *ReplicatedApply) acquireReplicatedPointReadCold(
	ctx context.Context,
	cache *replicatedReadReuseCache,
	slot *replicatedReadReuseSlot,
	relation replication.RelationID,
	keyBytes []byte,
	found bool,
	raw []byte,
	primaryPaths [][]byte,
	text string,
	parameterTypes []ParamType,
	key replicatedReadReuseKey,
	options query.ExecOptions,
	dst *ReplicatedReadLease,
) (*ReplicatedReadLease, error) {
	var pendingReader *ReplicatedReadSession
	defer func() {
		if cause := recover(); cause != nil {
			reader := cache.retire(slot)
			if pendingReader != reader {
				closeReplicatedReadSlot(pendingReader)
			}
			closeReplicatedReadSlot(reader)
			panic(cause)
		}
	}()

	reader, err := a.newPointReadSessionInto(
		ctx, relation, keyBytes, found, raw, primaryPaths, options, nil,
	)
	if err != nil {
		cache.cancelReservation(slot)
		return nil, err
	}
	pendingReader = reader
	prepared, err := prepareReplicatedRead(
		ctx, reader, text, parameterTypes,
	)
	if err != nil {
		_ = reader.Close()
		cache.cancelReservation(slot)
		return nil, err
	}
	if !prepared.statement.replicatedReadReuseEligible() {
		if err := cache.install(slot, key, reader, prepared, false); err != nil {
			_ = reader.Close()
			cache.cancelReservation(slot)
			return nil, err
		}
		return cache.leaseForInto(slot, dst), nil
	}
	_, bindErr := a.bindReplicatedReadReuseKey(key, prepared)
	if bindErr != nil && !errors.Is(bindErr, ErrReplicatedReadReuseUnsupported) {
		_ = reader.Close()
		cache.cancelReservation(slot)
		return nil, bindErr
	}
	if err := cache.install(slot, key, reader, prepared, bindErr == nil); err != nil {
		_ = reader.Close()
		cache.cancelReservation(slot)
		return nil, err
	}
	return cache.leaseForInto(slot, dst), nil
}

func setReadPreparationCancellation(parser *sqlast.Parser, ctx context.Context, cancel *query.CancelFlag) {
	if ctx.Done() == nil && cancel == nil {
		return
	}
	parser.SetCancellationCheck(func() error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if cancel != nil && cancel.Canceled() {
			return query.ErrCanceled
		}
		return nil
	})
}

func prepareReplicatedRead(
	ctx context.Context, reader *ReplicatedReadSession, text string,
	parameterTypes []ParamType,
) (*Prepared, error) {
	reader.conn.retainReadPreparation = true
	defer func() { reader.conn.retainReadPreparation = false }()
	if len(parameterTypes) == 0 {
		return reader.Prepare(ctx, text)
	}
	return reader.PrepareWithParameterTypes(ctx, text, parameterTypes)
}

func (c *replicatedReadReuseCache) reserve(
	key replicatedReadReuseKey,
) (*replicatedReadReuseSlot, *ReplicatedReadLease, error) {
	return c.reserveInto(key, nil)
}

func (c *replicatedReadReuseCache) nextGeneration() uint64 {
	gen := c.nextGen.Add(1)
	if gen == 0 {
		gen = c.nextGen.Add(1)
	}
	return gen
}

func (c *replicatedReadReuseCache) reserveInto(key replicatedReadReuseKey, dst *ReplicatedReadLease,
) (*replicatedReadReuseSlot, *ReplicatedReadLease, error) {
	if c.closedAtomic.Load() {
		return nil, nil, ErrReplicatedApplyClosed
	}
	// Lock-free fast path: claim a parked slot atomically via CAS without
	// taking c.mu. Slot fields (key, reader, prepared) are immutable while
	// parked and exclusively owned once CAS transitions parked -> active.
	for i := range c.slots {
		if c.slotState[i].v.Load() != readReuseSlotParked {
			continue
		}
		if !c.slotState[i].v.CompareAndSwap(readReuseSlotParked, readReuseSlotActive) {
			continue
		}
		slot := &c.slots[i]
		if c.closedAtomic.Load() {
			reader := c.retire(slot)
			closeReplicatedReadSlot(reader)
			return nil, nil, ErrReplicatedApplyClosed
		}
		if slot.reader != nil && slot.key.equal(key) {
			c.hits.Add(1)
			gen := c.nextGeneration()
			slot.active, slot.generation = true, gen
			lease := dst
			if lease == nil {
				lease = &ReplicatedReadLease{}
			}
			*lease = ReplicatedReadLease{cache: c, slot: slot, generation: gen}
			slot.lease = lease
			c.liveGen[i].Store(gen)
			c.liveLease[i].Store(lease)
			return slot, lease, nil
		}
		c.slotState[i].v.Store(readReuseSlotParked)
		if c.closedAtomic.Load() && c.slotState[i].v.CompareAndSwap(readReuseSlotParked, readReuseSlotActive) {
			reader := c.retire(slot)
			closeReplicatedReadSlot(reader)
			return nil, nil, ErrReplicatedApplyClosed
		}
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, nil, ErrReplicatedApplyClosed
	}
	for i := range c.slots {
		if !c.slotState[i].v.CompareAndSwap(readReuseSlotIdle, readReuseSlotActive) {
			continue
		}
		slot := &c.slots[i]
		c.misses.Add(1)
		slot.active, slot.generation, slot.key = true, c.nextGeneration(), key.owned()
		c.mu.Unlock()
		return slot, nil, nil
	}
	// A schema/layout publication can leave an idle slot with the same SQL
	// text but a stale physical identity. Reclaim one such bounded slot so a
	// full fixed cache recovers without routing the shape forever to the cold
	// path. Close the old session after releasing cache.mu.
	for i := range c.slots {
		if !c.slotState[i].v.CompareAndSwap(readReuseSlotParked, readReuseSlotActive) {
			continue
		}
		slot := &c.slots[i]
		if slot.reader == nil || slot.key.sql != key.sql || slot.key.relation != key.relation {
			c.slotState[i].v.Store(readReuseSlotParked)
			continue
		}
		oldReader := slot.reader
		c.detachSlotLocked(slot)
		c.misses.Add(1)
		slot.active, slot.generation, slot.key = true, c.nextGeneration(), key.owned()
		c.slotState[i].v.Store(readReuseSlotActive)
		c.mu.Unlock()
		closeReplicatedReadSlot(oldReader)
		return slot, nil, nil
	}
	c.mu.Unlock()
	return nil, nil, ErrReplicatedReadReuseUnsupported
}

func (c *replicatedReadReuseCache) leaseFor(
	slot *replicatedReadReuseSlot,
) *ReplicatedReadLease {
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
	slot *replicatedReadReuseSlot,
	key replicatedReadReuseKey,
	reader *ReplicatedReadSession,
	prepared *Prepared,
	cacheable bool,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || slot == nil || !slot.active || slot.reader != nil {
		return ErrReplicatedReadReuseUnsupported
	}
	slot.key = key.owned()
	slot.reader, slot.prepared = reader, prepared
	slot.cacheable = cacheable
	return nil
}

func (c *replicatedReadReuseCache) cancelReservation(
	slot *replicatedReadReuseSlot,
) {
	c.mu.Lock()
	if slot != nil && slot.active && slot.reader == nil {
		slot.active, slot.lease, slot.key = false, nil, replicatedReadReuseKey{}
		c.slotState[slot.slotIdx].v.Store(readReuseSlotIdle)
	}
	c.mu.Unlock()
}

func (c *replicatedReadReuseCache) retireAndClose(slot *replicatedReadReuseSlot) {
	closeReplicatedReadSlot(c.retire(slot))
}

func retireReplicatedReadSlotOnPanic(c *replicatedReadReuseCache, slot *replicatedReadReuseSlot) {
	if cause := recover(); cause != nil {
		closeReplicatedReadSlot(c.retire(slot))
		panic(cause)
	}
}

func retireReplicatedReadLeaseOnPanic(
	c *replicatedReadReuseCache,
	slot *replicatedReadReuseSlot,
	lease *ReplicatedReadLease,
) {
	if cause := recover(); cause != nil {
		if lease != nil {
			lease.slot = nil
			lease.cache = nil
		}
		closeReplicatedReadSlot(c.retire(slot))
		panic(cause)
	}
}

func (c *replicatedReadReuseCache) detachAndMeasureSlot(
	slot *replicatedReadReuseSlot,
) (retained int64, keep bool, err error) {
	defer retireReplicatedReadSlotOnPanic(c, slot)
	if reader := slot.reader; reader != nil && reader.session.current != nil {
		err = reader.session.current.Close()
	}
	if slot.reader != nil && slot.reader.conn.open {
		err = errors.Join(err, ErrCursorOpen)
	}
	if err != nil {
		return 0, false, err
	}
	if !slot.cacheable {
		return 0, false, nil
	}
	if detachErr := detachReplicatedReadSlot(slot); detachErr != nil {
		if errors.Is(detachErr, ErrReplicatedReadReuseUnsupported) {
			// A stricter reset helper may decline an otherwise valid SQL read.
			// Retention eligibility must never turn successful SQL into an error.
			return 0, false, nil
		}
		return 0, false, detachErr
	}
	retained, ok := retainedReplicatedReadSlotBytes(slot)
	if !ok || retained > replicatedReadReuseMaxBytes {
		return 0, false, nil
	}
	return retained, true, nil
}

func (c *replicatedReadReuseCache) finish(
	lease *ReplicatedReadLease,
	executionErr error,
) error {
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
	// Lock-free fast return: when retained bytes are unchanged (steady state)
	// and the cache is open, park the slot directly without acquiring c.mu.
	if !c.closedAtomic.Load() && slot.retainedByte == retained &&
		slot.active && slot.lease == lease && slot.generation == gen {
		slot.lease = nil
		slot.active = false
		c.slotState[idx].v.Store(readReuseSlotParked)
		if c.closedAtomic.Load() && c.slotState[idx].v.CompareAndSwap(readReuseSlotParked, readReuseSlotActive) {
			c.retireAndClose(slot)
		}
		return nil
	}
	c.mu.Lock()
	if c.closed || !slot.active || slot.lease != lease || slot.generation != gen ||
		c.retained-slot.retainedByte > replicatedReadReuseMaxBytes-retained {
		c.mu.Unlock()
		c.retireAndClose(slot)
		return nil
	}
	c.retained += retained - slot.retainedByte
	c.retainedAtomic.Store(c.retained)
	slot.retainedByte = retained
	slot.lease = nil
	slot.active = false
	c.slotState[idx].v.Store(readReuseSlotParked)
	c.mu.Unlock()
	return nil
}

// detachReplicatedReadSlot runs without cache locks. It is the ownership
// boundary that drops every request/argument/point/rowset/Exec buffer while
// preserving the parser, typed metadata, and prepared wrapper.
func detachReplicatedReadSlot(slot *replicatedReadReuseSlot) error {
	if slot == nil || slot.reader == nil || slot.prepared == nil ||
		slot.prepared.statement == nil {
		return ErrReplicatedReadReuseUnsupported
	}
	if err := slot.prepared.statement.resetReadForReuse(); err != nil {
		return err
	}
	return slot.reader.resetForReadReuse()
}

func retainedReplicatedReadSlotBytes(
	slot *replicatedReadReuseSlot,
) (int64, bool) {
	if slot == nil || slot.reader == nil || slot.prepared == nil ||
		slot.prepared.statement == nil {
		return 0, false
	}
	retained, ok := slot.prepared.statement.readReuseRetainedBytes()
	if !ok {
		return 0, false
	}
	if len(slot.reader.session.prepared) != 1 {
		return 0, false
	}
	if _, exists := slot.reader.session.prepared[slot.prepared]; !exists {
		return 0, false
	}
	// The private map is created once with exactly one Prepared and never
	// grows. 1 KiB conservatively covers its header and single runtime group.
	// Charge the entire fixed cache per slot too, so even one parked slot
	// includes its control storage. Only scrubbed result arrays survive Exec detachment and are charged below.
	const fixed = int64(unsafe.Sizeof(ReplicatedReadSession{})) +
		int64(unsafe.Sizeof(Prepared{})) + int64(unsafe.Sizeof(replicatedReadReuseCache{})) +
		int64(unsafe.Sizeof(catalogLayoutIdentity{})) + 1024
	if retained > math.MaxInt64-fixed {
		return 0, false
	}
	retained += fixed
	if !addRetainedBytes(&retained, slot.reader.conn.exec.ReadReuseCapacityBytes()) {
		return 0, false
	}
	if !addRetainedBytes(&retained, slot.reader.pointProof.retainedBytes()) {
		return 0, false
	}
	if !addRetainedBytes(&retained, int64(cap(slot.reader.pointExecution.key))+int64(cap(slot.reader.pointExecution.raw))) {
		return 0, false
	}
	if !addRetainedBytes(&retained, int64(cap(slot.reader.conn.args))*int64(unsafe.Sizeof(any(nil)))) {
		return 0, false
	}
	if !addRetainedBytes(&retained, int64(len(slot.key.sql))) {
		return 0, false
	}
	for i := uint8(0); i < slot.key.primaryPathCount; i++ {
		if !addRetainedBytes(&retained, int64(len(slot.key.primaryPaths[i]))) {
			return 0, false
		}
	}
	if !addRetainedCapacityBytes(&retained, cap(slot.key.paramTypes), unsafe.Sizeof(ParamType(0))) {
		return 0, false
	}
	return retained, true
}

func addRetainedBytes(total *int64, value int64) bool {
	if value < 0 || *total > math.MaxInt64-value {
		return false
	}
	*total += value
	return true
}

func addRetainedCapacityBytes(total *int64, count int, element uintptr) bool {
	bytes, overflow := boundedCapacityBytes(count, element)
	return !overflow && addRetainedBytes(total, bytes)
}

func (c *replicatedReadReuseCache) detachSlotLocked(
	slot *replicatedReadReuseSlot,
) {
	if slot == nil {
		return
	}
	if slot.retainedByte > 0 {
		c.retained -= slot.retainedByte
		if c.retained < 0 {
			c.retained = 0
		}
		c.retainedAtomic.Store(c.retained)
	}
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
	c.slotState[slot.slotIdx].v.Store(readReuseSlotIdle)
}

func (c *replicatedReadReuseCache) retire(
	slot *replicatedReadReuseSlot,
) *ReplicatedReadSession {
	if c == nil || slot == nil {
		return nil
	}
	c.mu.Lock()
	reader := slot.reader
	c.detachSlotLocked(slot)
	c.mu.Unlock()
	return reader
}

func closeReplicatedReadSlot(reader *ReplicatedReadSession) {
	if reader != nil {
		// A panic can occur after queryRows opens the internal rows but before
		// Prepared publishes a Cursor in Session.current. Close that state too,
		// otherwise conn.Close refuses to release its executor and transaction.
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
	var retire [replicatedReadReuseSlotCount]*ReplicatedReadSession
	count := 0
	for i := range c.slots {
		if !c.slotState[i].v.CompareAndSwap(readReuseSlotParked, readReuseSlotClosing) {
			continue
		}
		slot := &c.slots[i]
		if slot.reader == nil {
			c.slotState[i].v.Store(readReuseSlotIdle)
			continue
		}
		retire[count], count = slot.reader, count+1
		c.detachSlotLocked(slot)
	}
	c.mu.Unlock()
	for i := 0; i < count; i++ {
		closeReplicatedReadSlot(retire[i])
	}
}

func (a *ReplicatedApply) readReuseKey(
	relation replication.RelationID,
	primaryPaths [][]byte,
	text string,
	parameterTypes []ParamType,
	manifest [32]byte,
) (replicatedReadReuseKey, error) {
	if a == nil || a.database == nil {
		return replicatedReadReuseKey{}, ErrReplicatedApplyClosed
	}
	if len(text) == 0 || len(text) > replicatedReadReuseMaxSQL {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	if len(parameterTypes) > replicatedReadReuseMaxParams {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedReadReuseKey{}, err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	if relation == 0 || layoutIdentityToken(a.database.layoutEpoch.Load()) == nil {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	var table *table
	if relation != 0 {
		if int(relation) > len(base.Relations) {
			return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
		}
		if base.Relations[int(relation)-1].Table != base.UserTable {
			return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
		}
		table = a.database.tables[base.Relations[int(relation)-1].Table]
		if table == nil || table.meta == nil || !primaryPathsMatchTable(primaryPaths, table.meta.PrimaryKey, table.meta.PrimaryKeys) {
			return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
		}
	}
	if manifest == ([32]byte{}) {
		var err error
		manifest, err = a.machine.RelationManifestDigest()
		if err != nil {
			return replicatedReadReuseKey{}, err
		}
	}
	key := replicatedReadReuseKey{
		sql: text, paramTypes: parameterTypes,
		relation: relation, primaryPathCount: uint8(len(primaryPaths)),
		schemaGeneration: uint64(base.Binding.Authority.SchemaGeneration),
		allocationGen:    uint64(base.Binding.AllocationGeneration),
		layoutToken:      layoutIdentityToken(a.database.layoutEpoch.Load()),
		manifestDigest:   manifest,
	}
	for i := range primaryPaths {
		key.primaryPaths[i] = byteview.String(primaryPaths[i])
	}
	return key, nil
}

func (a *ReplicatedApply) readReuseDataKey(
	text string, parameterTypes []ParamType, manifest [32]byte,
) (replicatedReadReuseKey, error) {
	if a == nil || a.database == nil {
		return replicatedReadReuseKey{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedReadReuseKey{}, err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil || layoutIdentityToken(a.database.layoutEpoch.Load()) == nil {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	var relation replication.RelationID
	var keyPaths [distribution.KeyspaceWidth]string
	var keyPathCount uint8
	for ordinal := range base.Relations {
		if base.Relations[ordinal].Table == base.UserTable {
			relation = replication.RelationID(ordinal + 1)
			if table := a.database.tables[base.UserTable]; table != nil && table.meta != nil {
				pks := tableMetaPrimaryKeys(table.meta)
				keyPathCount = uint8(len(pks))
				copy(keyPaths[:], pks)
			}
			break
		}
	}
	if relation == 0 || keyPathCount == 0 {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	if manifest == ([32]byte{}) {
		var err error
		manifest, err = a.machine.RelationManifestDigest()
		if err != nil {
			return replicatedReadReuseKey{}, err
		}
	}
	return replicatedReadReuseKey{
		sql: text, paramTypes: parameterTypes,
		relation: relation, primaryPaths: keyPaths, primaryPathCount: keyPathCount,
		schemaGeneration: uint64(base.Binding.Authority.SchemaGeneration),
		allocationGen:    uint64(base.Binding.AllocationGeneration),
		layoutToken:      layoutIdentityToken(a.database.layoutEpoch.Load()),
		manifestDigest:   manifest,
	}, nil
}

// bindReplicatedReadReuseKey records the physical relation proved by the
// prepared statement. The first lane admits only the apply claim's primary
// user relation, so a data read can carry an exact relation identity in its
// cache key before preparation.
func (a *ReplicatedApply) bindReplicatedReadReuseKey(
	key replicatedReadReuseKey, prepared *Prepared,
) (replicatedReadReuseKey, error) {
	if prepared == nil || prepared.statement == nil || prepared.statement.query == nil ||
		prepared.session == nil || prepared.session.conn == nil {
		return key, ErrReplicatedReadReuseUnsupported
	}
	connection := prepared.session.conn
	if connection.db != a.database || key.layoutToken == nil {
		return key, ErrReplicatedReadReuseUnsupported
	}
	if connection.pointRead != nil {
		if connection.pointRead.layout != key.layoutToken {
			return key, ErrReplicatedReadReuseUnsupported
		}
	} else if connection.tx == nil || layoutIdentityToken(connection.tx.layoutEpoch) != key.layoutToken {
		return key, ErrReplicatedReadReuseUnsupported
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return key, err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil || layoutIdentityToken(a.database.layoutEpoch.Load()) != key.layoutToken ||
		uint64(base.Binding.Authority.SchemaGeneration) != key.schemaGeneration ||
		uint64(base.Binding.AllocationGeneration) != key.allocationGen ||
		key.relation == 0 || int(key.relation) > len(base.Relations) ||
		base.Relations[int(key.relation)-1].Table != base.UserTable ||
		prepared.statement.query.Table() != base.UserTable ||
		!preparedReadPrimaryKeyMatches(prepared.statement, key) {
		return key, ErrReplicatedReadReuseUnsupported
	}
	// Never relabel an old preparation with a newly published epoch. Both the
	// attached transaction and the currently published layout must match the
	// identity captured before preparation/lookup.
	return key, nil
}

func preparedReadPrimaryKeyMatches(statement *stmt, key replicatedReadReuseKey) bool {
	if statement == nil || key.primaryPathCount == 0 {
		return false
	}
	if key.primaryPathCount == 1 {
		return preparedReadPrimaryPath(statement) == key.primaryPaths[0]
	}
	if statement.primaryRange != nil && statement.primaryRange.exactPoint &&
		int(key.primaryPathCount) == len(statement.primaryRange.paths) {
		for i := uint8(0); i < key.primaryPathCount; i++ {
			if statement.primaryRange.paths[i] != key.primaryPaths[i] {
				return false
			}
		}
		return true
	}
	return false
}

func preparedReadPrimaryPath(statement *stmt) string {
	if statement == nil {
		return ""
	}
	if statement.primaryPoint {
		return statement.pointPath
	}
	if statement.primaryRange != nil {
		return statement.primaryRange.path
	}
	return ""
}

func layoutIdentityToken(epoch *catalogLayoutEpoch) *catalogLayoutIdentity {
	if epoch == nil {
		return nil
	}
	return epoch.identity
}

func cutFenceDigest(cut *replicatedstate.DataReadCut) [32]byte {
	if cut == nil {
		return [32]byte{}
	}
	return cut.Fence().RelationManifestDigest
}

func replicatedReadReuseTextBound(text string) bool {
	return len(text) != 0 && len(text) <= replicatedReadReuseMaxSQL
}

func replicatedReadReuseParamTypesBound(types []ParamType) bool {
	if len(types) > replicatedReadReuseMaxParams {
		return false
	}
	for _, typ := range types {
		if typ >= ParamTypeInvalid {
			return false
		}
	}
	return true
}

func replicatedReadPathBound(path *sqlast.PathExpr) bool {
	var scratch [replicatedReadReuseMaxPath]byte
	return len(path.AppendPointer(scratch[:0])) <= len(scratch)
}

func (s *stmt) replicatedReadReuseEligible() bool {
	if s == nil || s.closed || s.parser == nil || s.tree == nil ||
		s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil ||
		s.tree.Explain || s.tree.Analyze || s.query == nil ||
		s.query.RequiresCatalog() || s.query.NumJoins() != 0 ||
		s.views != nil || s.catalogJoin || s.insertSource != nil || s.dependencies != nil ||
		s.mutation != nil || !serializableDirectRelationSelect(
		s.tree.Select, s.query.Table(),
	) {
		return false
	}
	selectTree := s.tree.Select
	if selectTree.Distinct || len(selectTree.GroupBy) != 0 ||
		selectTree.Having != nil || len(selectTree.Windows) != 0 ||
		selectTree.Offset != nil || len(selectTree.From) != 1 {
		return false
	}
	for i := range selectTree.Columns {
		column := &selectTree.Columns[i]
		if column.Path == nil || column.Scalar != nil || column.Window != nil ||
			column.Agg != sqlast.AggNone || len(column.Path.Segments) == 0 ||
			!replicatedReadPathBound(column.Path) {
			return false
		}
	}
	for i := range selectTree.OrderBy {
		term := &selectTree.OrderBy[i]
		if term.Scalar != nil || term.Path == nil || term.Output != 0 ||
			!replicatedReadPathBound(term.Path) {
			return false
		}
	}
	if s.primaryPoint || (s.primaryRange != nil && s.primaryRange.exactPoint) {
		// A point source has at most one row and therefore does not need a
		// literal LIMIT. Parameterized limits remain unsupported below.
	} else if s.primaryRange == nil || !s.primaryRange.coversPredicate {
		return false
	}
	if selectTree.Limit != nil {
		if selectTree.Limit.Kind != sqlast.OperandNumber {
			return false
		}
		limit, err := strconv.ParseInt(selectTree.Limit.Text, 10, 64)
		if err != nil || limit < 0 || limit > replicatedReadReuseMaxLimit {
			return false
		}
	} else if !s.primaryPoint && (s.primaryRange == nil || !s.primaryRange.exactPoint) {
		return false
	}
	return true
}

func (s *stmt) resetReadForReuse() error {
	if !s.replicatedReadReuseEligible() {
		return ErrReplicatedReadReuseUnsupported
	}
	if s.query == nil {
		return ErrReplicatedReadReuseUnsupported
	}
	if s.parser != nil {
		// The parser's cancellation hook belongs to the request context. A
		// parked preparation cannot retain it or the context graph it closes
		// over. The parser helper validates that the lexer hook is gone too.
		s.parser.SetCancellationCheck(nil)
	}
	queryBytes, ok := s.query.ResetReadBindingsForReuse()
	if !ok {
		return ErrReplicatedReadReuseUnsupported
	}
	if s.primaryRange != nil && !s.primaryRangePathOwned {
		// The program originally borrows a catalog primary-path string. Its
		// idle copy must own only these bytes, not a larger catalog source.
		s.primaryRange.path = strings.Clone(s.primaryRange.path)
		if len(s.primaryRange.paths) != 0 {
			s.primaryRange.paths = cloneStringSlice(s.primaryRange.paths)
		}
		s.primaryRangePathOwned = true
	}
	s.reuseRetainedBytes = queryBytes
	s.closed = false
	return nil
}

func (s *stmt) readReuseRetainedBytes() (int64, bool) {
	if s == nil || s.parser == nil || s.tree == nil || s.query == nil {
		return 0, false
	}
	parserBytes, ok := s.parser.ReadPreparationRetainedBytes()
	if !ok || parserBytes < 0 {
		return 0, false
	}
	queryBytes := s.reuseRetainedBytes
	if queryBytes < 0 {
		return 0, false
	}
	if parserBytes > math.MaxInt64-queryBytes {
		return 0, false
	}
	total := parserBytes + queryBytes
	if !addRetainedBytes(&total, int64(unsafe.Sizeof(*s))) || !addRetainedBytes(&total, int64(unsafe.Sizeof(*s.tree))) ||
		!addRetainedBytes(&total, int64(len(s.text))) || !addRetainedBytes(&total, int64(len(s.origText))) || !addRetainedBytes(&total, int64(len(s.pointPath))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramOrder), unsafe.Sizeof(int(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramKinds), unsafe.Sizeof(ParamKind(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.inputParamKinds), unsafe.Sizeof(ParamKind(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramTypes), unsafe.Sizeof(ParamType(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.inputParamTypes), unsafe.Sizeof(ParamType(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramPositions), unsafe.Sizeof(int(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.inputParamPositions), unsafe.Sizeof(int(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramTypePositions), unsafe.Sizeof(int(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.inputParamTypePositions), unsafe.Sizeof(int(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramTypeTargetDefaults), unsafe.Sizeof(bool(false))) ||
		!addRetainedCapacityBytes(&total, cap(s.inputParamTypeTargetDefaults), unsafe.Sizeof(bool(false))) ||
		!addRetainedCapacityBytes(&total, cap(s.paramColumnTypes), unsafe.Sizeof(sqlast.SQLType(0))) ||
		!addRetainedCapacityBytes(&total, cap(s.timestampCols), unsafe.Sizeof(sqlast.TimestampTypeKind(0))) {
		return 0, false
	}
	if s.primaryRange != nil {
		if !addRetainedBytes(&total, int64(unsafe.Sizeof(*s.primaryRange))) ||
			!addRetainedCapacityBytes(&total, cap(s.primaryRange.terms), unsafe.Sizeof(primaryRangeTerm{})) ||
			!addRetainedBytes(&total, int64(len(s.primaryRange.path))) {
			return 0, false
		}
	}
	return total, true
}

func boundedCapacityBytes(count int, element uintptr) (int64, bool) {
	if count < 0 || element == 0 {
		return 0, count < 0
	}
	if uint64(count) > uint64(math.MaxInt64)/uint64(element) {
		return 0, true
	}
	return int64(uint64(count) * uint64(element)), false
}

// resetForReadReuse drops request and execution storage while retaining the
// database handle and the address used by a prepared statement.
func (reader *ReplicatedReadSession) resetForReadReuse() error {
	if reader == nil || reader.conn.db == nil {
		return ErrReplicatedReadLeaseClosed
	}
	if reader.session.current != nil || reader.conn.open {
		return ErrCursorOpen
	}
	if reader.conn.tx != nil {
		if err := reader.conn.tx.Rollback(); err != nil {
			return err
		}
		reader.conn.tx = nil
	}
	reader.session.state = SessionIdle
	reader.pointExecution.reset()
	return reader.conn.resetForReadReuse()
}

func (c *conn) resetForReadReuse() error {
	if c == nil {
		return nil
	}
	if c.open {
		return ErrCursorOpen
	}
	var err error
	// Preserve bounded, scrubbed result/scalar arrays. Snapshots, plans and
	// cancellation pointers are released by the executor reset.
	c.exec.ResetReadForReuse(replicatedReadReuseResultBytes)
	err = errors.Join(err, c.joinSnapshot.Close(), c.insertSnapshot.Close(), c.querySnap.Close(), c.columnarSnap.Close())
	clear(c.args[:cap(c.args)])
	if cap(c.args) > replicatedReadReuseMaxParams {
		c.args = nil
	} else {
		c.args = c.args[:0]
	}
	c.pointDocs = store.Segment{}
	c.pointSource = query.ValidatedRawSource{}
	c.pointRead = nil
	c.pointRaw = nil
	c.pointKeyRaw = nil
	c.pointKeyEnds = nil
	c.pointKeys = nil
	c.fileRange = query.FileRangeSource{}
	c.matchKeys = nil
	c.insertSeeds = nil
	c.insertKeyRaw = nil
	c.insertSeen = nil
	c.insertTape = nil
	c.joinCatalog = nil
	c.joinSnapshot = durable.DatabaseSnapshot{}
	c.insertSnapshot = durable.Snapshot{}
	c.querySnap = durable.Snapshot{}
	c.querySnapInUse = false
	c.columnarSnap = durable.Snapshot{}
	c.colKeys = nil
	c.colDocs = nil
	c.rowset = rows{closed: true}
	c.tx = nil
	c.routing = nil
	c.open = false
	c.closed = false
	return err
}
