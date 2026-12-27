package shardservice

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// RF3 SQL uses the existing SQL codec and executor, with finite per-request
// bounds inside the shared server admission budget.
const (
	MaxReplicatedSQLRequestBytes = 1 << 20
	MaxReplicatedSQLResultBytes  = 4 << 20
	replicatedSQLWorkingBytes    = 8 << 20

	// A fenced SQL read can retain the query result, its owned wire cells, the
	// inner SQL frame, and the outer RF3 frame while crossing its execution and
	// write boundaries. Memory, intermediate, and aggregate execution each have
	// their own independent allowance. Each execution tier reserves all of
	// these accounts before taking a read cut; the final tier is unchanged.
	replicatedSQLResultReservationCopies   = int64(4)
	replicatedSQLWorkingReservationBudgets = int64(3)
	replicatedSQLMaximumReservationBytes   = replicatedSQLResultReservationCopies*MaxReplicatedSQLResultBytes +
		replicatedSQLWorkingReservationBudgets*replicatedSQLWorkingBytes
)

const (
	maxPooledPointReadScratchBytes = 64 << 10
	maxPooledSQLRequestSliceCap    = 32
)

type replicatedSQLLease struct {
	budget    *replicatedFrameByteBudget
	bytes     int64
	directSQL *DirectSQLTarget
	graph     *sqldriver.ReplicatedGraphProbe
	point     sqldriver.ReplicatedReadLease
	cursor    sqldriver.Cursor
	cancel    query.CancelFlag
	// memory is the attempt's reservation against the node query share.
	memory nodemem.Reservation
	// pointValue is the part of bytes charged for the located point value.
	pointValue int64
	pointBuf   []byte
	encodedBuf []byte
	pointCut   raftservice.LinearizablePointReadCut
	dataCut    raftservice.LinearizableDataReadCut
}

var replicatedSQLRequestPool = sync.Pool{
	New: func() any {
		return &ShardRequest{}
	},
}

func acquirePooledShardRequest() *ShardRequest {
	return replicatedSQLRequestPool.Get().(*ShardRequest)
}

func releasePooledShardRequest(req *ShardRequest) {
	if req == nil {
		return
	}
	params := pooledRequestSlice(req.Params, maxPooledSQLRequestSliceCap)
	types := pooledRequestSlice(req.ParamTypes, maxPooledSQLRequestSliceCap)
	paths := pooledRequestSlice(req.PrimaryKeyRead.PrimaryPaths, MaxPrimaryKeyPaths)
	keys := pooledRequestSlice(req.PrimaryKeyRead.Keys, maxPooledSQLRequestSliceCap)
	scopes := pooledRequestSlice(req.AccessScopes, maxPooledSQLRequestSliceCap)
	tuples := pooledRequestSlice(req.GlobalIndexLookup.KeyTuples, maxPooledSQLRequestSliceCap)

	*req = ShardRequest{}
	req.Params = params
	req.ParamTypes = types
	req.PrimaryKeyRead.PrimaryPaths = paths
	req.PrimaryKeyRead.Keys = keys
	req.AccessScopes = scopes
	req.GlobalIndexLookup.KeyTuples = tuples
	replicatedSQLRequestPool.Put(req)
}

// Drop oversized buffers and clear every borrowed reference before reuse.
func pooledRequestSlice[T any](buf []T, limit int) []T {
	if cap(buf) == 0 || cap(buf) > limit {
		return nil
	}
	clear(buf[:cap(buf)])
	return buf[:0]
}

var replicatedSQLLeasePool = sync.Pool{
	New: func() any {
		return &replicatedSQLLease{}
	},
}

func acquireReplicatedSQLLease(budget *replicatedFrameByteBudget, bytes int64) *replicatedSQLLease {
	lease := replicatedSQLLeasePool.Get().(*replicatedSQLLease)
	lease.budget = budget
	lease.bytes = bytes
	return lease
}

// AdmitRead implements replicatedstate.PointReadAdmission for the point
// source: once the row is located it charges the value's exact length against
// the SQL frame budget before the value is copied, replacing the charge of a
// discarded earlier attempt. It never waits; a full budget refuses the read.
func (l *replicatedSQLLease) AdmitRead(valueBytes int) bool {
	if l.budget == nil || valueBytes < 0 {
		return false
	}
	if l.pointValue != 0 {
		l.budget.releaseSQL(l.pointValue)
		l.bytes -= l.pointValue
		l.pointValue = 0
	}
	if valueBytes == 0 {
		return true
	}
	charge := int64(valueBytes)
	if !l.budget.tryReserveSQL(charge) {
		return false
	}
	l.bytes += charge
	l.pointValue = charge
	return true
}

func (l *replicatedSQLLease) Release() {
	if l.budget != nil {
		l.budget.releaseSQL(l.bytes)
		l.budget = nil
		l.bytes = 0
		l.pointValue = 0
		l.directSQL = nil
		l.pointCut = raftservice.LinearizablePointReadCut{}
		_ = l.dataCut.Close()
		if cap(l.pointBuf) > maxPooledPointReadScratchBytes {
			l.pointBuf = nil
		} else {
			l.pointBuf = l.pointBuf[:0]
		}
		if len(l.encodedBuf) != 0 {
			clear(l.encodedBuf)
		}
		if cap(l.encodedBuf) > maxPooledPointReadScratchBytes {
			l.encodedBuf = nil
		} else {
			l.encodedBuf = l.encodedBuf[:0]
		}
		replicatedSQLLeasePool.Put(l)
	}
}

// Hints affect only the initial reservation, never plans, rows, authorization,
// deadlines or result limits. Different parameters/schema generations may need
// more memory and still escalate normally. Fixed direct-mapped atomic storage
// avoids global mutex contention and SHA-256 overhead on every read.
type replicatedSQLBudgetHints struct {
	entries [256]atomic.Uint64
}

func hashSQLBudgetKey(sql string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(sql); i++ {
		h ^= uint64(sql[i])
		h *= prime64
	}
	if h&^uint64(0xff) == 0 {
		h |= 1 << 8
	}
	return h
}

func (hints *replicatedSQLBudgetHints) lookup(key uint64) int {
	entry := hints.entries[byte(key^(key>>8))].Load()
	if entry&^uint64(0xff) == key&^uint64(0xff) {
		tier := int(entry & 0xff)
		if tier < len(replicatedSQLTiers) {
			return tier
		}
	}
	return 0
}

func (hints *replicatedSQLBudgetHints) record(key uint64, tier int) {
	if tier <= 0 || tier >= len(replicatedSQLTiers) {
		return
	}
	tag := key &^ uint64(0xff)
	slot := &hints.entries[byte(key^(key>>8))]
	for {
		cur := slot.Load()
		if cur&^uint64(0xff) == tag && int(cur&0xff) >= tier {
			return
		}
		if slot.CompareAndSwap(cur, tag|uint64(tier)) {
			return
		}
	}
}

type replicatedSQLBudget struct {
	resultBytes  int
	workingBytes int64
	// spillBytes is the run-file quota: zero selects the engine default.
	// An attempt that may continue as a cursor allows no spill, so work
	// beyond its tier moves to the cursor instead of spilling twice.
	spillBytes int64
}

// Each failed read-only attempt releases its complete workspace and cut before
// the next reservation. No provisional rows escape. The final tier preserves
// the old maximum allowance; small queries no longer reserve that maximum.
var replicatedSQLTiers = [...]replicatedSQLBudget{
	{resultBytes: 64 << 10, workingBytes: 256 << 10},
	{resultBytes: 256 << 10, workingBytes: 1 << 20},
	{resultBytes: 1 << 20, workingBytes: 4 << 20},
	{resultBytes: MaxReplicatedSQLResultBytes, workingBytes: replicatedSQLWorkingBytes},
}

func (budget replicatedSQLBudget) reservationBytesChecked(extra uint32) (int64, bool) {
	if budget.resultBytes < 0 || budget.workingBytes < 0 {
		return 0, false
	}
	result := int64(budget.resultBytes)
	working := budget.workingBytes
	if result > math.MaxInt64/replicatedSQLResultReservationCopies ||
		working > math.MaxInt64/replicatedSQLWorkingReservationBudgets {
		return 0, false
	}
	result *= replicatedSQLResultReservationCopies
	working *= replicatedSQLWorkingReservationBudgets
	if result > math.MaxInt64-working {
		return 0, false
	}
	result += working
	extraBytes := int64(extra)
	if result > math.MaxInt64-extraBytes {
		return 0, false
	}
	return result + extraBytes, true
}

func (budget replicatedSQLBudget) canGrow(err error, maximum int) bool {
	if budget.resultBytes < maximum && errors.Is(err, query.ErrResultBudget) {
		var result *query.ResultBudgetError
		// A caller row cap is independent of memory and must not trigger a rerun.
		return errors.As(err, &result) && !(result.RowLimit >= 0 && result.Rows > result.RowLimit)
	}
	return budget.workingBytes < replicatedSQLWorkingBytes && (errors.Is(err, query.ErrWorkBudget) || errors.Is(err, query.ErrIntermediateBudget) ||
		errors.Is(err, query.ErrAggregateBudget) || errors.Is(err, query.ErrJoinPairBudget))
}

// sqlLimit leaves native frame capacity outside SQL execution reservations.
// Small custom budgets retain their previous ability to run one maximum query.
func (budget *replicatedFrameByteBudget) sqlLimit() int64 {
	return min(budget.limit, max(replicatedSQLMaximumReservationBytes, budget.limit-defaultReplicatedNativeFrameHeadroom))
}

// tryReserveSQL atomically reserves SQL and shared frame capacity without
// acquiring waitMu. Failed reservations never retain partial capacity.
func (budget *replicatedFrameByteBudget) tryReserveSQL(bytes int64) bool {
	limit := budget.sqlLimit()
	if bytes <= 0 || bytes > limit {
		return false
	}
	if next := budget.sqlUsed.Add(bytes); next >= bytes && next <= limit {
		if budget.reserve(bytes) {
			return true
		}
	}
	budget.sqlUsed.Add(-bytes)
	return false
}

func (budget *replicatedFrameByteBudget) releaseSQL(bytes int64) {
	budget.sqlUsed.Add(-bytes)
	budget.release(bytes)
}

// reserveSQL applies bounded backpressure before taking a ReadIndex cut. Waiting
// requests retain only their already charged wire frames, never SQL workspaces
// or snapshots. Native operations retain nonblocking shared-frame admission.
func (budget *replicatedFrameByteBudget) reserveSQL(ctx context.Context, bytes int64) bool {
	if budget == nil || bytes <= 0 || bytes > budget.sqlLimit() || ctx.Err() != nil {
		return false
	}
	if budget.waiters.Load() == 0 && budget.tryReserveSQL(bytes) {
		return true
	}
	budget.waitMu.Lock()
	if budget.waiters.Load() >= 16 {
		budget.waitMu.Unlock()
		return false
	}
	budget.waiters.Add(1)
	defer budget.waiters.Add(-1)
	for {
		if ctx.Err() != nil {
			budget.waitMu.Unlock()
			return false
		}
		if budget.tryReserveSQL(bytes) {
			budget.waitMu.Unlock()
			return true
		}
		if budget.changed == nil {
			budget.changed = make(chan struct{})
		}
		changed := budget.changed
		budget.waitMu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-changed:
		}
		budget.waitMu.Lock()
	}
}

// beginReplicatedSQLMemory starts one SQL attempt's reservation against the
// installed node ledger and binds its shed signal into the attempt's flag.
// It returns the reservation for ExecOptions.Memory, or nil when the node has
// no memory plan.
func beginReplicatedSQLMemory(memory *nodemem.Reservation, flag *query.CancelFlag) *nodemem.Reservation {
	memory.Begin(nodemem.Installed())
	if !memory.Active() {
		return nil
	}
	flag.BindShed(memory.ShedSignal())
	return memory
}

// endReplicatedSQLMemory reports a shed attempt as nodemem.ErrQueryShed
// rather than a cancellation, unbinds the shed signal before the pooled flag
// can be reused, and returns every byte the attempt charged.
func endReplicatedSQLMemory(memory *nodemem.Reservation, flag *query.CancelFlag, err error) error {
	if !memory.Active() {
		return err
	}
	if err != nil && memory.Shed() && errors.Is(err, query.ErrCanceled) {
		err = nodemem.ErrQueryShed
	}
	flag.BindShed(nil)
	memory.Release()
	return err
}
