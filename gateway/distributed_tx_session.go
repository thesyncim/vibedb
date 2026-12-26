package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	defaultDistributedMaxDocBytes = 1 << 20
	distributedStmtSavepointName  = "\x00stmt"
)

// EncodeDistributedKey encodes the row key of a single-column string primary
// key. Every primary key is stored as table, NUL, NUL, then the typed
// orderedkey tuple the memory and file engines use, so a key alone names its
// row and its shard.
func EncodeDistributedKey(table, pk string) []byte {
	ordered, _ := orderedkey.AppendStringString(nil, pk, orderedkey.Ascending)
	return EncodeDistributedOrderedKey(table, ordered)
}

// EncodeDistributedNumberKey encodes the row key of a single-column numeric
// primary key spelled as number.
func EncodeDistributedNumberKey(table, number string) []byte {
	ordered, _ := orderedkey.AppendNumberString(nil, number, orderedkey.Ascending)
	return EncodeDistributedOrderedKey(table, ordered)
}

// AppendDistributedOrderedKey appends (table, orderedKey) to dst, where
// orderedKey is the orderedkey tuple of the row's primary key. The NUL after
// the table separator keeps every row key inside AppendDistributedTablePrefix(dst, table).
func AppendDistributedOrderedKey(dst []byte, table string, orderedKey []byte) []byte {
	dst = append(dst, table...)
	dst = append(dst, 0, 0)
	return append(dst, orderedKey...)
}

// EncodeDistributedOrderedKey encodes (table, orderedKey), where orderedKey is
// the orderedkey tuple of the row's primary key. The NUL after the table
// separator keeps every row key inside EncodeDistributedTablePrefix(table).
func EncodeDistributedOrderedKey(table string, orderedKey []byte) []byte {
	return AppendDistributedOrderedKey(make([]byte, 0, len(table)+2+len(orderedKey)), table, orderedKey)
}

// AppendDistributedTablePrefix appends the byte prefix matching all keys of table to dst.
func AppendDistributedTablePrefix(dst []byte, table string) []byte {
	dst = append(dst, table...)
	return append(dst, 0)
}

// EncodeDistributedTablePrefix returns the byte prefix matching all keys of table.
func EncodeDistributedTablePrefix(table string) []byte {
	return AppendDistributedTablePrefix(make([]byte, 0, len(table)+1), table)
}

// DecodeDistributedKey splits an encoded row key into its table and, for a
// single-column primary key, the key's text (a string or a number's canonical
// spelling). A composite key reports ok with an empty pk.
func DecodeDistributedKey(encoded []byte) (table, pk string, ok bool) {
	name, raw, ok := splitDistributedKey(encoded)
	if !ok {
		return "", "", false
	}
	comp, text, next, err := orderedkey.DecodeComponent(nil, raw, 0)
	if err != nil {
		return "", "", false
	}
	if next == len(raw) {
		pk = string(text[comp.PayloadStart:comp.PayloadEnd])
	}
	return strings.Clone(name), pk, true
}

// splitDistributedKey splits table, NUL, NUL, tuple. Both results borrow
// encoded until the caller reuses its buffer.
func splitDistributedKey(encoded []byte) (table string, orderedKey []byte, ok bool) {
	sep := bytes.IndexByte(encoded, 0)
	if sep <= 0 || sep+2 >= len(encoded) || encoded[sep+1] != 0 {
		return "", nil, false
	}
	return byteview.String(encoded[:sep]), encoded[sep+2:], true
}

func appendOrderedTupleKey(dst []byte, scalars []distribution.Scalar) ([]byte, error) {
	key, ok := appendReplicatedSQLTupleKey(dst, scalars)
	if !ok || len(key) == len(dst) {
		return dst, ErrReplicatedTransaction
	}
	return key, nil
}

func encodeOrderedTupleKey(scalars []distribution.Scalar) ([]byte, error) {
	var buf [replication.MaxMutationKeyBytes]byte
	key, err := appendOrderedTupleKey(buf[:0], scalars)
	if err != nil {
		return nil, err
	}
	return bytes.Clone(key), nil
}

// appendTableDistributedKey appends the stored key of a row to dst and returns
// the appended key and the "\x00"+tuple string rows are matched by.
func appendTableDistributedKey(dst []byte, table string, orderedKey []byte) ([]byte, string, error) {
	if len(orderedKey) == 0 {
		return dst, "", ErrReplicatedTransaction
	}
	start := len(dst)
	dst = AppendDistributedOrderedKey(dst, table, orderedKey)
	key := dst[start:]
	return dst, byteview.String(key[len(table)+1:]), nil
}

// encodeTableDistributedKey returns the stored key of a row and the
// "\x00"+tuple string rows are matched by. Every primary key, single-column
// included, is stored in the one typed orderedkey encoding the memory and file
// engines use, so a key alone names its row and its shard.
func encodeTableDistributedKey(table string, orderedKey []byte) ([]byte, string, error) {
	if len(orderedKey) == 0 {
		return nil, "", ErrReplicatedTransaction
	}
	key := EncodeDistributedOrderedKey(table, orderedKey)
	return key, byteview.String(key[len(table)+1:]), nil
}

// decodePrimaryKeyScalars decodes an orderedkey tuple into placement
// scalars, for the paths that still ship a key as SQL parameters. Numbers
// come back in canonical spelling, which compares equal to every spelling
// that encodes the same key. A bool or malformed component is refused.
func decodePrimaryKeyScalars(orderedKey []byte) ([]distribution.Scalar, error) {
	return appendPrimaryKeyScalars(nil, orderedKey)
}

func appendPrimaryKeyScalars(scalars []distribution.Scalar, orderedKey []byte) ([]distribution.Scalar, error) {
	base := len(scalars)
	var scratch [128]byte
	text := scratch[:0]
	for off := 0; off < len(orderedKey); {
		c, out, next, err := orderedkey.DecodeComponent(text[:0], orderedKey, off)
		if err != nil {
			return nil, err
		}
		text = out
		payload := string(out[c.PayloadStart:c.PayloadEnd])
		switch {
		case c.Descending:
			return nil, orderedkey.ErrMalformedKey
		case c.Kind == orderedkey.KindString:
			scalars = append(scalars, distribution.NewString(payload))
		case c.Kind == orderedkey.KindNumber:
			sc, err := distribution.NewNumber(payload)
			if err != nil {
				return nil, err
			}
			scalars = append(scalars, sc)
		default:
			return nil, ErrReplicatedTransaction
		}
		off = next
	}
	if len(scalars) == base {
		return nil, ErrReplicatedTransaction
	}
	return scalars, nil
}

// pointForOrderedCompositeKey routes a row's orderedkey tuple. The tuple is
// already the placement mapper's canonical encoding, so routing hashes the
// key bytes in place: no decode, no scalars, no allocation.
func pointForOrderedCompositeKey(orderedKey []byte, arity int, bucketBits uint8) (distribution.KeyspacePoint, error) {
	point, consumed, ok := distribution.NativePointForEncodedTuplePrefix(orderedKey, arity, bucketBits)
	if !ok || consumed != len(orderedKey) {
		return distribution.KeyspacePoint{}, ErrReplicatedTransaction
	}
	return point, nil
}

// DistributedShardGroupID maps a (distribution, shard) pair deterministically to
// a non-zero 64-bit participant group ID for distributedtxn.InteractiveCoordinator.
func DistributedShardGroupID(dist distribution.DistributionName, shard distribution.ShardID) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := range len(dist) {
		h ^= uint64(dist[i])
		h *= prime64
	}
	h ^= 0
	h *= prime64
	for i := range len(shard) {
		h ^= uint64(shard[i])
		h *= prime64
	}
	if h == 0 {
		return 1
	}
	return h
}

// ShardParticipantAdapter bridges distributedtxn.ParticipantStore,
// SingleGroupCommitter, and key paging to shard-level MVCC storage
// with optional hooks for shard RPC forwarding, observability, and fault testing.
type ShardParticipantAdapter struct {
	Store distributedtxn.ParticipantStore

	OnReadMVCC          func(ctx context.Context, groupID uint64, key []byte, cut hlc.ReadCut, readerTxnID uint64) error
	OnStageIntents      func(ctx context.Context, groupID uint64, txnID uint64, readTS, commitTS hlc.Timestamp, intents []distributedtxn.WriteIntent) error
	OnValidateReads     func(ctx context.Context, groupID uint64, txnID uint64, readTS, commitTS hlc.Timestamp, readKeys [][]byte) error
	OnResolveIntent     func(ctx context.Context, groupID uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error
	OnCommitSingleGroup func(ctx context.Context, groupID uint64, txnID uint64, readTS, commitTS hlc.Timestamp, readKeys [][]byte, intents []distributedtxn.WriteIntent) error
}

// NewShardParticipantAdapter wraps store (or a fresh MemoryParticipantStore if nil).
func NewShardParticipantAdapter(store distributedtxn.ParticipantStore) *ShardParticipantAdapter {
	if store == nil {
		store = distributedtxn.NewMemoryParticipantStore()
	}
	return &ShardParticipantAdapter{Store: store}
}

// ReadMVCC implements distributedtxn.ParticipantStore.
func (a *ShardParticipantAdapter) ReadMVCC(
	ctx context.Context,
	groupID uint64,
	key []byte,
	cut hlc.ReadCut,
	readerTxnID uint64,
) (distributedtxn.ParticipantReadResult, error) {
	if a.OnReadMVCC != nil {
		if err := a.OnReadMVCC(ctx, groupID, key, cut, readerTxnID); err != nil {
			return distributedtxn.ParticipantReadResult{}, err
		}
	}
	return a.Store.ReadMVCC(ctx, groupID, key, cut, readerTxnID)
}

// StageIntents implements distributedtxn.ParticipantStore.
func (a *ShardParticipantAdapter) StageIntents(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS, commitTS hlc.Timestamp,
	intents []distributedtxn.WriteIntent,
) error {
	if a.OnStageIntents != nil {
		if err := a.OnStageIntents(ctx, groupID, txnID, readTS, commitTS, intents); err != nil {
			return err
		}
	}
	return a.Store.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents)
}

// ValidateReads implements distributedtxn.ParticipantStore.
func (a *ShardParticipantAdapter) ValidateReads(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS, commitTS hlc.Timestamp,
	readKeys [][]byte,
) error {
	if a.OnValidateReads != nil {
		if err := a.OnValidateReads(ctx, groupID, txnID, readTS, commitTS, readKeys); err != nil {
			return err
		}
	}
	return a.Store.ValidateReads(ctx, groupID, txnID, readTS, commitTS, readKeys)
}

// ResolveIntent implements distributedtxn.ParticipantStore.
func (a *ShardParticipantAdapter) ResolveIntent(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	commitTS hlc.Timestamp,
	commit bool,
) error {
	if a.OnResolveIntent != nil {
		if err := a.OnResolveIntent(ctx, groupID, txnID, commitTS, commit); err != nil {
			return err
		}
	}
	return a.Store.ResolveIntent(ctx, groupID, txnID, commitTS, commit)
}

// CommitSingleGroup implements distributedtxn.SingleGroupCommitter when the
// wrapped store supports single-group atomic 1PC commits.
func (a *ShardParticipantAdapter) CommitSingleGroup(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS, commitTS hlc.Timestamp,
	readKeys [][]byte,
	intents []distributedtxn.WriteIntent,
) error {
	if a.OnCommitSingleGroup != nil {
		if err := a.OnCommitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, intents); err != nil {
			return err
		}
	}
	if committer, ok := a.Store.(distributedtxn.SingleGroupCommitter); ok {
		return committer.CommitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, intents)
	}
	if err := a.Store.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents); err != nil {
		return err
	}
	if len(readKeys) > 0 {
		if err := a.Store.ValidateReads(ctx, groupID, txnID, readTS, commitTS, readKeys); err != nil {
			_ = a.Store.ResolveIntent(context.WithoutCancel(ctx), groupID, txnID, commitTS, false)
			return err
		}
	}
	return a.Store.ResolveIntent(context.WithoutCancel(ctx), groupID, txnID, commitTS, true)
}

// SupportsReadSpans reports whether the wrapped participant validates
// read spans.
func (a *ShardParticipantAdapter) SupportsReadSpans() bool {
	return distributedtxn.CanValidateSpans(a.Store)
}

// MarkReadSpan implements distributedtxn.ReadSpanValidator.
func (a *ShardParticipantAdapter) MarkReadSpan(ctx context.Context, groupID uint64, prefix []byte, readTS hlc.Timestamp) error {
	v, ok := a.Store.(distributedtxn.ReadSpanValidator)
	if !ok {
		return fmt.Errorf("gateway: participant store %T does not validate read spans", a.Store)
	}
	return v.MarkReadSpan(ctx, groupID, prefix, readTS)
}

// ValidateReadSpans implements distributedtxn.ReadSpanValidator.
func (a *ShardParticipantAdapter) ValidateReadSpans(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS, commitTS hlc.Timestamp,
	spans distributedtxn.ReadSpanSet,
) error {
	v, ok := a.Store.(distributedtxn.ReadSpanValidator)
	if !ok {
		return fmt.Errorf("gateway: participant store %T does not validate read spans", a.Store)
	}
	return v.ValidateReadSpans(ctx, groupID, txnID, readTS, commitTS, spans)
}

// CommitSingleGroupSpans implements distributedtxn.SingleGroupSpanCommitter.
func (a *ShardParticipantAdapter) CommitSingleGroupSpans(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS, commitTS hlc.Timestamp,
	readKeys [][]byte,
	spans distributedtxn.ReadSpanSet,
	intents []distributedtxn.WriteIntent,
) error {
	if a.OnCommitSingleGroup != nil {
		if err := a.OnCommitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, intents); err != nil {
			return err
		}
	}
	if committer, ok := a.Store.(distributedtxn.SingleGroupSpanCommitter); ok {
		return committer.CommitSingleGroupSpans(ctx, groupID, txnID, readTS, commitTS, readKeys, spans, intents)
	}
	if err := a.Store.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents); err != nil {
		return err
	}
	err := a.Store.ValidateReads(ctx, groupID, txnID, readTS, commitTS, readKeys)
	if err == nil {
		err = a.ValidateReadSpans(ctx, groupID, txnID, readTS, commitTS, spans)
	}
	if err != nil {
		_ = a.Store.ResolveIntent(context.WithoutCancel(ctx), groupID, txnID, commitTS, false)
		return err
	}
	return a.Store.ResolveIntent(context.WithoutCancel(ctx), groupID, txnID, commitTS, true)
}

// SupportsKeyPages reports the capability of the wrapped participant.
func (a *ShardParticipantAdapter) SupportsKeyPages() bool {
	return distributedtxn.CanPageKeys(a.Store)
}

// ScanKeyPageInto keeps paging at the storage layer, including the memory
// participant's scratch-backed fast path.
func (a *ShardParticipantAdapter) ScanKeyPageInto(ctx context.Context, groupID uint64, prefix, after []byte, limit int, scratch *distributedtxn.ScanScratch) ([][]byte, []byte, error) {
	return distributedtxn.ReadKeyPage(ctx, a.Store, groupID, prefix, after, limit, scratch)
}

// ScanColumnPageInto forwards single-round-trip paged column scans when the
// wrapped store implements distributedtxn.ParticipantColumnPager.
func (a *ShardParticipantAdapter) ScanColumnPageInto(
	ctx context.Context,
	groupID uint64,
	prefix, after []byte,
	columns []string,
	cut hlc.ReadCut,
	readerTxnID uint64,
	limit int,
	dst *distributedtxn.ColumnPage,
) ([]byte, error) {
	if cp, ok := a.Store.(distributedtxn.ParticipantColumnPager); ok {
		return cp.ScanColumnPageInto(ctx, groupID, prefix, after, columns, cut, readerTxnID, limit, dst)
	}
	return nil, distributedtxn.ErrColumnPageFallback
}

// CleanupTxn forwards per-transaction cleanup when the wrapped store
// implements distributedtxn.ParticipantTxnCleaner.
func (a *ShardParticipantAdapter) CleanupTxn(txnID uint64) {
	if cleaner, ok := a.Store.(distributedtxn.ParticipantTxnCleaner); ok {
		cleaner.CleanupTxn(txnID)
	}
}

// AcquireRowLocks forwards distributed row-lock acquisition to the wrapped store.
func (a *ShardParticipantAdapter) AcquireRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	ownerTS hlc.Timestamp,
	req distributedtxn.RowLockAcquireRequest,
) (distributedtxn.RowLockResult, error) {
	if locker, ok := a.Store.(distributedtxn.ParticipantRowLocker); ok {
		return locker.AcquireRowLocks(ctx, groupID, txnID, ownerTS, req)
	}
	return distributedtxn.RowLockResult{}, fmt.Errorf("gateway: participant store %T does not implement ParticipantRowLocker", a.Store)
}

// ReleaseRowLocks forwards distributed row-lock release to the wrapped store.
func (a *ShardParticipantAdapter) ReleaseRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	keys [][]byte,
) error {
	if locker, ok := a.Store.(distributedtxn.ParticipantRowLocker); ok {
		return locker.ReleaseRowLocks(ctx, groupID, txnID, keys)
	}
	return nil
}

// SettleRowLockHolder forwards a remote holder settle when the wrapped
// store supports it.
func (a *ShardParticipantAdapter) SettleRowLockHolder(
	ctx context.Context,
	groupID uint64,
	holder distributedtxn.ID,
) (bool, time.Time) {
	if settler, ok := a.Store.(distributedtxn.RowLockHolderSettler); ok {
		return settler.SettleRowLockHolder(ctx, groupID, holder)
	}
	return false, time.Time{}
}

// RenewRowLocks forwards distributed row-lock lease renewal to the wrapped store.
func (a *ShardParticipantAdapter) RenewRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	leaseTTL time.Duration,
) (bool, error) {
	if locker, ok := a.Store.(distributedtxn.ParticipantRowLocker); ok {
		return locker.RenewRowLocks(ctx, groupID, txnID, leaseTTL)
	}
	return true, nil
}

// VerifyRowLocks forwards distributed row-lock verification to the wrapped store.
func (a *ShardParticipantAdapter) VerifyRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	keys [][]byte,
) (distributedtxn.RowLockResult, error) {
	if locker, ok := a.Store.(distributedtxn.ParticipantRowLocker); ok {
		return locker.VerifyRowLocks(ctx, groupID, txnID, keys)
	}
	return distributedtxn.RowLockResult{}, fmt.Errorf("gateway: participant store %T does not implement ParticipantRowLocker", a.Store)
}

// RecordLockedPreimage forwards post-lock preimage recording when supported.
func (a *ShardParticipantAdapter) RecordLockedPreimage(groupID uint64, txnID uint64, key []byte, found bool, val []byte) {
	if rec, ok := a.Store.(lockedPreimageRecorder); ok {
		rec.RecordLockedPreimage(groupID, txnID, key, found, val)
	}
}

// DistributedTxSession binds one active interactive distributed SQL transaction
// to a gateway Executor's shard catalog and a distributedtxn.InteractiveCoordinator.
type DistributedTxSession struct {
	executor       *Executor
	coord          *distributedtxn.InteractiveCoordinator
	txn            *distributedtxn.InteractiveTxn
	readOnly       bool
	triggerDepth   int
	batch          *transitionBatch
	triggerInvoker *postgresSession
	isolation      driver.IsolationLevel
	lockTimeout    time.Duration
	savepointNames []string
	// cascades are the statements whose referential actions wait for their
	// own AFTER triggers.
	cascades []*clusterForeignKeys
	// statement holds the triggers of the running write statement.
	statement *clusterTriggers
}

// SetLockTimeout configures the per-statement row-lock wait timeout (PostgreSQL lock_timeout).
// A duration <= 0 disables the explicit lock timeout (waiting until unlocked or ctx cancels).
func (s *DistributedTxSession) SetLockTimeout(d time.Duration) {
	if s == nil {
		return
	}
	s.lockTimeout = d
}

// SetWriteLimits applies changed per-transaction write limits to the open
// transaction.
func (s *DistributedTxSession) SetWriteLimits(keys, bytes int64) {
	if s == nil || s.txn == nil {
		return
	}
	s.txn.SetWriteLimits(keys, bytes)
}

// IsClean reports whether the session's transaction is active and has neither
// staged writes nor recorded reads.
func (s *DistributedTxSession) IsClean() bool {
	return s != nil && s.txn != nil && s.txn.IsClean()
}

// endDistributedStatement ends a statement begun with EnterStatement. The
// idle window restarts here, so this is where the row-lock leases must be
// seen to cover it: they are renewed inline when due, with no renewal
// goroutine. An expired transaction is reported by its next call.
func endDistributedStatement(ctx context.Context, txn *distributedtxn.InteractiveTxn, token uint32) {
	txn.ExitStatement(token)
	_ = txn.RenewRowLocksIfDue(ctx)
}

// Expired reports whether the underlying interactive transaction expired
// after its idle timeout, settling it inline if its idle window is spent.
func (s *DistributedTxSession) Expired(ctx context.Context) bool {
	return s != nil && s.txn != nil && s.txn.Expired(ctx)
}

// DistributedTxWorkspace stores one transaction. Never copy it after first use.
type DistributedTxWorkspace struct {
	session DistributedTxSession
	txn     distributedtxn.InteractiveTxn
}

// BeginDistributedTxInto borrows dst until Commit or Rollback completes.
// All session and Txn references must be discarded before reusing dst.
func (e *Executor) BeginDistributedTxInto(ctx context.Context, coord *distributedtxn.InteractiveCoordinator, opts driver.TxOptions, dst *DistributedTxWorkspace) (*DistributedTxSession, error) {
	if e == nil || e.catalog == nil || e.catalog.Current() == nil {
		return nil, ErrNoCatalog
	}
	if coord == nil || dst == nil {
		return nil, distributedtxn.ErrInvalidConfig
	}
	beginOpts := distributedtxn.BeginOptions{
		ReadOnly:      opts.ReadOnly,
		MaxWriteKeys:  opts.MaxWriteKeys,
		MaxWriteBytes: opts.MaxWriteBytes,
	}
	switch opts.Isolation {
	case driver.IsolationDefault, driver.IsolationReadCommitted:
		// Use coordinator default isolation.
	case driver.IsolationRepeatableRead:
		iso := distributedtxn.IsolationSnapshot
		beginOpts.Isolation = &iso
	case driver.IsolationSerializable:
		iso := distributedtxn.IsolationSerializable
		beginOpts.Isolation = &iso
	default:
		return nil, fmt.Errorf("%w: unsupported isolation level %v", driver.ErrUnsupportedIsolation, opts.Isolation)
	}
	if err := coord.BeginInto(ctx, beginOpts, &dst.txn); err != nil {
		return nil, err
	}
	session := &dst.session
	session.executor, session.coord, session.txn = e, coord, &dst.txn
	session.readOnly, session.isolation = opts.ReadOnly, opts.Isolation
	session.lockTimeout, session.triggerDepth, session.triggerInvoker = 0, 0, nil
	session.savepointNames = resetSavepointStack(session.savepointNames)
	return session, nil
}

// Txn returns the underlying interactive distributed transaction.
func (s *DistributedTxSession) Txn() *distributedtxn.InteractiveTxn {
	return s.txn
}

// ReadCut returns the transaction's global HLC MVCC ReadCut.
func (s *DistributedTxSession) ReadCut() hlc.ReadCut {
	if s == nil || s.txn == nil {
		return hlc.ReadCut{}
	}
	return s.txn.ReadCut()
}

// ReadOnly reports whether the transaction was opened READ ONLY.
func (s *DistributedTxSession) ReadOnly() bool {
	return s != nil && s.readOnly
}

// Savepoint creates a named savepoint over all staged multi-shard writes and reads.
func (s *DistributedTxSession) Savepoint(ctx context.Context, name string) error {
	if s == nil || s.txn == nil {
		return driver.ErrNoTransaction
	}
	if strings.ContainsRune(name, 0) {
		return wrapDistributedTxError(distributedtxn.ErrInvalidSavepoint)
	}
	if len(s.savepointNames) >= maxPostgresSavepoints {
		return driver.ErrTooManySavepoints
	}
	if err := s.txn.Savepoint(ctx, name); err != nil {
		return wrapDistributedTxError(err)
	}
	s.savepointNames = append(s.savepointNames, name)
	return nil
}

// RollbackTo rolls back staged multi-shard writes and reads to the most recent
// savepoint with name, keeping that savepoint active.
func (s *DistributedTxSession) RollbackTo(ctx context.Context, name string) error {
	if s == nil || s.txn == nil {
		return driver.ErrNoTransaction
	}
	if strings.ContainsRune(name, 0) {
		return wrapDistributedTxError(distributedtxn.ErrInvalidSavepoint)
	}
	if err := s.txn.RollbackTo(ctx, name); err != nil {
		return wrapDistributedTxError(err)
	}
	for i := len(s.savepointNames) - 1; i >= 0; i-- {
		if s.savepointNames[i] == name {
			s.savepointNames = s.savepointNames[:i+1]
			break
		}
	}
	return nil
}

// ReleaseSavepoint destroys the most recent savepoint with name and any nested
// savepoints created after it without rolling back their changes.
func (s *DistributedTxSession) ReleaseSavepoint(ctx context.Context, name string) error {
	if s == nil || s.txn == nil {
		return driver.ErrNoTransaction
	}
	if strings.ContainsRune(name, 0) {
		return wrapDistributedTxError(distributedtxn.ErrInvalidSavepoint)
	}
	if err := s.txn.ReleaseSavepoint(ctx, name); err != nil {
		return wrapDistributedTxError(err)
	}
	for i := len(s.savepointNames) - 1; i >= 0; i-- {
		if s.savepointNames[i] == name {
			s.savepointNames = s.savepointNames[:i]
			break
		}
	}
	return nil
}

// Commit atomically commits the transaction (1PC for single-shard, 2PC for multi-shard).
func (s *DistributedTxSession) Commit(ctx context.Context) (hlc.Timestamp, error) {
	if s == nil || s.txn == nil {
		return hlc.Timestamp{}, driver.ErrNoTransaction
	}
	ts, err := s.txn.Commit(ctx)
	s.savepointNames = resetSavepointStack(s.savepointNames)
	if err != nil {
		return hlc.Timestamp{}, wrapDistributedTxError(err)
	}
	if s.executor != nil && !ts.IsEmpty() {
		s.executor.observeShardTimestamp(ts)
	}
	return ts, nil
}

// Rollback aborts the transaction and discards all staged writes across all shards.
func (s *DistributedTxSession) Rollback(ctx context.Context) error {
	if s == nil || s.txn == nil {
		return nil
	}
	s.savepointNames = resetSavepointStack(s.savepointNames)
	return wrapDistributedTxError(s.txn.Rollback(ctx))
}

func wrapDistributedTxError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, distributedtxn.ErrDeadlockDetected) || errors.Is(err, driver.ErrDeadlockDetected) {
		var diag *driver.DeadlockDetectedError
		if errors.As(err, &diag) {
			return err
		}
		return errors.Join(&driver.DeadlockDetectedError{}, err)
	}
	if errors.Is(err, distributedtxn.ErrRowLocked) || errors.Is(err, driver.ErrLockNotAvailable) {
		var diag *driver.LockNotAvailableError
		if errors.As(err, &diag) {
			return err
		}
		return errors.Join(&driver.LockNotAvailableError{}, err)
	}
	// A route drain refuses admission before proposal. A failed vote is
	// retryable only once the coordinator knows it did not commit.
	if errors.Is(err, ErrReplicatedRouteGateDraining) {
		if errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown) || errors.Is(err, ErrCommitOutcomeUnknown) {
			return err
		}
		return errors.Join(driver.ErrTransactionConflict, err)
	}
	if errors.Is(err, distributedtxn.ErrWriteConflict) ||
		errors.Is(err, distributedtxn.ErrSerializationFailure) ||
		errors.Is(err, distributedtxn.ErrTxnRestartRequired) {
		return errors.Join(driver.ErrTransactionConflict, err)
	}
	if errors.Is(err, distributedtxn.ErrSavepointNotFound) ||
		errors.Is(err, distributedtxn.ErrInvalidSavepoint) {
		return errors.Join(driver.ErrSavepointNotFound, err)
	}
	if errors.Is(err, distributedtxn.ErrTxnReadOnly) {
		return errors.Join(driver.ErrReadOnlyTransaction, err)
	}
	if errors.Is(err, distributedtxn.ErrTxnClosed) {
		return errors.Join(driver.ErrNoTransaction, err)
	}
	if errors.Is(err, distributedtxn.ErrTxnLimitExceeded) {
		return errors.Join(driver.ErrTransactionTooLarge, err)
	}
	return err
}

// ExecSQL parses and executes an INSERT, UPDATE, or DELETE statement inside the
// active interactive distributed transaction.
func (s *DistributedTxSession) ExecSQL(ctx context.Context, text string, args []any) (driver.Result, error) {
	res, _, err := s.ExecSQLWithReturning(ctx, text, args)
	return res, err
}

// ExecSQLWithReturning parses and executes an INSERT, UPDATE, or DELETE statement
// inside the active interactive distributed transaction, returning both affected
// row count and mutated/deleted documents when RETURNING is requested.
func (s *DistributedTxSession) ExecSQLWithReturning(ctx context.Context, text string, args []any) (driver.Result, [][]byte, error) {
	if s == nil || s.txn == nil {
		return driver.Result{}, nil, driver.ErrNoTransaction
	}
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := s.executor.catalog.Current().parseSQL(ctx, &parser, &parsed, text); err != nil {
		return driver.Result{}, nil, err
	}
	return s.bindAndExec(ctx, &parsed, text, args)
}

// ExecParsed executes a parsed INSERT, UPDATE, or DELETE statement inside the
// active interactive distributed transaction.
func (s *DistributedTxSession) ExecParsed(
	ctx context.Context,
	parsed *sqlast.Statement,
	text string,
	args []any,
) (driver.Result, error) {
	res, _, err := s.bindAndExec(ctx, parsed, text, args)
	return res, err
}

func (s *DistributedTxSession) bindAndExec(
	ctx context.Context, parsed *sqlast.Statement, text string, args []any,
) (driver.Result, [][]byte, error) {
	if s == nil || s.txn == nil {
		return driver.Result{}, nil, driver.ErrNoTransaction
	}
	snap := s.executor.catalog.Current()
	types, err := bindWrite(ctx, snap, parsed)
	if err != nil {
		return driver.Result{}, nil, err
	}
	return s.execParsedWithReturning(ctx, snap, parsed, text, args, types, nil)
}

// returningImage belongs to a single result cursor. Public transaction
// methods pass nil so returned documents remain owned by the caller.
type returningImage struct {
	buf []byte
	row [1][]byte
}

// bindWrite types a freshly parsed write against snap and returns the types
// of its parameters. MERGE binds the statements its plan is made of instead.
func bindWrite(ctx context.Context, snap *Snapshot, parsed *sqlast.Statement) ([]sqlast.SQLType, error) {
	if snap == nil {
		return nil, ErrNoCatalog
	}
	if parsed.Kind == sqlast.KindMerge {
		return nil, nil
	}
	types := parameterColumnTypes(parsed.Params(), nil)
	if err := (gatewayColumnResolver{snapshot: snap}).bindTypes(ctx, parsed, types); err != nil {
		return nil, err
	}
	return inferredParameterTypes(types), nil
}

// execParsedWithReturning runs a write that bindWrite typed against snap.
func (s *DistributedTxSession) execParsedWithReturning(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	text string,
	args []any,
	types []sqlast.SQLType,
	image *returningImage,
) (driver.Result, [][]byte, error) {
	if s == nil || s.txn == nil {
		return driver.Result{}, nil, driver.ErrNoTransaction
	}
	// The statement is progress for the coordinator's idle timeout for as
	// long as it runs, even between transaction calls.
	defer endDistributedStatement(ctx, s.txn, s.txn.EnterStatement())
	if s.readOnly {
		return driver.Result{}, nil, driver.ErrReadOnlyTransaction
	}
	if err := ctx.Err(); err != nil {
		return driver.Result{}, nil, err
	}
	if err := distributedTxDMLShape(parsed, text); err != nil {
		return driver.Result{}, nil, err
	}
	args, err := coerceStatementArgs(ctx, args, types)
	if err != nil {
		return driver.Result{}, nil, err
	}
	if err := s.txn.Savepoint(ctx, distributedStmtSavepointName); err != nil {
		return driver.Result{}, nil, wrapDistributedTxError(err)
	}
	var (
		res           driver.Result
		returningDocs [][]byte
		execErr       error
	)
	switch parsed.Kind {
	case sqlast.KindInsert, sqlast.KindUpdate, sqlast.KindDelete:
		res, returningDocs, execErr = s.execTriggeredDMLInto(ctx, snap, parsed, text, args, image)
	case sqlast.KindMerge:
		res, returningDocs, execErr = s.execMergeSQL(ctx, snap, parsed, text, args)
	default:
		execErr = sqlast.NewFeatureNotSupportedError(text, 0, "distributed interactive transactions support SELECT, INSERT, UPDATE, DELETE, and MERGE")
	}
	// A trigger failure can follow writes to several groups. If the
	// statement savepoint is lost, never leave those writes committable.
	if execErr != nil {
		if err := s.txn.RollbackTo(ctx, distributedStmtSavepointName); err != nil {
			return driver.Result{}, nil, errors.Join(execErr, wrapDistributedTxError(err), s.Rollback(context.WithoutCancel(ctx)))
		}
	}
	if err := s.txn.ReleaseSavepoint(ctx, distributedStmtSavepointName); err != nil {
		return driver.Result{}, nil, errors.Join(execErr, wrapDistributedTxError(err), s.Rollback(context.WithoutCancel(ctx)))
	}
	if execErr != nil {
		return driver.Result{}, nil, execErr
	}
	return res, returningDocs, nil
}

var fallbackPrimaryPointers = []string{"/id"}

func (s *DistributedTxSession) tableMeta(snap *Snapshot, table string) (pkPointers []string, pkColumns []string, maxDocBytes int) {
	pkPointers, maxDocBytes = distributedInsertMeta(snap, table)
	pkColumns = make([]string, len(pkPointers))
	for i, ptr := range pkPointers {
		col := strings.TrimPrefix(ptr, "/")
		if strings.Contains(col, "~") {
			col = strings.ReplaceAll(strings.ReplaceAll(col, "~1", "/"), "~0", "~")
		}
		pkColumns[i] = col
	}
	return pkPointers, pkColumns, maxDocBytes
}

func (s *DistributedTxSession) routeTableScalar(
	snap *Snapshot,
	table string,
	scalar distribution.Scalar,
) (uint64, distribution.ShardID, error) {
	var tuple [1]distribution.Scalar
	tuple[0] = scalar
	return s.routeTableTuple(snap, table, tuple[:])
}

func (s *DistributedTxSession) routeTableTuple(
	snap *Snapshot,
	table string,
	scalars []distribution.Scalar,
) (uint64, distribution.ShardID, error) {
	var buf [128]byte
	key, ok := appendReplicatedSQLTupleKey(buf[:0], scalars)
	if !ok {
		return 0, "", ErrReplicatedTransaction
	}
	return s.routeTableKey(snap, table, key)
}

// routeTableKey routes a row by its orderedkey tuple. The tuple is the
// placement mapper's canonical encoding, so this hashes the key in place.
func (s *DistributedTxSession) routeTableKey(
	snap *Snapshot,
	table string,
	orderedKey []byte,
) (uint64, distribution.ShardID, error) {
	placement, spec, manifest, ok := snap.plannerTableFor(table)
	if !ok || manifest == nil {
		return 0, "", &PlanError{Table: table, Reason: "no placement in pinned catalog generation", cause: ErrTableNotPlaced}
	}
	point, err := pointForOrderedCompositeKey(orderedKey, spec.Arity, spec.EffectiveBucketBits())
	if err != nil {
		return 0, "", err
	}
	target, ok := manifest.ResolvePointTarget(point)
	if !ok {
		return 0, "", &CatalogError{Reason: fmt.Sprintf("table %q primary key did not resolve to a shard", table)}
	}
	return DistributedShardGroupID(placement.Distribution, target.Shard), target.Shard, nil
}

type distributedShardTarget struct {
	groupID uint64
	shard   distribution.ShardID
}

func (s *DistributedTxSession) tableShards(snap *Snapshot, table string) ([]distributedShardTarget, error) {
	return tableShardsInto(snap, table, nil)
}

func tableShardsInto(snap *Snapshot, table string, shards []distributedShardTarget) ([]distributedShardTarget, error) {
	placement, _, manifest, ok := snap.plannerTableFor(table)
	if !ok || manifest == nil {
		return nil, &PlanError{Table: table, Reason: "no placement in pinned catalog generation", cause: ErrTableNotPlaced}
	}
	count := manifest.ShardCount()
	shards = shards[:0]
	if cap(shards) < count {
		shards = make([]distributedShardTarget, 0, count)
	}
	for i := 0; i < count; i++ {
		sh, shOK := manifest.ShardMetadataAt(i)
		if !shOK {
			continue
		}
		shards = append(shards, distributedShardTarget{
			groupID: DistributedShardGroupID(placement.Distribution, sh.ID),
			shard:   sh.ID,
		})
	}
	return shards, nil
}

func (s *DistributedTxSession) tableShardedByPrimaryKey(snap *Snapshot, table string, pkPointers []string) bool {
	placement, spec, manifest, ok := snap.plannerTableFor(table)
	if !ok || manifest == nil || len(pkPointers) == 0 || spec.Arity != len(pkPointers) {
		return false
	}
	return slices.Equal(placement.Columns, pkPointers)
}

type distributedTxQueryStats struct {
	shardsFanned int
	pointLookup  bool
}

// QueryPrepared executes a prepared SELECT inside the active interactive
// distributed transaction at its HLC global MVCC ReadCut (with read-your-own-writes).
func (s *DistributedTxSession) QueryPrepared(
	ctx context.Context,
	compiled *query.Statement,
	tree *sqlast.SelectStmt,
	args []any,
	execOpts query.ExecOptions,
) (query.Cursor, func() error, error) {
	// The query is in progress until its cursor is released, so a long
	// first fetch (a sort over the whole input, say) is not idle time.
	var txn *distributedtxn.InteractiveTxn
	if s != nil {
		txn = s.txn
	}
	token := txn.EnterStatement()
	cursor, exec, stats, err := s.queryPreparedIntoExec(ctx, compiled, tree, args, execOpts)
	if err != nil {
		endDistributedStatement(ctx, txn, token)
		return query.Cursor{}, nil, err
	}
	var released atomic.Bool
	exit := func() {
		if released.CompareAndSwap(false, true) {
			endDistributedStatement(ctx, txn, token)
		}
	}
	// An old release callback must never recycle a later borrow.
	if !stats.pointLookup {
		return cursor, func() error { exec.Release(); exit(); return nil }, nil
	}
	var held atomic.Pointer[query.Exec]
	held.Store(exec)
	return cursor, func() error {
		if e := held.Swap(nil); e != nil {
			releaseDistributedRead(e, true)
		}
		exit()
		return nil
	}, nil
}

// ExplainAnalyzePrepared executes a prepared SELECT inside the active
// interactive distributed transaction at its HLC global MVCC ReadCut (with
// read-your-own-writes), draining every surviving row and returning the
// measured execution statistics without auto-committing or closing the
// transaction.
func (s *DistributedTxSession) ExplainAnalyzePrepared(
	ctx context.Context,
	compiled *query.Statement,
	tree *sqlast.SelectStmt,
	args []any,
	execOpts query.ExecOptions,
) (explainAnalyzeStats, query.ExecStats, bool, error) {
	started := time.Now()
	cursor, exec, qStats, err := s.queryPreparedIntoExec(ctx, compiled, tree, args, execOpts)
	if err != nil {
		return explainAnalyzeStats{}, query.ExecStats{}, false, err
	}
	returned := 0
	for {
		ok, nextErr := cursor.NextWithCancel(execOpts.Cancel)
		if nextErr != nil {
			exec.Release()
			return explainAnalyzeStats{}, query.ExecStats{}, false, nextErr
		}
		if !ok {
			break
		}
		returned++
	}
	execStats := exec.Stats
	exec.Release()
	return explainAnalyzeStats{
		Elapsed:      time.Since(started),
		Rows:         returned,
		ShardsFanned: qStats.shardsFanned,
	}, execStats, qStats.pointLookup, nil
}

// A point read owns its MVCC image. Run the full predicate and projection
// directly on that image, without rebuilding a one-row indexed table.
var pointReadExecs sync.Pool

func releaseDistributedRead(exec *query.Exec, point bool) {
	if point {
		exec.ResetReadForReuse(64 << 10)
		pointReadExecs.Put(exec)
	} else {
		exec.Release()
	}
}

func runPointRead(compiled *query.Statement, doc []byte, args []any, opts query.ExecOptions) (query.Cursor, *query.Exec, distributedTxQueryStats, error) {
	e, _ := pointReadExecs.Get().(*query.Exec)
	if e == nil {
		e = new(query.Exec)
	}
	e.Options = opts
	var raw query.ValidatedRawSource
	raw.Bind(doc)
	cur, err := compiled.RunInto(e, query.FromValidatedRaw(&raw), args)
	if err != nil {
		e.Release()
		return query.Cursor{}, nil, distributedTxQueryStats{}, err
	}
	return cur, e, distributedTxQueryStats{shardsFanned: 1, pointLookup: true}, nil
}

func (s *DistributedTxSession) queryPreparedIntoExec(
	ctx context.Context,
	compiled *query.Statement,
	tree *sqlast.SelectStmt,
	args []any,
	execOpts query.ExecOptions,
) (query.Cursor, *query.Exec, distributedTxQueryStats, error) {
	if execOpts.Clock == (query.Clock{}) {
		execOpts.Clock = sqlClockFrom(ctx)
	}
	if tree != nil && tree.LockMode != sqlast.RowLockNone {
		return s.queryPreparedLockedIntoExec(ctx, compiled, tree, args, execOpts)
	}
	if s == nil || s.txn == nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, driver.ErrNoTransaction
	}
	if err := ctx.Err(); err != nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, err
	}
	snap := s.executor.catalog.Current()
	if snap == nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, ErrNoCatalog
	}
	var tablesBuf [4]string
	tables := collectSelectPhysicalTablesInto(tree, tablesBuf[:0])
	var db store.Database
	primaryTable := ""
	var singleGroup uint64
	var touchedGroups map[uint64]struct{}
	addGroup := func(gid uint64) {
		if touchedGroups != nil {
			touchedGroups[gid] = struct{}{}
			return
		}
		if singleGroup == 0 || singleGroup == gid {
			singleGroup = gid
			return
		}
		touchedGroups = make(map[uint64]struct{}, 4)
		touchedGroups[singleGroup] = struct{}{}
		touchedGroups[gid] = struct{}{}
	}
	groupCount := func() int {
		if touchedGroups != nil {
			return len(touchedGroups)
		}
		if singleGroup != 0 {
			return 1
		}
		return 0
	}
	// Ranking depends on the entire transaction-visible corpus, even
	// when a residual predicate selects a single primary key.
	fullText := tree != nil && selectUsesFullText(tree)
	pointLookup := false
	for i, table := range tables {
		if i == 0 {
			primaryTable = table
		}
		pkPointers, pkCols, _ := s.tableMeta(snap, table)
		var rows []distributedCandidateRow
		if !fullText && len(tables) == 1 && tree != nil && tree.With == nil && tree.Set == nil &&
			len(tree.From) == 1 && tree.From[0].Kind == sqlast.RelationTable &&
			!dmlExprHasSubquery(tree.Where) && s.tableShardedByPrimaryKey(snap, table, pkPointers) {
			var ordBuf [replication.MaxMutationKeyBytes]byte
			if orderedKey, ok := appendExactPrimaryKeyFromExpr(ordBuf[:0], tree.Where, pkCols, args); ok {
				groupID, _, routeErr := s.routeTableKey(snap, table, orderedKey)
				if routeErr != nil {
					return query.Cursor{}, nil, distributedTxQueryStats{}, routeErr
				}
				addGroup(groupID)
				pointLookup = true
				var keyBuf [replication.MaxMutationKeyBytes + 128]byte
				key, pkKey, keyErr := appendTableDistributedKey(keyBuf[:0], table, orderedKey)
				if keyErr != nil {
					return query.Cursor{}, nil, distributedTxQueryStats{}, keyErr
				}
				doc, found, readErr := s.txn.Read(ctx, groupID, key)
				if readErr != nil {
					return query.Cursor{}, nil, distributedTxQueryStats{}, wrapDistributedTxError(readErr)
				}
				if found {
					if !compiled.RequiresCatalog() && compiled.NumJoins() == 0 {
						return runPointRead(compiled, doc, args, execOpts)
					}
					rows = append(rows, distributedCandidateRow{pk: strings.Clone(pkKey), doc: doc})
				}
			}
		}
		col, err := db.CreateTable(table, store.Options{})
		if err != nil {
			return query.Cursor{}, nil, distributedTxQueryStats{}, err
		}
		if !pointLookup {
			shards, shardErr := s.tableShards(snap, table)
			if shardErr != nil {
				return query.Cursor{}, nil, distributedTxQueryStats{}, shardErr
			}
			for _, sh := range shards {
				addGroup(sh.groupID)
			}
			if fullText {
				err = s.loadSearchCorpus(ctx, table, shards, col, execOpts)
			} else {
				// The general executor reads an in-memory table; pages go
				// straight into it, with no second copy of the rows.
				err = s.forEachTableRow(ctx, snap, table, func(r distributedCandidateRow) error {
					_, putErr := col.Put(r.pk, r.doc)
					return putErr
				})
			}
			if err != nil {
				return query.Cursor{}, nil, distributedTxQueryStats{}, err
			}
		}
		for _, r := range rows {
			if _, putErr := col.Put(r.pk, r.doc); putErr != nil {
				return query.Cursor{}, nil, distributedTxQueryStats{}, putErr
			}
		}
		if fullText {
			// Install definitions only. The snapshot builds postings lazily for paths used by the query.
			indexes := snap.Indexes(table)
			for k := 0; k < indexes.Len(); k++ {
				idx, _ := indexes.At(k)
				if !idx.Ready() || idx.Flags&IndexTin == 0 {
					continue
				}
				if _, err := col.CreateIndex(store.IndexDefinition{Name: idx.Name, Paths: idx.Paths[:idx.PathCount], Kind: store.IndexTin}); err != nil {
					return query.Cursor{}, nil, distributedTxQueryStats{}, err
				}
			}
		}
	}

	exec := &query.Exec{Options: execOpts}
	var src query.Source
	if primaryTable != "" {
		src = query.FromDatabase(db.Snapshot(), primaryTable)
	}
	cursor, err := compiled.RunInto(exec, src, args)
	if err != nil {
		exec.Release()
		return query.Cursor{}, nil, distributedTxQueryStats{}, err
	}
	return cursor, exec, distributedTxQueryStats{
		shardsFanned: groupCount(),
		pointLookup:  pointLookup,
	}, nil
}

// collectSelectPhysicalTables lists the stored tables that tree reads, in any
// clause, each once and those of its own FROM first.
func collectSelectPhysicalTables(tree *sqlast.SelectStmt) []string {
	return collectSelectPhysicalTablesInto(tree, nil)
}

func collectSelectPhysicalTablesInto(tree *sqlast.SelectStmt, dst []string) []string {
	tables := dst
	_ = sqlast.WalkSelectStatements(tree, func(s *sqlast.SelectStmt) error {
		for i := range s.From {
			if ref := &s.From[i]; ref.Kind == sqlast.RelationTable && !slices.Contains(tables, ref.Name) {
				tables = append(tables, ref.Name)
			}
		}
		return nil
	})
	return tables
}

// distributedTxDMLShape validates that a parsed mutation can be staged by
// DistributedTxSession. Interactive distributed transactions now support
// INSERT VALUES / INSERT SELECT, ON CONFLICT DO NOTHING / DO UPDATE,
// UPDATE ... FROM, DELETE ... USING, subqueries in WHERE, CTEs, ORDER BY / LIMIT,
// and RETURNING with global index maintenance.
func distributedTxDMLShape(parsed *sqlast.Statement, text string) error {
	switch parsed.Kind {
	case sqlast.KindInsert:
		if parsed.Insert == nil {
			return ErrPlanParameters
		}
		return nil
	case sqlast.KindUpdate:
		if parsed.Update == nil {
			return ErrPlanParameters
		}
		return joinedReturningRefusal(parsed, text)
	case sqlast.KindDelete:
		if parsed.Delete == nil {
			return ErrPlanParameters
		}
		return nil
	default:
		return nil
	}
}

// joinedReturningRefusal refuses UPDATE ... FROM whose RETURNING reads a FROM
// table. The parser binds that projection to an array of the written row and
// the joined values, and a cluster write hands back only the written row, so
// every column would read as NULL.
func joinedReturningRefusal(parsed *sqlast.Statement, text string) error {
	if parsed.Kind != sqlast.KindUpdate || parsed.Update == nil || len(parsed.Update.ReturningSources) == 0 {
		return nil
	}
	return sqlast.NewFeatureNotSupportedError(text, parsed.Update.ReturningSources[0].Pos,
		"RETURNING a column of a FROM table is not supported on a cluster yet")
}

func dmlExprHasSubquery(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.Subquery != nil || dmlScalarHasSubquery(expr.ScalarLeft) || dmlScalarHasSubquery(expr.ScalarRight) {
		return true
	}
	for _, kid := range expr.Kids {
		if dmlExprHasSubquery(kid) {
			return true
		}
	}
	return false
}

func dmlScalarHasSubquery(expr *sqlast.ScalarExpr) bool {
	if expr == nil {
		return false
	}
	if dmlScalarHasSubquery(expr.Left) || dmlScalarHasSubquery(expr.Right) || dmlScalarHasSubquery(expr.Else) {
		return true
	}
	for i := range expr.Whens {
		when := &expr.Whens[i]
		if dmlExprHasSubquery(when.Predicate) || dmlScalarHasSubquery(when.Match) || dmlScalarHasSubquery(when.Result) {
			return true
		}
	}
	return false
}

func exprHasSubquery(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.Subquery != nil {
		return true
	}
	for _, kid := range expr.Kids {
		if exprHasSubquery(kid) {
			return true
		}
	}
	return false
}

// exactPrimaryKeyFromExpr returns the orderedkey tuple an expression pins the
// primary key to, if it pins every key column to one value.
func exactPrimaryKeyFromExpr(expr *sqlast.Expr, pkCols []string, args []any) ([]byte, bool) {
	var buf [replication.MaxMutationKeyBytes]byte
	key, ok := appendExactPrimaryKeyFromExpr(buf[:0], expr, pkCols, args)
	if !ok {
		return nil, false
	}
	return bytes.Clone(key), true
}

// appendExactPrimaryKeyFromExpr appends the orderedkey tuple an expression pins
// the primary key to into dst, avoiding heap allocation when dst is stack-backed.
func appendExactPrimaryKeyFromExpr(dst []byte, expr *sqlast.Expr, pkCols []string, args []any) ([]byte, bool) {
	if expr == nil || len(pkCols) == 0 || len(pkCols) > distribution.KeyspaceWidth {
		return dst, false
	}
	if len(pkCols) == 1 {
		scalar, _, ok := extractExactPKFromExpr(expr, pkCols[0], args)
		if !ok {
			return dst, false
		}
		var one [1]distribution.Scalar
		one[0] = scalar
		orderedKey, err := appendOrderedTupleKey(dst, one[:])
		if err != nil {
			return dst, false
		}
		return orderedKey, true
	}
	var scalarsBuf [distribution.KeyspaceWidth]distribution.Scalar
	var foundBuf [distribution.KeyspaceWidth]bool
	scalars := scalarsBuf[:len(pkCols)]
	found := foundBuf[:len(pkCols)]
	conflict := false
	var collect func(e *sqlast.Expr)
	collect = func(e *sqlast.Expr) {
		if e == nil || conflict {
			return
		}
		if path, value, ok := sqlast.NullSafeEqualityPathOperand(e); ok {
			if path == nil {
				return
			}
			for i, col := range pkCols {
				if matchesDistributedPKPath(path, col) {
					sc, _, valOK := operandToDistributedScalar(value, args)
					if !valOK {
						return
					}
					if found[i] && scalars[i] != sc {
						conflict = true
						return
					}
					scalars[i] = sc
					found[i] = true
					return
				}
			}
			return
		}
		switch e.Kind {
		case sqlast.ExprAnd:
			for _, kid := range e.Kids {
				collect(kid)
			}
		case sqlast.ExprCompare:
			if e.Op != sqlast.OpEq || e.Negated || e.Path == nil || e.RightPath != nil {
				return
			}
			for i, col := range pkCols {
				if matchesDistributedPKPath(e.Path, col) {
					sc, _, valOK := operandToDistributedScalar(e.Value, args)
					if !valOK {
						return
					}
					if found[i] && scalars[i] != sc {
						conflict = true
						return
					}
					scalars[i] = sc
					found[i] = true
					return
				}
			}
		}
	}
	collect(expr)
	if conflict {
		return dst, false
	}
	for _, ok := range found {
		if !ok {
			return dst, false
		}
	}
	orderedKey, err := appendOrderedTupleKey(dst, scalars)
	if err != nil {
		return dst, false
	}
	return orderedKey, true
}

func matchesDistributedPKPath(path *sqlast.PathExpr, col string) bool {
	if path == nil {
		return false
	}
	var scratch [96]byte
	spec := byteview.String(path.AppendSpec(scratch[:0]))
	return spec == col || len(spec) > 0 && spec[0] == '/' && spec[1:] == col
}

func extractExactPKFromExpr(expr *sqlast.Expr, pkCol string, args []any) (distribution.Scalar, string, bool) {
	if expr == nil || pkCol == "" {
		return distribution.Scalar{}, "", false
	}
	if path, value, ok := sqlast.NullSafeEqualityPathOperand(expr); ok {
		if !matchesDistributedPKPath(path, pkCol) {
			return distribution.Scalar{}, "", false
		}
		return operandToDistributedScalar(value, args)
	}
	switch expr.Kind {
	case sqlast.ExprAnd:
		for _, kid := range expr.Kids {
			if scalar, pk, ok := extractExactPKFromExpr(kid, pkCol, args); ok {
				return scalar, pk, true
			}
		}
		return distribution.Scalar{}, "", false
	case sqlast.ExprCompare:
		if expr.Op != sqlast.OpEq || expr.Negated || expr.Path == nil || expr.RightPath != nil {
			return distribution.Scalar{}, "", false
		}
		if !matchesDistributedPKPath(expr.Path, pkCol) {
			return distribution.Scalar{}, "", false
		}
		return operandToDistributedScalar(expr.Value, args)
	default:
		return distribution.Scalar{}, "", false
	}
}

func operandToDistributedScalar(op sqlast.Operand, args []any) (distribution.Scalar, string, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return distribution.NewString(op.Text), op.Text, true
	case sqlast.OperandNumber:
		if s, err := distribution.NewNumber(op.Text); err == nil {
			return s, op.Text, true
		}
		return distribution.NewString(op.Text), op.Text, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return distribution.Scalar{}, "", false
		}
		val := args[op.Ordinal]
		switch v := val.(type) {
		case *string:
			if v == nil {
				return distribution.Scalar{}, "", false
			}
			val = *v
		case *[]byte:
			if v == nil {
				return distribution.Scalar{}, "", false
			}
			val = string(*v)
		case *int64:
			if v == nil {
				return distribution.Scalar{}, "", false
			}
			val = *v
		case *query.Number:
			if v == nil {
				return distribution.Scalar{}, "", false
			}
			val = *v
		}
		switch v := val.(type) {
		case string:
			return distribution.NewString(v), v, true
		case []byte:
			s := string(v)
			return distribution.NewString(s), s, true
		case int64:
			raw := strconv.FormatInt(v, 10)
			if s, err := distribution.NewNumber(raw); err == nil {
				return s, raw, true
			}
			return distribution.NewString(raw), raw, true
		case query.Number:
			raw := string(v)
			if s, err := distribution.NewNumber(raw); err == nil {
				return s, raw, true
			}
			return distribution.NewString(raw), raw, true
		default:
			return distribution.Scalar{}, "", false
		}
	default:
		return distribution.Scalar{}, "", false
	}
}

// rowKeyEncoders recycles primary-key encoders. Rebinding one to the table
// it last encoded is a comparison, so a warmed statement compiles nothing.
var rowKeyEncoders = sync.Pool{New: func() any { return new(rowkey.Encoder) }}

// borrowRowKey returns a pooled encoder bound to a table's primary key, the
// one encoder the memory and file engines and the replica's key check use.
// Borrow once per statement, not per row; return it with releaseRowKey.
func borrowRowKey(pkPointers []string) (*rowkey.Encoder, error) {
	if len(pkPointers) == 0 || len(pkPointers) > distribution.KeyspaceWidth {
		return nil, fmt.Errorf("gateway: invalid primary key arity %d", len(pkPointers))
	}
	enc := rowKeyEncoders.Get().(*rowkey.Encoder)
	if err := enc.Bind(pkPointers); err != nil {
		rowKeyEncoders.Put(enc)
		return nil, err
	}
	return enc, nil
}

func releaseRowKey(enc *rowkey.Encoder) { rowKeyEncoders.Put(enc) }

// appendDistributedPrimaryKey appends doc's primary key, the orderedkey
// tuple every engine stores the row under, to dst.
func appendDistributedPrimaryKey(dst, doc []byte, pkPointers []string) ([]byte, error) {
	enc, err := borrowRowKey(pkPointers)
	if err != nil {
		return dst, err
	}
	defer releaseRowKey(enc)
	return enc.Append(dst, doc, math.MaxInt)
}

// extractDistributedPrimaryKey returns doc's primary key as an owned
// orderedkey tuple and as the "\x00"+tuple string rows are matched by. The
// tuple is a read-only view of the string.
func extractDistributedPrimaryKey(doc []byte, pkPointers []string) ([]byte, string, error) {
	var buf [128]byte
	key, err := appendDistributedPrimaryKey(buf[:0], doc, pkPointers)
	if err != nil {
		return nil, "", err
	}
	pk := "\x00" + string(key)
	return byteview.Bytes(pk[1:]), pk, nil
}

// loadSearchCorpus copies one MVCC page directly into the query-local table.
// The scan buffers may be reused immediately after UpdateTables returns.
// Avoid rebuilding a persistent tree and a chunk for every visible document.
func (s *DistributedTxSession) loadSearchCorpus(ctx context.Context, table string, shards []distributedShardTarget, col *store.Table, opts query.ExecOptions) error {
	var prefixBuf [128]byte
	prefix := AppendDistributedTablePrefix(prefixBuf[:0], table)
	var scratch distributedtxn.ScanScratch
	var cursor distributedtxn.ScanCursor
	var charged, sourceBytes int64
	for _, sh := range shards {
		cursor.Reset()
		for {
			keys, done, err := s.txn.ScanPrefixPage(ctx, sh.groupID, prefix, &cursor, store.MaxChunkDocuments, &scratch)
			if err != nil {
				return wrapDistributedTxError(err)
			}
			if len(keys) > 0 {
				values, found, err := s.txn.ReadBatchInto(ctx, sh.groupID, keys, &scratch)
				if err != nil {
					return wrapDistributedTxError(err)
				}
				for i, key := range keys {
					if found[i] {
						sourceBytes += int64(len(key) + len(values[i]))
					}
				}
				if err := opts.Memory.RaiseOwned(&charged, sourceBytes); err != nil {
					return err
				}
				err = store.UpdateTables([]*store.Table{col}, func(batch *store.DatabaseBatch) error {
					w, err := batch.Table(table)
					if err != nil {
						return err
					}
					for i, key := range keys {
						if found[i] && len(key) > len(prefix) {
							if err := w.Put(byteview.String(key[len(prefix):]), values[i]); err != nil {
								return err
							}
						}
					}
					return nil
				})
				// A page can exceed the batch byte budget. The rejected
				// batch is atomic so none of its rows were published.
				if errors.Is(err, store.ErrBatchTooLarge) {
					for i, key := range keys {
						if found[i] && len(key) > len(prefix) {
							if _, err := col.Put(string(key[len(prefix):]), values[i]); err != nil {
								return err
							}
						}
					}
				} else if err != nil {
					return err
				}
			}
			if done {
				break
			}
		}
	}
	return nil
}
