package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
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
	vibejson "github.com/thesyncim/vibejson"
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

// EncodeDistributedOrderedKey encodes (table, orderedKey), where orderedKey is
// the orderedkey tuple of the row's primary key. The NUL after the table
// separator keeps every row key inside EncodeDistributedTablePrefix(table).
func EncodeDistributedOrderedKey(table string, orderedKey []byte) []byte {
	key := make([]byte, len(table)+2+len(orderedKey))
	copy(key, table)
	key[len(table)] = 0
	key[len(table)+1] = 0
	copy(key[len(table)+2:], orderedKey)
	return key
}

// EncodeDistributedTablePrefix returns the byte prefix matching all keys of table.
func EncodeDistributedTablePrefix(table string) []byte {
	prefix := make([]byte, len(table)+1)
	copy(prefix, table)
	prefix[len(table)] = 0
	return prefix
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

func encodeOrderedTupleKey(scalars []distribution.Scalar) ([]byte, error) {
	var buf [replication.MaxMutationKeyBytes]byte
	key, ok := appendReplicatedSQLTupleKey(buf[:0], scalars)
	if !ok || len(key) == 0 {
		return nil, ErrReplicatedTransaction
	}
	return bytes.Clone(key), nil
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
	h := fnv.New64a()
	_, _ = h.Write([]byte(dist))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(shard))
	id := h.Sum64()
	if id == 0 {
		return 1
	}
	return id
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
	triggerDepth   uint8
	batch          *transitionBatch
	triggerInvoker *postgresSession
	isolation      driver.IsolationLevel
	lockTimeout    time.Duration
	savepointNames []string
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
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, text); err != nil {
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

// Borrow immutable profile fields from the pinned snapshot.
func distributedInsertMeta(snap *Snapshot, table string) ([]string, int) {
	pointers, limit := fallbackPrimaryPointers, defaultDistributedMaxDocBytes
	if entry, ok := snap.replicatedTableAtBytes(byteview.Bytes(table)); ok {
		if p, ok := snap.replicatedTableProfileAt(entry); ok {
			if len(p.PrimaryKeys) > 0 {
				pointers = p.PrimaryKeys
			}
			if p.MaxDocumentBytes > 0 {
				limit = int(p.MaxDocumentBytes)
			}
		}
	}
	return pointers, limit
}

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
		return 0, "", &CatalogError{Reason: fmt.Sprintf("table %q has no placement in pinned catalog generation", table)}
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
		return nil, &CatalogError{Reason: fmt.Sprintf("table %q has no placement in pinned catalog generation", table)}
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

type distributedCandidateRow struct {
	groupID uint64
	key     []byte
	pk      string
	doc     []byte
}

func distributedRowHasRawJSON(row *sqlast.InsertRow, args []any) bool {
	for i := range row.Values {
		op := row.Values[i]
		if op.Kind == sqlast.OperandParam && op.Ordinal < len(args) {
			if rv, ok := args[op.Ordinal].(vibejson.RawValue); ok {
				if _, isNum := rv.NumberBytes(); !isNum {
					return true
				}
			}
		}
	}
	return false
}

func (s *DistributedTxSession) execTriggeredDML(ctx context.Context, snap *Snapshot, parsed *sqlast.Statement, text string, args []any) (driver.Result, [][]byte, error) {
	return s.execTriggeredDMLInto(ctx, snap, parsed, text, args, nil)
}

// A statement can affect zero rows. Run these hooks outside the row loops
// and below the outer savepoint so a failed nested write rolls back its caller.
// ON CONFLICT DO UPDATE runs both statement events even without a conflict.
func (s *DistributedTxSession) execTriggeredDMLInto(ctx context.Context, snap *Snapshot, parsed *sqlast.Statement, text string, args []any, image *returningImage) (driver.Result, [][]byte, error) {
	var event sqlast.TriggerEvent
	switch parsed.Kind {
	case sqlast.KindInsert:
		event = sqlast.TriggerInsert
	case sqlast.KindUpdate:
		event = sqlast.TriggerUpdate
	case sqlast.KindDelete:
		event = sqlast.TriggerDelete
	default:
		return driver.Result{}, nil, ErrPlanParameters
	}
	c := snap.declaredTableConstraints(parsed.Table())
	// Failed nested writes, including FK actions, must unwind only their
	// own transition frames before a PL/pgSQL handler can continue.
	base := s.batch
	defer func() {
		for s.batch != base {
			popTransitionBatch(&s.batch)
		}
	}()
	primary := c.HasStatementTriggers(event)
	conflict := parsed.Insert != nil && parsed.Insert.OnConflictUpdate != nil && c.HasStatementTriggers(sqlast.TriggerUpdate)
	if primary {
		if err := s.runStatementTriggers(ctx, snap, c, event, false, nil); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if conflict {
		if err := s.runStatementTriggers(ctx, snap, c, sqlast.TriggerUpdate, false, nil); err != nil {
			return driver.Result{}, nil, err
		}
	}
	var aggregate, onConflict *driver.TransitionAggregates
	if primary && c.HasTransitionAggregates(event) {
		aggregate = borrowTransitionAggregates()
		defer releaseTransitionAggregates(aggregate)
	}
	if conflict && c.HasTransitionAggregates(sqlast.TriggerUpdate) {
		onConflict = borrowTransitionAggregates()
		defer releaseTransitionAggregates(onConflict)
	}
	var res driver.Result
	var docs [][]byte
	var err error
	switch event {
	case sqlast.TriggerInsert:
		res, docs, err = s.execInsertRows(ctx, snap, parsed, text, args, c, aggregate, onConflict, image)
	case sqlast.TriggerUpdate:
		res, docs, err = s.execUpdateRows(ctx, snap, parsed, text, args, c, aggregate)
	case sqlast.TriggerDelete:
		res, docs, err = s.execDeleteRows(ctx, snap, parsed, text, args, c, aggregate)
	}
	if err == nil && conflict {
		err = s.runStatementTriggers(ctx, snap, c, sqlast.TriggerUpdate, true, onConflict)
	}
	if err == nil && primary {
		err = s.runStatementTriggers(ctx, snap, c, event, true, aggregate)
	}
	if err != nil {
		return driver.Result{}, nil, err
	}
	return res, docs, nil
}

func (s *DistributedTxSession) fireStatementTriggers(ctx context.Context, snap *Snapshot, c *driver.ClusterTableConstraints, event sqlast.TriggerEvent, after bool) error {
	if !c.HasStatementTriggers(event) {
		return nil
	}
	return s.runStatementTriggers(ctx, snap, c, event, after, nil)
}

func (s *DistributedTxSession) runStatementTriggers(ctx context.Context, snap *Snapshot, c *driver.ClusterTableConstraints, event sqlast.TriggerEvent, after bool, aggregate *driver.TransitionAggregates) error {
	// A transition INSERT SELECT requires permission and a valid target
	// even when the source statement changes no rows.
	if !after {
		err := c.ValidateTransitionTargets(event, func(table string) (*driver.ClusterTableConstraints, error) {
			if invoker := s.triggerInvoker; invoker != nil {
				if err := invoker.CheckTablePrivilege(ctx, table, sqlast.PrivInsert); err != nil {
					return nil, err
				}
			}
			if _, ok := snap.lookupDeclaration(table); !ok {
				return nil, driver.ErrTableNotFound
			}
			return snap.declaredTableConstraints(table), nil
		})
		if err != nil {
			return err
		}
	}
	e := s.borrowTriggerEmitter(ctx, snap)
	defer e.release()
	if err := c.FireStatementTriggers(event, after, e.emit, aggregate, e); err != nil {
		return err
	}
	if after {
		return nil
	}
	return s.openTransitionBatches(snap, c, event)
}

func (s *DistributedTxSession) execInsertRows(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	text string,
	args []any,
	constraints *driver.ClusterTableConstraints,
	aggregate, onConflict *driver.TransitionAggregates,
	image *returningImage,
) (driver.Result, [][]byte, error) {
	insert := parsed.Insert
	if insert == nil {
		return driver.Result{}, nil, ErrPlanParameters
	}
	table := parsed.Table()
	pkPointers, maxDocBytes := distributedInsertMeta(snap, table)

	globalIndexes, err := compileTableGlobalIndexes(snap, table)
	if err != nil {
		return driver.Result{}, nil, err
	}
	conflictTarget, err := resolveDistributedConflictTarget(table, pkPointers, insert, globalIndexes)
	if err != nil {
		return driver.Result{}, nil, err
	}

	var dml *query.DMLStatement
	if insert.Source != nil || len(insert.Columns) == 0 || insert.OnConflictUpdate != nil {
		dml, err = query.PrepareParsedDML(text, parsed)
		if err != nil {
			return driver.Result{}, nil, err
		}
		defer dml.Release()
	}
	if insert.OnConflictUpdate != nil {
		if err := constraints.ValidateUpdateAssignments(insert.OnConflictUpdate.Assignments); err != nil {
			return driver.Result{}, nil, err
		}
		if err := dml.ValidateConflictUpdateExpressionBindings(args); err != nil {
			return driver.Result{}, nil, err
		}
	}

	var docs [][]byte
	var single [1][]byte
	var scratch *distributedInsertBuffer
	switch {
	case insert.Source != nil:
		docs, err = s.materializeInteractiveInsertSelectDocs(ctx, dml, insert, args, maxDocBytes, constraints)
		if err != nil {
			return driver.Result{}, nil, err
		}
	case len(insert.Columns) != 0:
		var layout query.InsertFlatLayout
		fields := &layout
		if len(insert.Rows) == 1 && len(insert.Columns) <= 128 && !insert.HasConflictAction() {
			scratch = insertBuffers.Get().(*distributedInsertBuffer)
			defer scratch.release()
			fields = &scratch.layout
			docs = single[:0]
		} else {
			docs = make([][]byte, 0, len(insert.Rows))
		}
		encoder := driver.NewFlatInsertEncoder(fields, insert, constraints)
		encoder.BindExpressions(text, sqlExprEnv(ctx, s.executor.clusterIDGen()))
		hasDefaults := constraints.HasDefaults()
		var docArena []byte
		if len(insert.Rows) > 1 {
			docArena = make([]byte, 0, min(len(insert.Rows)*128, 32<<10))
		}
		for i := range insert.Rows {
			var (
				doc    []byte
				rowErr error
			)
			if len(insert.Rows) > 1 {
				start := len(docArena)
				docArena, rowErr = encoder.EncodeInto(docArena, &insert.Rows[i], args, maxDocBytes)
				if rowErr != nil {
					return driver.Result{}, nil, rowErr
				}
				doc = docArena[start:len(docArena):len(docArena)]
			} else {
				// RETURNING exposes the image after the key scratch is recycled.
				if image != nil && parsed.ReturnsRows() {
					doc, rowErr = encoder.EncodeInto(image.buf[:0], &insert.Rows[i], args, maxDocBytes)
					image.buf = doc[:0]
				} else if scratch != nil && !parsed.ReturnsRows() {
					doc, rowErr = encoder.EncodeInto(scratch.doc[:0], &insert.Rows[i], args, maxDocBytes)
					scratch.doc = doc[:0]
				} else {
					doc, rowErr = encoder.Encode(&insert.Rows[i], args, maxDocBytes)
				}
				if rowErr != nil {
					return driver.Result{}, nil, rowErr
				}
			}
			needsCanonical := false
			if hasDefaults {
				doc, rowErr = constraints.ApplyDefaultsWithIdentity(doc, maxDocBytes, insert.Overriding, driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
				if rowErr != nil {
					return driver.Result{}, nil, rowErr
				}
				needsCanonical = true
			} else {
				if constraints.HasJSONColumns() {
					doc, rowErr = constraints.CoerceJSONColumns(doc, maxDocBytes)
					if rowErr != nil {
						return driver.Result{}, nil, rowErr
					}
					needsCanonical = true
				}
				if distributedRowHasRawJSON(&insert.Rows[i], args) {
					needsCanonical = true
				}
			}
			if needsCanonical {
				doc, rowErr = vibejson.AppendCanonicalize(nil, doc)
				if rowErr != nil {
					return driver.Result{}, nil, rowErr
				}
			}
			if constraints.HasRowActions() {
				doc, rowErr = constraints.BeforeRow(doc, sqlast.TriggerInsert, maxDocBytes)
				if rowErr != nil {
					return driver.Result{}, nil, rowErr
				}
			}
			if constraints.HasSchema() {
				if schemaErr := constraints.ValidateSchema(doc, maxDocBytes); schemaErr != nil {
					return driver.Result{}, nil, schemaErr
				}
			}
			if constraints.HasChecks() {
				if chkErr := constraints.ValidateCheck(doc, sqlClockFrom(ctx)); chkErr != nil {
					return driver.Result{}, nil, chkErr
				}
			}
			docs = append(docs, doc)
		}
	default:
		docs = make([][]byte, 0, len(insert.Rows))
		for i := range insert.Rows {
			if len(insert.Rows[i].Values) != 1 {
				return driver.Result{}, nil, ErrPlanParameters
			}
			doc, rowErr := dml.Document(insert.Rows[i].Values[0], args)
			if rowErr != nil {
				return driver.Result{}, nil, rowErr
			}
			if constraints.HasDefaults() {
				doc, rowErr = constraints.ApplyDefaultsWithIdentity(doc, maxDocBytes, insert.Overriding, driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
				if rowErr != nil {
					return driver.Result{}, nil, rowErr
				}
			} else if constraints.HasJSONColumns() {
				doc, rowErr = constraints.CoerceJSONColumns(doc, maxDocBytes)
				if rowErr != nil {
					return driver.Result{}, nil, rowErr
				}
			}
			doc, rowErr = vibejson.AppendCanonicalize(nil, doc)
			if rowErr != nil {
				return driver.Result{}, nil, rowErr
			}
			if constraints.HasRowActions() {
				doc, rowErr = constraints.BeforeRow(doc, sqlast.TriggerInsert, maxDocBytes)
				if rowErr != nil {
					return driver.Result{}, nil, rowErr
				}
			}
			if constraints.HasSchema() {
				if schemaErr := constraints.ValidateSchema(doc, maxDocBytes); schemaErr != nil {
					return driver.Result{}, nil, schemaErr
				}
			}
			if constraints.HasChecks() {
				if chkErr := constraints.ValidateCheck(doc, sqlClockFrom(ctx)); chkErr != nil {
					return driver.Result{}, nil, chkErr
				}
			}
			docs = append(docs, doc)
		}
	}
	if len(docs) == 0 {
		return driver.Result{}, nil, nil
	}

	type preparedInsertRow struct {
		groupID uint64
		key     []byte
		pk      string
		doc     []byte
		end     int // key's end in the key arena
	}
	var one [1]preparedInsertRow
	preparedRows := one[:0]
	if len(docs) > 1 {
		preparedRows = make([]preparedInsertRow, 0, len(docs))
	}
	// Every row's stored key (table, NUL, NUL, tuple) goes into one arena,
	// pooled for a single row; rows slice it once it stops growing.
	var arena []byte
	if scratch != nil {
		arena = scratch.key[:0]
	} else {
		arena = make([]byte, 0, len(docs)*(len(table)+2+16))
	}
	keyEnc, err := borrowRowKey(pkPointers)
	if err != nil {
		return driver.Result{}, nil, err
	}
	defer releaseRowKey(keyEnc)
	for _, doc := range docs {
		start := len(arena)
		arena = append(append(arena, table...), 0, 0)
		var err error
		if arena, err = keyEnc.Append(arena, doc, math.MaxInt); err != nil {
			return driver.Result{}, nil, err
		}
		group, _, err := s.routeTableKey(snap, table, arena[start+len(table)+2:])
		if err != nil {
			return driver.Result{}, nil, err
		}
		preparedRows = append(preparedRows, preparedInsertRow{groupID: group, end: len(arena), doc: doc})
	}
	if scratch != nil {
		scratch.key = arena[:0]
	}
	for i, start := 0, 0; i < len(preparedRows); i++ {
		r := &preparedRows[i]
		r.key = arena[start:r.end:r.end]
		r.pk = byteview.String(r.key[len(table)+1:])
		start = r.end
	}

	var (
		affected          int64
		returningDocs     [][]byte
		fkCheckDocs       [][]byte
		parentUpdates     []parentUpdateDocs
		gidxWS            *GlobalIndexWorkspace
		wantReturning     = parsed.ReturnsRows()
		hasOutgoingFKs    = len(constraints.ForeignKeys()) != 0
		hasReferencingFKs = len(snap.referencingForeignKeys(table)) != 0
	)

	if len(globalIndexes) > 0 {
		gidxWS = new(GlobalIndexWorkspace)
	}

	if image != nil && wantReturning && len(preparedRows) == 1 {
		returningDocs = image.row[:0]
	}

	// Queue only successful writes, in row order. Both input arrays are
	// consumed by value. Compacting their document slots at or behind
	// the current row needs no per-row allocation, even for mixed upserts.
	// The prepared slot retains OLD for an update. Inserts leave it nil.
	actions := constraints.HasRowActions()
	queueAfter := func(current, old []byte) {
		if actions {
			docs[affected] = current
			preparedRows[affected].doc = old
		}
	}
	if !insert.HasConflictAction() {
		// Pre-check existing keys in batched per-group RPCs when inserting
		// multiple rows instead of issuing N sequential ReadPoint RPCs.
		var point [1]bool
		existsBefore := point[:]
		if len(preparedRows) > 1 {
			existsBefore = make([]bool, len(preparedRows))
		}
		if len(preparedRows) == 1 {
			_, found, readErr := s.txn.Read(ctx, preparedRows[0].groupID, preparedRows[0].key)
			if readErr != nil {
				return driver.Result{}, nil, wrapDistributedTxError(readErr)
			}
			existsBefore[0] = found
		} else if len(preparedRows) > 1 {
			byGroup := make(map[uint64][]int)
			groupOrder := make([]uint64, 0, 4)
			for i, r := range preparedRows {
				if _, seen := byGroup[r.groupID]; !seen {
					groupOrder = append(groupOrder, r.groupID)
				}
				byGroup[r.groupID] = append(byGroup[r.groupID], i)
			}
			for _, gid := range groupOrder {
				idxs := byGroup[gid]
				keys := make([][]byte, len(idxs))
				for j, rowIdx := range idxs {
					keys[j] = preparedRows[rowIdx].key
				}
				_, founds, readErr := s.txn.ReadBatch(ctx, gid, keys)
				if readErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(readErr)
				}
				for j, rowIdx := range idxs {
					existsBefore[rowIdx] = founds[j]
				}
			}
		}

		var insertedKeys map[string]struct{}
		if len(preparedRows) > 1 {
			insertedKeys = make(map[string]struct{}, len(preparedRows))
		}
		for i, r := range preparedRows {
			_, dupInBatch := insertedKeys[string(r.key)]
			if existsBefore[i] || dupInBatch {
				return driver.Result{}, nil, driver.ErrDuplicatePrimaryKey
			}
			if len(globalIndexes) > 0 {
				if gErr := s.stageGlobalIndexInsert(ctx, table, globalIndexes, r.doc, gidxWS); gErr != nil {
					return driver.Result{}, nil, gErr
				}
			}
			if putErr := s.putRow(ctx, constraints, r.groupID, r.key, r.doc); putErr != nil {
				return driver.Result{}, nil, wrapDistributedTxError(putErr)
			}
			if insertedKeys != nil {
				insertedKeys[string(r.key)] = struct{}{}
			}
			if hasOutgoingFKs {
				fkCheckDocs = append(fkCheckDocs, r.doc)
			}
			if wantReturning {
				returningDocs = append(returningDocs, r.doc)
			}
			queueAfter(r.doc, nil)
			affected++
		}
	} else if insert.OnConflictDoNothing {
		for _, r := range preparedRows {
			switch conflictTarget.kind {
			case distributedConflictTargetImplicit:
				_, pkExists, readErr := s.txn.Read(ctx, r.groupID, r.key)
				if readErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(readErr)
				}
				if pkExists {
					continue
				}
				if len(globalIndexes) > 0 {
					uqConflict, uqErr := s.anyUniqueGlobalIndexConflict(ctx, table, globalIndexes, r.doc, gidxWS)
					if uqErr != nil {
						return driver.Result{}, nil, uqErr
					}
					if uqConflict {
						continue
					}
				}
			case distributedConflictTargetPrimaryKey:
				_, pkExists, readErr := s.txn.Read(ctx, r.groupID, r.key)
				if readErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(readErr)
				}
				if pkExists {
					continue
				}
			case distributedConflictTargetUniqueIndex:
				_, _, uqConflict, uqErr := s.findUniqueGlobalIndexConflict(ctx, table, conflictTarget.uniqueProgram, r.doc, gidxWS)
				if uqErr != nil {
					return driver.Result{}, nil, uqErr
				}
				if uqConflict {
					continue
				}
				_, pkExists, readErr := s.txn.Read(ctx, r.groupID, r.key)
				if readErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(readErr)
				}
				if pkExists {
					return driver.Result{}, nil, driver.ErrDuplicatePrimaryKey
				}
			}
			if len(globalIndexes) > 0 {
				if gErr := s.stageGlobalIndexInsert(ctx, table, globalIndexes, r.doc, gidxWS); gErr != nil {
					return driver.Result{}, nil, gErr
				}
			}
			if putErr := s.putRow(ctx, constraints, r.groupID, r.key, r.doc); putErr != nil {
				return driver.Result{}, nil, wrapDistributedTxError(putErr)
			}
			if hasOutgoingFKs {
				fkCheckDocs = append(fkCheckDocs, r.doc)
			}
			if wantReturning {
				returningDocs = append(returningDocs, r.doc)
			}
			queueAfter(r.doc, nil)
			affected++
		}
	} else if insert.OnConflictUpdate != nil {
		var exprExec *query.Exec
		if dml != nil && dml.HasConflictUpdateExpressions() {
			exprExec = &query.Exec{Options: query.ExecOptions{Clock: sqlClockFrom(ctx)}}
			defer exprExec.Release()
		}
		touchedPKs := make(map[string]struct{}, len(preparedRows))
		for _, r := range preparedRows {
			var (
				isConflict    bool
				targetGroupID uint64
				targetKey     []byte
				targetPK      string
				existingDoc   []byte
			)
			if conflictTarget.kind == distributedConflictTargetUniqueIndex {
				existOrderedKey, existPK, uqHit, uqErr := s.findUniqueGlobalIndexConflict(ctx, table, conflictTarget.uniqueProgram, r.doc, gidxWS)
				if uqErr != nil {
					return driver.Result{}, nil, uqErr
				}
				if uqHit {
					existGroupID, _, routeErr := s.routeTableKey(snap, table, existOrderedKey)
					if routeErr != nil {
						return driver.Result{}, nil, routeErr
					}
					existKey, _, keyErr := encodeTableDistributedKey(table, existOrderedKey)
					if keyErr != nil {
						return driver.Result{}, nil, keyErr
					}
					existDoc, existFound, readErr := s.txn.Read(ctx, existGroupID, existKey)
					if readErr != nil {
						return driver.Result{}, nil, wrapDistributedTxError(readErr)
					}
					if existFound {
						isConflict = true
						targetGroupID = existGroupID
						targetKey = existKey
						targetPK = existPK
						existingDoc = existDoc
					}
				}
				if !isConflict {
					_, pkExists, readErr := s.txn.Read(ctx, r.groupID, r.key)
					if readErr != nil {
						return driver.Result{}, nil, wrapDistributedTxError(readErr)
					}
					if pkExists {
						return driver.Result{}, nil, driver.ErrDuplicatePrimaryKey
					}
				}
			} else {
				existDoc, pkExists, readErr := s.txn.Read(ctx, r.groupID, r.key)
				if readErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(readErr)
				}
				if pkExists {
					isConflict = true
					targetGroupID = r.groupID
					targetKey = r.key
					targetPK = r.pk
					existingDoc = existDoc
				}
			}

			if isConflict {
				if _, dup := touchedPKs[targetPK]; dup {
					return driver.Result{}, nil, driver.ErrUpsertCardinality
				}
				updatedDoc, matched, matErr := materializeInteractiveConflictUpdate(
					dml, exprExec, insert.OnConflictUpdate,
					existingDoc, r.doc, args, maxDocBytes,
					constraints, driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)},
				)
				if matErr != nil {
					return driver.Result{}, nil, matErr
				}
				if !matched {
					continue
				}
				_, updatedPK, pkErr := extractDistributedPrimaryKey(updatedDoc, pkPointers)
				if pkErr != nil {
					return driver.Result{}, nil, pkErr
				}
				if updatedPK != targetPK {
					return driver.Result{}, nil, driver.ErrUpdatePrimaryKey
				}
				if len(globalIndexes) > 0 {
					updRow := stagedRowUpdate{
						row: distributedCandidateRow{
							groupID: targetGroupID,
							key:     targetKey,
							pk:      targetPK,
							doc:     existingDoc,
						},
						newDoc: updatedDoc,
					}
					if gErr := s.stageGlobalIndexUpdates(ctx, table, globalIndexes, []stagedRowUpdate{updRow}); gErr != nil {
						return driver.Result{}, nil, gErr
					}
				}
				if putErr := s.putRow(ctx, constraints, targetGroupID, targetKey, updatedDoc); putErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(putErr)
				}
				touchedPKs[targetPK] = struct{}{}
				if hasOutgoingFKs {
					fkCheckDocs = append(fkCheckDocs, updatedDoc)
				}
				if hasReferencingFKs {
					parentUpdates = append(parentUpdates, parentUpdateDocs{oldDoc: existingDoc, newDoc: updatedDoc})
				}
				if wantReturning {
					returningDocs = append(returningDocs, updatedDoc)
				}
				queueAfter(updatedDoc, existingDoc)
				affected++
			} else {
				if _, dup := touchedPKs[r.pk]; dup {
					return driver.Result{}, nil, driver.ErrUpsertCardinality
				}
				if len(globalIndexes) > 0 {
					if gErr := s.stageGlobalIndexInsert(ctx, table, globalIndexes, r.doc, gidxWS); gErr != nil {
						return driver.Result{}, nil, gErr
					}
				}
				if putErr := s.putRow(ctx, constraints, r.groupID, r.key, r.doc); putErr != nil {
					return driver.Result{}, nil, wrapDistributedTxError(putErr)
				}
				touchedPKs[r.pk] = struct{}{}
				if hasOutgoingFKs {
					fkCheckDocs = append(fkCheckDocs, r.doc)
				}
				if wantReturning {
					returningDocs = append(returningDocs, r.doc)
				}
				queueAfter(r.doc, nil)
				affected++
			}
		}
	}

	if len(fkCheckDocs) > 0 {
		if err := s.validateClusterForeignKeysInteractive(ctx, snap, table, fkCheckDocs); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if len(parentUpdates) > 0 {
		if err := s.enforceClusterForeignKeysOnUpdateInteractive(ctx, snap, table, parentUpdates, 0); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if actions {
		for i, doc := range docs[:affected] {
			event := sqlast.TriggerInsert
			old := preparedRows[i].doc
			state := aggregate
			if old != nil {
				state = onConflict
				event = sqlast.TriggerUpdate
			}
			if err := s.observeAfterTriggerImages(ctx, snap, constraints, doc, old, event, state); err != nil {
				return driver.Result{}, nil, err
			}
		}
	}
	return driver.Result{RowsAffected: affected}, returningDocs, nil
}

func (s *DistributedTxSession) execUpdateRows(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	text string,
	args []any,
	constraints *driver.ClusterTableConstraints,
	aggregate *driver.TransitionAggregates,
) (driver.Result, [][]byte, error) {
	update := parsed.Update
	if update == nil {
		return driver.Result{}, nil, ErrPlanParameters
	}
	table := parsed.Table()
	pkPointers, pkCols, maxDocBytes := s.tableMeta(snap, table)

	if err := constraints.ValidateUpdateAssignments(update.Assignments); err != nil {
		return driver.Result{}, nil, err
	}
	globalIndexes, err := compileTableGlobalIndexes(snap, table)
	if err != nil {
		return driver.Result{}, nil, err
	}

	// Rows are staged as they are read. Work that must see the whole
	// statement (global index claims, foreign keys, AFTER ROW triggers,
	// RETURNING) keeps only what it needs, and only when the table has it.
	var (
		affected          int64
		returningDocs     [][]byte
		updatedDocs       [][]byte
		pairs             []parentUpdateDocs
		hasOutgoingFKs    = len(constraints.ForeignKeys()) != 0
		hasReferencingFKs = len(snap.referencingForeignKeys(table)) != 0
		rowActions        = constraints.HasRowActions()
		wantReturning     = parsed.ReturnsRows()
		gidx              = globalIndexUpdates{table: table, programs: globalIndexes}
		moves             []distributedRowMove
	)
	account := func(row distributedCandidateRow, newDoc []byte) {
		if hasOutgoingFKs {
			updatedDocs = append(updatedDocs, newDoc)
		}
		if hasReferencingFKs || rowActions {
			pairs = append(pairs, parentUpdateDocs{oldDoc: bytes.Clone(row.doc), newDoc: newDoc})
		}
		if wantReturning {
			returningDocs = append(returningDocs, newDoc)
		}
		affected++
	}
	stage := func(row distributedCandidateRow, newDoc []byte) error {
		if len(globalIndexes) > 0 {
			if err := gidx.release(ctx, s, row.doc, newDoc); err != nil {
				return err
			}
		}
		if err := s.putRow(ctx, constraints, row.groupID, row.key, newDoc); err != nil {
			return wrapDistributedTxError(err)
		}
		account(row, newDoc)
		return nil
	}

	isJoinUpdate := update.Filter != nil && (len(update.Filter.From) > 1 || update.Filter.With != nil)
	if isJoinUpdate && len(update.Assignments) > 0 {
		stagedUpdates, err := s.evalDistributedUpdateFromJoin(
			ctx, snap, table, pkPointers, maxDocBytes, update, text, args, constraints,
		)
		if err != nil {
			return driver.Result{}, nil, err
		}
		for _, u := range stagedUpdates {
			if err := stage(u.row, u.newDoc); err != nil {
				return driver.Result{}, nil, err
			}
		}
	} else {
		dml, prepErr := query.PrepareParsedDML(text, parsed)
		if prepErr != nil {
			return driver.Result{}, nil, prepErr
		}
		defer dml.Release()

		var exprExec *query.Exec
		if dml.HasUpdateExpressions() {
			exprExec = &query.Exec{Options: query.ExecOptions{Clock: sqlClockFrom(ctx)}}
			defer exprExec.Release()
		}

		apply := func(row distributedCandidateRow) error {
			var (
				doc    []byte
				docErr error
			)
			switch {
			case len(update.Assignments) == 0:
				doc, docErr = dml.Document(update.Doc, args)
			case exprExec != nil:
				doc, docErr = driver.MaterializePreparedUpdateAssignmentsWithDefaults(dml, exprExec, row.doc, args, maxDocBytes, constraints, driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
			default:
				doc, docErr = driver.ApplyColumnAssignmentsWithDefaults(row.doc, update.Assignments, args, maxDocBytes, constraints, driver.ExprEnv{Sequences: s.executor.clusterIDGen(), Clock: sqlClockFrom(ctx)})
			}
			if docErr != nil {
				return docErr
			}
			if constraints.HasGenerated() || constraints.HasJSONColumns() {
				if doc, docErr = constraints.ApplyGenerated(doc, maxDocBytes); docErr != nil {
					return docErr
				}
			}
			newDoc, docErr := vibejson.AppendCanonicalize(nil, doc)
			if docErr != nil {
				return docErr
			}
			if rowActions {
				if newDoc, docErr = constraints.BeforeImages(newDoc, row.doc, sqlast.TriggerUpdate, maxDocBytes); docErr != nil {
					return docErr
				}
			}
			newOrderedKey, newPK, pkErr := extractDistributedPrimaryKey(newDoc, pkPointers)
			if pkErr != nil {
				return pkErr
			}
			if constraints.HasSchema() {
				if schemaErr := constraints.ValidateSchema(newDoc, maxDocBytes); schemaErr != nil {
					return schemaErr
				}
			}
			if constraints.HasChecks() {
				if chkErr := constraints.ValidateCheck(newDoc, sqlClockFrom(ctx)); chkErr != nil {
					return chkErr
				}
			}
			if newPK != row.pk {
				if len(update.Assignments) == 0 {
					// A whole-document replacement names no key column.
					return driver.ErrUpdatePrimaryKey
				}
				// A primary-key change moves the row, possibly to another
				// shard. Moves are applied after the scan so the scan never
				// sees a row it already moved.
				// The scan lends row's buffers only for this call.
				row.doc, row.key, row.pk = bytes.Clone(row.doc), bytes.Clone(row.key), strings.Clone(row.pk)
				moves = append(moves, distributedRowMove{
					row: row, newDoc: newDoc, newOrderedKey: newOrderedKey,
				})
				return nil
			}
			return stage(row, newDoc)
		}

		if mutationNeedsSelect(dml, update.OrderBy, update.Limit) {
			matched, err := s.selectDistributedMutationCandidates(
				ctx, snap, table, pkPointers, text, update.Pos,
				update.Filter, update.OrderBy, update.Limit, args,
			)
			if err != nil {
				return driver.Result{}, nil, err
			}
			for _, row := range matched {
				if err := apply(row); err != nil {
					return driver.Result{}, nil, err
				}
			}
		} else {
			// The filter runs on its own prepared statement: a Filter
			// belongs to the DMLStatement that made it, and dml evaluates
			// the assignments while the filter is mid-pass.
			filterDML, prepErr := query.PrepareParsedDML(text, parsed)
			if prepErr != nil {
				return driver.Result{}, nil, prepErr
			}
			defer filterDML.Release()
			if err := s.forEachDMLTarget(ctx, snap, table, pkPointers, pkCols, update.Filter, filterDML, args, apply); err != nil {
				return driver.Result{}, nil, err
			}
		}
	}

	if len(moves) > 0 {
		if err := s.applyRowMoves(ctx, snap, table, moves, len(globalIndexes) > 0, &gidx); err != nil {
			return driver.Result{}, nil, err
		}
		for i := range moves {
			account(moves[i].row, moves[i].newDoc)
		}
	}
	if affected == 0 {
		return driver.Result{}, nil, nil
	}
	if len(globalIndexes) > 0 {
		if err := gidx.claim(ctx, s); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if len(updatedDocs) > 0 {
		if err := s.validateClusterForeignKeysInteractive(ctx, snap, table, updatedDocs); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if hasReferencingFKs && len(pairs) > 0 {
		if err := s.enforceClusterForeignKeysOnUpdateInteractive(ctx, snap, table, pairs, 0); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if rowActions {
		for _, u := range pairs {
			if err := s.observeAfterTriggerImages(ctx, snap, constraints, u.newDoc, u.oldDoc, sqlast.TriggerUpdate, aggregate); err != nil {
				return driver.Result{}, nil, err
			}
		}
	}
	return driver.Result{RowsAffected: affected}, returningDocs, nil
}

func (s *DistributedTxSession) execDeleteRows(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	text string,
	args []any,
	constraints *driver.ClusterTableConstraints,
	aggregate *driver.TransitionAggregates,
) (driver.Result, [][]byte, error) {
	del := parsed.Delete
	if del == nil {
		return driver.Result{}, nil, ErrPlanParameters
	}
	table := parsed.Table()
	pkPointers, pkCols, maxDocBytes := s.tableMeta(snap, table)

	globalIndexes, err := compileTableGlobalIndexes(snap, table)
	if err != nil {
		return driver.Result{}, nil, err
	}

	var (
		affected      int64
		returningDocs [][]byte
		deletedDocs   [][]byte
		gidxWS        GlobalIndexWorkspace
		wantReturning = parsed.ReturnsRows()
		actions       = constraints.HasDeleteTriggers()
		// Deleted images are kept only for the work that needs them after
		// the last row: foreign key actions, AFTER ROW triggers, RETURNING.
		keepDeleted = actions || len(snap.referencingForeignKeys(table)) != 0
	)
	remove := func(row distributedCandidateRow) error {
		if actions {
			if _, err := constraints.BeforeImages(nil, row.doc, sqlast.TriggerDelete, maxDocBytes); err != nil {
				return err
			}
		}
		if len(globalIndexes) > 0 {
			if err := s.stageGlobalIndexDelete(ctx, table, globalIndexes, row.doc, &gidxWS); err != nil {
				return err
			}
		}
		if err := s.txn.Delete(ctx, row.groupID, row.key); err != nil {
			return wrapDistributedTxError(err)
		}
		if keepDeleted || wantReturning {
			doc := bytes.Clone(row.doc)
			if keepDeleted {
				deletedDocs = append(deletedDocs, doc)
			}
			if wantReturning {
				returningDocs = append(returningDocs, doc)
			}
		}
		affected++
		return nil
	}

	dml, err := query.PrepareParsedDML(text, parsed)
	if err != nil {
		return driver.Result{}, nil, err
	}
	defer dml.Release()
	if mutationNeedsSelect(dml, del.OrderBy, del.Limit) {
		matched, err := s.selectDistributedMutationCandidates(
			ctx, snap, table, pkPointers, text, del.Pos,
			del.Filter, del.OrderBy, del.Limit, args,
		)
		if err != nil {
			return driver.Result{}, nil, err
		}
		for _, row := range matched {
			if err := remove(row); err != nil {
				return driver.Result{}, nil, err
			}
		}
	} else if err := s.forEachDMLTarget(ctx, snap, table, pkPointers, pkCols, del.Filter, dml, args, remove); err != nil {
		return driver.Result{}, nil, err
	}

	if len(deletedDocs) > 0 {
		if err := s.enforceClusterForeignKeysOnDeleteInteractive(ctx, snap, table, deletedDocs, 0); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if actions {
		for _, doc := range deletedDocs {
			if err := s.observeAfterTriggerImages(ctx, snap, constraints, nil, doc, sqlast.TriggerDelete, aggregate); err != nil {
				return driver.Result{}, nil, err
			}
		}
	}
	return driver.Result{RowsAffected: affected}, returningDocs, nil
}

func (s *DistributedTxSession) tableShardedByPrimaryKey(snap *Snapshot, table string, pkPointers []string) bool {
	placement, spec, manifest, ok := snap.plannerTableFor(table)
	if !ok || manifest == nil || len(pkPointers) == 0 || spec.Arity != len(pkPointers) {
		return false
	}
	return slices.Equal(placement.Columns, pkPointers)
}

// filterDistributedCandidates returns the candidates an UPDATE or DELETE
// selects. The candidates are the whole target table, held in memory because
// the transaction created or altered it.
func filterDistributedCandidates(
	dml *query.DMLStatement,
	candidates []distributedCandidateRow,
	args []any,
	clock query.Clock,
) ([]distributedCandidateRow, error) {
	if tree := dml.Tree(); tree.Update != nil && tree.Update.Limit != nil ||
		tree.Delete != nil && tree.Delete.Limit != nil {
		return nil, sqlast.NewFeatureNotSupportedError("", 0,
			"a write to a table created or altered in this transaction cannot have a LIMIT")
	}
	switch sel := dml.RowSelection(); sel {
	case query.SelectsEveryRow:
		return candidates, nil
	case query.SelectsByRowFilter:
	case query.SelectsByStatement:
		return selectDistributedCandidates(dml, candidates, args, clock)
	default:
		return nil, errUnfilteredMutation(sel)
	}
	byPK := make(map[string]distributedCandidateRow, len(candidates))
	for _, c := range candidates {
		byPK[c.pk] = c
	}
	exec := &query.Exec{Options: query.ExecOptions{Clock: clock}}
	defer exec.Release()
	matched := make([]distributedCandidateRow, 0, len(candidates))
	f, err := dml.Filter(exec, args, func(key, _ []byte) error {
		if row, ok := byPK[string(key)]; ok {
			matched = append(matched, row)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, c := range candidates {
		if err := f.Add([]byte(c.pk), c.doc); err != nil {
			return nil, err
		}
	}
	if err := f.Done(); err != nil {
		return nil, err
	}
	return matched, nil
}

// selectDistributedCandidates runs the statement's own SELECT over the
// candidates, for a WHERE that computes over the table's columns. One that
// reads another relation is refused: only the candidates are at hand.
func selectDistributedCandidates(
	dml *query.DMLStatement,
	candidates []distributedCandidateRow,
	args []any,
	clock query.Clock,
) ([]distributedCandidateRow, error) {
	var where *sqlast.SelectStmt
	switch tree := dml.Tree(); tree.Kind {
	case sqlast.KindUpdate:
		where = tree.Update.Filter
	case sqlast.KindDelete:
		where = tree.Delete.Filter
	}
	if where == nil || len(where.From) != 1 || where.With != nil || dmlExprHasSubquery(where.Where) {
		return nil, sqlast.NewFeatureNotSupportedError("", 0,
			"a write to a table created or altered in this transaction cannot read another relation in its WHERE")
	}
	// Each candidate is tested alone, so a match needs no key to find its row.
	rows := dml.JoinFilter()
	var db store.Database
	col, err := db.CreateTable(rows.Table(), store.Options{})
	if err != nil {
		return nil, err
	}
	exec := &query.Exec{Options: query.ExecOptions{Clock: clock}}
	defer exec.Release()
	matched := make([]distributedCandidateRow, 0, len(candidates))
	for i := range candidates {
		if _, err := col.Put("row", candidates[i].doc); err != nil {
			return nil, err
		}
		cursor, err := rows.RunInto(exec, query.FromDatabase(db.Snapshot(), rows.Table()), args)
		if err != nil {
			return nil, err
		}
		if cursor.Next() {
			matched = append(matched, candidates[i])
		}
	}
	return matched, nil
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
	tables := collectSelectPhysicalTables(tree)
	var db store.Database
	primaryTable := ""
	touchedGroups := make(map[uint64]struct{}, 4)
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
			if orderedKey, ok := exactPrimaryKeyFromExpr(tree.Where, pkCols, args); ok {
				groupID, _, routeErr := s.routeTableKey(snap, table, orderedKey)
				if routeErr != nil {
					return query.Cursor{}, nil, distributedTxQueryStats{}, routeErr
				}
				touchedGroups[groupID] = struct{}{}
				pointLookup = true
				key, pkKey, keyErr := encodeTableDistributedKey(table, orderedKey)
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
					rows = append(rows, distributedCandidateRow{pk: pkKey, doc: doc})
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
				touchedGroups[sh.groupID] = struct{}{}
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
		shardsFanned: len(touchedGroups),
		pointLookup:  pointLookup,
	}, nil
}

func collectSelectPhysicalTables(tree *sqlast.SelectStmt) []string {
	if tree == nil {
		return nil
	}
	var tables []string
	seen := make(map[string]struct{})
	var walk func(s *sqlast.SelectStmt, ctes map[string]struct{})
	walk = func(s *sqlast.SelectStmt, ctes map[string]struct{}) {
		if s == nil {
			return
		}
		localCTEs := ctes
		if s.With != nil && len(s.With.CTEs) > 0 {
			localCTEs = make(map[string]struct{}, len(ctes)+len(s.With.CTEs))
			for k := range ctes {
				localCTEs[k] = struct{}{}
			}
			for i := range s.With.CTEs {
				walk(s.With.CTEs[i].Query, localCTEs)
				localCTEs[s.With.CTEs[i].Name] = struct{}{}
			}
		}
		if s.Set != nil && s.Set.Root != nil {
			var walkSet func(n *sqlast.SetExpr)
			walkSet = func(n *sqlast.SetExpr) {
				if n == nil {
					return
				}
				if n.Select != nil {
					walk(n.Select, localCTEs)
				}
				if n.First != nil {
					walk(n.First, localCTEs)
				}
				if n.Table != nil && n.Table.Ref.Query != nil {
					walk(n.Table.Ref.Query, localCTEs)
				}
				walkSet(n.Left)
				walkSet(n.Right)
				walkSet(n.Child)
			}
			walkSet(s.Set.Root)
		}
		var walkExpr func(e *sqlast.Expr)
		var walkScalar func(se *sqlast.ScalarExpr)
		walkScalar = func(se *sqlast.ScalarExpr) {
			if se == nil {
				return
			}
			walkScalar(se.Left)
			walkScalar(se.Right)
			walkScalar(se.Else)
			for i := range se.Whens {
				walkExpr(se.Whens[i].Predicate)
				walkScalar(se.Whens[i].Match)
				walkScalar(se.Whens[i].Result)
			}
		}
		walkExpr = func(e *sqlast.Expr) {
			if e == nil {
				return
			}
			if e.Subquery != nil {
				walk(e.Subquery, localCTEs)
			}
			walkScalar(e.ScalarLeft)
			walkScalar(e.ScalarRight)
			for _, kid := range e.Kids {
				walkExpr(kid)
			}
		}
		for i := range s.From {
			rel := &s.From[i]
			switch rel.Kind {
			case sqlast.RelationTable:
				if _, isCTE := localCTEs[rel.Name]; isCTE {
					continue
				}
				if _, dup := seen[rel.Name]; !dup {
					seen[rel.Name] = struct{}{}
					tables = append(tables, rel.Name)
				}
			case sqlast.RelationDerived:
				walk(rel.Query, localCTEs)
			}
			if rel.On != nil {
				walkExpr(rel.On.Expr)
			}
		}
		walkExpr(s.Where)
		walkExpr(s.Having)
		for i := range s.Columns {
			walkScalar(s.Columns[i].Scalar)
		}
		for i := range s.OrderBy {
			walkScalar(s.OrderBy[i].Scalar)
		}
	}
	walk(tree, nil)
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
		if parsed.Insert.Source != nil && parsed.Insert.OnConflictUpdate != nil {
			return sqlast.NewFeatureNotSupportedError(
				text, parsed.Insert.OnConflictUpdate.Pos,
				"INSERT ... SELECT with ON CONFLICT DO UPDATE is not supported",
			)
		}
		return nil
	case sqlast.KindUpdate:
		if parsed.Update == nil {
			return ErrPlanParameters
		}
		return nil
	case sqlast.KindDelete:
		if parsed.Delete == nil {
			return ErrPlanParameters
		}
		return nil
	default:
		return nil
	}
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
	if expr == nil || len(pkCols) == 0 || len(pkCols) > distribution.KeyspaceWidth {
		return nil, false
	}
	if len(pkCols) == 1 {
		scalar, _, ok := extractExactPKFromExpr(expr, pkCols[0], args)
		if !ok {
			return nil, false
		}
		orderedKey, err := encodeOrderedTupleKey([]distribution.Scalar{scalar})
		if err != nil {
			return nil, false
		}
		return orderedKey, true
	}
	scalars := make([]distribution.Scalar, len(pkCols))
	found := make([]bool, len(pkCols))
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
			spec := path.Spec()
			for i, col := range pkCols {
				if spec == col || spec == "/"+col {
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
			spec := e.Path.Spec()
			for i, col := range pkCols {
				if spec == col || spec == "/"+col {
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
		return nil, false
	}
	for _, ok := range found {
		if !ok {
			return nil, false
		}
	}
	orderedKey, err := encodeOrderedTupleKey(scalars)
	if err != nil {
		return nil, false
	}
	return orderedKey, true
}

func matchesDistributedPKPath(path *sqlast.PathExpr, col string) bool {
	if path == nil {
		return false
	}
	var scratch [96]byte
	spec := path.AppendSpec(scratch[:0])
	return string(spec) == col || len(spec) > 0 && spec[0] == '/' && string(spec[1:]) == col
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

var errTriggerNeedsInteractive = sqlStateError{"0A000", "row trigger actions require interactive DML"}

// The outer statement owns the savepoint. Re-entering through ExecParsed
// would create another savepoint with the same name and reread the catalog.
func (s *DistributedTxSession) afterTriggerRow(ctx context.Context, snap *Snapshot, c *driver.ClusterTableConstraints, doc []byte, event sqlast.TriggerEvent) error {
	return s.afterTriggerImages(ctx, snap, c, doc, nil, event)
}

func (s *DistributedTxSession) afterTriggerImages(ctx context.Context, snap *Snapshot, c *driver.ClusterTableConstraints, doc, old []byte, event sqlast.TriggerEvent) error {
	e := s.borrowTriggerEmitter(ctx, snap)
	defer e.release()
	return c.AfterImages(doc, old, event, e.emit, e)
}

// The procedural VM holds its emitter until the current program returns.
// Reuse the callback across rows, borrowing a separate frame for recursion.
type distributedTriggerEmitter struct {
	session *DistributedTxSession
	ctx     context.Context
	snap    *Snapshot
	emit    func(*sqlast.Statement, string, []any) error
}

var distributedTriggerEmitters sync.Pool

func newDistributedTriggerEmitter() *distributedTriggerEmitter {
	e := new(distributedTriggerEmitter)
	e.emit = func(stmt *sqlast.Statement, text string, args []any) error {
		return e.session.emitTriggerInsert(e.ctx, e.snap, stmt, text, args)
	}
	return e
}

func (s *DistributedTxSession) borrowTriggerEmitter(ctx context.Context, snap *Snapshot) *distributedTriggerEmitter {
	e, _ := distributedTriggerEmitters.Get().(*distributedTriggerEmitter)
	if e == nil {
		e = newDistributedTriggerEmitter()
	}
	e.session, e.ctx, e.snap = s, ctx, snap
	return e
}

func (e *distributedTriggerEmitter) release() {
	e.session, e.ctx, e.snap = nil, nil, nil
	distributedTriggerEmitters.Put(e)
}

func (s *DistributedTxSession) emitTriggerInsert(ctx context.Context, snap *Snapshot, stmt *sqlast.Statement, text string, args []any) error {
	if s.triggerDepth >= 32 {
		return sqlStateError{"54001", "trigger nesting depth exceeded"}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if stmt == nil || stmt.Kind != sqlast.KindInsert || stmt.Insert == nil || stmt.Insert.Source != nil || stmt.Insert.HasConflictAction() || stmt.ReturnsRows() {
		return errTriggerNeedsInteractive
	}
	if invoker := s.triggerInvoker; invoker != nil {
		if err := invoker.CheckTablePrivilege(ctx, stmt.Table(), sqlast.PrivInsert); err != nil {
			return err
		}
	}
	for b := s.batch; b != nil; b = b.previous {
		if b.stmt == stmt && b.depth == s.triggerDepth {
			s.triggerDepth++
			err := b.start(ctx, snap, s)
			if err == nil {
				_, _, err = s.execInsertRows(ctx, snap, stmt, text, args, b.target, b.aggregate, nil, nil)
			}
			s.triggerDepth--
			return err
		}
	}
	s.triggerDepth++
	_, _, err := s.execTriggeredDML(ctx, snap, stmt, text, args)
	s.triggerDepth--
	return err
}

// loadSearchCorpus copies one MVCC page directly into the query-local table.
// The scan buffers may be reused immediately after UpdateTables returns.
// Avoid rebuilding a persistent tree and a chunk for every visible document.
func (s *DistributedTxSession) loadSearchCorpus(ctx context.Context, table string, shards []distributedShardTarget, col *store.Table, opts query.ExecOptions) error {
	prefix := EncodeDistributedTablePrefix(table)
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

// distributedRowMove is an UPDATE whose new image has a different primary key.
type distributedRowMove struct {
	row           distributedCandidateRow
	newDoc        []byte
	newOrderedKey []byte
	newGroupID    uint64
	newKey        []byte
}

// applyRowMoves stages primary-key changes in scan order, like the local
// engine and PostgreSQL's immediate primary-key check: each move deletes its
// old key and claims its new one, and a new key that is still live at that
// point is a duplicate. Existence is read once per destination group before
// any move; the statement's own moves are tracked locally.
func (s *DistributedTxSession) applyRowMoves(
	ctx context.Context,
	snap *Snapshot,
	table string,
	moves []distributedRowMove,
	globalIndexes bool,
	gidx *globalIndexUpdates,
) error {
	byGroup := make(map[uint64][]int, 4)
	for i := range moves {
		mv := &moves[i]
		groupID, _, err := s.routeTableKey(snap, table, mv.newOrderedKey)
		if err != nil {
			return err
		}
		key, _, err := encodeTableDistributedKey(table, mv.newOrderedKey)
		if err != nil {
			return err
		}
		mv.newGroupID, mv.newKey = groupID, key
		byGroup[groupID] = append(byGroup[groupID], i)
	}
	existedBefore := make([]bool, len(moves))
	keys := make([][]byte, 0, len(moves))
	for groupID, idxs := range byGroup {
		keys = keys[:0]
		for _, i := range idxs {
			keys = append(keys, moves[i].newKey)
		}
		_, found, err := s.txn.ReadBatch(ctx, groupID, keys)
		if err != nil {
			return wrapDistributedTxError(err)
		}
		for j, i := range idxs {
			existedBefore[i] = found[j]
		}
	}
	rowID := func(groupID uint64, key []byte) string {
		return strconv.FormatUint(groupID, 16) + "\x00" + string(key)
	}
	live := make(map[string]bool, 2*len(moves))
	for i := range moves {
		mv := &moves[i]
		live[rowID(mv.row.groupID, mv.row.key)] = false
		newID := rowID(mv.newGroupID, mv.newKey)
		exists, tracked := live[newID]
		if !tracked {
			exists = existedBefore[i]
		}
		if exists {
			return driver.ErrDuplicatePrimaryKey
		}
		live[newID] = true
		if globalIndexes {
			if err := gidx.release(ctx, s, mv.row.doc, mv.newDoc); err != nil {
				return err
			}
		}
		if err := s.txn.Delete(ctx, mv.row.groupID, mv.row.key); err != nil {
			return wrapDistributedTxError(err)
		}
		if err := s.putRow(ctx, snap.declaredTableConstraints(table), mv.newGroupID, mv.newKey, mv.newDoc); err != nil {
			return wrapDistributedTxError(err)
		}
	}
	return nil
}
