package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

const (
	defaultDistributedMaxDocBytes = 1 << 20
	distributedStmtSavepointName  = "\x00stmt"
)

// EncodeDistributedKey encodes (table, primaryKey) into a canonical byte key
// scoped to the table namespace within a shard group.
func EncodeDistributedKey(table, pk string) []byte {
	key := make([]byte, len(table)+1+len(pk))
	copy(key, table)
	key[len(table)] = 0
	copy(key[len(table)+1:], pk)
	return key
}

// EncodeDistributedTablePrefix returns the byte prefix matching all keys of table.
func EncodeDistributedTablePrefix(table string) []byte {
	prefix := make([]byte, len(table)+1)
	copy(prefix, table)
	prefix[len(table)] = 0
	return prefix
}

// DecodeDistributedKey splits an encoded distributed key back into (table, pk).
func DecodeDistributedKey(encoded []byte) (table, pk string, ok bool) {
	sep := bytes.IndexByte(encoded, 0)
	if sep <= 0 || sep+1 >= len(encoded) {
		return "", "", false
	}
	return string(encoded[:sep]), string(encoded[sep+1:]), true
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
// SingleGroupCommitter, and ParticipantKeyScanner to shard-level MVCC storage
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

// ScanKeys implements distributedtxn.ParticipantKeyScanner.
func (a *ShardParticipantAdapter) ScanKeys(ctx context.Context, groupID uint64, prefix []byte) ([][]byte, error) {
	if scanner, ok := a.Store.(distributedtxn.ParticipantKeyScanner); ok {
		return scanner.ScanKeys(ctx, groupID, prefix)
	}
	return nil, fmt.Errorf("gateway: participant store %T does not implement ParticipantKeyScanner", a.Store)
}

// CleanupTxn forwards per-transaction cleanup when the wrapped store
// implements distributedtxn.ParticipantTxnCleaner.
func (a *ShardParticipantAdapter) CleanupTxn(txnID uint64) {
	if cleaner, ok := a.Store.(distributedtxn.ParticipantTxnCleaner); ok {
		cleaner.CleanupTxn(txnID)
	}
}

// DistributedTxSession binds one active interactive distributed SQL transaction
// to a gateway Executor's shard catalog and a distributedtxn.InteractiveCoordinator.
type DistributedTxSession struct {
	executor       *Executor
	coord          *distributedtxn.InteractiveCoordinator
	txn            *distributedtxn.InteractiveTxn
	readOnly       bool
	isolation      driver.IsolationLevel
	savepointNames []string
}

// IsClean reports whether the session's transaction is active and has neither
// staged writes nor recorded reads.
func (s *DistributedTxSession) IsClean() bool {
	return s != nil && s.txn != nil && s.txn.IsClean()
}

// Expired reports whether the underlying interactive transaction was aborted
// by the coordinator expiration reaper.
func (s *DistributedTxSession) Expired() bool {
	return s != nil && s.txn != nil && s.txn.Expired()
}

// BeginDistributedTx starts an interactive multi-shard SQL transaction backed
// by coord and routed through e's current catalog snapshot.
func (e *Executor) BeginDistributedTx(
	ctx context.Context,
	coord *distributedtxn.InteractiveCoordinator,
	opts driver.TxOptions,
) (*DistributedTxSession, error) {
	if e == nil || e.catalog == nil || e.catalog.Current() == nil {
		return nil, ErrNoCatalog
	}
	if coord == nil {
		return nil, distributedtxn.ErrInvalidConfig
	}
	var beginOpts distributedtxn.BeginOptions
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
	txn, err := coord.BeginWithOptions(ctx, beginOpts)
	if err != nil {
		return nil, err
	}
	return &DistributedTxSession{
		executor:  e,
		coord:     coord,
		txn:       txn,
		readOnly:  opts.ReadOnly,
		isolation: opts.Isolation,
	}, nil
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
func (s *DistributedTxSession) Savepoint(name string) error {
	if s == nil || s.txn == nil {
		return driver.ErrNoTransaction
	}
	if strings.ContainsRune(name, 0) {
		return wrapDistributedTxError(distributedtxn.ErrInvalidSavepoint)
	}
	if len(s.savepointNames) >= maxPostgresSavepoints {
		return driver.ErrTooManySavepoints
	}
	if err := s.txn.Savepoint(name); err != nil {
		return wrapDistributedTxError(err)
	}
	s.savepointNames = append(s.savepointNames, name)
	return nil
}

// RollbackTo rolls back staged multi-shard writes and reads to the most recent
// savepoint with name, keeping that savepoint active.
func (s *DistributedTxSession) RollbackTo(name string) error {
	if s == nil || s.txn == nil {
		return driver.ErrNoTransaction
	}
	if strings.ContainsRune(name, 0) {
		return wrapDistributedTxError(distributedtxn.ErrInvalidSavepoint)
	}
	if err := s.txn.RollbackTo(name); err != nil {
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
func (s *DistributedTxSession) ReleaseSavepoint(name string) error {
	if s == nil || s.txn == nil {
		return driver.ErrNoTransaction
	}
	if strings.ContainsRune(name, 0) {
		return wrapDistributedTxError(distributedtxn.ErrInvalidSavepoint)
	}
	if err := s.txn.ReleaseSavepoint(name); err != nil {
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
	s.savepointNames = nil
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
	s.savepointNames = nil
	return wrapDistributedTxError(s.txn.Rollback(ctx))
}

func wrapDistributedTxError(err error) error {
	if err == nil {
		return nil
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
	return s.execParsedWithReturning(ctx, &parsed, text, args)
}

// ExecParsed executes a parsed INSERT, UPDATE, or DELETE statement inside the
// active interactive distributed transaction.
func (s *DistributedTxSession) ExecParsed(
	ctx context.Context,
	parsed *sqlast.Statement,
	text string,
	args []any,
) (driver.Result, error) {
	res, _, err := s.execParsedWithReturning(ctx, parsed, text, args)
	return res, err
}

func (s *DistributedTxSession) execParsedWithReturning(
	ctx context.Context,
	parsed *sqlast.Statement,
	text string,
	args []any,
) (driver.Result, [][]byte, error) {
	if s == nil || s.txn == nil {
		return driver.Result{}, nil, driver.ErrNoTransaction
	}
	if s.readOnly {
		return driver.Result{}, nil, driver.ErrReadOnlyTransaction
	}
	if err := ctx.Err(); err != nil {
		return driver.Result{}, nil, err
	}
	snap := s.executor.catalog.Current()
	if snap == nil {
		return driver.Result{}, nil, ErrNoCatalog
	}
	if err := distributedTxDMLShape(parsed, text); err != nil {
		return driver.Result{}, nil, err
	}
	if err := s.txn.Savepoint(distributedStmtSavepointName); err != nil {
		return driver.Result{}, nil, wrapDistributedTxError(err)
	}
	var (
		res           driver.Result
		returningDocs [][]byte
		execErr       error
	)
	switch parsed.Kind {
	case sqlast.KindInsert:
		res, returningDocs, execErr = s.execInsert(ctx, snap, parsed, text, args)
	case sqlast.KindUpdate:
		res, returningDocs, execErr = s.execUpdate(ctx, snap, parsed, text, args)
	case sqlast.KindDelete:
		res, returningDocs, execErr = s.execDelete(ctx, snap, parsed, text, args)
	default:
		execErr = sqlast.NewFeatureNotSupportedError(text, 0, "distributed interactive transactions support SELECT, INSERT, UPDATE, and DELETE")
	}
	if execErr != nil {
		_ = s.txn.RollbackTo(distributedStmtSavepointName)
		_ = s.txn.ReleaseSavepoint(distributedStmtSavepointName)
		return driver.Result{}, nil, execErr
	}
	_ = s.txn.ReleaseSavepoint(distributedStmtSavepointName)
	return res, returningDocs, nil
}

func (s *DistributedTxSession) tableMeta(snap *Snapshot, table string) (pkPointer string, pkColumn string, maxDocBytes int) {
	pkPointer = "/id"
	maxDocBytes = defaultDistributedMaxDocBytes
	for _, profile := range snap.replicatedTableProfiles() {
		if profile.Table == table {
			if profile.PrimaryKey != "" {
				pkPointer = profile.PrimaryKey
			}
			if profile.MaxDocumentBytes > 0 {
				maxDocBytes = int(profile.MaxDocumentBytes)
			}
			break
		}
	}
	pkColumn = strings.TrimPrefix(pkPointer, "/")
	if strings.Contains(pkColumn, "~") {
		pkColumn = strings.ReplaceAll(strings.ReplaceAll(pkColumn, "~1", "/"), "~0", "~")
	}
	return pkPointer, pkColumn, maxDocBytes
}

func (s *DistributedTxSession) routeTableScalar(
	snap *Snapshot,
	table string,
	scalar distribution.Scalar,
) (uint64, distribution.ShardID, error) {
	placement, spec, manifest, ok := snap.plannerTableFor(table)
	if !ok || manifest == nil {
		return 0, "", &CatalogError{Reason: fmt.Sprintf("table %q has no placement in pinned catalog generation", table)}
	}
	mapper := distribution.NewNativeMapperWithBucketBits(spec.Arity, spec.EffectiveBucketBits())
	var tuple [1]distribution.Scalar
	tuple[0] = scalar
	point, err := mapper.PointFor(tuple[:])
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
	placement, _, manifest, ok := snap.plannerTableFor(table)
	if !ok || manifest == nil {
		return nil, &CatalogError{Reason: fmt.Sprintf("table %q has no placement in pinned catalog generation", table)}
	}
	count := manifest.ShardCount()
	shards := make([]distributedShardTarget, 0, count)
	for i := 0; i < count; i++ {
		sh, shOK := manifest.ShardInfo(i)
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

func (s *DistributedTxSession) scanTable(ctx context.Context, snap *Snapshot, table string) ([]distributedCandidateRow, error) {
	shards, err := s.tableShards(snap, table)
	if err != nil {
		return nil, err
	}
	prefix := EncodeDistributedTablePrefix(table)
	var rows []distributedCandidateRow
	for _, sh := range shards {
		kvs, err := s.txn.ScanPrefix(ctx, sh.groupID, prefix)
		if err != nil {
			return nil, wrapDistributedTxError(err)
		}
		for _, kv := range kvs {
			_, pk, ok := DecodeDistributedKey(kv.Key)
			if !ok {
				continue
			}
			rows = append(rows, distributedCandidateRow{
				groupID: sh.groupID,
				key:     kv.Key,
				pk:      pk,
				doc:     kv.Value,
			})
		}
	}
	return rows, nil
}

func (s *DistributedTxSession) execInsert(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	text string,
	args []any,
) (driver.Result, [][]byte, error) {
	insert := parsed.Insert
	if insert == nil {
		return driver.Result{}, nil, ErrPlanParameters
	}
	table := parsed.Table()
	pkPointer, _, maxDocBytes := s.tableMeta(snap, table)

	docs := make([][]byte, 0, len(insert.Rows))
	constraints := snap.declaredTableConstraints(table)
	if len(insert.Columns) != 0 {
		encoder, err := driver.PrepareFlatInsertEncoder(insert)
		if err != nil {
			return driver.Result{}, nil, err
		}
		for i := range insert.Rows {
			doc, err := encoder.Encode(&insert.Rows[i], args, maxDocBytes)
			if err != nil {
				return driver.Result{}, nil, err
			}
			if constraints.HasDefaults() {
				doc, err = constraints.ApplyDefaultsWithIdentity(doc, maxDocBytes, insert.Overriding, s.executor.clusterIDGen())
				if err != nil {
					return driver.Result{}, nil, err
				}
			}
			doc, err = vibejson.AppendCanonicalize(nil, doc)
			if err != nil {
				return driver.Result{}, nil, err
			}
			if constraints.HasChecks() {
				if err := constraints.ValidateCheck(doc); err != nil {
					return driver.Result{}, nil, err
				}
			}
			docs = append(docs, doc)
		}
	} else {
		dml, err := query.PrepareParsedDML(text, parsed)
		if err != nil {
			return driver.Result{}, nil, err
		}
		defer dml.Release()
		for i := range insert.Rows {
			if len(insert.Rows[i].Values) != 1 {
				return driver.Result{}, nil, ErrPlanParameters
			}
			doc, err := dml.Document(insert.Rows[i].Values[0], args)
			if err != nil {
				return driver.Result{}, nil, err
			}
			if constraints.HasDefaults() {
				doc, err = constraints.ApplyDefaultsWithIdentity(doc, maxDocBytes, insert.Overriding, s.executor.clusterIDGen())
				if err != nil {
					return driver.Result{}, nil, err
				}
			}
			doc, err = vibejson.AppendCanonicalize(nil, doc)
			if err != nil {
				return driver.Result{}, nil, err
			}
			if constraints.HasChecks() {
				if err := constraints.ValidateCheck(doc); err != nil {
					return driver.Result{}, nil, err
				}
			}
			docs = append(docs, doc)
		}
	}
	if len(constraints.ForeignKeys()) != 0 {
		if err := s.validateClusterForeignKeysInteractive(ctx, snap, table, docs); err != nil {
			return driver.Result{}, nil, err
		}
	}

	type preparedInsertRow struct {
		groupID uint64
		key     []byte
		doc     []byte
	}
	preparedRows := make([]preparedInsertRow, 0, len(docs))
	for _, doc := range docs {
		scalar, pkStr, err := extractDistributedPrimaryKey(doc, pkPointer)
		if err != nil {
			return driver.Result{}, nil, err
		}
		groupID, _, err := s.routeTableScalar(snap, table, scalar)
		if err != nil {
			return driver.Result{}, nil, err
		}
		preparedRows = append(preparedRows, preparedInsertRow{
			groupID: groupID,
			key:     EncodeDistributedKey(table, pkStr),
			doc:     doc,
		})
	}
	// Pre-check existing keys in batched per-group RPCs when inserting multiple
	// rows instead of issuing N sequential ReadPoint RPCs.
	existsBefore := make([]bool, len(preparedRows))
	if len(preparedRows) == 1 {
		_, found, err := s.txn.Read(ctx, preparedRows[0].groupID, preparedRows[0].key)
		if err != nil {
			return driver.Result{}, nil, wrapDistributedTxError(err)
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
			_, founds, err := s.txn.ReadBatch(ctx, gid, keys)
			if err != nil {
				return driver.Result{}, nil, wrapDistributedTxError(err)
			}
			for j, rowIdx := range idxs {
				existsBefore[rowIdx] = founds[j]
			}
		}
	}

	var (
		affected      int64
		returningDocs [][]byte
	)
	wantReturning := parsed.ReturnsRows()
	insertedKeys := make(map[string]struct{}, len(preparedRows))
	for i, r := range preparedRows {
		kstr := string(r.key)
		_, dupInBatch := insertedKeys[kstr]
		if existsBefore[i] || dupInBatch {
			if insert.OnConflictDoNothing {
				continue
			}
			return driver.Result{}, nil, driver.ErrDuplicatePrimaryKey
		}
		if err := s.txn.Put(ctx, r.groupID, r.key, r.doc); err != nil {
			return driver.Result{}, nil, wrapDistributedTxError(err)
		}
		insertedKeys[kstr] = struct{}{}
		if wantReturning {
			returningDocs = append(returningDocs, r.doc)
		}
		affected++
	}
	return driver.Result{RowsAffected: affected}, returningDocs, nil
}

func (s *DistributedTxSession) execUpdate(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	text string,
	args []any,
) (driver.Result, [][]byte, error) {
	update := parsed.Update
	if update == nil {
		return driver.Result{}, nil, ErrPlanParameters
	}
	table := parsed.Table()
	pkPointer, pkCol, maxDocBytes := s.tableMeta(snap, table)

	candidates, err := s.selectDMLCandidates(ctx, snap, table, pkPointer, pkCol, update.Filter, args)
	if err != nil {
		return driver.Result{}, nil, err
	}
	if len(candidates) == 0 {
		return driver.Result{}, nil, nil
	}

	dml, err := query.PrepareParsedDML(text, parsed)
	if err != nil {
		return driver.Result{}, nil, err
	}
	defer dml.Release()

	matched, err := filterDistributedCandidates(dml, candidates, args)
	if err != nil {
		return driver.Result{}, nil, err
	}
	if len(matched) == 0 {
		return driver.Result{}, nil, nil
	}

	var exprExec *query.Exec
	if dml.HasUpdateExpressions() {
		exprExec = &query.Exec{}
		defer exprExec.Release()
	}

	var (
		affected      int64
		returningDocs [][]byte
		updatedDocs   [][]byte
		parentUpdates []parentUpdateDocs
	)
	constraints := snap.declaredTableConstraints(table)
	hasOutgoingFKs := len(constraints.ForeignKeys()) != 0
	hasReferencingFKs := len(snap.referencingForeignKeys(table)) != 0
	wantReturning := parsed.ReturnsRows()
	for _, row := range matched {
		if err := constraints.ValidateUpdateAssignments(update.Assignments); err != nil {
			return driver.Result{}, nil, err
		}
		var newDoc []byte
		if len(update.Assignments) == 0 {
			doc, err := dml.Document(update.Doc, args)
			if err != nil {
				return driver.Result{}, nil, err
			}
			if constraints.HasGenerated() {
				doc, err = constraints.ApplyGenerated(doc, maxDocBytes)
				if err != nil {
					return driver.Result{}, nil, err
				}
			}
			newDoc, err = vibejson.AppendCanonicalize(nil, doc)
			if err != nil {
				return driver.Result{}, nil, err
			}
		} else if exprExec != nil {
			doc, err := driver.MaterializePreparedUpdateAssignmentsWithDefaults(dml, exprExec, row.doc, args, maxDocBytes, constraints, s.executor.clusterIDGen())
			if err != nil {
				return driver.Result{}, nil, err
			}
			if constraints.HasGenerated() {
				doc, err = constraints.ApplyGenerated(doc, maxDocBytes)
				if err != nil {
					return driver.Result{}, nil, err
				}
			}
			newDoc, err = vibejson.AppendCanonicalize(nil, doc)
			if err != nil {
				return driver.Result{}, nil, err
			}
		} else {
			doc, err := driver.ApplyColumnAssignmentsWithDefaults(row.doc, update.Assignments, args, maxDocBytes, constraints, s.executor.clusterIDGen())
			if err != nil {
				return driver.Result{}, nil, err
			}
			if constraints.HasGenerated() {
				doc, err = constraints.ApplyGenerated(doc, maxDocBytes)
				if err != nil {
					return driver.Result{}, nil, err
				}
			}
			newDoc, err = vibejson.AppendCanonicalize(nil, doc)
			if err != nil {
				return driver.Result{}, nil, err
			}
		}
		_, newPK, err := extractDistributedPrimaryKey(newDoc, pkPointer)
		if err != nil {
			return driver.Result{}, nil, err
		}
		if newPK != row.pk {
			return driver.Result{}, nil, driver.ErrUpdatePrimaryKey
		}
		if constraints.HasChecks() {
			if err := constraints.ValidateCheck(newDoc); err != nil {
				return driver.Result{}, nil, err
			}
		}
		if err := s.txn.Put(ctx, row.groupID, row.key, newDoc); err != nil {
			return driver.Result{}, nil, wrapDistributedTxError(err)
		}
		if hasOutgoingFKs {
			updatedDocs = append(updatedDocs, newDoc)
		}
		if hasReferencingFKs {
			parentUpdates = append(parentUpdates, parentUpdateDocs{oldDoc: row.doc, newDoc: newDoc})
		}
		if wantReturning {
			returningDocs = append(returningDocs, newDoc)
		}
		affected++
	}
	if len(updatedDocs) > 0 {
		if err := s.validateClusterForeignKeysInteractive(ctx, snap, table, updatedDocs); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if len(parentUpdates) > 0 {
		if err := s.enforceClusterForeignKeysOnUpdateInteractive(ctx, snap, table, parentUpdates, 0); err != nil {
			return driver.Result{}, nil, err
		}
	}
	return driver.Result{RowsAffected: affected}, returningDocs, nil
}

func (s *DistributedTxSession) execDelete(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	text string,
	args []any,
) (driver.Result, [][]byte, error) {
	del := parsed.Delete
	if del == nil {
		return driver.Result{}, nil, ErrPlanParameters
	}
	table := parsed.Table()
	pkPointer, pkCol, _ := s.tableMeta(snap, table)

	candidates, err := s.selectDMLCandidates(ctx, snap, table, pkPointer, pkCol, del.Filter, args)
	if err != nil {
		return driver.Result{}, nil, err
	}
	if len(candidates) == 0 {
		return driver.Result{}, nil, nil
	}

	dml, err := query.PrepareParsedDML(text, parsed)
	if err != nil {
		return driver.Result{}, nil, err
	}
	defer dml.Release()

	matched, err := filterDistributedCandidates(dml, candidates, args)
	if err != nil {
		return driver.Result{}, nil, err
	}
	var (
		affected      int64
		returningDocs [][]byte
	)
	wantReturning := parsed.ReturnsRows()
	deletedDocs := make([][]byte, 0, len(matched))
	for _, row := range matched {
		if err := s.txn.Delete(ctx, row.groupID, row.key); err != nil {
			return driver.Result{}, nil, wrapDistributedTxError(err)
		}
		deletedDocs = append(deletedDocs, row.doc)
		if wantReturning {
			returningDocs = append(returningDocs, row.doc)
		}
		affected++
	}
	if len(deletedDocs) > 0 {
		if err := s.enforceClusterForeignKeysOnDeleteInteractive(ctx, snap, table, deletedDocs, 0); err != nil {
			return driver.Result{}, nil, err
		}
	}
	return driver.Result{RowsAffected: affected}, returningDocs, nil
}

func (s *DistributedTxSession) tableShardedByPrimaryKey(snap *Snapshot, table, pkPointer string) bool {
	placement, spec, manifest, ok := snap.plannerTableFor(table)
	if !ok || manifest == nil || spec.Arity != 1 || len(placement.Columns) != 1 {
		return false
	}
	return placement.Columns[0] == pkPointer
}

func (s *DistributedTxSession) selectDMLCandidates(
	ctx context.Context,
	snap *Snapshot,
	table string,
	pkPointer string,
	pkCol string,
	filter *sqlast.SelectStmt,
	args []any,
) ([]distributedCandidateRow, error) {
	if filter != nil && !exprHasSubquery(filter.Where) && s.tableShardedByPrimaryKey(snap, table, pkPointer) {
		if scalar, pkStr, ok := extractExactPKFromExpr(filter.Where, pkCol, args); ok {
			groupID, _, err := s.routeTableScalar(snap, table, scalar)
			if err != nil {
				return nil, err
			}
			key := EncodeDistributedKey(table, pkStr)
			doc, found, err := s.txn.Read(ctx, groupID, key)
			if err != nil {
				return nil, wrapDistributedTxError(err)
			}
			if !found {
				return nil, nil
			}
			return []distributedCandidateRow{{
				groupID: groupID,
				key:     key,
				pk:      pkStr,
				doc:     doc,
			}}, nil
		}
	}
	return s.scanTable(ctx, snap, table)
}

func filterDistributedCandidates(
	dml *query.DMLStatement,
	candidates []distributedCandidateRow,
	args []any,
) ([]distributedCandidateRow, error) {
	if !dml.ScansEveryDocument() {
		return candidates, nil
	}
	byPK := make(map[string]distributedCandidateRow, len(candidates))
	for _, c := range candidates {
		byPK[c.pk] = c
	}
	exec := &query.Exec{}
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

// QueryPrepared executes a prepared SELECT inside the active interactive
// distributed transaction at its HLC global MVCC ReadCut (with read-your-own-writes).
func (s *DistributedTxSession) QueryPrepared(
	ctx context.Context,
	compiled *query.Statement,
	tree *sqlast.SelectStmt,
	args []any,
	execOpts query.ExecOptions,
) (query.Cursor, func() error, error) {
	if s == nil || s.txn == nil {
		return query.Cursor{}, nil, driver.ErrNoTransaction
	}
	if err := ctx.Err(); err != nil {
		return query.Cursor{}, nil, err
	}
	snap := s.executor.catalog.Current()
	if snap == nil {
		return query.Cursor{}, nil, ErrNoCatalog
	}
	tables := collectSelectPhysicalTables(tree)
	var db store.Database
	primaryTable := ""
	for i, table := range tables {
		if i == 0 {
			primaryTable = table
		}
		col, err := db.CreateCollection(table, store.Options{})
		if err != nil {
			return query.Cursor{}, nil, err
		}
		pkPointer, pkCol, _ := s.tableMeta(snap, table)
		var rows []distributedCandidateRow
		if len(tables) == 1 && tree != nil && tree.With == nil && tree.Set == nil &&
			!exprHasSubquery(tree.Where) && s.tableShardedByPrimaryKey(snap, table, pkPointer) {
			if scalar, pkStr, ok := extractExactPKFromExpr(tree.Where, pkCol, args); ok {
				groupID, _, routeErr := s.routeTableScalar(snap, table, scalar)
				if routeErr != nil {
					return query.Cursor{}, nil, routeErr
				}
				key := EncodeDistributedKey(table, pkStr)
				doc, found, readErr := s.txn.Read(ctx, groupID, key)
				if readErr != nil {
					return query.Cursor{}, nil, wrapDistributedTxError(readErr)
				}
				if found {
					rows = append(rows, distributedCandidateRow{pk: pkStr, doc: doc})
				}
				for _, r := range rows {
					if _, putErr := col.Put(r.pk, r.doc); putErr != nil {
						return query.Cursor{}, nil, putErr
					}
				}
				continue
			}
		}
		rows, err = s.scanTable(ctx, snap, table)
		if err != nil {
			return query.Cursor{}, nil, err
		}
		for _, r := range rows {
			if _, putErr := col.Put(r.pk, r.doc); putErr != nil {
				return query.Cursor{}, nil, putErr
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
		return query.Cursor{}, nil, err
	}
	return cursor, func() error { exec.Release(); return nil }, nil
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
				walkSet(n.Left)
				walkSet(n.Right)
			}
			walkSet(s.Set.Root)
		}
		var walkExpr func(e *sqlast.Expr)
		walkExpr = func(e *sqlast.Expr) {
			if e == nil {
				return
			}
			if e.Subquery != nil {
				walk(e.Subquery, localCTEs)
			}
			for _, kid := range e.Kids {
				walkExpr(kid)
			}
		}
		for i := range s.From {
			rel := &s.From[i]
			switch rel.Kind {
			case sqlast.RelationCollection:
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
	}
	walk(tree, nil)
	return tables
}

// distributedTxDMLShape refuses, by name, every write the interactive
// transaction cannot stage exactly. It stages INSERT ... VALUES (optionally ON
// CONFLICT DO NOTHING) and UPDATE/DELETE whose condition reads only the target
// table's own row. A subquery, a second relation, or a bounded selection would
// be evaluated against nothing or ignored, so such a statement would silently
// write the wrong rows; it fails instead and leaves the block failed.
func distributedTxDMLShape(parsed *sqlast.Statement, text string) error {
	refuse := func(what string) error {
		return sqlast.NewFeatureNotSupportedError(text, 0,
			what+" is not supported inside a transaction block on the cluster endpoint; run it as a standalone statement")
	}
	var (
		filter  *sqlast.SelectStmt
		ordered bool
		limited bool
	)
	switch parsed.Kind {
	case sqlast.KindInsert:
		if parsed.Insert == nil {
			return ErrPlanParameters
		}
		if parsed.Insert.Source != nil {
			return refuse("INSERT ... SELECT")
		}
		if parsed.Insert.OnConflictUpdate != nil {
			return refuse("INSERT ... ON CONFLICT DO UPDATE")
		}
		return nil
	case sqlast.KindUpdate:
		if parsed.Update == nil {
			return ErrPlanParameters
		}
		filter = parsed.Update.Filter
		ordered, limited = len(parsed.Update.OrderBy) != 0, parsed.Update.Limit != nil
	case sqlast.KindDelete:
		if parsed.Delete == nil {
			return ErrPlanParameters
		}
		filter = parsed.Delete.Filter
		ordered, limited = len(parsed.Delete.OrderBy) != 0, parsed.Delete.Limit != nil
	default:
		return nil
	}
	if ordered || limited {
		return refuse("UPDATE or DELETE with ORDER BY or LIMIT")
	}
	if filter == nil {
		return nil
	}
	if len(filter.From) != 1 || filter.From[0].Kind != sqlast.RelationCollection || filter.With != nil {
		return refuse("UPDATE ... FROM or DELETE ... USING")
	}
	if dmlExprHasSubquery(filter.Where) {
		return refuse("a subquery in an UPDATE or DELETE condition")
	}
	return nil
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

func extractExactPKFromExpr(expr *sqlast.Expr, pkCol string, args []any) (distribution.Scalar, string, bool) {
	if expr == nil || pkCol == "" {
		return distribution.Scalar{}, "", false
	}
	if path, value, ok := sqlast.NullSafeEqualityPathOperand(expr); ok {
		if path == nil || (path.Spec() != pkCol && path.Spec() != "/"+pkCol) {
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
		if expr.Path.Spec() != pkCol && expr.Path.Spec() != "/"+pkCol {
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

func extractDistributedPrimaryKey(doc []byte, pkPointer string) (distribution.Scalar, string, error) {
	ptr, err := vibejson.CompilePointer(pkPointer)
	if err != nil {
		return distribution.Scalar{}, "", err
	}
	entries := make([]vibejson.IndexEntry, 64)
	idx, err := vibejson.BuildIndex(doc, entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(doc)
		if reqErr != nil {
			return distribution.Scalar{}, "", reqErr
		}
		entries = make([]vibejson.IndexEntry, needed)
		idx, err = vibejson.BuildIndex(doc, entries)
	}
	if err != nil {
		return distribution.Scalar{}, "", err
	}
	node, found, err := idx.Root().PointerCompiled(ptr)
	if err != nil || !found || node.Raw().IsNull() {
		return distribution.Scalar{}, "", fmt.Errorf("gateway: document missing primary key %s", pkPointer)
	}
	val := node.Raw()
	switch val.Kind() {
	case jsondoc.String:
		if text, ok := val.StringBytes(); ok {
			s := string(text)
			return distribution.NewString(s), s, nil
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			return distribution.Scalar{}, "", fmt.Errorf("gateway: invalid string primary key %s", pkPointer)
		}
		s := string(decoded)
		return distribution.NewString(s), s, nil
	case jsondoc.Number:
		raw, ok := val.NumberText()
		if !ok {
			return distribution.Scalar{}, "", fmt.Errorf("gateway: invalid numeric primary key %s", pkPointer)
		}
		scalar, numErr := distribution.NewNumber(raw)
		if numErr != nil {
			return distribution.Scalar{}, "", numErr
		}
		return scalar, raw, nil
	default:
		return distribution.Scalar{}, "", fmt.Errorf("gateway: unsupported primary key type %v", val.Kind())
	}
}
