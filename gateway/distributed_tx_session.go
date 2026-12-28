package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
)

const (
	defaultDistributedMaxDocBytes = 1 << 20
	distributedStmtSavepointName  = "\x00stmt"
)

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

func (snap *Snapshot) tableMeta(table string) (pkPointers []string, pkColumns []string, maxDocBytes int) {
	pkPointers, maxDocBytes = snap.distributedInsertMeta(table)
	return pkPointers, primaryKeyColumns(pkPointers), maxDocBytes
}

func primaryKeyColumns(pointers []string) []string {
	columns := make([]string, len(pointers))
	for i, ptr := range pointers {
		columns[i] = unescapePointerColumn(ptr)
	}
	return columns
}

func (snap *Snapshot) routeTableScalar(table string, scalar distribution.Scalar) (uint64, distribution.ShardID, error) {
	var buf [128]byte
	key, ok := appendReplicatedSQLTupleKey(buf[:0], []distribution.Scalar{scalar})
	if !ok {
		return 0, "", ErrReplicatedTransaction
	}
	return snap.routeTableKey(table, key)
}

// routeTableKey routes a row by its orderedkey tuple. The tuple is the
// placement mapper's canonical encoding, so this hashes the key in place.
func (snap *Snapshot) routeTableKey(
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

func (snap *Snapshot) tableShardsInto(table string, shards []distributedShardTarget) ([]distributedShardTarget, error) {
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

func (snap *Snapshot) tableShardedByPrimaryKey(table string, pkPointers []string) bool {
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
var pointReadExecs memlife.Pool[query.Exec]

func releaseDistributedRead(exec *query.Exec, point bool) {
	if point {
		exec.ResetReadForReuse(64 << 10)
		pointReadExecs.Put(exec)
	} else {
		exec.Release()
	}
}

func runPointRead(compiled *query.Statement, doc []byte, args []any, opts query.ExecOptions) (query.Cursor, *query.Exec, distributedTxQueryStats, error) {
	e := pointReadExecs.Get()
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

type uint64SmallSet struct {
	inline   [8]uint64
	n        int
	overflow []uint64
}

func (s *uint64SmallSet) add(v uint64) bool {
	if s.overflow != nil {
		for _, x := range s.overflow {
			if x == v {
				return false
			}
		}
		s.overflow = append(s.overflow, v)
		return true
	}
	for i := 0; i < s.n; i++ {
		if s.inline[i] == v {
			return false
		}
	}
	if s.n < len(s.inline) {
		s.inline[s.n] = v
		s.n++
		return true
	}
	s.overflow = make([]uint64, len(s.inline)+1, len(s.inline)*2)
	copy(s.overflow, s.inline[:])
	s.overflow[len(s.inline)] = v
	return true
}

func (s *uint64SmallSet) len() int {
	if s.overflow != nil {
		return len(s.overflow)
	}
	return s.n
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
	var touchedGroups uint64SmallSet
	// Ranking depends on the entire transaction-visible corpus, even
	// when a residual predicate selects a single primary key.
	fullText := tree != nil && selectUsesFullText(tree)
	if fullText && len(tables) == 1 && tree.With == nil && tree.Set == nil &&
		len(tree.From) == 1 && tree.From[0].Kind == sqlast.RelationTable {
		table := tables[0]
		shards, shardErr := snap.tableShardsInto(table, nil)
		if shardErr != nil {
			return query.Cursor{}, nil, distributedTxQueryStats{}, shardErr
		}
		for _, sh := range shards {
			touchedGroups.add(sh.groupID)
		}
		tbl, buildErr := s.loadSearchCorpusTable(ctx, table, shards, execOpts)
		if buildErr != nil {
			return query.Cursor{}, nil, distributedTxQueryStats{}, buildErr
		}
		indexes := snap.Indexes(table)
		for k := 0; k < indexes.Len(); k++ {
			idx, _ := indexes.At(k)
			if !idx.Ready() || idx.Flags&IndexTin == 0 {
				continue
			}
			if _, err := tbl.CreateIndex(store.IndexDefinition{Name: idx.Name, Paths: idx.Paths[:idx.PathCount], Kind: store.IndexTin}); err != nil {
				return query.Cursor{}, nil, distributedTxQueryStats{}, err
			}
		}
		tblSnap, snapErr := tbl.Snapshot()
		if snapErr != nil {
			return query.Cursor{}, nil, distributedTxQueryStats{}, snapErr
		}
		exec := &query.Exec{Options: execOpts}
		cursor, err := compiled.RunInto(exec, query.FromSnapshot(tblSnap), args)
		if err != nil {
			exec.Release()
			return query.Cursor{}, nil, distributedTxQueryStats{}, err
		}
		return cursor, exec, distributedTxQueryStats{shardsFanned: touchedGroups.len()}, nil
	}

	var db store.Database
	primaryTable := ""
	pointLookup := false
	for i, table := range tables {
		if i == 0 {
			primaryTable = table
		}
		pkPointers, pkCols, _ := snap.tableMeta(table)
		var rows []distributedCandidateRow
		if !fullText && len(tables) == 1 && tree != nil && tree.With == nil && tree.Set == nil &&
			len(tree.From) == 1 && tree.From[0].Kind == sqlast.RelationTable &&
			!dmlExprHasSubquery(tree.Where) && snap.tableShardedByPrimaryKey(table, pkPointers) {
			var ordBuf [replication.MaxMutationKeyBytes]byte
			if orderedKey, ok := appendExactPrimaryKeyFromExpr(ordBuf[:0], tree.Where, pkCols, args); ok {
				groupID, _, routeErr := snap.routeTableKey(table, orderedKey)
				if routeErr != nil {
					return query.Cursor{}, nil, distributedTxQueryStats{}, routeErr
				}
				touchedGroups.add(groupID)
				pointLookup = true
				var keyBuf [replication.MaxMutationKeyBytes + 128]byte
				key, _, keyErr := appendTableDistributedKey(keyBuf[:0], table, orderedKey)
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
					rows = append(rows, distributedCandidateRow{pk: bytes.Clone(key[len(table)+1:]), doc: doc})
				}
			}
		}
		col, err := db.CreateTable(table, store.Options{})
		if err != nil {
			return query.Cursor{}, nil, distributedTxQueryStats{}, err
		}
		if !pointLookup {
			shards, shardErr := snap.tableShardsInto(table, nil)
			if shardErr != nil {
				return query.Cursor{}, nil, distributedTxQueryStats{}, shardErr
			}
			for _, sh := range shards {
				touchedGroups.add(sh.groupID)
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
		shardsFanned: touchedGroups.len(),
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

type searchCorpusScanState struct {
	scratch   distributedtxn.ScanScratch
	cursor    distributedtxn.ScanCursor
	prefixBuf [128]byte
}

var searchCorpusScanPool = memlife.NewPool(nil, func(st *searchCorpusScanState) bool {
	st.scratch.Reset()
	st.cursor.Reset()
	return true
})

// loadSearchCorpusTable builds a query-local table directly through
// store.Builder so full-text queries skip per-row storekey tree mutations.
func (s *DistributedTxSession) loadSearchCorpusTable(ctx context.Context, table string, shards []distributedShardTarget, opts query.ExecOptions) (*store.Table, error) {
	scanState := searchCorpusScanPool.Get()
	defer searchCorpusScanPool.Put(scanState)
	prefix := AppendDistributedTablePrefix(scanState.prefixBuf[:0], table)
	scratch := &scanState.scratch
	cursor := &scanState.cursor
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		return nil, err
	}
	var charged, sourceBytes int64
	for _, sh := range shards {
		cursor.Reset()
		for {
			keys, done, err := s.txn.ScanPrefixPage(ctx, sh.groupID, prefix, cursor, store.MaxChunkDocuments, scratch)
			if err != nil {
				return nil, wrapDistributedTxError(err)
			}
			if len(keys) > 0 {
				values, found, err := s.txn.ReadBatchInto(ctx, sh.groupID, keys, scratch)
				if err != nil {
					return nil, wrapDistributedTxError(err)
				}
				for i, key := range keys {
					if found[i] {
						sourceBytes += int64(len(key) + len(values[i]))
					}
				}
				if err := opts.Memory.RaiseOwned(&charged, sourceBytes); err != nil {
					return nil, err
				}
				for i, key := range keys {
					if found[i] && len(key) > len(prefix) {
						if err := builder.Append(key[len(prefix):], values[i]); err != nil {
							return nil, err
						}
					}
				}
			}
			if done {
				break
			}
		}
	}
	if builder.Len() == 0 {
		return store.New(store.Options{})
	}
	return builder.Build()
}

// loadSearchCorpus copies one MVCC page directly into the query-local table.
// The scan buffers may be reused immediately after UpdateTables returns.
// Avoid rebuilding a persistent tree and a chunk for every visible document.
func (s *DistributedTxSession) loadSearchCorpus(ctx context.Context, table string, shards []distributedShardTarget, col *store.Table, opts query.ExecOptions) error {
	scanState := searchCorpusScanPool.Get()
	defer searchCorpusScanPool.Put(scanState)
	prefix := AppendDistributedTablePrefix(scanState.prefixBuf[:0], table)
	scratch := &scanState.scratch
	cursor := &scanState.cursor
	var charged, sourceBytes int64
	for _, sh := range shards {
		cursor.Reset()
		for {
			keys, done, err := s.txn.ScanPrefixPage(ctx, sh.groupID, prefix, cursor, store.MaxChunkDocuments, scratch)
			if err != nil {
				return wrapDistributedTxError(err)
			}
			if len(keys) > 0 {
				values, found, err := s.txn.ReadBatchInto(ctx, sh.groupID, keys, scratch)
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
							if err := w.Put(key[len(prefix):], values[i]); err != nil {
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
							if _, err := col.Put(key[len(prefix):], values[i]); err != nil {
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
