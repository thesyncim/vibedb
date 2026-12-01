package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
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

// DistributedTxSession binds one active interactive SQL transaction to a
// gateway Executor's catalog and to the committer that commits it through the
// replicated request ledger.
type DistributedTxSession struct {
	executor       *Executor
	committer      *InteractiveCommitter
	txn            *distributedtxn.InteractiveTxn
	readOnly       bool
	isolation      distributedtxn.IsolationLevel
	savepointNames []string
	// limits tracks the size bounds of txn per changed key.
	limits interactiveLimitTracker
}

// IsClean reports whether the session's transaction is active and holds no
// write and no validated read.
func (s *DistributedTxSession) IsClean() bool {
	return s != nil && s.txn != nil && s.txn.IsClean()
}

// ErrRepeatableReadUnsupported refuses REPEATABLE READ on the cluster
// endpoint: a statement-spanning snapshot needs commit timestamps the shards
// do not carry.
var ErrRepeatableReadUnsupported = errors.Join(driver.ErrUnsupportedIsolation,
	errors.New("REPEATABLE READ is not supported on the cluster endpoint; use READ COMMITTED or SERIALIZABLE"))

// BeginDistributedTx starts an interactive transaction routed through e's
// catalog and committed by committer. READ COMMITTED (the default) guards the
// rows the transaction writes; SERIALIZABLE also validates every row it reads
// by primary key and refuses reads it cannot validate.
func (e *Executor) BeginDistributedTx(
	ctx context.Context,
	committer *InteractiveCommitter,
	opts driver.TxOptions,
) (*DistributedTxSession, error) {
	if e == nil || e.catalog == nil || e.catalog.Current() == nil {
		return nil, ErrNoCatalog
	}
	if committer == nil {
		return nil, distributedtxn.ErrInvalidConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var isolation distributedtxn.IsolationLevel
	switch opts.Isolation {
	case driver.IsolationDefault, driver.IsolationReadCommitted:
		isolation = distributedtxn.IsolationReadCommitted
	case driver.IsolationSerializable:
		isolation = distributedtxn.IsolationSerializable
	case driver.IsolationRepeatableRead:
		return nil, ErrRepeatableReadUnsupported
	default:
		return nil, fmt.Errorf("%w: unsupported isolation level %v", driver.ErrUnsupportedIsolation, opts.Isolation)
	}
	txn, err := distributedtxn.NewInteractiveTxn(distributedtxn.InteractiveConfig{
		Reader: committer.Reader(), Isolation: isolation,
	})
	if err != nil {
		return nil, err
	}
	return &DistributedTxSession{
		executor: e, committer: committer, txn: txn,
		readOnly: opts.ReadOnly, isolation: isolation,
	}, nil
}

// ReadOnly reports whether the transaction was opened READ ONLY.
func (s *DistributedTxSession) ReadOnly() bool {
	return s != nil && s.readOnly
}

// Savepoint creates a named savepoint over the write buffer and read tokens.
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

// RollbackTo restores the write buffer to the most recent savepoint with name,
// keeping that savepoint active and the read tokens taken since.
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

// Commit lowers the transaction at the COMMIT-time catalog and commits it as
// one durable request. A transaction with no write and no validated read
// commits without touching any shard. It returns nil only when the ledger
// terminal says committed.
func (s *DistributedTxSession) Commit(ctx context.Context) error {
	if s == nil || s.txn == nil {
		return driver.ErrNoTransaction
	}
	s.savepointNames = nil
	defer s.txn.Close()
	entries, err := s.txn.Entries()
	if err != nil {
		return wrapDistributedTxError(err)
	}
	if len(entries) == 0 {
		return nil
	}
	return wrapDistributedTxError(s.committer.Commit(ctx, entries))
}

// Rollback discards the transaction. Nothing was written to any shard.
func (s *DistributedTxSession) Rollback(context.Context) error {
	if s == nil || s.txn == nil {
		return nil
	}
	s.savepointNames = nil
	s.txn.Close()
	return nil
}

func wrapDistributedTxError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, distributedtxn.ErrWriteConflict) ||
		errors.Is(err, distributedtxn.ErrSerializationFailure) {
		if errors.Is(err, driver.ErrTransactionConflict) {
			return err
		}
		return errors.Join(driver.ErrTransactionConflict, err)
	}
	if errors.Is(err, distributedtxn.ErrSavepointNotFound) ||
		errors.Is(err, distributedtxn.ErrInvalidSavepoint) {
		return errors.Join(driver.ErrSavepointNotFound, err)
	}
	if errors.Is(err, distributedtxn.ErrTxnClosed) {
		return errors.Join(driver.ErrNoTransaction, err)
	}
	if errors.Is(err, distributedtxn.ErrTxnLimitExceeded) && !errors.Is(err, driver.ErrTransactionTooLarge) {
		return errors.Join(driver.ErrTransactionTooLarge, err)
	}
	return err
}

// refuseUnvalidatedRead refuses, inside a SERIALIZABLE transaction, a read
// that is not an exact primary-key point read: a scan or predicate read
// cannot be validated at commit, so it would leave phantoms undetected.
func (s *DistributedTxSession) refuseUnvalidatedRead(text string) error {
	if s.isolation != distributedtxn.IsolationSerializable {
		return nil
	}
	return sqlast.NewFeatureNotSupportedError(text, 0,
		"a SERIALIZABLE transaction on the cluster endpoint reads only by exact primary key; a scan or predicate read cannot be validated at commit")
}

// checkLimits reports whether the transaction still fits one durable request.
func (s *DistributedTxSession) checkLimits() error {
	if err := s.committer.checkInteractiveLimits(&s.limits, s.txn); err != nil {
		return wrapDistributedTxError(err)
	}
	return nil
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

// execParsedWithReturning runs one statement under a statement savepoint. A
// failed statement, including one that would push the transaction past the
// size of one durable request, leaves the transaction exactly as before it.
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
	if execErr == nil {
		execErr = s.checkLimits()
	}
	if execErr != nil {
		_ = s.txn.RollbackFailedStatement(distributedStmtSavepointName)
		_ = s.txn.ReleaseSavepoint(distributedStmtSavepointName)
		return driver.Result{}, nil, wrapDistributedTxError(execErr)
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

type distributedCandidateRow struct {
	key []byte
	pk  string
	doc []byte
}

// candidateRowKey is the in-memory row name of an interactive key: its
// ordered primary key, which sorts like the stored rows.
func candidateRowKey(key []byte) string {
	_, ordered, _ := decodeInteractiveKey(key)
	return string(ordered)
}

// scanTable returns every row of table visible to the transaction: the
// latest committed rows merged with its own buffered writes.
func (s *DistributedTxSession) scanTable(ctx context.Context, table string) ([]distributedCandidateRow, error) {
	keys, err := s.committer.reader.ScanTableKeys(ctx, table)
	if err != nil {
		return nil, wrapDistributedTxError(err)
	}
	entries, err := s.txn.Entries()
	if err != nil {
		return nil, wrapDistributedTxError(err)
	}
	prefix := interactiveKey(table, nil)
	for _, entry := range entries {
		if entry.Op == distributedtxn.WriteOpPut && bytes.HasPrefix(entry.Key, prefix) {
			keys = append(keys, bytes.Clone(entry.Key))
		}
	}
	slices.SortFunc(keys, bytes.Compare)
	keys = slices.CompactFunc(keys, bytes.Equal)
	rows := make([]distributedCandidateRow, 0, len(keys))
	for _, key := range keys {
		doc, found, err := s.txn.Read(ctx, key)
		if err != nil {
			return nil, wrapDistributedTxError(err)
		}
		if found {
			rows = append(rows, distributedCandidateRow{key: key, pk: candidateRowKey(key), doc: doc})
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
			doc, err = vibejson.AppendCanonicalize(nil, doc)
			if err != nil {
				return driver.Result{}, nil, err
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
			doc, err = vibejson.AppendCanonicalize(nil, doc)
			if err != nil {
				return driver.Result{}, nil, err
			}
			docs = append(docs, doc)
		}
	}

	var (
		affected      int64
		returningDocs [][]byte
	)
	wantReturning := parsed.ReturnsRows()
	for _, doc := range docs {
		scalar, err := extractDistributedPrimaryKey(doc, pkPointer)
		if err != nil {
			return driver.Result{}, nil, err
		}
		key, err := interactiveScalarKey(table, scalar)
		if err != nil {
			return driver.Result{}, nil, err
		}
		_, found, err := s.txn.Read(ctx, key)
		if err != nil {
			return driver.Result{}, nil, wrapDistributedTxError(err)
		}
		if found {
			if insert.OnConflictDoNothing {
				continue
			}
			return driver.Result{}, nil, driver.ErrDuplicatePrimaryKey
		}
		if err := s.txn.Put(ctx, key, doc, distributedtxn.Preimage{}); err != nil {
			return driver.Result{}, nil, wrapDistributedTxError(err)
		}
		if wantReturning {
			returningDocs = append(returningDocs, doc)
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

	candidates, err := s.selectDMLCandidates(ctx, snap, table, pkPointer, pkCol, update.Filter, text, args)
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
	)
	wantReturning := parsed.ReturnsRows()
	for _, row := range matched {
		var newDoc []byte
		if len(update.Assignments) == 0 {
			doc, err := dml.Document(update.Doc, args)
			if err != nil {
				return driver.Result{}, nil, err
			}
			newDoc, err = vibejson.AppendCanonicalize(nil, doc)
			if err != nil {
				return driver.Result{}, nil, err
			}
		} else if exprExec != nil {
			doc, err := driver.MaterializePreparedUpdateAssignments(dml, exprExec, row.doc, args, maxDocBytes)
			if err != nil {
				return driver.Result{}, nil, err
			}
			newDoc, err = vibejson.AppendCanonicalize(nil, doc)
			if err != nil {
				return driver.Result{}, nil, err
			}
		} else {
			doc, err := driver.ApplyColumnAssignments(row.doc, update.Assignments, args, maxDocBytes)
			if err != nil {
				return driver.Result{}, nil, err
			}
			newDoc, err = vibejson.AppendCanonicalize(nil, doc)
			if err != nil {
				return driver.Result{}, nil, err
			}
		}
		newScalar, err := extractDistributedPrimaryKey(newDoc, pkPointer)
		if err != nil {
			return driver.Result{}, nil, err
		}
		newKey, err := interactiveScalarKey(table, newScalar)
		if err != nil {
			return driver.Result{}, nil, err
		}
		if !bytes.Equal(newKey, row.key) {
			return driver.Result{}, nil, driver.ErrUpdatePrimaryKey
		}
		pre := distributedtxn.Preimage{Found: true, Value: row.doc}
		if err := s.txn.Put(ctx, row.key, newDoc, pre); err != nil {
			return driver.Result{}, nil, wrapDistributedTxError(err)
		}
		if wantReturning {
			returningDocs = append(returningDocs, newDoc)
		}
		affected++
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

	candidates, err := s.selectDMLCandidates(ctx, snap, table, pkPointer, pkCol, del.Filter, text, args)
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
	for _, row := range matched {
		pre := distributedtxn.Preimage{Found: true, Value: row.doc}
		if err := s.txn.Delete(ctx, row.key, pre); err != nil {
			return driver.Result{}, nil, wrapDistributedTxError(err)
		}
		if wantReturning {
			returningDocs = append(returningDocs, row.doc)
		}
		affected++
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

// pointRead reads the row named by an exact primary-key literal. A literal
// whose text is also a valid literal of the other key kind (the string "7"
// against a numeric key, or the reverse) reads that spelling too, so a
// comparison matches the stored row whichever kind the column holds.
func (s *DistributedTxSession) pointRead(
	ctx context.Context, table string, scalar distribution.Scalar,
) (distributedCandidateRow, bool, error) {
	candidates := []distribution.Scalar{scalar}
	if text, ok := scalar.StringValue(); ok {
		if number, err := distribution.NewNumber(text); err == nil {
			candidates = append(candidates, number)
		}
	} else if text, ok := scalar.NumberSpelling(); ok {
		candidates = append(candidates, distribution.NewString(text))
	}
	for _, candidate := range candidates {
		key, err := interactiveScalarKey(table, candidate)
		if err != nil {
			return distributedCandidateRow{}, false, err
		}
		doc, found, err := s.txn.Read(ctx, key)
		if err != nil {
			return distributedCandidateRow{}, false, wrapDistributedTxError(err)
		}
		if found {
			return distributedCandidateRow{key: key, pk: candidateRowKey(key), doc: doc}, true, nil
		}
	}
	return distributedCandidateRow{}, false, nil
}

func (s *DistributedTxSession) selectDMLCandidates(
	ctx context.Context,
	snap *Snapshot,
	table string,
	pkPointer string,
	pkCol string,
	filter *sqlast.SelectStmt,
	text string,
	args []any,
) ([]distributedCandidateRow, error) {
	if filter != nil && !exprHasSubquery(filter.Where) && s.tableShardedByPrimaryKey(snap, table, pkPointer) {
		if scalar, _, ok := extractExactPKFromExpr(filter.Where, pkCol, args); ok {
			row, found, err := s.pointRead(ctx, table, scalar)
			if err != nil || !found {
				return nil, err
			}
			return []distributedCandidateRow{row}, nil
		}
	}
	if err := s.refuseUnvalidatedRead(text); err != nil {
		return nil, err
	}
	return s.scanTable(ctx, table)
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
// transaction. Each statement reads the latest committed rows merged with the
// transaction's own buffered writes. Inside SERIALIZABLE only an exact
// primary-key point read of one table is accepted; it is validated at commit.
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
	if err := s.txn.Savepoint(distributedStmtSavepointName); err != nil {
		return query.Cursor{}, nil, wrapDistributedTxError(err)
	}
	cursor, release, err := s.queryPrepared(ctx, snap, compiled, tree, args, execOpts)
	if err != nil {
		_ = s.txn.RollbackFailedStatement(distributedStmtSavepointName)
	}
	_ = s.txn.ReleaseSavepoint(distributedStmtSavepointName)
	return cursor, release, err
}

func (s *DistributedTxSession) queryPrepared(
	ctx context.Context,
	snap *Snapshot,
	compiled *query.Statement,
	tree *sqlast.SelectStmt,
	args []any,
	execOpts query.ExecOptions,
) (query.Cursor, func() error, error) {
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
		if len(tables) == 1 && tree != nil && tree.With == nil && tree.Set == nil &&
			!exprHasSubquery(tree.Where) && s.tableShardedByPrimaryKey(snap, table, pkPointer) {
			if scalar, _, ok := extractExactPKFromExpr(tree.Where, pkCol, args); ok {
				row, found, readErr := s.pointRead(ctx, table, scalar)
				if readErr != nil {
					return query.Cursor{}, nil, readErr
				}
				if found {
					if _, putErr := col.Put(row.pk, row.doc); putErr != nil {
						return query.Cursor{}, nil, putErr
					}
				}
				continue
			}
		}
		if err := s.refuseUnvalidatedRead(compiled.SQL()); err != nil {
			return query.Cursor{}, nil, err
		}
		rows, err := s.scanTable(ctx, table)
		if err != nil {
			return query.Cursor{}, nil, err
		}
		for _, r := range rows {
			if _, putErr := col.Put(r.pk, r.doc); putErr != nil {
				return query.Cursor{}, nil, putErr
			}
		}
	}
	if err := s.checkLimits(); err != nil {
		return query.Cursor{}, nil, err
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

func extractDistributedPrimaryKey(doc []byte, pkPointer string) (distribution.Scalar, error) {
	ptr, err := vibejson.CompilePointer(pkPointer)
	if err != nil {
		return distribution.Scalar{}, err
	}
	entries := make([]vibejson.IndexEntry, 64)
	idx, err := vibejson.BuildIndex(doc, entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(doc)
		if reqErr != nil {
			return distribution.Scalar{}, reqErr
		}
		entries = make([]vibejson.IndexEntry, needed)
		idx, err = vibejson.BuildIndex(doc, entries)
	}
	if err != nil {
		return distribution.Scalar{}, err
	}
	node, found, err := idx.Root().PointerCompiled(ptr)
	if err != nil || !found || node.Raw().IsNull() {
		return distribution.Scalar{}, fmt.Errorf("gateway: document missing primary key %s", pkPointer)
	}
	val := node.Raw()
	switch val.Kind() {
	case jsondoc.String:
		if text, ok := val.StringBytes(); ok {
			return distribution.NewString(string(text)), nil
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			return distribution.Scalar{}, fmt.Errorf("gateway: invalid string primary key %s", pkPointer)
		}
		return distribution.NewString(string(decoded)), nil
	case jsondoc.Number:
		raw, ok := val.NumberText()
		if !ok {
			return distribution.Scalar{}, fmt.Errorf("gateway: invalid numeric primary key %s", pkPointer)
		}
		return distribution.NewNumber(raw)
	default:
		return distribution.Scalar{}, fmt.Errorf("gateway: unsupported primary key type %v", val.Kind())
	}
}
