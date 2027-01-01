package driver

import (
	"bytes"
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibekit/bytemap"
)

func setEmptyReturning(returning *query.Statement, returned *query.Cursor) error {
	if returning == nil || returned == nil {
		return nil
	}
	res := initMergedReturningResult(returning)
	cur, err := query.NewResultCursor(&res)
	if err != nil {
		return err
	}
	*returned = cur
	return nil
}

func checkPartitionWriteAllowed(t *tx) error {
	if t.done {
		return errors.New("vibedb: transaction is finished")
	}
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return err
	}
	if t.refusesWrites() {
		return ErrReadOnlyTransaction
	}
	return nil
}

func appendMergedReturningResult(dst *query.Result, cur *query.Cursor, scratch *[]byte) error {
	if cur == nil {
		return nil
	}
	for cur.Next() {
		for i := range dst.Columns {
			raw := bytes.Clone(cur.Cell(i).JSON())
			cell, err := query.ParseJSONCellInto(raw, scratch)
			if err != nil {
				return err
			}
			dst.Columns[i].Cells = append(dst.Columns[i].Cells, cell)
		}
		dst.RowCount++
	}
	return nil
}

func initMergedReturningResult(returning *query.Statement) query.Result {
	var res query.Result
	if returning == nil {
		return res
	}
	headers := returning.Columns()
	res.Columns = make([]query.ResultColumn, len(headers))
	for i, h := range headers {
		res.Columns[i].Header = h
	}
	return res
}

func (c *conn) snapshotPartitionParentMeta(targetName string) *tableMeta {
	c.db.mu.RLock()
	defer c.db.mu.RUnlock()
	parent := c.db.tables.get(targetName)
	if parent == nil || parent.meta == nil || !parent.meta.Partitioning.isParent() {
		return nil
	}
	parentMeta := parent.meta.clone()
	parentMeta.Partitioning = parent.meta.Partitioning.clone()
	return parentMeta
}

func (c *conn) execPartitionedAutocommit(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	prepared *stmt,
	returning *query.Statement,
	returned *query.Cursor,
) (bool, sqldriver.Result, error) {
	if c.db == nil || statement == nil || !c.isPartitionedParent(statement.Table()) {
		return false, nil, nil
	}
	// Ensure any auto-created child partitions exist before opening the
	// implicit transaction so the transaction snapshot includes them.
	if err := c.ensureInsertAutoPartitions(ctx, statement, args, statement.Table()); err != nil {
		return true, nil, err
	}
	txOpts := sqldriver.TxOptions{}
	if prepared != nil && prepared.insertSource != nil {
		txOpts.Isolation = sqldriver.IsolationLevel(stdsql.LevelReadCommitted)
	}
	txn, err := c.BeginTx(ctx, txOpts)
	if err != nil {
		return true, nil, err
	}
	handled, res, err := c.tryExecPartitionedInTx(ctx, statement, args, prepared, returning, returned)
	if !handled {
		_ = txn.Rollback()
		return false, nil, nil
	}
	if err != nil {
		_ = txn.Rollback()
		return true, nil, err
	}
	// txn.Commit routes multi-table commits (including >1 columnar partition)
	// atomically through tx_commit.go's ApplyTableWrites protocol, which
	// preserves native VCLF leaves via buildColumnarPrimaryBatchLeaf.
	if err := txn.Commit(); err != nil {
		return true, nil, err
	}
	return true, res, nil
}

func (c *conn) lookupPartitionMetaForTx(tableName string) (*table, *tableMeta, bool) {
	if c.db == nil || tableName == "" {
		return nil, nil, false
	}
	if c.tx != nil {
		if st := c.tx.tables.get(tableName); st != nil && st.incarnation != nil && st.incarnation.meta != nil {
			if st.incarnation.meta.Partitioning == nil {
				return st.incarnation, st.incarnation.meta, false
			}
			return st.incarnation, st.incarnation.meta, true
		}
	}
	c.db.mu.RLock()
	t := c.db.tables.get(tableName)
	var meta *tableMeta
	hasPart := false
	if t != nil && t.meta != nil {
		meta = t.meta
		hasPart = meta.Partitioning != nil
	}
	c.db.mu.RUnlock()
	return t, meta, hasPart
}

func (c *conn) nextPartitionSavepointName(t *tx) string {
	for n := len(t.savepoints) + 1; ; n++ {
		name := "__vibedb_part_dml_" + strconv.Itoa(n)
		if _, exists := t.savepointIndex(name); !exists {
			return name
		}
	}
}

func emptyPartitionMutationResult(returning *query.Statement, returned *query.Cursor) (bool, sqldriver.Result, error) {
	if cerr := setEmptyReturning(returning, returned); cerr != nil {
		return true, nil, cerr
	}
	return true, result{affected: 0}, nil
}

func (c *conn) beginPartitionSavepoint(t *tx) (string, func(error) (bool, sqldriver.Result, error), error) {
	spName := c.nextPartitionSavepointName(t)
	if err := t.savepoint(spName); err != nil {
		return "", nil, err
	}
	rollback := func(err error) (bool, sqldriver.Result, error) {
		_ = t.rollbackToSavepoint(spName)
		_ = t.releaseSavepoint(spName)
		return true, nil, err
	}
	return spName, rollback, nil
}

func (c *conn) execPartitionedSavepointLoop(
	ctx context.Context,
	t *tx,
	count int,
	argsFor func(int) ([]any, error),
	prep func(int) (*query.DMLStatement, error),
	returning *query.Statement,
	returned *query.Cursor,
) (bool, sqldriver.Result, error) {
	return c.execPartitionedSavepointLoopLimited(ctx, t, count, false, 0, argsFor,
		func(i int, _ int64, _ bool) (*query.DMLStatement, error) {
			return prep(i)
		},
		returning, returned,
	)
}

func (c *conn) execPartitionedSavepointLoopLimited(
	ctx context.Context,
	t *tx,
	count int,
	hasLimit bool,
	remaining int64,
	argsFor func(int) ([]any, error),
	prep func(int, int64, bool) (*query.DMLStatement, error),
	returning *query.Statement,
	returned *query.Cursor,
) (bool, sqldriver.Result, error) {
	if count == 0 || (hasLimit && remaining <= 0) {
		return emptyPartitionMutationResult(returning, returned)
	}
	spName, rollback, err := c.beginPartitionSavepoint(t)
	if err != nil {
		return true, nil, err
	}
	var (
		totalAffected int64
		merged        query.Result
		cellScratch   []byte
	)
	if returning != nil {
		merged = initMergedReturningResult(returning)
	}
	for i := range count {
		if hasLimit && remaining <= 0 {
			break
		}
		childDML, perr := prep(i, remaining, hasLimit)
		if perr != nil {
			return rollback(perr)
		}
		childArgs, aerr := argsFor(i)
		if aerr != nil {
			return rollback(aerr)
		}
		var childCur query.Cursor
		var childCurPtr *query.Cursor
		if returning != nil {
			childCurPtr = &childCur
		}
		res, execErr := t.execMutationCore(ctx, childDML, childArgs, returning, childCurPtr, nil)
		if execErr != nil {
			return rollback(execErr)
		}
		if returning != nil {
			if merr := appendMergedReturningResult(&merged, childCurPtr, &cellScratch); merr != nil {
				return rollback(merr)
			}
		}
		if res != nil {
			n, _ := res.RowsAffected()
			totalAffected += n
			if hasLimit {
				remaining -= n
				if remaining < 0 {
					remaining = 0
				}
			}
		}
	}
	if err := t.releaseSavepoint(spName); err != nil {
		return true, nil, err
	}
	if returning != nil && returned != nil {
		cur, cerr := query.NewResultCursor(&merged)
		if cerr != nil {
			return true, nil, cerr
		}
		*returned = cur
	}
	return true, result{affected: totalAffected}, nil
}

// tryExecPartitionedInTx routes INSERT, UPDATE, and DELETE on partitioned
// parents (and validates INSERT bounds on partitioned children) inside the
// active transaction. Multi-partition writes run under a statement savepoint so
// any mid-statement failure rolls back every earlier partition touched by the
// statement.
func (c *conn) tryExecPartitionedInTx(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	prepared *stmt,
	returning *query.Statement,
	returned *query.Cursor,
) (bool, sqldriver.Result, error) {
	if c.tx == nil || c.db == nil || statement == nil {
		return false, nil, nil
	}
	switch statement.Kind() {
	case query.DMLInsert, query.DMLUpdate, query.DMLDelete:
	default:
		return false, nil, nil
	}
	targetName := statement.Table()
	target, targetMeta, hasPart := c.lookupPartitionMetaForTx(targetName)
	if !hasPart || targetMeta == nil || targetMeta.Partitioning == nil {
		return false, nil, nil
	}
	t := c.tx
	if targetMeta.Partitioning.isChild() {
		if statement.Kind() != query.DMLInsert {
			return false, nil, nil
		}
		if err := checkPartitionWriteAllowed(t); err != nil {
			return true, nil, err
		}
		if prepared != nil && prepared.insertSource != nil {
			return true, nil, errors.New("vibedb: INSERT ... SELECT directly into a child partition is not supported; insert into the partitioned parent table instead")
		}
		c.db.mu.RLock()
		err := c.validateChildPartitionInsertLocked(statement.Tree().Insert, args, target)
		c.db.mu.RUnlock()
		if err != nil {
			return true, nil, err
		}
		return false, nil, nil
	}
	if !targetMeta.Partitioning.isParent() {
		return false, nil, nil
	}

	if err := contextCheckpoint(ctx); err != nil {
		return true, nil, err
	}
	if err := checkPartitionWriteAllowed(t); err != nil {
		return true, nil, err
	}
	if prepared != nil {
		if err := prepared.validateTransactionViewDependencies(); err != nil {
			return true, nil, err
		}
	}

	// Read a fresh snapshot of the parent's partitioning metadata under RLock
	// (children list may have grown from concurrent auto-partition creation).
	parentMeta := c.snapshotPartitionParentMeta(targetName)
	if parentMeta == nil {
		return true, nil, fmt.Errorf("%w: %q", ErrTableNotFound, targetName)
	}
	pm := parentMeta.Partitioning

	if statement.Kind() == query.DMLInsert {
		var source *insertSelectPlan
		if prepared != nil {
			source = prepared.insertSource
		}
		var (
			cols           []*sqlast.PathExpr
			groups         []insertPartitionGroup
			missingBuckets []int64
			extraArgs      []any
			err            error
		)
		if source != nil {
			cols, groups, missingBuckets, err = c.collectPartitionInsertSelectGroups(
				ctx, statement, args, targetName, parentMeta, source, &extraArgs,
			)
			if err != nil {
				return true, nil, err
			}
		} else {
			tree := statement.Tree().Insert
			cols = tree.Columns
			if len(tree.Rows) == 0 {
				return emptyPartitionMutationResult(returning, returned)
			}
			var groupIdx bytemap.Table[uint32]
			var missingSeen bytemap.Set
			groups, missingBuckets, err = groupInsertRowsByPartition(tree, parentMeta, targetName, args, &groupIdx, &missingSeen)
			if err != nil {
				return true, nil, err
			}
		}
		if len(groups) == 0 {
			return emptyPartitionMutationResult(returning, returned)
		}
		if len(missingBuckets) > 0 {
			if t.isolation != IsolationReadCommitted {
				return true, nil, errors.New("vibedb: auto-creating partitions inside a non-READ COMMITTED transaction is not supported; create partitions first or run outside BEGIN")
			}
			c.db.mu.Lock()
			if liveParent := c.db.tables.get(targetName); liveParent != nil {
				err = c.db.ensureAutoPartitionChildrenLocked(ctx, targetName, liveParent, missingBuckets)
				if err == nil {
					t.layoutEpoch = c.db.layoutEpoch.Load()
				}
			} else {
				err = fmt.Errorf("%w: %q", ErrTableNotFound, targetName)
			}
			c.db.mu.Unlock()
			if err != nil {
				return true, nil, err
			}
			var newDeps []physicalDependency
			for _, g := range groups {
				if t.tables.get(g.name) == nil {
					newDeps = append(newDeps, physicalDependency{name: g.name})
				}
			}
			if len(newDeps) > 0 {
				if err := t.refreshStatementCutMode(ctx, newDeps[0].name, newDeps, nil, false, false); err != nil {
					return true, nil, err
				}
			}
		}
		childArgs := args
		if len(extraArgs) > 0 {
			childArgs = make([]any, len(args)+len(extraArgs))
			copy(childArgs, args)
			copy(childArgs[len(args):], extraArgs)
		}

		if ins := statement.Tree().Insert; ins != nil && ins.OnConflictUpdate != nil && conflictAssignsPartitionKey(ins.OnConflictUpdate, parentMeta) {
			return c.execPartitionedUpsertWithMovement(ctx, t, statement, cols, groups, parentMeta, targetName, childArgs, returning, returned)
		}
		return c.execPartitionedSavepointLoop(ctx, t, len(groups),
			func(int) ([]any, error) { return childArgs, nil },
			func(i int) (*query.DMLStatement, error) {
				return prepareChildInsertDML(statement, groups[i].name, cols, groups[i].rows)
			},
			returning, returned,
		)
	}

	// UPDATE / DELETE routed across pruned child partitions atomically.
	origTree := statement.Tree()
	hasLimit, remaining, limErr := parsePartitionedDMLLimit(origTree, args)
	if limErr != nil {
		return true, nil, limErr
	}
	var where *sqlast.Expr
	if origTree.Kind == sqlast.KindUpdate && origTree.Update != nil && origTree.Update.Filter != nil {
		where = origTree.Update.Filter.Where
	} else if origTree.Kind == sqlast.KindDelete && origTree.Delete != nil && origTree.Delete.Filter != nil {
		where = origTree.Delete.Filter.Where
	}
	rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
	matched, _, _ := pm.prune(rng)
	if hasLimit && remaining == 0 {
		matched = nil
	}
	if origTree.Kind == sqlast.KindUpdate && updateAssignsPartitionKey(origTree.Update, pm.KeyColumn) {
		return c.execPartitionedUpdateWithMovement(
			ctx, t, origTree, targetName, pm, matched, args, hasLimit, remaining, returning, returned,
		)
	}
	return c.execPartitionedSavepointLoopLimited(ctx, t, len(matched), hasLimit, remaining,
		func(int) ([]any, error) { return args, nil },
		func(i int, rem int64, limited bool) (*query.DMLStatement, error) {
			return prepareChildChangeDML(origTree, matched[i], limited, rem)
		},
		returning, returned,
	)
}
