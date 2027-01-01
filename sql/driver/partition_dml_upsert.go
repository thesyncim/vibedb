package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/query"
)

type partitionConflictMove struct {
	srcName string
	oldKey  []byte
	oldDoc  []byte
	dstName string
	newDoc  []byte
}

type partitionConflictState struct {
	parentName string
	pm         *tablePartitionMeta
	srcName    string
	moves      []partitionConflictMove
}

func conflictAssignsPartitionKey(action *sqlast.InsertConflictUpdate, meta *tableMeta) bool {
	if action == nil || meta == nil || meta.Partitioning == nil {
		return false
	}
	if action.WholeDocument() {
		return true
	}
	keyCol := strings.TrimPrefix(meta.Partitioning.KeyColumn, "/")
	for i := range action.Assignments {
		if action.Assignments[i].Column == keyCol {
			return true
		}
	}
	return false
}

func (c *conn) execPartitionedUpsertWithMovement(
	ctx context.Context,
	t *tx,
	statement *query.DMLStatement,
	cols []*sqlast.PathExpr,
	groups []insertPartitionGroup,
	parentMeta *tableMeta,
	parentName string,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (bool, sqldriver.Result, error) {
	spName, rollback, err := c.beginPartitionSavepoint(t)
	if err != nil {
		return true, nil, err
	}
	pm := parentMeta.Partitioning
	var (
		totalAffected int64
		merged        query.Result
		cellScratch   []byte
	)
	if returning != nil {
		merged = initMergedReturningResult(returning)
	}
	var singleRow [1]sqlast.InsertRow
	for _, g := range groups {
		for _, row := range g.rows {
			singleRow[0] = row
			childDML, perr := prepareChildInsertDML(statement, g.name, cols, singleRow[:])
			if perr != nil {
				return rollback(perr)
			}
			pc := partitionConflictState{parentName: parentName, pm: pm, srcName: g.name}
			prevPC := t.partConflict
			t.partConflict = &pc
			var childCur query.Cursor
			var childCurPtr *query.Cursor
			if returning != nil {
				childCurPtr = &childCur
			}
			res, execErr := t.execMutationCore(ctx, childDML, args, returning, childCurPtr, nil)
			t.partConflict = prevPC
			if execErr != nil {
				return rollback(execErr)
			}
			if len(pc.moves) == 0 {
				if returning != nil {
					if merr := appendMergedReturningResult(&merged, childCurPtr, &cellScratch); merr != nil {
						return rollback(merr)
					}
				}
				if res != nil {
					n, _ := res.RowsAffected()
					totalAffected += n
				}
				continue
			}
			for _, mv := range pc.moves {
				if err := c.applyPartitionConflictMove(ctx, t, mv, returning, args, &merged, &cellScratch); err != nil {
					return rollback(err)
				}
				totalAffected++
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

func (c *conn) applyPartitionConflictMove(
	ctx context.Context,
	t *tx,
	mv partitionConflictMove,
	returning *query.Statement,
	args []any,
	merged *query.Result,
	cellScratch *[]byte,
) error {
	srcState, ok := t.tables.find(mv.srcName)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, mv.srcName)
	}
	oldKey := mv.oldKey
	if len(oldKey) == 0 {
		if err := t.rangeVisible(ctx, srcState, func(k, doc []byte) error {
			if bytes.Equal(doc, mv.oldDoc) {
				oldKey = bytes.Clone(k)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	var delChanges tableaccess.Changes
	delChanges.Delete(oldKey, mv.oldDoc)
	if err := c.applyTxMergeChanges(ctx, t, srcState, mv.srcName, &delChanges); err != nil {
		return err
	}
	if t.tables.get(mv.dstName) == nil {
		if err := t.refreshStatementCutMode(ctx, mv.dstName, []physicalDependency{{name: mv.dstName}}, nil, false, false); err != nil {
			return err
		}
	}
	dstState, ok := t.tables.find(mv.dstName)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, mv.dstName)
	}
	dstMeta := dstState.incarnation.meta
	if err := validateDocument(dstState.schema, mv.newDoc, dstState.limits.MaxDocumentBytes, &dstState.validationTape); err != nil {
		return err
	}
	if err := dstMeta.validateRowChecks(mv.newDoc, true, c.exprEnv()); err != nil {
		return err
	}
	newKey, kerr := appendPrimaryKey(nil, mv.newDoc, dstMeta.PrimaryKey, dstState.primary, dstMeta.PrimaryKeys, dstState.incarnation.primaries, dstState.limits.MaxKeyBytes)
	if kerr != nil {
		return kerr
	}
	var insChanges tableaccess.Changes
	insChanges.Insert(newKey, mv.newDoc)
	if err := c.applyTxMergeChanges(ctx, t, dstState, mv.dstName, &insChanges); err != nil {
		return err
	}
	if returning != nil {
		c.pointDocs.Reset()
		if _, err := c.pointDocs.Append(mv.newDoc); err != nil {
			return err
		}
		var retArgs []any
		if n := returning.NumParams(); n > 0 && n <= len(args) {
			retArgs = args[:n]
		}
		cur, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), retArgs)
		if err != nil {
			return err
		}
		return appendMergedReturningResult(merged, &cur, cellScratch)
	}
	return nil
}
