package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"slices"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// --- Partitioned UPDATE / DELETE & Row Movement -----------------------------

func parsePartitionedDMLLimit(tree *sqlast.Statement, args []any) (limited bool, limit int64, err error) {
	if tree == nil {
		return false, 0, nil
	}
	var op *sqlast.Operand
	switch tree.Kind {
	case sqlast.KindUpdate:
		if tree.Update != nil {
			op = tree.Update.Limit
		}
	case sqlast.KindDelete:
		if tree.Delete != nil {
			op = tree.Delete.Limit
		}
	}
	if op == nil {
		return false, 0, nil
	}
	n, merr := mutationRowCount(*op, args)
	if merr != nil {
		return false, 0, merr
	}
	return true, int64(n), nil
}

func updateAssignsPartitionKey(u *sqlast.UpdateStmt, keyCol string) bool {
	if u == nil {
		return false
	}
	if len(u.Assignments) == 0 {
		return true
	}
	var pointer []byte
	for _, a := range u.Assignments {
		pointer = appendUpdateColumnPointer(pointer[:0], a.Column)
		if pointerWithin(keyCol, pointer) {
			return true
		}
	}
	return false
}

func cloneChildFilterFrom(filter *sqlast.SelectStmt, childName string) *sqlast.SelectStmt {
	if filter == nil || len(filter.From) == 0 {
		return filter
	}
	f := *filter
	from := slices.Clone(f.From)
	from[0].Name = childName
	f.From = from
	return &f
}

func prepareChildChangeDML(origTree *sqlast.Statement, childName string, hasLimit bool, remaining int64) (*query.DMLStatement, error) {
	childTree := *origTree
	var limitOp *sqlast.Operand
	if hasLimit {
		op := sqlast.Operand{Kind: sqlast.OperandNumber, Text: strconv.FormatInt(remaining, 10)}
		limitOp = &op
	}
	if origTree.Kind == sqlast.KindUpdate {
		u := *origTree.Update
		u.Table = childName
		if hasLimit {
			u.Limit = limitOp
		}
		u.Filter = cloneChildFilterFrom(u.Filter, childName)
		childTree.Update = &u
	} else {
		del := *origTree.Delete
		del.Table = childName
		if hasLimit {
			del.Limit = limitOp
		}
		del.Filter = cloneChildFilterFrom(del.Filter, childName)
		childTree.Delete = &del
	}
	var scratch query.DMLScratch
	return scratch.Prepare("", &childTree, nil)
}

type plannedPartitionRow struct {
	oldKey []byte
	oldDoc []byte
	newKey []byte
	newDoc []byte
}

// execPartitionedUpdateWithMovement executes a key-modifying UPDATE across
// child partitions in two phases under an internal savepoint:
//  1. Read matching rows across pruned children (honoring global LIMIT),
//     compute updated rows, and validate target partition coverage (23514).
//  2. Delete moved-out rows and apply in-place updates on source children,
//     then insert moved-in rows into target children (enforcing target PK,
//     UNIQUE, CHECK, and EXCLUDE constraints).
func (c *conn) execPartitionedUpdateWithMovement(
	ctx context.Context,
	t *tx,
	origTree *sqlast.Statement,
	parentName string,
	pm *tablePartitionMeta,
	matched []string,
	args []any,
	hasLimit bool,
	remaining int64,
	returning *query.Statement,
	returned *query.Cursor,
) (bool, sqldriver.Result, error) {
	if len(matched) == 0 || (hasLimit && remaining <= 0) {
		return emptyPartitionMutationResult(returning, returned)
	}
	spName, rollback, err := c.beginPartitionSavepoint(t)
	if err != nil {
		return true, nil, err
	}

	matchedDeps := make([]physicalDependency, len(matched))
	for i, ch := range matched {
		matchedDeps[i] = physicalDependency{name: ch}
	}
	if err := t.refreshStatementCutMode(ctx, matched[0], matchedDeps, nil, false, false); err != nil {
		return rollback(err)
	}

	var (
		totalAffected int64
		keyScratch    []byte
		oldBuf        []byte
		inPlace       = make(map[string][]plannedPartitionRow)
		movedOut      = make(map[string][]plannedPartitionRow)
		movedIn       = make(map[string][]plannedPartitionRow)
		srcOrder      []string
		srcSeen       bytemap.Set
		dstOrder      []string
		dstSeen       bytemap.Set
		returningDocs [][]byte
	)
	recordSrc := func(name string) {
		if srcSeen.AddString(name) {
			srcOrder = append(srcOrder, name)
		}
	}
	recordDst := func(name string) {
		if dstSeen.AddString(name) {
			dstOrder = append(dstOrder, name)
		}
	}

	for _, srcName := range matched {
		if hasLimit && remaining <= 0 {
			break
		}
		childDML, perr := prepareChildChangeDML(origTree, srcName, hasLimit, remaining)
		if perr != nil {
			return rollback(perr)
		}
		srcState, ok := t.tables.find(srcName)
		if !ok {
			return rollback(fmt.Errorf("%w: %q", ErrTableNotFound, srcName))
		}
		var work txDMLWork
		uRows := &work.change.rows
		if err := c.beginUpdateRows(uRows, childDML, args, srcState.incarnation, srcState.schema, &srcState.validationTape, srcState.limits); err != nil {
			work.change.end()
			return rollback(err)
		}
		var keys []string
		var kerr error
		if join := childDML.JoinFilter(); join != nil {
			m := txStatement{
				statement: childDML,
				tableName: srcName,
				state:     srcState,
				limits:    srcState.limits,
				work:      &work,
			}
			if kerr = t.readJoinTargets(ctx, &m, join, args, nil); kerr == nil {
				keys = work.change.joined.keys
				if hasLimit && int64(len(keys)) > remaining {
					keys = keys[:remaining]
				}
			}
		} else {
			keys, kerr = c.matchingKeysTransaction(ctx, t, childDML, args, srcState, len(uRows.document))
		}
		if kerr != nil {
			work.change.end()
			return rollback(kerr)
		}
		if len(keys) == 0 {
			work.change.end()
			continue
		}
		// Copy keys before the next child overwrites c.matchKeys.
		ownedKeys := slices.Clone(keys)
		if hasLimit {
			remaining -= int64(len(ownedKeys))
			if remaining < 0 {
				remaining = 0
			}
		}
		for rowIdx, k := range ownedKeys {
			var found bool
			var gerr error
			oldBuf, found, gerr = srcState.appendRaw(oldBuf[:0], k)
			if gerr != nil {
				work.change.end()
				return rollback(gerr)
			}
			if !found {
				work.change.end()
				return rollback(ErrTransactionConflict)
			}
			newKey, newDoc, uerr := uRows.UpdateRow(ctx, rowIdx, byteview.Bytes(k), oldBuf)
			if uerr != nil {
				work.change.end()
				return rollback(uerr)
			}
			kNum, kStr, kIsNum, pkErr := extractDocPartitionKey(newDoc, pm, &keyScratch)
			if pkErr != nil {
				work.change.end()
				return rollback(pkErr)
			}
			dstName, _, covered := pm.findForKey(kNum, kStr, kIsNum)
			if !covered {
				work.change.end()
				return rollback(newPartitionError("23514", ErrCheckViolation,
					"vibedb: new row for relation %q violates partition constraint: no partition covers key %q",
					parentName, kStr))
			}
			rec := plannedPartitionRow{
				oldKey: []byte(k),
				oldDoc: bytes.Clone(oldBuf),
				newKey: bytes.Clone(newKey),
				newDoc: bytes.Clone(newDoc),
			}
			recordSrc(srcName)
			if dstName == srcName {
				inPlace[srcName] = append(inPlace[srcName], rec)
			} else {
				movedOut[srcName] = append(movedOut[srcName], rec)
				movedIn[dstName] = append(movedIn[dstName], rec)
				recordDst(dstName)
			}
			if returning != nil {
				returningDocs = append(returningDocs, rec.newDoc)
			}
			totalAffected++
		}
		work.change.end()
	}

	if totalAffected == 0 {
		if err := t.releaseSavepoint(spName); err != nil {
			return true, nil, err
		}
		return emptyPartitionMutationResult(returning, returned)
	}

	// Ensure any destination partitions not in matched are loaded in this tx
	// before any writes occur.
	var dstDeps []physicalDependency
	for _, dstName := range dstOrder {
		if t.tables.get(dstName) == nil {
			dstDeps = append(dstDeps, physicalDependency{name: dstName})
		}
	}
	if len(dstDeps) > 0 {
		if err := t.refreshStatementCutMode(ctx, dstDeps[0].name, dstDeps, nil, false, false); err != nil {
			return rollback(err)
		}
	}

	// Phase 2: apply deletes of moved-out rows and in-place updates on sources.
	var changes tableaccess.Changes
	for _, srcName := range srcOrder {
		srcState, ok := t.tables.find(srcName)
		if !ok {
			return rollback(fmt.Errorf("%w: %q", ErrTableNotFound, srcName))
		}
		changes.Reset()
		for _, rec := range movedOut[srcName] {
			changes.Delete(rec.oldKey, rec.oldDoc)
		}
		for _, rec := range inPlace[srcName] {
			changes.Update(rec.oldKey, rec.oldDoc, rec.newKey, rec.newDoc)
		}
		if changes.Len() == 0 {
			continue
		}
		srcAccess := srcState.accessFor(t)
		_, aerr := srcAccess.Apply(ctx, &changes)
		srcAccess.trim()
		if aerr != nil {
			return rollback(aerr)
		}
	}

	// Phase 3: validate and insert moved-in rows into target child partitions.
	var dstKeyBuf []byte
	env := c.exprEnv()
	for _, dstName := range dstOrder {
		dstState, ok := t.tables.find(dstName)
		if !ok {
			return rollback(fmt.Errorf("%w: %q", ErrTableNotFound, dstName))
		}
		changes.Reset()
		dstKeyBuf = dstKeyBuf[:0]
		dstMeta := dstState.incarnation.meta
		for _, rec := range movedIn[dstName] {
			if err := validateDocument(dstState.schema, rec.newDoc, dstState.limits.MaxDocumentBytes, &dstState.validationTape); err != nil {
				return rollback(err)
			}
			if err := dstMeta.validateRowChecks(rec.newDoc, true, env); err != nil {
				return rollback(err)
			}
			var kerr error
			start := len(dstKeyBuf)
			dstKeyBuf, kerr = appendPrimaryKey(
				dstKeyBuf, rec.newDoc,
				dstMeta.PrimaryKey, dstState.primary,
				dstMeta.PrimaryKeys, dstState.incarnation.primaries,
				dstState.limits.MaxKeyBytes,
			)
			if kerr != nil {
				return rollback(kerr)
			}
			changes.Insert(dstKeyBuf[start:len(dstKeyBuf):len(dstKeyBuf)], rec.newDoc)
		}
		dstAccess := dstState.accessFor(t)
		_, aerr := dstAccess.Apply(ctx, &changes)
		dstAccess.trim()
		if aerr != nil {
			return rollback(aerr)
		}
	}

	if err := t.releaseSavepoint(spName); err != nil {
		return true, nil, err
	}
	if returning != nil && returned != nil {
		c.pointDocs.Reset()
		for _, doc := range returningDocs {
			if _, err := c.pointDocs.Append(doc); err != nil {
				return true, nil, err
			}
		}
		cur, cerr := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if cerr != nil {
			return true, nil, cerr
		}
		*returned = cur
	}
	return true, result{affected: totalAffected}, nil
}
