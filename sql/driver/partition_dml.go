package driver

import (
	"bytes"
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

// --- Write Routing ----------------------------------------------------------

func (c *conn) partitionedParentTargetLocked(m *query.DMLStatement) bool {
	if m == nil || c.db == nil {
		return false
	}
	switch m.Kind() {
	case query.DMLInsert, query.DMLUpdate, query.DMLDelete:
	default:
		return false
	}
	t := c.db.tables.get(m.Table())
	return t != nil && t.meta != nil && t.meta.Partitioning.isParent()
}

func (c *conn) isPartitionedParent(tableName string) bool {
	if c.db == nil || tableName == "" {
		return false
	}
	c.db.mu.RLock()
	t := c.db.tables.get(tableName)
	ok := t != nil && t.meta != nil && t.meta.Partitioning.isParent()
	c.db.mu.RUnlock()
	return ok
}

func findInsertColumnIndex(cols []*sqlast.PathExpr, keyPtr string) int {
	for i, c := range cols {
		if pathMatchesPointer(c, keyPtr) {
			return i
		}
	}
	return -1
}

func resolveInsertRowPartitionKey(
	tree *sqlast.InsertStmt,
	row []sqlast.Operand,
	parentMeta *tableMeta,
	args []any,
) (keyNum int64, keyStr string, isNum bool, err error) {
	pm := parentMeta.Partitioning
	colIdx := -1
	if len(tree.Columns) > 0 {
		colIdx = findInsertColumnIndex(tree.Columns, pm.KeyColumn)
	} else if parentMeta.Schema != nil {
		for i := range parentMeta.Schema.Fields {
			if parentMeta.Schema.Fields[i].Path == pm.KeyColumn {
				colIdx = i
				break
			}
		}
	}
	if colIdx < 0 || colIdx >= len(row) {
		return 0, "", false, fmt.Errorf("vibedb: INSERT into partitioned table missing partition key column %q", strings.TrimPrefix(pm.KeyColumn, "/"))
	}
	op := row[colIdx]
	switch op.Kind {
	case sqlast.OperandNumber:
		keyNum, keyStr, isNum, err = parsePartitionBoundKey(pm.KeyType, op.Text, true)
		return keyNum, keyStr, isNum, err
	case sqlast.OperandString:
		keyNum, keyStr, isNum, err = parsePartitionBoundKey(pm.KeyType, op.Text, false)
		return keyNum, keyStr, isNum, err
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
			return 0, "", false, fmt.Errorf("vibedb: partition key column %q cannot be NULL", strings.TrimPrefix(pm.KeyColumn, "/"))
		}
		pt, ok := anyToPartitionPoint(args[op.Ordinal], pm.KeyType)
		if !ok {
			return 0, "", false, fmt.Errorf("vibedb: invalid partition key parameter value %T", args[op.Ordinal])
		}
		return pt.num, pt.str, pt.isNum, nil
	case sqlast.OperandNull:
		return 0, "", false, fmt.Errorf("vibedb: partition key column %q cannot be NULL", strings.TrimPrefix(pm.KeyColumn, "/"))
	default:
		return 0, "", false, fmt.Errorf("vibedb: unsupported partition key expression in INSERT")
	}
}

func resolveInsertCellPartitionKey(
	cell query.Cell,
	pm *tablePartitionMeta,
) (keyNum int64, keyStr string, isNum bool, err error) {
	if cell.IsNull() {
		return 0, "", false, fmt.Errorf("vibedb: partition key column %q cannot be NULL", strings.TrimPrefix(pm.KeyColumn, "/"))
	}
	switch cell.Kind() {
	case query.TypeNumber:
		if iv, ok := cell.Int64(); ok {
			return parsePartitionBoundKey(pm.KeyType, strconv.FormatInt(iv, 10), true)
		}
		return parsePartitionBoundKey(pm.KeyType, string(cell.Payload()), true)
	case query.TypeString:
		text, ok := cell.Text()
		if !ok {
			text = cell.String()
		}
		return parsePartitionBoundKey(pm.KeyType, text, false)
	default:
		return 0, "", false, fmt.Errorf("vibedb: unsupported partition key value type in INSERT ... SELECT")
	}
}

func (c *conn) validateChildPartitionInsertLocked(
	tree *sqlast.InsertStmt,
	args []any,
	child *table,
) error {
	pm := child.meta.Partitioning
	if pm == nil || !pm.isChild() {
		return nil
	}
	parent := c.db.tables.get(pm.Parent)
	isDefault := len(pm.Children) == 0
	for r := range tree.Rows {
		kNum, kStr, kIsNum, err := resolveInsertRowPartitionKey(tree, tree.Rows[r].Values, child.meta, args)
		if err != nil {
			return err
		}
		if err := checkChildPartitionBound(pm, parent, isDefault, kNum, kStr, kIsNum); err != nil {
			return err
		}
	}
	return nil
}

func checkChildPartitionBound(
	pm *tablePartitionMeta,
	parent *table,
	isDefault bool,
	kNum int64,
	kStr string,
	kIsNum bool,
) error {
	if isDefault {
		if parent != nil && parent.meta != nil && parent.meta.Partitioning != nil {
			if existing, ok := findRangePartitionForKey(parent.meta.Partitioning.Children, kNum, kStr, kIsNum); ok {
				return fmt.Errorf("vibedb: row for default partition violates bound of existing partition %q", existing)
			}
		}
		return nil
	}
	if !childContainsKey(pm.Children[0], kNum, kStr, kIsNum) {
		return fmt.Errorf("vibedb: new row violates partition constraint for partition %q", pm.Children[0].Name)
	}
	return nil
}

func prepareChildInsertDML(
	base *query.DMLStatement,
	childName string,
	cols []*sqlast.PathExpr,
	rows []sqlast.InsertRow,
) (*query.DMLStatement, error) {
	origTree := base.Tree()
	childInsert := *origTree.Insert
	childInsert.Table = childName
	childInsert.Source = nil
	if len(cols) > 0 {
		childInsert.Columns = cols
	}
	childInsert.Rows = rows
	childTree := *origTree
	childTree.Insert = &childInsert
	var scratch query.DMLScratch
	return scratch.Prepare("", &childTree, nil)
}

func buildSchemaColumns(meta *tableMeta) []*sqlast.PathExpr {
	if meta == nil || meta.Schema == nil || len(meta.Schema.Fields) == 0 {
		return nil
	}
	cols := make([]*sqlast.PathExpr, 0, len(meta.Schema.Fields))
	for i := range meta.Schema.Fields {
		name := strings.TrimPrefix(meta.Schema.Fields[i].Path, "/")
		cols = append(cols, &sqlast.PathExpr{
			Segments: []sqlast.Segment{{Key: name}},
		})
	}
	return cols
}

func cellToInsertOperand(cell query.Cell, extraArgs *[]any, baseArgLen int) (sqlast.Operand, error) {
	switch cell.Kind() {
	case query.TypeNull:
		return sqlast.Operand{Kind: sqlast.OperandNull}, nil
	case query.TypeBool:
		b, _ := cell.Bool()
		return sqlast.Operand{Kind: sqlast.OperandBool, Bool: b}, nil
	case query.TypeNumber:
		if iv, ok := cell.Int64(); ok {
			return sqlast.Operand{Kind: sqlast.OperandNumber, Text: strconv.FormatInt(iv, 10)}, nil
		}
		return sqlast.Operand{Kind: sqlast.OperandNumber, Text: string(bytes.Clone(cell.Payload()))}, nil
	case query.TypeString:
		text, ok := cell.Text()
		if !ok {
			text = cell.String()
		}
		return sqlast.Operand{Kind: sqlast.OperandString, Text: strings.Clone(text)}, nil
	case query.TypeJSON, query.TypeAny:
		raw := bytes.Clone(cell.JSON())
		ord := baseArgLen + len(*extraArgs)
		*extraArgs = append(*extraArgs, vibejson.RawValue{Src: raw})
		return sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: ord}, nil
	default:
		return sqlast.Operand{}, fmt.Errorf("vibedb: unsupported column value type %v in INSERT ... SELECT into partitioned table", cell.Kind())
	}
}

func (c *conn) collectPartitionInsertSelectGroups(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	parentName string,
	parentMeta *tableMeta,
	source *insertSelectPlan,
	extraArgs *[]any,
) (cols []*sqlast.PathExpr, groups []insertPartitionGroup, missingBuckets []int64, err error) {
	pm := parentMeta.Partitioning
	tree := statement.Tree().Insert
	cols = tree.Columns
	if len(cols) == 0 {
		cols = buildSchemaColumns(parentMeta)
	}
	colIdx := findInsertColumnIndex(cols, pm.KeyColumn)
	if colIdx < 0 {
		return nil, nil, nil, fmt.Errorf("vibedb: INSERT into partitioned table missing partition key column %q", strings.TrimPrefix(pm.KeyColumn, "/"))
	}

	var srcSource query.Source
	if source.snapshot != nil {
		srcSource = *source.snapshot
	} else if c.tx != nil {
		if source.catalogJoin {
			srcSource, err = c.materializeTransactionJoinSource(ctx, c.tx, source.statement.Table(), source.dependencies)
			if err != nil {
				return nil, nil, nil, err
			}
		} else {
			srcTable := source.statement.Table()
			var views []viewDependency
			if err := c.tx.refreshStatementCutMode(ctx, srcTable, source.dependencies, views, false, false); err != nil {
				return nil, nil, nil, err
			}
			var srcWhere *sqlast.Expr
			if source.tree != nil {
				srcWhere = source.tree.Where
			}
			if handled, pSrc, pErr := c.buildPartitionedTxSource(ctx, srcTable, srcWhere, args, views); handled {
				if pErr != nil {
					return nil, nil, nil, pErr
				}
				srcSource = pSrc
			} else if srcTable != "" {
				if c.tx.isolation == IsolationSerializable {
					c.tx.markSerializableRead(srcTable)
				}
				srcSource, err = c.tx.querySource(srcTable)
				if err != nil {
					return nil, nil, nil, err
				}
			}
		}
	} else {
		return nil, nil, nil, errors.New("vibedb: INSERT ... SELECT into partitioned table requires an active transaction")
	}

	cursor, err := source.statement.RunInto(&c.exec, srcSource, args)
	if err != nil {
		return nil, nil, nil, err
	}
	defer c.exec.Result.Release()

	numCols := len(cols)
	if colIdx >= len(source.statement.Columns()) {
		return nil, nil, nil, fmt.Errorf("vibedb: INSERT into partitioned table missing partition key column %q", strings.TrimPrefix(pm.KeyColumn, "/"))
	}
	if numCols > len(source.statement.Columns()) {
		return nil, nil, nil, fmt.Errorf("vibedb: INSERT has more target columns than expressions")
	}

	var groupIdx bytemap.Table[uint32]
	var missingSeen bytemap.Set
	var bucketKey [8]byte
	baseArgLen := len(args)
	cancellable := ctx.Done() != nil
	for {
		next, nextErr := cursor.NextWithCancel(c.exec.Options.Cancel)
		if nextErr != nil {
			return nil, nil, nil, nextErr
		}
		if !next {
			break
		}
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, nil, nil, err
			}
		}
		kNum, kStr, kIsNum, kErr := resolveInsertCellPartitionKey(cursor.Cell(colIdx), pm)
		if kErr != nil {
			return nil, nil, nil, kErr
		}
		childName, _, found := pm.findForKey(kNum, kStr, kIsNum)
		if !found {
			if pm.IntervalNS <= 0 || !kIsNum {
				return nil, nil, nil, fmt.Errorf("vibedb: no partition of relation %q found for row key %q", parentName, kStr)
			}
			bStart, _, ok := alignedBucket(kNum, pm.IntervalNS)
			if !ok {
				return nil, nil, nil, fmt.Errorf("vibedb: partition bucket overflow for key %d", kNum)
			}
			childName = autoChildTableName(parentName, bStart)
			binary.LittleEndian.PutUint64(bucketKey[:], uint64(bStart))
			if missingSeen.Add(bucketKey[:]) {
				missingBuckets = append(missingBuckets, bStart)
			}
		}
		rowVals := make([]sqlast.Operand, numCols)
		for i := range numCols {
			op, opErr := cellToInsertOperand(cursor.Cell(i), extraArgs, baseArgLen)
			if opErr != nil {
				return nil, nil, nil, opErr
			}
			rowVals[i] = op
		}
		idx, exists := groupIdx.GetString(childName)
		if !exists {
			idx = uint32(len(groups))
			groupIdx.PutString(childName, idx)
			groups = append(groups, insertPartitionGroup{name: childName})
		}
		groups[idx].rows = append(groups[idx].rows, sqlast.InsertRow{Values: rowVals})
	}
	return cols, groups, missingBuckets, nil
}

type insertPartitionGroup struct {
	name string
	rows []sqlast.InsertRow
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

func (c *conn) ensureInsertAutoPartitions(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	targetName string,
) error {
	if c.db == nil || statement == nil || statement.Kind() != query.DMLInsert {
		return nil
	}
	tree := statement.Tree().Insert
	if tree == nil || tree.Source != nil || len(tree.Rows) == 0 {
		return nil
	}
	c.db.mu.RLock()
	parent := c.db.tables.get(targetName)
	if parent == nil || parent.meta == nil || !parent.meta.Partitioning.isParent() {
		c.db.mu.RUnlock()
		return nil
	}
	parentMeta := parent.meta.clone()
	parentMeta.Partitioning = parent.meta.Partitioning.clone()
	c.db.mu.RUnlock()

	pm := parentMeta.Partitioning
	if pm.IntervalNS <= 0 {
		return nil
	}
	var missingBuckets []int64
	var missingSeen bytemap.Set
	var bucketKey [8]byte
	for r := range tree.Rows {
		kNum, kStr, kIsNum, kErr := resolveInsertRowPartitionKey(tree, tree.Rows[r].Values, parentMeta, args)
		if kErr != nil {
			return kErr
		}
		if _, _, found := pm.findForKey(kNum, kStr, kIsNum); !found {
			if !kIsNum {
				return fmt.Errorf("vibedb: no partition of relation %q found for row key %q", targetName, kStr)
			}
			bStart, _, ok := alignedBucket(kNum, pm.IntervalNS)
			if !ok {
				return fmt.Errorf("vibedb: partition bucket overflow for key %d", kNum)
			}
			binary.LittleEndian.PutUint64(bucketKey[:], uint64(bStart))
			if missingSeen.Add(bucketKey[:]) {
				missingBuckets = append(missingBuckets, bStart)
			}
		}
	}
	if len(missingBuckets) == 0 {
		return nil
	}
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	liveParent := c.db.tables.get(targetName)
	if liveParent == nil || liveParent.meta == nil || !liveParent.meta.Partitioning.isParent() {
		return fmt.Errorf("%w: %q", ErrTableNotFound, targetName)
	}
	return c.db.ensureAutoPartitionChildrenLocked(ctx, targetName, liveParent, missingBuckets)
}

func (c *conn) commitMultiColumnarPartitionTx(t *tx, dirtyNames []string) error {
	t.releaseSnapshots()
	d := c.db
	(*writerLock)(&d.mu).Lock()
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	type entry struct {
		name  string
		table *table
		state *txTable
	}
	entries := make([]entry, 0, len(dirtyNames))
	for _, name := range dirtyNames {
		state := t.tables.get(name)
		tbl := d.tables.get(name)
		if tbl == nil || tbl != state.incarnation {
			return fmt.Errorf("%w: partition %q was dropped or replaced during commit", ErrTransactionConflict, name)
		}
		if tbl.collection == nil {
			if _, err := d.materializeLocked(name, nil); err != nil {
				return err
			}
			tbl = d.tables.get(name)
		}
		if state.conflicts != nil && state.conflicts.changedSince(state.conflictRevision) {
			if key, overflow, conflict := t.writeConflict(state); conflict {
				if overflow {
					return fmt.Errorf("%w: partition %q exceeded conflict history", ErrTransactionConflict, name)
				}
				return fmt.Errorf("%w: partition %q key %q changed during commit", ErrTransactionConflict, name, key)
			}
		}
		if err := t.validateWriteSet(tbl.collection, name, state); err != nil {
			return err
		}
		entries = append(entries, entry{name: name, table: tbl, state: state})
	}
	for i := range entries {
		e := &entries[i]
		before := e.table.collection.LatestGeneration()
		var err error
		if e.table.isColumnar() {
			err = e.table.commitColumnarTx(e.state)
		} else {
			err = e.state.applyWrites(e.table.collection)
		}
		if collectionMutationPublished(e.table.collection, before, err) {
			e.table.conflicts.recordTransaction(e.state)
			d.hnswOnTxTableCommitLocked(e.name, e.table, e.state)
			d.sidecarsOnTxTableCommitLocked(e.name, e.table, e.state)
		}
		if err != nil {
			return transactionBatchError(err)
		}
	}
	return nil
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
	// When >1 columnar child partition is dirty, commit each through
	// commitColumnarTx so native VCSB columnar layout is preserved (instead of
	// tx_commit.go's generic multi-table ApplyTableWrites JSON path).
	var namesBuf [8]string
	dirtyNames := c.tx.dirtyTableNames(namesBuf[:0])
	if len(dirtyNames) > 1 {
		hasColumnar := false
		for _, dn := range dirtyNames {
			if st := c.tx.tables.get(dn); st != nil && st.incarnation != nil && st.incarnation.isColumnar() {
				hasColumnar = true
				break
			}
		}
		if hasColumnar {
			err := c.commitMultiColumnarPartitionTx(c.tx, dirtyNames)
			_ = txn.Rollback()
			if err != nil {
				return true, nil, err
			}
			return true, res, nil
		}
	}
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
		if t.done {
			return true, nil, errors.New("vibedb: transaction is finished")
		}
		if err := t.conn.requireDirectWriteAllowed(); err != nil {
			return true, nil, err
		}
		if t.refusesWrites() {
			return true, nil, ErrReadOnlyTransaction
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
	if t.done {
		return true, nil, errors.New("vibedb: transaction is finished")
	}
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return true, nil, err
	}
	if t.refusesWrites() {
		return true, nil, ErrReadOnlyTransaction
	}
	if prepared != nil {
		if err := prepared.validateTransactionViewDependencies(); err != nil {
			return true, nil, err
		}
	}

	// Read a fresh snapshot of the parent's partitioning metadata under RLock
	// (children list may have grown from concurrent auto-partition creation).
	c.db.mu.RLock()
	parent, ok := c.db.tables.find(targetName)
	if !ok || parent.meta == nil || !parent.meta.Partitioning.isParent() {
		c.db.mu.RUnlock()
		return true, nil, fmt.Errorf("%w: %q", ErrTableNotFound, targetName)
	}
	parentMeta := parent.meta.clone()
	parentMeta.Partitioning = parent.meta.Partitioning.clone()
	c.db.mu.RUnlock()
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
				if returning != nil && returned != nil {
					res := initMergedReturningResult(returning)
					cur, cerr := query.NewResultCursor(&res)
					if cerr != nil {
						return true, nil, cerr
					}
					*returned = cur
				}
				return true, result{affected: 0}, nil
			}
			var groupIdx bytemap.Table[uint32]
			var missingSeen bytemap.Set
			var bucketKey [8]byte
			for r := range tree.Rows {
				kNum, kStr, kIsNum, kErr := resolveInsertRowPartitionKey(tree, tree.Rows[r].Values, parentMeta, args)
				if kErr != nil {
					return true, nil, kErr
				}
				childName, _, found := pm.findForKey(kNum, kStr, kIsNum)
				if !found {
					if pm.IntervalNS <= 0 || !kIsNum {
						return true, nil, fmt.Errorf("vibedb: no partition of relation %q found for row key %q", targetName, kStr)
					}
					bStart, _, ok := alignedBucket(kNum, pm.IntervalNS)
					if !ok {
						return true, nil, fmt.Errorf("vibedb: partition bucket overflow for key %d", kNum)
					}
					childName = autoChildTableName(targetName, bStart)
					binary.LittleEndian.PutUint64(bucketKey[:], uint64(bStart))
					if missingSeen.Add(bucketKey[:]) {
						missingBuckets = append(missingBuckets, bStart)
					}
				}
				idx, exists := groupIdx.GetString(childName)
				if !exists {
					idx = uint32(len(groups))
					groupIdx.PutString(childName, idx)
					groups = append(groups, insertPartitionGroup{name: childName})
				}
				groups[idx].rows = append(groups[idx].rows, tree.Rows[r])
			}
		}
		if len(groups) == 0 {
			if returning != nil && returned != nil {
				res := initMergedReturningResult(returning)
				cur, cerr := query.NewResultCursor(&res)
				if cerr != nil {
					return true, nil, cerr
				}
				*returned = cur
			}
			return true, result{affected: 0}, nil
		}
		if len(missingBuckets) > 0 {
			if t.isolation != IsolationReadCommitted {
				return true, nil, errors.New("vibedb: auto-creating partitions inside a non-READ COMMITTED transaction is not supported; create partitions first or run outside BEGIN")
			}
			c.db.mu.Lock()
			if liveParent := c.db.tables.get(targetName); liveParent != nil {
				err = c.db.ensureAutoPartitionChildrenLocked(ctx, targetName, liveParent, missingBuckets)
			} else {
				err = fmt.Errorf("%w: %q", ErrTableNotFound, targetName)
			}
			c.db.mu.Unlock()
			if err != nil {
				return true, nil, err
			}
		}
		childArgs := args
		if len(extraArgs) > 0 {
			childArgs = make([]any, len(args)+len(extraArgs))
			copy(childArgs, args)
			copy(childArgs[len(args):], extraArgs)
		}

		spName := c.nextPartitionSavepointName(t)
		if err := t.savepoint(spName); err != nil {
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
		for i := range groups {
			childDML, perr := prepareChildInsertDML(statement, groups[i].name, cols, groups[i].rows)
			if perr != nil {
				_ = t.rollbackToSavepoint(spName)
				_ = t.releaseSavepoint(spName)
				return true, nil, perr
			}
			var childCur query.Cursor
			var childCurPtr *query.Cursor
			if returning != nil {
				childCurPtr = &childCur
			}
			res, execErr := t.execMutationCore(ctx, childDML, childArgs, returning, childCurPtr, nil)
			if execErr != nil {
				_ = t.rollbackToSavepoint(spName)
				_ = t.releaseSavepoint(spName)
				return true, nil, execErr
			}
			if returning != nil {
				if merr := appendMergedReturningResult(&merged, childCurPtr, &cellScratch); merr != nil {
					_ = t.rollbackToSavepoint(spName)
					_ = t.releaseSavepoint(spName)
					return true, nil, merr
				}
			}
			if res != nil {
				n, _ := res.RowsAffected()
				totalAffected += n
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

	// UPDATE / DELETE routed across pruned child partitions atomically.
	origTree := statement.Tree()
	var where *sqlast.Expr
	if origTree.Kind == sqlast.KindUpdate && origTree.Update != nil && origTree.Update.Filter != nil {
		where = origTree.Update.Filter.Where
	} else if origTree.Kind == sqlast.KindDelete && origTree.Delete != nil && origTree.Delete.Filter != nil {
		where = origTree.Delete.Filter.Where
	}
	rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
	matched, _, _ := pm.prune(rng)
	if len(matched) == 0 {
		if returning != nil && returned != nil {
			res := initMergedReturningResult(returning)
			cur, cerr := query.NewResultCursor(&res)
			if cerr != nil {
				return true, nil, cerr
			}
			*returned = cur
		}
		return true, result{affected: 0}, nil
	}

	spName := c.nextPartitionSavepointName(t)
	if err := t.savepoint(spName); err != nil {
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
	for _, childName := range matched {
		childTree := *origTree
		if origTree.Kind == sqlast.KindUpdate {
			u := *origTree.Update
			u.Table = childName
			if u.Filter != nil && len(u.Filter.From) > 0 {
				f := *u.Filter
				from := slices.Clone(f.From)
				from[0].Name = childName
				f.From = from
				u.Filter = &f
			}
			childTree.Update = &u
		} else {
			del := *origTree.Delete
			del.Table = childName
			if del.Filter != nil && len(del.Filter.From) > 0 {
				f := *del.Filter
				from := slices.Clone(f.From)
				from[0].Name = childName
				f.From = from
				del.Filter = &f
			}
			childTree.Delete = &del
		}
		var scratch query.DMLScratch
		childDML, perr := scratch.Prepare("", &childTree, nil)
		if perr != nil {
			_ = t.rollbackToSavepoint(spName)
			_ = t.releaseSavepoint(spName)
			return true, nil, perr
		}
		var childCur query.Cursor
		var childCurPtr *query.Cursor
		if returning != nil {
			childCurPtr = &childCur
		}
		res, execErr := t.execMutationCore(ctx, childDML, args, returning, childCurPtr, nil)
		if execErr != nil {
			_ = t.rollbackToSavepoint(spName)
			_ = t.releaseSavepoint(spName)
			return true, nil, execErr
		}
		if returning != nil {
			if merr := appendMergedReturningResult(&merged, childCurPtr, &cellScratch); merr != nil {
				_ = t.rollbackToSavepoint(spName)
				_ = t.releaseSavepoint(spName)
				return true, nil, merr
			}
		}
		if res != nil {
			n, _ := res.RowsAffected()
			totalAffected += n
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

func (c *conn) insertPartitionedLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	parent *table,
	source *insertSelectPlan,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	return nil, errors.New("vibedb: internal error: partitioned INSERT must execute through transactional routing")
}

func (c *conn) changePartitionedRowsLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	parent *table,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	return nil, errors.New("vibedb: internal error: partitioned UPDATE/DELETE must execute through transactional routing")
}
