package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
)

// --- Partitioned INSERT Routing ---------------------------------------------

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

func resolveInsertRowPartitionKey(tree *sqlast.InsertStmt, row []sqlast.Operand, parentMeta *tableMeta, args []any) (keyNum int64, keyStr string, isNum bool, err error) {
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

func resolveInsertCellPartitionKey(cell query.Cell, pm *tablePartitionMeta) (keyNum int64, keyStr string, isNum bool, err error) {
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

func (c *conn) validateChildPartitionInsertLocked(tree *sqlast.InsertStmt, args []any, child *table) error {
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

func checkChildPartitionBound(pm *tablePartitionMeta, parent *table, isDefault bool, kNum int64, kStr string, kIsNum bool) error {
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

func prepareChildInsertDML(base *query.DMLStatement, childName string, cols []*sqlast.PathExpr, rows []sqlast.InsertRow) (*query.DMLStatement, error) {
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

func resolveAutoPartitionChild(pm *tablePartitionMeta, targetName string, kNum int64, kStr string, kIsNum bool, missingSeen *bytemap.Set, missingBuckets *[]int64) (string, error) {
	if pm.IntervalNS <= 0 || !kIsNum {
		return "", fmt.Errorf("vibedb: no partition of relation %q found for row key %q", targetName, kStr)
	}
	bStart, _, ok := alignedBucket(kNum, pm.IntervalNS)
	if !ok {
		return "", fmt.Errorf("vibedb: partition bucket overflow for key %d", kNum)
	}
	var bucketKey [8]byte
	binary.LittleEndian.PutUint64(bucketKey[:], uint64(bStart))
	if missingSeen.Add(bucketKey[:]) {
		*missingBuckets = append(*missingBuckets, bStart)
	}
	return autoChildTableName(targetName, bStart), nil
}

func appendPartitionInsertGroup(groups *[]insertPartitionGroup, groupIdx *bytemap.Table[uint32], childName string, row sqlast.InsertRow) {
	idx, exists := groupIdx.GetString(childName)
	if !exists {
		idx = uint32(len(*groups))
		groupIdx.PutString(childName, idx)
		*groups = append(*groups, insertPartitionGroup{name: childName})
	}
	(*groups)[idx].rows = append((*groups)[idx].rows, row)
}

func groupInsertRowsByPartition(tree *sqlast.InsertStmt, parentMeta *tableMeta, targetName string, args []any, groupIdx *bytemap.Table[uint32], missingSeen *bytemap.Set) ([]insertPartitionGroup, []int64, error) {
	pm := parentMeta.Partitioning
	var groups []insertPartitionGroup
	var missingBuckets []int64
	for r := range tree.Rows {
		kNum, kStr, kIsNum, err := resolveInsertRowPartitionKey(tree, tree.Rows[r].Values, parentMeta, args)
		if err != nil {
			return nil, nil, err
		}
		childName, _, found := pm.findForKey(kNum, kStr, kIsNum)
		if !found {
			childName, err = resolveAutoPartitionChild(pm, targetName, kNum, kStr, kIsNum, missingSeen, &missingBuckets)
			if err != nil {
				return nil, nil, err
			}
		}
		if groupIdx != nil {
			appendPartitionInsertGroup(&groups, groupIdx, childName, tree.Rows[r])
		}
	}
	return groups, missingBuckets, nil
}

func (c *conn) collectPartitionInsertSelectGroups(ctx context.Context, statement *query.DMLStatement, args []any, parentName string, parentMeta *tableMeta, source *insertSelectPlan, extraArgs *[]any) (cols []*sqlast.PathExpr, groups []insertPartitionGroup, missingBuckets []int64, err error) {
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
			childName, kErr = resolveAutoPartitionChild(pm, parentName, kNum, kStr, kIsNum, &missingSeen, &missingBuckets)
			if kErr != nil {
				return nil, nil, nil, kErr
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
		appendPartitionInsertGroup(&groups, &groupIdx, childName, sqlast.InsertRow{Values: rowVals})
	}
	return cols, groups, missingBuckets, nil
}

type insertPartitionGroup struct {
	name string
	rows []sqlast.InsertRow
}

func (c *conn) ensureInsertAutoPartitions(ctx context.Context, statement *query.DMLStatement, args []any, targetName string) error {
	if c.db == nil || statement == nil || statement.Kind() != query.DMLInsert {
		return nil
	}
	tree := statement.Tree().Insert
	if tree == nil || tree.Source != nil || len(tree.Rows) == 0 {
		return nil
	}
	parentMeta := c.snapshotPartitionParentMeta(targetName)
	if parentMeta == nil || parentMeta.Partitioning.IntervalNS <= 0 {
		return nil
	}
	var missingSeen bytemap.Set
	_, missingBuckets, err := groupInsertRowsByPartition(tree, parentMeta, targetName, args, nil, &missingSeen)
	if err != nil || len(missingBuckets) == 0 {
		return err
	}
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	liveParent := c.db.tables.get(targetName)
	if liveParent == nil || liveParent.meta == nil || !liveParent.meta.Partitioning.isParent() {
		return fmt.Errorf("%w: %q", ErrTableNotFound, targetName)
	}
	return c.db.ensureAutoPartitionChildrenLocked(ctx, targetName, liveParent, missingBuckets)
}

func (c *conn) execAutocommitChildInsertSelectLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	child *table,
	source *insertSelectPlan,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	if source == nil {
		return nil, errors.New("vibedb: expected INSERT ... SELECT source")
	}
	pm := child.meta.Partitioning
	parent := c.db.tables.get(pm.Parent)
	isDefault := len(pm.Children) == 0
	tree := statement.Tree().Insert
	cols := tree.Columns
	if len(cols) == 0 {
		cols = buildSchemaColumns(child.meta)
	}
	colIdx := findInsertColumnIndex(cols, pm.KeyColumn)
	if colIdx < 0 {
		return nil, fmt.Errorf("vibedb: INSERT into partition %q missing partition key column %q", statement.Table(), strings.TrimPrefix(pm.KeyColumn, "/"))
	}
	var srcSource query.Source
	if source.snapshot != nil {
		srcSource = *source.snapshot
	} else {
		srcTable := source.statement.Table()
		if srcTable != "" {
			st, ok := c.db.tables.find(srcTable)
			if !ok {
				return nil, fmt.Errorf("%w: %q", ErrTableNotFound, srcTable)
			}
			if st.collection != nil {
				snap, err := st.collection.Snapshot()
				if err != nil {
					return nil, err
				}
				defer snap.Close()
				if st.isColumnar() {
					srcSource = query.FromFileColumnar(snap, st.columnarSchema)
				} else {
					srcSource = query.FromFile(snap)
				}
			}
		}
	}
	cursor, err := source.statement.RunInto(&c.exec, srcSource, args)
	if err != nil {
		return nil, err
	}
	defer c.exec.Result.Release()
	numCols := len(cols)
	if colIdx >= len(source.statement.Columns()) {
		return nil, fmt.Errorf("vibedb: INSERT into partition %q missing partition key column %q", statement.Table(), strings.TrimPrefix(pm.KeyColumn, "/"))
	}
	if numCols > len(source.statement.Columns()) {
		return nil, fmt.Errorf("vibedb: INSERT has more target columns than expressions")
	}
	var rows []sqlast.InsertRow
	var extraArgs []any
	baseArgLen := len(args)
	for {
		next, nextErr := cursor.NextWithCancel(c.exec.Options.Cancel)
		if nextErr != nil {
			return nil, nextErr
		}
		if !next {
			break
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		kNum, kStr, kIsNum, kErr := resolveInsertCellPartitionKey(cursor.Cell(colIdx), pm)
		if kErr != nil {
			return nil, newPartitionError("23514", ErrCheckViolation, "%s", kErr.Error())
		}
		if err := checkChildPartitionBound(pm, parent, isDefault, kNum, kStr, kIsNum); err != nil {
			return nil, newPartitionError("23514", ErrCheckViolation, "%s", err.Error())
		}
		rowVals := make([]sqlast.Operand, numCols)
		for i := range numCols {
			op, opErr := cellToInsertOperand(cursor.Cell(i), &extraArgs, baseArgLen)
			if opErr != nil {
				return nil, opErr
			}
			rowVals[i] = op
		}
		rows = append(rows, sqlast.InsertRow{Values: rowVals})
	}
	if len(rows) == 0 {
		return emptyPartitionResult(returning, returned)
	}
	childStmt, err := prepareChildInsertDML(statement, statement.Table(), cols, rows)
	if err != nil {
		return nil, err
	}
	childArgs := args
	if len(extraArgs) > 0 {
		childArgs = make([]any, len(args)+len(extraArgs))
		copy(childArgs, args)
		copy(childArgs[len(args):], extraArgs)
	}
	return c.insertLocked(ctx, childStmt, childArgs, child, nil, returning, returned)
}

func emptyPartitionResult(returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	if returning != nil && returned != nil {
		*returned = query.Cursor{}
	}
	return result{}, nil
}
