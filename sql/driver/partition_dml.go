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

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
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
	// preserves native VCSB leaves via buildColumnarPrimaryBatchLeaf.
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
		if hasLimit {
			del.Limit = limitOp
		}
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
	return scratch.Prepare("", &childTree, nil)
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
	rollback := func(err error) (bool, sqldriver.Result, error) {
		_ = t.rollbackToSavepoint(spName)
		_ = t.releaseSavepoint(spName)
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
	rollback := func(err error) (bool, sqldriver.Result, error) {
		_ = t.rollbackToSavepoint(spName)
		_ = t.releaseSavepoint(spName)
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
