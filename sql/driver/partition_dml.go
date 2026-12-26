package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// --- Write Routing ----------------------------------------------------------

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

func (c *conn) validateChildPartitionInsertLocked(
	tree *sqlast.InsertStmt,
	args []any,
	child *table,
) error {
	pm := child.meta.Partitioning
	if pm == nil || !pm.isChild() {
		return nil
	}
	parent := c.db.tables[pm.Parent]
	isDefault := len(pm.Children) == 0
	for r := range tree.Rows {
		kNum, kStr, kIsNum, err := resolveInsertRowPartitionKey(tree, tree.Rows[r].Values, child.meta, args)
		if err != nil {
			return err
		}
		if isDefault {
			if parent != nil && parent.meta.Partitioning != nil {
				if existing, ok := findRangePartitionForKey(parent.meta.Partitioning.Children, kNum, kStr, kIsNum); ok {
					return fmt.Errorf("vibedb: row for default partition violates bound of existing partition %q", existing)
				}
			}
		} else {
			if !childContainsKey(pm.Children[0], kNum, kStr, kIsNum) {
				return fmt.Errorf("vibedb: new row violates partition constraint for partition %q", pm.Children[0].Name)
			}
		}
	}
	return nil
}

func prepareChildInsertDML(base *query.DMLStatement, childName string, rows []sqlast.InsertRow) (*query.DMLStatement, error) {
	origTree := base.Tree()
	childInsert := *origTree.Insert
	childInsert.Table = childName
	childInsert.Rows = rows
	childTree := *origTree
	childTree.Insert = &childInsert
	var scratch query.DMLScratch
	return scratch.Prepare("", &childTree, nil)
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
	parentName := statement.Table()
	pm := parent.meta.Partitioning
	tree := statement.Tree().Insert
	if source != nil {
		return nil, errors.New("vibedb: INSERT ... SELECT into partitioned table is not supported yet")
	}
	if len(tree.Rows) == 0 {
		return result{affected: 0}, nil
	}

	type insertPartitionGroup struct {
		name string
		rows []sqlast.InsertRow
	}
	var groupIdx bytemap.Table[uint32]
	var groups []insertPartitionGroup
	var missingBuckets []int64
	var missingSeen bytemap.Set
	var bucketKey [8]byte

	for r := range tree.Rows {
		kNum, kStr, kIsNum, err := resolveInsertRowPartitionKey(tree, tree.Rows[r].Values, parent.meta, args)
		if err != nil {
			return nil, err
		}
		childName, _, found := findPartitionForKey(pm, kNum, kStr, kIsNum)
		if !found {
			if pm.IntervalNS <= 0 || !kIsNum {
				return nil, fmt.Errorf("vibedb: no partition of relation %q found for row key %q", parentName, kStr)
			}
			bStart, _, ok := alignedBucket(kNum, pm.IntervalNS)
			if !ok {
				return nil, fmt.Errorf("vibedb: partition bucket overflow for key %d", kNum)
			}
			childName = autoChildTableName(parentName, bStart)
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

	if len(missingBuckets) > 0 {
		if err := c.db.ensureAutoPartitionChildrenLocked(ctx, parentName, parent, missingBuckets); err != nil {
			return nil, err
		}
	}

	var totalAffected int64
	for i := range groups {
		childName := groups[i].name
		child := c.db.tables[childName]
		if child == nil {
			return nil, fmt.Errorf("%w: partition %q", ErrTableNotFound, childName)
		}
		childDML, err := prepareChildInsertDML(statement, childName, groups[i].rows)
		if err != nil {
			return nil, err
		}
		res, err := c.insertLocked(ctx, childDML, args, child, nil, returning, returned)
		if err != nil {
			return nil, err
		}
		if res != nil {
			n, _ := res.RowsAffected()
			totalAffected += n
		}
	}
	return result{affected: totalAffected}, nil
}

func (c *conn) changePartitionedRowsLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	parent *table,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	pm := parent.meta.Partitioning
	origTree := statement.Tree()
	var where *sqlast.Expr
	if origTree.Kind == sqlast.KindUpdate && origTree.Update != nil && origTree.Update.Filter != nil {
		where = origTree.Update.Filter.Where
	} else if origTree.Kind == sqlast.KindDelete && origTree.Delete != nil && origTree.Delete.Filter != nil {
		where = origTree.Delete.Filter.Where
	}
	rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
	matched, _, _ := prunePartitions(pm, rng)
	var totalAffected int64
	for _, childName := range matched {
		child := c.db.tables[childName]
		if child == nil || child.collection == nil {
			continue
		}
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
		childDML, err := scratch.Prepare("", &childTree, nil)
		if err != nil {
			return nil, err
		}
		res, err := c.changeRowsLocked(ctx, childDML, args, child, returning, returned)
		if err != nil {
			return nil, err
		}
		if res != nil {
			n, _ := res.RowsAffected()
			totalAffected += n
		}
	}
	return result{affected: totalAffected}, nil
}
