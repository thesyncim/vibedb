package gateway

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

type parentUpdateDocs struct {
	oldDoc []byte
	newDoc []byte
}

func unescapePointerColumn(pointer string) string {
	col := strings.TrimPrefix(pointer, "/")
	if strings.Contains(col, "~") {
		col = strings.ReplaceAll(strings.ReplaceAll(col, "~1", "/"), "~0", "~")
	}
	return col
}

func columnToJSONPointer(col string) string {
	if strings.HasPrefix(col, "/") {
		return col
	}
	if strings.ContainsAny(col, "~/") {
		col = strings.ReplaceAll(strings.ReplaceAll(col, "~", "~0"), "/", "~1")
	}
	return "/" + col
}

func (snap *Snapshot) resolveParentPrimaryKeyColumns(refTable string) []string {
	if info, ok := snap.lookupDeclaration(refTable); ok {
		if len(info.PrimaryKeys) > 0 {
			return primaryKeyColumns(info.PrimaryKeys)
		}
		if info.PrimaryKey != "" {
			return []string{unescapePointerColumn(info.PrimaryKey)}
		}
	}
	pointers, _ := snap.distributedInsertMeta(refTable)
	return primaryKeyColumns(pointers)
}

func (snap *Snapshot) resolveParentRefColumns(refTable string, refCols []string) (parentPKCols []string, resolvedRefCols []string) {
	parentPKCols = snap.resolveParentPrimaryKeyColumns(refTable)
	if len(refCols) == 0 {
		return parentPKCols, parentPKCols
	}
	return parentPKCols, refCols
}

func (snap *Snapshot) childColumnRequired(table, column string) bool {
	info, ok := snap.lookupDeclaration(table)
	if !ok {
		return false
	}
	ptr := columnToJSONPointer(column)
	for _, col := range info.Columns {
		if col.Path == ptr {
			return col.Required
		}
	}
	return false
}

func eqFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		ca, cb := a[i], b[i]
		if ca == cb {
			continue
		}
		if ca|cb >= 0x80 {
			return strings.EqualFold(a, b)
		}
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// Both catalog and transactional DDL check the columns declared by CREATE
// TABLE before consulting their respective views of other tables.
type createTableKeys struct {
	columns bytemap.Set
	primary []string
	unique  [][]string
}

func foreignKeyPointers(paths []*sqlast.PathExpr) []string {
	var buf [128]byte
	ptrs := make([]string, 0, len(paths))
	for _, path := range paths {
		if path != nil {
			ptrs = append(ptrs, string(path.AppendPointer(buf[:0])))
		}
	}
	return ptrs
}

func (keys *createTableKeys) collect(create *sqlast.CreateTableStmt) {
	keys.columns.Reserve(len(create.Columns))
	keys.unique = make([][]string, 0, len(create.UniqueConstraints))
	keys.primary = foreignKeyPointers(create.PrimaryKey)
	if len(keys.primary) != len(create.PrimaryKey) {
		keys.primary = nil
	}
	var buf [128]byte
	for i := range create.Columns {
		col := &create.Columns[i]
		if col.Path == nil {
			continue
		}
		ptr := col.Path.AppendPointer(buf[:0])
		keys.columns.Add(ptr)
		if col.Unique {
			keys.unique = append(keys.unique, []string{string(ptr)})
		}
	}
	for _, uq := range create.UniqueConstraints {
		if ptrs := foreignKeyPointers(uq); len(ptrs) > 0 && len(ptrs) == len(uq) {
			keys.unique = append(keys.unique, ptrs)
		}
	}
}

func (keys *createTableKeys) validateColumns(child, parent []string) error {
	if len(child) < 1 || len(child) > 4 {
		return fmt.Errorf("%w: foreign key must specify between 1 and 4 columns", sqldriver.ErrInvalidForeignKey)
	}
	if keys.columns.Len() > 0 {
		for _, cp := range child {
			if !keys.columns.HasString(cp) {
				return fmt.Errorf("%w: column %q referenced in foreign key constraint does not exist",
					query.ErrUndefinedColumn, unescapePointerColumn(cp))
			}
		}
	}
	if len(parent) > 0 && len(parent) != len(child) {
		return fmt.Errorf("%w: number of referencing (%d) and referenced (%d) columns do not match",
			sqldriver.ErrInvalidForeignKey, len(child), len(parent))
	}
	return nil
}

func (keys *createTableKeys) validateSelfReference(arity int, table string, parent []string) error {
	if len(parent) == 0 {
		if len(keys.primary) != arity {
			return fmt.Errorf("%w: referenced table %q has no matching primary key", sqldriver.ErrInvalidForeignKey, table)
		}
		return nil
	}
	if matchPointerSets(keys.primary, parent) {
		return nil
	}
	for _, uq := range keys.unique {
		if matchPointerSets(uq, parent) {
			return nil
		}
	}
	return fmt.Errorf("%w: there is no unique constraint matching given keys for referenced table %q",
		sqldriver.ErrInvalidForeignKey, table)
}

func (keys *createTableKeys) validateAll(
	create *sqlast.CreateTableStmt,
	checkNil bool,
	checkBareRefs bool,
	fold func(a, b string) bool,
	validateParent func(childPtrs []string, refTable string, refPtrs []string) error,
) error {
	validateOne := func(childPtrs []string, refTable string, refPtrs []string) error {
		if err := keys.validateColumns(childPtrs, refPtrs); err != nil {
			return err
		}
		if fold(refTable, create.Table) {
			return keys.validateSelfReference(len(childPtrs), refTable, refPtrs)
		}
		return validateParent(childPtrs, refTable, refPtrs)
	}
	for i := range create.ForeignKeys {
		fk := &create.ForeignKeys[i]
		childPtrs := foreignKeyPointers(fk.Columns)
		if checkNil && len(childPtrs) != len(fk.Columns) {
			return fmt.Errorf("%w: invalid foreign key column", sqldriver.ErrInvalidForeignKey)
		}
		refPtrs := foreignKeyPointers(fk.RefColumns)
		if checkNil && len(refPtrs) != len(fk.RefColumns) {
			return fmt.Errorf("%w: invalid referenced column", sqldriver.ErrInvalidForeignKey)
		}
		if err := validateOne(childPtrs, fk.RefTable, refPtrs); err != nil {
			return err
		}
	}
	for i := range create.Columns {
		col := &create.Columns[i]
		if col.Path == nil || (col.ForeignKey == nil && (!checkBareRefs || col.References == "")) {
			continue
		}
		colPtr := string(col.Path.AppendPointer(nil))
		if col.ForeignKey != nil {
			refPtrs := foreignKeyPointers(col.ForeignKey.RefColumns)
			if checkNil && len(refPtrs) != len(col.ForeignKey.RefColumns) {
				return fmt.Errorf("%w: invalid referenced column", sqldriver.ErrInvalidForeignKey)
			}
			if err := validateOne([]string{colPtr}, col.ForeignKey.RefTable, refPtrs); err != nil {
				return err
			}
		} else {
			if err := validateOne([]string{colPtr}, col.References, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

// ValidateClusterCreateTableForeignKeys verifies that every FOREIGN KEY on a
// cluster CREATE TABLE references declared child columns, has matching column
// arity (1..4), and—when the referenced parent table is self or already exists
// in snap—targets a matching PRIMARY KEY or UNIQUE column tuple (order-independent,
// matching PostgreSQL semantics).
func ValidateClusterCreateTableForeignKeys(snap *Snapshot, create *sqlast.CreateTableStmt) error {
	if create == nil {
		return nil
	}
	var keys createTableKeys
	keys.collect(create)
	return keys.validateAll(create, true, true, eqFoldASCII, func(childPtrs []string, refTable string, refPtrs []string) error {
		if snap == nil {
			return nil
		}
		if _, hasParent := snap.Placement(refTable); !hasParent {
			return nil
		}
		targetPtrs := refPtrs
		if len(targetPtrs) == 0 {
			parentPKCols := snap.resolveParentPrimaryKeyColumns(refTable)
			if len(childPtrs) != len(parentPKCols) {
				return fmt.Errorf("%w: number of referencing (%d) and referenced (%d) columns do not match for table %q",
					sqldriver.ErrInvalidForeignKey, len(childPtrs), len(parentPKCols), refTable)
			}
			targetPtrs = make([]string, len(parentPKCols))
			for i, col := range parentPKCols {
				targetPtrs[i] = columnToJSONPointer(col)
			}
		}
		if !snap.tableHasUniqueBacking(refTable, targetPtrs) {
			return fmt.Errorf("%w: there is no unique constraint matching given keys for referenced table %q",
				sqldriver.ErrInvalidForeignKey, refTable)
		}
		return nil
	})
}

func (snap *Snapshot) tableHasUniqueBacking(table string, targetPtrs []string) bool {
	if snap == nil || len(targetPtrs) == 0 {
		return false
	}
	parentPKCols := snap.resolveParentPrimaryKeyColumns(table)
	pkPtrs := make([]string, len(parentPKCols))
	for i, col := range parentPKCols {
		pkPtrs[i] = columnToJSONPointer(col)
	}
	if matchPointerSets(pkPtrs, targetPtrs) {
		return true
	}
	indexes := snap.Indexes(table)
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		idx, ok := indexes.At(ordinal)
		if !ok || !idx.Ready() || idx.Flags&IndexUnique == 0 {
			continue
		}
		if matchPointerSets(idx.Paths[:idx.PathCount], targetPtrs) {
			return true
		}
	}
	for _, uq := range snap.declaredTableUniqueConstraints(table) {
		if matchPointerSets(uq, targetPtrs) {
			return true
		}
	}
	return false
}

// checkReferencedTable refuses a TRUNCATE, or a DROP TABLE with drop set, of a
// table that another table references. A self-reference does not count.
func (snap *Snapshot) checkReferencedTable(table string, drop bool) error {
	for _, ref := range snap.referencingForeignKeys(table) {
		if !eqFoldASCII(ref.childTable, table) {
			return &sqldriver.ReferencedTableError{Table: table, Child: ref.childTable, Constraint: ref.fk.Name, Drop: drop}
		}
	}
	return nil
}

// checkReferencedTablesExist refuses a catalog where table's foreign keys name
// a table that is gone, which a CREATE TABLE racing a DROP TABLE would publish.
func (snap *Snapshot) checkReferencedTablesExist(table string) error {
	for _, fk := range snap.declaredTableConstraints(table).ForeignKeys() {
		if _, found := snap.Placement(fk.RefTable); !found {
			return fmt.Errorf("%w: %q", sqldriver.ErrTableNotFound, fk.RefTable)
		}
	}
	return nil
}

// checkSingleTruncateTarget refuses a TRUNCATE of several tables: the rollout
// replaces one table at a time and could stop with only some of them emptied.
func checkSingleTruncateTarget(sql string, truncate *sqlast.TruncateStmt) error {
	if len(truncate.Tables) > 1 {
		return sqlast.NewFeatureNotSupportedError(sql, truncate.Positions[1],
			"TRUNCATE of several tables is not supported on the cluster endpoint: truncate them one at a time")
	}
	return nil
}

func (current *Snapshot) checkUniqueIndexDropForeignKeyDependency(
	table string,
	dropped IndexDescriptor,
	remaining []IndexDescriptor,
) error {
	if current == nil || dropped.Flags&IndexUnique == 0 {
		return nil
	}
	refs := current.referencingForeignKeys(table)
	if len(refs) == 0 {
		return nil
	}
	parentPKCols := current.resolveParentPrimaryKeyColumns(table)
	pkPtrs := make([]string, len(parentPKCols))
	for i, col := range parentPKCols {
		pkPtrs[i] = columnToJSONPointer(col)
	}
	for _, ref := range refs {
		_, refCols := current.resolveParentRefColumns(table, ref.fk.RefColumns)
		refPtrs := make([]string, len(refCols))
		for i, col := range refCols {
			refPtrs[i] = columnToJSONPointer(col)
		}
		if !matchPointerSets(dropped.Paths, refPtrs) {
			continue
		}
		if matchPointerSets(pkPtrs, refPtrs) {
			continue
		}
		stillBacked := false
		for _, idx := range remaining {
			if idx.Table == table && idx.Flags&IndexUnique != 0 && idx.Lifecycle == IndexReady &&
				matchPointerSets(idx.Paths, refPtrs) {
				stillBacked = true
				break
			}
		}
		if !stillBacked {
			return fmt.Errorf("%w: cannot drop unique index %q on table %q because foreign key constraint %q on table %q depends on it",
				sqldriver.ErrDependentObjects, dropped.Name, table, ref.fk.Name, ref.childTable)
		}
	}
	return nil
}

func (snap *Snapshot) findReadyUniqueGlobalIndexForColumns(
	table string,
	refPtrs []string,
) (GlobalIndexProgram, [4]int, bool) {
	var perm [4]int
	if snap == nil || len(refPtrs) == 0 || len(refPtrs) > 4 {
		return GlobalIndexProgram{}, perm, false
	}
	indexes := snap.Indexes(table)
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		idx, ok := indexes.At(ordinal)
		if !ok || !idx.Global() || !idx.Ready() || idx.Flags&IndexUnique == 0 || int(idx.PathCount) != len(refPtrs) {
			continue
		}
		matched := true
		for i := 0; i < int(idx.PathCount); i++ {
			pos := slices.Index(refPtrs, idx.Paths[i])
			if pos < 0 {
				matched = false
				break
			}
			perm[i] = pos
		}
		if !matched {
			continue
		}
		prog, err := snap.CompileGlobalIndex(table, idx.Name)
		if err != nil {
			continue
		}
		return prog, perm, true
	}
	return GlobalIndexProgram{}, perm, false
}

func compileFKPointers(ptrs []string) ([]vibejson.CompiledPointer, error) {
	compiled := make([]vibejson.CompiledPointer, len(ptrs))
	for i, p := range ptrs {
		cp, err := vibejson.CompilePointer(p)
		if err != nil {
			return nil, fmt.Errorf("invalid pointer %q: %w", p, err)
		}
		compiled[i] = cp
	}
	return compiled, nil
}

func compileFKColumnPointers(cols []string) ([]vibejson.CompiledPointer, error) {
	ptrs := make([]string, len(cols))
	for i, col := range cols {
		ptrs[i] = columnToJSONPointer(col)
	}
	return compileFKPointers(ptrs)
}

func scalarToUpdateOperand(s distribution.Scalar) (sqlast.Operand, bool) {
	switch s.Kind() {
	case distribution.KindString:
		v, ok := s.StringValue()
		return sqlast.Operand{Kind: sqlast.OperandString, Text: v}, ok
	case distribution.KindNumber:
		v, ok := s.NumberSpelling()
		return sqlast.Operand{Kind: sqlast.OperandNumber, Text: v}, ok
	default:
		return sqlast.Operand{}, false
	}
}

func extractDistinctFKTuples(docs [][]byte, ptrs []vibejson.CompiledPointer) ([]string, [][]distribution.Scalar, error) {
	if len(docs) == 0 || len(ptrs) == 0 {
		return nil, nil, nil
	}
	if len(docs) == 1 {
		tup, complete, err := extractScalarTuple(docs[0], ptrs)
		if err != nil || !complete {
			return nil, nil, err
		}
		k, err := canonicalScalarTupleKey(tup)
		if err != nil {
			return nil, nil, err
		}
		return []string{k}, [][]distribution.Scalar{tup}, nil
	}
	var stackEntries [64]vibejson.IndexEntry
	entries := stackEntries[:]
	var stackVals [4]distribution.Scalar
	var stackKey [128]byte
	keyBuf := stackKey[:0]
	var seen *bytemap.Set
	var distinct []string
	var tuples [][]distribution.Scalar
	var scalarSlab []distribution.Scalar
	for _, doc := range docs {
		var vals []distribution.Scalar
		if len(ptrs) <= len(stackVals) {
			vals = stackVals[:len(ptrs)]
		} else {
			vals = make([]distribution.Scalar, len(ptrs))
		}
		var complete bool
		var err error
		entries, complete, err = extractScalarTupleInto(doc, ptrs, entries, vals)
		if err != nil {
			return nil, nil, err
		}
		if !complete {
			continue
		}
		keyBuf, err = distribution.CurrentTupleCodec.AppendTuple(keyBuf[:0], vals)
		if err != nil {
			return nil, nil, err
		}
		if seen != nil {
			if !seen.Add(keyBuf) {
				continue
			}
		} else if containsStringBytes(distinct, keyBuf) {
			continue
		} else if len(distinct) >= 16 {
			seen = bytemap.NewSet(max(len(docs), len(distinct)*2))
			for _, existing := range distinct {
				seen.AddString(existing)
			}
			seen.Add(keyBuf)
		}
		if distinct == nil {
			distinct = make([]string, 0, len(docs))
			tuples = make([][]distribution.Scalar, 0, len(docs))
			scalarSlab = make([]distribution.Scalar, 0, len(docs)*len(ptrs))
		}
		start := len(scalarSlab)
		scalarSlab = append(scalarSlab, vals...)
		distinct = append(distinct, string(keyBuf))
		tuples = append(tuples, scalarSlab[start:start+len(vals):start+len(vals)])
	}
	return distinct, tuples, nil
}

func containsStringBytes(xs []string, b []byte) bool {
	for _, s := range xs {
		if len(s) != len(b) {
			continue
		}
		match := true
		for i := range len(b) {
			if s[i] != b[i] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func extractScalarTupleInto(
	doc []byte,
	ptrs []vibejson.CompiledPointer,
	entries []vibejson.IndexEntry,
	dst []distribution.Scalar,
) ([]vibejson.IndexEntry, bool, error) {
	idx, err := vibejson.BuildIndex(doc, entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(doc)
		if reqErr != nil {
			return entries, false, reqErr
		}
		if cap(entries) < needed {
			entries = make([]vibejson.IndexEntry, needed)
		} else {
			entries = entries[:needed]
		}
		idx, err = vibejson.BuildIndex(doc, entries)
	}
	if err != nil {
		return entries, false, err
	}
	root := idx.Root()
	for i, ptr := range ptrs {
		node, found, pErr := root.PointerCompiled(ptr)
		if pErr != nil || !found || node.Raw().IsNull() {
			return entries, false, nil
		}
		scalar, sErr := rawValueToFKScalar(node.Raw())
		if sErr != nil {
			return entries, false, sErr
		}
		dst[i] = scalar
	}
	return entries, true, nil
}

func extractScalarTuple(doc []byte, ptrs []vibejson.CompiledPointer) ([]distribution.Scalar, bool, error) {
	var stackEntries [64]vibejson.IndexEntry
	var stackVals [4]distribution.Scalar
	var vals []distribution.Scalar
	if len(ptrs) <= len(stackVals) {
		vals = stackVals[:len(ptrs)]
	} else {
		vals = make([]distribution.Scalar, len(ptrs))
	}
	_, ok, err := extractScalarTupleInto(doc, ptrs, stackEntries[:], vals)
	if err != nil || !ok {
		return nil, false, err
	}
	return slices.Clone(vals), true, nil
}

func rawValueToFKScalar(val vibejson.RawValue) (distribution.Scalar, error) {
	switch val.Kind() {
	case jsondoc.String:
		if text, ok := val.StringBytes(); ok {
			return distribution.NewString(string(text)), nil
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			return distribution.Scalar{}, fmt.Errorf("invalid string foreign key value")
		}
		return distribution.NewString(string(decoded)), nil
	case jsondoc.Number:
		raw, ok := val.NumberText()
		if !ok {
			return distribution.Scalar{}, fmt.Errorf("invalid numeric foreign key value")
		}
		scalar, numErr := distribution.NewNumber(raw)
		if numErr != nil {
			return distribution.Scalar{}, numErr
		}
		return scalar, nil
	default:
		return distribution.Scalar{}, fmt.Errorf("foreign key column must hold a string or number scalar")
	}
}

func scalarToShardParam(s distribution.Scalar) (shardservice.Param, bool) {
	switch s.Kind() {
	case distribution.KindString:
		v, ok := s.StringValue()
		return shardservice.StringParam(v), ok
	case distribution.KindNumber:
		v, ok := s.NumberSpelling()
		return shardservice.NumberParam(v), ok
	default:
		return shardservice.Param{}, false
	}
}

func canonicalScalarKey(s distribution.Scalar) string {
	switch s.Kind() {
	case distribution.KindString:
		v, _ := s.StringValue()
		b, _ := vibejson.Marshal(&v)
		return string(b)
	case distribution.KindNumber:
		v, _ := s.NumberSpelling()
		return v
	default:
		return ""
	}
}

func canonicalScalarTupleKey(scalars []distribution.Scalar) (string, error) {
	encoded, err := distribution.CurrentTupleCodec.AppendTuple(nil, scalars)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func formatScalarTuple(scalars []distribution.Scalar) string {
	if len(scalars) == 1 {
		return canonicalScalarKey(scalars[0])
	}
	parts := make([]string, len(scalars))
	for i, s := range scalars {
		parts[i] = canonicalScalarKey(s)
	}
	return strings.Join(parts, ", ")
}

func isCatalogTableNotFound(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "no placement") || strings.Contains(err.Error(), "table not found")
}
