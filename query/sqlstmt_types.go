package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// Columns returns the output column names in SELECT order. The slice is owned
// by s and must not be modified.
//
// A column with an AS alias takes that alias. A driving or single-relation path
// uses its bare engine spelling; a joined-source path retains its range-variable
// prefix ("o.total") so selecting the generalized executor cannot change the
// established RowDescription of the storage-aware join path. A merged USING
// output remains bare. Aggregates use the engine's own header spelling, such as
// "sum(score)" or "count(*)".
func (s *Statement) Columns() []string { return s.names[:s.outputs:s.outputs] }

// NumParams returns the number of '?' placeholders. Binding a different number
// of arguments is an error reported before the statement executes, which is the
// check [SelectStmt.Params] exists for.
func (s *Statement) NumParams() int { return s.params }

// ParameterType reports the SQL input domain inferred for a zero-based
// placeholder. The result is immutable prepared metadata and the lookup
// allocates nothing. An unrelated scalar remains unspecified.
func (s *Statement) ParameterType(index int) ParameterType {
	if s == nil || index < 0 || index >= s.params {
		return ParameterTypeInvalid
	}
	if s.distinctOn != nil {
		return s.distinctOn.input.ParameterType(index)
	}
	if s.extAgg != nil {
		return s.extAgg.input.ParameterType(index)
	}
	if index >= len(s.paramTypes) {
		return ParameterTypeUnspecified
	}
	return s.paramTypes[index]
}

// ParameterTypePosition reports the zero-based authored byte offset at which
// a placeholder acquired its analyzed type. A declared-only, unspecified, or
// out-of-range parameter returns -1.
func (s *Statement) ParameterTypePosition(index int) int {
	if s == nil || index < 0 || index >= s.params {
		return -1
	}
	if s.distinctOn != nil {
		return s.distinctOn.input.ParameterTypePosition(index)
	}
	if s.extAgg != nil {
		return s.extAgg.input.ParameterTypePosition(index)
	}
	if index >= len(s.paramTypePositions) || s.paramTypePositions[index] == 0 {
		return -1
	}
	return s.paramTypePositions[index] - 1
}

// ParameterTypeTargetDefault reports whether ParameterType was selected only
// by PostgreSQL's final unresolved-target rule. Contextual constraints must be
// consolidated before these defaults when several occurrences represent one
// numbered protocol parameter.
func (s *Statement) ParameterTypeTargetDefault(index int) bool {
	if s == nil || index < 0 || index >= s.params {
		return false
	}
	if s.distinctOn != nil {
		return s.distinctOn.input.ParameterTypeTargetDefault(index)
	}
	if s.extAgg != nil {
		return s.extAgg.input.ParameterTypeTargetDefault(index)
	}
	return index < len(s.paramTypeTargetDefaults) &&
		s.paramTypeTargetDefaults[index]
}

func (s *Statement) seedParameterTypes(parameterTypes []ParameterType) error {
	if s == nil || s.params == 0 || len(parameterTypes) == 0 {
		return nil
	}
	end := min(s.paramBase+s.params, len(parameterTypes))
	for absolute := s.paramBase; absolute < end; absolute++ {
		parameterType := parameterTypes[absolute]
		if parameterType == ParameterTypeUnspecified {
			continue
		}
		if err := s.mergeParameterType(absolute, parameterType, -1); err != nil {
			return err
		}
	}
	return nil
}

func (s *Statement) prepareParameterTypes() error {
	if s == nil || s.params == 0 || s.nested == nil {
		return nil
	}
	if err := s.mergeSetParameterTypes(s.nested.set); err != nil {
		return err
	}
	if window := s.nested.window; window != nil {
		if err := s.mergeChildParameterTypes(window.input); err != nil {
			return err
		}
	}
	for i := range s.nested.subqueries {
		if err := s.mergeChildParameterTypes(s.nested.subqueries[i].stmt); err != nil {
			return err
		}
	}
	if derived := s.nested.derived; derived != nil {
		if err := s.mergeChildParameterTypes(derived.stmt); err != nil {
			return err
		}
	}
	if join := s.nested.relationJoin; join != nil {
		for i := range join.operands {
			if err := s.mergeChildParameterTypes(join.operands[i].stmt); err != nil {
				return err
			}
		}
	}
	// Only the statement that created a CTE catalog merges its definitions.
	// Descendants borrow that catalog and already carry their own flattened
	// vectors, so walking it from them would duplicate work and form cycles.
	if s.nested.ownsCTEs && s.nested.ctes != nil {
		for i := range s.nested.ctes.defs {
			if err := s.mergeChildParameterTypes(s.nested.ctes.defs[i].stmt); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Statement) mergeChildParameterTypes(child *Statement) error {
	if child == nil || len(child.paramTypes) == 0 {
		return nil
	}
	for local, paramType := range child.paramTypes {
		if paramType == ParameterTypeUnspecified {
			continue
		}
		if err := s.mergeParameterType(
			child.paramBase+local, paramType, child.ParameterTypePosition(local),
		); err != nil {
			return err
		}
		if child.ParameterTypeTargetDefault(local) {
			s.markParameterTypeTargetDefault(child.paramBase + local)
		}
	}
	return nil
}

func (s *Statement) mergeSetParameterTypes(r *statementSetSQL) error {
	if r == nil {
		return nil
	}
	base := r.rootArgBase + r.rangeBase
	if base < r.rootArgBase {
		return fmt.Errorf("query: set parameter metadata base overflows: %w", ErrParameterType)
	}
	for local, representation := range r.paramTypes {
		paramType := parameterTypeForRepresentation(representation)
		if paramType == ParameterTypeUnspecified {
			continue
		}
		absolute := base + local
		if err := s.mergeParameterType(
			absolute, paramType, r.paramTypePosition(local),
		); err != nil {
			return err
		}
		// A declared string subtype is an input fact, but a set common-type
		// selection is the expression domain. When a concrete TEXT candidate wins,
		// retain that resolved target so bind-time bpchar/name/varchar coercion is
		// applied before cells enter the set runner.
		statementLocal := absolute - s.paramBase
		if statementLocal >= 0 && statementLocal < len(s.paramTypes) &&
			parameterTypesShareStringCategory(s.paramTypes[statementLocal], paramType) {
			s.paramTypes[statementLocal] = paramType
		}
	}
	for i := range r.leaves {
		if err := s.mergeChildParameterTypes(r.leaves[i].stmt); err != nil {
			return err
		}
	}
	for i := range r.groups {
		if err := s.mergeSetParameterTypes(r.groups[i].runner); err != nil {
			return err
		}
	}
	return nil
}

func (s *Statement) mergeParameterType(
	absolute int,
	paramType ParameterType,
	position int,
) error {
	if absolute < s.paramBase || absolute-s.paramBase >= s.params {
		return fmt.Errorf(
			"query: inferred parameter at absolute ordinal %d is outside [%d,%d): %w",
			absolute, s.paramBase, s.paramBase+s.params, ErrParameterType,
		)
	}
	local := absolute - s.paramBase
	if s.paramTypes == nil {
		s.paramTypes = make([]ParameterType, s.params)
	}
	existing := s.paramTypes[local]
	if existing != ParameterTypeUnspecified && existing != paramType &&
		!parameterTypesShareStringCategory(existing, paramType) {
		if position < 0 {
			position = s.ParameterTypePosition(local)
		}
		return &ParameterTypeConflictError{
			Pos: position, Parameter: local + 1,
			Existing: existing, Inferred: paramType,
		}
	}
	if existing == ParameterTypeUnspecified {
		s.paramTypes[local] = paramType
	}
	if local < len(s.paramTypeTargetDefaults) {
		// Every ordinary merge is a contextual constraint. Callers propagating
		// a target-list default mark it explicitly after this merge succeeds.
		s.paramTypeTargetDefaults[local] = false
	}
	if position >= 0 {
		if s.paramTypePositions == nil {
			s.paramTypePositions = make([]int, s.params)
		}
		encoded := position + 1
		if s.paramTypePositions[local] == 0 || encoded < s.paramTypePositions[local] {
			s.paramTypePositions[local] = encoded
		}
	}
	return nil
}

func (s *Statement) markParameterTypeTargetDefault(absolute int) {
	if s == nil || absolute < s.paramBase || absolute-s.paramBase >= s.params {
		return
	}
	local := absolute - s.paramBase
	if s.paramTypeTargetDefaults == nil {
		s.paramTypeTargetDefaults = make([]bool, s.params)
	}
	s.paramTypeTargetDefaults[local] = true
}

func parameterTypesShareStringCategory(left, right ParameterType) bool {
	return parameterTypeIsString(left) && parameterTypeIsString(right)
}

func parameterTypeIsString(paramType ParameterType) bool {
	switch paramType {
	case ParameterTypeText, ParameterTypeVarchar, ParameterTypeName, ParameterTypeBPChar:
		return true
	default:
		return false
	}
}

func parameterTypeForRepresentation(representation OutputRepresentation) ParameterType {
	switch representation {
	case OutputSQLBool:
		return ParameterTypeBool
	case OutputSQLText:
		return ParameterTypeText
	case OutputSQLVarchar:
		return ParameterTypeVarchar
	case OutputSQLName:
		return ParameterTypeName
	case OutputSQLBPChar:
		return ParameterTypeBPChar
	default:
		return ParameterTypeUnspecified
	}
}

// SQL returns the statement text as it was prepared.
func (s *Statement) SQL() string { return s.text }

// NumJoins returns the number of JOIN clauses. A statement with any of them
// must execute against [FromDatabase] or [FromFileDatabase], whose database
// snapshot resolves every table at one instant; a caller holding a single
// table can refuse it before it takes a snapshot it would only discard.
func (s *Statement) NumJoins() int {
	return s.catalogCapabilities(0).joins
}

// UsesGeneralizedRelationJoin reports whether this prepared statement executes
// JOINs through the relation-spool pipeline. Adapters use it to retain their
// existing storage-aware path for the legacy physical equi-join subset while
// supplying a coherent catalog directly to generalized relation operands.
// It is a single pointer test and allocates no feature state when false.
func (s *Statement) UsesGeneralizedRelationJoin() bool {
	if s == nil {
		return false
	}
	if s.distinctOn != nil {
		return s.distinctOn.input.UsesGeneralizedRelationJoin()
	}
	if s.extAgg != nil {
		return s.extAgg.input.UsesGeneralizedRelationJoin()
	}
	if window := s.window(); window != nil {
		return window.input.UsesGeneralizedRelationJoin()
	}
	if set := s.setSQL(); set != nil {
		return set.generalizedJoin
	}
	return s.relationJoin() != nil
}

// RequiresCatalog reports whether execution may read a table other than
// the driving one. JOIN and nested SELECT both require one coherent database
// snapshot; adapters use this to avoid constructing a single-table Source
// that execution would have to reject.
func (s *Statement) RequiresCatalog() bool {
	return s.catalogCapabilities(0).requires
}

// AppendSchema appends the statement's output schema to dst, one entry per
// SELECT column. It is [Query.AppendSchema] narrowed to the columns the caller
// can see: a HAVING clause may have added a hidden column, and a result schema
// that advertised it would be advertising a column [Cursor.Cell] refuses to
// return.
func (s *Statement) AppendSchema(dst []OutputColumn) []OutputColumn {
	if s.distinctOn != nil {
		inSchema := s.distinctOn.input.AppendSchema(nil)
		if len(inSchema) >= s.distinctOn.visibleCount {
			return append(dst, inSchema[:s.distinctOn.visibleCount]...)
		}
		for i, name := range s.names {
			dst = append(dst, OutputColumn{Header: name, Ordinal: uint32(i), Type: TypeAny})
		}
		return dst
	}
	if s.extAgg != nil {
		input := s.extAgg.input.AppendSchema(nil)
		for i, sp := range s.extAgg.specs[:s.extAgg.visibleCount] {
			col := OutputColumn{Type: TypeAny}
			if sp.agg == sqlast.AggNone && sp.inputCol >= 0 && sp.inputCol < len(input) {
				col = input[sp.inputCol]
			}
			col.Header, col.Ordinal = sp.header, uint32(i)
			switch sp.agg {
			case sqlast.AggCount:
				col.Reduction = ReductionCount
				col.Type = TypeNumber
			case sqlast.AggSum:
				col.Reduction = ReductionSum
				col.Type = TypeNumber
				col.Representation = aggregateRepresentation(false, sp.argType)
			case sqlast.AggAvg:
				col.Reduction = ReductionAvg
				col.Type = TypeNumber
				col.Representation = aggregateRepresentation(true, sp.argType)
			case sqlast.AggMin:
				col.Reduction = ReductionMin
				col.Representation = extremeRepresentation(sp.argType)
			case sqlast.AggMax:
				col.Reduction = ReductionMax
				col.Representation = extremeRepresentation(sp.argType)
			case sqlast.AggStringAgg:
				col.Type = TypeString
				col.Representation = OutputSQLText
			case sqlast.AggBoolAnd, sqlast.AggBoolOr:
				col.Type = TypeBool
				col.Representation = OutputSQLBool
			}
			dst = append(dst, col)
		}
		return dst
	}
	if set := s.setSQL(); set != nil {
		return set.AppendSchema(dst)
	}
	if scalar := s.scalarStatement(); scalar != nil {
		start := len(dst)
		dst = scalar.appendSchema(dst, s.names)
		s.applyDirectRelationSchema(dst[start:])
		return dst
	}
	start := len(dst)
	dst = s.q.AppendSchema(dst)
	if len(dst)-start > s.outputs {
		dst = dst[:start+s.outputs]
	}
	if window := s.window(); window != nil {
		for i := range window.outputs {
			dst[start+i].Reduction = window.outputs[i].reduction
			dst[start+i].Type = window.outputs[i].valueType
			dst[start+i].Representation = window.outputs[i].representation
		}
	}
	s.applyDirectRelationSchema(dst[start:])
	return dst
}

// applyDirectRelationSchema preserves a typed child's SQL boundary through a
// derived-table or CTE identity projection. Execution already preserves the
// native Cell kind in the ordinal relation spool; this cold metadata overlay
// keeps RowDescription and transport encoding aligned with those cells. The
// child schema lives on the existing relation-only sidecars, so ordinary
// Statements gain neither storage nor hot-path branches.
func (s *Statement) applyDirectRelationSchema(outputs []OutputColumn) {
	if s == nil || len(outputs) == 0 || !s.hasRelationBinding() ||
		s.tree == nil {
		return
	}
	output := 0
	for column := range s.tree.Columns {
		if output >= len(outputs) {
			return
		}
		projected := &s.tree.Columns[column]
		path := projected.Path
		if projected.Scalar != nil && projected.Scalar.Kind == sqlast.ScalarPath {
			path = projected.Scalar.Path
		} else if projected.Scalar != nil {
			path = nil
		}
		if projected.Window != nil || projected.Agg != sqlast.AggNone || path == nil {
			output++
			continue
		}
		binding := s.relationBindingForSource(path.Source)
		if len(path.Segments) == 0 {
			for ordinal := range binding.names {
				if output >= len(outputs) {
					return
				}
				outputs[output].applyDirectRelationSchema(binding.schema, ordinal)
				output++
			}
			continue
		}
		if len(path.Segments) == 1 {
			ordinal, err := s.resolveRelationColumnAt(
				path.Source, path.Segments[0].Key,
			)
			if err == nil {
				outputs[output].applyDirectRelationSchema(binding.schema, ordinal-binding.offset)
			}
		}
		output++
	}
}

func (output *OutputColumn) applyDirectRelationSchema(
	schema []OutputColumn,
	ordinal int,
) {
	if output == nil || ordinal < 0 || ordinal >= len(schema) {
		return
	}
	if schema[ordinal].IsTimestamp {
		output.IsTimestamp = true
		output.TimestampKind = schema[ordinal].TimestampKind
		if output.TimestampKind == sqlast.TimestampTypeNone {
			output.TimestampKind = sqlast.TimestampTypeWithTZ
		}
	}
	if schema[ordinal].Representation == OutputJSON {
		return
	}
	output.Type = schema[ordinal].Type
	output.Representation = schema[ordinal].Representation
}

// ResolveTimestampKinds returns a per-output-column TimestampTypeKind slice
// aligned with Columns() / AppendSchema() distinguishing TIMESTAMP WITHOUT
// TIME ZONE from TIMESTAMPTZ across expressions, base tables, derived tables,
// and CTEs. Returns nil when no output column is a timestamp.
type tsMemoEntry struct {
	stmt *Statement
	cols []sqlast.TimestampTypeKind
}

func (s *Statement) ResolveTimestampKinds(
	tableTimestampKind func(tableName, jsonPtr string) sqlast.TimestampTypeKind,
) []sqlast.TimestampTypeKind {
	if s == nil {
		return nil
	}
	var memoBuf [8]tsMemoEntry
	memo := memoBuf[:0]
	return s.resolveTimestampKindsMemo(tableTimestampKind, &memo)
}

func mergeTimestampTypeKind(a, b sqlast.TimestampTypeKind) sqlast.TimestampTypeKind {
	if a == sqlast.TimestampTypeWithTZ || b == sqlast.TimestampTypeWithTZ {
		return sqlast.TimestampTypeWithTZ
	}
	if a != sqlast.TimestampTypeNone {
		return a
	}
	return b
}

type tsBindingEntry struct {
	cols   []sqlast.TimestampTypeKind
	source int
}

type tsKindResolver struct {
	stmt               *Statement
	tableTimestampKind func(tableName, jsonPtr string) sqlast.TimestampTypeKind
	memo               *[]tsMemoEntry
	cols               []sqlast.TimestampTypeKind
	schemaLen          int
	bindingBuf         [4]tsBindingEntry
	bindings           []tsBindingEntry
	ptrBuf             []byte
}

func (r *tsKindResolver) mark(idx int, kind sqlast.TimestampTypeKind) {
	if idx < 0 || idx >= r.schemaLen || kind == sqlast.TimestampTypeNone {
		return
	}
	if r.cols == nil {
		r.cols = make([]sqlast.TimestampTypeKind, r.schemaLen)
	}
	r.cols[idx] = mergeTimestampTypeKind(r.cols[idx], kind)
}

func childStmtForSource(st *Statement, source int) *Statement {
	if st == nil {
		return nil
	}
	if join := st.relationJoin(); join != nil && source >= 0 && source < len(join.operands) {
		op := &join.operands[source]
		if op.cte != nil && op.cte.def != nil && op.cte.def.stmt != nil {
			return op.cte.def.stmt
		}
		return op.stmt
	}
	if source == 0 {
		if ref := st.cteReference(); ref != nil && ref.def != nil && ref.def.stmt != nil {
			return ref.def.stmt
		}
		if d := st.derived(); d != nil && d.stmt != nil {
			return d.stmt
		}
	}
	return nil
}

// bindingCols resolves bound CTE / derived-table sources without falling
// through to any shadowed catalog table of the same name.
func (r *tsKindResolver) bindingCols(source int) (relationBinding, []sqlast.TimestampTypeKind, bool) {
	if !r.stmt.hasRelationBinding() {
		return relationBinding{}, nil, false
	}
	binding := r.stmt.relationBindingForSource(source)
	if len(binding.names) == 0 {
		return relationBinding{}, nil, false
	}
	for i := range r.bindings {
		if r.bindings[i].source == source {
			return binding, r.bindings[i].cols, true
		}
	}
	var resolved []sqlast.TimestampTypeKind
	if child := childStmtForSource(r.stmt, source); child != nil {
		resolved = child.resolveTimestampKindsMemo(r.tableTimestampKind, r.memo)
	}
	copied := false
	for i := range binding.schema {
		if !binding.schema[i].IsTimestamp {
			continue
		}
		k := binding.schema[i].TimestampKind
		if k == sqlast.TimestampTypeNone {
			k = sqlast.TimestampTypeWithTZ
		}
		if resolved == nil {
			resolved = make([]sqlast.TimestampTypeKind, len(binding.schema))
			copied = true
		} else if i >= len(resolved) {
			grown := make([]sqlast.TimestampTypeKind, len(binding.schema))
			copy(grown, resolved)
			resolved = grown
			copied = true
		} else if resolved[i] == sqlast.TimestampTypeNone && !copied {
			resolved = append([]sqlast.TimestampTypeKind(nil), resolved...)
			copied = true
		}
		if i < len(resolved) {
			resolved[i] = mergeTimestampTypeKind(resolved[i], k)
		}
	}
	r.bindings = append(r.bindings, tsBindingEntry{cols: resolved, source: source})
	return binding, resolved, true
}

func (r *tsKindResolver) tableKind(table string, path *sqlast.PathExpr) sqlast.TimestampTypeKind {
	r.ptrBuf = path.AppendPointer(r.ptrBuf[:0])
	return r.tableTimestampKind(table, string(r.ptrBuf))
}

func (r *tsKindResolver) docFieldKind(child *Statement, path *sqlast.PathExpr) sqlast.TimestampTypeKind {
	cur := child
	for depth := 0; depth < 64 && cur != nil && cur.tree != nil; depth++ {
		if len(cur.tree.Columns) != 1 {
			return sqlast.TimestampTypeNone
		}
		col := &cur.tree.Columns[0]
		if col.Scalar != nil || col.Window != nil || col.Agg != sqlast.AggNone || col.Path == nil || len(col.Path.Segments) != 0 {
			return sqlast.TimestampTypeNone
		}
		srcIdx := col.Path.Source
		if cur.hasRelationBinding() {
			b := cur.relationBindingForSource(srcIdx)
			if len(b.names) == 1 && (b.names[0] == "*" || b.names[0] == "$doc") {
				cur = childStmtForSource(cur, srcIdx)
				continue
			}
			return sqlast.TimestampTypeNone
		}
		if r.tableTimestampKind == nil || srcIdx < 0 || srcIdx >= len(cur.tree.From) {
			return sqlast.TimestampTypeNone
		}
		return r.tableKind(cur.tree.From[srcIdx].Name, path)
	}
	return sqlast.TimestampTypeNone
}

func (r *tsKindResolver) pathKind(path *sqlast.PathExpr) sqlast.TimestampTypeKind {
	if path == nil || len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return sqlast.TimestampTypeNone
	}
	if binding, resolved, isBound := r.bindingCols(path.Source); isBound {
		ordinal, err := r.stmt.resolveRelationColumnAt(path.Source, path.Segments[0].Key)
		if err != nil {
			return sqlast.TimestampTypeNone
		}
		localIdx := ordinal - binding.offset
		if localIdx >= 0 && localIdx < len(resolved) && resolved[localIdx] != sqlast.TimestampTypeNone {
			return resolved[localIdx]
		}
		if len(binding.names) == 1 && (binding.names[0] == "*" || binding.names[0] == "$doc") &&
			path.Segments[0].Key != binding.names[0] {
			if child := childStmtForSource(r.stmt, path.Source); child != nil {
				return r.docFieldKind(child, path)
			}
		}
		return sqlast.TimestampTypeNone
	}
	if r.tableTimestampKind == nil || path.Source < 0 || path.Source >= len(r.stmt.tree.From) {
		return sqlast.TimestampTypeNone
	}
	return r.tableKind(r.stmt.tree.From[path.Source].Name, path)
}

func (r *tsKindResolver) exprKind(expr *sqlast.ScalarExpr) sqlast.TimestampTypeKind {
	if expr == nil {
		return sqlast.TimestampTypeNone
	}
	switch expr.Kind {
	case sqlast.ScalarPath:
		return r.pathKind(expr.Path)
	case sqlast.ScalarAggregate:
		if expr.Agg == sqlast.AggMin || expr.Agg == sqlast.AggMax {
			return r.pathKind(expr.Path)
		}
		return sqlast.TimestampTypeNone
	case sqlast.ScalarCast:
		return expr.CastHint.TimestampTypeKind()
	case sqlast.ScalarFunc:
		if expr.Value.Text == "date_trunc" {
			if len(expr.Whens) >= 2 {
				if k := r.exprKind(expr.Whens[1].Result); k != sqlast.TimestampTypeNone {
					return k
				}
			}
			return sqlast.TimestampTypeWithTZ
		}
		return timestampReturningFuncKind(expr.Value.Text)
	case sqlast.ScalarBinary:
		switch expr.Op {
		case sqlast.ScalarAdd, sqlast.ScalarCoalesce, sqlast.ScalarGreatest, sqlast.ScalarLeast, sqlast.ScalarNullIf:
			return mergeTimestampTypeKind(r.exprKind(expr.Left), r.exprKind(expr.Right))
		case sqlast.ScalarSubtract:
			leftKind := r.exprKind(expr.Left)
			if leftKind != sqlast.TimestampTypeNone && r.exprKind(expr.Right) == sqlast.TimestampTypeNone {
				return leftKind
			}
			return sqlast.TimestampTypeNone
		}
	case sqlast.ScalarCase:
		res := sqlast.TimestampTypeNone
		for i := range expr.Whens {
			res = mergeTimestampTypeKind(res, r.exprKind(expr.Whens[i].Result))
		}
		return mergeTimestampTypeKind(res, r.exprKind(expr.Else))
	}
	return sqlast.TimestampTypeNone
}

func (s *Statement) resolveTimestampKindsMemo(
	tableTimestampKind func(tableName, jsonPtr string) sqlast.TimestampTypeKind,
	memo *[]tsMemoEntry,
) []sqlast.TimestampTypeKind {
	if s == nil {
		return nil
	}
	for i := range *memo {
		if (*memo)[i].stmt == s {
			return (*memo)[i].cols
		}
	}
	// Mark in-progress to guard against accidental cycles.
	memoIdx := len(*memo)
	*memo = append(*memo, tsMemoEntry{stmt: s})
	if s.distinctOn != nil {
		inner := s.distinctOn.input.resolveTimestampKindsMemo(tableTimestampKind, memo)
		if inner == nil {
			return nil
		}
		if len(inner) > s.distinctOn.visibleCount {
			inner = inner[:s.distinctOn.visibleCount]
		}
		(*memo)[memoIdx].cols = inner
		return inner
	}
	schema := s.AppendSchema(nil)
	if len(schema) == 0 {
		return nil
	}
	r := tsKindResolver{
		stmt:               s,
		tableTimestampKind: tableTimestampKind,
		memo:               memo,
		schemaLen:          len(schema),
	}
	r.bindings = r.bindingBuf[:0]
	for i := range schema {
		if schema[i].IsTimestamp {
			k := schema[i].TimestampKind
			if k == sqlast.TimestampTypeNone {
				k = sqlast.TimestampTypeWithTZ
			}
			r.mark(i, k)
		}
		// A MIN or MAX (grouped or windowed) over a timestamp keeps its type.
		switch schema[i].Representation {
		case OutputSQLTimestamp:
			r.mark(i, sqlast.TimestampTypeNoTZ)
		case OutputSQLTimestampTZ:
			r.mark(i, sqlast.TimestampTypeWithTZ)
		}
	}
	if s.tree == nil || s.setSQL() != nil || s.extAgg != nil {
		(*memo)[memoIdx].cols = r.cols
		return r.cols
	}
	output := 0
	for i := range s.tree.Columns {
		if output >= len(schema) {
			break
		}
		col := &s.tree.Columns[i]
		if col.Scalar != nil {
			r.mark(output, r.exprKind(col.Scalar))
			output++
			continue
		}
		if col.Window != nil || col.Path == nil {
			output++
			continue
		}
		if len(col.Path.Segments) == 0 {
			if binding, resolved, isBound := r.bindingCols(col.Path.Source); isBound {
				for ord := range binding.names {
					if output >= len(schema) {
						break
					}
					if ord < len(resolved) {
						r.mark(output, resolved[ord])
					}
					output++
				}
			} else {
				output++
			}
			continue
		}
		if col.Agg == sqlast.AggNone || col.Agg == sqlast.AggMin || col.Agg == sqlast.AggMax {
			r.mark(output, r.pathKind(col.Path))
		}
		output++
	}
	(*memo)[memoIdx].cols = r.cols
	return r.cols
}
