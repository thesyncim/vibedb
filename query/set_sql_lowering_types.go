package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
)

type setSQLResolvedKind uint8

const (
	setSQLUnknownType setSQLResolvedKind = iota
	setSQLBoolType
	setSQLTextType
	setSQLNumberType
	// setSQLDatetimeType is a declared date/time or interval column (a MIN
	// or MAX over one). Its representation names the exact type; branches
	// of different date/time types have no common type here.
	setSQLDatetimeType
	setSQLDynamicType
	setSQLConflictingType
)

type setSQLUnknownMask uint8

const (
	setSQLUnknownNull setSQLUnknownMask = 1 << iota
	setSQLUnknownText
	setSQLUnknownParameter
)

// setSQLResolvedColumn carries semantic type information that OutputColumn
// cannot express. In particular, an unadorned string literal and a parameter
// have PostgreSQL's pseudo-type unknown, while an ordinary JSON string cell is
// concrete text. active records whether a SQL representation participated in
// this subtree; only then do we opt the otherwise-legacy JSON set into SQL
// coercion and transport metadata.
type setSQLResolvedColumn struct {
	kind           setSQLResolvedKind
	unknown        setSQLUnknownMask
	representation OutputRepresentation
	active         bool
}

func setSQLValuesConflictPosition(
	expr *sqlast.SetExpr,
	column int,
	parameterTypes []ParameterType,
	rootArgBase int,
) int {
	if expr == nil || expr.Values == nil {
		return 0
	}
	first := setSQLUnknownType
	for row := range expr.Values.Rows {
		if column < 0 || column >= len(expr.Values.Rows[row].Values) {
			continue
		}
		value := expr.Values.Rows[row].Values[column]
		candidate := resolveSetSQLValue(value, parameterTypes, rootArgBase)
		if candidate.kind == setSQLUnknownType {
			continue
		}
		if first == setSQLUnknownType {
			first = candidate.kind
			continue
		}
		if candidate.kind != first {
			return value.Pos
		}
	}
	return expr.Pos
}

func resolveSetSQLSelect(
	tree *sqlast.SelectStmt,
	schema []OutputColumn,
	parameterTypes []ParameterType,
	rootArgBase int,
) []setSQLResolvedColumn {
	resolved := resolveSetSQLConcreteSchema(schema)
	if tree == nil || len(tree.Columns) != len(resolved) {
		return resolved
	}
	for column := range tree.Columns {
		expr := tree.Columns[column].Scalar
		if expr == nil {
			continue
		}
		switch expr.Kind {
		case sqlast.ScalarNull:
			resolved[column] = setSQLResolvedColumn{
				kind: setSQLUnknownType, unknown: setSQLUnknownNull,
			}
		case sqlast.ScalarLiteral:
			switch expr.Value.Kind {
			case sqlast.OperandString:
				resolved[column] = setSQLResolvedColumn{
					kind: setSQLUnknownType, unknown: setSQLUnknownText,
				}
			case sqlast.OperandParam:
				absolute := rootArgBase + tree.ParamBase + expr.Value.Ordinal
				resolved[column] = resolveSetSQLParameter(
					parameterTypeAt(parameterTypes, absolute),
				)
			}
		}
	}
	return resolved
}

func resolveSetSQLConcreteSchema(schema []OutputColumn) []setSQLResolvedColumn {
	resolved := make([]setSQLResolvedColumn, len(schema))
	for column := range schema {
		resolved[column] = resolveSetSQLConcreteColumn(schema[column])
	}
	return resolved
}

func resolveSetSQLConcreteColumn(column OutputColumn) setSQLResolvedColumn {
	if column.Representation != OutputJSON {
		kind, ok := setSQLKindForRepresentation(column.Representation)
		if !ok {
			return setSQLResolvedColumn{kind: setSQLDynamicType, active: true}
		}
		return setSQLResolvedColumn{
			kind: kind, representation: column.Representation, active: true,
		}
	}
	switch column.Type {
	case TypeNull:
		return setSQLResolvedColumn{
			kind: setSQLUnknownType, unknown: setSQLUnknownNull,
		}
	case TypeBool:
		return setSQLResolvedColumn{
			kind: setSQLBoolType, representation: OutputSQLBool,
		}
	case TypeString:
		return setSQLResolvedColumn{
			kind: setSQLTextType, representation: OutputSQLText,
		}
	case TypeNumber:
		return setSQLResolvedColumn{
			kind: setSQLNumberType, representation: OutputSQLNumber,
		}
	default:
		return setSQLResolvedColumn{kind: setSQLDynamicType}
	}
}

func resolveSetSQLValues(
	expr *sqlast.SetExpr,
	parameterTypes []ParameterType,
	rootArgBase int,
	preserveDocumentUnknown bool,
) []setSQLResolvedColumn {
	if expr == nil || expr.Values == nil || expr.Columns <= 0 {
		return nil
	}
	resolved := make([]setSQLResolvedColumn, expr.Columns)
	for column := range resolved {
		state := setSQLResolvedColumn{kind: setSQLUnknownType}
		numeric := true
		for row := range expr.Values.Rows {
			value := expr.Values.Rows[row].Values[column]
			candidate := resolveSetSQLValue(
				value, parameterTypes, rootArgBase,
			)
			numeric = numeric && (candidate.kind == setSQLDynamicType || candidate.kind == setSQLNumberType ||
				candidate.unknown == setSQLUnknownNull)
			state = mergeSetSQLColumns(state, candidate)
		}
		// A parameter of another declared type, such as int4, has a value of
		// that type already. Beside numbers and NULLs it needs no conversion.
		if state.kind == setSQLDynamicType && numeric {
			state.active = false
		}
		// VALUES resolves its own column before it becomes a set operand. Even a
		// single all-unknown row therefore has type text at the outer UNION.
		if state.kind == setSQLUnknownType && !preserveDocumentUnknown {
			state.kind = setSQLTextType
			state.representation = OutputSQLText
			state.active = true
		}
		resolved[column] = state
	}
	return resolved
}

func resolveSetSQLValue(
	value sqlast.SetValue,
	parameterTypes []ParameterType,
	rootArgBase int,
) setSQLResolvedColumn {
	if value.Null {
		return setSQLResolvedColumn{
			kind: setSQLUnknownType, unknown: setSQLUnknownNull,
		}
	}
	if value.TypedConstant {
		kind := setSQLConflictingType
		switch value.Cast {
		case sqlast.ScalarCastText:
			kind = setSQLTextType
		case sqlast.ScalarCastBoolean:
			kind = setSQLBoolType
		}
		representation, _ := setSQLRepresentationForKind(kind)
		return setSQLResolvedColumn{
			kind: kind, representation: representation, active: true,
		}
	}
	switch value.Operand.Kind {
	case sqlast.OperandString:
		return setSQLResolvedColumn{
			kind: setSQLUnknownType, unknown: setSQLUnknownText,
		}
	case sqlast.OperandParam:
		return resolveSetSQLParameter(parameterTypeAt(
			parameterTypes, rootArgBase+value.Operand.Ordinal,
		))
	case sqlast.OperandBool:
		return setSQLResolvedColumn{
			kind: setSQLBoolType, representation: OutputSQLBool,
		}
	case sqlast.OperandNumber:
		return setSQLResolvedColumn{
			kind: setSQLNumberType, representation: OutputSQLNumber,
		}
	default:
		return setSQLResolvedColumn{kind: setSQLDynamicType}
	}
}

func parameterTypeAt(parameterTypes []ParameterType, absolute int) ParameterType {
	if absolute < 0 || absolute >= len(parameterTypes) {
		return ParameterTypeUnspecified
	}
	return parameterTypes[absolute]
}

func resolveSetSQLParameter(parameterType ParameterType) setSQLResolvedColumn {
	column := setSQLResolvedColumn{
		kind: setSQLUnknownType, unknown: setSQLUnknownParameter,
	}
	switch parameterType {
	case ParameterTypeBool:
		column.kind, column.representation, column.active =
			setSQLBoolType, OutputSQLBool, true
	case ParameterTypeText, ParameterTypeVarchar,
		ParameterTypeName, ParameterTypeBPChar:
		column.kind, column.representation, column.active =
			setSQLTextType, parameterTypeOutputRepresentation(parameterType), true
	case ParameterTypeInt2, ParameterTypeInt4, ParameterTypeInt8, ParameterTypeOther:
		column.kind, column.active = setSQLDynamicType, true
	}
	return column
}

func mergeSetSQLColumns(left, right setSQLResolvedColumn) setSQLResolvedColumn {
	result := setSQLResolvedColumn{
		kind:    mergeSetSQLKinds(left.kind, right.kind),
		unknown: left.unknown | right.unknown,
		active:  left.active || right.active,
	}
	switch {
	case result.kind == setSQLUnknownType:
		return result
	case result.kind == setSQLConflictingType || result.kind == setSQLDynamicType:
		return result
	case left.kind == setSQLUnknownType:
		result.representation = right.representation
	case right.kind == setSQLUnknownType:
		result.representation = left.representation
	case result.kind == setSQLTextType:
		result.representation = mergeSetSQLStringRepresentations(
			left.representation, right.representation,
		)
	case result.kind == setSQLDatetimeType && left.representation != right.representation:
		result.kind = setSQLConflictingType
	default:
		result.representation = left.representation
		if result.representation == OutputJSON {
			result.representation = right.representation
		}
	}
	return result
}

func mergeSetSQLStringRepresentations(
	left, right OutputRepresentation,
) OutputRepresentation {
	if left == OutputJSON {
		return right
	}
	if right == OutputJSON || left == right {
		return left
	}
	// select_common_type keeps its first candidate unless the candidate can be
	// coerced implicitly to the new type and the reverse direction is not
	// implicit. In PostgreSQL 18's string category that sole asymmetry is
	// varchar/bpchar -> name; all text edges and the remaining character edges
	// are bidirectional, so authored order wins.
	if right == OutputSQLName &&
		(left == OutputSQLVarchar || left == OutputSQLBPChar) {
		return right
	}
	return left
}

func mergeSetSQLKinds(left, right setSQLResolvedKind) setSQLResolvedKind {
	if left == setSQLConflictingType || right == setSQLConflictingType {
		return setSQLConflictingType
	}
	if left == setSQLDynamicType || right == setSQLDynamicType {
		return setSQLDynamicType
	}
	if left == setSQLUnknownType {
		return right
	}
	if right == setSQLUnknownType || left == right {
		return left
	}
	return setSQLConflictingType
}

func canWidenDynamicSetSQL(left, right setSQLResolvedColumn) bool {
	leftDynamic := left.kind == setSQLDynamicType && !left.active
	rightDynamic := right.kind == setSQLDynamicType && !right.active
	if !leftDynamic && !rightDynamic {
		return false
	}
	if left.kind == setSQLConflictingType || right.kind == setSQLConflictingType {
		return false
	}
	if left.kind == setSQLDynamicType && left.active ||
		right.kind == setSQLDynamicType && right.active {
		return false
	}
	if left.active && left.unknown&setSQLUnknownParameter != 0 ||
		right.active && right.unknown&setSQLUnknownParameter != 0 {
		return false
	}
	return true
}

func (r *statementSetSQL) resolveSetSQLBinary(
	left, right setSQLLowered,
	operation sqlast.SetOperation,
	position int,
) ([]setSQLResolvedColumn, error) {
	if len(left.resolved) != len(right.resolved) {
		return nil, &SetSQLArityError{
			Left: len(left.resolved), Right: len(right.resolved), Pos: position,
		}
	}
	resolved := make([]setSQLResolvedColumn, len(left.resolved))
	for column := range resolved {
		leftColumn, rightColumn := left.resolved[column], right.resolved[column]
		result := mergeSetSQLColumns(leftColumn, rightColumn)
		// A binary node whose direct inputs are both unknown finalizes to text.
		if leftColumn.kind == setSQLUnknownType && rightColumn.kind == setSQLUnknownType &&
			!r.preserveDocumentUnknown {
			result.kind = setSQLTextType
			result.representation = OutputSQLText
			result.active = true
		}
		if !result.active {
			resolved[column] = result
			continue
		}
		if result.kind == setSQLDynamicType && canWidenDynamicSetSQL(leftColumn, rightColumn) {
			result.representation = OutputJSON
			result.active = false
			left.schema[column].Type = TypeAny
			left.schema[column].Representation = OutputJSON
			resolved[column] = result
			continue
		}
		if result.kind == setSQLConflictingType || result.kind == setSQLDynamicType {
			position = r.setSQLSourceColumnPosition(right, column, position)
			return nil, setSQLCommonTypeError(
				operation, position,
				setSQLValueTypeForKind(leftColumn.kind),
				setSQLValueTypeForKind(rightColumn.kind),
			)
		}
		target, ok := setSQLRepresentationForColumn(result)
		if !ok {
			return nil, setSQLCommonTypeError(
				operation, position,
				setSQLValueTypeForKind(leftColumn.kind),
				setSQLValueTypeForKind(rightColumn.kind),
			)
		}
		if result.kind == setSQLDatetimeType &&
			result.unknown&(setSQLUnknownText|setSQLUnknownParameter) != 0 {
			// Date/time typinput of an untyped branch is outside this
			// common-type slice; refuse rather than mislabel the cells.
			return nil, setSQLCommonTypeError(
				operation, position, TypeString, TypeAny,
			)
		}
		if target == OutputSQLNumber &&
			result.unknown&(setSQLUnknownText|setSQLUnknownParameter) != 0 {
			// Numeric typinput is outside this bounded BOOL/TEXT common-type
			// slice. Preserve the previous explicit mismatch instead of silently
			// publishing SQL-number metadata over unconverted cells.
			return nil, setSQLCommonTypeError(
				operation, position, TypeNumber, TypeString,
			)
		}
		if err := r.applySetSQLTarget(
			left.sourceStart, left.sourceEnd, column, target, position,
		); err != nil {
			return nil, err
		}
		if err := r.applySetSQLTarget(
			right.sourceStart, right.sourceEnd, column, target, position,
		); err != nil {
			return nil, err
		}
		valueType := setSQLValueTypeForKind(result.kind)
		left.schema[column].Type = valueType
		left.schema[column].Representation = target
		resolved[column] = result
	}
	return resolved, nil
}

func setSQLSelectOutputPosition(tree *sqlast.SelectStmt, column int, paramOnly bool) int {
	if tree == nil || column < 0 || column >= len(tree.Columns) {
		return 0
	}
	output := &tree.Columns[column]
	expr := output.Scalar
	if expr == nil {
		return output.Pos
	}
	if expr.Kind == sqlast.ScalarCast && expr.TypedConstant {
		return expr.TargetPos
	}
	if expr.Kind == sqlast.ScalarLiteral && (!paramOnly || expr.Value.Kind == sqlast.OperandParam) {
		return expr.Value.Pos
	}
	return expr.Pos
}

func (r *statementSetSQL) setSQLSourceColumnPosition(
	source setSQLLowered,
	column int,
	fallback int,
) int {
	if r == nil || source.sourceStart < 0 || source.sourceStart >= source.sourceEnd ||
		source.sourceStart >= len(r.sourceOrder) {
		return fallback
	}
	entry := r.sourceOrder[source.sourceStart]
	switch entry.kind {
	case setSQLSelectSource:
		if entry.index >= 0 && entry.index < len(r.leaves) {
			tree := r.leaves[entry.index].tree
			if tree != nil && column >= 0 && column < len(tree.Columns) {
				return setSQLSelectOutputPosition(tree, column, true)
			}
		}
	case setSQLValuesSource:
		// PostgreSQL's set-operation transform has no expression location for a
		// VALUES RTE, so ErrorResponse deliberately omits P.
		return -1
	case setSQLGroupSource:
		if entry.index >= 0 && entry.index < len(r.groups) {
			group := r.groups[entry.index].runner
			if group != nil {
				return group.setSQLSourceColumnPosition(setSQLLowered{
					sourceStart: 0, sourceEnd: len(group.sourceOrder),
				}, column, fallback)
			}
		}
	}
	return fallback
}

func setSQLKindForRepresentation(
	representation OutputRepresentation,
) (setSQLResolvedKind, bool) {
	switch representation {
	case OutputSQLBool:
		return setSQLBoolType, true
	case OutputSQLText, OutputSQLVarchar, OutputSQLName, OutputSQLBPChar:
		return setSQLTextType, true
	case OutputSQLNumber, OutputSQLInt2, OutputSQLInt4, OutputSQLInt8, OutputSQLNumeric, OutputSQLFloat8:
		return setSQLNumberType, true
	case OutputSQLTimestamp, OutputSQLTimestampTZ, OutputSQLDate,
		OutputSQLTime, OutputSQLTimeTZ, OutputSQLInterval:
		return setSQLDatetimeType, true
	default:
		return setSQLDynamicType, false
	}
}

func setSQLRepresentationForColumn(
	column setSQLResolvedColumn,
) (OutputRepresentation, bool) {
	if column.representation != OutputJSON {
		kind, ok := setSQLKindForRepresentation(column.representation)
		// A set column's exact numeric type is the common type of every
		// branch; this resolver tracks only the category, so a number
		// publishes the numeric category rather than one branch's width.
		if ok && kind == column.kind && kind != setSQLNumberType {
			return column.representation, true
		}
	}
	return setSQLRepresentationForKind(column.kind)
}

func setSQLRepresentationForKind(
	kind setSQLResolvedKind,
) (OutputRepresentation, bool) {
	switch kind {
	case setSQLBoolType:
		return OutputSQLBool, true
	case setSQLTextType:
		return OutputSQLText, true
	case setSQLNumberType:
		return OutputSQLNumber, true
	default:
		return OutputJSON, false
	}
}

func setSQLValueTypeForKind(kind setSQLResolvedKind) ValueType {
	switch kind {
	case setSQLBoolType:
		return TypeBool
	case setSQLTextType:
		return TypeString
	case setSQLNumberType:
		return TypeNumber
	case setSQLDatetimeType:
		return TypeString
	case setSQLUnknownType:
		return TypeNull
	default:
		return TypeAny
	}
}

func (r *statementSetSQL) applySetSQLTarget(
	start, end, column int,
	target OutputRepresentation,
	position int,
) error {
	if start < 0 || end < start || end > len(r.sourceOrder) {
		return fmt.Errorf("query: invalid set common-type source range [%d,%d): %w",
			start, end, ErrSetTreePlan)
	}
	for source := start; source < end; source++ {
		entry := &r.sourceOrder[source]
		if column < 0 || column >= len(entry.resolved) {
			return fmt.Errorf("query: set common-type column %d is outside source %d: %w",
				column, source, ErrSetTreePlan)
		}
		unknown := entry.resolved[column].unknown
		if unknown == 0 || unknown == setSQLUnknownNull {
			continue
		}
		switch entry.kind {
		case setSQLSelectSource:
			if err := r.applySetSQLSelectTarget(source, column, target, position); err != nil {
				return err
			}
		case setSQLValuesSource:
			value := &r.values[entry.index]
			if err := value.runner.applySetCommonColumn(value.expr, column, target); err != nil {
				return err
			}
			if err := r.markSetSQLValuesParams(value.expr, column, target); err != nil {
				return err
			}
		case setSQLGroupSource:
			group := r.groups[entry.index].runner
			if err := group.applySetOutputTarget(column, target, position); err != nil {
				return err
			}
			if err := r.copySetSQLGroupParams(entry.index, position); err != nil {
				return err
			}
		default:
			return fmt.Errorf("query: invalid set source kind %d: %w", entry.kind, ErrSetTreePlan)
		}
	}
	return nil
}

func (r *statementSetSQL) copySetSQLGroupParams(
	groupIndex int,
	position int,
) error {
	if groupIndex < 0 || groupIndex >= len(r.groups) ||
		r.groups[groupIndex].runner == nil {
		return fmt.Errorf("query: invalid grouped set parameter source %d: %w",
			groupIndex, ErrSetTreePlan)
	}
	group := r.groups[groupIndex].runner
	base := r.groups[groupIndex].expr.ParamBase - r.rangeBase
	for parameter := range group.paramTypes {
		if group.paramTypes[parameter] == OutputJSON {
			continue
		}
		parameterPosition := group.paramTypePosition(parameter)
		if parameterPosition < 0 {
			parameterPosition = position
		}
		if err := r.markSetSQLParam(
			base+parameter, group.paramTypes[parameter], parameterPosition,
		); err != nil {
			return err
		}
	}
	return nil
}

func validateUnknownStringBooleanCast(expr *sqlast.ScalarExpr, target OutputRepresentation) error {
	if target != OutputSQLBool {
		return nil
	}
	_, err := castScalarBoolean(expr.Value.Pos, statementScalarValue{
		value: scalar{kind: kindString, sval: expr.Value.Text},
	})
	return err
}

func (r *statementSetSQL) applySetSQLSelectTarget(
	source, column int,
	target OutputRepresentation,
	position int,
) error {
	entry := &r.sourceOrder[source]
	leaf := &r.leaves[entry.index]
	if leaf.tree == nil || column >= len(leaf.tree.Columns) {
		return fmt.Errorf("query: missing SELECT column for set common type: %w", ErrSetTreePlan)
	}
	expr := leaf.tree.Columns[column].Scalar
	if expr == nil {
		return fmt.Errorf("query: dynamic SELECT output cannot acquire a set common type: %w", ErrSetTreePlan)
	}
	coerce := false
	coercionPos := expr.Pos
	switch expr.Kind {
	case sqlast.ScalarNull:
		return nil
	case sqlast.ScalarLiteral:
		switch expr.Value.Kind {
		case sqlast.OperandString:
			coerce = true
			if err := validateUnknownStringBooleanCast(expr, target); err != nil {
				return err
			}
		case sqlast.OperandParam:
			coerce = true
			parameter := leaf.tree.ParamBase - r.rangeBase + expr.Value.Ordinal
			if err := r.markSetSQLParam(parameter, target, expr.Value.Pos); err != nil {
				return err
			}
		default:
			return nil
		}
	default:
		return nil
	}
	if !coerce {
		return nil
	}
	if len(entry.coercions) == 0 {
		entry.coercions = make([]setStatementColumnCoercion, len(entry.resolved))
	}
	coercion := &entry.coercions[column]
	if coercion.target != OutputJSON && coercion.target != target &&
		!(setSQLRepresentationIsString(coercion.target) &&
			setSQLRepresentationIsString(target)) {
		return setSQLCommonTypeError(
			sqlast.SetUnionDistinct, position,
			setSQLValueTypeForRepresentation(coercion.target),
			setSQLValueTypeForRepresentation(target),
		)
	}
	*coercion = setStatementColumnCoercion{target: target, pos: coercionPos}
	if r.descriptor != nil && source < len(r.descriptor.leaves) {
		r.descriptor.leaves[source].coercions = entry.coercions
	}
	return nil
}

func (r *statementSetSQL) markSetSQLValuesParams(
	expr *sqlast.SetExpr,
	column int,
	target OutputRepresentation,
) error {
	for row := range expr.Values.Rows {
		value := expr.Values.Rows[row].Values[column]
		if value.Null || value.TypedConstant || value.Operand.Kind != sqlast.OperandParam {
			continue
		}
		if err := r.markSetSQLParam(
			value.Operand.Ordinal-r.rangeBase, target, value.Pos,
		); err != nil {
			return err
		}
	}
	return nil
}

func (r *statementSetSQL) markSetSQLParam(
	parameter int,
	target OutputRepresentation,
	position int,
) error {
	if parameter < 0 || parameter >= r.params {
		return fmt.Errorf("query: inferred set parameter %d is outside %d parameters: %w",
			parameter, r.params, ErrSetTreePlan)
	}
	if r.paramTypes == nil {
		r.paramTypes = make([]OutputRepresentation, r.params)
	}
	previous := r.paramTypes[parameter]
	compatibleStrings := setSQLRepresentationIsString(previous) &&
		setSQLRepresentationIsString(target)
	if previous != OutputJSON && previous != target && !compatibleStrings {
		return &ScalarTypeError{
			Pos: position, Operation: "parameter common type",
			Left:  setSQLValueTypeForRepresentation(previous),
			Right: setSQLValueTypeForRepresentation(target),
		}
	}
	if previous == OutputJSON || compatibleStrings {
		r.paramTypes[parameter] = target
	}
	if position >= 0 {
		if len(r.paramTypePositions) == 0 {
			r.paramTypePositions = make([]int, r.params)
		}
		encoded := position + 1
		if r.paramTypePositions[parameter] == 0 ||
			encoded < r.paramTypePositions[parameter] {
			r.paramTypePositions[parameter] = encoded
		}
	}
	return nil
}

func setSQLValueTypeForRepresentation(representation OutputRepresentation) ValueType {
	kind, ok := setSQLKindForRepresentation(representation)
	if !ok {
		return TypeAny
	}
	return setSQLValueTypeForKind(kind)
}

func (r *statementSetSQL) applySetOutputTarget(
	column int,
	target OutputRepresentation,
	position int,
) error {
	if r == nil || column < 0 || column >= len(r.resolved) {
		return fmt.Errorf("query: invalid grouped set output %d: %w", column, ErrSetTreePlan)
	}
	resolvedTarget, ok := setSQLRepresentationForColumn(r.resolved[column])
	compatibleStrings := r.resolved[column].kind == setSQLTextType &&
		setSQLRepresentationIsString(resolvedTarget) &&
		setSQLRepresentationIsString(target)
	if r.resolved[column].kind != setSQLUnknownType &&
		(!ok || resolvedTarget != target) && !compatibleStrings {
		return &ScalarTypeError{
			Pos: position, Operation: "grouped set common type",
			Left:  setSQLValueTypeForKind(r.resolved[column].kind),
			Right: setSQLValueTypeForRepresentation(target),
		}
	}
	if err := r.applySetSQLTarget(0, len(r.sourceOrder), column, target, position); err != nil {
		return err
	}
	if r.resolved[column].kind == setSQLUnknownType {
		kind, targetOK := setSQLKindForRepresentation(target)
		if !targetOK {
			return fmt.Errorf("query: invalid grouped set target %d: %w", target, ErrSetTreePlan)
		}
		r.resolved[column].kind = kind
	}
	r.resolved[column].representation = target
	r.resolved[column].active = true
	if r.descriptor != nil && column < len(r.descriptor.schema) {
		r.descriptor.schema[column].Type = setSQLValueTypeForRepresentation(target)
		r.descriptor.schema[column].Representation = target
	}
	return nil
}

func setSQLRepresentationIsString(representation OutputRepresentation) bool {
	switch representation {
	case OutputSQLText, OutputSQLVarchar, OutputSQLName, OutputSQLBPChar:
		return true
	default:
		return false
	}
}

func (r *statementSetSQL) paramRepresentation(index int) OutputRepresentation {
	if r == nil || index < 0 || index >= len(r.paramTypes) {
		return OutputJSON
	}
	return r.paramTypes[index]
}

func (r *statementSetSQL) paramTypePosition(index int) int {
	if r == nil || index < 0 || index >= len(r.paramTypePositions) ||
		r.paramTypePositions[index] == 0 {
		return -1
	}
	return r.paramTypePositions[index] - 1
}

func setSQLCommonTypeError(
	operation sqlast.SetOperation,
	position int,
	left, right ValueType,
) error {
	if position < 0 {
		return &setSQLUnpositionedTypeError{
			operation: setSQLCommonTypeOperation(operation),
			left:      left, right: right,
		}
	}
	return &ScalarTypeError{
		Pos: position, Operation: setSQLCommonTypeOperation(operation),
		Left: left, Right: right,
	}
}

func setSQLCommonTypeOperation(operation sqlast.SetOperation) string {
	switch operation {
	case sqlast.SetUnionAll, sqlast.SetUnionDistinct:
		return "UNION common type"
	case sqlast.SetIntersectAll, sqlast.SetIntersectDistinct:
		return "INTERSECT common type"
	case sqlast.SetExceptAll, sqlast.SetExceptDistinct:
		return "EXCEPT common type"
	default:
		return "set-operation common type"
	}
}
