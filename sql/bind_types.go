package sql

// ColumnTypeFunc answers the declared static type of one column of a physical
// table, or SQLTypeUnknown when the table is schemaless or the column is not
// declared. pointer is the JSON Pointer of the column path ("/a").
type ColumnTypeFunc func(table, pointer string) SQLType

// BindColumnTypes annotates every path in a SELECT graph with its static SQL
// type: a physical column takes its declared type, and a derived table or CTE
// column takes the static type of the expression that produces it, so types
// propagate through any nesting. Correlated paths resolve against the
// enclosing statement that owns them. Paths that name nothing typed keep
// SQLTypeUnknown.
//
// Binding is part of catalog-aware analysis: the query compiler reads the
// annotations and resolves every operator from static types alone. It runs
// once per prepare over a freshly parsed tree, so it may write the tree.
//
// Binding also resolves min and max against their argument type, as
// PostgreSQL's function lookup does: an argument type with no min or max
// (boolean, uuid, bytea) is an [UndefinedAggregateError].
func BindColumnTypes(root *SelectStmt, column ColumnTypeFunc) error {
	if root == nil || column == nil {
		return nil
	}
	b := typeBinder{column: column}
	b.statement(root)
	return b.err
}

// UndefinedAggregateError is an aggregate called with an argument type it
// is not defined for: PostgreSQL's "function min(boolean) does not exist"
// (SQLSTATE 42883).
type UndefinedAggregateError struct {
	Name string // lower-case aggregate name
	Arg  SQLType
}

func (e *UndefinedAggregateError) Error() string {
	return "function " + e.Name + "(" + e.Arg.String() + ") does not exist"
}

// SQLState is undefined_function.
func (e *UndefinedAggregateError) SQLState() string { return "42883" }

// checkExtremes records the first min or max over a type without one.
func (b *typeBinder) checkExtremes(name string, arg SQLType) {
	if b.err == nil && !arg.HasExtremes() {
		b.err = &UndefinedAggregateError{Name: name, Arg: arg}
	}
}

func (b *typeBinder) checkAggregate(agg AggKind, p *PathExpr) {
	if p == nil {
		return
	}
	switch agg {
	case AggMin:
		b.checkExtremes("min", p.Type)
	case AggMax:
		b.checkExtremes("max", p.Type)
	}
}

// BindAssignmentTypes annotates the paths of UPDATE assignment values, which
// read the target table's current row.
func BindAssignmentTypes(table string, assignments []UpdateAssignment, column ColumnTypeFunc) {
	if column == nil || table == "" {
		return
	}
	b := typeBinder{column: column, fallbackTable: table}
	for i := range assignments {
		b.scalar(nil, assignments[i].Expr)
	}
}

// ColumnTypeResolver resolves a physical column directly from its parsed
// path. The segments are borrowed only for the duration of the call.
type ColumnTypeResolver interface {
	ResolveColumnType(table string, segments []Segment) SQLType
}

// BindColumnTypesWithResolver performs the same analysis as BindColumnTypes
// without constructing an owned pointer string for each catalog lookup.
func BindColumnTypesWithResolver(root *SelectStmt, resolver ColumnTypeResolver) error {
	if root == nil || resolver == nil {
		return nil
	}
	b := typeBinder{resolver: resolver}
	b.statement(root)
	return b.err
}

type typeBinder struct {
	resolver      ColumnTypeResolver
	first         *SelectStmt
	column        ColumnTypeFunc
	fallbackTable string
	err           error
	outer         []*SelectStmt
	seen          map[*SelectStmt]bool
	ctes          map[*SelectStmt]*CommonTableExpr
	outputs       map[*SelectStmt][]SQLType
	ptr           []byte
}

func (b *typeBinder) statement(s *SelectStmt) {
	if s == nil || s == b.first || b.seen[s] {
		return
	}
	// A single SELECT needs neither a visited map nor an outer scope.
	if b.first == nil {
		b.first = s
	} else {
		if b.seen == nil {
			b.seen = make(map[*SelectStmt]bool)
		}
		b.seen[s] = true
	}
	if s.With != nil {
		for i := range s.With.CTEs {
			cte := &s.With.CTEs[i]
			if cte.Query == nil {
				continue
			}
			if b.ctes == nil {
				b.ctes = make(map[*SelectStmt]*CommonTableExpr)
			}
			b.ctes[cte.Query] = cte
		}
		for i := range s.With.CTEs {
			b.statement(s.With.CTEs[i].Query)
		}
	}
	if s.Set != nil {
		b.setExpr(s.Set.Root)
		b.statement(s.Set.First)
		return
	}
	for i := range s.From {
		if s.From[i].Query == nil && s.From[i].Function == nil {
			continue
		}
		b.outer = append(b.outer, s)
		b.statement(s.From[i].Query)
		if fn := s.From[i].Function; fn != nil {
			for j := range fn.Args {
				b.scalar(s, fn.Args[j])
			}
		}
		b.outer = b.outer[:len(b.outer)-1]
	}
	for i := range s.From {
		if on := s.From[i].On; on != nil {
			b.predicate(s, on.Expr)
		}
	}
	b.predicate(s, s.Where)
	b.predicate(s, s.Having)
	for i := range s.Columns {
		col := &s.Columns[i]
		b.path(s, col.Path)
		b.checkAggregate(col.Agg, col.Path)
		b.scalar(s, col.Scalar)
		b.predicate(s, col.AggFilter)
		if w := col.Window; w != nil {
			b.path(s, w.Argument)
			b.scalar(s, w.ArgumentScalar)
			arg := ScalarType(w.ArgumentScalar)
			if w.Argument != nil {
				arg = w.Argument.Type
			}
			switch w.Kind {
			case WindowMin:
				b.checkExtremes("min", arg)
			case WindowMax:
				b.checkExtremes("max", arg)
			}
		}
	}
	for _, p := range s.GroupBy {
		b.path(s, p)
	}
	for i := range s.OrderBy {
		b.path(s, s.OrderBy[i].Path)
		b.scalar(s, s.OrderBy[i].Scalar)
	}
}

func (b *typeBinder) setExpr(e *SetExpr) {
	if e == nil {
		return
	}
	b.statement(e.Select)
	b.statement(e.First)
	if e.Table != nil {
		b.statement(e.Table.Ref.Query)
	}
	b.setExpr(e.Left)
	b.setExpr(e.Right)
	b.setExpr(e.Child)
}

func (b *typeBinder) subquery(owner, sub *SelectStmt) {
	if sub == nil {
		return
	}
	if owner != nil {
		b.outer = append(b.outer, owner)
		defer func() { b.outer = b.outer[:len(b.outer)-1] }()
	}
	b.statement(sub)
}

func (b *typeBinder) predicate(owner *SelectStmt, e *Expr) {
	if e == nil {
		return
	}
	b.subquery(owner, e.Subquery)
	b.path(owner, e.Path)
	b.checkAggregate(e.Agg, e.Path)
	b.path(owner, e.RightPath)
	b.scalar(owner, e.ScalarLeft)
	b.scalar(owner, e.ScalarRight)
	for _, kid := range e.Kids {
		b.predicate(owner, kid)
	}
}

func (b *typeBinder) scalar(owner *SelectStmt, e *ScalarExpr) {
	if e == nil {
		return
	}
	switch e.Kind {
	case ScalarPath:
		b.path(owner, e.Path)
	case ScalarAggregate:
		b.path(owner, e.Path)
		b.checkAggregate(e.Agg, e.Path)
	case ScalarSubquery:
		b.subquery(owner, e.Subquery())
		return
	case ScalarPredicate:
		b.predicate(owner, e.Predicate())
		return
	}
	b.scalar(owner, e.Left)
	b.scalar(owner, e.Right)
	b.scalar(owner, e.Else)
	for i := range e.Whens {
		b.predicate(owner, e.Whens[i].Predicate)
		b.scalar(owner, e.Whens[i].Match)
		b.scalar(owner, e.Whens[i].Result)
	}
}

// path annotates p, a path occurring in owner's scope.
func (b *typeBinder) path(owner *SelectStmt, p *PathExpr) {
	if p == nil || len(p.Segments) == 0 {
		return
	}
	if owner == nil {
		if b.fallbackTable != "" && len(p.Segments) == 1 && !p.Segments[0].IsIndex {
			b.ptr = p.AppendPointer(b.ptr[:0])
			p.Type = b.column(b.fallbackTable, string(b.ptr))
		}
		return
	}
	if c := owner.Correlation; c != nil {
		for i := range c.References {
			if c.References[i].Path != p {
				continue
			}
			p.Type = b.correlated(c, c.References[i].Binding)
			return
		}
	}
	p.Type = b.relationPath(owner, p.Source, p.Segments)
}

func (b *typeBinder) correlated(c *CorrelationSpec, binding int) SQLType {
	if binding < 0 || binding >= len(c.Bindings) {
		return SQLTypeUnknown
	}
	bind := c.Bindings[binding]
	idx := len(b.outer) - 1 - bind.Depth
	if idx < 0 || idx >= len(b.outer) {
		return SQLTypeUnknown
	}
	return b.relationPath(b.outer[idx], bind.Source, bind.Segments)
}

func (b *typeBinder) relationPath(owner *SelectStmt, source int, segments []Segment) SQLType {
	if owner == nil || source < 0 || source >= len(owner.From) || len(segments) == 0 {
		return SQLTypeUnknown
	}
	rel := &owner.From[source]
	switch rel.Kind {
	case RelationTable:
		if rel.Name == "" {
			return SQLTypeUnknown
		}
		if b.resolver != nil {
			return b.resolver.ResolveColumnType(rel.Name, segments)
		}
		tmp := PathExpr{Segments: segments}
		b.ptr = tmp.AppendPointer(b.ptr[:0])
		return b.column(rel.Name, string(b.ptr))
	case RelationDerived, RelationCTE:
		if rel.Query == nil || len(segments) != 1 || segments[0].IsIndex {
			return SQLTypeUnknown
		}
		return b.outputType(rel.Query, segments[0].Key)
	default:
		return SQLTypeUnknown
	}
}

// outputType is the static type of the output column called name in q.
func (b *typeBinder) outputType(q *SelectStmt, name string) SQLType {
	types, names := b.outputTypes(q)
	for i := range names {
		if names[i] == name {
			return types[i]
		}
	}
	return SQLTypeUnknown
}

func (b *typeBinder) outputTypes(q *SelectStmt) ([]SQLType, []string) {
	b.statement(q)
	leaf := q
	if q.Set != nil {
		leaf = q.Set.First
	}
	if leaf == nil {
		return nil, nil
	}
	names := make([]string, len(leaf.Columns))
	for i := range leaf.Columns {
		names[i] = OutputColumnName(&leaf.Columns[i])
	}
	if cte := b.ctes[q]; cte != nil {
		for i := range cte.Columns {
			if i < len(names) {
				names[i] = cte.Columns[i]
			}
		}
	}
	if cached, ok := b.outputs[q]; ok {
		return cached, names
	}
	types := make([]SQLType, len(leaf.Columns))
	for i := range leaf.Columns {
		types[i] = ResultColumnType(&leaf.Columns[i])
	}
	if q.Set != nil {
		mergeSetTypes(q.Set.Root, types)
	}
	if b.outputs == nil {
		b.outputs = make(map[*SelectStmt][]SQLType)
	}
	b.outputs[q] = types
	return types, names
}

// mergeSetTypes resolves each set-operation output column to the common type
// of every leaf, as PostgreSQL's select_common_type does for UNION,
// INTERSECT, and EXCEPT.
func mergeSetTypes(e *SetExpr, types []SQLType) {
	if e == nil {
		return
	}
	if leaf := e.Select; leaf != nil {
		for i := range types {
			if i < len(leaf.Columns) {
				types[i] = CommonType(types[i], ResultColumnType(&leaf.Columns[i]))
			}
		}
	}
	mergeSetTypes(e.Left, types)
	mergeSetTypes(e.Right, types)
	mergeSetTypes(e.Child, types)
}

// OutputColumnName is the name a derived-table reference uses for col: its
// alias, or the last key of a projected path.
func OutputColumnName(col *ResultColumn) string {
	if col.Alias != "" {
		return col.Alias
	}
	path := col.Path
	if col.Scalar != nil {
		path = nil
		if col.Scalar.Kind == ScalarPath {
			path = col.Scalar.Path
		}
	}
	if col.Agg != AggNone || path == nil || len(path.Segments) == 0 {
		return ""
	}
	last := path.Segments[len(path.Segments)-1]
	if last.IsIndex {
		return ""
	}
	return last.Key
}

// ResultColumnType is the static type of one bound SELECT-list entry.
func ResultColumnType(col *ResultColumn) SQLType {
	switch {
	case col.Scalar != nil:
		return ScalarType(col.Scalar)
	case col.Window != nil:
		return SQLTypeUnknown
	case col.Agg != AggNone:
		var arg SQLType
		if col.Path != nil {
			arg = col.Path.Type
		}
		return AggregateType(col.Agg, arg)
	case col.Path != nil:
		return col.Path.Type
	}
	return SQLTypeUnknown
}

// CommonType is the type two branches of a CASE, COALESCE, or set operation
// resolve to: equal types stay; numeric types promote as arithmetic does;
// anything else is unknown.
func CommonType(a, b SQLType) SQLType {
	if a == b {
		return a
	}
	if a.IsNumeric() && b.IsNumeric() {
		return ArithmeticType(a, b)
	}
	return SQLTypeUnknown
}

// ScalarType infers the static type of a bound scalar expression from the
// annotated types of its paths, using the same operator rules the query
// compiler applies node by node.
func ScalarType(e *ScalarExpr) SQLType {
	if e == nil {
		return SQLTypeUnknown
	}
	switch e.Kind {
	case ScalarPath:
		if e.Path != nil {
			return e.Path.Type
		}
	case ScalarAggregate:
		var arg SQLType
		if e.Path != nil {
			arg = e.Path.Type
		}
		return AggregateType(e.Agg, arg)
	case ScalarLiteral:
		return OperandType(e.Value)
	case ScalarCast:
		return CastType(e.Cast, e.CastHint)
	case ScalarUnary:
		return NegateType(ScalarType(e.Left))
	case ScalarBinary:
		switch e.Op {
		case ScalarAdd, ScalarSubtract, ScalarMultiply, ScalarDivide, ScalarModulo:
			return ArithmeticType(ScalarType(e.Left), ScalarType(e.Right))
		case ScalarCoalesce, ScalarGreatest, ScalarLeast:
			var arms armTypes
			arms.add(e.Left)
			arms.add(e.Right)
			return arms.t
		case ScalarNullIf:
			return ScalarType(e.Left)
		case ScalarConcat:
			// Every || this dialect resolves is text || text or
			// anynonarray || text, both of which return text.
			return SQLTypeText
		case ScalarDistinct, ScalarNotDistinct:
			return SQLTypeBool
		}
	case ScalarCase:
		var arms armTypes
		for i := range e.Whens {
			arms.add(e.Whens[i].Result)
		}
		arms.add(e.Else)
		return arms.t
	case ScalarPredicate:
		return SQLTypeBool
	case ScalarFunc:
		if e.Value.Text == "abs" && len(e.Whens) == 1 {
			// abs is defined per numeric type (int2abs, int4abs, int8abs,
			// numeric_abs, float4abs, float8abs) and keeps its argument's.
			if t := ScalarType(e.Whens[0].Result); t.IsNumeric() {
				return t
			}
			return SQLTypeUnknown
		}
		return funcType(e.Value.Text)
	}
	return SQLTypeUnknown
}

// funcType is the result type of the built-in string functions whose
// PostgreSQL result is text whatever their arguments. Every other function
// is left unknown here.
func funcType(name string) SQLType {
	switch name {
	case "lower", "upper", "initcap", "btrim", "trim", "ltrim", "rtrim",
		"lpad", "rpad", "left", "right", "substr", "substring", "replace",
		"repeat", "reverse", "translate", "split_part", "regexp_replace",
		"regexp_substr", "concat", "concat_ws", "md5", "chr", "to_char":
		return SQLTypeText
	}
	return SQLTypeUnknown
}

// OperandType is the static type of a literal operand.
func OperandType(v Operand) SQLType {
	switch v.Kind {
	case OperandNumber:
		return NumberLiteralType(v.Text)
	case OperandBool:
		return SQLTypeBool
	}
	return SQLTypeUnknown
}

// armTypes accumulates the common type of CASE or COALESCE result arms. A NULL
// arm has no type of its own and adopts the others', as an unknown-typed NULL
// does in PostgreSQL's select_common_type.
type armTypes struct {
	t    SQLType
	have bool
}

func (a *armTypes) add(e *ScalarExpr) {
	if e == nil || e.Kind == ScalarNull {
		return
	}
	t := ScalarType(e)
	if !a.have {
		a.t, a.have = t, true
		return
	}
	a.t = CommonType(a.t, t)
}
