package sql

import "time"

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

// BindStatementTypes is the catalog-aware analysis every engine runs on a
// parsed SELECT, INSERT, UPDATE or DELETE before it compiles, routes or
// pushes any of it down: [BindColumnTypes] over every path, then
// [CoerceUnknownLiterals]. It may run again on a tree it already bound.
func BindStatementTypes(tree *Statement, column ColumnTypeResolver, params []SQLType, now time.Time) error {
	if tree == nil || column == nil {
		return nil
	}
	if err := declareParams(tree, params); err != nil {
		return err
	}
	b := typeBinder{resolver: column}
	switch tree.Kind {
	case KindSelect:
		b.statement(tree.Select)
	case KindInsert:
		if ins := tree.Insert; ins != nil {
			b.statement(ins.Source)
			// ON CONFLICT reads the target's current row and EXCLUDED,
			// which has the target's columns.
			b.fallbackTable = ins.Table
			if u := ins.OnConflictUpdate; u != nil {
				for i := range u.Assignments {
					b.scalar(nil, u.Assignments[i].Expr)
				}
				b.predicate(nil, u.Where)
			}
			b.statement(ins.Returning)
		}
	case KindUpdate:
		if u := tree.Update; u != nil {
			b.statement(u.Filter)
			b.fallbackTable = u.Table
			for i := range u.Assignments {
				b.scalar(u.Filter, u.Assignments[i].Expr)
			}
			b.statement(u.Returning)
		}
	case KindDelete:
		if d := tree.Delete; d != nil {
			b.statement(d.Filter)
			b.statement(d.Returning)
		}
	}
	if b.err != nil {
		return b.err
	}
	return CoerceUnknownLiterals(tree, params, now)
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
	inlineSeen    [8]*SelectStmt
	inlineSeenN   uint8
	seen          map[*SelectStmt]bool
	inlineCTEs    [8]struct {
		query *SelectStmt
		cte   *CommonTableExpr
	}
	inlineCTEsN   uint8
	ctes          map[*SelectStmt]*CommonTableExpr
	inlineOutputs [8]struct {
		query *SelectStmt
		types []SQLType
	}
	inlineOutputsN uint8
	outputs        map[*SelectStmt][]SQLType
	inlineStars    [8]struct {
		key starColumn
		typ SQLType
	}
	inlineStarsN   uint8
	stars          map[starColumn]SQLType
	inlineCaptured [8]struct {
		path *PathExpr
		typ  SQLType
	}
	inlineCapturedN uint8
	captured        map[*PathExpr]SQLType
	ptr             []byte
}

func (b *typeBinder) markSeen(s *SelectStmt) bool {
	if s == b.first {
		return false
	}
	if b.first == nil {
		b.first = s
		return true
	}
	if b.seen != nil {
		if b.seen[s] {
			return false
		}
		b.seen[s] = true
		return true
	}
	for i := uint8(0); i < b.inlineSeenN; i++ {
		if b.inlineSeen[i] == s {
			return false
		}
	}
	if int(b.inlineSeenN) < len(b.inlineSeen) {
		b.inlineSeen[b.inlineSeenN] = s
		b.inlineSeenN++
		return true
	}
	b.seen = make(map[*SelectStmt]bool, len(b.inlineSeen)*2)
	for i := uint8(0); i < b.inlineSeenN; i++ {
		b.seen[b.inlineSeen[i]] = true
	}
	b.seen[s] = true
	return true
}

func (b *typeBinder) setCTE(q *SelectStmt, cte *CommonTableExpr) {
	if b.ctes != nil {
		b.ctes[q] = cte
		return
	}
	for i := uint8(0); i < b.inlineCTEsN; i++ {
		if b.inlineCTEs[i].query == q {
			b.inlineCTEs[i].cte = cte
			return
		}
	}
	if int(b.inlineCTEsN) < len(b.inlineCTEs) {
		b.inlineCTEs[b.inlineCTEsN].query = q
		b.inlineCTEs[b.inlineCTEsN].cte = cte
		b.inlineCTEsN++
		return
	}
	b.ctes = make(map[*SelectStmt]*CommonTableExpr, len(b.inlineCTEs)*2)
	for i := uint8(0); i < b.inlineCTEsN; i++ {
		b.ctes[b.inlineCTEs[i].query] = b.inlineCTEs[i].cte
	}
	b.ctes[q] = cte
}

func (b *typeBinder) getCTE(q *SelectStmt) *CommonTableExpr {
	if b.ctes != nil {
		return b.ctes[q]
	}
	for i := uint8(0); i < b.inlineCTEsN; i++ {
		if b.inlineCTEs[i].query == q {
			return b.inlineCTEs[i].cte
		}
	}
	return nil
}

func (b *typeBinder) getCaptured(p *PathExpr) (SQLType, bool) {
	if b.captured != nil {
		t, ok := b.captured[p]
		return t, ok
	}
	for i := uint8(0); i < b.inlineCapturedN; i++ {
		if b.inlineCaptured[i].path == p {
			return b.inlineCaptured[i].typ, true
		}
	}
	return SQLTypeUnknown, false
}

func (b *typeBinder) setCaptured(p *PathExpr, t SQLType) {
	if b.captured != nil {
		b.captured[p] = t
		return
	}
	for i := uint8(0); i < b.inlineCapturedN; i++ {
		if b.inlineCaptured[i].path == p {
			b.inlineCaptured[i].typ = t
			return
		}
	}
	if int(b.inlineCapturedN) < len(b.inlineCaptured) {
		b.inlineCaptured[b.inlineCapturedN].path = p
		b.inlineCaptured[b.inlineCapturedN].typ = t
		b.inlineCapturedN++
		return
	}
	b.captured = make(map[*PathExpr]SQLType, len(b.inlineCaptured)*2)
	for i := uint8(0); i < b.inlineCapturedN; i++ {
		b.captured[b.inlineCaptured[i].path] = b.inlineCaptured[i].typ
	}
	b.captured[p] = t
}

func (b *typeBinder) getStar(k starColumn) (SQLType, bool) {
	if b.stars != nil {
		t, ok := b.stars[k]
		return t, ok
	}
	for i := uint8(0); i < b.inlineStarsN; i++ {
		if b.inlineStars[i].key == k {
			return b.inlineStars[i].typ, true
		}
	}
	return SQLTypeUnknown, false
}

func (b *typeBinder) setStar(k starColumn, t SQLType) {
	if b.stars != nil {
		b.stars[k] = t
		return
	}
	for i := uint8(0); i < b.inlineStarsN; i++ {
		if b.inlineStars[i].key == k {
			b.inlineStars[i].typ = t
			return
		}
	}
	if int(b.inlineStarsN) < len(b.inlineStars) {
		b.inlineStars[b.inlineStarsN].key = k
		b.inlineStars[b.inlineStarsN].typ = t
		b.inlineStarsN++
		return
	}
	b.stars = make(map[starColumn]SQLType, len(b.inlineStars)*2)
	for i := uint8(0); i < b.inlineStarsN; i++ {
		b.stars[b.inlineStars[i].key] = b.inlineStars[i].typ
	}
	b.stars[k] = t
}

func (b *typeBinder) getOutput(q *SelectStmt) ([]SQLType, bool) {
	if b.outputs != nil {
		t, ok := b.outputs[q]
		return t, ok
	}
	for i := uint8(0); i < b.inlineOutputsN; i++ {
		if b.inlineOutputs[i].query == q {
			return b.inlineOutputs[i].types, true
		}
	}
	return nil, false
}

func (b *typeBinder) setOutput(q *SelectStmt, types []SQLType) {
	if b.outputs != nil {
		b.outputs[q] = types
		return
	}
	for i := uint8(0); i < b.inlineOutputsN; i++ {
		if b.inlineOutputs[i].query == q {
			b.inlineOutputs[i].types = types
			return
		}
	}
	if int(b.inlineOutputsN) < len(b.inlineOutputs) {
		b.inlineOutputs[b.inlineOutputsN].query = q
		b.inlineOutputs[b.inlineOutputsN].types = types
		b.inlineOutputsN++
		return
	}
	b.outputs = make(map[*SelectStmt][]SQLType, len(b.inlineOutputs)*2)
	for i := uint8(0); i < b.inlineOutputsN; i++ {
		b.outputs[b.inlineOutputs[i].query] = b.inlineOutputs[i].types
	}
	b.outputs[q] = types
}

// starColumn is a column read through a query whose select list has a star.
type starColumn struct {
	query *SelectStmt
	name  string
}

func (b *typeBinder) statement(s *SelectStmt) {
	if s == nil || !b.markSeen(s) {
		return
	}
	if s.With != nil {
		for i := range s.With.CTEs {
			cte := &s.With.CTEs[i]
			if cte.Query == nil {
				continue
			}
			b.setCTE(cte.Query, cte)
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
		b.capture(s.From[i].Lateral)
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
			for _, key := range on.Keys {
				b.path(s, key.Left)
				b.path(s, key.Right)
			}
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
		for j := range col.AggOrder {
			b.path(s, col.AggOrder[j].Path)
			b.scalar(s, col.AggOrder[j].Scalar)
		}
		if w := col.Window; w != nil {
			b.path(s, w.Argument)
			b.scalar(s, w.ArgumentScalar)
			arg := ScalarType(w.ArgumentScalar)
			if w.Argument != nil {
				arg = w.Argument.Type
			}
			for _, p := range w.Spec.PartitionBy {
				b.path(s, p)
			}
			for _, e := range w.Spec.PartitionScalars {
				b.scalar(s, e)
			}
			for j := range w.Spec.OrderBy {
				b.path(s, w.Spec.OrderBy[j].Path)
				b.scalar(s, w.Spec.OrderBy[j].Scalar)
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
	for _, e := range s.DistinctOnExprs() {
		b.scalar(s, e)
	}
	for _, e := range s.GroupByScalarExprs() {
		b.scalar(s, e)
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
	b.capture(sub.Correlation)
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
	if e.Kind == ScalarBinary && e.Op == ScalarConcat {
		e.Left, e.Right = concatOperand(e.Left, e.Right), concatOperand(e.Right, e.Left)
	}
}

// concatOperand is e as an operand of || beside other. PostgreSQL's
// anynonarray || text spells a number or a boolean as a cast to text does. Two
// operands that aren't text stay as they are, and are an error.
func concatOperand(e, other *ScalarExpr) *ScalarExpr {
	if t := ScalarType(e); t != SQLTypeBool && !t.IsNumeric() ||
		ScalarType(other) != SQLTypeText && !isUnknownLiteral(other) {
		return e
	}
	return &ScalarExpr{Kind: ScalarCast, Cast: ScalarCastText, Left: e, Pos: e.Pos}
}

// path annotates p, a path occurring in owner's scope.
func (b *typeBinder) path(owner *SelectStmt, p *PathExpr) {
	if p == nil || len(p.Segments) == 0 {
		return
	}
	if owner == nil {
		if b.fallbackTable == "" || p.Segments[0].IsIndex {
			return
		}
		if len(p.Segments) == 1 {
			p.Type = b.columnType(b.fallbackTable, p.Segments)
		} else if p.JSONStep {
			p.Type = jsonStepType(b.columnType(b.fallbackTable, p.Segments[:1]))
		}
		return
	}
	if t, ok := b.getCaptured(p); ok {
		p.Type = t
		return
	}
	p.Type = b.pathType(owner, p.Source, p.Segments, p.JSONStep)
}

// pathType is the type of a path into source. A path no column declares whose
// last step is -> or [ ] has the type of the JSON or JSONB column it reads.
func (b *typeBinder) pathType(owner *SelectStmt, source int, segments []Segment, step bool) SQLType {
	t := b.relationPath(owner, source, segments)
	if t == SQLTypeUnknown && step && len(segments) > 1 {
		return jsonStepType(b.relationPath(owner, source, segments[:1]))
	}
	return t
}

func jsonStepType(column SQLType) SQLType {
	if column == SQLTypeJSON || column == SQLTypeJSONB {
		return column
	}
	return SQLTypeUnknown
}

// capture types every outer reference of a correlated or LATERAL query about
// to be bound, while b.outer ends with the SELECT that contains it.
func (b *typeBinder) capture(c *CorrelationSpec) {
	if c == nil {
		return
	}
	for _, ref := range c.References {
		if ref.Path == nil || ref.Binding < 0 || ref.Binding >= len(c.Bindings) {
			continue
		}
		bind := &c.Bindings[ref.Binding]
		t := SQLTypeUnknown
		if i := len(b.outer) - bind.Depth; i >= 0 && i < len(b.outer) {
			t = b.pathType(b.outer[i], bind.Source, bind.Segments, ref.Path.JSONStep)
		}
		b.setCaptured(ref.Path, t)
	}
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
		return b.columnType(rel.Name, segments)
	case RelationDerived, RelationCTE:
		if rel.Query == nil || len(segments) != 1 || segments[0].IsIndex {
			return SQLTypeUnknown
		}
		return b.outputType(rel.Query, segments[0].Key)
	case RelationFunction:
		return tableFunctionType(rel.Function, segments)
	default:
		return SQLTypeUnknown
	}
}

func tableFunctionType(fn *TableFunction, segments []Segment) SQLType {
	if fn == nil || len(segments) != 1 || segments[0].IsIndex {
		return SQLTypeUnknown
	}
	if last := len(fn.Columns) - 1; fn.Ordinality && last >= 0 && segments[0].Key == fn.Columns[last] {
		return SQLTypeInt8
	}
	return SQLTypeUnknown
}

func (b *typeBinder) columnType(table string, segments []Segment) SQLType {
	if b.resolver != nil {
		return b.resolver.ResolveColumnType(table, segments)
	}
	tmp := PathExpr{Segments: segments}
	b.ptr = tmp.AppendPointer(b.ptr[:0])
	return b.column(table, string(b.ptr))
}

// OutputColumnType is the static type of the output column called name in q,
// which [BindStatementTypes] has bound. columns, when not empty, renames the
// outputs in order.
func OutputColumnType(q *SelectStmt, columns []string, name string) SQLType {
	// Marking q visited reads its bound types without binding it again.
	b := typeBinder{first: q}
	types, names := b.outputTypes(q)
	copy(names, columns)
	for i := range names {
		if names[i] == name {
			return types[i]
		}
	}
	return SQLTypeUnknown
}

// outputType is the static type of the output column called name in q.
func (b *typeBinder) outputType(q *SelectStmt, name string) SQLType {
	types, names := b.outputTypes(q)
	for i := range names {
		if names[i] == name {
			return types[i]
		}
	}
	return b.starType(q, name)
}

// starType is the type of the column called name that a star in q's select
// list passes through from its FROM items.
func (b *typeBinder) starType(q *SelectStmt, name string) SQLType {
	key := starColumn{q, name}
	if t, ok := b.getStar(key); ok {
		return t
	}
	t := SQLTypeUnknown
	if q.Set != nil {
		t = b.setStarType(q.Set.Root, name)
	} else if hasStar(q) {
		segments := []Segment{{Key: name}}
		for i := 0; i < len(q.From) && t == SQLTypeUnknown; i++ {
			t = b.relationPath(q, i, segments)
		}
	}
	b.setStar(key, t)
	return t
}

func (b *typeBinder) setStarType(e *SetExpr, name string) SQLType {
	if e == nil {
		return SQLTypeUnknown
	}
	t := SQLTypeUnknown
	if e.Select != nil {
		t = b.outputType(e.Select, name)
	}
	for _, kid := range [...]*SetExpr{e.Left, e.Right, e.Child} {
		switch k := b.setStarType(kid, name); {
		case t == SQLTypeUnknown:
			t = k
		case k != SQLTypeUnknown:
			t = CommonType(t, k)
		}
	}
	return t
}

func hasStar(q *SelectStmt) bool {
	for i := range q.Columns {
		c := &q.Columns[i]
		if c.Path != nil && len(c.Path.Segments) == 0 && c.Agg == AggNone {
			return true
		}
	}
	return false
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
	if cte := b.getCTE(q); cte != nil {
		for i := range cte.Columns {
			if i < len(names) {
				names[i] = cte.Columns[i]
			}
		}
	}
	if cached, ok := b.getOutput(q); ok {
		return cached, names
	}
	types := make([]SQLType, len(leaf.Columns))
	for i := range leaf.Columns {
		types[i] = ResultColumnType(&leaf.Columns[i])
	}
	if q.Set != nil {
		mergeSetTypes(q.Set.Root, types)
	} else {
		for i := range types {
			if types[i] == SQLTypeUnknown && isUnknownLiteral(leaf.Columns[i].Scalar) {
				types[i] = SQLTypeText
			}
		}
	}
	b.setOutput(q, types)
	return types, names
}

// isUnknownLiteral reports a bare quoted literal or a parameter. As a query's
// output column it is text, as PostgreSQL resolves it.
func isUnknownLiteral(e *ScalarExpr) bool {
	return e != nil && e.Kind == ScalarLiteral && (e.Value.Kind == OperandString || e.Value.Kind == OperandParam)
}

// mergeSetTypes resolves each set-operation output column to the common type
// of every leaf, as PostgreSQL's select_common_type does for UNION,
// INTERSECT, and EXCEPT.
func mergeSetTypes(e *SetExpr, types []SQLType) {
	if e == nil {
		return
	}
	if e.Kind == SetValuesExpr && e.Values != nil {
		for i := range types {
			types[i] = valuesType(e.Values.Rows, i)
		}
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

// valuesType is the common type of one VALUES column. A quoted literal takes
// the type of the typed rows, and a column of nothing else is text.
func valuesType(rows []SetValuesRow, column int) SQLType {
	t, typed, literal := SQLTypeUnknown, false, false
	for i := range rows {
		if column >= len(rows[i].Values) {
			return SQLTypeUnknown
		}
		v := &rows[i].Values[column]
		switch {
		case v.Null:
			continue
		case v.TypedConstant && v.Operand.Kind == OperandString:
			return SQLTypeUnknown // possibly a date or UUID
		case v.Operand.Kind == OperandString && v.Operand.Type == SQLTypeUnknown:
			literal = true
			continue
		}
		switch k := OperandType(v.Operand); {
		case k == SQLTypeUnknown:
			return SQLTypeUnknown
		case !typed:
			t, typed = k, true
		default:
			t = CommonType(t, k)
		}
	}
	if !typed && literal {
		return SQLTypeText
	}
	return t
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
		return windowType(col.Window)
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

// windowType is a window call's PostgreSQL result type.
func windowType(w *WindowExpr) SQLType {
	arg := SQLTypeUnknown
	if w.Argument != nil {
		arg = w.Argument.Type
	} else if w.ArgumentScalar != nil {
		arg = ScalarType(w.ArgumentScalar)
	}
	switch w.Kind {
	case WindowRowNumber, WindowRank, WindowDenseRank, WindowCount:
		return SQLTypeInt8
	case WindowNTile:
		return SQLTypeInt4
	case WindowPercentRank, WindowCumeDist:
		return SQLTypeFloat8
	case WindowSum:
		return AggregateType(AggSum, arg)
	case WindowAvg:
		return AggregateType(AggAvg, arg)
	}
	return arg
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
	case OperandString, OperandParam:
		return v.Type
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
