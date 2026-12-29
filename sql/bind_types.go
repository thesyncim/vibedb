package sql

import (
	"strconv"
	"time"
)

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
// [Statement.CoerceUnknownLiterals]. It may run again on a tree it already bound.
func BindStatementTypes(tree *Statement, column ColumnTypeResolver, params []SQLType, now time.Time) error {
	if tree == nil || column == nil {
		return nil
	}
	if err := tree.declareParams(params); err != nil {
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
	return tree.CoerceUnknownLiterals(params, now)
}

// ColumnTypeResolver resolves a physical column directly from its parsed
// path. The segments are borrowed only for the duration of the call.
type ColumnTypeResolver interface {
	ResolveColumnType(table string, segments []Segment) SQLType
}

type cachedTypeSpan struct {
	start    uint32
	n        uint32
	overflow bool
}

type typeBinder struct {
	resolver      ColumnTypeResolver
	column        ColumnTypeFunc
	fallbackTable string
	err           error
	outer         []*SelectStmt
	seen          seenSelects
	ctes          inlineMap[*SelectStmt, *CommonTableExpr]
	outputs       inlineMap[*SelectStmt, cachedTypeSpan]
	stars         inlineMap[starColumn, SQLType]
	captured      inlineMap[*PathExpr, SQLType]
	typeInline    [32]SQLType
	typeUsed      int
	typeExtra     []SQLType
	ptr           []byte
	lastKey       string
	lastPtr       string
	ptrBuf        [64]byte
}

// starColumn is a column read through a query whose select list has a star.
type starColumn struct {
	query *SelectStmt
	name  string
}

func (b *typeBinder) statement(s *SelectStmt) {
	if s == nil || !b.seen.mark(s) {
		return
	}
	if s.With != nil {
		for i := range s.With.CTEs {
			cte := &s.With.CTEs[i]
			if cte.Query == nil {
				continue
			}
			b.ctes.set(cte.Query, cte)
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
			b.path(s, on.Left)
			b.path(s, on.Right)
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
		if col.Scalar == nil && col.Path != nil && col.Agg == AggNone {
			if sub := b.arraySubscriptScalar(s, col.Path); sub != nil {
				if col.Alias == "" {
					col.Alias = col.Path.Segments[0].Key
				}
				col.Scalar = sub
				col.Path = nil
				continue
			}
		}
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
	if e.Agg == AggNone && e.Path != nil {
		if e.Kind == ExprIsNull {
			if sub := b.arraySubscriptScalar(owner, e.Path); sub != nil {
				e.Kind = ExprScalarIsNull
				e.ScalarLeft = sub
				e.Path = nil
				return
			}
		} else if e.Kind == ExprCompare && e.ScalarLeft == nil {
			if sub := b.arraySubscriptScalar(owner, e.Path); sub != nil {
				e.Kind = ExprScalarCompare
				e.ScalarLeft = sub
				e.Path = nil
				if e.RightPath != nil {
					if rsub := b.arraySubscriptScalar(owner, e.RightPath); rsub != nil {
						e.ScalarRight = rsub
					} else {
						e.ScalarRight = &ScalarExpr{Kind: ScalarPath, Path: e.RightPath, Pos: e.RightPath.Pos}
						b.path(owner, e.RightPath)
					}
					e.RightPath = nil
				} else if e.ScalarRight == nil {
					e.ScalarRight = &ScalarExpr{Kind: ScalarLiteral, Value: e.Value, Pos: e.Value.Pos}
				} else {
					b.scalar(owner, e.ScalarRight)
				}
				return
			}
		}
	}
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
	case ScalarCast:
		if e.Cast == ScalarCastText && e.CastHint == ScalarCastHintNone && e.Left != nil && e.Left.Kind == ScalarPath {
			if fn := b.jsonExtractScalar(owner, e.Left.Path, true); fn != nil {
				*e = *fn
				return
			}
		}
	case ScalarPath:
		if sub := b.arraySubscriptScalar(owner, e.Path); sub != nil {
			*e = *sub
			return
		}
		if e.Path != nil && e.Path.JSONStep {
			if fn := b.jsonExtractScalar(owner, e.Path, false); fn != nil {
				*e = *fn
				return
			}
		}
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
		e.Left, e.Right = e.Left.concatOperand(e.Right), e.Right.concatOperand(e.Left)
	}
}

// concatOperand is e as an operand of || beside other. PostgreSQL's
// anynonarray || text spells a number or a boolean as a cast to text does. Two
// operands that aren't text stay as they are, and are an error.
func (e *ScalarExpr) concatOperand(other *ScalarExpr) *ScalarExpr {
	if t := ScalarType(e); t != SQLTypeBool && !t.IsNumeric() ||
		ScalarType(other) != SQLTypeText && !other.isUnknownLiteral() {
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
	if t, ok := b.captured.get(p); ok {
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

// arraySubscriptScalar rewrites PostgreSQL 1-based bracket subscripting on a
// declared SQL array column (e.g. tags[1], matrix[1][2]) into ScalarSubscript
// nodes so evaluation uses 1-based indexing and returns NULL out of bounds.
// Untyped JSON paths and json/jsonb columns stay untouched (0-based).
func (b *typeBinder) rootPathType(owner *SelectStmt, p *PathExpr, end int) SQLType {
	if owner == nil {
		if b.fallbackTable == "" {
			return SQLTypeUnknown
		}
		return b.columnType(b.fallbackTable, p.Segments[:end])
	}
	return b.relationPath(owner, p.Source, p.Segments[:end])
}

func (b *typeBinder) arraySubscriptScalar(owner *SelectStmt, p *PathExpr) *ScalarExpr {
	if p == nil || !p.JSONStep || len(p.Segments) < 2 || p.Segments[0].IsIndex {
		return nil
	}
	firstIdx := -1
	for i := 1; i < len(p.Segments); i++ {
		if p.Segments[i].IsIndex {
			firstIdx = i
			break
		}
	}
	if firstIdx < 0 {
		return nil
	}
	for i := firstIdx; i < len(p.Segments); i++ {
		if !p.Segments[i].IsIndex {
			return nil
		}
	}
	if b.rootPathType(owner, p, firstIdx) != SQLTypeArray {
		return nil
	}
	root := &PathExpr{
		Source:      p.Source,
		MergedUsing: p.MergedUsing,
		Type:        SQLTypeArray,
		Segments:    p.Segments[:firstIdx],
		Pos:         p.Pos,
	}
	expr := &ScalarExpr{Kind: ScalarPath, Path: root, Pos: p.Pos}
	for i := firstIdx; i < len(p.Segments); i++ {
		lit := &ScalarExpr{
			Kind: ScalarLiteral,
			Value: Operand{
				Kind: OperandNumber,
				Text: strconv.Itoa(p.Segments[i].Index),
				Pos:  p.Pos,
			},
			Pos: p.Pos,
		}
		expr = &ScalarExpr{
			Kind:  ScalarBinary,
			Op:    ScalarSubscript,
			Left:  expr,
			Right: lit,
			Pos:   p.Pos,
		}
	}
	return expr
}

func jsonStepType(column SQLType) SQLType {
	if column == SQLTypeJSON || column == SQLTypeJSONB {
		return column
	}
	return SQLTypeUnknown
}

// jsonExtractScalar rewrites -> / ->> paths rooted at a declared JSON/JSONB
// column into jsonb_extract_path / jsonb_extract_path_text so mixed
// object/array columns return SQL NULL on key/index mismatches (matching
// PostgreSQL 18.6) without altering schemaless document pointer semantics.
func (b *typeBinder) jsonExtractScalar(owner *SelectStmt, p *PathExpr, asText bool) *ScalarExpr {
	if p == nil || len(p.Segments) < 2 || p.Segments[0].IsIndex {
		return nil
	}
	rootType := b.rootPathType(owner, p, 1)
	if rootType != SQLTypeJSON && rootType != SQLTypeJSONB {
		return nil
	}
	basePath := &PathExpr{Source: p.Source, Type: rootType, Segments: p.Segments[:1], Pos: p.Pos}
	fnName := "jsonb_extract_path"
	if rootType == SQLTypeJSON {
		fnName = "json_extract_path"
	}
	if asText {
		fnName += "_text"
	}
	args := make([]ScalarWhen, len(p.Segments))
	args[0] = ScalarWhen{Result: &ScalarExpr{Kind: ScalarPath, Path: basePath, Pos: p.Pos}, Pos: p.Pos}
	for i := 1; i < len(p.Segments); i++ {
		seg := p.Segments[i]
		key := seg.Key
		if seg.IsIndex {
			key = strconv.Itoa(seg.Index)
		}
		args[i] = ScalarWhen{Result: &ScalarExpr{Kind: ScalarLiteral, Value: Operand{Kind: OperandString, Text: key, Pos: p.Pos}, Pos: p.Pos}, Pos: p.Pos}
	}
	return &ScalarExpr{Kind: ScalarFunc, Value: Operand{Kind: OperandString, Text: fnName, Pos: p.Pos}, Whens: args, Pos: p.Pos}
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
		b.captured.set(ref.Path, t)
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
		return rel.Function.columnType(segments)
	default:
		return SQLTypeUnknown
	}
}

func (fn *TableFunction) columnType(segments []Segment) SQLType {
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
	if len(segments) == 1 && !segments[0].IsIndex {
		key := segments[0].Key
		if key == b.lastKey && b.lastPtr != "" {
			return b.column(table, b.lastPtr)
		}
		if len(key)+1 <= len(b.ptrBuf) && !segmentNeedsJSONPointerEscape(key) {
			b.ptrBuf[0] = '/'
			copy(b.ptrBuf[1:], key)
			ptr := string(b.ptrBuf[:1+len(key)])
			b.lastKey = key
			b.lastPtr = ptr
			return b.column(table, ptr)
		}
	}
	tmp := PathExpr{Segments: segments}
	b.ptr = tmp.AppendPointer(b.ptr[:0])
	return b.column(table, string(b.ptr))
}

func segmentNeedsJSONPointerEscape(s string) bool {
	for i := range len(s) {
		if s[i] == '~' || s[i] == '/' {
			return true
		}
	}
	return false
}

// OutputColumnType is the static type of the output column called name in q,
// which [BindStatementTypes] has bound. columns, when not empty, renames the
// outputs in order.
func OutputColumnType(q *SelectStmt, columns []string, name string) SQLType {
	// Marking q visited reads its bound types without binding it again.
	b := typeBinder{seen: seenSelects{first: q}}
	idx := q.outputColumnIndex(columns, name)
	if idx < 0 {
		return SQLTypeUnknown
	}
	return b.outputTypeAt(q, idx)
}

// outputLeaf supplies the names and initial types of a set expression.
func (s *SelectStmt) outputLeaf() *SelectStmt {
	if s.Set != nil {
		return s.Set.First
	}
	return s
}

func (s *SelectStmt) outputColumnIndex(rename []string, name string) int {
	leaf := s.outputLeaf()
	if leaf == nil {
		return -1
	}
	for i := range leaf.Columns {
		var colName string
		if i < len(rename) {
			colName = rename[i]
		} else {
			colName = leaf.Columns[i].OutputName()
		}
		if colName == name {
			return i
		}
	}
	return -1
}

// outputType is the static type of the output column called name in q.
func (b *typeBinder) outputType(q *SelectStmt, name string) SQLType {
	b.statement(q)
	var rename []string
	if cte, ok := b.ctes.get(q); ok {
		rename = cte.Columns
	}
	if idx := q.outputColumnIndex(rename, name); idx >= 0 {
		return b.outputTypeAt(q, idx)
	}
	return b.starType(q, name)
}

// starType is the type of the column called name that a star in q's select
// list passes through from its FROM items.
func (b *typeBinder) starType(q *SelectStmt, name string) SQLType {
	key := starColumn{q, name}
	if t, ok := b.stars.get(key); ok {
		return t
	}
	t := SQLTypeUnknown
	if q.Set != nil {
		t = b.setStarType(q.Set.Root, name)
	} else if q.hasStar() {
		var segBuf [1]Segment
		segBuf[0].Key = name
		segments := segBuf[:]
		for i := 0; i < len(q.From) && t == SQLTypeUnknown; i++ {
			t = b.relationPath(q, i, segments)
		}
	}
	b.stars.set(key, t)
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

func (b *typeBinder) outputTypeAt(q *SelectStmt, idx int) SQLType {
	b.statement(q)
	span, ok := b.outputs.get(q)
	if !ok {
		leaf := q.outputLeaf()
		if leaf == nil {
			return SQLTypeUnknown
		}
		n := len(leaf.Columns)
		var types []SQLType
		if n <= len(b.typeInline)-b.typeUsed {
			start := b.typeUsed
			b.typeUsed += n
			types = b.typeInline[start:b.typeUsed:b.typeUsed]
			clear(types)
			span = cachedTypeSpan{start: uint32(start), n: uint32(n)}
		} else {
			start := len(b.typeExtra)
			b.typeExtra = append(b.typeExtra, make([]SQLType, n)...)
			types = b.typeExtra[start : start+n]
			span = cachedTypeSpan{start: uint32(start), n: uint32(n), overflow: true}
		}
		for i := range leaf.Columns {
			col := &leaf.Columns[i]
			types[i] = col.SQLType()
			if q.Set == nil && types[i] == SQLTypeUnknown && col.Scalar.isUnknownLiteral() {
				types[i] = SQLTypeText
			}
		}
		if q.Set != nil {
			q.Set.Root.mergeTypes(types)
		}
		b.outputs.set(q, span)
	}
	if idx < 0 || uint32(idx) >= span.n {
		return SQLTypeUnknown
	}
	if span.overflow {
		return b.typeExtra[span.start+uint32(idx)]
	}
	return b.typeInline[span.start+uint32(idx)]
}

// isUnknownLiteral reports a bare quoted literal or a parameter. As a query's
// output column it is text, as PostgreSQL resolves it.
func (e *ScalarExpr) isUnknownLiteral() bool {
	return e != nil && e.Kind == ScalarLiteral && (e.Value.Kind == OperandString || e.Value.Kind == OperandParam)
}

// mergeTypes resolves each set-operation output column to the common type
// of every leaf, as PostgreSQL's select_common_type does for UNION,
// INTERSECT, and EXCEPT.
func (e *SetExpr) mergeTypes(types []SQLType) {
	if e == nil {
		return
	}
	if e.Kind == SetValuesExpr && e.Values != nil {
		for i := range types {
			types[i] = valuesType(e.Values.Rows, i)
		}
	}
	if leaf := e.Select; leaf != nil {
		for i := range min(len(types), len(leaf.Columns)) {
			types[i] = CommonType(types[i], leaf.Columns[i].SQLType())
		}
	}
	e.Left.mergeTypes(types)
	e.Right.mergeTypes(types)
	e.Child.mergeTypes(types)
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

// OutputName returns the alias or last projected path key used by a derived table.
func (col *ResultColumn) OutputName() string {
	if col.Alias != "" {
		return col.Alias
	}
	path := col.Path
	if col.Scalar != nil {
		path = col.Scalar.asPath()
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

// SQLType is the static type of one bound SELECT-list entry.
func (col *ResultColumn) SQLType() SQLType {
	switch {
	case col.Scalar != nil:
		return ScalarType(col.Scalar)
	case col.Window != nil:
		return col.Window.resultType()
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

// resultType is a window call's PostgreSQL result type.
func (w *WindowExpr) resultType() SQLType {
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
		if e.Op == ScalarBitNot {
			if l := ScalarType(e.Left); l.IsInteger() {
				return l
			}
			return SQLTypeInt8
		}
		return NegateType(ScalarType(e.Left))
	case ScalarBinary:
		switch e.Op {
		case ScalarAdd, ScalarSubtract, ScalarMultiply, ScalarDivide, ScalarModulo:
			l, r := ScalarType(e.Left), ScalarType(e.Right)
			if (e.Op == ScalarAdd || e.Op == ScalarSubtract) && l == SQLTypeInterval && r == SQLTypeInterval {
				return SQLTypeInterval
			}
			return ArithmeticType(l, r)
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
		case ScalarShiftLeft, ScalarShiftRight:
			l := ScalarType(e.Left)
			if l.IsInteger() {
				return l
			}
			return SQLTypeInt8
		case ScalarBitAnd, ScalarBitOr, ScalarBitXor:
			l, r := ScalarType(e.Left), ScalarType(e.Right)
			if l.IsInteger() && r.IsInteger() {
				return ArithmeticType(l, r)
			}
			return SQLTypeInt8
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
		"regexp_substr", "concat", "concat_ws", "md5", "chr", "to_char",
		"json_extract_path_text", "jsonb_extract_path_text":
		return SQLTypeText
	case "json_extract_path":
		return SQLTypeJSON
	case "jsonb_extract_path":
		return SQLTypeJSONB
	case "parse_ident":
		return SQLTypeArray
	case "random":
		return SQLTypeFloat8
	}
	return SQLTypeUnknown
}

// OperandType is the static type of a literal operand.
func OperandType(v Operand) SQLType {
	if v.Type != SQLTypeUnknown {
		return v.Type
	}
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
