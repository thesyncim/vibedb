package query

import (
	"errors"
	"fmt"
	"math"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ErrParameterType reports a bound SQL parameter whose runtime type is not
// accepted by its syntactic role.
var ErrParameterType = errors.New("query: SQL parameter has incompatible type")

// ParameterTypeConflictError reports two analysis contexts which require
// incompatible SQL domains for one placeholder. Pos is the later authored
// occurrence which introduced the conflict; keeping it on the query-side
// error lets protocol adapters emit PostgreSQL's exact error position even
// when a client-declared type supplied the earlier requirement.
type ParameterTypeConflictError struct {
	Pos       int
	Parameter int
	Existing  ParameterType
	Inferred  ParameterType
}

func (e *ParameterTypeConflictError) Error() string {
	if e == nil {
		return ErrParameterType.Error()
	}
	return fmt.Sprintf(
		"query: parameter %d is inferred as both %s and %s: %v",
		e.Parameter, e.Existing, e.Inferred, ErrParameterType,
	)
}

func (e *ParameterTypeConflictError) Unwrap() error { return ErrParameterType }

func (e *ParameterTypeConflictError) Position() int {
	if e == nil {
		return 0
	}
	return e.Pos
}

// ErrInvalidPattern reports a malformed literal or bound LIKE/ILIKE pattern.
var ErrInvalidPattern = sqlscalar.ErrInvalidPattern

// lower rebuilds and compiles the plan for one binding of args.
//
// It follows the reusable compiler lifecycle — rewind, prepare, build, compile,
// publish — so a warmed compile refills the compiler's arenas instead of
// reallocating them. A statement re-lowered per bind is therefore free of heap
// allocation in the steady state.
func (s *Statement) lower(args []any) error {
	c := &s.c
	c.rewind()
	c.prepare(&s.q)
	if s.correlation != nil {
		s.q.correlationSlots = s.correlation.slots
	}
	s.stack = s.stack[:0]
	err := s.build(args)
	if err == nil {
		var p *plan
		p, err = c.compilePlan(&s.q)
		if err == nil {
			// SCORE() resolves after ==> slots are numbered: it needs the
			// finished plan. A re-lowered statement reuses its persisted
			// scalar deps and performs no duplicate surgery.
			err = s.bindScorePlan(p)
		}
		if err == nil {
			s.bindColumnarGroupPostOrder(p)
			s.q.built = c.outcome(p, nil)
			s.cached = s.canCacheLowering()
			s.lowerErr = nil
			return nil
		}
	}
	// The failure is installed in the Query as well as returned, so a caller
	// that ignores the error and executes anyway sees this error rather than
	// whichever half-built clauses survived into the builder state.
	_ = c.fail(&s.q, err)
	// A placeholder-free statement always has the same failure, so retaining
	// it avoids pointlessly rebuilding the same invalid plan. A placeholder
	// statement is different: prepare already lowered its shape successfully
	// with neutral arguments, which means a later failure can depend on this
	// binding (a bad type, an invalid Number, or a negative LIMIT/OFFSET).
	// Keep that statement reusable so a rejected execution cannot poison the
	// next valid bind.
	s.cached = s.canCacheLowering()
	s.lowerErr = err
	return err
}

// build lowers every clause of the parsed statement into the builder state the
// compiler is about to read.
func (s *Statement) build(args []any) error {
	if window := s.window(); window != nil {
		return s.buildWindow(window, args)
	}
	if err := s.buildColumns(args); err != nil {
		return err
	}
	if err := s.buildJoins(args); err != nil {
		return err
	}
	if err := s.buildGroupBy(); err != nil {
		return err
	}
	if err := s.buildOrderBy(); err != nil {
		return err
	}
	if err := s.buildHaving(args); err != nil {
		return err
	}
	return s.buildLimit(args)
}

func (s *Statement) canCacheLowering() bool {
	if s.params != 0 {
		return false
	}
	return s.nested == nil || s.window() != nil || s.nested.onlyDecorrelatedExists()
}

func (s *Statement) buildWindow(w *statementWindow, args []any) error {
	if err := w.bind(s, args); err != nil {
		return err
	}
	for i := range w.outputs {
		output := &w.outputs[i]
		s.q.columns = append(s.q.columns, Column{
			spec: w.ordinalSpec[output.ordinal], header: output.name,
		})
	}
	if s.tree.Distinct {
		for i := range w.outputs {
			s.q.groupBy = append(s.q.groupBy, w.ordinalSpec[w.outputs[i].ordinal])
		}
	}
	for i := range s.tree.OrderBy {
		term := &s.tree.OrderBy[i]
		ordinal := -1
		if term.Output != 0 {
			column := term.Output - 1
			if column < 0 || column >= len(w.outputStart) {
				return fmt.Errorf("query: window ORDER BY output is outside the SELECT list")
			}
			ordinal = w.outputs[w.outputStart[column]].ordinal
		} else if term.Scalar != nil {
			ordinal = w.orderInput[i]
		} else {
			ordinal = w.inputOrdinal(term.Path)
		}
		if ordinal < 0 || ordinal >= len(w.ordinalSpec) {
			return fmt.Errorf("query: window ORDER BY path has no input column")
		}
		direction := sqlOrderDirection(term.Desc, term.Nulls)
		s.q.orderBy = append(s.q.orderBy, orderSpec{
			path: w.ordinalSpec[ordinal], dir: direction,
		})
	}
	s.having.reset()
	return s.buildLimit(args)
}

// Table returns the name of the driving table — the FROM entry.
// Source-independent SELECTs have no driving table and return "".
func (s *Statement) Table() string {
	if set := s.setSQL(); set != nil {
		return set.Table()
	}
	if s.nested != nil && s.nested.driving != "" {
		return s.nested.driving
	}
	return s.resolveDrivingTable()
}

func (s *Statement) resolveDrivingTable() string {
	if s.distinctOn != nil {
		return s.distinctOn.input.Table()
	}
	if s.extAgg != nil {
		return s.extAgg.input.Table()
	}
	if window := s.window(); window != nil {
		return window.input.Table()
	}
	if join := s.relationJoin(); join != nil {
		return join.drivingTable()
	}
	if ref := s.cteReference(); ref != nil && ref.def != nil && ref.def.stmt != nil {
		return ref.def.stmt.Table()
	}
	if derived := s.derived(); derived != nil {
		if derived.stmt == nil {
			return ""
		}
		return derived.stmt.Table()
	}
	if s.tree == nil || len(s.tree.From) == 0 {
		return ""
	}
	return s.tree.From[s.drivingSource()].Name
}

// buildColumns lowers the SELECT list, then appends any hidden column a HAVING
// leaf needs.
func (s *Statement) buildColumns(args []any) error {
	if scalar := s.scalarStatement(); scalar != nil {
		return scalar.buildColumns(s, args)
	}
	name := 0
	for i := range s.tree.Columns {
		col := &s.tree.Columns[i]
		relation := relationBinding{}
		if col.Path != nil {
			relation = s.relationBindingForSource(col.Path.Source)
		}
		if s.hasRelationBinding() && col.Agg == sqlast.AggNone &&
			col.Path != nil && len(col.Path.Segments) == 0 {
			for ordinal := range relation.names {
				s.q.columns = append(s.q.columns, Column{
					spec:   relation.ordinalSpec[ordinal],
					header: s.names[name],
				})
				name++
			}
			continue
		}
		s.q.columns = append(s.q.columns, Column{
			agg:     aggKind(col.Agg),
			spec:    s.spec(col.Path),
			header:  s.names[name],
			argType: pathSQLType(col.Path),
		})
		name++
	}
	return nil
}

// buildGroupBy lowers GROUP BY.
func (s *Statement) buildGroupBy() error {
	s.q.groupOrders = nil
	for _, key := range s.tree.GroupBy {
		relation := relationBinding{}
		if key != nil {
			relation = s.relationBindingForSource(key.Source)
		}
		if s.hasRelationBinding() && key != nil &&
			len(key.Segments) == 0 {
			s.q.groupBy = append(s.q.groupBy, relation.ordinalSpec...)
			continue
		}
		idx := len(s.q.groupBy)
		s.q.groupBy = append(s.q.groupBy, s.spec(key))
		if key != nil {
			if sem := semanticOrderOf(key.Type); sem != semanticDefault {
				if len(s.q.groupOrders) <= idx {
					next := make([]semanticOrder, idx+1)
					copy(next, s.q.groupOrders)
					s.q.groupOrders = next
				}
				s.q.groupOrders[idx] = sem
			}
		}
	}
	return nil
}

// buildOrderBy lowers ORDER BY.
//
// NULL sorts last ascending and first descending, as in PostgreSQL. NULLS FIRST
// and NULLS LAST override that in every sort path through Direction.
func (s *Statement) buildOrderBy() error {
	if scalar := s.scalarStatement(); scalar != nil && scalar.ordered != nil {
		return nil
	}
	for i := range s.tree.OrderBy {
		term := &s.tree.OrderBy[i]
		path := term.Path
		if term.Output != 0 {
			output := term.Output - 1
			if output < 0 || output >= len(s.tree.Columns) {
				return fmt.Errorf("query: ORDER BY output is outside the SELECT list")
			}
			column := &s.tree.Columns[output]
			if column.Path == nil || column.Scalar != nil ||
				column.Window != nil || column.Agg != sqlast.AggNone {
				return fmt.Errorf("query: ORDER BY output requires a missing post-output stage")
			}
			path = column.Path
		}
		if path == nil {
			return fmt.Errorf("query: malformed ORDER BY path")
		}
		dir := sqlOrderDirection(term.Desc, term.Nulls)
		s.q.orderBy = append(s.q.orderBy, orderSpec{path: s.spec(path), dir: dir, sem: semanticOrderOf(path.Type)})
	}
	return nil
}

// buildLimit resolves LIMIT and OFFSET, deciding which of them the plan can
// carry and which the cursor has to apply.
//
// The engine's plan has a limit and no offset, so OFFSET is always the
// cursor's. LIMIT is pushed into the plan as offset+limit whenever nothing
// drops rows after execution, because the plan stopping at offset+limit leaves
// exactly limit rows behind once the cursor has skipped offset of them. A
// HAVING clause does drop rows after execution, so it takes the pushdown away
// entirely: a plan that stopped early would be cutting rows the filter had not
// yet had the chance to reject.
func (s *Statement) buildLimit(args []any) error {
	s.offset, s.limit, s.hasLimit = 0, 0, false
	s.driverLimit = (s.tree.Having != nil || s.scalarStatement() != nil) && s.window() == nil
	if s.tree.Offset != nil {
		n, err := rowCount(s.tree.Offset, args, "OFFSET")
		if err != nil {
			return err
		}
		s.offset = n
	}
	if s.tree.Limit != nil {
		n, err := rowCount(s.tree.Limit, args, "LIMIT")
		if err != nil {
			return err
		}
		s.limit, s.hasLimit = n, true
	}
	if s.subqueryLimit > 0 &&
		(!s.hasLimit || s.limit > int(s.subqueryLimit)) {
		s.limit, s.hasLimit = int(s.subqueryLimit), true
	}
	if s.hasLimit && !s.driverLimit {
		bound := s.offset + s.limit
		if bound < s.offset {
			bound = math.MaxInt // offset+limit overflowed; no bound is reachable
		}
		s.q.limit, s.q.hasLimit = bound, true
	}
	return nil
}

// rowCount resolves a LIMIT or OFFSET operand, which the grammar allows to be
// an integer literal or a placeholder.
func rowCount(o *sqlast.Operand, args []any, clause string) (int, error) {
	if o.Kind == sqlast.OperandNumber {
		n, ok := RowCountArgument(Number(o.Text))
		if !ok {
			return 0, fmt.Errorf("query: %s %s is not a non-negative count", clause, o.Text)
		}
		return n, nil
	}
	if o.Kind != sqlast.OperandParam {
		return 0, fmt.Errorf("query: %s must be an integer or a placeholder", clause)
	}
	if o.Ordinal < 0 || o.Ordinal >= len(args) {
		return 0, fmt.Errorf("query: %s has no argument for its placeholder", clause)
	}
	arg := args[o.Ordinal]
	if n, ok := RowCountArgument(arg); ok {
		return n, nil
	}
	switch v := arg.(type) {
	case *int64:
		if v != nil {
			arg = *v
		}
	case *Number:
		if v != nil {
			arg = *v
		}
	}
	switch v := arg.(type) {
	case nil, *int64, *Number:
		return 0, fmt.Errorf("query: %s was bound to NULL; a row count cannot be NULL", clause)
	case int, int32, int64, uint64:
		return 0, fmt.Errorf("query: %s was bound to %d, which is not a non-negative count", clause, v)
	case Number:
		return 0, fmt.Errorf("query: %s was bound to %q, which is not a non-negative count", clause, v)
	case vibejson.RawValue:
		if raw, valid := v.NumberBytes(); valid {
			return 0, fmt.Errorf("query: %s was bound to %q, which is not a non-negative count", clause, raw)
		}
		return 0, fmt.Errorf(
			"query: %s was bound to a non-number vibejson.RawValue; a row count must be a non-negative integer", clause)
	default:
		return 0, fmt.Errorf("query: %s was bound to %T; a row count must be a non-negative integer", clause, arg)
	}
}

// RowCountArgument returns the row count that arg was bound to a LIMIT or an
// OFFSET as, and false when it is not one. It accepts every form in which the
// drivers bind a number.
func RowCountArgument(arg any) (int, bool) {
	var n int64
	ok := true
	switch v := arg.(type) {
	case int64:
		n = v
	case *int64:
		if v == nil {
			return 0, false
		}
		n = *v
	case int:
		n = int64(v)
	case int32:
		n = int64(v)
	case uint64:
		n, ok = int64(v), v <= math.MaxInt64
	case Number:
		n, ok = int64Spelling(string(v))
	case *Number:
		if v == nil {
			return 0, false
		}
		n, ok = int64Spelling(string(*v))
	case vibejson.RawValue:
		var raw []byte
		if raw, ok = v.NumberBytes(); ok {
			n, ok = int64Spelling(byteview.String(raw))
		}
	default:
		return 0, false
	}
	return int(n), ok && n >= 0 && int64(int(n)) == n
}

// --- joins -----------------------------------------------------------------

// buildJoins lowers the JOIN clauses.
//
// Every clause declares its SQL alias with [Join.As], and that declaration is
// what selects the operator. With an alias the clause is SQL's inner join: the
// joined table's columns are readable as "alias.path" and the result
// carries one row per matching pair. Without one it would be the engine's
// semi-join, which returns no joined column and emits the driving row once —
// not what JOIN means. So the alias is never omitted, and the one case where
// the cheaper operator is still correct is left to the planner, which takes it
// under a proof: a clause joining on the joined table's primary key
// matches at most one document, so when nothing reads the joined side the two
// operators select the same rows.
//
// Two restrictions remain, and both are refused rather than approximated.
// A chained join — one whose ON names a table other than the FROM one —
// has no plan, because the engine crosses the driving table with one
// clause's matches and not with another clause's output. And only one clause
// per statement may fan out, because a second would be a cross product of two
// match sets that this expansion does not build.
func (s *Statement) buildJoins(args []any) error {
	if err := s.buildDecorrelatedExists(args); err != nil {
		return err
	}
	if len(s.tree.From) == 1 {
		return s.buildWhere(args)
	}
	if s.relationJoin() != nil {
		return s.buildGeneralizedWhere(args)
	}
	if s.swapLegacyJoin {
		joined := &s.tree.From[0]
		if err := s.checkAlias(joined.Alias); err != nil {
			return err
		}
		cond := s.tree.From[1].On
		// Swapped 2-way physical INNER JOIN: From[1] drives (probes) and
		// From[0] is the smaller build side.
		join := JoinOn(joined.Name, s.spec(cond.Right), s.localSpec(cond.Left))
		join.origin = joinOriginSQL
		join.sem = mergeSemanticOrder(semanticOrderOf(cond.Left.Type), semanticOrderOf(cond.Right.Type))
		s.q.joins = append(s.q.joins, join.As(joined.Alias))
		return s.buildWhere(args)
	}
	for i := 1; i < len(s.tree.From); i++ {
		ref := &s.tree.From[i]
		if err := s.checkAlias(ref.Alias); err != nil {
			return err
		}
		cond := ref.On
		if cond.Left.Source != 0 {
			return fmt.Errorf(
				"query: ON matches %q against %q, but this engine joins every table "+
					"against the FROM table %q; a chained join has no plan",
				s.tree.From[cond.Left.Source].Alias, ref.Alias, s.tree.From[0].Alias)
		}
		// JoinOn takes the driving path first and the joined path second, which
		// is the reverse of the order "ON o.user_id = u.id" writes them in; the
		// parser has already normalized the condition so Left is always the
		// side already in scope and Right the side this clause adds.
		join := JoinOn(ref.Name, s.spec(cond.Left), s.localSpec(cond.Right))
		if ref.Join == sqlast.JoinLeft {
			join = LeftJoinOn(ref.Name, s.spec(cond.Left), s.localSpec(cond.Right))
		}
		join.origin = joinOriginSQL
		join.sem = mergeSemanticOrder(semanticOrderOf(cond.Left.Type), semanticOrderOf(cond.Right.Type))
		s.q.joins = append(s.q.joins, join.As(ref.Alias))
	}
	if err := s.checkSingleFanOut(); err != nil {
		return err
	}
	return s.buildWhere(args)
}

// buildGeneralizedWhere evaluates WHERE against the completed flattened join
// relation. ON residuals and outer-row extension have already happened, which
// is the ordering SQL requires and permits predicates spanning any source.
func (s *Statement) finishOuterWhere(base int) {
	outer := s.stack[base:]
	switch len(outer) {
	case 0:
	case 1:
		s.q.where, s.q.hasWhere = outer[0], true
	default:
		kids := s.c.operands(len(outer))
		kids = append(kids, outer...)
		s.q.where, s.q.hasWhere = Predicate{kind: predAnd, kids: kids}, true
	}
}

func (s *Statement) buildGeneralizedWhere(args []any) error {
	if s.tree.Where == nil {
		return nil
	}
	conjuncts := []*sqlast.Expr{s.tree.Where}
	if s.tree.Where.Kind == sqlast.ExprAnd {
		conjuncts = s.tree.Where.Kids
	}
	base := len(s.stack)
	defer func() { s.stack = s.stack[:base] }()
	for _, conjunct := range conjuncts {
		// Scalar predicates consume the completed join through the shared
		// scalar row stage, just as they do for the storage-aware join path.
		if scalar := s.scalarStatement(); scalar != nil && scalar.ownsWhere(conjunct) {
			continue
		}
		pred, err := s.lowerNode(conjunct, true, args)
		if err != nil {
			return err
		}
		s.stack = append(s.stack, pred)
	}
	s.finishOuterWhere(base)
	return nil
}

// checkAlias refuses a range-variable name the engine's path language cannot
// carry.
//
// The engine resolves a qualified path by splitting at its first dot and
// matching the head against a declared alias, and treats any spec beginning
// with a slash as a JSON Pointer rooted at the driving document. A quoted alias
// holding either byte therefore renders into a path the engine reads as
// something else — 'JOIN j AS "o.x"' makes "o.x".b render as "o.x.b", whose
// head is "o", which no clause declared, so the whole thing is read as a nested
// field of the driving table and every row projects null. That is a wrong
// answer with no error, which is the one outcome worth spending a check on.
//
// Refusing is the right repair rather than escaping the alias, because the
// alias is a name the author chose and can change, while an escaping scheme
// would be a second path language for the sake of a spelling nobody needs.
func (s *Statement) checkAlias(alias string) error {
	for i := 0; i < len(alias); i++ {
		if alias[i] == '.' || alias[i] == '/' {
			return fmt.Errorf(
				"query: the range variable %q contains %q, which this engine's path language "+
					"uses to separate segments and to mark a JSON Pointer; a qualified path "+
					"would resolve to something else, so choose an alias without it",
				alias, string(alias[i]))
		}
	}
	return nil
}

// checkSingleFanOut refuses a statement whose plan would need two pair spaces.
//
// The engine enforces this too, and would report it; the check exists here so
// the message names the aliases the author wrote rather than the slot indices
// the plan uses. The condition is read off the parsed statement, which is the
// same thing the lowering is about to emit, so the two cannot disagree about
// which clauses fan out.
func (s *Statement) checkSingleFanOut() error {
	first := -1
	for i := 1; i < len(s.tree.From); i++ {
		if !s.fansOut(i) {
			continue
		}
		if first >= 0 {
			return fmt.Errorf(
				"query: joining %q and %q both produce rows, and one statement may expand "+
					"only once; the pair space of two fanning joins is a cross product this "+
					"engine does not build",
				s.tree.From[first].Alias, s.tree.From[i].Alias)
		}
		first = i
	}
	return nil
}

// fansOut reports whether the clause at index i produces one row per matching
// pair rather than merely filtering.
//
// A clause fans out unless the planner can prove the cheaper operator answers
// the same question, and it can prove that in exactly one case: joining on the
// joined table's primary key matches at most one document per driving row,
// so if nothing outside the join clause reads the joined side, one row per pair
// and one row per driving row are the same rows.
func (s *Statement) fansOut(i int) bool {
	if s.localSpec(s.tree.From[i].On.Right) != JoinKey {
		return true
	}
	return s.reads(i)
}

// reads reports whether any clause outside the join itself names the table
// at index i. A WHERE condition over it does not count: lowering moves that
// into the clause's own filter, where it narrows the joined side before the
// pairing rather than reading a column of the result.
func (s *Statement) reads(i int) bool {
	if runtime := s.scalarStatement(); runtime != nil {
		for _, dep := range runtime.deps {
			if dep.path != nil && dep.path.Source == i {
				return true
			}
		}
		for _, dep := range runtime.semanticDeps {
			if dep.path != nil && dep.path.Source == i {
				return true
			}
		}
	}
	for j := range s.tree.Columns {
		if path := s.tree.Columns[j].Path; path != nil && path.Source == i {
			return true
		}
	}
	for _, key := range s.tree.GroupBy {
		if key.Source == i {
			return true
		}
	}
	for j := range s.tree.OrderBy {
		if path := s.tree.OrderBy[j].Path; path != nil && path.Source == i {
			return true
		}
	}
	return false
}

// buildWhere lowers WHERE, moving the conditions that read a joined table
// into that join clause's own filter.
//
// # Why the move is necessary, and exactly when it is sound
//
// SQL writes every condition in one WHERE, including the ones that narrow a
// joined table. The engine has no operator for that: a joined column does
// not exist during the filter phase, which runs before the pairs that would
// give it a row to be indexed by, so it refuses a WHERE that reads one and says
// to use the clause's own filter instead. It refuses rather than rewriting
// because the rewrite is sound only sometimes, and a rewrite that is sound only
// sometimes returns wrong rows the rest of the time without erroring.
//
// The rewrite is sound for a top-level conjunct of WHERE that names one joined
// table and nothing else. The argument is short. WHERE keeps the pairs
// every top-level conjunct is TRUE on; a conjunct P reading only the joined
// side is TRUE of a pair (d, j) exactly when P(j) holds, so it partitions the
// pairs by their joined document alone. Filtering the joined table by P
// before the pairing removes exactly the documents j with not-P(j), and so
// removes exactly the pairs the conjunct would have rejected. The two orders
// select the same pairs. Nothing in that depends on P's shape, so a negation,
// a disjunction, or a null test inside P is fine — what matters is only that P
// sits at the top of the conjunction, where "the pairs WHERE keeps" is the
// intersection of what each conjunct keeps.
//
// It is not sound anywhere else, and the two ways out are refused. Under an OR,
// the condition no longer partitions by the joined document: "u.a = 1 OR
// o.b = 2" keeps a pair whose joined document fails the second test, so
// removing that document before the pairing would drop a row SQL keeps. Under a
// NOT that also covers a driving column, the same thing happens through De
// Morgan. Both of those are conjuncts naming two tables, so the single
// check below — a conjunct must name one table — is the whole rule, and it
// is a check on the conjunct rather than on the shape of what is inside it.
//
// This lowering can apply the rule where the engine could not, because it still
// has the statement: it knows which nodes are top-level conjuncts of WHERE,
// which the engine's compiled predicate no longer distinguishes from any other
// conjunction it may have folded or hoisted.
func (s *Statement) buildWhere(args []any) error {
	if s.tree.Where == nil {
		return nil
	}
	conjuncts := []*sqlast.Expr{s.tree.Where}
	if s.tree.Where.Kind == sqlast.ExprAnd {
		conjuncts = s.tree.Where.Kids
	}
	base := len(s.stack)
	defer func() { s.stack = s.stack[:base] }()
	for _, conjunct := range conjuncts {
		if s.decorrelatedExistsFor(conjunct) != nil {
			// The hidden semi/anti join or grouped mark installed above is the
			// complete proven replacement for this exact authored conjunct.
			continue
		}
		if scalar := s.scalarStatement(); scalar != nil && scalar.ownsWhere(conjunct) {
			continue
		}
		source, mixed := exprSource(conjunct)
		if mixed {
			return fmt.Errorf(
				"query: a WHERE condition reads two tables at once; this engine tests " +
					"each table separately, and a condition spanning both is only " +
					"equivalent to doing so when it is one of WHERE's top-level ANDed terms " +
					"over a single table")
		}
		// A joined conjunct is lowered in the joined table's own
		// namespace, where its paths are bare rather than alias-qualified,
		// because the clause's filter compiles against that table alone
		// and Join.Where's contract is a path relative to it.
		//
		// The qualified spelling happens to work today — the inner plan's path
		// registry runs alias resolution too, strips the leading alias, and
		// ignores the slot it resolved — so this is not repairing a bug. It is
		// declining to depend on a coincidence in a layer whose job is to
		// compile paths against one table.
		isJoined := source > 0
		if s.swapLegacyJoin {
			isJoined = source == 0
		}
		s.joinFilter = isJoined
		pred, err := s.lowerNode(conjunct, true, args)
		s.joinFilter = false
		if err != nil {
			return err
		}
		if !isJoined {
			s.stack = append(s.stack, pred)
			continue
		}
		if s.swapLegacyJoin {
			if err := s.narrowJoin(1, pred); err != nil {
				return err
			}
			continue
		}
		if s.tree.From[source].Join == sqlast.JoinLeft {
			return fmt.Errorf(
				"query: WHERE reads %q, the nullable side of a LEFT JOIN; "+
					"post-join predicates are not supported yet, so put the condition "+
					"on the preserved table or omit it",
				s.tree.From[source].Alias)
		}
		if err := s.narrowJoin(source, pred); err != nil {
			return err
		}
	}
	s.finishOuterWhere(base)
	return nil
}

// narrowJoin conjoins pred onto the inner filter of the join at source index i.
func (s *Statement) narrowJoin(i int, pred Predicate) error {
	j := &s.q.joins[i-1]
	if !j.hasWhere {
		j.where, j.hasWhere = pred, true
		return nil
	}
	j.where = Predicate{kind: predAnd, kids: s.c.pair(j.where, pred)}
	return nil
}

// exprSource answers the single range variable a predicate reads, and whether
// it reads more than one. A predicate that reads no path at all — an empty
// boolean node — answers -1, which callers treat as the driving table.
func exprSource(e *sqlast.Expr) (source int, mixed bool) {
	source = -1
	var walk func(*sqlast.Expr)
	walk = func(e *sqlast.Expr) {
		if mixed {
			return
		}
		for _, kid := range e.Kids {
			walk(kid)
		}
		for _, path := range []*sqlast.PathExpr{e.Path, e.RightPath} {
			if path == nil {
				continue
			}
			switch {
			case source < 0:
				source = path.Source
			case source != path.Source:
				mixed = true
			}
		}
	}
	walk(e)
	return source, mixed
}
