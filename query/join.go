package query

import (
	"fmt"
)

// Cross-table equi-joins.
//
// One clause has two deliberate execution shapes. If no selected, filtered,
// grouped, or ordered path reads the joined alias, it is a semi-join: it asks
// only whether a partner exists, so duplicate inner matches keep an outer row
// once. If the query reads the alias, it is an inner join: every matching pair
// becomes an output row and the fan-out build preserves source order. The
// compiler chooses from actual path use, so the cheaper existential plan is an
// optimization of the same clause rather than a second query operator.
//
// # Why the strategy is measured rather than estimated
//
// Choosing a driving side is the hard part of any join planner, and doing it
// well normally needs cardinality statistics. This engine has none, and the
// cost changes sharply across storage and path shapes an estimator cannot see.
// A planner that guessed would therefore be wrong on exactly the shapes it
// could not distinguish. The measured cost tables live in
// docs/performance.md.
//
// So nothing is estimated. The inner side runs first, its join-key values are
// collected, and the collection stops the moment it passes a threshold:
//
//   - Under the threshold the values are pushed into the outer predicate as a
//     membership. That is the existing [In] machinery — a sorted, deduplicated
//     set searched per row, lowering to one mask intersection when the outer
//     path carries a declared exact index — and it is the reason the values are
//     collected at all.
//   - Over the threshold the membership is abandoned unbuilt and the join runs
//     as a lookup: scan the outer, probe the inner once per row. A primary-key
//     probe uses the heap table's key map or the durable table's
//     ordered primary without a build side; the bounded collection work already
//     spent is the price of learning which side to drive, and it is bounded
//     precisely because the threshold stops it.
//
// The choice changes the cost and never the answer. Both branches evaluate the
// same existential test over the same values, which is what makes forcing the
// threshold to either extreme a real differential rather than a smoke test.
//
// # Why a join must name a database snapshot
//
// Both sides are read from one coherent database snapshot: a
// [store.DatabaseSnapshot] through [FromDatabase], or its durable counterpart
// through [FromFileDatabase]. Resolving the inner table against a
// separately taken snapshot would let the outer side reference a state it
// never saw — generation 7 of orders joined against generation 12 of
// customers, two states that never coexisted — and no amount of care at the
// call site would make that visible. It is therefore not expressible: the
// inner table is resolved by name out of the same snapshot the driving
// side came from, and single-table sources such as [FromSnapshot] and
// [FromFile] reject a plan that has a join.

// JoinKey is the inner-path spelling that names the inner table's primary
// key rather than a field of its documents. It is the common foreign-key
// shape — an outer document holding the key of an inner one — and the only
// shape with an O(1) probe, which is what lets a join over it fall back to a
// lookup instead of materializing a membership.
const JoinKey = "$key"

// joinPrimaryKey is the inner-column index that stands for [JoinKey]. It is
// negative so it can never be mistaken for a registered value column.
const joinPrimaryKey = -1

// A Join is one equi-join clause. It matches an outer row when the inner
// table holds a document that satisfies the clause's filter and whose
// join key equals the outer row's value at the outer path.
//
// Without a read of its alias it is an existential filter; with one it expands
// every matching pair as an inner join. The zero Join names no table and
// is rejected at compile.
type Join struct {
	collection string
	alias      string
	outerPath  string
	innerPath  string
	where      Predicate
	hasWhere   bool
	left       bool
	// anti asks the internal SQL decorrelator for existential negation. It is
	// intentionally not exposed by the builder: NOT EXISTS is proved from the
	// parsed correlation graph before this bit can be set, while a general
	// public anti-join would need a larger null-aware contract.
	anti bool
	// origin distinguishes an authored builder join from a proof-backed hidden
	// SQL operator. Execution does not branch on it; EXPLAIN uses it to make the
	// decorrelation decision observable. The high bits carry the cold catalog
	// domain proof for SQL-created joins, preserving the pre-existing one-byte
	// layout on 32-bit targets as well as native builds.
	origin joinOrigin
	sem    semanticOrder
}

type joinOrigin uint8

const (
	joinOriginAuthored joinOrigin = iota
	joinOriginDecorrelatedExists
	// joinOriginSQL identifies the storage-aware JOIN selected by SQL lowering.
	// The byte already exists in Join and planJoin; the distinct value lets the
	// executor retain PostgreSQL's comparison-domain semantics without adding
	// fields to either hot plan shape or changing builder joins.
	joinOriginSQL
)

const joinOriginMask joinOrigin = 0x03

func bareJoinOrigin(origin joinOrigin) joinOrigin {
	return origin & joinOriginMask
}

func joinSQLDomain(origin joinOrigin) SQLPathDomain {
	return SQLPathDomain(uint8(origin) >> 2)
}

func withJoinSQLDomain(origin joinOrigin, domain SQLPathDomain) joinOrigin {
	return bareJoinOrigin(origin) | joinOrigin(uint8(domain)<<2)
}

func strictSQLJoinOrigin(origin joinOrigin) bool {
	origin = bareJoinOrigin(origin)
	return origin == joinOriginSQL || origin == joinOriginDecorrelatedExists
}

// JoinOn builds an equi-join against table, matching each outer row's
// value at outerPath against innerPath in the inner table. innerPath is
// either [JoinKey], naming the inner table's primary key, or a path spec
// in the same syntax as [Path]. Reading an alias declared with [Join.As]
// requests pair-producing inner-join semantics; otherwise the clause is a
// semi-join filter.
//
// A null or absent value on either side matches nothing, the rule [Cmp] and
// [In] already apply: "unknown" is not a join key.
//
//	q := query.Select(query.Path("id")).
//		Join(query.JoinOn("customers", "customer_id", query.JoinKey).
//			Where(query.Cmp("tier", query.Eq, "pro")))
func JoinOn(collection, outerPath, innerPath string) Join {
	return Join{collection: collection, outerPath: outerPath, innerPath: innerPath}
}

// LeftJoinOn builds a left outer equi-join. Every driving row contributes at
// least one result row; when no joined document matches, columns read through
// the joined alias are NULL.
func LeftJoinOn(collection, outerPath, innerPath string) Join {
	return Join{
		collection: collection,
		outerPath:  outerPath,
		innerPath:  innerPath,
		left:       true,
	}
}

// Where narrows the inner table to the documents satisfying p. Without it
// every inner document is a candidate match. A later Where replaces an earlier
// one, matching [Query.Where].
func (j Join) Where(p Predicate) Join {
	j.where = p
	j.hasWhere = true
	return j
}

// As names the joined table, so the rest of the query can read its
// columns. A path whose leading dotted segment is a declared alias resolves to
// that table: with As("o"), Path("o.total") projects the joined
// document's total and Path("total") still projects the driving document's.
//
// Declaring an alias is what turns a semi-join into an inner join. Without one
// no column can name the joined side, the clause can only filter, and the
// planner keeps the semi-join machinery — which is strictly faster, because it
// never has to produce the matching rows, only decide that they exist. With
// one, and with some column actually reading it, the clause fans out: the
// result carries one row per matching (driving, joined) pair, which is SQL's
// inner join. Declaring an alias nothing reads changes nothing.
//
//	q := query.Select(query.Path("name"), query.Path("o.total")).
//		Join(query.JoinOn("orders", "id", "user_id").As("o"))
//
// An alias must not collide with another clause's alias. It may collide with a
// field name in the driving table, and then it wins — the same rule SQL
// applies, and the only one available to an engine with no schema to consult.
func (j Join) As(alias string) Join {
	j.alias = alias
	return j
}

// Join adds semi-join clauses to q. Clauses conjoin: a row survives only if
// every clause finds a match, and they are evaluated after the query's own
// WHERE so a cheap local filter is never paid for twice.
//
// A query with a join must be executed against [FromDatabase] or
// [FromFileDatabase], whose database snapshot resolves the inner tables
// at the same instant the driving side was captured.
func (q *Query) Join(joins ...Join) *Query {
	q.joins = append(q.joins, joins...)
	return q
}

// A planJoin is one compiled semi-join clause. It carries no values: the set
// the outer predicate tests against is discovered at execution and lives in the
// executing [Workspace] at slot.
type planJoin struct {
	// table is the inner table's catalog name, resolved against the
	// DatabaseSnapshot the driving side came from.
	collection string
	// inner is the inner side's compiled predicate plus the value columns it
	// and the join-key projection read. It has no select list, grouping, or
	// ordering: a semi-join asks only which inner rows exist.
	inner *plan
	// outerPath is the value-column index of the outer join key.
	outerPath int
	// innerPath is the inner value-column index of the join key, or
	// joinPrimaryKey when the join matches the inner table's key.
	innerPath int
	// slot is the membership binding the outer predicate's predInBound node
	// reads, and the index of this clause's storage in Workspace.joins.
	slot int
	// aliased records that the clause declared a name for its table,
	// which is what says the query wants SQL's inner join rather than this
	// engine's filter. It is kept separately from fanOut because the two are
	// different questions: this one is what the query asked for, and fanOut is
	// how the planner decided to answer it.
	aliased bool
	// fanOut is the shape execution takes. True produces one row per matching
	// pair and needs the build side; false keeps the semi-join, whose binder
	// chooses between its own measured strategies. See planJoinColumns for the
	// one case where an aliased clause can still take the cheaper shape.
	fanOut bool
	// left preserves a driving row whose build-side probe finds no partner and
	// null-extends every column read from the joined table.
	left bool
	// anti negates the existential leaf while retaining the exact same adaptive
	// membership/lookup binding. The inner side is still evaluated once.
	anti   bool
	origin joinOrigin
	sem    semanticOrder
	// innerCols are the value-column indexes this clause's table fills,
	// in the shared column space. They are extracted after the pairs exist,
	// addressed by the joined row of each pair.
	innerCols []int
	// innerNums are the same for the numeric columns an aggregate reduces.
	innerNums []int
}

// --- compilation -----------------------------------------------------------

// compileJoins lowers q's join clauses into p and returns the predicate nodes
// that read their bindings, for the caller to conjoin onto the outer WHERE.
//
// The nodes are returned rather than installed here because their placement is
// a cost decision: a join leaf is the most expensive test in the tree — under a
// lookup binding it is a hash probe and a document decode — so it belongs after
// every local conjunct, where a cheap filter has already rejected the row.
func (c *compiler) compileJoins(q *Query, p *plan, values *pathRegistry) ([]*compiledPredicate, error) {
	if len(q.joins) == 0 {
		return nil, nil
	}
	p.joins = reserve(c.planJoins[:0], len(q.joins))
	nodes := c.kids.alloc(len(q.joins))[:0]
	for i, j := range q.joins {
		compiled, err := c.compileJoin(j, i, values)
		if err != nil {
			return nil, err
		}
		p.joins = append(p.joins, compiled)
		if !compiled.left {
			kind := predInBound
			if strictSQLJoinOrigin(compiled.origin) {
				kind = predSQLInBound
				if compiled.anti {
					kind = predSQLAntiBound
				}
			} else if compiled.anti {
				kind = predAntiBound
			}
			node := c.nodes.one()
			*node = compiledPredicate{
				kind: kind, sem: compiled.sem, col: compiled.outerPath, op: Eq, slot: compiled.slot,
			}
			if kind == predSQLInBound || kind == predSQLAntiBound {
				node.lit.ival = int64(bareJoinOrigin(compiled.origin))
			}
			nodes = append(nodes, node)
		}
	}
	c.planJoins = p.joins
	return nodes, nil
}

// hasSQLJoinComparison is the no-I/O planner guard for runtime-typed legacy
// SQL joins. Candidate pruning anywhere in the driving predicate could remove
// a row whose ON comparison must report 42883, and LEFT JOIN has no predicate
// leaf of its own, so the plan's cold join metadata is the authoritative test.
func (p *plan) hasSQLJoinComparison() bool {
	for i := range p.joins {
		if p.joins[i].runtimeSQLJoinComparison() {
			return true
		}
	}
	return false
}

func (join *planJoin) runtimeSQLJoinComparison() bool {
	if join == nil {
		return false
	}
	origin := bareJoinOrigin(join.origin)
	return origin == joinOriginSQL ||
		(origin == joinOriginDecorrelatedExists &&
			joinSQLDomain(join.origin) == SQLPathDomainUnknown)
}

// validateSQLJoinOuterDomains resolves every runtime-typed SQL join operator
// over the complete driving range before WHERE can short-circuit a row. The
// columns are already filter columns because every join key is registered as
// one; this pass therefore adds no extraction or storage and is absent from
// builder joins and catalog-proven decorrelations. Row-major order preserves
// the serial evaluator's first-error rule, including when parallel workers own
// disjoint ascending ranges or durable batches complete out of order.
func (p *plan) validateSQLJoinOuterDomains(
	cols [][]scalar,
	binds []joinBinding,
	lo, hi int,
	cancel *CancelFlag,
) error {
	if !p.hasSQLJoinComparison() {
		return nil
	}
	for row := lo; row < hi; row++ {
		if err := cancel.checkpoint(row - lo); err != nil {
			return err
		}
		for i := range p.joins {
			join := &p.joins[i]
			if !join.runtimeSQLJoinComparison() {
				continue
			}
			if err := binds[join.slot].sqlComparisonError(
				cols[join.outerPath][row], join.slot,
				bareJoinOrigin(join.origin),
			); err != nil {
				return err
			}
		}
	}
	return cancel.err()
}

// conjoin ANDs the join leaves onto an existing WHERE, collapsing the two
// degenerate shapes so a plan is the same whether or not the query also had a
// filter of its own: no filter and one join is that join's leaf, and a filter
// that was already a conjunction absorbs the leaves rather than nesting a
// second And the evaluator would have to descend through per row.
func (c *compiler) conjoin(where *compiledPredicate, nodes []*compiledPredicate) *compiledPredicate {
	if where == nil {
		if len(nodes) == 1 {
			return nodes[0]
		}
		cp := c.nodes.one()
		*cp = compiledPredicate{kind: predAnd, kids: nodes}
		return cp
	}
	existing := 1
	if where.kind == predAnd {
		existing = len(where.kids)
	}
	kids := c.kids.alloc(existing + len(nodes))[:0]
	if where.kind == predAnd {
		kids = append(kids, where.kids...)
	} else {
		kids = append(kids, where)
	}
	kids = append(kids, nodes...)
	cp := c.nodes.one()
	*cp = compiledPredicate{kind: predAnd, kids: kids}
	return cp
}

func (c *compiler) compileJoin(j Join, index int, values *pathRegistry) (planJoin, error) {
	if j.collection == "" {
		return planJoin{}, fmt.Errorf(
			"query: join[%d]: a join names the table to match against; set \"from\"", index)
	}
	if j.outerPath == "" {
		return planJoin{}, fmt.Errorf(
			"query: join[%d]: the outer side of \"on\" must name a path, not the whole document", index)
	}
	if j.innerPath == "" {
		return planJoin{}, fmt.Errorf(
			"query: join[%d]: the inner side of \"on\" must name a path or %q, not the whole document",
			index, JoinKey)
	}
	outer, err := c.addPath(values, j.outerPath)
	if err != nil {
		return planJoin{}, err
	}

	// The inner side gets its own path registry and its own plan. Sharing the
	// outer's would make one table's column indexes address the other's
	// documents, which is the kind of mistake that produces plausible wrong
	// answers rather than a failure.
	inner := c.joinRegistry(index)
	innerPath := joinPrimaryKey
	if j.innerPath != JoinKey {
		if innerPath, err = c.addPath(inner, j.innerPath); err != nil {
			return planJoin{}, err
		}
	}
	ip := c.joinPlan(index)
	// The column lists are taken back before the plan is zeroed, so a warmed
	// recompile refills them rather than allocating new ones.
	cols := ip.filterCols[:0]
	outCols := ip.columns[:0]
	*ip = plan{}
	if j.hasWhere {
		if ip.where, err = c.compilePredicate(j.where, inner); err != nil {
			return planJoin{}, err
		}
	}
	ip.runtimeSQLPaths = ip.where.hasRuntimeSQLPathComparison()
	ip.valuePaths = inner.paths
	// Every inner column is a filter column. The inner side is not late
	// materialized: its whole output is one join-key value per surviving row,
	// which the table loop reads out of a column it had to extract to
	// filter by anyway, so there is no second phase for a gather to defer to.
	for i := range ip.valuePaths {
		cols = append(cols, i)
	}
	ip.filterCols = cols
	// Declare innerPath as an output column of the inner plan so
	// columnBatchValueColMode preserves ctx.values[innerPath] for downstream
	// join consumers (observeSQLInnerKinds, drainBuild, drainCollect, and file
	// join table) even when the inner WHERE is column-batch-eligible.
	if innerPath != joinPrimaryKey {
		outCols = append(outCols, planColumn{value: innerPath, agg: aggNone})
	}
	ip.columns = outCols
	// The column lists this clause filled last time are carried into the fresh
	// value rather than left behind with it. p.joins is rebuilt from a
	// zero-length reslice of the compiler's retained array, so the planJoin at
	// this slot still holds the slices the previous compile grew — and
	// discarding them would put one allocation per compile back on a warmed
	// recompile of a clause whose joined columns anything reads, which is every
	// fan-out clause there is.
	var innerCols, innerNums []int
	if index < len(c.planJoins) {
		innerCols = c.planJoins[index].innerCols[:0]
		innerNums = c.planJoins[index].innerNums[:0]
	}
	return planJoin{
		collection: j.collection,
		aliased:    j.alias != "",
		left:       j.left,
		anti:       j.anti,
		origin:     j.origin,
		sem:        j.sem,
		inner:      ip,
		outerPath:  outer,
		innerPath:  innerPath,
		slot:       index,
		innerCols:  innerCols,
		innerNums:  innerNums,
	}, nil
}

// joinRegistry returns the reusable path registry for the index'th join. A
// reusable compiler keeps one per position so a warmed recompile of the same
// shape refills them instead of allocating; a one-shot compiler, which by
// definition never recompiles, hands back a fresh one.
func (c *compiler) joinRegistry(index int) *pathRegistry {
	if c.oneShot {
		return new(pathRegistry)
	}
	for len(c.joinRegs) <= index {
		c.joinRegs = append(c.joinRegs, new(pathRegistry))
	}
	c.joinRegs[index].reset()
	return c.joinRegs[index]
}

// joinPlan returns the reusable inner plan for the index'th join, on the same
// reasoning as joinRegistry. The plans are held behind pointers rather than in
// one slice of values so that growing the list cannot move a plan a previously
// compiled Query still points at within a single compile.
func (c *compiler) joinPlan(index int) *plan {
	if c.oneShot {
		return new(plan)
	}
	for len(c.joinPlans) <= index {
		c.joinPlans = append(c.joinPlans, new(plan))
	}
	return c.joinPlans[index]
}
