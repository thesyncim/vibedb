package query

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
)

// --- fan-out: the inner join ------------------------------------------------

// fanOutBattery returns the compiled-once fan-out shapes the differential runs.
// Every one of them names the joined table through an alias, which is what
// turns the clause from a filter into SQL's inner join.
func fanOutBattery() []*Query {
	return []*Query{
		// The shape a SQL driver produces for
		// SELECT u.name, o.total FROM users u JOIN orders o ON o.user_id = u.id
		Select(Path("id"), Path("o.code")).
			Join(JoinOn("inner", "ref", "code").As("o")),
		// The joined column alone, so a query that reads nothing from the
		// driving table still gets one row per pair.
		Select(Path("o.code")).Join(JoinOn("inner", "ref", "code").As("o")),
		// A joined column that distinguishes two documents sharing one join
		// value, which is what makes the order they come back in observable.
		Select(Path("id"), Path("o.seat")).Join(JoinOn("inner", "ref", "code").As("o")),
		Select(Path("o.seat"), Path("o.tier")).Join(JoinOn("inner", "ref", "code").As("o")),
		// The join's own driving column projected. It is a filter column — WHERE
		// reads it through the join leaf — so it exists at driving-row
		// granularity and has to be spread onto the pairs rather than read at
		// them, which is the one column class fan-out cannot gather.
		Select(Path("ref"), Path("o.seat")).Join(JoinOn("inner", "ref", "code").As("o")),
		Select(Path("active"), Path("ref"), Path("o.seat")).Where(Cmp("active", Eq, true)).
			Join(JoinOn("inner", "ref", "code").As("o")),
		Select(Path("ref"), Count()).Join(JoinOn("inner", "ref", "code").As("o")).
			GroupBy("ref").OrderBy("ref", Asc),
		// The joined clause's own filter narrows which pairs exist.
		Select(Path("id"), Path("o.tier")).
			Join(JoinOn("inner", "ref", "code").As("o").Where(Cmp("tier", Eq, "pro"))),
		Select(Path("id"), Path("o.code")).
			Join(JoinOn("inner", "ref", "code").As("o").Where(IsNull("tier"))),
		// A driving filter beside the join: it selects driving rows before any
		// pair exists, which is where an inner join's WHERE over driving
		// columns belongs.
		Select(Path("id"), Path("o.code")).Where(Cmp("active", Eq, true)).
			Join(JoinOn("inner", "ref", "code").As("o")),
		// Primary-key fan-out. At most one joined row can match, so the pair
		// count equals the semi-join's row count — and the two must agree,
		// which is what makes this the shape that catches an expansion that
		// duplicates or drops.
		Select(Path("id"), Path("k.tier")).Join(JoinOn("inner", "ref", JoinKey).As("k")),
		// Ordering by a joined column, and by a driving one, and by both.
		Select(Path("id"), Path("o.code")).
			Join(JoinOn("inner", "ref", "code").As("o")).OrderBy("o.code", Asc),
		Select(Path("id"), Path("o.code")).
			Join(JoinOn("inner", "ref", "code").As("o")).OrderBy("id", Desc).OrderBy("o.code", Asc),
		// LIMIT over pairs rather than over driving rows, which is the early
		// stop the expansion is allowed to take.
		Select(Path("id"), Path("o.code")).
			Join(JoinOn("inner", "ref", "code").As("o")).Limit(2),
		Select(Path("id"), Path("o.code")).
			Join(JoinOn("inner", "ref", "code").As("o")).OrderBy("id", Asc).Limit(3),
		// Aggregates over pairs, including over a joined numeric column.
		Select(Count()).Join(JoinOn("inner", "ref", "code").As("o")),
		Select(Count(), Sum("o.seat")).Join(JoinOn("inner", "ref", "code").As("o")),
		Select(Count(), Sum("id"), Min("o.seat"), Max("o.seat"), Avg("o.seat")).
			Join(JoinOn("inner", "ref", "code").As("o")),
		// Grouping by a joined column and by a driving one.
		Select(Path("o.tier"), Count()).
			Join(JoinOn("inner", "ref", "code").As("o")).
			GroupBy("o.tier").OrderBy("o.tier", Asc),
		Select(Path("id"), Count(), Sum("o.seat")).
			Join(JoinOn("inner", "ref", "code").As("o")).
			GroupBy("id").OrderBy("id", Asc),
		// An aliased primary-key clause nothing reads. At most one joined row
		// can match a key, so the planner is allowed to answer this with the
		// semi-join machinery — and the differential is what proves that
		// choice returns the inner join's rows and not merely plausible ones.
		Select(Path("id")).Join(JoinOn("inner", "ref", JoinKey).As("k")),
		Select(Count()).Join(JoinOn("inner", "ref", JoinKey).As("k")),
		// The same shape on a field, where the cardinalities genuinely differ
		// and COUNT(*) is the only thing that can tell them apart.
		Select(Count()).Join(JoinOn("inner", "ref", "code").As("o")),
		// A fan-out clause beside a semi-join clause: only the aliased one
		// produces pairs, and the other still filters.
		Select(Path("id"), Path("o.code")).Join(
			JoinOn("inner", "ref", "code").As("o"),
			JoinOn("inner", "ref", JoinKey),
		),
	}
}

func TestFanOutPairWorkspaceIsBoundedBeforeMaterialization(t *testing.T) {
	db := sharedFanOutDatabase(t, 16, 16)
	q := Select(Count()).Join(JoinOn("inner", "join", "join").As("i"))
	exec := Exec{Options: ExecOptions{
		JoinPairBytes: sharedFanOutBuildBytes(16),
		ResultRows:    -1,
		ResultBytes:   -1,
	}}
	err := q.RunInto(&exec, FromDatabase(db.Snapshot(), "outer"))
	var budgetErr *JoinPairBudgetError
	if !errors.As(err, &budgetErr) || !errors.Is(err, ErrJoinPairBudget) {
		t.Fatalf("error = %v, want JoinPairBudgetError", err)
	}
	if budgetErr.Pairs != 1 || len(exec.Workspace.pairInner) != 0 {
		t.Fatalf(
			"budget error/pair frontier = (%+v,%d), want first pair rejected",
			budgetErr, len(exec.Workspace.pairInner),
		)
	}
}

func TestFanOutBudgetErrorClearsPriorResult(t *testing.T) {
	db := sharedFanOutDatabase(t, 2, 2)
	source := FromDatabase(db.Snapshot(), "outer")
	q := Select(Count()).Join(JoinOn("inner", "join", "join").As("i"))
	var exec Exec
	if err := q.RunInto(&exec, source); err != nil {
		t.Fatal(err)
	}
	if exec.Result.RowCount != 1 {
		t.Fatalf("warm result has %d rows", exec.Result.RowCount)
	}
	exec.Options.JoinPairBytes = 1
	if err := q.RunInto(&exec, source); !errors.Is(err, ErrJoinPairBudget) {
		t.Fatalf("second execution error = %v, want pair budget", err)
	}
	if exec.Result.RowCount != 0 {
		t.Fatalf("failed execution exposed prior %d-row result", exec.Result.RowCount)
	}
	for i := range exec.Result.Columns {
		if len(exec.Result.Columns[i].Cells) != 0 {
			t.Fatalf(
				"failed execution retained %d visible cells in column %d",
				len(exec.Result.Columns[i].Cells), i,
			)
		}
	}
}

func TestFanOutEarlyLimitStopsAtPairBudgetWithoutSemanticError(t *testing.T) {
	db := sharedFanOutDatabase(t, 4, 4)
	q := Select(Path("id"), Path("i.seat")).
		Join(JoinOn("inner", "join", "join").As("i")).
		Limit(1)
	p, err := q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	perPair := p.joinPairBytesPerRow(&p.joins[p.fanOutJoin])
	exec := Exec{Options: ExecOptions{
		JoinPairBytes: sharedFanOutBuildBytes(4) + perPair,
		ResultRows:    -1,
		ResultBytes:   -1,
	}}
	if err := q.RunInto(&exec, FromDatabase(db.Snapshot(), "outer")); err != nil {
		t.Fatal(err)
	}
	if exec.Result.RowCount != 1 || len(exec.Workspace.pairInner) != 1 {
		t.Fatalf(
			"limited fan-out = %d result rows, %d pairs",
			exec.Result.RowCount, len(exec.Workspace.pairInner),
		)
	}
}

func TestFanOutLimitZeroBuildsNoPairWorkspace(t *testing.T) {
	db := sharedFanOutDatabase(t, 4, 32)
	q := Select(Path("id"), Path("i.seat")).
		Join(JoinOn("inner", "join", "join").As("i")).
		Limit(0)
	exec := Exec{Options: ExecOptions{
		JoinPairBytes: 1,
		ResultRows:    -1,
		ResultBytes:   -1,
	}}
	if err := q.RunInto(&exec, FromDatabase(db.Snapshot(), "outer")); err != nil {
		t.Fatal(err)
	}
	if exec.Result.RowCount != 0 || len(exec.Workspace.pairInner) != 0 {
		t.Fatalf(
			"LIMIT 0 fan-out = %d result rows, %d pairs",
			exec.Result.RowCount, len(exec.Workspace.pairInner),
		)
	}
}

func TestFanOutDecodedTextSharesPairWorkspaceBudget(t *testing.T) {
	db := sharedFanOutDatabase(t, 1, 1)
	q := Select(Path("i.label")).
		Join(JoinOn("inner", "join", "join").As("i"))
	p, err := q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	perPair := p.joinPairBytesPerRow(&p.joins[p.fanOutJoin])
	exec := Exec{Options: ExecOptions{
		JoinPairBytes: sharedFanOutBuildBytes(1) + perPair,
		ResultRows:    -1,
		ResultBytes:   -1,
	}}
	err = q.RunInto(&exec, FromDatabase(db.Snapshot(), "outer"))
	if !errors.Is(err, ErrJoinPairBudget) {
		t.Fatalf("decoded fan-out text error = %v, want pair budget", err)
	}
}

// refJoinPairs is the naive nested loop: for one driving document it walks the
// whole joined table in order and returns every document that passes the
// clause's filter and whose join key equals the driving value.
//
// It stops at nothing and indexes nothing. That is the point — it is the oracle
// the hash multimap, its chain order, and its exact-comparison recheck are all
// checked against.
func refJoinPairs(j Join, outer any, inner refTable) []any {
	var out []any
	cell := refClassify(refResolve(j.outerPath, outer))
	if cell.kind == kindNull {
		return nil // a null or absent driving key joins to nothing
	}
	for i := range inner.keys {
		if j.hasWhere && !refEval(j.where, inner.docs[i]) {
			continue
		}
		var target refScalar
		if j.innerPath == JoinKey {
			target = refScalar{kind: kindString, present: true, s: inner.keys[i]}
		} else {
			target = refClassify(refResolve(j.innerPath, inner.docs[i]))
			if target.kind == kindNull {
				continue
			}
		}
		if refCompare(cell, target) == 0 {
			out = append(out, inner.docs[i])
		}
	}
	return out
}

// refFanOut expands the driving documents into the inner join's rows: one per
// matching pair, in driving order and then joined order, each represented as
// the driving document's fields with the alias bound to the joined document.
//
// Representing a pair as one merged document is what lets the whole existing
// reference executor run over it unchanged. The engine resolves "o.total" by
// declaring an alias and routing the path to another collection; the reference
// resolves it by walking a dotted path into a nested map. Neither knows how the
// other does it, and the alias-wins rule falls out of the merge order rather
// than being restated.
func (q *Query) refFanOut(docs []any, inner refTable) []any {
	fan := -1
	for i, j := range q.joins {
		if j.alias != "" {
			fan = i
		}
	}
	if fan < 0 {
		return docs
	}
	var out []any
	for _, doc := range docs {
		// Every other clause is a semi-join and still filters.
		filtered := false
		for i, j := range q.joins {
			if i != fan && !refJoinMatches(j, doc, inner) {
				filtered = true
				break
			}
		}
		if filtered {
			continue
		}
		for _, partner := range refJoinPairs(q.joins[fan], doc, inner) {
			merged := map[string]any{}
			if fields, ok := doc.(map[string]any); ok {
				for k, v := range fields {
					merged[k] = v
				}
			}
			// Written last on purpose: a declared alias wins over a driving
			// field of the same name, which is the engine's documented rule.
			merged[q.joins[fan].alias] = partner
			out = append(out, merged)
		}
	}
	return out
}

func TestExhaustiveFanOutJoinDifferential(t *testing.T) {
	outers := enumerateStrings(outerJoinPool, joinIterations(3, 2), 1)
	inners := enumerateInnerTables(len(innerJoinPool), joinIterations(3, 2))
	battery := fanOutBattery()

	checks, pairs := 0, uint64(0)
	for _, outerDocs := range outers {
		decodedOuter := decodeDocs(t, asBytes(outerDocs))
		for _, innerRows := range inners {
			reference := newRefTable(t, innerRows)
			for _, indexed := range joinIndexModes {
				db := buildJoinDatabase(t, outerDocs, innerRows, indexed)
				catalog := db.Snapshot()
				for _, workers := range []int{1, 4} {
					var e Exec
					e.Options.Workers = workers
					for qi, q := range battery {
						if err := q.RunInto(&e, FromDatabase(catalog, "outer")); err != nil {
							t.Fatalf("query %d workers=%d indexed=%v over %v / %v: %v",
								qi, workers, indexed, outerDocs, innerRows, err)
						}
						want := q.referenceRun(q.refFanOut(decodedOuter, reference), nil)
						if diff := compareResults(e.Result, want); diff != "" {
							t.Fatalf("query %d workers=%d indexed=%v over %v / %v: %s",
								qi, workers, indexed, outerDocs, innerRows, diff)
						}
						pairs += e.Stats.JoinPairs
						checks++
					}
				}
			}
		}
	}
	if pairs == 0 {
		t.Fatal("no pair was ever produced; the battery is not exercising fan-out")
	}
	t.Logf("exhaustive fan-out differential: %d outer sets × %d inner sets × %d index modes "+
		"× 2 worker counts × %d queries = %d checks over %d pairs",
		len(outers), len(inners), len(joinIndexModes), len(battery), checks, pairs)
}

// TestJoinPlannerPicksSemiJoinWhereItCan pins the planner rule and proves both
// lanes are live. The operator is chosen by the clause, not by what the query
// reads — an alias declares SQL's inner join, whose cardinality COUNT(*) can
// observe without any joined column being projected — with exactly one
// exception, which is a proof rather than a preference: a clause joining on the
// joined table's primary key can match at most one document per driving
// row, so if nothing reads the joined side the semi-join returns the same rows
// and never materializes a match.
//
// Every case asserts which lane ran, so a build where one of them stopped being
// reachable fails here rather than passing the differential twice over.
func TestJoinPlannerPicksSemiJoinWhereItCan(t *testing.T) {
	cases := []struct {
		name   string
		query  *Query
		fanOut bool
	}{
		{"no alias: this engine's filter", Select(Path("id")).
			Join(JoinOn("inner", "ref", "code")), false},
		{"no alias, primary key", Select(Path("id")).
			Join(JoinOn("inner", "ref", JoinKey)), false},
		{"alias on a primary key nothing reads", Select(Path("id")).
			Join(JoinOn("inner", "ref", JoinKey).As("k")), false},
		{"alias on a primary key a column reads", Select(Path("id"), Path("k.tier")).
			Join(JoinOn("inner", "ref", JoinKey).As("k")), true},
		{"alias on a primary key an aggregate reads", Select(Sum("k.seat")).
			Join(JoinOn("inner", "ref", JoinKey).As("k")), true},
		{"alias on a field nothing reads", Select(Path("id")).
			Join(JoinOn("inner", "ref", "code").As("o")), true},
		{"alias on a field, counted only", Select(Count()).
			Join(JoinOn("inner", "ref", "code").As("o")), true},
		{"alias on a field a column reads", Select(Path("id"), Path("o.seat")).
			Join(JoinOn("inner", "ref", "code").As("o")), true},
		{"an alias used only for ordering still fans out", Select(Path("id")).
			Join(JoinOn("inner", "ref", "code").As("o")).OrderBy("o.seat", Asc), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := tc.query.compiled()
			if err != nil {
				t.Fatal(err)
			}
			if got := p.fanOutJoin >= 0; got != tc.fanOut {
				t.Fatalf("plan fans out = %v, want %v", got, tc.fanOut)
			}
		})
	}
}

// TestJoinPlannerLanesAreBothExercised is the runtime half of the rule: the
// same database answered by both lanes, with the statistics that only one of
// them can report. Without it the compile-time assertions above could all hold
// on a build where execution took one path regardless.
func TestJoinPlannerLanesAreBothExercised(t *testing.T) {
	db := joinSelectiveDatabaseFor(t, 400, 200, 50)
	catalog := db.Snapshot()

	var semi Exec
	if err := Select(Count()).
		Join(JoinOn("customers", "customer", JoinKey)).
		RunInto(&semi, FromDatabase(catalog, "orders")); err != nil {
		t.Fatal(err)
	}
	if semi.Stats.JoinBuilds != 0 || semi.Stats.JoinPairs != 0 {
		t.Fatalf("a filter-only join built a side: %+v", semi.Stats)
	}
	if semi.Stats.JoinMemberships+semi.Stats.JoinLookups != 1 {
		t.Fatalf("a filter-only join bound no strategy: %+v", semi.Stats)
	}

	var fan Exec
	if err := Select(Count()).
		Join(JoinOn("customers", "customer", JoinKey).As("c")).
		RunInto(&fan, FromDatabase(catalog, "orders")); err != nil {
		t.Fatal(err)
	}
	// A primary-key clause with no joined column read takes the semi-join even
	// with an alias, which is the proof-backed exception.
	if fan.Stats.JoinBuilds != 0 {
		t.Fatalf("an unread primary-key alias built a side: %+v", fan.Stats)
	}

	var built Exec
	if err := Select(Count(), Sum("c.seat")).
		Join(JoinOn("customers", "customer", JoinKey).As("c")).
		RunInto(&built, FromDatabase(catalog, "orders")); err != nil {
		t.Fatal(err)
	}
	if built.Stats.JoinBuilds != 1 || built.Stats.JoinPairs == 0 {
		t.Fatalf("reading a joined column did not build a side: %+v", built.Stats)
	}
	// A primary key matches at most one joined row, so the fan-out and the
	// semi-join must agree on how many rows there are.
	semiRows, _ := semi.Result.Columns[0].Cells[0].Float64()
	builtRows, _ := built.Result.Columns[0].Cells[0].Float64()
	if semiRows != builtRows {
		t.Fatalf("primary-key fan-out counted %v rows, semi-join counted %v", builtRows, semiRows)
	}
}

// TestFanOutOrderIsDrivingThenJoined pins the ordering rule as a rule rather
// than as whatever the hash table happened to produce: driving ordinal
// ascending, and within one driving row, joined-row address ascending.
//
// It is checked without ORDER BY on purpose. With one, a sort would impose the
// order and the test would prove nothing about the expansion.
func TestFanOutOrderIsDrivingThenJoined(t *testing.T) {
	db := &store.Database{}
	outer, err := db.CreateTable("outer", store.Options{ChunkDocuments: 2})
	if err != nil {
		t.Fatal(err)
	}
	for i, ref := range []string{"a", "b", "a"} {
		if _, err := outer.Put(fmt.Appendf(nil, "o%d", i),
			[]byte(fmt.Sprintf(`{"id":%d,"ref":%q}`, i, ref))); err != nil {
			t.Fatal(err)
		}
	}
	inner, err := db.CreateTable("inner", store.Options{ChunkDocuments: 2})
	if err != nil {
		t.Fatal(err)
	}
	// Inserted in seat order, so the table's scan order is seat order and
	// the expected pair order can be written down.
	for i, code := range []string{"a", "b", "a", "a"} {
		if _, err := inner.Put(fmt.Appendf(nil, "i%d", i),
			[]byte(fmt.Sprintf(`{"code":%q,"seat":%d}`, code, i))); err != nil {
			t.Fatal(err)
		}
	}

	var e Exec
	q := Select(Path("id"), Path("o.seat")).Join(JoinOn("inner", "ref", "code").As("o"))
	if err := q.RunInto(&e, FromDatabase(db.Snapshot(), "outer")); err != nil {
		t.Fatal(err)
	}
	want := [][2]float64{
		{0, 0}, {0, 2}, {0, 3}, // driving row 0 (ref a) × seats 0,2,3 ascending
		{1, 1},                 // driving row 1 (ref b) × seat 1
		{2, 0}, {2, 2}, {2, 3}, // driving row 2 (ref a) again
	}
	if e.Result.RowCount != len(want) {
		t.Fatalf("%d rows, want %d:\n%s", e.Result.RowCount, len(want), dumpResult(e.Result))
	}
	for r, pair := range want {
		id, _ := e.Result.Columns[0].Cells[r].Float64()
		seat, _ := e.Result.Columns[1].Cells[r].Float64()
		if id != pair[0] || seat != pair[1] {
			t.Fatalf("row %d is (%v,%v), want (%v,%v) — pairs run driving ordinal "+
				"then joined ordinal:\n%s", r, id, seat, pair[0], pair[1], dumpResult(e.Result))
		}
	}
}

// TestFanOutRejections pins what an inner join will not do, by name. Each of
// these is a refusal rather than a gap, and the message has to say which
// spelling works instead — a caller who is told only "no" writes the same query
// again.
func TestFanOutRejections(t *testing.T) {
	cases := []struct {
		name  string
		query *Query
		want  []string
	}{
		{
			// An inner join's WHERE over a joined column selects the same pairs
			// as the clause's own filter, so this is a redirection.
			name: "WHERE reads a joined column",
			query: Select(Path("id")).Where(Cmp("o.seat", Gt, 2)).
				Join(JoinOn("inner", "ref", "code").As("o")),
			want: []string{"o.seat", "joined table", "join clause's own filter"},
		},
		{
			name: "two clauses both fan out",
			query: Select(Path("a.seat"), Path("b.seat")).Join(
				JoinOn("inner", "ref", "code").As("a"),
				JoinOn("inner", "ref", "code").As("b"),
			),
			want: []string{"join[0]", "join[1]", "both fan out"},
		},
		{
			name: "two clauses share an alias",
			query: Select(Path("id")).Join(
				JoinOn("inner", "ref", "code").As("o"),
				JoinOn("inner", "ref", JoinKey).As("o"),
			),
			want: []string{"join[1]", "already used by join[0]"},
		},
		{
			name: "a grouped projection of a joined column must be grouped",
			query: Select(Path("o.seat"), Count()).
				Join(JoinOn("inner", "ref", "code").As("o")).GroupBy("id"),
			want: []string{"o.seat", "GROUP BY"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.query.Prepare()
			if err == nil {
				t.Fatal("compiled, want an error")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("got %q, want it to mention %q", err, want)
				}
			}
		})
	}
}

// TestFanOutAliasWinsOverADrivingField pins the resolution rule a schemaless
// engine has no alternative to: a declared alias claims its leading segment,
// even when the driving table has a field by that name. SQL resolves it
// the same way, and no query written before aliases existed could declare one,
// so nothing's meaning changed.
func TestFanOutAliasWinsOverADrivingField(t *testing.T) {
	db := &store.Database{}
	outer, err := db.CreateTable("outer", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// The driving document has a nested "o.seat" of its own, which the alias
	// must shadow.
	if _, err := outer.Put([]byte("o0"), []byte(`{"ref":"a","o":{"seat":99}}`)); err != nil {
		t.Fatal(err)
	}
	inner, err := db.CreateTable("inner", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inner.Put([]byte("i0"), []byte(`{"code":"a","seat":7}`)); err != nil {
		t.Fatal(err)
	}
	catalog := db.Snapshot()

	var aliased Exec
	if err := Select(Path("o.seat")).
		Join(JoinOn("inner", "ref", "code").As("o")).
		RunInto(&aliased, FromDatabase(catalog, "outer")); err != nil {
		t.Fatal(err)
	}
	if got, _ := aliased.Result.Columns[0].Cells[0].Float64(); got != 7 {
		t.Fatalf("o.seat resolved to %v, want the joined document's 7", got)
	}

	// Without the alias the same spec is the driving document's nested field,
	// which is what makes the rule a shadowing rather than a reservation.
	var plain Exec
	if err := Select(Path("o.seat")).
		Join(JoinOn("inner", "ref", "code")).
		RunInto(&plain, FromDatabase(catalog, "outer")); err != nil {
		t.Fatal(err)
	}
	if got, _ := plain.Result.Columns[0].Cells[0].Float64(); got != 99 {
		t.Fatalf("o.seat resolved to %v with no alias declared, want the driving 99", got)
	}
}

// TestFanOutAbsentJoinedPathIsNull pins the cell a projected joined path gets
// when the matched document does not have it. An inner join needs no outer-join
// null discipline — every row it emits has a real partner — but a partner may
// still be missing the path a projection names, and this engine's rule for that
// is the same on both sides of a join: an absent path and an explicit null are
// one value.
func TestFanOutAbsentJoinedPathIsNull(t *testing.T) {
	db := &store.Database{}
	outer, err := db.CreateTable("outer", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outer.Put([]byte("o0"), []byte(`{"ref":"a"}`)); err != nil {
		t.Fatal(err)
	}
	inner, err := db.CreateTable("inner", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for key, doc := range map[string]string{
		"absent":  `{"code":"a"}`,
		"present": `{"code":"a","seat":null}`,
	} {
		if _, err := inner.Put([]byte(key), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	var e Exec
	if err := Select(Path("o.seat")).
		Join(JoinOn("inner", "ref", "code").As("o")).
		RunInto(&e, FromDatabase(db.Snapshot(), "outer")); err != nil {
		t.Fatal(err)
	}
	if e.Result.RowCount != 2 {
		t.Fatalf("%d rows, want one per matching pair:\n%s", e.Result.RowCount, dumpResult(e.Result))
	}
	for r := 0; r < e.Result.RowCount; r++ {
		if kind := e.Result.Columns[0].Cells[r].Kind(); kind != TypeNull {
			t.Fatalf("row %d is %v, want null for both the absent and the explicit spelling",
				r, kind)
		}
	}
}

// TestFanOutRunIntoSteadyAllocs holds an inner join to the project's
// zero-allocation contract, which fan-out is the hardest operation in this
// package to satisfy.
//
// Everything else here produces at most one row per scanned document, so a
// buffer sized to the table is a bound on the output too. A fan-out
// produces one row per matching pair, which can be many times the driving
// table's size — so anything allocated per pair would scale with the
// result rather than with the input, and would keep scaling every execution.
// The pair buffers, the build side's entries, its hash directory, and its value
// arena are all retained in the Workspace for that reason, and this is what
// notices if one of them stops being.
//
// The worker counts are swept because the filter phase that feeds the expansion
// is parallel, and the fan-out ratios because the buffers have to reach their
// high-water mark rather than grow on every run.
func TestFanOutRunIntoSteadyAllocs(t *testing.T) {
	for _, fan := range []int{1, 4, 16} {
		db := joinFanOutDatabase(t, 2000, 2000/fan)
		catalog := db.Snapshot()
		queries := map[string]*Query{
			"projection": Select(Path("id"), Path("o.seat")).
				Join(JoinOn("orders", "id", "user_id").As("o")),
			"left projection": Select(Path("id"), Path("o.seat")).
				Join(LeftJoinOn("orders", "id", "user_id").As("o")),
			"joined only": Select(Path("o.seat")).
				Join(JoinOn("orders", "id", "user_id").As("o")),
			"driving filter beside the join": Select(Path("id"), Path("o.seat")).
				Where(Cmp("id", Lt, 1500)).Join(JoinOn("orders", "id", "user_id").As("o")),
			"clause filter": Select(Path("id"), Path("o.seat")).
				Join(JoinOn("orders", "id", "user_id").As("o").Where(Cmp("tier", Eq, "pro"))),
			"aggregate over joined": Select(Count(), Sum("o.seat")).
				Join(JoinOn("orders", "id", "user_id").As("o")),
			"grouped by joined": Select(Path("o.tier"), Count()).
				Join(JoinOn("orders", "id", "user_id").As("o")).GroupBy("o.tier"),
			"ordered and limited": Select(Path("id"), Path("o.seat")).
				Join(JoinOn("orders", "id", "user_id").As("o")).
				OrderBy("o.seat", Desc).Limit(50),
			"limit without order": Select(Path("id"), Path("o.seat")).
				Join(JoinOn("orders", "id", "user_id").As("o")).Limit(50),
		}
		for _, workers := range []int{1, 4} {
			for name, q := range queries {
				t.Run(fmt.Sprintf("fan=%d/workers=%d/%s", fan, workers, name), func(t *testing.T) {
					var e Exec
					e.Options.Workers = workers
					for range 2 {
						if err := q.RunInto(&e, FromDatabase(catalog, "users")); err != nil {
							t.Fatal(err)
						}
					}
					if e.Result.RowCount == 0 || e.Stats.JoinPairs == 0 {
						t.Fatalf("the fixture must produce pairs: %+v", e.Stats)
					}
					allocs := alloctest.PerRun(25, func() {
						if err := q.RunInto(&e, FromDatabase(catalog, "users")); err != nil {
							panic(err)
						}
					})
					if allocs != 0 {
						t.Fatalf("warmed fan-out RunInto allocated %.2f times, want 0", allocs)
					}
				})
			}
		}
	}
}

// joinFanOutDatabase builds a users/orders pair with a controlled fan-out
// ratio: orders rows spread evenly over users, so each user has orders/users
// partners. It is the shape the cost curve is measured over and the shape the
// allocation contract is held at, because both care about how much larger the
// output is than the driving table.
func joinFanOutDatabase(t testing.TB, orderRows, users int) *store.Database {
	t.Helper()
	db := &store.Database{}
	people, err := db.CreateTable("users", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < users; i++ {
		if _, err := people.Put(fmt.Appendf(nil, "u%d", i),
			[]byte(fmt.Sprintf(`{"id":%d,"name":"user-%d"}`, i, i))); err != nil {
			t.Fatal(err)
		}
	}
	orders, err := db.CreateTable("orders", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < orderRows; i++ {
		tier := "free"
		if i%3 == 0 {
			tier = "pro"
		}
		if _, err := orders.Put(fmt.Appendf(nil, "o%d", i), []byte(fmt.Sprintf(
			`{"user_id":%d,"seat":%d,"tier":%q}`, i%users, i, tier))); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// TestFanOutSharesOneShapeCacheAcrossTables pins a safety property the
// expansion depends on without saying so anywhere else: the driving and joined
// sides are extracted through one execCtx, and therefore through one
// store.ShapeCache.
//
// That is sound because a shape cache is keyed by document layout rather than
// by table — a compiled shape describes where a layout's fields sit, which
// is the same answer whichever table the document came from. This is the
// test that would notice if it stopped being true, using two tables whose
// layouts differ while sharing a field name, so a cache that confused them
// would read the wrong offset rather than merely miss.
func TestFanOutSharesOneShapeCacheAcrossTables(t *testing.T) {
	db := &store.Database{}
	outer, err := db.CreateTable("outer", store.Options{ShapeTapes: true})
	if err != nil {
		t.Fatal(err)
	}
	// Driving layout: ref first, then seat.
	for i := 0; i < 8; i++ {
		if _, err := outer.Put(fmt.Appendf(nil, "o%d", i),
			[]byte(fmt.Sprintf(`{"ref":%d,"seat":%d}`, i%2, 100+i))); err != nil {
			t.Fatal(err)
		}
	}
	inner, err := db.CreateTable("inner", store.Options{ShapeTapes: true})
	if err != nil {
		t.Fatal(err)
	}
	// Joined layout: seat first, then code, then a field the driving side does
	// not have — the same names in a different order and a different arity.
	for i := 0; i < 4; i++ {
		if _, err := inner.Put(fmt.Appendf(nil, "i%d", i),
			[]byte(fmt.Sprintf(`{"seat":%d,"code":%d,"extra":true}`, 200+i, i%2))); err != nil {
			t.Fatal(err)
		}
	}

	var e Exec
	q := Select(Sum("seat"), Sum("o.seat"), Count()).
		Join(JoinOn("inner", "ref", "code").As("o"))
	if err := q.RunInto(&e, FromDatabase(db.Snapshot(), "outer")); err != nil {
		t.Fatal(err)
	}
	// Each of the 8 driving rows matches 2 joined rows: 16 pairs.
	pairs, _ := e.Result.Columns[2].Cells[0].Float64()
	if pairs != 16 {
		t.Fatalf("%v pairs, want 16", pairs)
	}
	// Driving seats 100..107, each appearing twice: 2*(100+...+107) = 1656.
	drivingSum, _ := e.Result.Columns[0].Cells[0].Float64()
	if drivingSum != 1656 {
		t.Fatalf("driving seat sum %v, want 1656 — the shared shape cache routed "+
			"a driving column through the joined table's layout", drivingSum)
	}
	// Joined seats 200..203; each is matched by 4 driving rows: 4*(200+..+203) = 3224.
	joinedSum, _ := e.Result.Columns[1].Cells[0].Float64()
	if joinedSum != 3224 {
		t.Fatalf("joined seat sum %v, want 3224 — the shared shape cache routed "+
			"a joined column through the driving table's layout", joinedSum)
	}
}
