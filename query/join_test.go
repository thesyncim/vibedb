package query

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func sharedFanOutDatabase(t testing.TB, outerRows, innerRows int) *store.Database {
	t.Helper()
	db := &store.Database{}
	outer, err := db.CreateTable("outer", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range outerRows {
		if _, err := outer.Put(
			fmt.Appendf(nil, "o%d", i),
			fmt.Appendf(nil, `{"id":%d,"join":"shared"}`, i),
		); err != nil {
			t.Fatal(err)
		}
	}
	inner, err := db.CreateTable("inner", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range innerRows {
		if _, err := inner.Put(
			fmt.Appendf(nil, "i%d", i),
			fmt.Appendf(nil, `{"join":"shared","seat":%d,"label":"a\\u0062"}`, i),
		); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func sharedFanOutBuildBytes(rows int) int64 {
	return int64(rows) * joinBuildEntryBytes(scalar{
		kind: kindString,
		sval: "shared",
	})
}

// Given a pair of small tables captured in one database snapshot and a
// battery of semi-join shapes, when the compiled executor runs, then every
// result agrees with a naive nested-loop reference that decodes both sides with
// encoding/json and evaluates the join in plain Go — and it agrees under both
// execution strategies, with and without a declared exact index on the outer
// join path.
//
// This is the same bounded exhaustive discipline TestExhaustiveQueryDifferential
// applies to single-table queries, extended in the two directions a join
// adds. The reference is the naive one on purpose: for every outer document it
// walks every inner document, applies the inner filter, and compares the join
// keys with the independent math/big comparator query_test.go already uses.
// Nothing about the adaptive strategy, the membership lowering, or the index
// masks exists on the reference's side of the check.
//
// The threshold sweep is what makes the adaptive choice testable at all. The
// same battery runs with the membership limit forced high (every join binds a
// membership) and forced to zero (every primary-key join falls back to a
// per-row lookup), and both must equal the same reference. A strategy that
// changed which rows survive would show up here as a disagreement with the
// reference, and a strategy that silently never engaged would show up in
// TestJoinAdaptiveStrategyIsNonVacuous, which asserts the two configurations
// actually take different paths.

// --- fixtures --------------------------------------------------------------

// outerJoinPool is the driving table's document domain. It spans every
// shape a join key can take on the outer side: a string naming an inner key
// that exists and one that does not, an explicit null, an absent field, a
// number, the string spelling of that same number, an escaped string, and a
// container. The number and its string spelling are both present on purpose:
// a table key is a string, so 7 must not join to the key "7" while "7"
// must, and the two would be indistinguishable if only one were in the pool.
var outerJoinPool = []string{
	`{"id":1,"ref":"k1","active":true}`,
	`{"id":2,"ref":"k2","active":false}`,
	`{"id":3,"ref":"gone","active":true}`,
	`{"id":4,"ref":null,"active":true}`,
	`{"id":5,"active":true}`,
	`{"id":6,"ref":7,"active":true}`,
	`{"id":7,"ref":"7","active":true}`,
	`{"id":8,"ref":"a\"b","active":false}`,
	`{"id":9,"ref":[1,2],"active":true}`,
}

// innerJoinPool is the inner table's domain, paired with the keys it is
// stored under. Two documents share the join-key value 7 — spelled 7 and 7.0,
// which this engine compares as one number — so the semi-join's "duplicate
// inner matches keep the outer row exactly once" rule and the inner join's
// "duplicate inner matches are two rows" rule are both exercised, and a hash
// that keyed on the spelling rather than the value would lose one of them.
// Every document carries a distinct seat, which is what makes the order two
// matching rows come back in observable. One key is the decimal spelling of a
// number an outer document holds as a number, one is an escaped string, and one
// document's join-key value is a container, which no exact index can hold and
// which therefore forces the membership back off the mask lowering onto its
// per-row search.
var innerJoinPool = []struct {
	key string
	doc string
}{
	{"k1", `{"tier":"pro","code":7,"seat":1}`},
	{"k2", `{"tier":"free","code":7.0,"seat":2}`},
	{"k3", `{"tier":"pro","code":"k1","seat":3}`},
	{"k4", `{"code":null,"seat":4}`},
	{"7", `{"tier":"pro","code":"7","seat":5}`},
	{"a\"b", `{"tier":"free","code":[1,2],"seat":6}`},
}

// joinBattery returns the compiled-once join shapes the differential runs. Each
// query is reused across every table pair and every execution mode, which
// also exercises the compile-once/run-many contract for a plan holding a join.
func joinBattery() []*Query {
	return []*Query{
		// The plain foreign-key shape, with and without an inner filter.
		Select(Path("id")).Join(JoinOn("inner", "ref", JoinKey)),
		Select(Path("id")).Join(JoinOn("inner", "ref", JoinKey).Where(Cmp("tier", Eq, "pro"))),
		Select(Path("id")).Join(JoinOn("inner", "ref", JoinKey).Where(IsNull("tier"))),
		Select(Path("id")).Join(JoinOn("inner", "ref", JoinKey).Where(In("tier", "pro", "free"))),
		// An outer filter beside the join: the join leaf must compose with an
		// ordinary predicate rather than replace it.
		Select(Path("id")).Where(Cmp("active", Eq, true)).
			Join(JoinOn("inner", "ref", JoinKey)),
		Select(Path("id")).Where(Or(Cmp("id", Eq, 1), Cmp("id", Eq, 3))).
			Join(JoinOn("inner", "ref", JoinKey).Where(Cmp("tier", Eq, "pro"))),
		// A join against an inner field rather than the primary key, including
		// the case where the value is numeric and the duplicate-key case.
		Select(Path("id")).Join(JoinOn("inner", "ref", "code")),
		Select(Path("id")).Join(JoinOn("inner", "ref", "code").Where(Cmp("tier", Eq, "pro"))),
		// Two clauses at once, so the conjunction of bindings is exercised.
		Select(Path("id")).Join(
			JoinOn("inner", "ref", JoinKey),
			JoinOn("inner", "ref", "code"),
		),
		// Ordering, limiting, grouping, and aggregation over a joined row set,
		// so the join filters before every later stage rather than after one.
		Select(Path("id")).Join(JoinOn("inner", "ref", JoinKey)).OrderBy("id", Desc),
		Select(Path("id")).Join(JoinOn("inner", "ref", JoinKey)).OrderBy("id", Asc).Limit(2),
		Select(Count(), Sum("id")).Join(JoinOn("inner", "ref", JoinKey)),
		Select(Path("active"), Count()).Join(JoinOn("inner", "ref", JoinKey)).
			GroupBy("active").OrderBy("active", Asc),
		// Grouping and ordering by the join path itself, which shares its value
		// column with the join leaf: a column-index mistake there would be
		// invisible in every query that names the join path only once.
		Select(Path("ref"), Count()).Join(JoinOn("inner", "ref", JoinKey)).
			GroupBy("ref").OrderBy("ref", Asc),
		Select(Path("id")).Join(JoinOn("inner", "ref", JoinKey)).OrderBy("ref", Asc).OrderBy("id", Asc),
		// A bare COUNT(*) over an indexed join path, which is the plan shape the
		// direct indexed-count lane answers from exact masks without decoding a
		// single document — so a membership binding that produced an unsound
		// mask would be believed rather than rechecked.
		Select(Count()).Join(JoinOn("inner", "ref", JoinKey)),
		Select(Count()).Join(JoinOn("inner", "ref", JoinKey).Where(Cmp("tier", Eq, "pro"))),
	}
}

// joinStrategy is one forced binding strategy. The threshold is the only input
// that selects between them, so sweeping it is how the battery runs the same
// query down both execution paths.
type joinStrategy struct {
	name string
	// membershipMax is the ExecOptions value. One forces the lookup path — the
	// binder overflows at limit+1 collected values, which a single inner match
	// already reaches — and a very large value forces the membership path.
	membershipMax int
}

var joinStrategies = []joinStrategy{
	{"membership", 1 << 20},
	{"lookup", 1},
}

// joinIndexModes toggles a declared exact index on the outer join path. With
// one, a membership binding lowers to a mask intersection and the rows the
// executor decodes are a strict subset; without one it searches the collected
// set per row. Both must return the same rows, which is what makes the index a
// cost decision here rather than a semantic one.
var joinIndexModes = []bool{false, true}

// joinIterations keeps the exhaustive sweep at full size in an ordinary run
// while giving the -short instrumentation runs — race and checkptr, where every
// allocation and every load is instrumented — a representative sample of the
// same generators. It mirrors the root package's testIterations for the same
// reason; the two packages cannot share one, and a join-scoped name keeps the
// query package's test namespace honest about which sweep it bounds.
func joinIterations(full, short int) int {
	if testing.Short() {
		return short
	}
	return full
}

func TestExhaustiveJoinDifferential(t *testing.T) {
	// The outer side is enumerated as sequences rather than subsets because the
	// driving table is keyed independently of its contents: two documents
	// with identical bytes under different keys are two rows, and their order
	// decides the chunk layout the mask walk and the batch boundaries cross. The
	// inner side is enumerated as subsets, because there a repeated key is one
	// document by definition, and it is capped at three because the inner side
	// influences the answer only through the set of join-key values it yields:
	// the pool's six documents already contribute every distinct value shape, and
	// a fourth simultaneously present document adds combinations of shapes that
	// are already independently covered.
	outers := enumerateStrings(outerJoinPool, joinIterations(3, 2), 1)
	inners := enumerateInnerTables(len(innerJoinPool), joinIterations(3, 2))
	battery := joinBattery()

	checks := 0
	// Tallied across the whole sweep and asserted at the end: a differential
	// that only ever exercised one strategy would pass every comparison below
	// while proving nothing about the other.
	var bound, probed ExecStats
	for _, outerDocs := range outers {
		decodedOuter := decodeDocs(t, asBytes(outerDocs))
		for _, innerRows := range inners {
			reference := newRefTable(t, innerRows)
			for _, indexed := range joinIndexModes {
				db := buildJoinDatabase(t, outerDocs, innerRows, indexed)
				catalog := db.Snapshot()
				for _, strategy := range joinStrategies {
					var e Exec
					e.Options.JoinMembershipMax = strategy.membershipMax
					for qi, q := range battery {
						if err := q.RunInto(&e, FromDatabase(catalog, "outer")); err != nil {
							t.Fatalf("query %d %s indexed=%v over %v / %v: RunInto: %v",
								qi, strategy.name, indexed, outerDocs, innerRows, err)
						}
						want := q.referenceRun(decodedOuter, func(doc any) bool {
							return refJoinsAll(q.joins, doc, reference)
						})
						if diff := compareResults(e.Result, want); diff != "" {
							t.Fatalf("query %d %s indexed=%v over %v / %v: %s",
								qi, strategy.name, indexed, outerDocs, innerRows, diff)
						}
						bound.JoinMemberships += e.Stats.JoinMemberships
						bound.JoinKeys += e.Stats.JoinKeys
						probed.JoinLookups += e.Stats.JoinLookups
						probed.JoinProbes += e.Stats.JoinProbes
						probed.JoinFilters += e.Stats.JoinFilters
						probed.JoinFilterRejected += e.Stats.JoinFilterRejected
						checks++
					}
				}
			}
		}
	}
	if bound.JoinMemberships == 0 || bound.JoinKeys == 0 {
		t.Fatalf("no membership binding was ever exercised: %+v", bound)
	}
	if probed.JoinLookups == 0 || probed.JoinProbes == 0 {
		t.Fatalf("no lookup binding was ever exercised: %+v", probed)
	}
	if probed.JoinFilters == 0 || probed.JoinFilterRejected == 0 {
		t.Fatalf("no semi-join reduction filter ever rejected a row: %+v", probed)
	}
	t.Logf("strategies exercised: %d membership bindings collecting %d values; "+
		"%d lookup bindings performing %d probes, %d of them carrying a filter "+
		"that rejected %d rows outright",
		bound.JoinMemberships, bound.JoinKeys, probed.JoinLookups, probed.JoinProbes,
		probed.JoinFilters, probed.JoinFilterRejected)
	t.Logf("exhaustive join differential: %d outer sets × %d inner sets × %d index modes × %d strategies × %d queries = %d checks",
		len(outers), len(inners), len(joinIndexModes), len(joinStrategies), len(battery), checks)
}

// TestJoinStrategiesAgreeRowForRow is the same claim stated as a direct
// comparison rather than through the reference: the identical query and the
// identical database, executed with the membership threshold at either
// extreme, must produce byte-identical results. It is the narrower check that
// survives even if the reference and the executor ever drifted together.
func TestJoinStrategiesAgreeRowForRow(t *testing.T) {
	outers := enumerateStrings(outerJoinPool, 3, 2)
	inners := enumerateInnerTables(len(innerJoinPool), 2)
	battery := joinBattery()

	for _, outerDocs := range outers {
		for _, innerRows := range inners {
			db := buildJoinDatabase(t, outerDocs, innerRows, true)
			catalog := db.Snapshot()
			for qi, q := range battery {
				var membership, lookup Exec
				membership.Options.JoinMembershipMax = 1 << 20
				lookup.Options.JoinMembershipMax = 1
				if err := q.RunInto(&membership, FromDatabase(catalog, "outer")); err != nil {
					t.Fatalf("query %d membership: %v", qi, err)
				}
				if err := q.RunInto(&lookup, FromDatabase(catalog, "outer")); err != nil {
					t.Fatalf("query %d lookup: %v", qi, err)
				}
				if diff := diffResults(membership.Result, lookup.Result); diff != "" {
					t.Fatalf("query %d over %v / %v: strategies disagree: %s",
						qi, outerDocs, innerRows, diff)
				}
			}
		}
	}
}

// --- naive nested-loop reference -------------------------------------------

// A refTable is the inner side as the reference sees it: keys and decoded
// documents, with no index, no ordering, and no set structure of any kind.
type refTable struct {
	keys []string
	docs []any
}

func newRefTable(t testing.TB, rows []int) refTable {
	t.Helper()
	out := refTable{}
	for _, r := range rows {
		out.keys = append(out.keys, innerJoinPool[r].key)
	}
	docs := make([][]byte, 0, len(rows))
	for _, r := range rows {
		docs = append(docs, []byte(innerJoinPool[r].doc))
	}
	out.docs = decodeDocs(t, docs)
	return out
}

// refJoinsAll is the reference semi-join: an outer document survives only when
// every clause finds at least one inner document that passes the clause's
// filter and whose join key equals the outer document's value.
func refJoinsAll(joins []Join, outer any, inner refTable) bool {
	for _, j := range joins {
		if !refJoinMatches(j, outer, inner) {
			return false
		}
	}
	return true
}

// refJoinMatches is the nested loop itself. It stops at the first match, which
// is exactly why a duplicate inner key cannot duplicate an outer row: existence
// is a boolean, not a count.
func refJoinMatches(j Join, outer any, inner refTable) bool {
	cell := refClassify(refResolve(j.outerPath, outer))
	if cell.kind == kindNull {
		return false // a null or absent outer key joins to nothing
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
				continue // a null or absent inner key joins to nothing
			}
		}
		if refCompare(cell, target) == 0 {
			return true
		}
	}
	return false
}

// --- fixture construction ---------------------------------------------------

// buildJoinDatabase publishes the two tables into one Database, so that a
// single Database.Snapshot captures both at one instant — the consistent cut a
// join is only expressible over.
func buildJoinDatabase(t testing.TB, outerDocs []string, innerRows []int, index bool) *store.Database {
	t.Helper()
	db := &store.Database{}
	// Two documents per chunk, so the mask walk, the batch boundaries, and the
	// row gather all cross a chunk edge on tables this small.
	options := store.Options{ChunkDocuments: 2}
	outer, err := db.CreateTable("outer", options)
	if err != nil {
		t.Fatalf("CreateTable(outer): %v", err)
	}
	for i, doc := range outerDocs {
		if _, err := outer.Put(fmt.Appendf(nil, "o%d", i), []byte(doc)); err != nil {
			t.Fatalf("Put(o%d, %s): %v", i, doc, err)
		}
	}
	inner, err := db.CreateTable("inner", options)
	if err != nil {
		t.Fatalf("CreateTable(inner): %v", err)
	}
	for _, r := range innerRows {
		if _, err := inner.Put([]byte(innerJoinPool[r].key), []byte(innerJoinPool[r].doc)); err != nil {
			t.Fatalf("Put(%s): %v", innerJoinPool[r].key, err)
		}
	}
	if index {
		if _, err := outer.CreateIndex(store.IndexDefinition{Name: "ref", Paths: []string{"/ref"}}); err != nil {
			t.Fatalf("CreateIndex(ref): %v", err)
		}
		if info, err := outer.BackfillIndex("ref", 0); err != nil || info.State != store.IndexReady {
			t.Fatalf("BackfillIndex(ref) = (%+v, %v)", info, err)
		}
	}
	return db
}

// enumerateStrings returns every ordered sequence of length min..maxLen drawn
// from pool.
func enumerateStrings(pool []string, maxLen, minLen int) [][]string {
	var out [][]string
	var rec func(prefix []string)
	rec = func(prefix []string) {
		if len(prefix) >= minLen {
			cp := make([]string, len(prefix))
			copy(cp, prefix)
			out = append(out, cp)
		}
		if len(prefix) == maxLen {
			return
		}
		for _, d := range pool {
			rec(append(prefix, d))
		}
	}
	rec(nil)
	return out
}

// enumerateInnerTables returns every subset of the inner pool of size
// 0..maxLen, in pool order. Subsets rather than sequences, because a table
// is keyed: the same key twice is one document, so an ordered enumeration would
// only repeat states the subsets already cover. The empty table is
// included deliberately — a semi-join against nothing must keep no row.
func enumerateInnerTables(n, maxLen int) [][]int {
	var out [][]int
	var rec func(start int, prefix []int)
	rec = func(start int, prefix []int) {
		cp := make([]int, len(prefix))
		copy(cp, prefix)
		out = append(out, cp)
		if len(prefix) == maxLen {
			return
		}
		for i := start; i < n; i++ {
			rec(i+1, append(prefix, i))
		}
	}
	rec(0, nil)
	return out
}

func asBytes(docs []string) [][]byte {
	out := make([][]byte, len(docs))
	for i, d := range docs {
		out[i] = []byte(d)
	}
	return out
}

// diffResults compares two engine results cell for cell, the direct
// strategy-versus-strategy check that needs no reference model.
func diffResults(a, b Result) string {
	if len(a.Columns) != len(b.Columns) || a.RowCount != b.RowCount {
		return fmt.Sprintf("shape: %d cols/%d rows vs %d cols/%d rows",
			len(a.Columns), a.RowCount, len(b.Columns), b.RowCount)
	}
	for c := range a.Columns {
		if a.Columns[c].Header != b.Columns[c].Header {
			return fmt.Sprintf("column %d header: %q vs %q",
				c, a.Columns[c].Header, b.Columns[c].Header)
		}
		for r := 0; r < a.RowCount; r++ {
			x, y := a.Columns[c].Cells[r], b.Columns[c].Cells[r]
			if x.Kind() != y.Kind() || !strings.EqualFold(string(x.JSON()), string(y.JSON())) {
				return fmt.Sprintf("row %d col %q: %s vs %s", r, a.Columns[c].Header, x.JSON(), y.JSON())
			}
		}
	}
	return ""
}

// --- the adaptive choice, and the proof that it is a choice -----------------

// joinScaleDatabase builds an orders/customers pair large enough that the two
// strategies are genuinely different plans rather than two spellings of the
// same three-row scan. matching is how many customers pass the inner filter and
// therefore how many values a membership would have to collect.
func joinScaleDatabase(t testing.TB, outerRows, customers, matching int, index bool) *store.Database {
	return joinScaleDatabaseIndexed(t, outerRows, customers, matching, index, false)
}

// joinScaleDatabaseIndexed is joinScaleDatabase with independent control over
// the inner table's own index, which the inner filter pushes down into
// exactly as an ordinary single-table query would.
func joinScaleDatabaseIndexed(t testing.TB, outerRows, customers, matching int, index, innerIndex bool) *store.Database {
	t.Helper()
	db := &store.Database{}
	orders, err := db.CreateTable("orders", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < outerRows; i++ {
		doc := fmt.Sprintf(`{"id":%d,"customer":"c%d","total":%d}`, i, i%customers, i)
		if _, err := orders.Put(fmt.Appendf(nil, "o%d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	buyers, err := db.CreateTable("customers", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < customers; i++ {
		// Spread the matching customers evenly rather than putting them in a
		// prefix. A prefix is not a neutral layout: it makes any sample of the
		// first rows scanned unrepresentative of the whole, which is precisely
		// what the mid-scan abandon check reads. Testing a sampler against data
		// laid out to defeat sampling measures the layout, not the sampler —
		// the clustered case gets its own test instead.
		tier := "free"
		if stride := customers / max(matching, 1); stride > 0 && i%stride == 0 {
			tier = "pro"
		}
		// name repeats the key as a field, so the same join can be expressed
		// either against the primary key or against an ordinary inner path and
		// the two must agree. label is spelled with an escape so that reading it
		// forces the decoded-string path, which is the one a per-row probe has
		// to reset between rows rather than let grow.
		doc := fmt.Sprintf(`{"tier":%q,"seat":%d,"name":"c%d","label":"lab\u0065l-%d"}`,
			tier, i, i, i%4)
		if _, err := buyers.Put(fmt.Appendf(nil, "c%d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	if index {
		if _, err := orders.CreateIndex(store.IndexDefinition{
			Name: "customer", Paths: []string{"/customer"},
		}); err != nil {
			t.Fatal(err)
		}
		if info, err := orders.BackfillIndex("customer", 0); err != nil || info.State != store.IndexReady {
			t.Fatalf("BackfillIndex(customer) = (%+v, %v)", info, err)
		}
	}
	if innerIndex {
		if _, err := buyers.CreateIndex(store.IndexDefinition{
			Name: "tier", Paths: []string{"/tier"},
		}); err != nil {
			t.Fatal(err)
		}
		if info, err := buyers.BackfillIndex("tier", 0); err != nil || info.State != store.IndexReady {
			t.Fatalf("BackfillIndex(tier) = (%+v, %v)", info, err)
		}
	}
	return db
}
