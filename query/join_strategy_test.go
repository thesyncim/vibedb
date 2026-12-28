package query

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
)

// TestJoinAdaptiveStrategyIsNonVacuous proves that the threshold actually
// selects between two different plans, and that each assertion about a plan
// fails under the other one. Without this, every "the fast path was taken"
// claim in this file would be satisfiable by a build in which only one path
// exists — the differential alone cannot tell the difference, because both
// paths are required to return the same rows.
func TestJoinAdaptiveStrategyIsNonVacuous(t *testing.T) {
	const (
		orders    = 500
		customers = 200
		matching  = 40
	)
	db := joinScaleDatabase(t, orders, customers, matching, false)
	catalog := db.Snapshot()
	q := Select(Path("id")).
		Join(JoinOn("customers", "customer", JoinKey).Where(Cmp("tier", Eq, "pro"))).
		OrderBy("id", Asc)

	run := func(limit int) (Result, ExecStats) {
		var e Exec
		e.Options.JoinMembershipMax = limit
		if err := q.RunInto(&e, FromDatabase(catalog, "orders")); err != nil {
			t.Fatalf("RunInto(limit=%d): %v", limit, err)
		}
		return e.Result, e.Stats
	}

	// The membership side. The inner filter selects 40 of 200 customers, well
	// under the default threshold, so the default configuration must reach the
	// same binding the forced one does.
	wide, wideStats := run(1 << 20)
	_, defaultStats := run(0)
	for name, stats := range map[string]ExecStats{"forced": wideStats, "default": defaultStats} {
		if stats.JoinMemberships != 1 || stats.JoinLookups != 0 {
			t.Fatalf("%s membership run: JoinMemberships=%d JoinLookups=%d, want 1 and 0",
				name, stats.JoinMemberships, stats.JoinLookups)
		}
		if stats.JoinKeys != matching {
			t.Fatalf("%s membership run: JoinKeys=%d, want the %d matching customers",
				name, stats.JoinKeys, matching)
		}
		if stats.JoinProbes != 0 {
			t.Fatalf("%s membership run: JoinProbes=%d, want no per-row probing at all",
				name, stats.JoinProbes)
		}
	}

	// The lookup side. Every one of the assertions above must now fail, which is
	// what makes them evidence rather than tautologies.
	narrow, narrowStats := run(1)
	if narrowStats.JoinLookups != 1 || narrowStats.JoinMemberships != 0 {
		t.Fatalf("lookup run: JoinLookups=%d JoinMemberships=%d, want 1 and 0",
			narrowStats.JoinLookups, narrowStats.JoinMemberships)
	}
	if narrowStats.JoinKeys != 0 {
		t.Fatalf("lookup run: JoinKeys=%d, want none collected — the set was abandoned", narrowStats.JoinKeys)
	}
	// Every outer row reaches the join leaf exactly once and is answered either
	// by the prefilter or by a probe. Which of the two does the work is a cost
	// decision; that the two account for every row is not.
	if got := narrowStats.JoinProbes + narrowStats.JoinFilterRejected; got != orders {
		t.Fatalf("lookup run: %d rows answered (%d probed, %d prefiltered), want one per outer row (%d)",
			got, narrowStats.JoinProbes, narrowStats.JoinFilterRejected, orders)
	}

	// And the two plans must agree exactly, which is the whole point of being
	// allowed to choose between them at all.
	if diff := diffResults(wide, narrow); diff != "" {
		t.Fatalf("strategies disagree: %s", diff)
	}
	if wide.RowCount == 0 || wide.RowCount == orders {
		t.Fatalf("row count %d is degenerate; the join must filter some but not all rows", wide.RowCount)
	}
}

// TestJoinMembershipLowersToIndexMasks asserts the payoff the whole membership
// strategy exists for: with a declared exact index on the outer join path, the
// collected set is probed through the index instead of searched per row, and
// the executor decodes only the rows the masks admit.
//
// The no-index run is the non-vacuity half. It must observe zero index probes,
// so the assertion above cannot be satisfied by a build where the counter is
// simply always positive.
func TestJoinMembershipLowersToIndexMasks(t *testing.T) {
	const (
		orders    = 400
		customers = 100
		matching  = 5
	)
	q := Select(Path("id")).
		Join(JoinOn("customers", "customer", JoinKey).Where(Cmp("tier", Eq, "pro")))

	probes := map[bool]int{}
	rows := map[bool]int{}
	for _, indexed := range []bool{false, true} {
		db := joinScaleDatabase(t, orders, customers, matching, indexed)
		var e Exec
		if err := q.RunInto(&e, FromDatabase(db.Snapshot(), "orders")); err != nil {
			t.Fatalf("indexed=%v: %v", indexed, err)
		}
		if e.Stats.JoinMemberships != 1 {
			t.Fatalf("indexed=%v: the run must bind a membership, got %+v", indexed, e.Stats)
		}
		probes[indexed] = e.Workspace.storeIndexProbes
		rows[indexed] = e.Result.RowCount
	}
	if rows[false] != rows[true] || rows[true] == 0 {
		t.Fatalf("row counts differ or are degenerate: %d without an index, %d with one",
			rows[false], rows[true])
	}
	if probes[true] != matching {
		t.Fatalf("indexed run made %d index probes, want one per collected value (%d)",
			probes[true], matching)
	}
	if probes[false] != 0 {
		t.Fatalf("unindexed run made %d index probes, want none — there is no index to probe",
			probes[false])
	}
}

// --- value-kind rules the exhaustive sweep cannot reach ---------------------

// TestJoinPrimaryKeyMatchingIsNotCoerced pins the rule that only a string can
// name a table key. It is written against a table that holds a
// document under the empty key, because that is the shape where a missing
// in-kind check stops being harmless: a number, a boolean, and an absent path
// all classify with an empty decoded string, so a lookup that reached the hash
// map with one of them would find that document and report a match no
// membership binding would ever produce.
//
// The inner table deliberately holds two documents. With only one, the
// forced-lookup configuration would never overflow its one-value threshold and
// the test would quietly check the membership path twice; the run asserts which
// strategy it got for exactly that reason.
func TestJoinPrimaryKeyMatchingIsNotCoerced(t *testing.T) {
	db := &store.Database{}
	outer, err := db.CreateTable("outer", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	outerDocs := []string{
		`{"id":1,"ref":""}`,    // the empty string: the one value that matches
		`{"id":2,"ref":0}`,     // a number decodes to no string at all
		`{"id":3,"ref":false}`, // and neither does a boolean
		`{"id":4,"ref":null}`,
		`{"id":5}`,
		`{"id":6,"ref":"x"}`,
	}
	for i, doc := range outerDocs {
		if _, err := outer.Put(fmt.Appendf(nil, "o%d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	inner, err := db.CreateTable("inner", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"", "unrelated"} {
		if _, err := inner.Put([]byte(key), []byte(`{"tier":"pro"}`)); err != nil {
			t.Fatal(err)
		}
	}
	catalog := db.Snapshot()

	q := Select(Path("id")).Join(JoinOn("inner", "ref", JoinKey)).OrderBy("id", Asc)
	for _, strategy := range joinStrategies {
		var e Exec
		e.Options.JoinMembershipMax = strategy.membershipMax
		if err := q.RunInto(&e, FromDatabase(catalog, "outer")); err != nil {
			t.Fatalf("%s: %v", strategy.name, err)
		}
		switch strategy.name {
		case "membership":
			if e.Stats.JoinMemberships != 1 {
				t.Fatalf("membership: bound %+v, want one membership", e.Stats)
			}
		default:
			if e.Stats.JoinLookups != 1 || e.Stats.JoinProbes == 0 {
				t.Fatalf("lookup: bound %+v, want one lookup that actually probed", e.Stats)
			}
		}
		if e.Result.RowCount != 1 {
			t.Fatalf("%s: %d rows, want only the empty-string reference:\n%s",
				strategy.name, e.Result.RowCount, dumpResult(e.Result))
		}
		if got, _ := e.Result.Columns[0].Cells[0].Float64(); got != 1 {
			t.Fatalf("%s: matched id %v, want 1", strategy.name, got)
		}
	}
}

// TestJoinNullInnerKeysAreNotCollected pins the other half of the null rule.
// An inner document whose join key is null or absent is not a partner for
// anything — an outer null does not join either — so it must not enter the
// collected set at all. Admitting it would be invisible in the rows (nothing
// can equal it) and very visible in the plan: a null alternative has no scalar
// needle, so one of them silently costs the whole membership its index
// lowering.
func TestJoinNullInnerKeysAreNotCollected(t *testing.T) {
	db := &store.Database{}
	outer, err := db.CreateTable("outer", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i, doc := range []string{
		`{"id":1,"ref":"a"}`,
		`{"id":2,"ref":null}`,
		`{"id":3}`,
	} {
		if _, err := outer.Put(fmt.Appendf(nil, "o%d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := outer.CreateIndex(store.IndexDefinition{Name: "ref", Paths: []string{"/ref"}}); err != nil {
		t.Fatal(err)
	}
	if info, err := outer.BackfillIndex("ref", 0); err != nil || info.State != store.IndexReady {
		t.Fatalf("BackfillIndex(ref) = (%+v, %v)", info, err)
	}
	inner, err := db.CreateTable("inner", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for key, doc := range map[string]string{
		"i0": `{"code":"a"}`,
		"i1": `{"code":null}`,
		"i2": `{}`,
	} {
		if _, err := inner.Put([]byte(key), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}

	var e Exec
	q := Select(Path("id")).Join(JoinOn("inner", "ref", "code")).OrderBy("id", Asc)
	if err := q.RunInto(&e, FromDatabase(db.Snapshot(), "outer")); err != nil {
		t.Fatal(err)
	}
	if e.Result.RowCount != 1 {
		t.Fatalf("%d rows, want only the outer row whose key is a real value:\n%s",
			e.Result.RowCount, dumpResult(e.Result))
	}
	if e.Stats.JoinKeys != 1 {
		t.Fatalf("collected %d alternatives, want only the one non-null inner key", e.Stats.JoinKeys)
	}
	if e.Workspace.storeIndexProbes != 1 {
		t.Fatalf("%d index probes, want exactly one: a null alternative would have "+
			"cost the whole membership its index lowering", e.Workspace.storeIndexProbes)
	}
}

// TestJoinContainerKeysDeclineIndexLowering covers the alternatives an exact
// index cannot hold. A container join key is a legal value — the engine's total
// order compares containers by their source bytes — but the index stores
// scalars, so a membership carrying one must fall back to its per-row search
// rather than hand the index a needle it will reject. Getting this wrong is not
// a slow query; it is an error returned from a query that has a perfectly good
// answer.
func TestJoinContainerKeysDeclineIndexLowering(t *testing.T) {
	db := &store.Database{}
	outer, err := db.CreateTable("outer", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i, doc := range []string{
		`{"id":1,"ref":[]}`,
		`{"id":2,"ref":{}}`,
		`{"id":3,"ref":[1,2]}`,
		`{"id":4,"ref":"scalar"}`,
	} {
		if _, err := outer.Put(fmt.Appendf(nil, "o%d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := outer.CreateIndex(store.IndexDefinition{Name: "ref", Paths: []string{"/ref"}}); err != nil {
		t.Fatal(err)
	}
	if info, err := outer.BackfillIndex("ref", 0); err != nil || info.State != store.IndexReady {
		t.Fatalf("BackfillIndex(ref) = (%+v, %v)", info, err)
	}
	inner, err := db.CreateTable("inner", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for key, doc := range map[string]string{
		"a": `{"code":[]}`,
		"b": `{"code":{}}`,
		"c": `{"code":"scalar"}`,
	} {
		if _, err := inner.Put([]byte(key), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}

	var e Exec
	q := Select(Path("id")).Join(JoinOn("inner", "ref", "code")).OrderBy("id", Asc)
	if err := q.RunInto(&e, FromDatabase(db.Snapshot(), "outer")); err != nil {
		t.Fatalf("a container join key must answer, not fail: %v", err)
	}
	if e.Result.RowCount != 3 {
		t.Fatalf("%d rows, want the empty array, the empty object, and the scalar:\n%s",
			e.Result.RowCount, dumpResult(e.Result))
	}
	if e.Workspace.storeIndexProbes != 0 {
		t.Fatalf("%d index probes, want none: the collected set holds containers, "+
			"and one unindexable alternative makes the whole set unindexable",
			e.Workspace.storeIndexProbes)
	}
}

// TestJoinDuplicateInnerMatchesKeepOuterRowOnce states the semi-join contract
// on its own, in a fixture where a fan-out join would be unmistakable: every
// outer row has four inner partners.
//
// It joins on an inner field rather than the primary key because that is the
// only way several inner documents can share one join-key value at all — keys
// are unique by construction — which is also why this clause has one strategy
// rather than two, and why the run asserts it got the membership.
func TestJoinDuplicateInnerMatchesKeepOuterRowOnce(t *testing.T) {
	db := &store.Database{}
	outer, err := db.CreateTable("outer", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := outer.Put(fmt.Appendf(nil, "o%d", i), []byte(`{"ref":"shared"}`)); err != nil {
			t.Fatal(err)
		}
	}
	inner, err := db.CreateTable("inner", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := inner.Put(fmt.Appendf(nil, "i%d", i), []byte(`{"code":"shared"}`)); err != nil {
			t.Fatal(err)
		}
	}
	catalog := db.Snapshot()
	q := Select(Count()).Join(JoinOn("inner", "ref", "code"))
	for _, strategy := range joinStrategies {
		var e Exec
		e.Options.JoinMembershipMax = strategy.membershipMax
		if err := q.RunInto(&e, FromDatabase(catalog, "outer")); err != nil {
			t.Fatalf("%s: %v", strategy.name, err)
		}
		got, _ := e.Result.Columns[0].Cells[0].Float64()
		if got != 3 {
			t.Fatalf("%s: counted %v rows, want 3 — a semi-join filters, it does not fan out",
				strategy.name, got)
		}
		if e.Stats.JoinMemberships != 1 {
			t.Fatalf("%s: bound %+v; a join on an inner field has no keyed probe to "+
				"fall back to and must always bind a membership", strategy.name, e.Stats)
		}
		if e.Stats.JoinKeys > 1 {
			t.Fatalf("%s: collected %d alternatives from four documents sharing one value; "+
				"the set must be deduplicated", strategy.name, e.Stats.JoinKeys)
		}
	}
}

// TestJoinInnerSideUsesItsOwnIndexes asserts that the inner run is a first-class
// query and not a hand-rolled scan: its filter binds the inner table's
// declared indexes and probes them, so a selective inner predicate touches the
// documents it selected rather than all of them.
//
// The unindexed run is the non-vacuity half. Both must return the same rows,
// because an index is a cost decision on the inner side exactly as it is on the
// outer.
func TestJoinInnerSideUsesItsOwnIndexes(t *testing.T) {
	const (
		orders    = 200
		customers = 120
		matching  = 6
	)
	q := Select(Path("id")).
		Join(JoinOn("customers", "customer", JoinKey).Where(Cmp("tier", Eq, "pro")))

	probes := map[bool]int{}
	rows := map[bool]int{}
	for _, innerIndexed := range []bool{false, true} {
		db := joinScaleDatabaseIndexed(t, orders, customers, matching, false, innerIndexed)
		var e Exec
		if err := q.RunInto(&e, FromDatabase(db.Snapshot(), "orders")); err != nil {
			t.Fatalf("innerIndexed=%v: %v", innerIndexed, err)
		}
		if e.Stats.JoinMemberships != 1 {
			t.Fatalf("innerIndexed=%v: want one membership binding, got %+v", innerIndexed, e.Stats)
		}
		probes[innerIndexed] = e.Workspace.joins[0].scan.storeIndexProbes
		rows[innerIndexed] = e.Result.RowCount
	}
	if rows[false] != rows[true] || rows[true] == 0 {
		t.Fatalf("row counts differ or are degenerate: %d unindexed, %d indexed", rows[false], rows[true])
	}
	if probes[true] != 1 {
		t.Fatalf("inner run made %d index probes, want the one its tier equality needs", probes[true])
	}
	if probes[false] != 0 {
		t.Fatalf("unindexed inner run made %d index probes, want none", probes[false])
	}
}

// --- the front ends and the boundaries they enforce ------------------------

// TestJoinSourcesOtherThanDatabaseAreRejected pins the rule that makes snapshot
// skew across a join inexpressible rather than merely discouraged. A Source
// naming one table has no catalog to resolve the inner side from, and the
// only alternative — reading it from a second, independently taken snapshot —
// is the failure mode the whole DatabaseSnapshot exists to prevent.
func TestJoinSourcesOtherThanDatabaseAreRejected(t *testing.T) {
	db := joinScaleDatabase(t, 4, 2, 1, false)
	orders, _ := db.Table("orders")
	lone, err := orders.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	q := Select(Path("id")).Join(JoinOn("customers", "customer", JoinKey))

	for name, src := range map[string]Source{
		"FromSnapshot": FromSnapshot(lone),
		"FromSegment":  FromSegment(&store.Segment{}),
		"zero Source":  {},
	} {
		var e Exec
		err := q.RunInto(&e, src)
		if err == nil {
			t.Fatalf("%s accepted a join plan; it must not be able to", name)
		}
		if name != "zero Source" && !strings.Contains(err.Error(), "FromDatabase") {
			t.Fatalf("%s: error %q should name the constructor that works", name, err)
		}
	}

	// The same plan against the catalog those tables live in succeeds, so
	// the rejection above is about the Source and not about the plan.
	var e Exec
	if err := q.RunInto(&e, FromDatabase(db.Snapshot(), "orders")); err != nil {
		t.Fatalf("FromDatabase must accept the same plan: %v", err)
	}

	// And a plan with no join is unaffected by any of this.
	plain := Select(Path("id"))
	if _, err := plain.Run(FromSnapshot(lone)); err != nil {
		t.Fatalf("a query without a join must still run from a lone snapshot: %v", err)
	}
}

// TestJoinFromDatabaseRejectsAnUnknownDrivingTable covers the other name
// resolution: the driving side itself.
func TestJoinFromDatabaseRejectsAnUnknownDrivingTable(t *testing.T) {
	db := joinScaleDatabase(t, 2, 1, 1, false)
	var e Exec
	err := Select(Path("id")).RunInto(&e, FromDatabase(db.Snapshot(), "invoices"))
	if err == nil || !strings.Contains(err.Error(), "invoices") {
		t.Fatalf("got %v, want an error naming the missing table", err)
	}
}

// TestJoinRejectsAnUnknownInnerTable covers the inner name, which is only
// resolvable at execution because the catalog it is resolved against is the one
// the driving side was captured with.
func TestJoinRejectsAnUnknownInnerTable(t *testing.T) {
	db := joinScaleDatabase(t, 2, 1, 1, false)
	var e Exec
	q := Select(Path("id")).Join(JoinOn("suppliers", "customer", JoinKey))
	err := q.RunInto(&e, FromDatabase(db.Snapshot(), "orders"))
	if err == nil || !strings.Contains(err.Error(), "suppliers") {
		t.Fatalf("got %v, want an error naming the missing inner table", err)
	}
}

// TestJoinBuilderErrors pins the builder's compile-time rejections.
func TestJoinBuilderErrors(t *testing.T) {
	cases := []struct {
		name  string
		query *Query
		want  string
	}{
		{"no table", Select(Path("id")).Join(JoinOn("", "a", JoinKey)), "join[0]"},
		{"whole document as the outer key", Select(Path("id")).Join(JoinOn("c", "", JoinKey)), "outer side"},
		{"whole document as the inner key", Select(Path("id")).Join(JoinOn("c", "a", "")), "inner side"},
		{"unparsable outer path", Select(Path("id")).Join(JoinOn("c", "/a/~9", JoinKey)), "~"},
		{"unparsable inner path", Select(Path("id")).Join(JoinOn("c", "a", "/b/~9")), "~"},
		{"unparsable inner filter path", Select(Path("id")).
			Join(JoinOn("c", "a", JoinKey).Where(Cmp("/x/~9", Eq, 1))), "~"},
		{"the zero Join", Select(Path("id")).Join(Join{}), "join[0]"},
		{"the second clause is the bad one", Select(Path("id")).
			Join(JoinOn("c", "a", JoinKey), JoinOn("", "b", JoinKey)), "join[1]"},
	}
	for _, tc := range cases {
		err := tc.query.Prepare()
		if err == nil {
			t.Fatalf("%s: compiled, want an error", tc.name)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: got %q, want it to mention %q", tc.name, err, tc.want)
		}
	}
}

// --- steady-state cost ------------------------------------------------------

// TestJoinRunIntoSteadyAllocs holds a joined execution to the same contract
// TestRunIntoSteadyAllocs holds every other one to: after a warm-up, a repeated
// RunInto into the same Exec allocates nothing. A join adds a whole second
// execution — the inner scan, the collected set, the needles, and either the
// membership or the per-row probe scratch — and every one of those has to come
// out of storage the Workspace already holds, or the join would be the one
// operation in this package that leaks allocation into a hot loop.
func TestJoinRunIntoSteadyAllocs(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		db := joinScaleDatabaseIndexed(t, 512, 64, 16, indexed, indexed)
		catalog := db.Snapshot()
		queries := map[string]*Query{
			"primary key":  Select(Path("id")).Join(JoinOn("customers", "customer", JoinKey)),
			"inner filter": Select(Path("id")).Join(JoinOn("customers", "customer", JoinKey).Where(Cmp("tier", Eq, "pro"))),
			"inner field": Select(Path("id")).
				Join(JoinOn("customers", "customer", "name").Where(Cmp("seat", Lt, 8))),
			// An inner filter over an escaped string: every probe decodes it,
			// so a probe that failed to reset its decoded-string scratch would
			// grow one arena for the length of the outer scan.
			"escaped inner filter": Select(Path("id")).
				Join(JoinOn("customers", "customer", JoinKey).Where(Cmp("label", Eq, "label-1"))),
			"outer filter": Select(Path("id")).Where(Cmp("total", Lt, 400)).Join(JoinOn("customers", "customer", JoinKey)),
			"grouped": Select(Path("customer"), Count()).
				Join(JoinOn("customers", "customer", JoinKey)).GroupBy("customer"),
			"two clauses": Select(Count()).Join(
				JoinOn("customers", "customer", JoinKey),
				JoinOn("customers", "customer", JoinKey).Where(Cmp("seat", Lt, 8))),
			"ordered limited": Select(Path("id")).
				Join(JoinOn("customers", "customer", JoinKey)).OrderBy("id", Desc).Limit(50),
		}
		for _, strategy := range joinStrategies {
			for _, workers := range []int{1, 4} {
				for name, q := range queries {
					t.Run(fmt.Sprintf("indexed=%v/%s/workers=%d/%s",
						indexed, strategy.name, workers, name), func(t *testing.T) {
						runJoinAllocCase(t, q, catalog, strategy.membershipMax, workers)
					})
				}
			}
		}
	}
}

// runJoinAllocCase is one (query, strategy, worker count) point of the join
// allocation contract. The worker count is swept because a parallel filter
// phase gives every worker its own join probe scratch, and a scratch grown per
// execution rather than retained would put the allocation back one level down —
// where a per-row alloc test on the calling goroutine would never see it.
func runJoinAllocCase(t *testing.T, q *Query, catalog store.DatabaseSnapshot, membershipMax, workers int) {
	t.Helper()
	var e Exec
	e.Options.Workers = workers
	e.Options.JoinMembershipMax = membershipMax
	// Two warm-ups: the first grows every buffer, the second settles the ones
	// whose size depends on the first run's high-water mark.
	for range 2 {
		if err := q.RunInto(&e, FromDatabase(catalog, "orders")); err != nil {
			t.Fatal(err)
		}
	}
	if e.Result.RowCount == 0 {
		t.Fatal("the fixture must select rows, or the measurement is of nothing")
	}
	allocs := alloctest.PerRun(25, func() {
		if err := q.RunInto(&e, FromDatabase(catalog, "orders")); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warmed joined RunInto allocated %.2f times, want 0", allocs)
	}
}

// TestJoinPrimaryKeyAndMirroredFieldAgree checks the two spellings of one join
// against each other. The customers fixture stores each document's own key in a
// "name" field, so joining on the primary key and joining on that field ask
// exactly the same question through two entirely different bindings — one that
// can fall back to a keyed probe and one that cannot.
func TestJoinPrimaryKeyAndMirroredFieldAgree(t *testing.T) {
	db := joinScaleDatabase(t, 200, 40, 12, true)
	catalog := db.Snapshot()
	byKey := Select(Path("id")).
		Join(JoinOn("customers", "customer", JoinKey).Where(Cmp("tier", Eq, "pro"))).
		OrderBy("id", Asc)
	byField := Select(Path("id")).
		Join(JoinOn("customers", "customer", "name").Where(Cmp("tier", Eq, "pro"))).
		OrderBy("id", Asc)

	var field Exec
	if err := byField.RunInto(&field, FromDatabase(catalog, "orders")); err != nil {
		t.Fatal(err)
	}
	if field.Result.RowCount == 0 {
		t.Fatal("the fixture must select rows")
	}
	for _, strategy := range joinStrategies {
		var key Exec
		key.Options.JoinMembershipMax = strategy.membershipMax
		if err := byKey.RunInto(&key, FromDatabase(catalog, "orders")); err != nil {
			t.Fatal(err)
		}
		if diff := diffResults(key.Result, field.Result); diff != "" {
			t.Fatalf("%s: joining on the key disagrees with joining on the mirrored field: %s",
				strategy.name, diff)
		}
	}
}

// TestJoinLookupTransientMemoryDoesNotScaleWithOuterRows pins the claim that
// makes the lookup strategy the sound answer when a membership would be
// unbounded: a probe has no build side and materializes nothing, so the
// transient storage it holds is one document's worth however many outer rows
// it is asked about.
//
// The inner filter reads an escaped string on purpose, because the decoded-
// string arena is the one buffer a probe could accidentally let grow: it is
// appended to per row, and only resetting it per probe keeps the peak at one
// document. The two table sizes below differ by a factor of ten and must
// not differ in scratch.
func TestJoinLookupTransientMemoryDoesNotScaleWithOuterRows(t *testing.T) {
	// One decoded label is a handful of bytes; growth proportional to the outer
	// scan would put the larger run three orders of magnitude above this.
	const scratchBound = 4096
	q := Select(Count()).
		Join(JoinOn("customers", "customer", JoinKey).Where(Cmp("label", Eq, "label-1")))

	peaks := map[int]int{}
	for _, outerRows := range []int{2000, 20000} {
		db := joinScaleDatabase(t, outerRows, 64, 64, false)
		var e Exec
		e.Options.JoinMembershipMax = 1 // force the lookup
		if err := q.RunInto(&e, FromDatabase(db.Snapshot(), "orders")); err != nil {
			t.Fatal(err)
		}
		if e.Stats.JoinLookups != 1 {
			t.Fatalf("outerRows=%d: want one lookup binding, got %+v", outerRows, e.Stats)
		}
		if got := e.Stats.JoinProbes + e.Stats.JoinFilterRejected; got != uint64(outerRows) {
			t.Fatalf("outerRows=%d: %d rows answered, want one per outer row: %+v",
				outerRows, got, e.Stats)
		}
		if got, _ := e.Result.Columns[0].Cells[0].Float64(); got == 0 {
			t.Fatalf("outerRows=%d: the fixture must match rows", outerRows)
		}
		peaks[outerRows] = cap(e.Workspace.joins[0].scan.text)
	}
	for outerRows, peak := range peaks {
		if peak > scratchBound {
			t.Fatalf("outerRows=%d: the probe retained %d bytes of decoded-string scratch, "+
				"want at most %d — a lookup join must not accumulate one document's decode into the next",
				outerRows, peak, scratchBound)
		}
	}
}

// TestJoinInTheSQLSubset covers both the storage-aware single physical join
// and the generalized pair-space shapes selected for chains and mixed WHERE.
func TestJoinInTheSQLSubset(t *testing.T) {
	for _, src := range []string{
		`SELECT t.id, u.b FROM t JOIN u ON u.b = t.a`,
		`SELECT t.id, u.b FROM t JOIN u ON u."$key" = t.a`,
		`SELECT t.id FROM t JOIN u ON u.b = t.a WHERE u.tier = 'pro'`,
		`SELECT t.id, SUM(u.n) FROM t JOIN u ON u.b = t.a GROUP BY t.id`,
		`SELECT t.id, u.b FROM t LEFT JOIN u ON u.b = t.a`,
		`SELECT t.id, v.c FROM t JOIN u ON u."$key" = t.a JOIN v ON v.c = u.b`,
		`SELECT t.id, u.b, v.c FROM t JOIN u ON u.b = t.a JOIN v ON v.c = t.a`,
		`SELECT t.id, u.b FROM t JOIN u ON u.b = t.a WHERE t.x = 1 OR u.y = 2`,
	} {
		if _, err := PrepareStatement(src); err != nil {
			t.Fatalf("%q must lower: %v", src, err)
		}
	}
}

// TestJoinSQLNeverUsesTheProgrammaticPhysicalKeySentinel asserts that "$key"
// in SQL is an ordinary quoted JSON field. The programmatic builder retains
// JoinKey for direct store consumers, but the SQL surface derives identity from
// declared JSON primary-key fields and has no physical-key pseudo-column.
func TestJoinSQLNeverUsesTheProgrammaticPhysicalKeySentinel(t *testing.T) {
	db := legacySQLJoinDatabase(t,
		[]string{`{"id":"by-field","a":"field"}`, `{"id":"by-key","a":"r0"}`},
		[]string{`{"$key":"field","tier":"pro","b":2}`}, false)
	for _, clause := range []string{``, ` WHERE u.tier = 'pro'`, ` ORDER BY u.b`} {
		statement, exec, err := runSQLJoin(t, db,
			`SELECT t.id FROM left_docs t JOIN right_docs u ON u."$key" = t.a`+clause)
		if err != nil {
			t.Fatal(err)
		}
		if cur := statement.cursor(&exec.Result); exec.Result.RowCount != 1 || !cur.Next() || cur.Cell(0).String() != `"by-field"` {
			t.Fatalf("%q: %d rows, want the row matching the $key field", clause, exec.Result.RowCount)
		}
		statement.Release()
	}
}
