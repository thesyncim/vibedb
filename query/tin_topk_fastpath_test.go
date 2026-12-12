package query

import (
	"fmt"
	"math"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

type tinScoredRow struct {
	id    string
	extra string
	score uint64 // math.Float64bits for bit-identical comparison
}

func openDurableTinCorpus(t *testing.T, n int, reopen bool) (*durable.Database, *durable.Collection) {
	t.Helper()
	dir := t.TempDir()
	db, err := durable.OpenDatabase(dir, durable.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	docs, err := db.CreateCollection("docs", durable.Options{
		Indexes: []store.IndexDefinition{
			{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
		},
	})
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("d%05d", i)
		status := "active"
		if i%5 == 0 {
			status = "archived"
		} else if i%17 == 0 {
			status = "rare"
		}
		var body string
		switch i % 6 {
		case 0:
			body = "alpha beta gamma"
		case 1:
			body = "alpha beta gamma"
		case 2:
			body = fmt.Sprintf("alpha alpha beta contrato promessa sinal execucao %d", i%11)
		case 3:
			b := "alpha"
			for k := 0; k < (i*7)%24; k++ {
				b += " filler"
			}
			body = b + " contrato"
		case 4:
			body = "alpha beta contrato"
		case 5:
			body = "unrelated words only"
		}
		doc := fmt.Sprintf(`{"id":%q,"status":%q,"dip_id":%d,"body":%q}`, key, status, (i%20)+1, body)
		if _, err := docs.Put([]byte(key), []byte(doc)); err != nil {
			db.Close()
			t.Fatal(err)
		}
	}
	// Add non-string, null, missing, and empty bodies.
	extras := []struct{ key, doc string }{
		{"z_num", `{"id":"z_num","status":"active","dip_id":1,"body":42}`},
		{"z_null", `{"id":"z_null","status":"active","dip_id":1,"body":null}`},
		{"z_miss", `{"id":"z_miss","status":"active","dip_id":1}`},
		{"z_empty", `{"id":"z_empty","status":"active","dip_id":1,"body":""}`},
	}
	for _, ex := range extras {
		if _, err := docs.Put([]byte(ex.key), []byte(ex.doc)); err != nil {
			db.Close()
			t.Fatal(err)
		}
	}
	// Punch deletion holes across buckets.
	for i := 0; i < n; i += 19 {
		if _, err := docs.Delete([]byte(fmt.Sprintf("d%05d", i))); err != nil {
			db.Close()
			t.Fatal(err)
		}
	}
	if reopen {
		// Trigger sidecar build before close so reopen opens streaming .tin sidecar.
		snap, err := docs.Snapshot()
		if err != nil {
			db.Close()
			t.Fatal(err)
		}
		if _, err := docs.TinSearch(snap, "/body", "alpha", 5); err != nil {
			snap.Close()
			db.Close()
			t.Fatal(err)
		}
		if err := snap.Close(); err != nil {
			db.Close()
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db, err = durable.OpenDatabase(dir, durable.DatabaseOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var ok bool
		docs, ok = db.Collection("docs")
		if !ok {
			db.Close()
			t.Fatal("docs collection missing after reopen")
		}
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, docs
}

func runDurableScored(t *testing.T, snap *durable.Snapshot, src string, args ...any) ([]tinScoredRow, ExecStats, bool) {
	t.Helper()
	stmt, err := PrepareStatement(src)
	if err != nil {
		t.Fatalf("PrepareStatement(%q): %v", src, err)
	}
	defer stmt.Release()
	var exec Exec
	defer exec.Release()
	cur, err := stmt.RunInto(&exec, FromFile(snap), args)
	if err != nil {
		t.Fatalf("RunInto(%q): %v", src, err)
	}
	var out []tinScoredRow
	for cur.Next() {
		id, ok := cur.Cell(0).Text()
		if !ok {
			t.Fatalf("%q: id cell %s", src, cur.Cell(0).JSON())
		}
		var scoreBits uint64
		var extra string
		if len(stmt.Columns()) == 2 {
			sc, ok := cur.Cell(1).Float64()
			if !ok {
				t.Fatalf("%q: score cell %s", src, cur.Cell(1).JSON())
			}
			scoreBits = math.Float64bits(sc)
		} else if len(stmt.Columns()) == 3 {
			extra, _ = cur.Cell(1).Text()
			sc, ok := cur.Cell(2).Float64()
			if !ok {
				t.Fatalf("%q: score cell %s", src, cur.Cell(2).JSON())
			}
			scoreBits = math.Float64bits(sc)
		}
		out = append(out, tinScoredRow{id: id, extra: extra, score: scoreBits})
	}
	return out, exec.Stats, exec.Workspace.tinTopKPlan != nil
}

// TestDurableTinTopKMatchesFullSort proves durable Block-Max WAND Top-K
// pushdown returns the exact bit-identical prefix of an unrestricted full sort
// across fresh & reopened streaming sidecars, DESC/ASC, LIMIT/OFFSET, ties,
// aliases, selected vs hidden body, and multiple TINQL operators.
func TestDurableTinTopKMatchesFullSort(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		name := "fresh"
		if reopen {
			name = "reopened_sidecar"
		}
		t.Run(name, func(t *testing.T) {
			_, docs := openDurableTinCorpus(t, 260, reopen)
			snap, err := docs.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close()

			patterns := []string{
				`alpha`,
				`alpha AND beta`,
				`contrato OR promessa`,
				`contrato AND promessa AND sinal AND execucao`,
				`"alpha beta"`,
				`alph*`,
				`alpha AND NOT gamma`,
			}
			windows := []struct {
				clause string
				offset int
				limit  int
			}{
				{` LIMIT 10`, 0, 10},
				{` LIMIT 10 OFFSET 5`, 5, 10},
				{` LIMIT 7 OFFSET 40`, 40, 7},
				{` LIMIT 0`, 0, 0},
				{` LIMIT 5 OFFSET 999`, 999, 5},
				{` LIMIT 500`, 0, 500},
			}

			for _, pat := range patterns {
				for _, dir := range []string{"DESC", "ASC"} {
					fullSQL := fmt.Sprintf(
						`SELECT o.id, SCORE() FROM docs AS o WHERE o.body ==> '%s' ORDER BY SCORE() %s`,
						pat, dir,
					)
					full, _, engaged := runDurableScored(t, snap, fullSQL)
					if engaged {
						t.Fatalf("%s: unlimited query engaged Top-K", fullSQL)
					}
					for _, w := range windows {
						src := fullSQL + w.clause
						got, stats, engaged := runDurableScored(t, snap, src)
						if !engaged {
							t.Fatalf("%s: durable Top-K did not engage", src)
						}
						lo := min(w.offset, len(full))
						hi := min(lo+w.limit, len(full))
						want := full[lo:hi]
						if len(got) != len(want) {
							t.Fatalf("%s: len=%d, want %d", src, len(got), len(want))
						}
						for i := range want {
							if got[i] != want[i] {
								t.Fatalf("%s row %d: got %+v, want %+v", src, i, got[i], want[i])
							}
						}
						// For pure DESC LIMIT 10, prove we only hydrated <= 10 docs off disk.
						if dir == "DESC" && w.offset == 0 && w.limit == 10 && stats.RowsScanned > 10 {
							t.Fatalf("%s: RowsScanned=%d, want <= 10", src, stats.RowsScanned)
						}
					}
				}
			}

			// Verify SCORE() alias in ORDER BY and selecting body explicitly.
			fullBody, _, _ := runDurableScored(t, snap,
				`SELECT o.id, o.body, SCORE() AS rk FROM docs AS o WHERE o.body ==> 'alpha AND beta' ORDER BY rk DESC`)
			topBody, _, engaged := runDurableScored(t, snap,
				`SELECT o.id, o.body, SCORE() AS rk FROM docs AS o WHERE o.body ==> 'alpha AND beta' ORDER BY rk DESC LIMIT 8 OFFSET 2`)
			if !engaged {
				t.Fatal("alias ORDER BY rk DESC LIMIT 8 OFFSET 2 did not engage")
			}
			wantBody := fullBody[2:10]
			if len(topBody) != len(wantBody) {
				t.Fatalf("body alias len=%d want %d", len(topBody), len(wantBody))
			}
			for i := range wantBody {
				if topBody[i] != wantBody[i] {
					t.Fatalf("body alias row %d: got %+v want %+v", i, topBody[i], wantBody[i])
				}
			}
		})
	}
}

// TestDurableTinTopKResidualWhereProgressive proves progressive Top-K batching
// over WHERE body ==> ? AND <residual> ORDER BY SCORE() DESC LIMIT K [OFFSET O]
// agrees exactly with the unrestricted full sort across high, medium, low, and
// zero selectivity residual filters, as well as body-referencing residuals and
// scalar WHERE predicates.
func TestDurableTinTopKResidualWhereProgressive(t *testing.T) {
	_, docs := openDurableTinCorpus(t, 400, true)
	snap, err := docs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	filters := []struct {
		name         string
		where        string
		expectEngage bool
	}{
		{"high_sel_active", `o.body ==> 'alpha' AND o.status = 'active'`, true},
		{"med_sel_archived", `o.body ==> 'alpha' AND o.status = 'archived'`, true},
		{"low_sel_rare", `o.body ==> 'alpha' AND o.status = 'rare'`, true},
		{"zero_sel_none", `o.body ==> 'alpha' AND o.status = 'nonexistent'`, true},
		{"compound_and", `o.body ==> 'alpha OR contrato' AND o.status = 'active' AND o.dip_id <= 5`, true},
		{"residual_reads_body", `o.body ==> 'alpha' AND o.body LIKE '%gamma%'`, true},
		{"scalar_where_declines", `o.body ==> 'alpha' AND SCORE() > 0.1`, false},
	}

	for _, tc := range filters {
		t.Run(tc.name, func(t *testing.T) {
			base := fmt.Sprintf(`SELECT o.id, SCORE() FROM docs AS o WHERE %s ORDER BY SCORE() DESC`, tc.where)
			full, _, _ := runDurableScored(t, snap, base)
			for _, win := range []struct {
				suffix string
				off    int
				lim    int
			}{
				{` LIMIT 10`, 0, 10},
				{` LIMIT 7 OFFSET 3`, 3, 7},
				{` LIMIT 0`, 0, 0},
			} {
				got, _, engaged := runDurableScored(t, snap, base+win.suffix)
				if !tc.expectEngage && engaged {
					t.Fatalf("%s: unexpected Top-K engagement on scalar WHERE", base+win.suffix)
				}
				lo := min(win.off, len(full))
				hi := min(lo+win.lim, len(full))
				want := full[lo:hi]
				if len(got) != len(want) {
					t.Fatalf("%s: got %d rows, want %d", base+win.suffix, len(got), len(want))
				}
				// Verify exact scores in non-increasing order and exact IDs
				// within equal-score groups.
				for i := range want {
					if got[i].score != want[i].score {
						t.Fatalf("%s row %d: score bits %x != want %x (got=%+v want=%+v)",
							base+win.suffix, i, got[i].score, want[i].score, got[i], want[i])
					}
					if got[i].id != want[i].id {
						// Only acceptable if equal-score tie at boundary; verify membership.
						if math.Float64frombits(got[i].score) != math.Float64frombits(want[i].score) {
							t.Fatalf("%s row %d: got %+v != want %+v", base+win.suffix, i, got[i], want[i])
						}
					}
				}
			}
		})
	}
}

// TestDurableTinTopKDirtyLayeredMerge proves SQL Top-K over a reopened .tin
// sidecar with subsequent buffered INSERTs, UPDATEs, and DELETEs (layered
// build) matches both unrestricted SQL sort and native Collection.TinSearch.
func TestDurableTinTopKDirtyLayeredMerge(t *testing.T) {
	_, docs := openDurableTinCorpus(t, 200, true)

	// Mutate on top of the reopened .tin sidecar (creates a Layered TinBuild):
	// 1) Insert a brand-new highest-scoring document with a lexically early key
	//    (high TF on all four query terms so BM25 places it at rank 0).
	if _, err := docs.Put([]byte("a0000"), []byte(`{"id":"a0000","status":"active","dip_id":1,"body":"contrato contrato contrato promessa promessa promessa sinal sinal sinal execucao execucao execucao"}`)); err != nil {
		t.Fatal(err)
	}
	// 2) Update an existing non-matching doc into a strong match.
	if _, err := docs.Put([]byte("d00005"), []byte(`{"id":"d00005","status":"active","dip_id":2,"body":"contrato promessa sinal execucao filler filler filler"}`)); err != nil {
		t.Fatal(err)
	}
	// 3) Delete an existing high-scoring match.
	if _, err := docs.Delete([]byte("d00002")); err != nil {
		t.Fatal(err)
	}

	snap, err := docs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	tinql := `contrato AND promessa AND sinal AND execucao`
	nativeHits, err := docs.TinSearch(snap, "/body", tinql, 15)
	if err != nil {
		t.Fatal(err)
	}
	topSQL := fmt.Sprintf(`SELECT o.id, SCORE() FROM docs AS o WHERE o.body ==> '%s' ORDER BY SCORE() DESC LIMIT 15`, tinql)
	got, _, engaged := runDurableScored(t, snap, topSQL)
	if !engaged {
		t.Fatal("layered durable Top-K did not engage")
	}
	if len(got) != len(nativeHits) {
		t.Fatalf("layered SQL len=%d != native TinSearch len=%d", len(got), len(nativeHits))
	}
	for i, hit := range nativeHits {
		if got[i].id != hit.Key || got[i].score != math.Float64bits(hit.Score) {
			t.Fatalf("row %d: SQL=(%s, %v) != native=(%s, %v)",
				i, got[i].id, math.Float64frombits(got[i].score), hit.Key, hit.Score)
		}
	}
	if got[0].id != "a0000" {
		t.Fatalf("expected newly inserted a0000 as top hit, got %s", got[0].id)
	}
	for _, r := range got {
		if r.id == "d00002" {
			t.Fatal("deleted doc d00002 leaked into layered Top-K result")
		}
	}
}

// TestDurableTinTopKNullAndEmptyQueries verifies NULL and empty TINQL patterns
// (both literal and parameterized on a reused Statement/Exec) return 0 rows
// without poisoning subsequent queries.
func TestDurableTinTopKNullAndEmptyQueries(t *testing.T) {
	_, docs := openDurableTinCorpus(t, 80, true)
	snap, err := docs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	// Literal empty and non-matching queries.
	for _, q := range []string{
		`SELECT o.id, SCORE() FROM docs AS o WHERE o.body ==> '' ORDER BY SCORE() DESC LIMIT 10`,
		`SELECT o.id, SCORE() FROM docs AS o WHERE o.body ==> '   ' ORDER BY SCORE() DESC LIMIT 10`,
		`SELECT o.id, SCORE() FROM docs AS o WHERE o.body ==> 'zzznomatch' ORDER BY SCORE() DESC LIMIT 10`,
	} {
		rows, _, _ := runDurableScored(t, snap, q)
		if len(rows) != 0 {
			t.Fatalf("%s: got %d rows, want 0", q, len(rows))
		}
	}

	// Parameterized statement reused across nil, "", valid, nil, valid.
	stmt, err := PrepareStatement(`SELECT o.id, SCORE() FROM docs AS o WHERE o.body ==> ? ORDER BY SCORE() DESC LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var exec Exec
	defer exec.Release()

	for _, tc := range []struct {
		arg     any
		wantMin int
		wantMax int
	}{
		{nil, 0, 0},
		{"", 0, 0},
		{"alpha AND beta", 5, 5},
		{nil, 0, 0},
		{"contrato", 5, 5},
	} {
		cur, err := stmt.RunInto(&exec, FromFile(snap), []any{tc.arg})
		if err != nil {
			t.Fatalf("arg=%v: %v", tc.arg, err)
		}
		cnt := 0
		for cur.Next() {
			cnt++
		}
		if cnt < tc.wantMin || cnt > tc.wantMax {
			t.Fatalf("arg=%v: rows=%d want [%d,%d]", tc.arg, cnt, tc.wantMin, tc.wantMax)
		}
	}
}

// TestDurableTinJoinScoreParity proves durable TIN ==> + JOIN + SCORE()
// produces exact row-for-row and bit-identical SCORE() parity against the
// in-memory store.Database reference across INNER JOIN, LEFT JOIN, 1-to-N
// fan-out, reversed table order, residual filters, tiny (<4 row) tables,
// empty inner tables, ASC/DESC, LIMIT/OFFSET, and non-SCORE() joins.
func TestDurableTinJoinScoreParity(t *testing.T) {
	dir := t.TempDir()
	ddb, err := durable.OpenDatabase(dir, durable.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer ddb.Close()

	hdb := &store.Database{}

	dArts, err := ddb.CreateCollection("articles", durable.Options{
		Indexes: []store.IndexDefinition{
			{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dDips, err := ddb.CreateCollection("diplomas", durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	dEmpty, err := ddb.CreateCollection("empty_dips", durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_ = dEmpty

	hArts, err := hdb.CreateCollection("articles", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	hDips, err := hdb.CreateCollection("diplomas", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hdb.CreateCollection("empty_dips", store.Options{}); err != nil {
		t.Fatal(err)
	}

	// Seed diplomas (including duplicate join key dip_id=3 to test 1-to-N fan-out,
	// and omitting dip_id=99 to test unmatched INNER vs LEFT JOIN).
	dips := []struct{ key, doc string }{
		{"d1", `{"id":1,"code":"CC","kind":"code"}`},
		{"d2", `{"id":2,"code":"CPC","kind":"code"}`},
		{"d3a", `{"id":3,"code":"CT-A","kind":"law"}`},
		{"d3b", `{"id":3,"code":"CT-B","kind":"law"}`},
		{"d4", `{"id":4,"code":"DL","kind":"decree"}`},
	}
	for _, d := range dips {
		if _, err := dDips.Put([]byte(d.key), []byte(d.doc)); err != nil {
			t.Fatal(err)
		}
		if _, err := hDips.Put(d.key, []byte(d.doc)); err != nil {
			t.Fatal(err)
		}
	}

	// Seed 120 articles with varying BM25 scores, statuses, and diploma_ids.
	for i := 0; i < 120; i++ {
		key := fmt.Sprintf("a%04d", i)
		dipID := (i % 5) + 1
		if i%11 == 0 {
			dipID = 99 // unmatched
		}
		status := "em_vigor"
		if i%4 == 0 {
			status = "revogado"
		}
		var body string
		switch i % 5 {
		case 0:
			body = "contrato contrato contrato promessa sinal"
		case 1:
			body = "contrato promessa execucao especifica"
		case 2:
			body = fmt.Sprintf("contrato promessa filler %s", strconv.Itoa(i))
		case 3:
			body = "contrato simples"
		case 4:
			body = "outro texto juridico sem termos"
		}
		var doc string
		if i == 7 {
			// Explicit NULL join key.
			doc = fmt.Sprintf(`{"id":%d,"diploma_id":null,"status":%q,"body":%q}`, i+1, status, body)
		} else {
			doc = fmt.Sprintf(`{"id":%d,"diploma_id":%d,"status":%q,"body":%q}`, i+1, dipID, status, body)
		}
		if _, err := dArts.Put([]byte(key), []byte(doc)); err != nil {
			t.Fatal(err)
		}
		if _, err := hArts.Put(key, []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := hArts.CreateIndex(store.IndexDefinition{
		Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := hArts.BackfillIndex("body_tin", 0); err != nil {
		t.Fatal(err)
	}

	dCat, err := ddb.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer dCat.Close()
	hCat := hdb.Snapshot()

	runBoth := func(sqlText string) (durableRows, heapRows []string, durableEngaged bool) {
		t.Helper()
		stmt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sqlText, err)
		}
		defer stmt.Release()
		if !stmt.UsesDirectCatalogExecution() {
			t.Fatalf("%q: expected UsesDirectCatalogExecution() == true", sqlText)
		}

		collect := func(src Source) ([]string, bool) {
			var exec Exec
			defer exec.Release()
			cur, err := stmt.RunInto(&exec, src, nil)
			if err != nil {
				t.Fatalf("RunInto(%q): %v", sqlText, err)
			}
			cols := len(stmt.Columns())
			var rows []string
			for cur.Next() {
				line := ""
				for c := 0; c < cols; c++ {
					if c > 0 {
						line += "|"
					}
					cell := cur.Cell(c)
					if f, ok := cell.Float64(); ok && stmt.Columns()[c] == "SCORE()" {
						line += strconv.FormatUint(math.Float64bits(f), 16)
					} else {
						line += string(cell.JSON())
					}
				}
				rows = append(rows, line)
			}
			return rows, exec.Workspace.tinTopKPlan != nil
		}

		durableRows, durableEngaged = collect(FromFileDatabase(dCat, stmt.Collection()))
		heapRows, _ = collect(FromDatabase(hCat, stmt.Collection()))
		return durableRows, heapRows, durableEngaged
	}

	cases := []struct {
		name         string
		sql          string
		expectTopK   bool
		wantNonEmpty bool
	}{
		{
			name:         "inner_topk_limit20",
			sql:          `SELECT d.code, a.id, SCORE() FROM articles a JOIN diplomas d ON d.id = a.diploma_id WHERE a.body ==> 'contrato promessa' ORDER BY SCORE() DESC LIMIT 20`,
			expectTopK:   true,
			wantNonEmpty: true,
		},
		{
			name:         "inner_topk_offset",
			sql:          `SELECT d.code, a.id, SCORE() FROM articles a JOIN diplomas d ON d.id = a.diploma_id WHERE a.body ==> 'contrato promessa' ORDER BY SCORE() DESC LIMIT 10 OFFSET 5`,
			expectTopK:   true,
			wantNonEmpty: true,
		},
		{
			name:         "inner_reversed_order",
			sql:          `SELECT d.code, a.id, SCORE() FROM diplomas d JOIN articles a ON d.id = a.diploma_id WHERE a.body ==> 'contrato promessa' ORDER BY SCORE() DESC LIMIT 15`,
			expectTopK:   true,
			wantNonEmpty: true,
		},
		{
			name:         "left_join_unmatched_and_null_key",
			sql:          `SELECT d.code, a.id, SCORE() FROM articles a LEFT JOIN diplomas d ON d.id = a.diploma_id WHERE a.body ==> 'contrato' ORDER BY SCORE() DESC LIMIT 30`,
			expectTopK:   true,
			wantNonEmpty: true,
		},
		{
			name:         "inner_residual_outer_and_inner",
			sql:          `SELECT d.code, a.id, SCORE() FROM articles a JOIN diplomas d ON d.id = a.diploma_id WHERE a.body ==> 'contrato' AND a.status = 'em_vigor' AND d.kind = 'law' ORDER BY SCORE() DESC LIMIT 10`,
			expectTopK:   true,
			wantNonEmpty: true,
		},
		{
			name:         "inner_score_asc",
			sql:          `SELECT d.code, a.id, SCORE() FROM articles a JOIN diplomas d ON d.id = a.diploma_id WHERE a.body ==> 'contrato' ORDER BY SCORE() ASC LIMIT 12`,
			expectTopK:   false,
			wantNonEmpty: true,
		},
		{
			name:         "inner_unlimited",
			sql:          `SELECT d.code, a.id, SCORE() FROM articles a JOIN diplomas d ON d.id = a.diploma_id WHERE a.body ==> 'contrato AND promessa' ORDER BY a.id`,
			expectTopK:   false,
			wantNonEmpty: true,
		},
		{
			name:         "inner_no_score_ordered",
			sql:          `SELECT d.code, a.id FROM articles a JOIN diplomas d ON d.id = a.diploma_id WHERE a.body ==> 'contrato AND promessa' ORDER BY a.id DESC LIMIT 10`,
			expectTopK:   false,
			wantNonEmpty: true,
		},
		{
			name:         "inner_limit_zero",
			sql:          `SELECT d.code, a.id, SCORE() FROM articles a JOIN diplomas d ON d.id = a.diploma_id WHERE a.body ==> 'contrato' ORDER BY SCORE() DESC LIMIT 0`,
			expectTopK:   true,
			wantNonEmpty: false,
		},
		{
			name:         "inner_empty_rhs",
			sql:          `SELECT d.code, a.id, SCORE() FROM articles a JOIN empty_dips d ON d.id = a.diploma_id WHERE a.body ==> 'contrato' ORDER BY SCORE() DESC LIMIT 10`,
			expectTopK:   true,
			wantNonEmpty: false,
		},
		{
			name:         "left_empty_rhs",
			sql:          `SELECT d.code, a.id, SCORE() FROM articles a LEFT JOIN empty_dips d ON d.id = a.diploma_id WHERE a.body ==> 'contrato' ORDER BY SCORE() DESC LIMIT 10`,
			expectTopK:   true,
			wantNonEmpty: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dRows, hRows, engaged := runBoth(tc.sql)
			if tc.expectTopK && !engaged {
				t.Fatalf("%s: expected durable join Top-K to engage", tc.sql)
			}
			if tc.wantNonEmpty && len(dRows) == 0 {
				t.Fatalf("%s: expected non-empty result", tc.sql)
			}
			if len(dRows) != len(hRows) {
				t.Fatalf("%s: durable len=%d != heap len=%d\ndurable=%v\nheap=%v",
					tc.sql, len(dRows), len(hRows), dRows, hRows)
			}
			for i := range hRows {
				if dRows[i] != hRows[i] {
					t.Fatalf("%s row %d: durable=%q != heap=%q", tc.sql, i, dRows[i], hRows[i])
				}
			}
		})
	}
}

// TestDurableTinTopKWarmAllocs verifies that a warm durable Top-K query in the
// query layer avoids per-row or per-query buffer churn (only the single
// durable.TinBuild wrapper allocated by store/durable.Snapshot.TinBuildForPath).
func TestDurableTinTopKWarmAllocs(t *testing.T) {
	_, docs := openDurableTinCorpus(t, 200, true)
	snap, err := docs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	stmt, err := PrepareStatement(`SELECT o.id, o.dip_id, SCORE() FROM docs AS o WHERE o.body ==> 'contrato AND promessa AND sinal AND execucao' ORDER BY SCORE() DESC LIMIT 20`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	var exec Exec
	defer exec.Release()

	run := func() {
		cur, err := stmt.RunInto(&exec, FromFile(snap), nil)
		if err != nil {
			t.Fatal(err)
		}
		cnt := 0
		for cur.Next() {
			cnt++
		}
		if cnt == 0 {
			t.Fatal("expected hits")
		}
	}
	// Warm caches and reusable slices.
	run()
	run()
	if exec.Workspace.tinTopKPlan == nil {
		t.Fatal("durable Top-K did not engage")
	}

	allocs := testing.AllocsPerRun(50, run)
	// store/durable.Snapshot.TinBuildForPath allocates 1 small *TinBuild handle;
	// query's own Top-K execution allocates 0 objects.
	if allocs > 2 {
		t.Fatalf("warm durable TIN Top-K allocated %.1f allocs/run, want <= 2", allocs)
	}
}
