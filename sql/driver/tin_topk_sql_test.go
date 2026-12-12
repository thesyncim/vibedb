package driver

import (
	stdsql "database/sql"
	"fmt"
	"math"
	"path/filepath"
	"testing"
)

type sqlScoredRow struct {
	col0  string
	col1  string
	score uint64
}

func scanScored2(t *testing.T, rows *stdsql.Rows) []sqlScoredRow {
	t.Helper()
	defer rows.Close()
	var out []sqlScoredRow
	for rows.Next() {
		var id string
		var score float64
		if err := rows.Scan(&id, &score); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, sqlScoredRow{col0: id, score: math.Float64bits(score)})
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return out
}

func scanScored3(t *testing.T, rows *stdsql.Rows) []sqlScoredRow {
	t.Helper()
	defer rows.Close()
	var out []sqlScoredRow
	for rows.Next() {
		var a stdsql.NullString
		var b string
		var score float64
		if err := rows.Scan(&a, &b, &score); err != nil {
			t.Fatalf("scan3: %v", err)
		}
		v0 := "<NULL>"
		if a.Valid {
			v0 = a.String
		}
		out = append(out, sqlScoredRow{col0: v0, col1: b, score: math.Float64bits(score)})
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return out
}

// TestSQLTinTopKPushdownAndReopenParity exercises the full database/sql driver
// pipeline for WHERE col ==> ? [AND residual] ORDER BY SCORE() DESC LIMIT K
// [OFFSET O], aliases, NULL/empty queries, dirty buffered writes on top of a
// reopened .tin sidecar, and uncommitted transaction overlays.
func TestSQLTinTopKPushdownAndReopenParity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tin_topk.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, ddl := range []string{
		`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, diploma_id BIGINT NOT NULL, status TEXT NOT NULL, article_key TEXT NOT NULL, body TEXT NOT NULL)`,
		`CREATE INDEX idx_av_body_tin ON article_versions (body) USING tin`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			db.Close()
			t.Fatalf("%s: %v", ddl, err)
		}
	}

	for i := 1; i <= 160; i++ {
		status := "em_vigor"
		if i%4 == 0 {
			status = "revogado"
		} else if i%15 == 0 {
			status = "suspenso"
		}
		var body string
		switch i % 5 {
		case 0:
			body = fmt.Sprintf("contrato promessa sinal execucao especifica contrato %d", i%7)
		case 1:
			body = "contrato promessa sinal execucao"
		case 2:
			body = "contrato promessa sinal"
		case 3:
			body = "contrato promessa"
		case 4:
			body = "disposicao geral de direito civil"
		}
		if _, err := db.Exec(
			`INSERT INTO article_versions (id, diploma_id, status, article_key, body) VALUES (?, ?, ?, ?, ?)`,
			i, (i%10)+1, status, fmt.Sprintf("art_%d", i), body,
		); err != nil {
			db.Close()
			t.Fatal(err)
		}
	}

	// Trigger .tin sidecar persistence before reopen.
	rows, err := db.Query(`SELECT id, SCORE() FROM article_versions WHERE body ==> 'contrato' ORDER BY SCORE() DESC LIMIT 5`)
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	_ = scanScored2(t, rows)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen from persisted .tin sidecar.
	db = openTinTestDB(t, path)

	// 1. Pure Top-K parity (LIMIT, OFFSET, alias, parameterized).
	fullRows, err := db.Query(`SELECT article_key, SCORE() FROM article_versions WHERE body ==> 'contrato promessa sinal' ORDER BY SCORE() DESC`)
	if err != nil {
		t.Fatal(err)
	}
	full := scanScored2(t, fullRows)
	if len(full) < 40 {
		t.Fatalf("expected >= 40 full matches, got %d", len(full))
	}

	stmt, err := db.Prepare(`SELECT article_key, SCORE() AS relevance FROM article_versions WHERE body ==> ? ORDER BY relevance DESC LIMIT 12 OFFSET 4`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()

	gotRows, err := stmt.Query("contrato promessa sinal")
	if err != nil {
		t.Fatal(err)
	}
	got := scanScored2(t, gotRows)
	want := full[4:16]
	if len(got) != len(want) {
		t.Fatalf("Top-K len=%d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Top-K row %d: got %+v, want %+v", i, got[i], want[i])
		}
	}

	// 2. NULL and empty query on the same prepared statement, followed by valid reuse.
	for _, arg := range []any{nil, "", "   ", "termoinexistente"} {
		r, err := stmt.Query(arg)
		if err != nil {
			t.Fatalf("stmt.Query(%v): %v", arg, err)
		}
		if res := scanScored2(t, r); len(res) != 0 {
			t.Fatalf("stmt.Query(%v) returned %d rows, want 0", arg, len(res))
		}
	}
	gotAgainRows, err := stmt.Query("contrato promessa sinal")
	if err != nil {
		t.Fatal(err)
	}
	gotAgain := scanScored2(t, gotAgainRows)
	if len(gotAgain) != len(want) {
		t.Fatalf("reused stmt after NULL len=%d, want %d", len(gotAgain), len(want))
	}
	for i := range want {
		if gotAgain[i] != want[i] {
			t.Fatalf("reused stmt row %d: got %+v, want %+v", i, gotAgain[i], want[i])
		}
	}

	// 3. Residual WHERE predicates (progressive Top-K batching).
	for _, status := range []string{"em_vigor", "revogado", "suspenso", "inexistente"} {
		rFull, err := db.Query(
			`SELECT article_key, SCORE() FROM article_versions WHERE body ==> ? AND status = ? ORDER BY SCORE() DESC`,
			"contrato promessa", status,
		)
		if err != nil {
			t.Fatal(err)
		}
		wantRes := scanScored2(t, rFull)
		rTop, err := db.Query(
			`SELECT article_key, SCORE() FROM article_versions WHERE body ==> ? AND status = ? ORDER BY SCORE() DESC LIMIT 8 OFFSET 2`,
			"contrato promessa", status,
		)
		if err != nil {
			t.Fatal(err)
		}
		gotRes := scanScored2(t, rTop)
		lo := min(2, len(wantRes))
		hi := min(lo+8, len(wantRes))
		wantSlice := wantRes[lo:hi]
		if len(gotRes) != len(wantSlice) {
			t.Fatalf("residual status=%s: len=%d want %d", status, len(gotRes), len(wantSlice))
		}
		for i := range wantSlice {
			if gotRes[i].score != wantSlice[i].score {
				t.Fatalf("residual status=%s row %d: score bits %x != %x", status, i, gotRes[i].score, wantSlice[i].score)
			}
		}
	}

	// 4. Dirty buffered writes (INSERT + UPDATE + DELETE) merged with sealed .tin sidecar.
	if _, err := db.Exec(`INSERT INTO article_versions (id, diploma_id, status, article_key, body) VALUES (999, 1, 'em_vigor', 'art_new', 'contrato contrato contrato promessa promessa promessa sinal sinal sinal execucao execucao execucao')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE article_versions SET body = 'sem correspondencia alguma' WHERE id = 5`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DELETE FROM article_versions WHERE id = 10`); err != nil {
		t.Fatal(err)
	}

	rDirtyFull, err := db.Query(`SELECT article_key, SCORE() FROM article_versions WHERE body ==> 'contrato AND promessa AND sinal AND execucao' ORDER BY SCORE() DESC`)
	if err != nil {
		t.Fatal(err)
	}
	dirtyFull := scanScored2(t, rDirtyFull)
	rDirtyTop, err := db.Query(`SELECT article_key, SCORE() FROM article_versions WHERE body ==> 'contrato AND promessa AND sinal AND execucao' ORDER BY SCORE() DESC LIMIT 10`)
	if err != nil {
		t.Fatal(err)
	}
	dirtyTop := scanScored2(t, rDirtyTop)
	if len(dirtyTop) != min(10, len(dirtyFull)) {
		t.Fatalf("dirty layered Top-K len=%d want %d", len(dirtyTop), min(10, len(dirtyFull)))
	}
	if dirtyTop[0].col0 != "art_new" {
		t.Fatalf("expected art_new at rank 0 after dirty INSERT, got %s", dirtyTop[0].col0)
	}
	for i := range dirtyTop {
		if dirtyTop[i] != dirtyFull[i] {
			t.Fatalf("dirty layered row %d: got %+v want %+v", i, dirtyTop[i], dirtyFull[i])
		}
	}

	// 5. Uncommitted transaction overlay with ORDER BY SCORE() DESC LIMIT K.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO article_versions (id, diploma_id, status, article_key, body) VALUES (1000, 1, 'em_vigor', 'art_tx_top', 'contrato contrato contrato contrato promessa promessa promessa promessa sinal sinal sinal sinal execucao execucao execucao execucao')`); err != nil {
		t.Fatal(err)
	}
	txRows, err := tx.Query(`SELECT article_key, SCORE() FROM article_versions WHERE body ==> 'contrato AND promessa AND sinal AND execucao' ORDER BY SCORE() DESC LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	txTop := scanScored2(t, txRows)
	if len(txTop) != 5 || txTop[0].col0 != "art_tx_top" {
		t.Fatalf("tx overlay Top-5 = %+v, want art_tx_top first", txTop)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
}

// TestSQLTinJoinScoreEndToEnd proves TIN ==> + JOIN + SCORE() works cleanly
// and accurately through database/sql across INNER JOIN, LEFT JOIN, reversed
// table order, 1-to-N fan-out, residual filters on both tables, LIMIT/OFFSET,
// NULL/empty queries, and reopened .tin sidecars.
func TestSQLTinJoinScoreEndToEnd(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tin_join.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, ddl := range []string{
		`CREATE TABLE diplomas (id BIGINT PRIMARY KEY, short_code TEXT NOT NULL, kind TEXT NOT NULL)`,
		`CREATE TABLE article_versions (id BIGINT PRIMARY KEY, diploma_id BIGINT, status TEXT NOT NULL, body TEXT NOT NULL)`,
		`CREATE INDEX idx_av_tin ON article_versions (body) USING tin`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			db.Close()
			t.Fatalf("%s: %v", ddl, err)
		}
	}

	for _, d := range []struct {
		id         int
		code, kind string
	}{
		{1, "CC", "codigo"},
		{2, "CPC", "codigo"},
		{3, "CT", "codigo"},
		{4, "DL446", "decreto"},
	} {
		if _, err := db.Exec(`INSERT INTO diplomas (id, short_code, kind) VALUES (?, ?, ?)`, d.id, d.code, d.kind); err != nil {
			db.Close()
			t.Fatal(err)
		}
	}

	for i := 1; i <= 100; i++ {
		var dipID any = (i % 4) + 1
		if i%13 == 0 {
			dipID = 999 // unmatched
		} else if i == 17 {
			dipID = nil // NULL FK
		}
		status := "em_vigor"
		if i%3 == 0 {
			status = "revogado"
		}
		var body string
		switch i % 4 {
		case 0:
			body = "contrato contrato promessa sinal execucao"
		case 1:
			body = "contrato promessa sinal"
		case 2:
			body = "contrato promessa"
		case 3:
			body = "norma geral administrativa"
		}
		if _, err := db.Exec(
			`INSERT INTO article_versions (id, diploma_id, status, body) VALUES (?, ?, ?, ?)`,
			i, dipID, status, body,
		); err != nil {
			db.Close()
			t.Fatal(err)
		}
	}

	// Build & persist .tin sidecar, then reopen.
	rWarm, err := db.Query(`SELECT id FROM article_versions WHERE body ==> 'contrato' LIMIT 1`)
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	for rWarm.Next() {
	}
	_ = rWarm.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = openTinTestDB(t, path)

	// 1. LexSimplex exact shape: a JOIN d WHERE a.body ==> ? ORDER BY SCORE() DESC LIMIT 20.
	rFull, err := db.Query(`
		SELECT d.short_code, a.id, SCORE()
		FROM article_versions a
		JOIN diplomas d ON d.id = a.diploma_id
		WHERE a.body ==> 'contrato promessa'
		ORDER BY SCORE() DESC
	`)
	if err != nil {
		t.Fatalf("full join query: %v", err)
	}
	full := scanScored3(t, rFull)
	if len(full) < 40 {
		t.Fatalf("expected >= 40 joined matches, got %d", len(full))
	}

	stmt, err := db.Prepare(`
		SELECT d.short_code, a.id, SCORE()
		FROM article_versions a
		JOIN diplomas d ON d.id = a.diploma_id
		WHERE a.body ==> ?
		ORDER BY SCORE() DESC
		LIMIT 15 OFFSET 3
	`)
	if err != nil {
		t.Fatalf("prepare join: %v", err)
	}
	defer stmt.Close()

	rTop, err := stmt.Query("contrato promessa")
	if err != nil {
		t.Fatalf("query join: %v", err)
	}
	top := scanScored3(t, rTop)
	want := full[3:18]
	if len(top) != len(want) {
		t.Fatalf("join Top-K len=%d want %d", len(top), len(want))
	}
	for i := range want {
		if top[i] != want[i] {
			t.Fatalf("join Top-K row %d: got %+v want %+v", i, top[i], want[i])
		}
	}

	// 2. Reversed table order (diplomas d JOIN article_versions a) must match identically.
	rRev, err := db.Query(`
		SELECT d.short_code, a.id, SCORE()
		FROM diplomas d
		JOIN article_versions a ON d.id = a.diploma_id
		WHERE a.body ==> 'contrato promessa'
		ORDER BY SCORE() DESC
		LIMIT 15 OFFSET 3
	`)
	if err != nil {
		t.Fatalf("reversed join query: %v", err)
	}
	rev := scanScored3(t, rRev)
	if len(rev) != len(want) {
		t.Fatalf("reversed join len=%d want %d", len(rev), len(want))
	}
	for i := range want {
		if rev[i] != want[i] {
			t.Fatalf("reversed join row %d: got %+v want %+v", i, rev[i], want[i])
		}
	}

	// 3. LEFT JOIN preserves unmatched & NULL diploma_id rows with <NULL> short_code.
	rLeft, err := db.Query(`
		SELECT d.short_code, a.id, SCORE()
		FROM article_versions a
		LEFT JOIN diplomas d ON d.id = a.diploma_id
		WHERE a.body ==> 'contrato promessa'
		ORDER BY SCORE() DESC
		LIMIT 80
	`)
	if err != nil {
		t.Fatalf("left join query: %v", err)
	}
	leftRows := scanScored3(t, rLeft)
	sawNull := false
	for _, r := range leftRows {
		if r.col0 == "<NULL>" {
			sawNull = true
			if math.Float64frombits(r.score) <= 0 {
				t.Fatalf("LEFT JOIN unmatched row %s had non-positive score", r.col1)
			}
		}
	}
	if !sawNull {
		t.Fatal("LEFT JOIN did not preserve unmatched/NULL diploma_id rows")
	}

	// 4. Residual filters on BOTH outer and inner tables.
	rBothFull, err := db.Query(`
		SELECT d.short_code, a.id, SCORE()
		FROM article_versions a
		JOIN diplomas d ON d.id = a.diploma_id
		WHERE a.body ==> 'contrato' AND a.status = 'em_vigor' AND d.kind = 'codigo'
		ORDER BY SCORE() DESC
	`)
	if err != nil {
		t.Fatal(err)
	}
	bothFull := scanScored3(t, rBothFull)
	rBothTop, err := db.Query(`
		SELECT d.short_code, a.id, SCORE()
		FROM article_versions a
		JOIN diplomas d ON d.id = a.diploma_id
		WHERE a.body ==> 'contrato' AND a.status = 'em_vigor' AND d.kind = 'codigo'
		ORDER BY SCORE() DESC
		LIMIT 10
	`)
	if err != nil {
		t.Fatal(err)
	}
	bothTop := scanScored3(t, rBothTop)
	if len(bothTop) != min(10, len(bothFull)) {
		t.Fatalf("both-filtered join len=%d want %d", len(bothTop), min(10, len(bothFull)))
	}
	for i := range bothTop {
		if bothTop[i] != bothFull[i] {
			t.Fatalf("both-filtered join row %d: got %+v want %+v", i, bothTop[i], bothFull[i])
		}
	}

	// 5. NULL and empty pattern on prepared JOIN statement.
	for _, arg := range []any{nil, ""} {
		r, err := stmt.Query(arg)
		if err != nil {
			t.Fatalf("join stmt.Query(%v): %v", arg, err)
		}
		if res := scanScored3(t, r); len(res) != 0 {
			t.Fatalf("join stmt.Query(%v) returned %d rows, want 0", arg, len(res))
		}
	}
}
