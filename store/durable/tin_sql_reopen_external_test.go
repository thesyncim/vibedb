package durable_test

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// Reopened durable full text through SQL: the build opens from its .tin
// sidecar as a streaming reader, and ==> and SCORE() serve every operator
// family from it without hydrating — the same rows and score bits the
// in-memory build returned before the reopen.

func tinSQLBody(i int) string {
	switch {
	case i < 20:
		return fmt.Sprintf("zipf zipf zipf zipf zipf luxury timepiece common filler %05d", i)
	case i%13 == 0:
		return fmt.Sprintf("zipf zipf luxury archive words common filler %05d", i)
	case i%7 == 0:
		return fmt.Sprintf("sapphire crystal luxury words common %05d", i)
	default:
		return fmt.Sprintf("zipf ordinary filler padding words here more words common %05d", i)
	}
}

// runTinSQL runs src over the catalog's "docs" and returns each row's id
// plus, for SCORE() statements, the score's bits.
func runTinSQL(tb testing.TB, catalog durable.DatabaseSnapshot, src string) [][2]string {
	tb.Helper()
	statement, err := query.PrepareStatement(src)
	if err != nil {
		tb.Fatal(err)
	}
	defer statement.Release()
	exec := query.Exec{}
	defer exec.Release()
	cursor, err := statement.RunInto(&exec, query.FromFileDatabase(catalog, "docs"), nil)
	if err != nil {
		tb.Fatalf("%s: %v", src, err)
	}
	var rows [][2]string
	for cursor.Next() {
		id, ok := cursor.Cell(0).Text()
		if !ok {
			tb.Fatalf("%s: id cell %s", src, cursor.Cell(0).JSON())
		}
		var bits string
		if strings.Contains(src, "SCORE()") {
			score, ok := cursor.Cell(1).Float64()
			if !ok {
				tb.Fatalf("%s: score cell %s", src, cursor.Cell(1).JSON())
			}
			bits = strconv.FormatUint(math.Float64bits(score), 16)
		}
		rows = append(rows, [2]string{id, bits})
	}
	return rows
}

func TestSQLTinReopenStreamsEveryOperatorWithoutHydration(t *testing.T) {
	dir := t.TempDir()
	db, err := durable.OpenDatabase(dir, durable.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	docs, err := db.CreateCollection("docs", durable.Options{Indexes: []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1200; i++ {
		key := fmt.Sprintf("doc-%05d", i)
		doc := `{"id":` + strconv.Quote(key) + `,"body":` + strconv.Quote(tinSQLBody(i)) + `}`
		if _, err := docs.Put([]byte(key), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	tinql := []string{
		`zipf`, `luxury AND timepiece`, `luxury OR sapphire`, `"luxury timepiece"`, `time*`,
		`luxury AND NOT sapphire`, `(luxury OR sapphire) AND NOT (archive AND words)`,
		`(luxury AND timepiece)^2 OR crystal`, `AT LEAST 2 OF [luxury sapphire timepiece archive]`,
		`luxury NEAR/2 timepiece`, `luxury THEN/1 timepiece`, `(luxury NEAR/4 common) ENCLOSES timepiece`,
		`timepiece IN FIRST 7 WORDS`, `archive IN LAST 50%`, `saphire~1 OR MATCHES crys.*`, `* AND NOT zipf`,
	}
	var statements []string
	for _, q := range tinql {
		statements = append(statements,
			`SELECT o.id FROM docs AS o WHERE o.body ==> '`+q+`' ORDER BY o.id`,
			`SELECT o.id, SCORE() FROM docs AS o WHERE o.body ==> '`+q+`' ORDER BY o.id`,
			`SELECT o.id, SCORE() FROM docs AS o WHERE o.body ==> '`+q+`' ORDER BY SCORE() DESC LIMIT 7`,
		)
	}
	catalog, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	want := make([][][2]string, len(statements))
	for i, src := range statements {
		want[i] = runTinSQL(t, catalog, src)
	}
	// The first statement's build offers the sidecar; close drains it.
	if err := catalog.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = durable.OpenDatabase(dir, durable.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	catalog, err = db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer catalog.Close()
	for i, src := range statements {
		got := runTinSQL(t, catalog, src)
		if len(got) != len(want[i]) {
			t.Fatalf("%s: %d rows after reopen, want %d", src, len(got), len(want[i]))
		}
		for r := range got {
			if got[r] != want[i][r] {
				t.Fatalf("%s row %d: %v after reopen, want %v", src, r, got[r], want[i][r])
			}
		}
	}
	coll, ok := db.Collection("docs")
	if !ok {
		t.Fatal("missing docs after reopen")
	}
	snap, ok := catalog.Collection("docs")
	if !ok {
		t.Fatal("missing docs snapshot")
	}
	streaming, hydrated, cached := durable.TinBuildStateForTest(coll, snap, "body_tin")
	if !cached || !streaming {
		t.Fatalf("reopened build cached=%v streaming=%v, want a sidecar reader", cached, streaming)
	}
	if hydrated {
		t.Fatal("SQL ==> / SCORE() hydrated the reopened build")
	}
}
