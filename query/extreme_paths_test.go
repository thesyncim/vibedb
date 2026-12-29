package query

import (
	"fmt"
	"reflect"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/document"
)

// TestTypedExtremesAcrossWorkers runs typed MIN and MAX through the serial
// and parallel engines (worker partials merge in input order) and the
// column-batch kernels, over enough rows to cross batch boundaries: every
// configuration agrees with an independently computed answer.
func TestTypedExtremesAcrossWorkers(t *testing.T) {
	const rows = 20_000
	seg := &store.Segment{ShapeTapes: true, Options: document.IndexOptions{HashKeys: true}}
	type want struct{ minName, maxName, maxIv, tie string }
	expect := make(map[int]*want)
	for i := range rows {
		g := i % 7
		name := fmt.Sprintf("n%05d", (i*7919)%rows)
		// Interval order differs from byte order: "3 days" > "71:00:00".
		iv := "71:00:00"
		if i == 12345 {
			iv = "3 days"
		}
		// Equal intervals in two spellings: MIN keeps the later input.
		tie := "1 day"
		if i%2 == 1 {
			tie = "24:00:00"
		}
		doc := fmt.Sprintf(`{"id":%d,"g":%d,"name":%q,"iv":%q,"t":%q,"b":true}`, i, g, name, iv, tie)
		if _, err := seg.Append([]byte(doc)); err != nil {
			t.Fatal(err)
		}
		w := expect[g]
		if w == nil {
			w = &want{minName: name, maxName: name, maxIv: iv}
			expect[g] = w
		}
		w.minName, w.maxName = min(w.minName, name), max(w.maxName, name)
		w.tie = tie
		if iv == "3 days" {
			w.maxIv = iv
		}
	}
	types := map[string]sqlast.SQLType{"/g": sqlast.SQLTypeInt8, "/name": sqlast.SQLTypeText, "/iv": sqlast.SQLTypeInterval, "/t": sqlast.SQLTypeInterval, "/b": sqlast.SQLTypeBool}
	const q = `SELECT g, MIN(name), MAX(name), MAX(iv), MIN(t) FROM docs GROUP BY g ORDER BY g`
	var wantRows [][]string
	for g := range 7 {
		w := expect[g]
		wantRows = append(wantRows, []string{fmt.Sprint(g), fmt.Sprintf("%q", w.minName), fmt.Sprintf("%q", w.maxName), fmt.Sprintf("%q", w.maxIv), fmt.Sprintf("%q", w.tie)})
	}
	for _, workers := range []int{1, 4} {
		tree, err := sqlast.Parse(q)
		if err != nil {
			t.Fatal(err)
		}
		if err := sqlast.BindColumnTypes(tree, func(_, pointer string) sqlast.SQLType { return types[pointer] }); err != nil {
			t.Fatal(err)
		}
		stmt, err := PrepareParsedStatement(q, tree)
		if err != nil {
			t.Fatal(err)
		}
		var exec Exec
		exec.Options.Workers = workers
		exec.Options.MemoryBytes = 256 << 20
		cur, err := stmt.RunInto(&exec, FromSegment(seg), nil)
		if err != nil {
			t.Fatal(err)
		}
		got := collectCursorJSONRows(cur, 5)
		exec.Release()
		stmt.Release()
		if !reflect.DeepEqual(got, wantRows) {
			t.Fatalf("workers=%d:\ngot  %v\nwant %v", workers, got, wantRows)
		}
	}

	// MIN over a boolean is an undefined function, not a silent NULL.
	tree, err := sqlast.Parse(`SELECT MIN(b) FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	err = sqlast.BindColumnTypes(tree, func(_, pointer string) sqlast.SQLType { return types[pointer] })
	if e, ok := err.(*sqlast.UndefinedAggregateError); !ok || e.SQLState() != "42883" {
		t.Fatalf("MIN(boolean) bind error = %v", err)
	}
}
