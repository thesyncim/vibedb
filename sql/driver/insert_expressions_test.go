package driver

import (
	stdsql "database/sql"
	"fmt"
	"testing"
	"time"
)

// A prepared INSERT keeps the plans of its computed values. Each execution must
// still see its own parameters, NULLs and clock.
func TestPreparedInsertExpressions(t *testing.T) {
	db := openTestDB(t)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatal(query, err)
		}
	}
	exec(`CREATE TABLE made (id INTEGER PRIMARY KEY, label TEXT, n INTEGER, at TIMESTAMPTZ)`)
	one, err := db.Prepare(`INSERT INTO made VALUES ($1, 'row ' || $2, $1 * 2 + 1, now())`)
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close()
	two, err := db.Prepare(`INSERT INTO made VALUES ($1, upper($2), $1 + 1, now()), ($1 + 1, lower($2), $1 - 1, now())`)
	if err != nil {
		t.Fatal(err)
	}
	defer two.Close()
	var wantOne []string
	for i := range 6 {
		var text any = fmt.Sprintf("Text%d", i)
		want := fmt.Sprintf("%d|row Text%d|%d", i, i, 2*i+1)
		if i == 3 {
			text, want = nil, fmt.Sprintf("%d|<nil>|%d", i, 2*i+1)
		}
		wantOne = append(wantOne, want)
		if _, err := one.Exec(i, text); err != nil {
			t.Fatal(i, err)
		}
		if i == 2 {
			// A failed evaluation must leave the plan usable.
			if _, err := one.Exec("not a number", "x"); err == nil {
				t.Fatal("a text id was accepted")
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	for i := range 4 {
		id := 100 + 2*i
		if _, err := two.Exec(id, fmt.Sprintf("Ab%d", i)); err != nil {
			t.Fatal(i, err)
		}
		wantOne = append(wantOne, fmt.Sprintf("%d|AB%d|%d", id, i, id+1), fmt.Sprintf("%d|ab%d|%d", id+1, i, id-1))
	}
	rows, err := db.Query(`SELECT id, label, n FROM made ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	at := 0
	for ; rows.Next(); at++ {
		var id, n int
		var label stdsql.NullString
		if err := rows.Scan(&id, &label, &n); err != nil {
			t.Fatal(err)
		}
		text := label.String
		if !label.Valid {
			text = "<nil>"
		}
		if got := fmt.Sprintf("%d|%s|%d", id, text, n); at >= len(wantOne) || got != wantOne[at] {
			t.Fatalf("row %d is %s, want %s", at, got, wantOne[at])
		}
	}
	if at != len(wantOne) {
		t.Fatalf("%d rows, want %d", at, len(wantOne))
	}
	var times int
	if err := db.QueryRow(`SELECT count(DISTINCT at) FROM made`).Scan(&times); err != nil {
		t.Fatal(err)
	}
	if times != 10 {
		t.Fatalf("%d statement times for 10 executions", times)
	}
}
