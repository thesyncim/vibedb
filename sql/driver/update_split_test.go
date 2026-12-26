package driver

import (
	"runtime"
	"strings"
	"testing"
)

// An UPDATE large enough for several processors gives what a small one gives:
// types applied, keys moved, and nothing changed when a row is refused.
func TestLargeUpdateSharesItsRows(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	db := openTestDB(t)
	exec := func(statement string) {
		t.Helper()
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	check := func(where string, want int) {
		t.Helper()
		var got int
		if err := db.QueryRow("SELECT count(*) FROM big WHERE " + where).Scan(&got); err != nil || got != want {
			t.Fatalf("%s: %d rows, want %d, %v", where, got, want, err)
		}
	}
	exec(`CREATE TABLE big (id INT PRIMARY KEY, n INT NOT NULL, small SMALLINT, price NUMERIC(10,2), name VARCHAR(12), "odd~/name" INT)`)
	exec(`INSERT INTO big SELECT g, g, 1, g, 'row ' || g::text, g FROM generate_series(1, 9000) AS g`)

	exec(`UPDATE big SET n = n + 1, price = n / 3.0, "odd~/name" = n * 2`)
	check(`n = id + 1 AND "odd~/name" = id * 2 AND name = 'row ' || id::text AND small = 1`, 9000)
	check(`price = round(id / 3.0, 2)`, 9000)

	exec(`UPDATE big SET id = id + 100000, n = 0 WHERE id % 2 = 0`)
	check(`id > 100000 AND n = 0 AND name = 'row ' || (id - 100000)::text`, 4500)
	check(`id <= 9000 AND n = id + 1`, 4500)

	for statement, state := range map[string]string{
		`UPDATE big SET n = CASE WHEN id = 8001 THEN NULL ELSE 7 END`:                    "null",
		`UPDATE big SET small = CASE WHEN id = 107000 THEN 70000 ELSE 7 END`:             "range",
		`UPDATE big SET name = CASE WHEN id = 5 THEN 'far too long a name' ELSE 'x' END`: "too long",
	} {
		_, err := db.Exec(statement)
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), state) {
			t.Fatalf("%s: %v", statement, err)
		}
		check(`n = 7 OR small = 7 OR name = 'x'`, 0)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for range 3 { // rows that the transaction wrote are read from it
		if _, err := tx.Exec(`UPDATE big SET n = n + 10`); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	check(`id > 100000 AND n = 30 OR id <= 9000 AND n = id + 31`, 9000)
}
