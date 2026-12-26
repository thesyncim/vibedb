package driver

import "testing"

// A join that selects the rows of an UPDATE, DELETE or MERGE names them by
// their stored keys, also when several rows without a primary key are equal
// and the statement could otherwise run on columns.
func TestJoinedChangesOfRowsWithoutAPrimaryKey(t *testing.T) {
	db := openTestDB(t)
	exec := func(statement string, want int64) {
		t.Helper()
		result, err := db.Exec(statement)
		if err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
		if got, _ := result.RowsAffected(); want >= 0 && got != want {
			t.Fatalf("%s changed %d rows, want %d", statement, got, want)
		}
	}
	check := func(query, want string) {
		t.Helper()
		var got string
		if err := db.QueryRow(query).Scan(&got); err != nil || got != want {
			t.Fatalf("%s: got %s, want %s, %v", query, got, want, err)
		}
	}
	exec(`CREATE TABLE plain (a INT, b INT, c TEXT)`, -1)
	exec(`CREATE TABLE delta (id INT PRIMARY KEY, d INT)`, -1)
	exec(`INSERT INTO delta SELECT g, g * 10 FROM generate_series(1, 50) AS g`, 50)
	exec(`INSERT INTO plain SELECT g % 100, g % 7, 'x' FROM generate_series(0, 1999) AS g`, 2000)
	exec(`INSERT INTO plain SELECT a, b, c FROM plain`, 2000)
	exec(`UPDATE plain SET b = d.d FROM delta d WHERE plain.a = d.id AND d.id <= 10`, 400)
	check(`SELECT count(*)::text || ' ' || sum(b)::text FROM plain WHERE a BETWEEN 1 AND 10`, "400 22000")
	exec(`DELETE FROM plain USING delta d WHERE plain.a = d.id AND d.id > 40`, 400)
	exec(`MERGE INTO plain p USING delta d ON p.a = d.id AND d.id <= 5 WHEN MATCHED AND p.a = 1 THEN DELETE WHEN MATCHED THEN UPDATE SET c = 'm'`, 200)
	check(`SELECT count(*)::text || ' ' || count(CASE WHEN c = 'm' THEN 1 END)::text FROM plain`, "3560 160")
	rows, err := db.Query(`DELETE FROM plain USING delta d WHERE plain.a = d.id AND d.id = 7 RETURNING plain.*`)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Err(); err != nil || n != 40 {
		t.Fatalf("returned %d rows, %v", n, err)
	}
}
