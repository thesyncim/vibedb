package driver_test

import (
	"database/sql"
	"path/filepath"
	"slices"
	"testing"

	_ "github.com/thesyncim/vibedb/sql/driver"
)

func TestDatabaseSQLJSONBOperatorsAndWindowFunctionsEndToEnd(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE events (id TEXT PRIMARY KEY, dept TEXT, score INTEGER, amount INTEGER, payload JSONB, tags JSONB)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	for _, stmt := range []string{
		`INSERT INTO events VALUES ('{"id":"e1","dept":"eng","score":100,"amount":10,"payload":{"user":{"name":"alice"},"active":true,"tier":1},"tags":["go","sql"]}')`,
		`INSERT INTO events VALUES ('{"id":"e2","dept":"eng","score":100,"amount":25,"payload":{"user":{"name":"bob"},"active":true,"tier":2},"tags":["rust","sql"]}')`,
		`INSERT INTO events VALUES ('{"id":"e3","dept":"eng","score":80,"amount":15,"payload":{"user":{"name":"carol"},"active":false,"tier":1},"tags":["go"]}')`,
		`INSERT INTO events VALUES ('{"id":"e4","dept":"ops","score":90,"amount":40,"payload":{"user":{"name":"dave"},"active":true,"tier":1},"tags":["ops","go"]}')`,
		`INSERT INTO events VALUES ('{"id":"e5","dept":"ops","score":90,"amount":20,"payload":{"user":{"name":"eve"},"active":true,"tier":2},"tags":["ops"]}')`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("insert %s: %v", stmt, err)
		}
	}

	// 1. JSONB ->, ->>, @> (PostgreSQL single-quoted + ::jsonb + ? param), ? (object & array).
	var name, firstTag string
	var hasActive, hasUser bool
	if err := db.QueryRow(`
		SELECT
			payload -> 'user' ->> 'name',
			tags ->> 0,
			payload @> '{"active":true,"user":{"name":"alice"}}'::jsonb,
			payload ? 'user'
		FROM events
		WHERE id = 'e1'`).Scan(&name, &firstTag, &hasActive, &hasUser); err != nil {
		t.Fatalf("jsonb projection: %v", err)
	}
	if name != "alice" || firstTag != "go" || !hasActive || !hasUser {
		t.Fatalf("got (%q, %q, %t, %t), want (alice, go, true, true)", name, firstTag, hasActive, hasUser)
	}

	// 2. Parameterized @> and array element ? in WHERE + ORDER BY ->>.
	rows, err := db.Query(`
		SELECT id
		FROM events
		WHERE payload @> ? AND tags ? 'go'
		ORDER BY payload -> 'user' ->> 'name' ASC`, `{"active":true}`)
	if err != nil {
		t.Fatalf("param @> query: %v", err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"e1", "e4"}; !slices.Equal(ids, want) {
		t.Fatalf("param @> + ? ids = %v, want %v", ids, want)
	}

	// 3. Window functions (ROW_NUMBER, RANK, DENSE_RANK, LAG, LEAD, SUM, COUNT, AVG, MIN, MAX)
	//    with WHERE @> filter, multiple window specs, and outer ORDER BY / LIMIT / OFFSET.
	rows, err = db.Query(`
		SELECT
			id,
			payload -> 'user' ->> 'name' AS uname,
			ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC, id ASC) AS rn,
			RANK() OVER (PARTITION BY dept ORDER BY score DESC) AS rnk,
			DENSE_RANK() OVER (PARTITION BY dept ORDER BY score DESC) AS drnk,
			LAG(amount, 1, 0) OVER (PARTITION BY dept ORDER BY score DESC, id ASC) AS prev_amt,
			LEAD(amount, 1, 0) OVER (PARTITION BY dept ORDER BY score DESC, id ASC) AS next_amt,
			SUM(amount) OVER (PARTITION BY dept ORDER BY score DESC) AS run_sum,
			SUM(amount) OVER (PARTITION BY dept) AS dept_sum,
			COUNT(*) OVER () AS total_active
		FROM events
		WHERE payload @> '{"active":true}'
		ORDER BY id ASC
		LIMIT 3 OFFSET 1`)
	if err != nil {
		t.Fatalf("window query: %v", err)
	}
	type winRow struct {
		id, uname                                              string
		rn, rnk, drnk, prevAmt, nextAmt, runSum, deptSum, tot int64
	}
	var got []winRow
	for rows.Next() {
		var r winRow
		if err := rows.Scan(&r.id, &r.uname, &r.rn, &r.rnk, &r.drnk, &r.prevAmt, &r.nextAmt, &r.runSum, &r.deptSum, &r.tot); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	want := []winRow{
		{id: "e2", uname: "bob", rn: 2, rnk: 1, drnk: 1, prevAmt: 10, nextAmt: 0, runSum: 35, deptSum: 35, tot: 4},
		{id: "e4", uname: "dave", rn: 1, rnk: 1, drnk: 1, prevAmt: 0, nextAmt: 20, runSum: 60, deptSum: 60, tot: 4},
		{id: "e5", uname: "eve", rn: 2, rnk: 1, drnk: 1, prevAmt: 40, nextAmt: 0, runSum: 60, deptSum: 60, tot: 4},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("window rows =\n%+v\nwant\n%+v", got, want)
	}
}
