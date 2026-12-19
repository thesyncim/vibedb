package driver

import (
	"errors"
	"strconv"
	"strings"
	"testing"
)

func mergeParityState(t *testing.T, q triggerShapeExec, table string) string {
	t.Helper()
	rows, err := q.Query("SELECT id, sku, qty FROM " + table + " ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id, qty int
		var sku string
		if err := rows.Scan(&id, &sku, &qty); err != nil {
			t.Fatal(err)
		}
		out = append(out, strings.Join([]string{strconv.Itoa(id), sku, strconv.Itoa(qty)}, ":"))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, ",")
}

// Expected states were read from PostgreSQL running the same statements.
func TestMergeMatchesAcrossCatalogs(t *testing.T) {
	type target struct{ mode, create string }
	targets := []target{
		{"memory", "CREATE TABLE"},
		{"memory/transaction", "CREATE TABLE"},
		{"file", "CREATE TABLE"},
		{"file/transaction", "CREATE TABLE"},
		{"file", "CREATE TEMP TABLE"},
		{"file/transaction", "CREATE TEMP TABLE"},
	}
	for _, tc := range targets {
		t.Run(tc.mode+"/"+strings.ToLower(strings.ReplaceAll(tc.create, " ", "_")), func(t *testing.T) {
			_, q := openTriggerShapeDB(t, tc.mode, []string{
				tc.create + " inv(id INTEGER PRIMARY KEY, sku TEXT NOT NULL UNIQUE, qty INTEGER NOT NULL DEFAULT 0 CHECK (qty >= 0))",
				"CREATE TABLE ship(id INTEGER PRIMARY KEY, sku TEXT, delta INTEGER, action TEXT)",
				"INSERT INTO inv VALUES (1, 'A', 10), (2, 'B', 20), (3, 'C', 5)",
				"INSERT INTO ship VALUES (1, 'A', 100, 'skip'), (2, 'B', 0, 'delete'), (3, 'C', 7, 'add'), (4, 'D', 1, 'skip'), (5, 'E', 4, 'add')",
			})
			res, err := q.Exec(`MERGE INTO inv AS i USING ship AS s ON i.id = s.id
				WHEN MATCHED AND s.action = 'skip' THEN DO NOTHING
				WHEN MATCHED AND s.action = 'delete' THEN DELETE
				WHEN MATCHED THEN UPDATE SET qty = i.qty + s.delta
				WHEN NOT MATCHED AND s.action = 'add' THEN INSERT (id, sku, qty) VALUES (s.id, s.sku, s.delta)`)
			if err != nil {
				t.Fatal(err)
			}
			if n, _ := res.RowsAffected(); n != 3 {
				t.Fatalf("MERGE affected %d rows, want 3", n)
			}
			if got := mergeParityState(t, q, "inv"); got != "1:A:10,3:C:12,5:E:4" {
				t.Fatalf("after MERGE: %s", got)
			}
			if _, err := q.Exec(`MERGE INTO inv AS i USING (SELECT 3 AS id, -100 AS delta) AS s ON i.id = s.id
				WHEN MATCHED THEN UPDATE SET qty = i.qty + s.delta`); err == nil {
				t.Fatal("MERGE violating a CHECK constraint succeeded")
			}
			// In a transaction the failed MERGE rolls back to its own
			// savepoint, so the transaction stays usable.
			if got := mergeParityState(t, q, "inv"); got != "1:A:10,3:C:12,5:E:4" {
				t.Fatalf("after failed MERGE: %s", got)
			}
			rows, err := q.Query(`MERGE INTO inv AS i USING (VALUES (1, 'A2', 1), (6, 'F', 6)) AS s(id, sku, qty) ON i.id = s.id
				WHEN MATCHED THEN UPDATE SET sku = s.sku
				WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.sku, s.qty)
				RETURNING i.id, i.sku`)
			if err != nil {
				t.Fatal(err)
			}
			var returned []string
			for rows.Next() {
				var id int
				var sku string
				if err := rows.Scan(&id, &sku); err != nil {
					t.Fatal(err)
				}
				returned = append(returned, strconv.Itoa(id)+"|"+sku)
			}
			rows.Close()
			if strings.Join(returned, ",") != "1|A2,6|F" {
				t.Fatalf("RETURNING %v", returned)
			}
			if _, err := q.Exec(`MERGE INTO inv AS i USING (VALUES (1), (1)) AS s(id) ON i.id = s.id
				WHEN MATCHED THEN UPDATE SET qty = i.qty + 1`); !errors.Is(err, ErrMergeCardinality) {
				t.Fatalf("second update of one row: %v", err)
			}
			if got := mergeParityState(t, q, "inv"); got != "1:A2:10,3:C:12,5:E:4,6:F:6" {
				t.Fatalf("final state: %s", got)
			}
		})
	}
}

func TestMergeIntoMemoryTableWithoutPrimaryKeyIsRefused(t *testing.T) {
	db := openParityDB(t, "memory")
	parityExec(t, db, "CREATE TABLE n(x INTEGER)", "INSERT INTO n VALUES (1)")
	if _, err := db.Exec("MERGE INTO n USING (SELECT 1 AS x) AS s ON n.x = s.x WHEN MATCHED THEN DELETE"); !errors.Is(err, ErrInvalidTableDefinition) {
		t.Fatalf("MERGE into a table without a primary key: %v", err)
	}
}
