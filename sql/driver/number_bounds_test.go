package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

// TestAggregatesCompareFractionsWithWholeNumbers checks aggregates over the
// table's own rows, which a transaction reads.
func TestAggregatesCompareFractionsWithWholeNumbers(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "numbers.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	session, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	exec := func(statement string) {
		t.Helper()
		if _, err := session.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	exec(`CREATE TABLE n (id BIGINT PRIMARY KEY, x DOUBLE PRECISION, d NUMERIC)`)
	for i := range 100 {
		exec(fmt.Sprintf(`INSERT INTO n VALUES (%d, %g, %g)`, i, float64(i-40)/4, float64(i-40)/4))
	}
	exec(`INSERT INTO n VALUES (100, 1e300, 1e30), (101, -1e300, -1e30), (102, NULL, NULL)`)
	if err := session.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, column := range []string{"x", "d"} {
		for where, want := range map[string]int64{
			"%s < 5": 61, "%s <= 5": 62, "%s > 5": 40, "%s >= 5": 41, "%s = 5": 1, "%s <> 5": 101,
			"%s < -5": 21, "%s > -5 AND %[1]s < 0": 19, "%s <= 9223372036854775807": 101, "%s > 9223372036854775807": 1,
			"%s < -9223372036854775808": 1, "%s >= -9223372036854775808": 101,
		} {
			statement := fmt.Sprintf(`SELECT COUNT(*) FROM n WHERE `+where, column)
			prepared, err := session.Prepare(ctx, statement)
			if err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
			cursor, err := prepared.Query(ctx, nil)
			if err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
			cursor.Next()
			if got, _ := cursor.Cell(0).Int64(); got != want {
				t.Errorf("%s = %d, want %d", statement, got, want)
			}
			cursor.Close()
			prepared.Close()
		}
	}
}
