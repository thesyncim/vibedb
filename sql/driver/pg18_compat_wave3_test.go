package driver

import (
	"context"
	"database/sql"
	"testing"
)

func TestPG18Wave3NameColumnTruncation(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE name_tbl_w3 (f1 name)`); err != nil {
		t.Fatal(err)
	}
	const raw64 = "1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890ABCDEFGHIJKLMNOPQR"
	const want63 = "1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890ABCDEFGHIJKLMNOPQ"
	if _, err := db.ExecContext(ctx, `INSERT INTO name_tbl_w3 (f1) VALUES ('`+raw64+`')`); err != nil {
		t.Fatal(err)
	}

	var got string
	if err := db.QueryRowContext(ctx, `SELECT f1 FROM name_tbl_w3 WHERE f1 = '`+raw64+`'`).Scan(&got); err != nil {
		t.Fatalf("select truncated name: %v", err)
	}
	if got != want63 {
		t.Fatalf("got %q (len %d), want %q (len %d)", got, len(got), want63, len(want63))
	}
}
