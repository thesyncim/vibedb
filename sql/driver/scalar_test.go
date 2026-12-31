package driver

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestDatabaseSQLScalarDirectPreparedMetadataTransactionAndRecovery(t *testing.T) {
	db := openTestDB(t)
	for _, statement := range []string{
		`CREATE TABLE scalar_docs (id STRING PRIMARY KEY, n NUMBER, d NUMERIC, s STRING)`,
		`INSERT INTO scalar_docs VALUES ('{"id":"a","n":9007199254740993,"d":9007199254740993,"s":"x"}')`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}

	rows, err := db.Query(`SELECT n + 1 AS rounded, d + 1 AS exact, s || '!' AS label FROM scalar_docs`)
	if err != nil {
		t.Fatal(err)
	}
	types, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}
	// NUMBER is a double precision column, and double precision + integer
	// is double precision in PostgreSQL.
	if len(types) != 3 || types[0].DatabaseTypeName() != "DOUBLE PRECISION" ||
		types[1].DatabaseTypeName() != "NUMERIC" || types[2].DatabaseTypeName() != "TEXT" {
		t.Fatalf("unexpected scalar database/sql types: %v", types)
	}
	if !rows.Next() {
		t.Fatal("missing direct scalar row")
	}
	var rounded, exact, label string
	if err := rows.Scan(&rounded, &exact, &label); err != nil {
		t.Fatal(err)
	}
	if rounded != "9007199254740992" || exact != "9007199254740994" || label != "x!" {
		t.Fatalf("direct scalar row = %q/%q/%q", rounded, exact, label)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}

	prepared, err := db.Prepare(`SELECT d / ? AS quotient FROM scalar_docs WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	if err := prepared.QueryRow(int64(0), "a").Scan(&exact); !errors.Is(err, query.ErrScalarDivisionByZero) {
		t.Fatalf("prepared division error = %T %v", err, err)
	}
	if err := prepared.QueryRow(int64(1), "a").Scan(&exact); err != nil {
		t.Fatalf("prepared recovery: %v", err)
	}
	// Numeric division keeps 16 significant digits: PostgreSQL prints
	// 9007199254740993::numeric / 1 with four fraction digits.
	if exact != "9007199254740993.0000" {
		t.Fatalf("prepared exact quotient = %q", exact)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO scalar_docs VALUES ('{"id":"b","n":4,"s":"tx"}')`); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(`SELECT n * 2, s || '!' FROM scalar_docs WHERE id = 'b'`).Scan(&exact, &label); err != nil {
		t.Fatalf("transaction read-your-writes: %v", err)
	}
	if exact != "8" || label != "tx!" {
		t.Fatalf("transaction scalar row = %q/%q", exact, label)
	}
}
