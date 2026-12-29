package driver

import (
	"testing"
)

func TestUnquotedAndQuotedTableNameCase(t *testing.T) {
	db := openTestDB(t)

	if _, err := db.Exec(`CREATE TABLE BOOLTBL3 (d text, b bool, o int)`); err != nil {
		t.Fatalf("CREATE TABLE BOOLTBL3: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO BOOLTBL3 (d, b, o) VALUES ('true', true, 1)`); err != nil {
		t.Fatalf("INSERT BOOLTBL3: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO booltbl3 (d, b, o) VALUES ('false', false, 2)`); err != nil {
		t.Fatalf("INSERT booltbl3: %v", err)
	}

	rows, err := db.Query(`SELECT d, b FROM booltbl3 ORDER BY o`)
	if err != nil {
		t.Fatalf("SELECT FROM booltbl3: %v", err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var d string
		var b bool
		if err := rows.Scan(&d, &b); err != nil {
			t.Fatal(err)
		}
		got = append(got, d)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "true" || got[1] != "false" {
		t.Fatalf("rows = %v, want [true false]", got)
	}

	var starD string
	var starB bool
	var starO int64
	if err := db.QueryRow(`SELECT BOOLTBL3.* FROM BOOLTBL3 ORDER BY o LIMIT 1`).Scan(&starD, &starB, &starO); err != nil {
		t.Fatalf("SELECT BOOLTBL3.* FROM BOOLTBL3: %v", err)
	}
	if starD != "true" || !starB || starO != 1 {
		t.Fatalf("star row = (%q, %v, %d), want (\"true\", true, 1)", starD, starB, starO)
	}

	if _, err := db.Exec(`DROP TABLE BOOLTBL3`); err != nil {
		t.Fatalf("DROP TABLE BOOLTBL3: %v", err)
	}

	if _, err := db.Exec(`CREATE TABLE booltbl4 (f bool)`); err != nil {
		t.Fatalf("CREATE TABLE booltbl4: %v", err)
	}
	if _, err := db.Exec(`DROP TABLE BOOLTBL4`); err != nil {
		t.Fatalf("DROP TABLE BOOLTBL4: %v", err)
	}

	// Quoted mixed-case identifiers remain distinct from lowercase unquoted ones.
	if _, err := db.Exec(`CREATE TABLE "CaseTab" (v int)`); err != nil {
		t.Fatalf("CREATE TABLE \"CaseTab\": %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE casetab (v int)`); err != nil {
		t.Fatalf("CREATE TABLE casetab: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO "CaseTab" (v) VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO CASETAB (v) VALUES (2)`); err != nil {
		t.Fatal(err)
	}
	var quotedVal, foldedVal int64
	if err := db.QueryRow(`SELECT v FROM "CaseTab"`).Scan(&quotedVal); err != nil || quotedVal != 1 {
		t.Fatalf("SELECT FROM \"CaseTab\" = (%d, %v), want (1, nil)", quotedVal, err)
	}
	if err := db.QueryRow(`SELECT v FROM CASETAB`).Scan(&foldedVal); err != nil || foldedVal != 2 {
		t.Fatalf("SELECT FROM CASETAB = (%d, %v), want (2, nil)", foldedVal, err)
	}
}
