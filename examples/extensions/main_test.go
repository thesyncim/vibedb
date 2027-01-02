package main

import (
	"bytes"
	"database/sql"
	"testing"

	"github.com/thesyncim/vibedb/sql/driver"
)

func TestLiveExtensions(t *testing.T) {
	var out bytes.Buffer
	if err := run(&out); err != nil {
		t.Fatal(err)
	}
	const want = `Discovery feed   80% similarity
  Atlas  0.850  a***@example.com
  Nova   0.680  n***@example.com
Breaking news    80% freshness
  Nova   0.920  n***@example.com
  Atlas  0.400  a***@example.com
Shared readers   1 committed  →  2 in transaction  →  1 after rollback
`
	if out.String() != want {
		t.Fatalf("unexpected demo output\n%s", out.String())
	}
}

func TestMixedProjectionsAcrossChunks(t *testing.T) {
	if err := register(); err != nil {
		t.Fatal(err)
	}
	db := driver.OpenMemory()
	defer db.Close()
	for _, s := range []string{"CREATE EXTENSION \"pii-guard\"", "CREATE TABLE cards (id INTEGER PRIMARY KEY, label TEXT, card TEXT)"} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	ins, err := db.Prepare("INSERT INTO cards VALUES (?,?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer ins.Close()
	for i := range 2113 {
		var label any = "ava@example.org"
		if i%7 == 0 {
			label = nil
		}
		if _, err := ins.Exec(i, label, "4111111111111111"); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query("SELECT redact_pii(label), id, luhn_valid(card), extract_domain(label) FROM cards WHERE id >= 17")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var id int
		var ok bool
		var label, domain sql.NullString
		if err := rows.Scan(&label, &id, &ok, &domain); err != nil {
			t.Fatal(err)
		}
		if id < 17 || !ok || label.Valid != (id%7 != 0) || domain.Valid != label.Valid || label.Valid && (label.String != "a***@example.org" || domain.String != "example.org") {
			t.Fatal(id, ok, label, domain)
		}
		seen++
	}
	if rows.Err() != nil || seen != 2096 {
		t.Fatal(seen, rows.Err())
	}
}
