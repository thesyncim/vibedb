package driver

import "testing"

func TestUpdateRowSelect(t *testing.T) {
	db := openTestDB(t)
	for _, src := range []string{
		"CREATE TABLE rowsel (id STRING PRIMARY KEY, a INTEGER, b INTEGER)",
		"INSERT INTO rowsel (id,a,b) VALUES ('one',1,2),('two',3,4)",
	} {
		if _, err := db.Exec(src); err != nil {
			t.Fatal(err)
		}
	}
	stmt, err := db.Prepare("UPDATE rowsel AS r SET (a,b)=(SELECT r.b+?,r.a WHERE r.id=?) WHERE id=? RETURNING a,b")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	var a, b *int64
	if err := stmt.QueryRow(5, "one", "one").Scan(&a, &b); err != nil {
		t.Fatal(err)
	}
	if a == nil || b == nil || *a != 7 || *b != 1 {
		t.Fatal(a, b)
	}
	if err := stmt.QueryRow(2, "other", "two").Scan(&a, &b); err != nil {
		t.Fatal(err)
	}
	if a != nil || b != nil {
		t.Fatalf("expected NULLs: %v %v", a, b)
	}
	if err := db.QueryRow("UPDATE rowsel SET (a,b)=(SELECT b,a) WHERE id='one' RETURNING a,b").Scan(&a, &b); err != nil {
		t.Fatal(err)
	}
	if a == nil || b == nil || *a != 1 || *b != 7 {
		t.Fatal(a, b)
	}
}
