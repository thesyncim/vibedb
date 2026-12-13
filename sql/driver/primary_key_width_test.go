package driver

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

// A five-column primary key, as pg_dump emits it (ALTER TABLE ONLY ... ADD
// CONSTRAINT ... PRIMARY KEY after the table and its data), is enforced as
// one composite key: the full tuple is unique, any shorter prefix is not.
func TestFiveColumnPrimaryKeyAddedAfterCreate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pk5.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	for _, stmt := range []string{
		`CREATE TABLE public.edges (src_type text NOT NULL, src_key text NOT NULL, relation text NOT NULL, dst_type text NOT NULL, dst_key text NOT NULL, weight integer)`,
		`INSERT INTO public.edges (src_type, src_key, relation, dst_type, dst_key, weight) VALUES ('a','1','cites','b','2',1), ('a','1','cites','b','3',2)`,
		`ALTER TABLE ONLY public.edges ADD CONSTRAINT edges_pkey PRIMARY KEY (src_type, src_key, relation, dst_type, dst_key)`,
		`INSERT INTO public.edges (src_type, src_key, relation, dst_type, dst_key, weight) VALUES ('a','1','cites','c','2',3)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	if _, err := db.Exec(`INSERT INTO public.edges (src_type, src_key, relation, dst_type, dst_key, weight) VALUES ('a','1','cites','b','2',9)`); err == nil ||
		!strings.Contains(err.Error(), "primary key already exists") {
		t.Fatalf("duplicate five-column key error = %v, want a unique violation", err)
	}
	// The key survives a close and reopen: the catalog stores all five paths.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = sql.Open("vibedb", path); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO public.edges (src_type, src_key, relation, dst_type, dst_key, weight) VALUES ('a','1','cites','b','3',9)`); err == nil ||
		!strings.Contains(err.Error(), "primary key already exists") {
		t.Fatalf("duplicate after reopen error = %v, want a unique violation", err)
	}
	var weight int
	if err := db.QueryRow(`SELECT weight FROM public.edges WHERE src_type = 'a' AND src_key = '1' AND relation = 'cites' AND dst_type = 'b' AND dst_key = '3'`).Scan(&weight); err != nil || weight != 2 {
		t.Fatalf("point lookup weight=%d err=%v, want 2", weight, err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM public.edges`).Scan(&count); err != nil || count != 3 {
		t.Fatalf("count=%d err=%v, want 3", count, err)
	}
}

// The grammar and the driver agree on the widest key: eight columns work.
func TestEightColumnPrimaryKeyIsAccepted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pk8.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	cols := make([]string, maxPrimaryKeyColumns)
	defs := make([]string, len(cols))
	for i := range cols {
		cols[i] = "c" + string(rune('a'+i))
		defs[i] = cols[i] + " integer NOT NULL"
	}
	if _, err = db.Exec(`CREATE TABLE wide (` + strings.Join(defs, ", ") + `, PRIMARY KEY (` + strings.Join(cols, ", ") + `))`); err != nil {
		t.Fatalf("eight-column primary key: %v", err)
	}
	insert := `INSERT INTO wide (` + strings.Join(cols, ", ") + `) VALUES (1,2,3,4,5,6,7,8)`
	if _, err = db.Exec(insert); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(insert); err == nil {
		t.Fatal("duplicate eight-column key was accepted")
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = sql.Open("vibedb", path); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(insert); err == nil {
		t.Fatal("duplicate eight-column key was accepted after reopen")
	}
}
