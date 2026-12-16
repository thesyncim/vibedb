package vibedb_test

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestTableEndpoints(t *testing.T) {
	for _, mode := range []string{"memory", "file", "tcp-memory", "tcp-file"} {
		t.Run(mode, func(t *testing.T) {
			path := ":memory:"
			if mode == "file" || mode == "tcp-file" {
				path = t.TempDir() + "/rail.vdb"
			}
			s, err := vibedb.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			var db vibedb.DB = s
			if mode == "tcp-memory" || mode == "tcp-file" {
				db = nativeTCP(t, s)
			}
			defer db.Close()
			ctx := t.Context()
			exec := func(q string) {
				t.Helper()
				if _, err := db.Exec(ctx, q); err != nil {
					t.Fatal(q, err)
				}
			}
			reject := func(q string) {
				t.Helper()
				if _, err := db.Exec(ctx, q); !errors.Is(err, driver.ErrForeignKeyViolation) {
					t.Fatalf("%s: %v", q, err)
				}
			}
			exec("CREATE TABLE cities (id INTEGER PRIMARY KEY, name STRING NOT NULL)")
			exec("CREATE TABLE services (id INTEGER PRIMARY KEY, origin INTEGER NOT NULL REFERENCES cities(id), destination INTEGER NOT NULL REFERENCES cities(id), minutes INTEGER NOT NULL)")
			meta, err := db.Tables(ctx)
			if err != nil || len(meta) != 2 || len(meta[1].ForeignKeys) != 2 {
				t.Fatal(meta, err)
			}
			exec("INSERT INTO cities (id,name) VALUES (10,'Porto'), (20,'Coimbra'), (30,'Lisbon')")
			reject("INSERT INTO services (id,origin,destination,minutes) VALUES (1,10,20,75),(2,20,99,100)")
			exec("INSERT INTO services (id,origin,destination,minutes) VALUES (1,10,20,75),(2,20,30,100)")
			reject("INSERT INTO services (id,origin,destination,minutes) VALUES (3,99,10,110)")
			reject("UPDATE services SET destination=99 WHERE id=1")
			reject("DELETE FROM cities WHERE id=20")
			exec("UPDATE services SET destination=30 WHERE id=1")
			if err = db.Begin(ctx, vibedb.TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if err = db.Savepoint(ctx, "keep"); err != nil {
				t.Fatal(err)
			}
			exec("DELETE FROM services WHERE id=2")
			if err = db.RollbackTo(ctx, "keep"); err != nil {
				t.Fatal(err)
			}
			if err = db.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			reject("DELETE FROM cities WHERE id=20")
			exec("DELETE FROM services WHERE id=2")
			exec("DELETE FROM cities WHERE id=20")
			reject("DELETE FROM cities WHERE id=30")
		})
	}
}

func TestMemoryFKActions(t *testing.T) {
	db := vibedb.OpenMemory()
	defer db.Close()
	ctx := t.Context()
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	refuse := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err == nil {
			t.Fatalf("accepted %s", q)
		}
	}
	value := func(q string, want int64) {
		t.Helper()
		c, err := db.Query(ctx, q)
		if err != nil {
			t.Fatal(q, err)
		}
		defer c.Close()
		if !c.Next() {
			t.Fatal("no row")
		}
		if v, ok := c.Cell(0).Int64(); !ok || v != want {
			t.Fatal(q, v, ok, want)
		}
	}
	exec("CREATE TABLE p (id INTEGER PRIMARY KEY, code STRING UNIQUE)")
	refuse("CREATE TABLE missing (id INTEGER PRIMARY KEY, ref INTEGER REFERENCES p(bad))")
	exec("CREATE TABLE child (id INTEGER PRIMARY KEY, ref INTEGER REFERENCES p(id) ON UPDATE CASCADE ON DELETE CASCADE)")
	exec("CREATE TABLE grandchild (id INTEGER PRIMARY KEY, ref INTEGER REFERENCES child(id) ON DELETE SET NULL)")
	exec("CREATE TABLE alt (id INTEGER PRIMARY KEY, code STRING REFERENCES p(code))")
	exec("INSERT INTO p (id,code) VALUES (1,'x'),(2,'y')")
	exec("INSERT INTO child (id,ref) VALUES (10,1),(20,NULL)")
	exec("INSERT INTO grandchild (id,ref) VALUES (100,10)")
	exec("INSERT INTO alt (id,code) VALUES (3,'x')")
	refuse("INSERT INTO alt (id,code) VALUES (4,'unknown')")
	refuse("DROP TABLE p")
	refuse("TRUNCATE p")
	refuse("UPDATE p SET code='z' WHERE id=1")
	exec("UPDATE p SET id=11 WHERE id=1")
	value("SELECT ref FROM child WHERE id=10", 11)
	refuse("DELETE FROM p WHERE id=11")
	value("SELECT ref FROM grandchild WHERE id=100", 10)
	exec("DELETE FROM alt WHERE id=3")
	exec("DELETE FROM p WHERE id=11")
	value("SELECT count(*) FROM child", 1)
	value("SELECT count(*) FROM grandchild WHERE ref IS NULL", 1)
	exec("CREATE TABLE tree (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES tree(id))")
	exec("INSERT INTO tree (id,parent) VALUES (1,2),(2,2)")
	refuse("DELETE FROM tree WHERE id=2")
	exec("DELETE FROM tree")
	exec("CREATE TABLE a (a INTEGER, b STRING, PRIMARY KEY (a,b))")
	exec("CREATE TABLE b (id INTEGER PRIMARY KEY, x STRING, y INTEGER, FOREIGN KEY (x,y) REFERENCES a(b,a))")
	exec("INSERT INTO a (a,b) VALUES (1,'x')")
	exec("INSERT INTO b (id,x,y) VALUES (1,'x',1),(2,NULL,2)")
	refuse("INSERT INTO b (id,x,y) VALUES (3,'x',2)")
	refuse("DELETE FROM a WHERE a=1")
}

func TestMemoryForeignKeyMultiPage(t *testing.T) {
	db := vibedb.OpenMemory()
	defer db.Close()
	ctx := t.Context()
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	exec("CREATE TABLE p (id INTEGER PRIMARY KEY)")
	exec("CREATE TABLE c (id INTEGER PRIMARY KEY, ref INTEGER REFERENCES p(id) ON DELETE CASCADE)")
	exec("INSERT INTO p (id) VALUES (10),(20)")
	ins, err := db.PrepareInsert(ctx, "c", "id", "ref")
	if err != nil {
		t.Fatal(err)
	}
	defer ins.Close()
	for i := range 256 {
		if _, err = ins.Exec(ctx, []any{i, 10}); err != nil {
			t.Fatal(err)
		}
	}
	if err = db.Begin(ctx, vibedb.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	exec("DELETE FROM p WHERE id=10")
	if err = db.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	exec("UPDATE c SET ref=20 WHERE id=63")
	exec("UPDATE c SET ref=20 WHERE id=128")
	exec("DELETE FROM p WHERE id=10")
	rows, err := db.Query(ctx, "SELECT count(*) FROM c")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("missing count")
	}
	if n, ok := rows.Cell(0).Int64(); !ok || n != 2 {
		t.Fatal(n, ok)
	}
}
