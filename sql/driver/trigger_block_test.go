package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

const conditionalAdjustment = `BEGIN
 IF NEW.n < 0 THEN
  NEW.n := 0;
 ELSIF NEW.n > 10 THEN
  IF NEW.n > 100 THEN RAISE EXCEPTION 'too high'; END IF;
  NEW.n := 10;
 ELSE NEW.n := NEW.n + 1;
 END IF;
 NEW.n := NEW.n + 1;
 RETURN NEW;
END;`

func TestTriggerBlock(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "block.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			exec := func(q string) {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(q, err)
				}
			}
			exec("CREATE TABLE source(id INTEGER PRIMARY KEY,n INTEGER)")
			exec("CREATE TABLE audit(id INTEGER PRIMARY KEY,n INTEGER)")
			exec("CREATE FUNCTION change() RETURNS trigger LANGUAGE plpgsql AS $$" + conditionalAdjustment + "$$")
			exec("CREATE TRIGGER adjust BEFORE INSERT OR UPDATE ON source FOR EACH ROW EXECUTE FUNCTION change()")
			exec(`CREATE FUNCTION audit_change() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 IF NEW.n > OLD.n THEN
 INSERT INTO audit(id,n) VALUES (NEW.id,OLD.n);
 IF NEW.n > 9 THEN RAISE EXCEPTION 'audit refused'; END IF;
 END IF;
 RETURN NULL;
 END; $$`)
			exec("CREATE TRIGGER record_change AFTER UPDATE ON source FOR EACH ROW EXECUTE FUNCTION audit_change()")
			exec("INSERT INTO source(id,n) VALUES(1,-1),(2,5),(3,15)")
			check := func(q string, want int) {
				var got int
				if err := db.QueryRow(q).Scan(&got); err != nil || got != want {
					t.Fatalf("%s got %d want %d err %v", q, got, want, err)
				}
			}
			check("SELECT n FROM source WHERE id=1", 1)
			check("SELECT n FROM source WHERE id=2", 7)
			check("SELECT n FROM source WHERE id=3", 11)
			if _, err := db.Exec("UPDATE source SET n=20 WHERE id=1"); err == nil || err.Error() != "audit refused" {
				t.Fatal(err)
			}
			check("SELECT n FROM source WHERE id=1", 1)
			check("SELECT count(*) FROM audit", 0)
			exec("UPDATE source SET n=3 WHERE id=1")
			check("SELECT n FROM audit WHERE id=1", 1)
			check("SELECT n FROM source WHERE id=1", 5)
		})
	}
}

func BenchmarkTriggerBlock(b *testing.B) {
	for _, tc := range []struct{ name, body string }{
		{"conditional", "BEGIN IF NEW.n > 10 THEN NEW.n := 10; END IF; RETURN NEW; END;"},
		{"multiple", conditionalAdjustment},
	} {
		b.Run(tc.name, func(b *testing.B) {
			m := &tableMeta{Triggers: []TriggerInfo{testActionBinding(b, tc.body, false)}}
			doc := []byte(`{"id":1234,"n":17}`)
			dst := make([]byte, 0, 64)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := rewriteTriggerRowInto(dst, m, doc, false, 1024); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
