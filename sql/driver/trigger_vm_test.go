package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

const triggerLoop = `DECLARE total INTEGER := NEW.n; BEGIN
 FOR i IN 1..3 LOOP total := total+i; END LOOP;
 NEW.n := total; RETURN NEW;
 END;`

func TestTriggerVM(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "vm.vdb"))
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
			exec("CREATE FUNCTION change() RETURNS trigger LANGUAGE plpgsql AS $$" + triggerLoop + "$$")
			exec("CREATE TRIGGER adjust BEFORE INSERT ON source FOR EACH ROW EXECUTE FUNCTION change()")
			exec(`CREATE FUNCTION audit_change() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE k INTEGER; BEGIN
 FOR i IN 1..3 LOOP
 k:=i+NEW.id;
 INSERT INTO audit(id,n) VALUES (k,NEW.n);
 END LOOP;
 RETURN NULL;
 END; $$`)
			exec("CREATE TRIGGER record_change AFTER INSERT ON source FOR EACH ROW EXECUTE FUNCTION audit_change()")
			exec("INSERT INTO source(id,n) VALUES(3,10)")
			check := func(q string, want int) {
				var got int
				if err := db.QueryRow(q).Scan(&got); err != nil || got != want {
					t.Fatalf("%s got %d want %d err %v", q, got, want, err)
				}
			}
			check("SELECT n FROM source WHERE id=3", 16)
			check("SELECT n FROM audit WHERE id=6", 16)
			if _, err := db.Exec("INSERT INTO source(id,n) VALUES(2,20)"); err == nil {
				t.Fatal("expected duplicate")
			}
			check("SELECT count(*) FROM source", 1)
			check("SELECT count(*) FROM audit", 3)
		})
	}
}
func BenchmarkTriggerVM(b *testing.B) {
	m := &tableMeta{Triggers: []TriggerInfo{testActionBinding(b, triggerLoop, false)}}
	doc := []byte(`{"id":1234,"n":17}`)
	dst := make([]byte, 0, 64)
	b.ReportAllocs()
	for b.Loop() {
		if got, err := rewriteTriggerRowInto(dst, m, doc, false, 1024); err != nil || string(got) != `{"id":1234,"n":23}` {
			b.Fatal(string(got), err)
		}
	}
}
