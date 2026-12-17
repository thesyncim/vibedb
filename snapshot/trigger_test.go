package snapshot

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestTriggerSnapshot(t *testing.T) {
	const bind = "CREATE TRIGGER amount_guard BEFORE INSERT OR UPDATE ON payment FOR EACH ROW EXECUTE FUNCTION check_amount()"
	for _, mode := range []string{"memory", "local", "remote"} {
		t.Run(mode, func(t *testing.T) {
			db := openSource(t, mode)
			execSQL(t, db, "CREATE TABLE payment (id BIGINT PRIMARY KEY, amount BIGINT NOT NULL)")
			execSQL(t, db, "CREATE FUNCTION check_amount() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.amount < 0 THEN RAISE EXCEPTION 'negative amount'; END IF; RETURN NEW; END; $$")
			execSQL(t, db, bind)
			tables, err := db.Tables(t.Context())
			if err != nil || len(tables) != 1 || len(tables[0].Triggers) != 1 || tables[0].Triggers[0].Function != "check_amount" {
				t.Fatalf("tables %+v, %v", tables, err)
			}
			root := t.TempDir()
			id, err := (Source{DB: db}).Save(t.Context(), root)
			if mode == "remote" {
				if err == nil || !strings.Contains(err.Error(), "unsupported portable schema") {
					t.Fatalf("portable snapshot: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			dst := filepath.Join(t.TempDir(), "clone")
			if err := Restore(root, id, dst); err != nil {
				t.Fatal(err)
			}
			clone, err := vibedb.Open(filepath.Join(dst, "data.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			defer clone.Close()
			for i := 0; i < 2; i++ {
				if _, err := clone.Exec(t.Context(), "INSERT INTO payment (id,amount) VALUES (1,-5)"); err == nil || !strings.Contains(err.Error(), "negative amount") {
					t.Fatalf("validation %d: %v", i, err)
				}
				if i == 0 {
					execSQL(t, clone, "DROP TRIGGER amount_guard ON payment")
					execSQL(t, clone, bind)
				}
			}
		})
	}
}
