package snapshot

import (
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestProcedureSnapshot(t *testing.T) {
	for _, mode := range []string{"memory", "local"} {
		t.Run(mode, func(t *testing.T) {
			db := openSource(t, mode)
			execSQL(t, db, "CREATE TABLE payment (id BIGINT PRIMARY KEY)")
			execSQL(t, db, "CREATE PROCEDURE post(k BIGINT) LANGUAGE SQL AS $$ INSERT INTO payment (id) VALUES ($1); $$")
			root := t.TempDir()
			id, err := (Source{DB: db}).Save(t.Context(), root)
			if err != nil {
				t.Fatal(err)
			}
			execSQL(t, db, "DROP PROCEDURE post(BIGINT)")
			dst := filepath.Join(t.TempDir(), "clone")
			if err := Restore(root, id, dst); err != nil {
				t.Fatal(err)
			}
			clone, err := vibedb.Open(filepath.Join(dst, "data.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			defer clone.Close()
			execSQL(t, clone, "CALL post(42)")
			if _, err = clone.Exec(t.Context(), "CALL post(42)"); err == nil {
				t.Fatal("missing duplicate")
			}
		})
	}
}
