package snapshot

import (
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestOfflineProcedureSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.vdb")
	db, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, "CREATE TABLE payment (id BIGINT PRIMARY KEY)")
	execSQL(t, db, "CREATE PROCEDURE pay(v BIGINT) LANGUAGE SQL AS $$ INSERT INTO payment (id) VALUES ($1) $$")
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	id, err := (Source{Path: path}).Save(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "clone")
	if err = Restore(root, id, dst); err != nil {
		t.Fatal(err)
	}
	clone, err := vibedb.Open(filepath.Join(dst, "data.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer clone.Close()
	execSQL(t, clone, "CALL pay(7)")
}
