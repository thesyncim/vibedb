package gateway

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/snapshot"
)

func TestLiveRF3Snapshot(t *testing.T) {
	db, _ := openLiveGraph(t)
	liveExec(t, db, liveRail)
	left, right := splitServices(t, db)
	liveExec(t, db, "INSERT INTO cities (id,label) VALUES (0,'A'),(2,'B'),(3,'C')")
	liveExec(t, db, fmt.Sprintf("INSERT INTO services (id,origin,destination) VALUES (%d,0,2),(%d,2,3)", left, right))
	root := t.TempDir()
	id, err := (snapshot.Source{DB: db}).Save(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "restored")
	if err = snapshot.Restore(root, id, dst); err != nil {
		t.Fatal(err)
	}
	clone, err := vibedb.Open(filepath.Join(dst, "data.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer clone.Close()
	cur, err := clone.Query(t.Context(), "SELECT destination FROM services WHERE origin = 2")
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	if !cur.Next() || string(cur.Cell(0).JSON()) != "3" || cur.Next() {
		t.Fatal("missing or duplicate service")
	}
	if err = cur.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = clone.Exec(t.Context(), "INSERT INTO services (id,origin,destination) VALUES (123456,0,500)"); err == nil {
		t.Fatal("missing foreign key")
	}
}
