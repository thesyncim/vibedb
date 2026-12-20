package snapshot

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestPropertyGraphPromotionRefusesBeforeFence(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "data.vdb")
	open := func(file string) vibedb.DB {
		t.Helper()
		db, err := vibedb.Open(file)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open(path)
	execSQL(t, db, "CREATE TABLE cities (id INTEGER PRIMARY KEY)")
	execSQL(t, db, "CREATE TABLE services (id INTEGER PRIMARY KEY, origin INTEGER NOT NULL REFERENCES cities(id), destination INTEGER NOT NULL REFERENCES cities(id))")
	execSQL(t, db, "CREATE INDEX outgoing ON services(origin)")
	execSQL(t, db, "CREATE PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reject := func(file string) {
		t.Helper()
		err := driver.WithLocalImage(file, strings.Repeat("a", 64), func(map[string]driver.ImageTable, driver.ImageProcedures, map[string]string) error {
			t.Fatal("invoked staging despite missing graph migration")
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "CREATE PROPERTY GRAPH") {
			t.Fatal(err)
		}
	}
	reject(path)
	db = open(path)
	// A live candidate must reject its private seed before reporting
	// readiness. The publisher must remain available for normal writes.
	mirror := t.TempDir()
	pub, err := (Source{DB: db, Name: "graph"}).OpenCursor(ctx, mirror)
	if err != nil {
		t.Fatal(err)
	}
	candidate := t.TempDir()
	dir := filepath.Join(candidate, dbimage.Directory)
	if err = os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	job := dbimage.Job{Root: candidate, Source: filepath.Join(dir, "image", "data.vdb"), Phase: "preparing", Online: pub.Position().String()}
	if err = StagePromotion(mirror, job); err != nil {
		t.Fatal(err)
	}
	reject(job.Source)
	execSQL(t, db, "INSERT INTO cities (id) VALUES (10)")
	if err = pub.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	id, err := (Source{Path: path}).Save(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "clone")
	if err = Restore(root, id, dst); err != nil {
		t.Fatal(err)
	}
	clonePath := filepath.Join(dst, "data.vdb")
	reject(clonePath)
	clone := open(clonePath)
	defer clone.Close()
	execSQL(t, clone, "DROP PROPERTY GRAPH rail")
}
