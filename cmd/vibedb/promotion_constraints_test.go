package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/dbimage"
)

// TestPromotionConstraints proves a promoted cluster refuses exactly the
// writes the embedded database refused, and that a declaration dropping a
// rule is refused before any member exists.
func TestPromotionConstraints(t *testing.T) {
	shard := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if shard == "" {
		t.Skip("requires vibedb-shard")
	}
	if _, err := exec.LookPath("psql"); err != nil {
		t.Skip("requires psql")
	}
	dir, err := os.MkdirTemp("/tmp", "vdbc-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	parent := "CREATE TABLE owners (id TEXT PRIMARY KEY, label TEXT DEFAULT 'none')"
	child := "CREATE TABLE pets (id TEXT PRIMARY KEY, owner TEXT REFERENCES owners (id) ON DELETE CASCADE, age INTEGER CHECK (age >= 0))"
	path := filepath.Join(dir, "local")
	localExec(t, path, parent, child,
		"INSERT INTO owners (id) VALUES ('o1'), ('o2')",
		"INSERT INTO pets (id, owner, age) VALUES ('p1', 'o1', 3), ('p2', 'o2', 4)")
	write := func(name, ddl string) string {
		file := filepath.Join(dir, name)
		if err := os.WriteFile(file, []byte(ddl), 0600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	owners := write("owners.sql", parent)
	ports, err := reserveDevPorts(1)
	if err != nil {
		t.Fatal(err)
	}
	// A declaration without the CHECK must not promote.
	weak := write("weak.sql", "CREATE TABLE pets (id TEXT PRIMARY KEY, owner TEXT REFERENCES owners (id) ON DELETE CASCADE, age INTEGER)")
	if err = promote(filepath.Join(dir, "weak"), path, ports[0], shard, []string{owners, weak}, nil); err == nil || !strings.Contains(err.Error(), "CHECK") {
		t.Fatal("weakened declaration promoted", err)
	}
	if _, err = os.Stat(filepath.Join(dir, "weak", "tables.vibejson")); err == nil {
		t.Fatal("weakened declaration prepared members")
	}
	root := filepath.Join(dir, "rf3")
	if err = promote(root, path, ports[0], shard, []string{owners, write("pets.sql", child)}, nil); err != nil {
		t.Fatal(err)
	}
	if j, e := dbimage.ReadJob(root); e != nil || j.Phase != "active" {
		t.Fatal(j, e)
	}
	checkPromotionRead(t, root, ports[0], shard,
		promotionRead{"SELECT owner FROM pets WHERE id = 'p1'", "o1"},
		promotionRead{"INSERT INTO pets (id, owner, age) VALUES ('p3', 'o1', -1)", "ERROR:  a value does not match its declared column type or CHECK constraint"},
		promotionRead{"INSERT INTO pets (id, owner, age) VALUES ('p5', 'o1', 0)", "INSERT 0 1"},
		promotionRead{"INSERT INTO pets (id, owner, age) VALUES ('p4', 'missing', 1)", "ERROR: violates foreign key constraint \"pets_owner_fkey\""},
		promotionRead{"INSERT INTO owners (id) VALUES ('o3')", "INSERT 0 1"},
		promotionRead{"SELECT label FROM owners WHERE id = 'o3'", "none"},
		promotionRead{"DELETE FROM owners WHERE id = 'o2'", "DELETE 1"},
		promotionRead{"SELECT count(*) FROM pets", "2"},
		promotionRead{"SELECT count(*) FROM pets WHERE id IN ('p3', 'p4')", "0"},
	)
}
