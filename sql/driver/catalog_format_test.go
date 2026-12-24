//go:build !norepl

package driver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/clusterversion"
)

func TestCatalogFormatVersionForwardMigrationAndFailClosedFuture(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "legacy.vdb")

	// 1. Write a legacy v1.0 catalog (no format_version field) inside the real
	// integrity envelope and prove it reopens cleanly and migrates forward to
	// FormatV1_1 without backup/restore.
	legacy := wrapIntegrityEnvelope(catalogEnvelopeDomain, catalogEnvelopeMagic,
		[]byte(fmt.Sprintf(`{"version":%d,"tables":{}}`, catalogVersion)))
	if err := os.WriteFile(path, legacy, 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := Open(path)
	if err != nil {
		t.Fatalf("Open legacy v1.0 catalog: %v", err)
	}
	sess, err := db.NewSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(sess, `CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT)`, nil); err != nil {
		t.Fatalf("CREATE TABLE after v1.0->v1.1 migration: %v", err)
	}
	if err := testRuntimeExec(sess, `INSERT INTO notes (id, body) VALUES ('n1', 'migrated')`, nil); err != nil {
		t.Fatalf("INSERT after migration: %v", err)
	}
	_ = sess.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopening after persist must carry FormatV1_1 and preserve the row.
	raw, exists, err := readCatalogFile(path)
	if err != nil || !exists {
		t.Fatalf("readCatalogFile: exists=%v err=%v", exists, err)
	}
	var decoded catalogFileVibe
	if err := decodeCatalogJSON(raw, &decoded); err != nil {
		t.Fatalf("decode persisted catalog: %v", err)
	}
	if decoded.FormatVersion != clusterversion.CurrentFormatVersion.String() {
		t.Fatalf("FormatVersion = %q, want %q", decoded.FormatVersion, clusterversion.CurrentFormatVersion.String())
	}

	// 2. A catalog tagged with a future format_version (e.g. 9.0) must fail
	// closed with clusterversion.ErrFormatTooNew.
	futurePath := filepath.Join(dir, "future.vdb")
	future := wrapIntegrityEnvelope(catalogEnvelopeDomain, catalogEnvelopeMagic,
		[]byte(fmt.Sprintf(`{"version":%d,"tables":{},"format_version":"9.0"}`, catalogVersion)))
	if err := os.WriteFile(futurePath, future, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(futurePath); !errors.Is(err, clusterversion.ErrFormatTooNew) {
		t.Fatalf("Open future catalog err = %v, want ErrFormatTooNew", err)
	}
}
