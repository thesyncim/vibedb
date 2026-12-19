package snapshot

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

// TestSnapshotRefusalNamesSnapshot checks that a capture refused by the
// shared local-image check names the snapshot, not promotion.
func TestSnapshotRefusalNamesSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.vdb")
	db, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, "CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)")
	execSQL(t, db, "CREATE UNIQUE INDEX notes_body ON notes (body)")
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = (Source{Path: path}).Save(t.Context(), t.TempDir())
	if err == nil || !strings.Contains(err.Error(), `unsupported snapshot index "notes_body"`) || strings.Contains(err.Error(), "promotion") {
		t.Fatalf("Save error = %v, want an unsupported snapshot index refusal", err)
	}
}
