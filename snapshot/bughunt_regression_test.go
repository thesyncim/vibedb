package snapshot

import (
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestPortableSnapshotRefusesTinIndex(t *testing.T) {
	s := vibedb.OpenMemory()
	defer s.Close()
	execSQL(t, s, "CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT)")
	execSQL(t, s, "CREATE INDEX docs_body_tin ON docs (body) USING tin")
	_, err := (Source{DB: struct{ vibedb.DB }{s}}).Save(t.Context(), t.TempDir())
	if err == nil || !strings.Contains(err.Error(), `unsupported snapshot index "docs_body_tin"`) {
		t.Fatalf("Save error = %v, want unsupported snapshot index refusal", err)
	}
}
