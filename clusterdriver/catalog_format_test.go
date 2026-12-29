package clusterdriver

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/clusterversion"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func wrapCatalogEnvelopeForTest(payload []byte) []byte {
	magic := [8]byte{'V', 'D', 'B', 'C', 'A', 'T', 0, 1}
	domain := []byte("vibedb/sql/catalog/1\x00")
	h := sha256.New()
	_, _ = h.Write(domain)
	_, _ = h.Write(magic[:])
	_, _ = h.Write(payload)
	sum := h.Sum(nil)
	out := make([]byte, 8+sha256.Size+len(payload))
	copy(out[:8], magic[:])
	copy(out[8:8+sha256.Size], sum)
	copy(out[8+sha256.Size:], payload)
	return out
}

func TestCatalogFormatVersionForwardMigrationAndFailClosedFuture(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "legacy.vdb")

	legacy := wrapCatalogEnvelopeForTest([]byte(`{"version":0,"tables":{}}`))
	if err := os.WriteFile(path, legacy, 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := sqldriver.Open(path)
	if err != nil {
		t.Fatalf("Open legacy v1.0 catalog: %v", err)
	}
	sess, err := db.NewSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(t.Context(), `CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE after v1.0->v1.1 migration: %v", err)
	}
	if _, err := sess.Exec(t.Context(), `INSERT INTO notes (id, body) VALUES ('n1', 'migrated')`); err != nil {
		t.Fatalf("INSERT after migration: %v", err)
	}
	_ = sess.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile persisted catalog: %v", err)
	}
	var decoded struct {
		FormatVersion string `json:"format_version"`
	}
	if len(raw) <= 8+sha256.Size {
		t.Fatalf("persisted catalog too short: %d", len(raw))
	}
	payloadStart := bytes.IndexByte(raw[8+sha256.Size:], '{')
	if payloadStart < 0 {
		t.Fatalf("persisted catalog missing JSON payload")
	}
	if err := json.Unmarshal(raw[8+sha256.Size+payloadStart:], &decoded); err != nil {
		t.Fatalf("decode persisted catalog: %v", err)
	}
	if decoded.FormatVersion != clusterversion.CurrentFormatVersion.String() {
		t.Fatalf("FormatVersion = %q, want %q", decoded.FormatVersion, clusterversion.CurrentFormatVersion.String())
	}

	futurePath := filepath.Join(dir, "future.vdb")
	future := wrapCatalogEnvelopeForTest([]byte(`{"version":0,"tables":{},"format_version":"9.0"}`))
	if err := os.WriteFile(futurePath, future, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldriver.Open(futurePath); !errors.Is(err, clusterversion.ErrFormatTooNew) {
		t.Fatalf("Open future catalog err = %v, want ErrFormatTooNew", err)
	}
}
