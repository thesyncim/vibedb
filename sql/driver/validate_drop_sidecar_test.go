package driver

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestDropSidecarIndexWithoutIfExistsAndMissingError(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "drop_sidecar.vdb"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	ctx := context.Background()
	for _, stmt := range []string{
		`CREATE TABLE docs (id BIGINT PRIMARY KEY, fts TSVECTOR)`,
		`CREATE INDEX docs_fts_idx ON docs USING gin (fts)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	// Dropping a sidecar index without IF EXISTS must pass validation and drop it.
	if _, err := db.ExecContext(ctx, `DROP INDEX docs_fts_idx`); err != nil {
		t.Fatalf("DROP INDEX docs_fts_idx failed: %v", err)
	}
	// Dropping it again (now nonexistent) without IF EXISTS must fail with ErrIndexNotFound.
	if _, err := db.ExecContext(ctx, `DROP INDEX docs_fts_idx`); !errors.Is(err, ErrIndexNotFound) {
		t.Fatalf("second DROP INDEX docs_fts_idx err=%v want ErrIndexNotFound", err)
	}
	// Dropping a never-created index without IF EXISTS must also fail with ErrIndexNotFound.
	if _, err := db.ExecContext(ctx, `DROP INDEX no_such_idx`); !errors.Is(err, ErrIndexNotFound) {
		t.Fatalf("DROP INDEX no_such_idx err=%v want ErrIndexNotFound", err)
	}
}
