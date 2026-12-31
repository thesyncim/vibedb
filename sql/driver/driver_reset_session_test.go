//go:build !noext

package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestResetSessionClearsSessionState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reset_session.db")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	for _, q := range []string{
		`CREATE ROLE alice`,
		`ALTER SYSTEM SET hnsw.ef_search = 77`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}

	cn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cn.Close()

	for _, q := range []string{
		`SET ROLE alice`,
		`SET hnsw.ef_search = 123`,
		`SET pg_trgm.similarity_threshold = 0.85`,
		`PREPARE p_reset AS SELECT 1`,
		`DECLARE c_reset CURSOR WITH HOLD FOR SELECT 1`,
	} {
		if _, err := cn.ExecContext(ctx, q); err != nil {
			t.Fatalf("conn exec %q: %v", q, err)
		}
	}

	if err := cn.Raw(func(dc any) error {
		c := dc.(*conn)
		if c.activeRole != "alice" {
			t.Fatalf("activeRole before reset = %q, want alice", c.activeRole)
		}
		if err := c.ResetSession(ctx); err != nil {
			t.Fatalf("ResetSession: %v", err)
		}
		if c.activeRole != "" {
			t.Fatalf("activeRole after reset = %q, want empty", c.activeRole)
		}
		if got := c.effectiveHNSWEfSearch(); got != 77 {
			t.Fatalf("hnsw.ef_search after reset = %d, want default 77", got)
		}
		if c.sidecars != nil && (c.sidecars.hasTrgmSimThreshold || c.sidecars.trgmSimThreshold != 0) {
			t.Fatalf("sidecar trgm threshold leaked after reset: has=%v val=%v", c.sidecars.hasTrgmSimThreshold, c.sidecars.trgmSimThreshold)
		}
		if len(c.portals.entries) != 0 {
			t.Fatalf("portals after reset = %d, want 0", len(c.portals.entries))
		}
		if len(c.sqlPrepares.entries) != 0 {
			t.Fatalf("sqlPrepares after reset = %d, want 0", len(c.sqlPrepares.entries))
		}

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if err := c.ResetSession(canceledCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("ResetSession(canceledCtx) = %v, want context.Canceled", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
