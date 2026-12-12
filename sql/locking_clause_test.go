package sql

import (
	"errors"
	"slices"
	"testing"
)

func TestSelectForUpdateShareLockingClauses(t *testing.T) {
	cases := []struct {
		src        string
		mode       RowLockMode
		skipLocked bool
		noWait     bool
		lockTables []string
	}{
		{`SELECT id FROM jobs WHERE state = 'queued' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`, RowLockUpdate, true, false, nil},
		{`SELECT id FROM jobs WHERE id = 1 FOR NO KEY UPDATE NOWAIT`, RowLockNoKeyUpdate, false, true, nil},
		{`SELECT id FROM jobs FOR SHARE OF jobs`, RowLockShare, false, false, []string{"jobs"}},
		{`SELECT a.id FROM accounts a JOIN orders o ON a.id = o.acct_id FOR UPDATE OF a, o NOWAIT`, RowLockUpdate, false, true, []string{"a", "o"}},
		{`SELECT id FROM jobs FOR KEY SHARE`, RowLockKeyShare, false, false, nil},
	}
	var p Parser
	for _, tc := range cases {
		var stmt Statement
		if err := p.ParseStatement(&stmt, tc.src); err != nil {
			t.Fatalf("ParseStatement(%q): %v", tc.src, err)
		}
		if stmt.Select.LockMode != tc.mode || stmt.Select.SkipLocked != tc.skipLocked || stmt.Select.NoWait != tc.noWait {
			t.Fatalf("ParseStatement(%q): got mode=%d skip=%t nowait=%t", tc.src, stmt.Select.LockMode, stmt.Select.SkipLocked, stmt.Select.NoWait)
		}
		if !slices.Equal(stmt.Select.LockTables(), tc.lockTables) {
			t.Fatalf("ParseStatement(%q): LockTables = %v, want %v", tc.src, stmt.Select.LockTables(), tc.lockTables)
		}
	}
	// Reuse the same parser on a plain query and verify LockTables does not leak.
	var plain Statement
	if err := p.ParseStatement(&plain, `SELECT id FROM jobs`); err != nil {
		t.Fatalf("ParseStatement(plain): %v", err)
	}
	if len(plain.Select.LockTables()) != 0 || plain.Select.LockMode != RowLockNone {
		t.Fatalf("plain query leaked locking state: mode=%d tables=%v", plain.Select.LockMode, plain.Select.LockTables())
	}
}

func TestSelectLockingClauseInvalidShapes(t *testing.T) {
	unsupported := []string{
		`SELECT COUNT(*) FROM jobs FOR UPDATE`,
		`SELECT state, COUNT(*) FROM jobs GROUP BY state FOR UPDATE`,
		`SELECT DISTINCT state FROM jobs FOR UPDATE`,
		`SELECT DISTINCT ON (state) id FROM jobs ORDER BY state, id FOR UPDATE`,
		`SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM jobs FOR UPDATE`,
		`SELECT id FROM jobs FOR UPDATE UNION SELECT id FROM jobs`,
		`SELECT id FROM jobs UNION SELECT id FROM jobs FOR UPDATE`,
		`(SELECT id FROM jobs UNION ALL SELECT id FROM jobs) ORDER BY id FOR SHARE`,
		`SELECT 1 FOR UPDATE`,
	}
	for _, src := range unsupported {
		var p Parser
		var stmt Statement
		err := p.ParseStatement(&stmt, src)
		if err == nil {
			t.Fatalf("ParseStatement(%q) succeeded, want 0A000 refusal", src)
		}
		var unsupported *FeatureNotSupportedError
		if !errors.As(err, &unsupported) {
			t.Fatalf("ParseStatement(%q): err = %T %v, want *FeatureNotSupportedError (0A000)", src, err, err)
		}
	}

	var p Parser
	var stmt Statement
	if err := p.ParseStatement(&stmt, `SELECT id FROM jobs FOR UPDATE OF missing`); err == nil {
		t.Fatal("FOR UPDATE OF missing succeeded, want error")
	}
}
