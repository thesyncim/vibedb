package query

import "testing"

func TestRound7PointFastRejectsRowLocks(t *testing.T) {
	directCases := []string{
		"SELECT id, val FROM t WHERE id = ? FOR UPDATE",
		"SELECT id, val FROM t WHERE id = ? FOR SHARE",
		"SELECT id, val FROM t WHERE id = ? FOR NO KEY UPDATE",
		"SELECT id, val FROM t WHERE id = ? FOR KEY SHARE",
		"SELECT id, val FROM t WHERE id = ? FOR UPDATE NOWAIT",
		"SELECT id, val FROM t WHERE id = ? FOR UPDATE SKIP LOCKED",
		"SELECT a, b, val FROM t WHERE a = ? AND b = ? FOR UPDATE",
		"SELECT a, b, val FROM t WHERE a = ? AND b = ? FOR SHARE",
	}
	for _, sql := range directCases {
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sql, err)
		}
		if stmt.IsDirectPoint() {
			stmt.Release()
			t.Fatalf("expected IsDirectPoint() == false for %q", sql)
		}
		stmt.Release()
	}

	inCases := []string{
		"SELECT id, val FROM t WHERE id IN (1, 2) FOR UPDATE",
		"SELECT id, val FROM t WHERE id IN (1, 2) FOR SHARE",
		"SELECT id, val FROM t WHERE id IN (1, 2) FOR UPDATE NOWAIT",
		"SELECT id, val FROM t WHERE id IN (1, 2) FOR UPDATE SKIP LOCKED",
	}
	for _, sql := range inCases {
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sql, err)
		}
		if _, _, ok := stmt.DirectInPointSpec(); ok {
			stmt.Release()
			t.Fatalf("expected DirectInPointSpec() ok == false for %q", sql)
		}
		stmt.Release()
	}

	// Non-locking counterparts must still compile to the fast paths.
	stmt, err := PrepareStatement("SELECT id, val FROM t WHERE id = ?")
	if err != nil {
		t.Fatalf("PrepareStatement direct: %v", err)
	}
	if !stmt.IsDirectPoint() {
		stmt.Release()
		t.Fatalf("expected IsDirectPoint() == true for non-locking point SELECT")
	}
	stmt.Release()

	stmt, err = PrepareStatement("SELECT id, val FROM t WHERE id IN (1, 2)")
	if err != nil {
		t.Fatalf("PrepareStatement IN: %v", err)
	}
	if _, _, ok := stmt.DirectInPointSpec(); !ok {
		stmt.Release()
		t.Fatalf("expected DirectInPointSpec() ok == true for non-locking IN SELECT")
	}
	stmt.Release()
}
