//go:build darwin || linux

package gatewayruntime

import (
	"context"
	"syscall"
	"testing"
	"time"
)

// A role loses a grant and a view changes on one node; the next statement on
// another node runs under the new state. Without a catalog quorum statements
// of a role are refused in bounded time, and work again once it is back.
func TestRevokeOnAnotherNodeOfALiveCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a development RF3 cluster")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	nodes := startDevNodes(t, ctx)
	admin, other, operator := nodes.connect(t, ctx, 0), nodes.connect(t, ctx, 1), nodes.connect(t, ctx, 1)
	expect := func(engine *engineParityEngine, sql, state string) {
		t.Helper()
		start := time.Now()
		result := engine.run(t, sql)
		if result.sqlstate != state {
			t.Fatalf("%s: %s: %s, want %q", engine.name, sql, result, state)
		}
		t.Logf("%-8v %s: %s %q", time.Since(start).Round(time.Millisecond), engine.name, sql, state)
	}
	for _, sql := range []string{
		`CREATE TABLE messages (id INTEGER PRIMARY KEY, n INTEGER)`, `INSERT INTO messages (id, n) VALUES (1, 10), (2, 20)`,
		`CREATE ROLE bob`, `CREATE VIEW v AS SELECT id FROM messages`, `GRANT SELECT ON v TO bob`,
	} {
		expect(admin, sql, "")
	}
	expect(other, `SET ROLE bob`, "")
	const read = `SELECT id FROM messages WHERE id = 1`
	for range 3 {
		expect(admin, `GRANT SELECT ON messages TO bob`, "")
		expect(other, read, "")
		expect(admin, `REVOKE SELECT ON messages FROM bob`, "")
		expect(other, read, "42501")
	}
	expect(admin, `GRANT SELECT ON messages TO bob`, "")
	expect(other, `SELECT id FROM v`, "")
	expect(admin, `CREATE OR REPLACE VIEW v AS SELECT id FROM messages WHERE id = 2`, "")
	if result := other.run(t, `SELECT id FROM v`); len(result.rows) != 1 || result.rows[0][0] != `"2"` {
		t.Fatalf("a replaced view on another node: %s", result)
	}

	// With two of three nodes frozen no group has a quorum.
	nodes.signal(t, 0, syscall.SIGSTOP)
	nodes.signal(t, 2, syscall.SIGSTOP)
	time.Sleep(2 * time.Second)
	start := time.Now()
	expect(other, read, "57P03")
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("a refusal without the catalog took %v", took)
	}
	// A session without a role that reads no table does not need it.
	expect(operator, `SELECT 1`, "")
	nodes.signal(t, 0, syscall.SIGCONT)
	nodes.signal(t, 2, syscall.SIGCONT)
	deadline := time.Now().Add(time.Minute)
	for {
		result := other.run(t, read)
		if result.sqlstate == "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a role's statement after the quorum returned: %s", result)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("a role's statements worked again %v after the freeze began", time.Since(start).Round(time.Millisecond))
	expect(admin, `DROP VIEW v`, "")
	expect(other, `SELECT id FROM v`, "42P01")
}
