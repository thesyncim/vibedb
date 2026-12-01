package gateway

import (
	"fmt"
	"strings"
	"testing"
)

// indexEntries returns the stored entries of the unique global index on
// accounts.email, keyed by an entry key that embeds the email bytes.
func indexEntries(h *interactiveMemoryHarness) map[string]string {
	return h.store.relationRows("accounts-email", 4)
}

func indexEntryFor(entries map[string]string, email string) (string, bool) {
	for key, locator := range entries {
		if strings.Contains(key, email) {
			return locator, true
		}
	}
	return "", false
}

func requireIndexMatchesBase(t *testing.T, h *interactiveMemoryHarness, want map[string]string) {
	t.Helper()
	entries := indexEntries(h)
	if len(entries) != len(want) {
		t.Fatalf("index has %d entries, want %d: %v", len(entries), len(want), entries)
	}
	for email, id := range want {
		locator, ok := indexEntryFor(entries, email)
		if !ok || !strings.Contains(locator, id) {
			t.Fatalf("index entry for %s = %q (found=%v), want locator of %s", email, locator, ok, id)
		}
	}
	base := 0
	for _, shard := range []string{"data"} {
		base += len(h.store.relationRows(shard, 1))
	}
	if base != len(want) {
		t.Fatalf("base table has %d rows, index expects %d", base, len(want))
	}
}

// TestInteractiveCommitMaintainsGlobalIndexes runs writes to a table with a
// unique global index inside BEGIN: COMMIT lowers each written row's index
// change against its preimage, nets changes of one entry across the whole
// transaction, and a collision with a committed entry aborts the request.
func TestInteractiveCommitMaintainsGlobalIndexes(t *testing.T) {
	cluster, keys := newRF3DMLCluster(t)
	h := newInteractiveMemoryHarness(t, cluster.planner)
	client := openSQLDiagnosticWireSession(t, h.server)
	a, b := keys[0], keys[1]

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tier, email, n) VALUES ('%s', 'gold', 'a@x', 1), ('%s', 'gold', 'b@x', 2)`, a, b)), 'T')
	if len(indexEntries(h)) != 0 {
		t.Fatal("index entries were written before COMMIT")
	}
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	requireIndexMatchesBase(t, h, map[string]string{"a@x": a, "b@x": b})

	// An update that leaves the key alone changes no index entry; one that
	// changes it replaces the entry.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE accounts SET n = 5 WHERE id = '%s'`, a)), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE accounts SET email = 'c@x' WHERE id = '%s'`, b)), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	requireIndexMatchesBase(t, h, map[string]string{"a@x": a, "c@x": b})

	// A unique collision with a committed entry aborts the whole request and
	// reports the violated constraint, not a serialization failure.
	c := cluster.findKeysOnShard("left", "acct-new-", 1)[0]
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tier, email, n) VALUES ('%s', 'gold', 'a@x', 3)`, c)), 'T')
	wireRequireError(t, client.query(t, `COMMIT`), "23505", 'I')
	requireIndexMatchesBase(t, h, map[string]string{"a@x": a, "c@x": b})

	// The same when the entry is taken by a concurrent transaction that
	// commits first.
	other := openSQLDiagnosticWireSession(t, h.server)
	racer := cluster.findKeysOnShard("right", "acct-race-", 1)[0]
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tier, email, n) VALUES ('%s', 'gold', 'r@x', 3)`, c)), 'T')
	wireRequireOK(t, other.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tier, email, n) VALUES ('%s', 'gold', 'r@x', 9)`, racer)), 'I')
	wireRequireError(t, client.query(t, `COMMIT`), "23505", 'I')
	wireRequireOK(t, other.query(t, fmt.Sprintf(`DELETE FROM accounts WHERE id = '%s'`, racer)), 'I')
	requireIndexMatchesBase(t, h, map[string]string{"a@x": a, "c@x": b})

	// Moving an entry between rows inside one transaction nets to one
	// compare-and-swap of the entry, not a delete and an insert of one key.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`DELETE FROM accounts WHERE id = '%s'`, a)), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tier, email, n) VALUES ('%s', 'gold', 'a@x', 3)`, c)), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	requireIndexMatchesBase(t, h, map[string]string{"a@x": c, "c@x": b})

	// Two rows of one transaction claiming one unique entry fail the
	// statement (23505) and leave the block failed.
	dups := cluster.findKeysOnShard("right", "acct-dup-", 2)
	d := dups[0]
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tier, email, n) VALUES ('%s', 'gold', 'z@x', 4)`, dups[0])), 'T')
	wireRequireError(t, client.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tier, email, n) VALUES ('%s', 'gold', 'z@x', 5)`, dups[1])), "23505", 'E')
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')

	// ROLLBACK leaves neither base rows nor index entries.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tier, email, n) VALUES ('%s', 'gold', 'd@x', 4)`, d)), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE accounts SET email = 'e@x' WHERE id = '%s'`, b)), 'T')
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	requireIndexMatchesBase(t, h, map[string]string{"a@x": c, "c@x": b})
}
