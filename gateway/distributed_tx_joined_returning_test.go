package gateway

import (
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

func newJoinedReturningPGWireServer(t *testing.T) *pgwire.Server {
	t.Helper()
	type spec = struct{ name, ddl string }
	exec, snap := buildFKTestSnapshot(t, []spec{
		{"dst", `CREATE TABLE dst (id INTEGER PRIMARY KEY, val INTEGER, note TEXT)`},
		{"src", `CREATE TABLE src (id INTEGER PRIMARY KEY, delta INTEGER, tag TEXT)`},
		{"extra", `CREATE TABLE extra (id INTEGER PRIMARY KEY, label TEXT)`},
	}, false)
	parts := NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: parts,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: NewExecutor(exec.client, NewCatalogHolder(snap), Options{}),
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return authority, nil
			},
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server
}

func TestDistributedTxJoinedReturningPGWire(t *testing.T) {
	server := newJoinedReturningPGWireServer(t)
	client := openSQLDiagnosticWireSession(t, server)

	// Seed rows across shards in both dst, src, and extra.
	for _, stmt := range []string{
		`INSERT INTO dst (id, val, note) VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c'), (4, 40, 'd')`,
		`INSERT INTO src (id, delta, tag) VALUES (1, 5, 'x'), (3, -2, 'z'), (4, NULL, NULL)`,
		`INSERT INTO extra (id, label) VALUES (1, 'L1'), (3, 'L3')`,
	} {
		wireRequireOK(t, client.query(t, stmt), 'I')
	}

	// 1. UPDATE ... FROM ... RETURNING * (unqualified wildcard across target + source, multi-row).
	msgs := client.query(t, `UPDATE dst AS t SET val = t.val + s.delta FROM src AS s WHERE t.id = s.id AND s.delta IS NOT NULL RETURNING *`)
	wireRequireOK(t, msgs, 'I')
	if cols := wireColumnNames(t, msgs); !slices.Equal(cols, []string{"id", "val", "note", "id", "delta", "tag"}) {
		t.Fatalf("UPDATE * cols = %v", cols)
	}
	want := [][]string{
		{"1", "15", `"a"`, "1", "5", `"x"`},
		{"3", "28", `"c"`, "3", "-2", `"z"`},
	}
	if got := wireRows(t, msgs); !equalStringRows(got, want) {
		t.Fatalf("UPDATE * rows = %v, want %v", got, want)
	}

	// 2. UPDATE ... FROM ... RETURNING s.*, expressions, aliases (explicit transaction).
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	msgs = client.query(t, `UPDATE dst AS t SET val = t.val + 1 FROM src AS s WHERE t.id = s.id AND s.delta IS NOT NULL RETURNING s.*, t.val + s.delta AS sum_val, s.tag AS src_tag`)
	wireRequireOK(t, msgs, 'T')
	if cols := wireColumnNames(t, msgs); !slices.Equal(cols, []string{"id", "delta", "tag", "sum_val", "src_tag"}) {
		t.Fatalf("UPDATE s.* cols = %v", cols)
	}
	want = [][]string{
		{"1", "5", `"x"`, "21", `"x"`},
		{"3", "-2", `"z"`, "27", `"z"`},
	}
	if got := wireRows(t, msgs); !equalStringRows(got, want) {
		t.Fatalf("UPDATE s.* rows = %v, want %v", got, want)
	}

	// 3. UPDATE ... FROM ... RETURNING t.*, s.* (overlapping id column) + single-row ValidatedRawSource path.
	msgs = client.query(t, `UPDATE dst AS t SET note = s.tag FROM src AS s WHERE t.id = s.id AND t.id = 1 RETURNING t.*, s.*`)
	wireRequireOK(t, msgs, 'T')
	if cols := wireColumnNames(t, msgs); !slices.Equal(cols, []string{"id", "val", "note", "id", "delta", "tag"}) {
		t.Fatalf("UPDATE t.*, s.* cols = %v", cols)
	}
	want = [][]string{{"1", "16", `"x"`, "1", "5", `"x"`}}
	if got := wireRows(t, msgs); !equalStringRows(got, want) {
		t.Fatalf("UPDATE t.*, s.* rows = %v, want %v", got, want)
	}

	// 4. UPDATE ... FROM ... RETURNING with NULL joined columns.
	msgs = client.query(t, `UPDATE dst AS t SET note = 'nullsrc' FROM src AS s WHERE t.id = s.id AND t.id = 4 RETURNING t.id, t.note, s.delta, s.tag`)
	wireRequireOK(t, msgs, 'T')
	want = [][]string{{"4", `"nullsrc"`, "<NULL>", "<NULL>"}}
	if got := wireRows(t, msgs); !equalStringRows(got, want) {
		t.Fatalf("UPDATE NULL src rows = %v, want %v", got, want)
	}

	// 5. UPDATE with 3-table FROM JOIN returning columns from both joined sources.
	msgs = client.query(t, `UPDATE dst AS t SET val = t.val + 100 FROM src AS s, extra AS e WHERE t.id = s.id AND t.id = e.id AND t.id = 1 RETURNING t.id, t.val, s.tag, e.label`)
	wireRequireOK(t, msgs, 'T')
	want = [][]string{{"1", "116", `"x"`, `"L1"`}}
	if got := wireRows(t, msgs); !equalStringRows(got, want) {
		t.Fatalf("UPDATE 3-table rows = %v, want %v", got, want)
	}

	// 6. Self-join UPDATE ... FROM ... RETURNING.
	msgs = client.query(t, `UPDATE dst AS t SET note = s.note FROM dst AS s WHERE t.id = 2 AND s.id = 3 RETURNING t.id, t.note, s.id AS src_id, s.val AS src_val`)
	wireRequireOK(t, msgs, 'T')
	want = [][]string{{"2", `"c"`, "3", "29"}}
	if got := wireRows(t, msgs); !equalStringRows(got, want) {
		t.Fatalf("UPDATE self-join rows = %v, want %v", got, want)
	}

	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	// Verify stored dst rows are plain documents (not wrapped arrays).
	msgs = client.query(t, `SELECT id, val, note FROM dst ORDER BY id`)
	wireRequireOK(t, msgs, 'I')
	want = [][]string{
		{"1", "116", `"x"`},
		{"2", "20", `"c"`},
		{"3", "29", `"c"`},
		{"4", "40", `"nullsrc"`},
	}
	if got := wireRows(t, msgs); !equalStringRows(got, want) {
		t.Fatalf("stored dst rows = %v, want %v", got, want)
	}

	// 7. DELETE ... USING ... RETURNING expressions & aliases (multi-row).
	msgs = client.query(t, `DELETE FROM dst AS t USING src AS s WHERE t.id = s.id AND s.delta IS NOT NULL RETURNING t.id, t.val, s.delta AS del_delta, s.tag, t.val + s.delta AS total`)
	wireRequireOK(t, msgs, 'I')
	if cols := wireColumnNames(t, msgs); !slices.Equal(cols, []string{"id", "val", "del_delta", "tag", "total"}) {
		t.Fatalf("DELETE expr cols = %v", cols)
	}
	want = [][]string{
		{"1", "116", "5", `"x"`, "121"},
		{"3", "29", "-2", `"z"`, "27"},
	}
	if got := wireRows(t, msgs); !equalStringRows(got, want) {
		t.Fatalf("DELETE expr rows = %v, want %v", got, want)
	}

	// 8. Re-insert and test DELETE ... USING ... RETURNING * (single-row) and s.* (explicit tx).
	wireRequireOK(t, client.query(t, `INSERT INTO dst (id, val, note) VALUES (1, 100, 'r1'), (3, 300, 'r3')`), 'I')
	msgs = client.query(t, `DELETE FROM dst AS t USING src AS s WHERE t.id = s.id AND t.id = 1 RETURNING *`)
	wireRequireOK(t, msgs, 'I')
	if cols := wireColumnNames(t, msgs); !slices.Equal(cols, []string{"id", "val", "note", "id", "delta", "tag"}) {
		t.Fatalf("DELETE * cols = %v", cols)
	}
	want = [][]string{{"1", "100", `"r1"`, "1", "5", `"x"`}}
	if got := wireRows(t, msgs); !equalStringRows(got, want) {
		t.Fatalf("DELETE * rows = %v, want %v", got, want)
	}

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	msgs = client.query(t, `DELETE FROM dst AS t USING src AS s WHERE t.id = s.id AND t.id = 3 RETURNING s.*`)
	wireRequireOK(t, msgs, 'T')
	if cols := wireColumnNames(t, msgs); !slices.Equal(cols, []string{"id", "delta", "tag"}) {
		t.Fatalf("DELETE s.* cols = %v", cols)
	}
	want = [][]string{{"3", "-2", `"z"`}}
	if got := wireRows(t, msgs); !equalStringRows(got, want) {
		t.Fatalf("DELETE s.* rows = %v, want %v", got, want)
	}

	// 9. Zero-row DELETE ... USING ... RETURNING *.
	msgs = client.query(t, `DELETE FROM dst AS t USING src AS s WHERE t.id = s.id AND s.delta IS NOT NULL RETURNING *`)
	wireRequireOK(t, msgs, 'T')
	if got := wireRows(t, msgs); len(got) != 0 {
		t.Fatalf("0-row DELETE * = %v, want empty", got)
	}
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	// Confirm src is untouched and only remaining dst rows survive.
	msgs = client.query(t, `SELECT id FROM dst ORDER BY id`)
	wireRequireOK(t, msgs, 'I')
	if got := wireRows(t, msgs); !equalStringRows(got, [][]string{{"2"}, {"4"}}) {
		t.Fatalf("remaining dst rows = %v", got)
	}
}

func equalStringRows(a, b [][]string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !slices.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}
