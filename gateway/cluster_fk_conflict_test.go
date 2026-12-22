package gateway

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

// Two gateways write one foreign key. The second statement runs in full
// between the first one's reads and its commit, in both orders, so exactly one
// of them may take effect and no child may be left without its parent.
func TestLiveRF3ForeignKeyConflictAcrossGateways(t *testing.T) {
	open, authority := newLiveRF3ForeignKeyCluster(t)
	var gateways [2]*mergeGateway
	for i := range gateways {
		data, executor, coord, _ := open()
		gateways[i] = wireMergeGateway(t, authority, data, executor,
			coord.Participants().(*ReplicatedShardParticipantStore), 10*time.Second)
	}
	first := openSQLDiagnosticWireSession(t, gateways[0].server)
	second := openSQLDiagnosticWireSession(t, gateways[1].server)

	const orphans = `SELECT c.id FROM %[1]s c LEFT JOIN parents p ON p.tenant_id = c.tenant_id AND p.code = c.user_code
		WHERE c.tenant_id IS NOT NULL AND c.user_code IS NOT NULL AND p.id IS NULL`
	id := 0
	for _, table := range []string{"strict_children", "cascade_children", "setnull_children"} {
		for _, race := range []struct{ name, child, parent string }{
			{"insert, delete", `INSERT INTO %[1]s (id, tenant_id, user_code) VALUES (%[2]d, 't', 'c%[2]d')`, `DELETE FROM parents WHERE id = %[2]d`},
			{"insert, update", `INSERT INTO %[1]s (id, tenant_id, user_code) VALUES (%[2]d, 't', 'c%[2]d')`, `UPDATE parents SET code = 'moved%[2]d' WHERE id = %[2]d`},
			{"update, delete", `UPDATE %[1]s SET tenant_id = 't', user_code = 'c%[2]d' WHERE id = %[2]d`, `DELETE FROM parents WHERE id = %[2]d`},
			{"merge, delete", `MERGE INTO %[1]s c USING (VALUES (%[2]d)) s(id) ON c.id = s.id WHEN MATCHED THEN UPDATE SET tenant_id = 't', user_code = 'c%[2]d'`, `DELETE FROM parents WHERE id = %[2]d`},
		} {
			for _, parentFirst := range []bool{false, true} {
				for _, block := range []bool{false, true} {
					id++
					t.Run(fmt.Sprintf("%s/%s/parent first=%t/block=%t", table, race.name, parentFirst, block), func(t *testing.T) {
						wireRequireOK(t, second.query(t, fmt.Sprintf(`INSERT INTO parents (id, tenant_id, code) VALUES (%[1]d, 't', 'c%[1]d')`, id)), 'I')
						if race.child[0] != 'I' {
							wireRequireOK(t, second.query(t, fmt.Sprintf(`INSERT INTO %s (id) VALUES (%d)`, table, id)), 'I')
						}
						outer, inner := fmt.Sprintf(race.child, table, id), fmt.Sprintf(race.parent, table, id)
						if parentFirst {
							outer, inner = inner, outer
						}
						var innerState string
						runInner := func() {
							if got := second.query(t, inner); len(got['E']) != 0 {
								innerState = wireErrorSQLState(t, got)
							}
						}
						var got map[byte][][]byte
						if block {
							wireRequireOK(t, first.query(t, `BEGIN`), 'T')
							wireRequireOK(t, first.query(t, outer), 'T')
							runInner()
							got = first.query(t, `COMMIT`)
						} else {
							var once sync.Once
							var ran atomic.Bool
							inject := func() { once.Do(func() { runInner(); ran.Store(true) }) }
							gateways[0].beforeWrite = inject
							gateways[0].participants.setBeforeProposeHook(func(distributedtxn.ReplicatedOperation, uint64, []byte) { inject() })
							got = first.query(t, outer)
							gateways[0].participants.setBeforeProposeHook(nil)
							gateways[0].beforeWrite = nil
							if !ran.Load() {
								t.Fatal("the second statement did not run")
							}
						}
						outerState := ""
						if len(got['E']) != 0 {
							outerState = wireErrorSQLState(t, got)
						}
						if innerState != "" || outerState != "40001" && outerState != "23503" {
							t.Errorf("second statement %q, first statement %q; want the first to fail with 40001 or 23503", innerState, outerState)
						}
						if rows := gateways[1].rows(t, fmt.Sprintf(orphans, table)); rows != "[]" {
							t.Errorf("orphan rows: %s", rows)
						}
					})
				}
			}
		}
	}
	// Only the seeds of the parent table, which references nothing, may take
	// the one-request path: its foreign key reads are not part of the commit.
	if n := gateways[0].writes.Load() + gateways[1].writes.Load(); n != int64(id) {
		t.Errorf("%d statements took the one-request path, want the %d parent seeds", n, id)
	}
}

// Autocommit statements whose rows or effects the one-request path cannot
// plan run in a transaction: referential actions on a child with a global
// index, UPDATE ... FROM, and keys given as parameters.
func TestLiveRF3AutocommitReferentialActionsAndJoins(t *testing.T) {
	open, authority := newLiveRF3ForeignKeyCluster(t)
	data, executor, coord, _ := open()
	gw := wireMergeGateway(t, authority, data, executor,
		coord.Participants().(*ReplicatedShardParticipantStore), 10*time.Second)
	c := openSQLDiagnosticWireSession(t, gw.server)
	for _, step := range []struct{ sql, check, want string }{
		{`INSERT INTO parents (id, tenant_id, code, label) VALUES (1, 't', 'a', 'x'), (2, 't', 'b', 'y'), (3, 't', 'c', 'z')`, ``, ``},
		{`INSERT INTO cascade_children (id, tenant_id, user_code) VALUES (1, 't', 'a'), (2, 't', 'b')`, ``, ``},
		{`UPDATE parents SET code = 'aa' WHERE id = 1`,
			`SELECT user_code FROM cascade_children WHERE id = 1`, `[["aa"]]`},
		{`DELETE FROM parents WHERE tenant_id = 't' AND code = 'aa'`,
			`SELECT id FROM cascade_children`, `[[2]]`},
		{`UPDATE parents SET label = c.user_code FROM cascade_children c WHERE parents.id = c.id`,
			`SELECT id, label FROM parents ORDER BY id`, `[[2 "b"] [3 "z"]]`},
	} {
		wireRequireOK(t, c.query(t, step.sql), 'I')
		if step.check == "" {
			continue
		}
		if got := gw.rows(t, step.check); got != step.want {
			t.Errorf("%s: %s = %s, want %s", step.sql, step.check, got, step.want)
		}
	}
}

// One gateway has placed its writes and not decided yet when another writes the
// other side of the foreign key. The second must see the undecided write: it
// may not commit on the state before it, and may not wait for it forever.
func TestLiveRF3ForeignKeyUndecidedWriter(t *testing.T) {
	open, authority := newLiveRF3ForeignKeyCluster(t)
	var gateways [2]*mergeGateway
	for i := range gateways {
		data, executor, coord, _ := open()
		gateways[i] = wireMergeGateway(t, authority, data, executor,
			coord.Participants().(*ReplicatedShardParticipantStore), 10*time.Second)
	}
	first := openSQLDiagnosticWireSession(t, gateways[0].server)
	second := openSQLDiagnosticWireSession(t, gateways[1].server)
	id := 0
	for _, table := range []string{"strict_children", "cascade_children", "setnull_children"} {
		insert := `INSERT INTO ` + table + ` (id, tenant_id, user_code) VALUES (%[1]d, 't', 'c%[1]d')`
		for _, race := range []struct {
			name, first, second string
			at                  distributedtxn.ReplicatedOperation
		}{
			// The child has checked its parent and is about to commit.
			{"insert undecided", insert, `DELETE FROM parents WHERE id = %[1]d`, distributedtxn.ReplicatedCommitCoordinator},
			{"insert undecided, key changes", insert, `UPDATE parents SET code = 'moved%[1]d' WHERE id = %[1]d`, distributedtxn.ReplicatedCommitCoordinator},
			// The parent has looked for children and is about to commit.
			{"delete undecided", `DELETE FROM parents WHERE id = %[1]d`, insert, distributedtxn.ReplicatedCommitCoordinator},
			{"key change undecided", `UPDATE parents SET code = 'moved%[1]d' WHERE id = %[1]d`, insert, distributedtxn.ReplicatedCommitCoordinator},
		} {
			id++
			t.Run(table+"/"+race.name, func(t *testing.T) {
				wireRequireOK(t, second.query(t, fmt.Sprintf(`INSERT INTO parents (id, tenant_id, code) VALUES (%[1]d, 't', 'c%[1]d')`, id)), 'I')
				var (
					once  sync.Once
					ran   atomic.Bool
					state string
				)
				gateways[0].participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, _ uint64, _ []byte) {
					if op != race.at {
						return
					}
					once.Do(func() {
						if got := second.query(t, fmt.Sprintf(race.second, id)); len(got['E']) != 0 {
							state = wireErrorSQLState(t, got)
						}
						ran.Store(true)
					})
				})
				got := first.query(t, fmt.Sprintf(race.first, id))
				gateways[0].participants.setBeforeProposeHook(nil)
				if !ran.Load() {
					t.Fatal("the second statement did not run")
				}
				wireRequireOK(t, got, 'I')
				if state != "40001" && state != "23503" {
					t.Errorf("second statement = %q, want 40001 or 23503", state)
				}
				if rows := gateways[1].rows(t, fmt.Sprintf(`SELECT c.id FROM %s c LEFT JOIN parents p ON p.tenant_id = c.tenant_id AND p.code = c.user_code
					WHERE c.tenant_id IS NOT NULL AND c.user_code IS NOT NULL AND p.id IS NULL`, table)); rows != "[]" {
					t.Errorf("orphan rows: %s", rows)
				}
			})
		}
	}
}
