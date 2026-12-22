package gateway

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestDecodeReturnDocsIntoZeroAllocs(t *testing.T) {
	frame, _, ok := raftmodel.AppendReturnDocEntry(nil, 0, 1, 0, []byte(`{"id":"k1","n":42}`))
	if !ok {
		t.Fatal("AppendReturnDocEntry")
	}
	dst := make([][]byte, 0, 4)
	allocs := testing.AllocsPerRun(1000, func() {
		var decOK bool
		dst, decOK = decodeReturnDocsInto(dst[:0], frame)
		if !decOK || len(dst) != 1 {
			panic("decode failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("decodeReturnDocsInto allocs = %v, want 0", allocs)
	}
}

func TestPlanCommittedDirectReturnDocSkipsPreRead(t *testing.T) {
	snapshot, _ := replicatedSQLTransactionFixture(t, true)
	if err := snapshot.attachReplicatedTableDeclarations([]ReplicatedTableDeclaration{{
		Table:       "messages",
		CreateTable: `CREATE TABLE messages (id TEXT PRIMARY KEY, score INTEGER NOT NULL, keep TEXT)`,
	}}); err != nil {
		t.Fatal(err)
	}
	planner := NewExecutor(nil, NewCatalogHolder(snapshot), Options{})
	snap := planner.catalog.Current()
	profile := planner.profileFor(ClassBatch)

	// Passing data=nil proves ZERO pre-reads are issued (2 RT -> 1 RT) for
	// delta UPDATE RETURNING, column-patch UPDATE RETURNING, and exact-PK
	// DELETE RETURNING under committed-leader mode.
	updTargets, handled, err := planner.planReplicatedSQLTransactionWithDataMode(
		t.Context(), snap, []Query{{
			SQL:   `UPDATE messages SET score = score + 5 WHERE id = 'k1' RETURNING id, score`,
			Class: ClassBatch,
		}}, profile, nil, replicatedSQLCommittedLeaderPreimage,
	)
	if err != nil || !handled || len(updTargets) != 1 ||
		!updTargets[0].NeedsReturnDocs ||
		updTargets[0].Batches[0].Mutations[0].Kind != replication.MutationJSONInt64Delta ||
		!updTargets[0].Batches[0].Mutations[0].ReturnDoc {
		t.Fatalf("delta UPDATE RETURNING plan (data=nil): handled=%v targets=%v err=%v", handled, updTargets, err)
	}
	patchTargets, handled, err := planner.planReplicatedSQLTransactionWithDataMode(
		t.Context(), snap, []Query{{
			SQL:   `UPDATE messages SET score = 99 WHERE id = 'k1' RETURNING id, score`,
			Class: ClassBatch,
		}}, profile, nil, replicatedSQLCommittedLeaderPreimage,
	)
	if err != nil || !handled || len(patchTargets) != 1 ||
		!patchTargets[0].NeedsReturnDocs ||
		!patchTargets[0].Batches[0].Mutations[0].ReturnDoc {
		t.Fatalf("column-patch UPDATE RETURNING plan (data=nil): handled=%v targets=%v err=%v", handled, patchTargets, err)
	}
	delTargets, handled, err := planner.planReplicatedSQLTransactionWithDataMode(
		t.Context(), snap, []Query{{
			SQL:   `DELETE FROM messages WHERE id = 'k1' RETURNING id, score`,
			Class: ClassBatch,
		}}, profile, nil, replicatedSQLCommittedLeaderPreimage,
	)
	if err != nil || !handled || len(delTargets) != 1 ||
		!delTargets[0].NeedsReturnDocs ||
		delTargets[0].Batches[0].Mutations[0].Kind != replication.MutationDelete ||
		!delTargets[0].Batches[0].Mutations[0].ReturnDoc {
		t.Fatalf("DELETE RETURNING plan (data=nil): handled=%v targets=%v err=%v", handled, delTargets, err)
	}
}

func TestLiveRF3ReturnDocReturningRoundTripAndSemantics(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	c := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')

	// Delta UPDATE ... RETURNING
	rows := wireRows(t, c.query(t, fmt.Sprintf(`UPDATE messages SET n = n + 5 WHERE id = '%s' RETURNING id, n`, h.leftKey)))
	if len(rows) != 1 || rows[0][1] != "15" {
		t.Fatalf("delta UPDATE RETURNING = %v, want n=15", rows)
	}
	// No-op UPDATE ... RETURNING (PG16 still returns the row!)
	rows = wireRows(t, c.query(t, fmt.Sprintf(`UPDATE messages SET n = 15 WHERE id = '%s' RETURNING id, n`, h.leftKey)))
	if len(rows) != 1 || rows[0][1] != "15" {
		t.Fatalf("no-op UPDATE RETURNING = %v, want n=15", rows)
	}
	// DELETE ... RETURNING
	rows = wireRows(t, c.query(t, fmt.Sprintf(`DELETE FROM messages WHERE id = '%s' RETURNING id, n`, h.leftKey)))
	if len(rows) != 1 || rows[0][1] != "15" {
		t.Fatalf("DELETE RETURNING = %v, want n=15", rows)
	}
	// Missing-row DELETE ... RETURNING
	rows = wireRows(t, c.query(t, fmt.Sprintf(`DELETE FROM messages WHERE id = '%s' RETURNING id, n`, h.leftKey)))
	if len(rows) != 0 {
		t.Fatalf("missing DELETE RETURNING = %v, want empty", rows)
	}
	// Missing-row UPDATE ... RETURNING
	rows = wireRows(t, c.query(t, fmt.Sprintf(`UPDATE messages SET n = n + 1 WHERE id = '%s' RETURNING id, n`, h.leftKey)))
	if len(rows) != 0 {
		t.Fatalf("missing UPDATE RETURNING = %v, want empty", rows)
	}
}
