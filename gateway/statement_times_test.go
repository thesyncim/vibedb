package gateway

import (
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/shardservice"
)

// Rows of a table whose rules read the clock carry the statement's times to
// the replicas; rows of any other table cost nothing extra.
func TestReplicatedAutocommitStampsStatementTimes(t *testing.T) {
	plan := func(t *testing.T, ddl, sql string) []replication.Mutation {
		snapshot, executor, keys := replicatedSQLSplitTransactionFixture(t, ReplicatedTableDeclaration{Table: "messages", CreateTable: ddl})
		q := Query{SQL: sql, Params: []shardservice.Param{shardservice.StringParam(keys[0]), shardservice.StringParam(keys[1])}}
		targets, handled, err := executor.planReplicatedSQLTransaction(t.Context(), snapshot, []Query{q}, executor.profileFor(ClassInteractive))
		if err != nil || !handled || len(targets) != 2 {
			t.Fatalf("targets=%d handled=%v err=%v", len(targets), handled, err)
		}
		var out []replication.Mutation
		for _, target := range targets {
			out = append(out, target.Batches[0].Mutations...)
		}
		return out
	}
	const insert = `INSERT INTO messages (id, n) VALUES (?, 1), (?, 1)`
	for _, test := range []struct {
		name, ddl, sql string
		timed          bool
	}{
		{"plain", `CREATE TABLE messages (id TEXT PRIMARY KEY, n INTEGER CHECK (n > 0))`, insert, false},
		{"clock check", `CREATE TABLE messages (id TEXT PRIMARY KEY, n INTEGER CHECK (n > 0 AND now() > '2000-01-01T00:00:00Z'::timestamptz))`, insert, true},
		{"plain conflict", `CREATE TABLE messages (id TEXT PRIMARY KEY, n INTEGER)`, insert + ` ON CONFLICT (id) DO UPDATE SET n = messages.n + 1`, false},
		{"date conflict", `CREATE TABLE messages (id TEXT PRIMARY KEY, n INTEGER, day DATE)`, insert + ` ON CONFLICT (id) DO UPDATE SET n = messages.n + 1`, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := time.Now().UnixMicro()
			for _, m := range plan(t, test.ddl, test.sql) {
				if (m.Times != nil) != test.timed {
					t.Fatalf("times = %v, want timed %v", m.Times, test.timed)
				}
				if m.Times != nil && (!m.Times.Valid() || m.Times.Submitted() < before || m.Times.Submitted() < m.Times.Statement()) {
					t.Fatalf("times %v do not follow the gateway clock", m.Times)
				}
			}
		})
	}
}

// SET col = DEFAULT is evaluated once, here, so every replica stores the same
// value.
func TestReplicatedConflictDefaultTravelsAsAValue(t *testing.T) {
	snapshot, executor, keys := replicatedSQLSplitTransactionFixture(t, ReplicatedTableDeclaration{
		Table: "messages", CreateTable: `CREATE TABLE messages (id TEXT PRIMARY KEY, n INTEGER DEFAULT 41, city TEXT)`,
	})
	q := Query{
		SQL:    `INSERT INTO messages (id, city) VALUES (?, 'a'), (?, 'a') ON CONFLICT (id) DO UPDATE SET n = DEFAULT, city = 'b'`,
		Params: []shardservice.Param{shardservice.StringParam(keys[0]), shardservice.StringParam(keys[1])},
	}
	targets, handled, err := executor.planReplicatedSQLTransaction(t.Context(), snapshot, []Query{q}, executor.profileFor(ClassInteractive))
	if err != nil || !handled {
		t.Fatalf("handled=%v err=%v", handled, err)
	}
	for _, target := range targets {
		_, program, ok := replication.OpenConflictValue(target.Batches[0].Mutations[0].Value)
		if !ok || !strings.Contains(string(program), "41") {
			t.Fatalf("program %q does not carry the default", program)
		}
	}
}
