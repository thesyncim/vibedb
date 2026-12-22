package gateway

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/sql/driver"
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

type timedIntents struct {
	*countingParticipants
	timed map[bool]int
}

func (p timedIntents) record(intents []distributedtxn.WriteIntent) {
	for _, w := range intents {
		p.timed[w.Times != nil]++
	}
}

func (p timedIntents) CommitSingleGroup(ctx context.Context, groupID, txnID uint64, readTS, commitTS hlc.Timestamp, readKeys [][]byte, intents []distributedtxn.WriteIntent) error {
	p.record(intents)
	return p.countingParticipants.CommitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, intents)
}

func (p timedIntents) CommitSingleGroupSpans(ctx context.Context, groupID, txnID uint64, readTS, commitTS hlc.Timestamp, readKeys [][]byte, spans distributedtxn.ReadSpanSet, intents []distributedtxn.WriteIntent) error {
	p.record(intents)
	return p.countingParticipants.CommitSingleGroupSpans(ctx, groupID, txnID, readTS, commitTS, readKeys, spans, intents)
}

func (p timedIntents) StageIntents(ctx context.Context, groupID, txnID uint64, readTS, commitTS hlc.Timestamp, intents []distributedtxn.WriteIntent) error {
	p.record(intents)
	return p.countingParticipants.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents)
}

// The table access writer stamps rows whether or not a Get worked out their
// shard first.
func TestClusterTableAccessStampsStatementTimes(t *testing.T) {
	ctx := t.Context()
	for check, want := range map[string]bool{"n >= 0": false, "now() > '2000-01-01T00:00:00Z'::timestamptz": true} {
		exec, snap := buildFKTestSnapshot(t, []struct {
			name string
			ddl  string
		}{{"items", `CREATE TABLE items (id TEXT PRIMARY KEY, n INTEGER CHECK (` + check + `))`}}, false)
		parts := timedIntents{&countingParticipants{ShardParticipantAdapter: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())}, map[bool]int{}}
		coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
			Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
			Participants: parts, Isolation: distributedtxn.IsolationSerializable,
		})
		if err != nil {
			t.Fatal(err)
		}
		s, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, new(DistributedTxWorkspace))
		if err != nil {
			t.Fatal(err)
		}
		table, err := newClusterTable(s, snap, "items")
		if err != nil {
			t.Fatal(err)
		}
		keys := [][]byte{itemKey(1), itemKey(2)}
		if err := table.Get(ctx, keys, new(tableaccess.RowBatch), make([]bool, len(keys))); err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 3; i++ { // the third row was not looked up
			if err := insertRow(ctx, table, itemKey(i), itemDoc(i)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if parts.timed[want] != 3 || parts.timed[!want] != 0 {
			t.Errorf("CHECK (%s): timed rows = %v, want 3 with times=%v", check, parts.timed, want)
		}
	}
}
