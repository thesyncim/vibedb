package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
)

const (
	readPolicyPointSQL   = `SELECT id FROM messages WHERE id = 'a'`
	readPolicyScatterSQL = `SELECT id FROM messages ORDER BY id DESC LIMIT 1`
)

// readPolicyWrites is the write and DDL side of a PostgreSQLBackend under
// test. A statement listed in generalize is refused as a direct write, which
// sends it down the read-then-write path whose internal reads are under test.
type readPolicyWrites struct {
	mu         sync.Mutex
	generalize map[string]bool
	writes     []string
	ddl        []string
}

func (w *readPolicyWrites) write(_ context.Context, _ serviceauthz.Authority, q Query) (*Result, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.generalize[q.SQL] {
		return nil, ErrReplicatedSQLTransactionUnsupported
	}
	w.writes = append(w.writes, q.SQL)
	return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
}

func (w *readPolicyWrites) schema(_ context.Context, _ serviceauthz.Authority, sql string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.ddl = append(w.ddl, sql)
	return nil
}

func newReadPolicyPGServer(t *testing.T, profiles map[OperationClass]Profile) (*pgwire.Server, *Executor, *followerReadTestTransport, *readPolicyWrites) {
	t.Helper()
	executor, _, client := newTwoGroupFollowerReadExecutor(t, profiles)
	client.value = `{"id":"a"}`
	writes := &readPolicyWrites{generalize: map[string]bool{}}
	authority := serviceauthz.Authority{Node: [16]byte{0x71}, Generation: 1}
	server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: writes.write,
		DDL:   writes.schema,
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server, executor, client, writes
}

// readPolicyLegs is what the transport saw since the last take.
type readPolicyLegs struct {
	barriers int
	groups   int
	queries  []followerReadQuery
}

func takeReadPolicyLegs(client *followerReadTestTransport) readPolicyLegs {
	client.mu.Lock()
	defer client.mu.Unlock()
	groups := map[raftmember.GroupKey]bool{}
	for _, group := range client.barrierGroups {
		groups[group] = true
	}
	legs := readPolicyLegs{barriers: len(client.barriers), groups: len(groups), queries: client.queries}
	client.barriers, client.barrierGroups, client.queries = nil, nil, nil
	return legs
}

func expectFollowerLegs(t *testing.T, client *followerReadTestTransport, what string, targets int) {
	t.Helper()
	legs := takeReadPolicyLegs(client)
	if legs.barriers != targets || legs.groups != targets || len(legs.queries) != targets {
		t.Fatalf("%s: barriers=%d groups=%d queries=%+v, want one barrier and one follower leg per %d groups",
			what, legs.barriers, legs.groups, legs.queries, targets)
	}
	for _, leg := range legs.queries {
		if leg.policy != shardservice.ReadFollower || leg.floor != client.floor || leg.member == client.leader {
			t.Fatalf("%s: leg=%+v, want a follower leg at the barrier floor", what, leg)
		}
	}
}

// expectStrongLegs asserts that every request reached the leader as
// ReadStrong with no barrier. reads is the minimum number of data reads.
func expectStrongLegs(t *testing.T, client *followerReadTestTransport, what string, reads int) {
	t.Helper()
	legs := takeReadPolicyLegs(client)
	if legs.barriers != 0 || len(legs.queries) < reads {
		t.Fatalf("%s: barriers=%d queries=%+v, want at least %d strong leader reads and no barrier",
			what, legs.barriers, legs.queries, reads)
	}
	for _, leg := range legs.queries {
		if leg.policy != shardservice.ReadStrong || leg.floor != 0 || leg.member != client.leader {
			t.Fatalf("%s: leg=%+v, want a strong leader read", what, leg)
		}
	}
}

func readPolicyCommand(t *testing.T, session sqlDiagnosticWireSession, sql string) map[byte][][]byte {
	t.Helper()
	messages := session.query(t, sql)
	if len(messages['E']) != 0 {
		t.Fatalf("%s: %v", sql, sqlDiagnosticErrorFields(t, messages))
	}
	return messages
}

func readPolicyRows(t *testing.T, session sqlDiagnosticWireSession, sql string) []string {
	t.Helper()
	return diagnosticWireRows(t, readPolicyCommand(t, session, sql))
}

// readPolicyExecute binds and executes the named statement in its own
// Sync-delimited extended batch.
func readPolicyExecute(t *testing.T, session sqlDiagnosticWireSession, statement string) []string {
	t.Helper()
	bind := typedProtocolCString(nil, "")
	bind = typedProtocolCString(bind, statement)
	bind = binary.BigEndian.AppendUint16(bind, 0)
	bind = binary.BigEndian.AppendUint16(bind, 0)
	bind = binary.BigEndian.AppendUint16(bind, 0)
	execute := binary.BigEndian.AppendUint32(typedProtocolCString(nil, ""), 0)
	typedProtocolPipeline(session.conn,
		typedProtocolFrame('B', bind),
		typedProtocolFrame('E', execute),
		typedProtocolFrame('S', nil),
	)
	return diagnosticWireRows(t, sqlDiagnosticProtocolMessages(t, session.conn, session.reader))
}

func readPolicyParse(t *testing.T, session sqlDiagnosticWireSession, statement, sql string) {
	t.Helper()
	parse := typedProtocolCString(nil, statement)
	parse = typedProtocolCString(parse, sql)
	parse = binary.BigEndian.AppendUint16(parse, 0)
	typedProtocolPipeline(session.conn, typedProtocolFrame('P', parse), typedProtocolFrame('S', nil))
	if messages := sqlDiagnosticProtocolMessages(t, session.conn, session.reader); len(messages['E']) != 0 {
		t.Fatalf("Parse %s: %v", sql, sqlDiagnosticErrorFields(t, messages))
	}
}

func TestPostgreSQLReadPolicyFollowerServesSelectsThroughBarrier(t *testing.T) {
	server, executor, client, _ := newReadPolicyPGServer(t, DefaultProfiles())
	session := openSQLDiagnosticWireSession(t, server)
	takeReadPolicyLegs(client)

	strong := map[string][]string{}
	for sql, targets := range map[string]int{readPolicyPointSQL: 1, readPolicyScatterSQL: 2} {
		strong[sql] = readPolicyRows(t, session, sql)
		expectStrongLegs(t, client, "strong "+sql, targets)
	}
	readPolicyCommand(t, session, `SET vibedb.read_policy = 'follower'`)
	for sql, targets := range map[string]int{readPolicyPointSQL: 1, readPolicyScatterSQL: 2} {
		// The second run hits the session's cached simple preparation, which
		// must not have memoized the policy it was first prepared under.
		for range 2 {
			if got := readPolicyRows(t, session, sql); !equalStrings(got, strong[sql]) || len(got) != 1 {
				t.Fatalf("follower %s rows=%v, strong rows=%v", sql, got, strong[sql])
			}
			expectFollowerLegs(t, client, "follower "+sql, targets)
		}
	}

	// A lagging or unreachable follower falls back to the leader through the
	// direct result target pgwire reads into, with the same rows.
	for _, mode := range []followerLegMode{followerBehind, followerUnreachable} {
		client.mu.Lock()
		client.mode = mode
		client.mu.Unlock()
		if got := readPolicyRows(t, session, readPolicyPointSQL); !equalStrings(got, strong[readPolicyPointSQL]) {
			t.Fatalf("fallback mode %d rows=%v, strong rows=%v", mode, got, strong[readPolicyPointSQL])
		}
		legs := takeReadPolicyLegs(client)
		if legs.barriers != 1 || len(legs.queries) != 2 || legs.queries[0].policy != shardservice.ReadFollower ||
			legs.queries[1].policy != shardservice.ReadStrong || legs.queries[1].member != client.leader {
			t.Fatalf("fallback mode %d: barriers=%d queries=%+v, want a follower leg then a strong leader read",
				mode, legs.barriers, legs.queries)
		}
	}
	client.mu.Lock()
	client.mode = followerServes
	client.mu.Unlock()

	// A locking SELECT is not provably read-only, so it stays on the leader.
	readPolicyRows(t, session, readPolicyScatterSQL+` FOR UPDATE`)
	expectStrongLegs(t, client, "SELECT ... FOR UPDATE", 2)

	// An explicit block reads strong, and the policy returns when it ends.
	for _, end := range []string{"COMMIT", "ROLLBACK"} {
		readPolicyCommand(t, session, `BEGIN`)
		expectStrongLegs(t, client, "BEGIN", 0)
		readPolicyRows(t, session, readPolicyScatterSQL)
		expectStrongLegs(t, client, "SELECT inside BEGIN", 2)
		readPolicyCommand(t, session, end)
		readPolicyRows(t, session, readPolicyPointSQL)
		expectFollowerLegs(t, client, "SELECT after "+end, 1)
	}

	readPolicyCommand(t, session, `RESET vibedb.read_policy`)
	readPolicyRows(t, session, readPolicyScatterSQL)
	expectStrongLegs(t, client, "after RESET", 2)

	if policy := executor.profileFor(ClassBatch).ReadPolicy; policy != shardservice.ReadStrong {
		t.Fatalf("shared ClassBatch profile became %s", policy)
	}
}

func TestPostgreSQLReadPolicyPreparedStatementFollowsSession(t *testing.T) {
	server, _, client, _ := newReadPolicyPGServer(t, DefaultProfiles())
	session := openSQLDiagnosticWireSession(t, server)
	readPolicyParse(t, session, "scatter", readPolicyScatterSQL)
	takeReadPolicyLegs(client)

	before := readPolicyExecute(t, session, "scatter")
	expectStrongLegs(t, client, "prepared before SET", 2)
	readPolicyCommand(t, session, `SET vibedb.read_policy = 'follower'`)
	// The extended Execute runs inside pgwire's implicit transaction, which is
	// not an explicit block: it still takes the follower path.
	if got := readPolicyExecute(t, session, "scatter"); !equalStrings(got, before) {
		t.Fatalf("prepared follower rows=%v, strong rows=%v", got, before)
	}
	expectFollowerLegs(t, client, "prepared after SET", 2)
	readPolicyCommand(t, session, `RESET vibedb.read_policy`)
	readPolicyExecute(t, session, "scatter")
	expectStrongLegs(t, client, "same prepared statement after RESET", 2)

	readPolicyCommand(t, session, `SET vibedb.read_policy = 'follower'`)
	readPolicyExecute(t, session, "scatter")
	expectFollowerLegs(t, client, "prepared after the second SET", 2)
	readPolicyCommand(t, session, `DISCARD ALL`)
	readPolicyParse(t, session, "scatter", readPolicyScatterSQL)
	readPolicyExecute(t, session, "scatter")
	expectStrongLegs(t, client, "prepared after DISCARD ALL", 2)
}

func TestPostgreSQLReadPolicyIsPerSession(t *testing.T) {
	server, executor, client, _ := newReadPolicyPGServer(t, DefaultProfiles())
	follower := openSQLDiagnosticWireSession(t, server)
	strong := openSQLDiagnosticWireSession(t, server)
	readPolicyCommand(t, follower, `SET vibedb.read_policy = 'follower'`)
	takeReadPolicyLegs(client)
	for range 2 {
		readPolicyRows(t, strong, readPolicyScatterSQL)
		expectStrongLegs(t, client, "the other session", 2)
		readPolicyRows(t, follower, readPolicyScatterSQL)
		expectFollowerLegs(t, client, "the follower session", 2)
	}
	if rows := readPolicyRows(t, strong, `SHOW vibedb.read_policy`); !equalStrings(rows, []string{"strong"}) {
		t.Fatalf("other session SHOW = %v", rows)
	}
	if policy := executor.profileFor(ClassBatch).ReadPolicy; policy != shardservice.ReadStrong {
		t.Fatalf("shared ClassBatch profile became %s", policy)
	}
}

func TestPostgreSQLReadPolicyFollowerKeepsWritesOnTheLeader(t *testing.T) {
	for name, profiles := range map[string]map[OperationClass]Profile{
		"default-profiles": DefaultProfiles(),
		// Even a Go-API follower profile does not move a write's own reads.
		"follower-profiles": followerProfiles(),
	} {
		t.Run(name, func(t *testing.T) {
			server, _, client, writes := newReadPolicyPGServer(t, profiles)
			session := openSQLDiagnosticWireSession(t, server)
			readPolicyCommand(t, session, `SET vibedb.read_policy = 'follower'`)
			takeReadPolicyLegs(client)
			for _, test := range []struct {
				sql   string
				reads int
				ddl   bool
			}{
				{sql: `INSERT INTO messages VALUES ('{"id":"b"}')`},
				{sql: `UPDATE messages SET body = 'x' WHERE id = 'a'`},
				{sql: `DELETE FROM messages WHERE id = 'a'`},
				// The read-then-write rewrites read the matched rows or the
				// source through the Executor on the write's behalf.
				{sql: `UPDATE messages SET body = 'x' WHERE body = 'y'`, reads: 2},
				{sql: `DELETE FROM messages WHERE body = 'y'`, reads: 2},
				{sql: `INSERT INTO messages SELECT id FROM messages`, reads: 2},
				{sql: `CREATE TABLE copies AS SELECT id FROM messages`, reads: 2, ddl: true},
				{sql: `CREATE TABLE other (id TEXT PRIMARY KEY)`, ddl: true},
			} {
				if test.reads != 0 && !test.ddl {
					writes.mu.Lock()
					writes.generalize[test.sql] = true
					writes.mu.Unlock()
				}
				readPolicyCommand(t, session, test.sql)
				expectStrongLegs(t, client, test.sql, test.reads)
				writes.mu.Lock()
				wrote, schema := len(writes.writes), len(writes.ddl)
				writes.writes, writes.ddl = nil, nil
				writes.mu.Unlock()
				if (test.ddl && schema != 1) || (!test.ddl && wrote == 0) {
					t.Fatalf("%s: writes=%d ddl=%d", test.sql, wrote, schema)
				}
			}
			// The session's reads still take the follower path afterwards.
			readPolicyRows(t, session, readPolicyPointSQL)
			expectFollowerLegs(t, client, "SELECT after writes", 1)
		})
	}
}

func TestPostgreSQLReadPolicyRefusesUnservableFollower(t *testing.T) {
	// A single-copy transport has no barrier: every follower read would fail.
	executor, _ := newSQLRF3TestExecutor(t)
	executor.client = &encodingShardTransport{}
	authority := serviceauthz.Authority{Node: [16]byte{1}, Generation: 1}
	backend := &PostgreSQLBackend{Executor: executor, Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
		return authority, nil
	}}
	server, err := pgwire.NewServerWithBackend(backend, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	session := openSQLDiagnosticWireSession(t, server)
	fields := sqlDiagnosticErrorFields(t, session.query(t, `SET vibedb.read_policy = 'follower'`))
	if fields['C'] != "0A000" || !strings.Contains(fields['M'], "RF3") {
		t.Fatalf("single-copy follower SET = %v, want 0A000", fields)
	}
	if rows := readPolicyRows(t, session, `SHOW vibedb.read_policy`); !equalStrings(rows, []string{"strong"}) {
		t.Fatalf("SHOW after refusal = %v", rows)
	}

	// A backend whose every read runs in a distributed transaction snapshot
	// would never consult the profile, so follower would be silently ignored.
	executor, _ = newSQLRF3TestExecutor(t)
	backend = &PostgreSQLBackend{Executor: executor, Authorize: backend.Authorize,
		DistributedTxn: &distributedtxn.InteractiveCoordinator{}}
	raw, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	setter := raw.(pgwire.BackendSessionReadPolicySetter)
	if err := setter.SetReadPolicy(pgwire.ReadPolicyFollower); !errors.Is(err, ErrReadPolicyUnsupported) {
		t.Fatalf("distributed-snapshot follower = %v, want ErrReadPolicyUnsupported", err)
	}
	if err := setter.SetReadPolicy(pgwire.ReadPolicyStrong); err != nil {
		t.Fatal(err)
	}
	if err := setter.SetReadPolicy(pgwire.ReadPolicy(9)); !errors.Is(err, ErrReadPolicyUnsupported) {
		t.Fatalf("unknown policy = %v", err)
	}
}
