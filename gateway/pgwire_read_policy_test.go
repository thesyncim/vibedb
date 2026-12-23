package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/orderedkey"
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
// test. A statement listed in generalize is refused as a direct write: UPDATE
// and DELETE then run in their own transaction, INSERT ... SELECT reads its
// source first. The reads either makes are under test.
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

// transactionLegs are transaction participants whose scans are the shard
// requests a real gateway sends. Rows and commits stay in memory.
type transactionLegs struct {
	*countingParticipants
	shards *ReplicatedShardParticipantStore
}

func (p transactionLegs) ScanKeyPageInto(ctx context.Context, groupID uint64, prefix, after []byte, limit int, _ *distributedtxn.ScanScratch) ([][]byte, []byte, error) {
	return p.shards.ScanKeyPage(ctx, groupID, prefix, after, limit)
}

func newTransactionLegs(t *testing.T, executor *Executor, client *followerReadTestTransport) *distributedtxn.InteractiveCoordinator {
	t.Helper()
	native, err := NewReplicatedExecutor(client, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	authority := serviceauthz.Authority{Node: [16]byte{0x71}, Generation: 1}
	shards, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog: executor.catalog, Executor: native, Authority: authority, RecoveryAuthority: authority,
		Tenant: []byte("read-policy"),
	})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: transactionLegs{
			countingParticipants: &countingParticipants{ShardParticipantAdapter: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())},
			shards:               shards,
		},
		Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	return coord
}

func messageKey(t *testing.T, id string) []byte {
	t.Helper()
	key, ok := orderedkey.AppendStringString(nil, id, orderedkey.Ascending)
	if !ok {
		t.Fatal("key")
	}
	return EncodeDistributedOrderedKey("messages", key)
}

// putMessage commits row id with body to every group: the fake transport lists
// the same id in each.
func putMessage(t *testing.T, coord *distributedtxn.InteractiveCoordinator, client *followerReadTestTransport, id, body string) {
	t.Helper()
	tx, err := coord.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	doc := fmt.Appendf(nil, `{"body":%q,"id":%q}`, body, id)
	for _, route := range client.routes {
		if err := tx.Put(t.Context(), DistributedShardGroupID(route.Distribution, route.Shard), messageKey(t, id), doc); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// messageRows returns row id as each group that still has it stores it.
func messageRows(t *testing.T, coord *distributedtxn.InteractiveCoordinator, client *followerReadTestTransport, id string) []string {
	t.Helper()
	tx, err := coord.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context())
	var rows []string
	for _, route := range client.routes {
		doc, found, err := tx.Read(t.Context(), DistributedShardGroupID(route.Distribution, route.Shard), messageKey(t, id))
		if err != nil {
			t.Fatal(err)
		}
		if found {
			rows = append(rows, string(doc))
		}
	}
	return rows
}

func newReadPolicyPGServer(t *testing.T, profiles map[OperationClass]Profile) (*pgwire.Server, *Executor, *followerReadTestTransport, *readPolicyWrites) {
	t.Helper()
	executor, _, client := newTwoGroupFollowerReadExecutor(t, profiles)
	client.value = `{"id":"a"}`
	writes := &readPolicyWrites{generalize: map[string]bool{}}
	return newReadPolicyBackendServer(t, executor, writes, nil), executor, client, writes
}

func newReadPolicyBackendServer(t *testing.T, executor *Executor, writes *readPolicyWrites, coord *distributedtxn.InteractiveCoordinator) *pgwire.Server {
	t.Helper()
	authority := serviceauthz.Authority{Node: [16]byte{0x71}, Generation: 1}
	server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write:          writes.write,
		DDL:            writes.schema,
		DistributedTxn: coord,
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server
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

// expectLockingReadStrongLeader checks that a locking SELECT always routes
// ReadStrong to the shard leader even when the session uses follower or stale reads.
func expectLockingReadStrongLeader(t *testing.T, session sqlDiagnosticWireSession, client *followerReadTestTransport, sql string, targets int) {
	t.Helper()
	got := readPolicyRows(t, session, sql)
	if len(got) != 1 {
		t.Fatalf("%s: rows=%v, want 1 row", sql, got)
	}
	expectStrongLegs(t, client, "locking "+sql, targets)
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

	// A locking SELECT always routes ReadStrong to the shard leader even under
	// follower or stale read policies.
	expectLockingReadStrongLeader(t, session, client, readPolicyScatterSQL+` FOR UPDATE`, 2)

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

// TestPostgreSQLReplicaReadWithoutLeaderSQLState pins what a replica read
// surfaces while its group has no reachable leader: a stale read whose cut no
// replica has closed and a follower read (both need a leader barrier) fail
// with the retryable 40001 naming the no-reachable-leader error, never with
// read-cut-not-closed.
func TestPostgreSQLReplicaReadWithoutLeaderSQLState(t *testing.T) {
	for _, policy := range []string{"stale", "follower"} {
		t.Run(policy, func(t *testing.T) {
			server, _, client, _ := newReadPolicyPGServer(t, DefaultProfiles())
			session := openSQLDiagnosticWireSession(t, server)
			readPolicyCommand(t, session, `SET vibedb.read_policy = '`+policy+`'`)
			client.mu.Lock()
			client.leader, client.staleNotClosed = 0, true
			client.mu.Unlock()
			fields := sqlDiagnosticErrorFields(t, session.query(t, readPolicyPointSQL))
			if fields['C'] != "40001" || !strings.Contains(fields['M'], ErrReplicatedLeader.Error()) ||
				strings.Contains(fields['M'], shardservice.ErrReadCutNotClosed.Error()) {
				t.Fatalf("leaderless %s read error fields=%q", policy, fields)
			}
		})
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

func TestPostgreSQLReadPolicyKeepsWritesOnTheLeader(t *testing.T) {
	for _, policy := range []string{"follower", "stale"} {
		for name, profiles := range map[string]map[OperationClass]Profile{
			"default-profiles": DefaultProfiles(),
			// Even a Go-API follower profile does not move a write's own reads.
			"follower-profiles": followerProfiles(),
		} {
			t.Run(policy+"/"+name, func(t *testing.T) {
				testReadPolicyKeepsWritesOnTheLeader(t, policy, profiles)
			})
		}
	}
}

func testReadPolicyKeepsWritesOnTheLeader(t *testing.T, policy string, profiles map[OperationClass]Profile) {
	executor, _, client := newTwoGroupFollowerReadExecutor(t, profiles)
	client.value = `"a"`
	writes := &readPolicyWrites{generalize: map[string]bool{}}
	coord := newTransactionLegs(t, executor, client)
	server := newReadPolicyBackendServer(t, executor, writes, coord)
	wall := fixStaleReadClock(executor)
	session := openSQLDiagnosticWireSession(t, server)
	readPolicyCommand(t, session, `SET vibedb.read_policy = '`+policy+`'`)
	takeReadPolicyLegs(client)
	for _, test := range []struct {
		sql   string
		reads int
		ddl   bool
		// left is what a write in its own transaction leaves of row a in
		// each group.
		left []string
		tx   bool
	}{
		{sql: `INSERT INTO messages VALUES ('{"id":"b"}')`},
		{sql: `UPDATE messages SET body = 'x' WHERE id = 'a'`},
		{sql: `DELETE FROM messages WHERE id = 'a'`},
		// Writes by another condition than the key and INSERT ... SELECT read
		// their source rows in their own transaction.
		{sql: `UPDATE messages SET body = 'x' WHERE body = 'y'`, reads: 2, tx: true,
			left: []string{`{"body":"x","id":"a"}`, `{"body":"x","id":"a"}`}},
		{sql: `DELETE FROM messages WHERE body = 'y'`, reads: 2, tx: true},
		{sql: `INSERT INTO messages (id) SELECT id FROM messages ON CONFLICT (id) DO NOTHING`, reads: 2, tx: true,
			left: []string{`{"body":"y","id":"a"}`, `{"body":"y","id":"a"}`}},
		{sql: `CREATE TABLE copies AS SELECT id FROM messages`, reads: 2, ddl: true},
		{sql: `CREATE TABLE other (id TEXT PRIMARY KEY)`, ddl: true},
	} {
		if test.reads != 0 && !test.ddl {
			writes.mu.Lock()
			writes.generalize[test.sql] = true
			writes.mu.Unlock()
		}
		if test.tx {
			putMessage(t, coord, client, "a", "y")
		}
		readPolicyCommand(t, session, test.sql)
		expectStrongLegs(t, client, test.sql, test.reads)
		writes.mu.Lock()
		wrote, schema := len(writes.writes), len(writes.ddl)
		writes.writes, writes.ddl = nil, nil
		writes.mu.Unlock()
		if test.tx {
			if rows := messageRows(t, coord, client, "a"); !equalStrings(rows, test.left) {
				t.Fatalf("%s: rows=%q, want %q", test.sql, rows, test.left)
			}
			continue
		}
		if (test.ddl && schema != 1) || (!test.ddl && wrote == 0) {
			t.Fatalf("%s: writes=%d ddl=%d", test.sql, wrote, schema)
		}
	}
	// The session's reads still take the policy's path afterwards.
	readPolicyRows(t, session, readPolicyPointSQL)
	if policy == "stale" {
		expectStaleLegs(t, client, "SELECT after writes", 1, wall.cut(pgwire.DefaultReadStaleness))
	} else {
		expectFollowerLegs(t, client, "SELECT after writes", 1)
	}
}

// staleReadWall is a fixed physical clock behind an Executor's HLC, so the
// cut a ReadStale read mints is exactly wall - staleness.
type staleReadWall struct{ nanos atomic.Int64 }

func fixStaleReadClock(executor *Executor) *staleReadWall {
	wall := &staleReadWall{}
	wall.nanos.Store(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	executor.clock.Store(hlc.NewClock(wall.nanos.Load, hlc.DefaultMaxOffset))
	return wall
}

// advance moves the wall forward, so a cut that was memoized rather than
// minted per execution is caught.
func (w *staleReadWall) advance() { w.nanos.Add(int64(time.Second)) }

func (w *staleReadWall) cut(staleness time.Duration) hlc.Timestamp {
	return hlc.Timestamp{WallTime: w.nanos.Load() - int64(staleness)}
}

// expectStaleLegs asserts one closed-timestamp follower leg per target, each
// carrying cut, with no barrier.
func expectStaleLegs(t *testing.T, client *followerReadTestTransport, what string, targets int, cut hlc.Timestamp) {
	t.Helper()
	legs := takeReadPolicyLegs(client)
	if legs.barriers != 0 || len(legs.queries) != targets {
		t.Fatalf("%s: barriers=%d queries=%+v, want %d stale follower legs and no barrier",
			what, legs.barriers, legs.queries, targets)
	}
	for _, leg := range legs.queries {
		if leg.policy != shardservice.ReadStale || leg.cut != cut || leg.floor != 0 || leg.member == client.leader {
			t.Fatalf("%s: leg=%+v, want a stale follower leg at cut %v", what, leg, cut)
		}
	}
}

func TestPostgreSQLReadPolicyStaleMintsTheSessionCut(t *testing.T) {
	if pgwire.DefaultReadStaleness != DefaultReadStaleness {
		t.Fatalf("pgwire.DefaultReadStaleness = %v, gateway DefaultReadStaleness = %v",
			pgwire.DefaultReadStaleness, DefaultReadStaleness)
	}
	server, executor, client, _ := newReadPolicyPGServer(t, DefaultProfiles())
	wall := fixStaleReadClock(executor)
	session := openSQLDiagnosticWireSession(t, server)
	if rows := readPolicyRows(t, session, `SHOW vibedb.read_staleness`); !equalStrings(rows, []string{"3s"}) {
		t.Fatalf("fresh SHOW vibedb.read_staleness = %v", rows)
	}
	takeReadPolicyLegs(client)
	targets := map[string]int{readPolicyPointSQL: 1, readPolicyScatterSQL: 2}
	strong := map[string][]string{}
	for sql, n := range targets {
		strong[sql] = readPolicyRows(t, session, sql)
		expectStrongLegs(t, client, "strong "+sql, n)
	}

	readPolicyCommand(t, session, `SET vibedb.read_policy = 'stale'`)
	for _, step := range []struct {
		set       string
		staleness time.Duration
	}{
		{"", DefaultReadStaleness},
		{`SET vibedb.read_staleness = '10s'`, 10 * time.Second},
		{`SET vibedb.read_staleness = 5000`, 5 * time.Second},
		{`SET vibedb.read_staleness = '1min'`, time.Minute},
		{`RESET vibedb.read_staleness`, DefaultReadStaleness},
	} {
		if step.set != "" {
			readPolicyCommand(t, session, step.set)
		}
		for sql, n := range targets {
			// The second run hits the cached simple preparation, which must
			// neither memoize the policy nor the cut it routed with.
			for range 2 {
				wall.advance()
				if got := readPolicyRows(t, session, sql); !equalStrings(got, strong[sql]) || len(got) != 1 {
					t.Fatalf("stale %s rows=%v, strong rows=%v", sql, got, strong[sql])
				}
				expectStaleLegs(t, client, fmt.Sprintf("stale %s at %v", sql, step.staleness), n, wall.cut(step.staleness))
			}
		}
	}

	// A cut no replica has closed falls back to the leader barrier and a
	// follower leg at its floor: the same rows, and no error.
	client.mu.Lock()
	client.staleNotClosed = true
	client.mu.Unlock()
	for sql, n := range targets {
		wall.advance()
		if got := readPolicyRows(t, session, sql); !equalStrings(got, strong[sql]) {
			t.Fatalf("not-closed %s rows=%v, strong rows=%v", sql, got, strong[sql])
		}
		legs := takeReadPolicyLegs(client)
		if legs.barriers != n || legs.groups != n {
			t.Fatalf("not-closed %s: barriers=%d groups=%d, want one barrier per %d groups", sql, legs.barriers, legs.groups, n)
		}
		served := 0
		for _, leg := range legs.queries {
			switch {
			case leg.policy == shardservice.ReadStale && leg.cut == wall.cut(DefaultReadStaleness):
			case leg.policy == shardservice.ReadFollower && leg.floor == client.floor && leg.member != client.leader:
				served++
			default:
				t.Fatalf("not-closed %s: leg=%+v, want stale legs at the cut then a follower leg", sql, leg)
			}
		}
		if served != n {
			t.Fatalf("not-closed %s: queries=%+v, want one follower leg per group", sql, legs.queries)
		}
	}
	client.mu.Lock()
	client.staleNotClosed = false
	client.mu.Unlock()

	// A locking SELECT always routes ReadStrong to the shard leader even under
	// follower or stale read policies.
	expectLockingReadStrongLeader(t, session, client, readPolicyScatterSQL+` FOR UPDATE`, 2)

	// An explicit block reads strong, and the policy returns when it ends.
	readPolicyCommand(t, session, `SET vibedb.read_staleness = '10s'`)
	for _, end := range []string{"COMMIT", "ROLLBACK"} {
		readPolicyCommand(t, session, `BEGIN`)
		readPolicyRows(t, session, readPolicyScatterSQL)
		readPolicyRows(t, session, readPolicyPointSQL)
		expectStrongLegs(t, client, "SELECT inside BEGIN", 3)
		readPolicyCommand(t, session, end)
		wall.advance()
		readPolicyRows(t, session, readPolicyPointSQL)
		expectStaleLegs(t, client, "SELECT after "+end, 1, wall.cut(10*time.Second))
	}

	readPolicyCommand(t, session, `RESET vibedb.read_policy`)
	readPolicyRows(t, session, readPolicyScatterSQL)
	expectStrongLegs(t, client, "after RESET", 2)

	if shared := executor.profileFor(ClassBatch); shared.ReadPolicy != shardservice.ReadStrong || shared.Staleness != DefaultReadStaleness {
		t.Fatalf("shared ClassBatch profile became %s/%v", shared.ReadPolicy, shared.Staleness)
	}
}

func TestPostgreSQLReadPolicyStalePreparedStatementFollowsSession(t *testing.T) {
	server, executor, client, _ := newReadPolicyPGServer(t, DefaultProfiles())
	wall := fixStaleReadClock(executor)
	session := openSQLDiagnosticWireSession(t, server)
	readPolicyParse(t, session, "scatter", readPolicyScatterSQL)
	takeReadPolicyLegs(client)

	before := readPolicyExecute(t, session, "scatter")
	expectStrongLegs(t, client, "prepared before SET", 2)
	readPolicyCommand(t, session, `SET vibedb.read_policy = 'stale'`)
	for _, step := range []struct {
		set       string
		staleness time.Duration
	}{
		{"", DefaultReadStaleness},
		{`SET vibedb.read_staleness = '10s'`, 10 * time.Second},
		{`RESET vibedb.read_staleness`, DefaultReadStaleness},
	} {
		if step.set != "" {
			readPolicyCommand(t, session, step.set)
		}
		wall.advance()
		if got := readPolicyExecute(t, session, "scatter"); !equalStrings(got, before) {
			t.Fatalf("prepared stale rows=%v, strong rows=%v", got, before)
		}
		expectStaleLegs(t, client, fmt.Sprintf("prepared at %v", step.staleness), 2, wall.cut(step.staleness))
	}
	readPolicyCommand(t, session, `RESET vibedb.read_policy`)
	readPolicyExecute(t, session, "scatter")
	expectStrongLegs(t, client, "same prepared statement after RESET", 2)

	readPolicyCommand(t, session, `SET vibedb.read_policy = 'stale'`)
	readPolicyCommand(t, session, `SET vibedb.read_staleness = '10s'`)
	readPolicyCommand(t, session, `DISCARD ALL`)
	if rows := readPolicyRows(t, session, `SHOW vibedb.read_staleness`); !equalStrings(rows, []string{"3s"}) {
		t.Fatalf("SHOW vibedb.read_staleness after DISCARD ALL = %v", rows)
	}
	readPolicyParse(t, session, "scatter", readPolicyScatterSQL)
	readPolicyExecute(t, session, "scatter")
	expectStrongLegs(t, client, "prepared after DISCARD ALL", 2)
}

func TestPostgreSQLReadPolicyStaleIsPerSession(t *testing.T) {
	server, executor, client, _ := newReadPolicyPGServer(t, DefaultProfiles())
	wall := fixStaleReadClock(executor)
	stale := openSQLDiagnosticWireSession(t, server)
	staleDefault := openSQLDiagnosticWireSession(t, server)
	strong := openSQLDiagnosticWireSession(t, server)
	readPolicyCommand(t, stale, `SET vibedb.read_policy = 'stale'`)
	readPolicyCommand(t, stale, `SET vibedb.read_staleness = '10s'`)
	readPolicyCommand(t, staleDefault, `SET vibedb.read_policy = 'stale'`)
	takeReadPolicyLegs(client)
	for range 2 {
		wall.advance()
		readPolicyRows(t, strong, readPolicyScatterSQL)
		expectStrongLegs(t, client, "the strong session", 2)
		readPolicyRows(t, stale, readPolicyScatterSQL)
		expectStaleLegs(t, client, "the 10s session", 2, wall.cut(10*time.Second))
		readPolicyRows(t, staleDefault, readPolicyScatterSQL)
		expectStaleLegs(t, client, "the default-bound session", 2, wall.cut(DefaultReadStaleness))
	}
	if rows := readPolicyRows(t, staleDefault, `SHOW vibedb.read_staleness`); !equalStrings(rows, []string{"3s"}) {
		t.Fatalf("other session SHOW = %v", rows)
	}
	if shared := executor.profileFor(ClassBatch); shared.ReadPolicy != shardservice.ReadStrong || shared.Staleness != DefaultReadStaleness {
		t.Fatalf("shared ClassBatch profile became %s/%v", shared.ReadPolicy, shared.Staleness)
	}
}

func TestPostgreSQLReadStalenessRefusesUnservableBound(t *testing.T) {
	server, _, _, _ := newReadPolicyPGServer(t, DefaultProfiles())
	session := openSQLDiagnosticWireSession(t, server)
	readPolicyCommand(t, session, `SET vibedb.read_staleness = '5s'`)
	for _, value := range []string{`'699ms'`, `'100ms'`, `1`, `0`, `'-1s'`, `'soon'`} {
		fields := sqlDiagnosticErrorFields(t, session.query(t, `SET vibedb.read_staleness = `+value))
		if fields['C'] != "22023" || !strings.Contains(fields['M'], "vibedb.read_staleness") {
			t.Fatalf("SET vibedb.read_staleness = %s: %v, want 22023", value, fields)
		}
		if value == `'699ms'` || value == `'100ms'` || value == `1` {
			if !strings.Contains(fields['M'], "at least "+MinReadStaleness.String()) {
				t.Fatalf("SET vibedb.read_staleness = %s: message %q does not state the minimum", value, fields['M'])
			}
		}
		if rows := readPolicyRows(t, session, `SHOW vibedb.read_staleness`); !equalStrings(rows, []string{"5s"}) {
			t.Fatalf("SHOW after refused %s = %v", value, rows)
		}
	}
	readPolicyCommand(t, session, `SET vibedb.read_staleness = `+strconv.FormatInt(MinReadStaleness.Milliseconds(), 10))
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
	for _, policy := range []string{"follower", "stale"} {
		fields := sqlDiagnosticErrorFields(t, session.query(t, `SET vibedb.read_policy = '`+policy+`'`))
		if fields['C'] != "0A000" || !strings.Contains(fields['M'], "RF3") {
			t.Fatalf("single-copy %s SET = %v, want 0A000", policy, fields)
		}
		if rows := readPolicyRows(t, session, `SHOW vibedb.read_policy`); !equalStrings(rows, []string{"strong"}) {
			t.Fatalf("SHOW after refusal = %v", rows)
		}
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
	for _, policy := range []pgwire.ReadPolicy{pgwire.ReadPolicyFollower, pgwire.ReadPolicyStale} {
		if err := setter.SetReadPolicy(policy); !errors.Is(err, ErrReadPolicyUnsupported) {
			t.Fatalf("distributed-snapshot policy %d = %v, want ErrReadPolicyUnsupported", policy, err)
		}
	}
	if err := setter.SetReadPolicy(pgwire.ReadPolicyStrong); err != nil {
		t.Fatal(err)
	}
	if err := setter.SetReadPolicy(pgwire.ReadPolicy(9)); !errors.Is(err, ErrReadPolicyUnsupported) {
		t.Fatalf("unknown policy = %v", err)
	}
	// The bound is validated against the profile minimum whatever the policy.
	for _, staleness := range []time.Duration{-time.Second, 0, MinReadStaleness - 1} {
		if err := setter.SetReadStaleness(staleness); !errors.Is(err, ErrReadStaleness) {
			t.Fatalf("staleness %v = %v, want ErrReadStaleness", staleness, err)
		}
	}
	if err := setter.SetReadStaleness(MinReadStaleness); err != nil {
		t.Fatal(err)
	}
}
