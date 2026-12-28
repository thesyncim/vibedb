package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/suspendclock"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
)

var errCatalogUnreachable = errors.New("test: catalog group unreachable")

// catalogGateway is one of several gateways over a single replicated catalog.
// It sees a change made on another one only when it reads the catalog.
type catalogGateway struct {
	server      *pgwire.Server
	backend     *PostgreSQLBackend
	unreachable atomic.Bool
	otherReads  atomic.Int64 // catalog reads that are not linearizable
}

// catalogLink is a gateway's connection to the catalog group.
type catalogLink struct {
	client  *catalogAuthorityClient
	gateway *catalogGateway
}

func (l catalogLink) DoReplicated(ctx context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	if l.gateway.unreachable.Load() {
		return nil, errCatalogUnreachable
	}
	if request.Operation == shardservice.ReplicatedReadFollower {
		l.gateway.otherReads.Add(1)
	}
	return l.client.DoReplicated(ctx, endpoint, request)
}

// newCatalogGateways starts count gateways on one replicated catalog, with
// the messages table and a static superuser admin.
func newCatalogGateways(t *testing.T, count int) []*catalogGateway {
	t.Helper()
	source, client, _ := newCatalogAuthorityFixture(t)
	seed, data := newSQLRF3TestExecutorWithShards(t, func(left, right *ReplicatedShardDescriptor) {
		left.RequestLedgerRanges = []DurableRequestLedgerRangeDescriptor{{Identity: replication.Digest{0x91}}}
		right.RequestLedgerRanges = nil
	})
	head, err := seed.catalog.Current().initialCatalogState()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := AppendSnapshotDocument(nil, head)
	if err != nil {
		t.Fatal(err)
	}
	if raw, err = appendControlPlaneDocument(nil, replicatedCatalogHeadDocumentID[:], raw, maxReplicatedCatalogBytes); err != nil {
		t.Fatal(err)
	}
	witness, err := appendReplicatedCatalogHeadWitness(nil, head.Generation(), raw)
	if err != nil {
		t.Fatal(err)
	}
	client.rows[string(replicatedCatalogHeadKey[:])] = raw
	client.rows[string(replicatedCatalogHeadWitnessKey)] = witness

	admin, err := pgwire.NewVerifier("admin-pw")
	if err != nil {
		t.Fatal(err)
	}
	actor := serviceauthz.Authority{Node: [16]byte{0x71}, Generation: 1}
	gateways := make([]*catalogGateway, count)
	for i := range gateways {
		g := new(catalogGateway)
		link, err := NewReplicatedExecutor(catalogLink{client: client, gateway: g}, 2, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		holder := NewCatalogHolder(head)
		authority := newCatalogAuthorityPeer(t, source, holder, byte(0x80+i))
		// Only this gateway's link can be cut.
		authority.executor = link
		native, err := NewReplicatedExecutor(&sqlRF3TestTransport{routes: data.routes}, 3, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		g.backend = &PostgreSQLBackend{
			Executor: NewExecutor(&ReplicatedSQLTransport{Executor: native}, holder, Options{Refresh: authority.Refresh}),
			AuthorizeCapabilities: func(pgwire.SessionIdentity) (serviceauthz.Authority, serviceauthz.Capability, error) {
				return actor, serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite | serviceauthz.CapabilitySchema, nil
			},
			Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
				return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
			},
			DDL: func(context.Context, serviceauthz.Authority, string) error { return nil },
		}
		g.backend.UseSchemaJobs(authority, nil)
		g.server, err = pgwire.NewServerWithBackend(g.backend, pgwire.Options{
			Auth: pgwire.SCRAM(g.backend.SCRAMVerifierLookupWithFallback(func(user string) (pgwire.Verifier, bool) {
				return admin, user == "admin"
			})),
			Database: "app",
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = g.server.Close() })
		gateways[i] = g
	}
	return gateways
}

// sqlState is a statement's SQLSTATE, or "ok".
func sqlState(t *testing.T, messages map[byte][][]byte) string {
	t.Helper()
	if len(messages['E']) == 0 {
		return "ok"
	}
	return sqlDiagnosticErrorFields(t, messages)['C']
}

// TestRevokedAuthorizationOnAnotherGateway changes roles and views on gateway
// A and requires the next statement on gateway B to run under the new state.
func TestRevokedAuthorizationOnAnotherGateway(t *testing.T) {
	const read = `SELECT id FROM messages WHERE id = 'a'`
	for _, test := range []struct {
		name          string
		setup, change []string
		before        string // run on B's session first, if set
		probe         string
		want          string
	}{
		{name: "revoke table", setup: []string{`GRANT SELECT ON messages TO bob`},
			change: []string{`REVOKE SELECT ON messages FROM bob`}, probe: read, want: "42501"},
		{name: "revoke membership", setup: []string{`CREATE ROLE readers`, `GRANT SELECT ON messages TO readers`, `GRANT readers TO bob`},
			change: []string{`REVOKE readers FROM bob`}, probe: read, want: "42501"},
		{name: "set role after revoked membership", setup: []string{`CREATE ROLE readers`, `GRANT readers TO bob`},
			change: []string{`REVOKE readers FROM bob`}, probe: `SET ROLE readers`, want: "42501"},
		{name: "active role after revoked membership", setup: []string{`CREATE ROLE readers`, `GRANT SELECT ON messages TO readers`, `GRANT readers TO bob`},
			before: `SET ROLE readers`, change: []string{`REVOKE SELECT ON messages FROM readers`}, probe: read, want: "42501"},
		{name: "drop role", setup: []string{`GRANT SELECT ON messages TO bob`},
			change: []string{`REVOKE SELECT ON messages FROM bob`, `DROP ROLE bob`}, probe: read, want: "42501"},
		{name: "open transaction", setup: []string{`GRANT SELECT ON messages TO bob`},
			before: `BEGIN`, change: []string{`REVOKE SELECT ON messages FROM bob`}, probe: read, want: "42501"},
		{name: "alter role nosuperuser", setup: []string{`ALTER ROLE bob SUPERUSER`},
			change: []string{`ALTER ROLE bob NOSUPERUSER`}, probe: read, want: "42501"},
		{name: "replaced view", setup: []string{`CREATE VIEW v AS SELECT id FROM messages`, `GRANT SELECT ON v TO bob`},
			change: []string{`CREATE OR REPLACE VIEW v AS SELECT id FROM missing`}, probe: `SELECT id FROM v`, want: "42P01"},
		{name: "dropped view", setup: []string{`GRANT SELECT ON messages TO bob`, `CREATE VIEW v AS SELECT id FROM messages`, `GRANT SELECT ON v TO bob`},
			before: `SELECT id FROM v`, change: []string{`DROP VIEW v`}, probe: `SELECT id FROM v`, want: "42P01"},
	} {
		t.Run(test.name, func(t *testing.T) {
			g := newCatalogGateways(t, 2)
			admin := requireSCRAMSession(t, g[0].server, "admin", "admin-pw", "app")
			for _, stmt := range slices.Concat([]string{`CREATE ROLE bob WITH LOGIN PASSWORD 'bob-pw'`}, test.setup) {
				wireRequireOK(t, admin.query(t, stmt), 'I')
			}
			bob := requireSCRAMSession(t, g[1].server, "bob", "bob-pw", "app")
			if test.before != "" {
				if state := sqlState(t, bob.query(t, test.before)); state != "ok" {
					t.Fatalf("%s before the change: %s", test.before, state)
				}
			}
			if !strings.HasPrefix(test.probe, "SET ") {
				if state := sqlState(t, bob.query(t, test.probe)); state != "ok" {
					t.Fatalf("probe before the change: %s", state)
				}
			}
			for _, stmt := range test.change {
				wireRequireOK(t, admin.query(t, stmt), 'I')
			}
			if state := sqlState(t, bob.query(t, test.probe)); state != test.want {
				t.Errorf("gateway B after %q: %s, want %s", test.change, state, test.want)
			}
		})
	}
}

func TestChangedLoginOnAnotherGateway(t *testing.T) {
	for _, change := range []string{`ALTER ROLE bob PASSWORD 'other-pw'`, `ALTER ROLE bob NOLOGIN`, `DROP ROLE bob`} {
		t.Run(change, func(t *testing.T) {
			g := newCatalogGateways(t, 2)
			admin := requireSCRAMSession(t, g[0].server, "admin", "admin-pw", "app")
			wireRequireOK(t, admin.query(t, `CREATE ROLE bob WITH LOGIN PASSWORD 'bob-pw'`), 'I')
			requireSCRAMSession(t, g[1].server, "bob", "bob-pw", "app")
			wireRequireOK(t, admin.query(t, change), 'I')
			if _, _, _, ok := dialSCRAMWireSession(t, g[1].server, "bob", "bob-pw", "app"); ok {
				t.Error("the old login still works on gateway B")
			}
		})
	}
}

// A gateway that cannot read the catalog cannot know whether a grant still
// stands, so it refuses, even when nothing has changed. A session without a
// role has no grant to lose and keeps working.
func TestAuthorizationFailsClosedWithoutCatalog(t *testing.T) {
	const read = `SELECT id FROM messages WHERE id = 'a'`
	g := newCatalogGateways(t, 2)
	admin := requireSCRAMSession(t, g[0].server, "admin", "admin-pw", "app")
	for _, stmt := range []string{`CREATE ROLE bob WITH LOGIN PASSWORD 'bob-pw'`, `GRANT SELECT ON messages TO bob`} {
		wireRequireOK(t, admin.query(t, stmt), 'I')
	}
	bob := requireSCRAMSession(t, g[1].server, "bob", "bob-pw", "app")
	operator := requireSCRAMSession(t, g[1].server, "admin", "admin-pw", "app")
	wireRequireOK(t, bob.query(t, read), 'I')

	g[1].unreachable.Store(true)
	time.Sleep(stateLeaseTerm)
	assertWireSQLState(t, "bob without the catalog", bob.query(t, read), "57P03")
	if _, code, _, ok := dialSCRAMWireSession(t, g[1].server, "bob", "bob-pw", "app"); ok || code != "57P03" {
		t.Errorf("login without the catalog: ok %v, SQLSTATE %s, want 57P03", ok, code)
	}
	// Waiting for the catalog used up the deadlines set at login.
	for _, session := range []sqlDiagnosticWireSession{admin, bob, operator} {
		_ = session.conn.SetDeadline(time.Now().Add(10 * time.Second))
	}
	wireRequireOK(t, operator.query(t, read), 'I')
	wireRequireOK(t, admin.query(t, `REVOKE SELECT ON messages FROM bob`), 'I')

	g[1].unreachable.Store(false)
	assertWireSQLState(t, "bob after the catalog returned", bob.query(t, read), "42501")
}

// Only a change that takes something away delays its reply.
func TestOnlyChangesThatTakeAwayDelayTheReply(t *testing.T) {
	ctx := t.Context()
	g := newCatalogGateways(t, 1)[0]
	opened, err := g.backend.NewSession(ctx, pgwire.SessionIdentity{User: "admin", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	session := opened.(*postgresSession)
	session.DeferReplies()
	for _, test := range []struct {
		sql   string
		waits bool
	}{
		{`CREATE ROLE bob WITH LOGIN PASSWORD 'bob-pw'`, false},
		{`GRANT SELECT ON messages TO bob`, false},
		{`REVOKE SELECT ON messages FROM bob`, true},
		// An earlier attempt whose reply was lost may have just committed.
		{`REVOKE SELECT ON messages FROM bob`, true},
		{`ALTER ROLE bob NOLOGIN`, true},
		{`DROP ROLE bob`, true},
		{`CREATE VIEW v AS SELECT id FROM messages`, false},
		{`CREATE OR REPLACE VIEW w AS SELECT id FROM messages`, false},
		{`CREATE OR REPLACE VIEW v AS SELECT id, n FROM messages`, true},
		{`DROP VIEW v`, true},
	} {
		session.replyAfter = time.Time{}
		stmt, err := session.Prepare(ctx, test.sql)
		if err == nil {
			_, err = stmt.Exec(ctx, nil)
		}
		if err != nil {
			t.Fatalf("%s: %v", test.sql, err)
		}
		_ = stmt.Close()
		if waits := !session.replyAfter.IsZero(); waits != test.waits {
			t.Errorf("%s: waits %v, want %v", test.sql, waits, test.waits)
		}
	}
}

// The wait holds nothing, so revocations on several sessions overlap, and one
// statement can name several objects and roles.
func TestRevocationsWaitTogether(t *testing.T) {
	const sessions = 8
	g := newCatalogGateways(t, 1)[0]
	admin := requireSCRAMSession(t, g.server, "admin", "admin-pw", "app")
	for i := range sessions {
		wireRequireOK(t, admin.query(t, fmt.Sprintf("CREATE ROLE r%d", i)), 'I')
	}
	open := make([]sqlDiagnosticWireSession, sessions)
	for i := range open {
		open[i] = requireSCRAMSession(t, g.server, "admin", "admin-pw", "app")
		_ = open[i].conn.SetDeadline(time.Now().Add(time.Minute))
	}
	start := time.Now()
	var wg sync.WaitGroup
	for i, session := range open {
		wg.Go(func() {
			if state := sqlState(t, session.query(t, fmt.Sprintf("REVOKE SELECT ON messages FROM r%d", i))); state != "ok" {
				t.Errorf("session %d: %s", i, state)
			}
			if took := time.Since(start); took < stateLeaseTerm {
				t.Errorf("session %d reported its change after %v", i, took)
			}
		})
	}
	wg.Wait()
	if took := time.Since(start); took > sessions*stateLeaseTerm/2 {
		t.Errorf("%d revocations on %d sessions took %v, want about one wait of %v", sessions, sessions, took, stateLeaseSettle)
	}
	_ = admin.conn.SetDeadline(time.Now().Add(time.Minute))
	wireRequireOK(t, admin.query(t, `REVOKE SELECT, INSERT ON messages FROM r0, r1, r2`), 'I')
}

// Inside a term a statement decides without a catalog read, so a check on
// the hot path allocates nothing and sends nothing.
func TestStateLeaseCostsNoReadInsideTerm(t *testing.T) {
	g := newCatalogGateways(t, 1)[0]
	mgr := g.backend.rbacManager()
	if _, err := mgr.sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	g.unreachable.Store(true)
	if allocs := testing.AllocsPerRun(200, func() {
		if _, err := mgr.sync(t.Context()); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Errorf("a check under a held lease allocates %v times", allocs)
	}
	// Only the elapsed time ends a lease, and a machine that slept through
	// the term wakes up without one.
	lease := &g.backend.lease
	lease.start.Store(max(1, lease.start.Load()-int64(stateLeaseTerm)))
	if _, err := mgr.sync(t.Context()); !errors.Is(err, errStateLease) {
		t.Errorf("a decision after the term: %v, want %v", err, errStateLease)
	}
	if n := g.otherReads.Load(); n != 0 {
		t.Errorf("%d catalog reads could be answered by a stale follower", n)
	}
}

func BenchmarkStateLeaseHeld(b *testing.B) {
	backend := new(PostgreSQLBackend)
	b.ReportAllocs()
	for i := range b.N {
		if i%1024 == 0 {
			now, _ := suspendclock.Now()
			backend.lease.start.Store(int64(now) + 1)
		}
		if err := backend.holdCatalog(b.Context()); err != nil {
			b.Fatal(err)
		}
	}
}

// Statements prepared before a change run under the state at each execution.
func TestPreparedStatementFollowsAuthorizationAndViews(t *testing.T) {
	ctx := t.Context()
	for _, gateway := range []int{0, 1} {
		g := newCatalogGateways(t, 2)
		admin := requireSCRAMSession(t, g[0].server, "admin", "admin-pw", "app")
		for _, stmt := range []string{`CREATE ROLE bob WITH LOGIN PASSWORD 'bob-pw'`, `GRANT SELECT ON messages TO bob`,
			`CREATE VIEW v AS SELECT id FROM messages WHERE id = 'a'`, `GRANT SELECT ON v TO bob`} {
			wireRequireOK(t, admin.query(t, stmt), 'I')
		}
		opened, err := g[gateway].backend.NewSession(ctx, pgwire.SessionIdentity{User: "bob", Database: "app"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = opened.Close() })
		run := func(stmt pgwire.BackendStatement) string {
			var rows pgwire.BackendRows
			err := stmt.QueryInto(ctx, nil, &rows)
			if err == nil {
				err = rows.Close()
			}
			var coded interface{ SQLState() string }
			if errors.As(err, &coded) {
				return coded.SQLState()
			} else if undefinedRelation(err) {
				return "42P01"
			} else if errors.Is(err, query.ErrUndefinedColumn) {
				return "42703"
			} else if err != nil {
				return err.Error()
			}
			return "ok"
		}
		prepare := func(text string) pgwire.BackendStatement {
			stmt, err := opened.Prepare(ctx, text)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = stmt.Close() })
			if state := run(stmt); state != "ok" {
				t.Fatalf("gateway %d: %s: %s", gateway, text, state)
			}
			return stmt
		}
		table, view := prepare(`SELECT id FROM messages WHERE id = 'a'`), prepare(`SELECT id FROM v`)
		for _, step := range []struct {
			change, want string
			stmt         pgwire.BackendStatement
		}{
			{`REVOKE SELECT ON messages FROM bob`, "42501", table},
			{`CREATE OR REPLACE VIEW v AS SELECT id FROM messages WHERE id = 'b'`, "ok", view},
			{`CREATE OR REPLACE VIEW v AS SELECT id, n FROM messages`, "ok", view},
			{`CREATE OR REPLACE VIEW v AS SELECT id, n FROM messages WHERE id = 'b'`, "ok", view},
			{`DROP VIEW v`, "42P01", view},
		} {
			wireRequireOK(t, admin.query(t, step.change), 'I')
			if state := run(step.stmt); state != step.want {
				t.Errorf("gateway %d after %s: %s, want %s", gateway, step.change, state, step.want)
			}
		}
	}
}
