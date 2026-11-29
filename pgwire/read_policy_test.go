package pgwire

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
)

// readPolicyBackend is the embedded backend with the read-policy capability.
// It records every policy pgwire hands it and refuses follower on request.
type readPolicyBackend struct {
	embeddedBackend
	refuseFollower bool
	mu             sync.Mutex
	calls          []ReadPolicy
}

type readPolicySession struct {
	BackendSession
	backend *readPolicyBackend
}

func (backend *readPolicyBackend) NewSession(ctx context.Context, identity SessionIdentity) (BackendSession, error) {
	session, err := backend.embeddedBackend.NewSession(ctx, identity)
	if err != nil {
		return nil, err
	}
	return &readPolicySession{BackendSession: session, backend: backend}, nil
}

func (session *readPolicySession) SetReadPolicy(policy ReadPolicy) error {
	session.backend.mu.Lock()
	defer session.backend.mu.Unlock()
	if policy == ReadPolicyFollower && session.backend.refuseFollower {
		return errors.New("no replicas here")
	}
	session.backend.calls = append(session.backend.calls, policy)
	return nil
}

func (backend *readPolicyBackend) takeCalls() []ReadPolicy {
	backend.mu.Lock()
	defer backend.mu.Unlock()
	calls := backend.calls
	backend.calls = nil
	return calls
}

func newReadPolicyServer(t *testing.T, backend Backend) *Server {
	t.Helper()
	server, err := NewServerWithBackend(backend, Options{Auth: Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server
}

func connectReadPolicy(t *testing.T, refuseFollower bool) (*testClient, *readPolicyBackend) {
	t.Helper()
	backend := &readPolicyBackend{
		embeddedBackend: embeddedBackend{testDatabase(t, "users", corpus)},
		refuseFollower:  refuseFollower,
	}
	c := dial(t, newReadPolicyServer(t, backend))
	c.startup(map[string]string{"user": "tester", "database": "app"})
	return c, backend
}

func expectReadPolicy(t *testing.T, c *testClient, want string) {
	t.Helper()
	rows := rowsOf(t, c.query(`SHOW vibedb.read_policy`))
	if len(rows) != 1 || string(rows[0][0]) != want {
		t.Fatalf("SHOW vibedb.read_policy = %q, want %q", rows, want)
	}
}

func expectCommand(t *testing.T, c *testClient, sql, tag string) {
	t.Helper()
	msgs := c.query(sql)
	if has(msgs, msgErrorResponse) {
		t.Fatalf("%s: %s", sql, formatError(find(t, msgs, msgErrorResponse).body))
	}
	if got := commandTagOf(t, msgs); got != tag {
		t.Fatalf("%s: tag = %q, want %q", sql, got, tag)
	}
}

func expectPolicyCalls(t *testing.T, backend *readPolicyBackend, want ...ReadPolicy) {
	t.Helper()
	if got := backend.takeCalls(); !slices.Equal(got, want) {
		t.Fatalf("backend read-policy calls = %v, want %v", got, want)
	}
}

func TestReadPolicyParameterRoundTrips(t *testing.T) {
	c, backend := connectReadPolicy(t, false)
	expectReadPolicy(t, c, "strong")
	expectPolicyCalls(t, backend)

	for _, test := range []struct {
		set, want string
		calls     []ReadPolicy
	}{
		{`SET vibedb.read_policy = 'FOLLOWER'`, "follower", []ReadPolicy{ReadPolicyFollower}},
		{`SET VIBEDB.Read_Policy TO Follower`, "follower", nil},
		{`SET SESSION vibedb.read_policy = strong`, "strong", []ReadPolicy{ReadPolicyStrong}},
		{`SET vibedb.read_policy = 'follower'`, "follower", []ReadPolicy{ReadPolicyFollower}},
		{`RESET vibedb.read_policy`, "strong", []ReadPolicy{ReadPolicyStrong}},
		{`SET vibedb.read_policy = 'follower'`, "follower", []ReadPolicy{ReadPolicyFollower}},
		{`SET vibedb.read_policy = DEFAULT`, "strong", []ReadPolicy{ReadPolicyStrong}},
		{`SET vibedb.read_policy = 'follower'`, "follower", []ReadPolicy{ReadPolicyFollower}},
		{`RESET ALL`, "strong", []ReadPolicy{ReadPolicyStrong}},
		{`RESET ALL`, "strong", nil},
	} {
		// This server tags RESET with SET, as it always has.
		expectCommand(t, c, test.set, "SET")
		expectReadPolicy(t, c, test.want)
		expectPolicyCalls(t, backend, test.calls...)
	}

	expectCommand(t, c, `SET vibedb.read_policy = 'follower'`, "SET")
	expectCommand(t, c, `DISCARD ALL`, "DISCARD")
	expectReadPolicy(t, c, "strong")
	expectPolicyCalls(t, backend, ReadPolicyFollower, ReadPolicyStrong)

	found := false
	for _, row := range rowsOf(t, c.query(`SHOW ALL`)) {
		if string(row[0]) == "vibedb.read_policy" {
			found = string(row[1]) == "strong"
		}
	}
	if !found {
		t.Fatal("SHOW ALL does not list vibedb.read_policy = strong")
	}
}

func TestReadPolicyParameterRefusals(t *testing.T) {
	c, backend := connectReadPolicy(t, false)
	expectCommand(t, c, `SET vibedb.read_policy = 'follower'`, "SET")
	backend.takeCalls()

	for _, value := range []string{`'stale'`, `''`, `'follower,strong'`, `bounded`} {
		fs := expectError(t, c.query(`SET vibedb.read_policy = `+value), sqlstateInvalidParameterValue)
		if !strings.Contains(fs['M'], "strong, follower") {
			t.Fatalf("%s: message %q does not list the accepted values", value, fs['M'])
		}
		expectReadPolicy(t, c, "follower")
	}
	for _, test := range []struct{ sql, code string }{
		// Unknown vibedb names are refused like any unknown parameter.
		{`SET vibedb.x = 1`, sqlstateFeatureNotSupported},
		{`RESET vibedb.x`, sqlstateFeatureNotSupported},
		{`SHOW vibedb.x`, sqlstateUndefinedObject},
		// No other dotted name is admitted, and the vibedb qualifier is not a
		// prefix that swallows further dots or whitespace.
		{`SET foo.bar = 1`, sqlstateSyntaxError},
		{`SET a.b.c = 1`, sqlstateSyntaxError},
		{`SET vibedb.read_policy.x = 'strong'`, sqlstateSyntaxError},
		{`SET vibedb. read_policy = 'strong'`, sqlstateSyntaxError},
		{`SET vibedb .read_policy = 'strong'`, sqlstateSyntaxError},
		{`SET vibedb = 'strong'`, sqlstateFeatureNotSupported},
		{`SHOW foo.bar`, sqlstateSyntaxError},
		{`RESET foo.bar`, sqlstateSyntaxError},
		{`RESET vibedb.read_policy.x`, sqlstateSyntaxError},
	} {
		expectError(t, c.query(test.sql), test.code)
		expectReadPolicy(t, c, "follower")
	}
	expectPolicyCalls(t, backend)
}

func TestReadPolicyParameterInsideTransactions(t *testing.T) {
	c, backend := connectReadPolicy(t, false)
	expectCommand(t, c, `SET vibedb.read_policy = 'follower'`, "SET")
	expectPolicyCalls(t, backend, ReadPolicyFollower)

	for _, change := range []string{
		`SET vibedb.read_policy = 'strong'`,
		`SET LOCAL vibedb.read_policy = 'strong'`,
		`SET SESSION vibedb.read_policy = 'follower'`,
		`RESET vibedb.read_policy`,
		`RESET ALL`,
	} {
		for _, end := range []string{"COMMIT", "ROLLBACK"} {
			// An explicit block reads strong for its whole duration.
			expectCommand(t, c, `BEGIN`, "BEGIN")
			expectPolicyCalls(t, backend, ReadPolicyStrong)
			expectReadPolicy(t, c, "follower")
			expectError(t, c.query(change), sqlstateActiveSQLTransaction)
			// The refusal aborted the block; the session value is retained.
			msgs := c.query(end)
			if got := commandTagOf(t, msgs); got != "ROLLBACK" {
				t.Fatalf("%s after a refused %q: tag %q", end, change, got)
			}
			expectReadPolicy(t, c, "follower")
			expectPolicyCalls(t, backend, ReadPolicyFollower)
		}
	}

	// A block that ends normally restores the session policy too.
	expectCommand(t, c, `BEGIN`, "BEGIN")
	expectCommand(t, c, `SELECT name FROM users WHERE id = 1`, "SELECT 1")
	expectCommand(t, c, `COMMIT`, "COMMIT")
	expectPolicyCalls(t, backend, ReadPolicyStrong, ReadPolicyFollower)

	// RESET ALL in a block is accepted when it leaves the policy unchanged.
	expectCommand(t, c, `SET vibedb.read_policy = 'strong'`, "SET")
	expectPolicyCalls(t, backend, ReadPolicyStrong)
	expectCommand(t, c, `BEGIN`, "BEGIN")
	expectCommand(t, c, `RESET ALL`, "SET")
	expectCommand(t, c, `COMMIT`, "COMMIT")
	expectReadPolicy(t, c, "strong")
	expectPolicyCalls(t, backend)
}

func TestReadPolicyImplicitExtendedTransactionKeepsSessionPolicy(t *testing.T) {
	c, backend := connectReadPolicy(t, false)
	expectCommand(t, c, `SET vibedb.read_policy = 'follower'`, "SET")
	expectPolicyCalls(t, backend, ReadPolicyFollower)
	// The embedded backend wraps an extended Execute in an implicit
	// transaction. That is not an explicit block, so the policy stays.
	c.send(msgParse, parseMsg("", `SELECT name FROM users WHERE id = 1`))
	c.send(msgBind, bindMsg("", "", nil, nil, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	msgs := c.until(msgReadyForQuery)
	if has(msgs, msgErrorResponse) || len(rowsOf(t, msgs)) != 1 {
		t.Fatalf("extended SELECT: %s", tags(msgs))
	}
	expectPolicyCalls(t, backend)
	expectReadPolicy(t, c, "follower")
}

func TestReadPolicyRequiresBackendCapability(t *testing.T) {
	// The embedded backend has no follower reads: refusing the value is the
	// only way a client cannot believe its reads moved.
	c := connect(t)
	fs := expectError(t, c.query(`SET vibedb.read_policy = 'follower'`), sqlstateFeatureNotSupported)
	if !strings.Contains(fs['M'], "vibedb.read_policy") {
		t.Fatalf("refusal message %q", fs['M'])
	}
	expectReadPolicy(t, c, "strong")
	for _, test := range []struct{ sql, tag string }{
		{`SET vibedb.read_policy = 'strong'`, "SET"},
		{`SET vibedb.read_policy = 'STRONG'`, "SET"},
		{`RESET vibedb.read_policy`, "SET"},
		{`RESET ALL`, "SET"},
		{`DISCARD ALL`, "DISCARD"},
	} {
		expectCommand(t, c, test.sql, test.tag)
		expectReadPolicy(t, c, "strong")
	}
	expectError(t, c.query(`SET vibedb.read_policy = 'stale'`), sqlstateInvalidParameterValue)

	// A backend with the capability may still refuse the value.
	c, backend := connectReadPolicy(t, true)
	expectError(t, c.query(`SET vibedb.read_policy = 'follower'`), sqlstateFeatureNotSupported)
	expectReadPolicy(t, c, "strong")
	expectPolicyCalls(t, backend)
}

func TestReadPolicyStartupParameter(t *testing.T) {
	backend := &readPolicyBackend{embeddedBackend: embeddedBackend{testDatabase(t, "users", corpus)}}
	server := newReadPolicyServer(t, backend)
	c := dial(t, server)
	c.startup(map[string]string{"user": "tester", "database": "app", "vibedb.read_policy": "Follower"})
	expectPolicyCalls(t, backend, ReadPolicyFollower)
	expectReadPolicy(t, c, "follower")

	for _, test := range []struct {
		backend Backend
		value   string
		name    string
		code    string
	}{
		{backend, "stale", "vibedb.read_policy", sqlstateInvalidParameterValue},
		{backend, "strong", "vibedb.other", sqlstateFeatureNotSupported},
		{backend, "strong", "foo.bar", sqlstateFeatureNotSupported},
		{embeddedBackend{testDatabase(t, "users", corpus)}, "follower", "vibedb.read_policy", sqlstateFeatureNotSupported},
		{&readPolicyBackend{embeddedBackend: embeddedBackend{testDatabase(t, "users", corpus)}, refuseFollower: true},
			"follower", "vibedb.read_policy", sqlstateFeatureNotSupported},
	} {
		c := dial(t, newReadPolicyServer(t, test.backend))
		c.sendStartup(map[string]string{"user": "tester", "database": "app", test.name: test.value})
		m := c.recv()
		if fs := errorFields(m.body); m.tag != msgErrorResponse || fs['C'] != test.code || fs['S'] != "FATAL" {
			t.Fatalf("startup %s=%s: %q %s, want FATAL %s", test.name, test.value, string(rune(m.tag)), formatError(m.body), test.code)
		}
	}

	// A backend without the capability still accepts the default explicitly.
	c = dial(t, newReadPolicyServer(t, embeddedBackend{testDatabase(t, "users", corpus)}))
	c.startup(map[string]string{"user": "tester", "database": "app", "vibedb.read_policy": "strong"})
	expectReadPolicy(t, c, "strong")
}

func TestReadPolicyParameterNameScanner(t *testing.T) {
	for _, test := range []struct{ src, name, rest string }{
		{`vibedb.read_policy = 1`, "vibedb.read_policy", " = 1"},
		{`VibeDB.Read_Policy`, "VibeDB.Read_Policy", ""},
		{`vibedb.a.b`, "vibedb.a", ".b"},
		{`vibedb. a`, "vibedb", ". a"},
		{`vibedb.`, "vibedb", "."},
		{`foo.bar`, "foo", ".bar"},
		{`statement_timeout`, "statement_timeout", ""},
	} {
		s := newScanner(test.src, nil)
		if got := s.parameterName(); got != test.name || s.src[s.pos:] != test.rest {
			t.Fatalf("%q: name=%q rest=%q, want %q %q", test.src, got, s.src[s.pos:], test.name, test.rest)
		}
	}
}
