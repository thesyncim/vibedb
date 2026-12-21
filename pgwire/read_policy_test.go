package pgwire

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// readPolicyBackend is the embedded backend with the read-policy capability.
// It records every policy and bound pgwire hands it, refuses follower and
// stale on request, and refuses a bound below testMinReadStaleness.
type readPolicyBackend struct {
	embeddedBackend
	refuseReplicaReads bool
	mu                 sync.Mutex
	calls              []ReadPolicy
	stalenessCalls     []time.Duration
}

const testMinReadStaleness = 700 * time.Millisecond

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
	if policy != ReadPolicyStrong && session.backend.refuseReplicaReads {
		return errors.New("no replicas here")
	}
	session.backend.calls = append(session.backend.calls, policy)
	return nil
}

func (session *readPolicySession) SetReadStaleness(staleness time.Duration) error {
	session.backend.mu.Lock()
	defer session.backend.mu.Unlock()
	if staleness < testMinReadStaleness {
		return fmt.Errorf("the bound must be at least %v", testMinReadStaleness)
	}
	session.backend.stalenessCalls = append(session.backend.stalenessCalls, staleness)
	return nil
}

func (backend *readPolicyBackend) takeCalls() []ReadPolicy {
	backend.mu.Lock()
	defer backend.mu.Unlock()
	calls := backend.calls
	backend.calls = nil
	return calls
}

func (backend *readPolicyBackend) takeStalenessCalls() []time.Duration {
	backend.mu.Lock()
	defer backend.mu.Unlock()
	calls := backend.stalenessCalls
	backend.stalenessCalls = nil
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

func connectReadPolicy(t *testing.T, refuseReplicaReads bool) (*testClient, *readPolicyBackend) {
	t.Helper()
	backend := &readPolicyBackend{
		embeddedBackend:    embeddedBackend{database: testDatabase(t, "users", corpus)},
		refuseReplicaReads: refuseReplicaReads,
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
		{`SET vibedb.read_policy = 'STALE'`, "stale", []ReadPolicy{ReadPolicyStale}},
		{`SET vibedb.read_policy TO Stale`, "stale", nil},
		{`SET vibedb.read_policy = 'follower'`, "follower", []ReadPolicy{ReadPolicyFollower}},
		{`SET vibedb.read_policy = 'stale'`, "stale", []ReadPolicy{ReadPolicyStale}},
		{`RESET vibedb.read_policy`, "strong", []ReadPolicy{ReadPolicyStrong}},
		{`SET vibedb.read_policy = 'stale'`, "stale", []ReadPolicy{ReadPolicyStale}},
		{`RESET ALL`, "strong", []ReadPolicy{ReadPolicyStrong}},
	} {
		tag := "SET"
		if strings.HasPrefix(test.set, "RESET") {
			tag = "RESET"
		}
		expectCommand(t, c, test.set, tag)
		expectReadPolicy(t, c, test.want)
		expectPolicyCalls(t, backend, test.calls...)
	}

	for _, policy := range []ReadPolicy{ReadPolicyFollower, ReadPolicyStale} {
		expectCommand(t, c, `SET vibedb.read_policy = '`+readPolicyName(policy)+`'`, "SET")
		expectCommand(t, c, `DISCARD ALL`, "DISCARD")
		expectReadPolicy(t, c, "strong")
		expectPolicyCalls(t, backend, policy, ReadPolicyStrong)
	}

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

	for _, value := range []string{`'staleness'`, `''`, `'follower,strong'`, `bounded`, `'stale,strong'`} {
		fs := expectError(t, c.query(`SET vibedb.read_policy = `+value), sqlstateInvalidParameterValue)
		if !strings.Contains(fs['M'], "strong, follower, stale") {
			t.Fatalf("%s: message %q does not list the accepted values", value, fs['M'])
		}
		expectReadPolicy(t, c, "follower")
	}
	for _, test := range []struct{ sql, code string }{
		// vibedb is a reserved prefix: an undefined name under it is an
		// invalid name (42602) to SET and RESET and unknown (42704) to SHOW,
		// as an extension's prefix is in PostgreSQL. A whitespace-split name
		// is not one name.
		{`SET vibedb.x = 1`, sqlstateInvalidName},
		{`RESET vibedb.x`, sqlstateInvalidName},
		{`SHOW vibedb.x`, sqlstateUndefinedObject},
		{`SET vibedb.read_policy.x = 'strong'`, sqlstateInvalidName},
		{`SET vibedb. read_policy = 'strong'`, sqlstateSyntaxError},
		{`SET vibedb .read_policy = 'strong'`, sqlstateSyntaxError},
		{`SET vibedb = 'strong'`, sqlstateUndefinedObject},
		{`SHOW foo.bar`, sqlstateUndefinedObject},
		{`RESET vibedb.read_policy.x`, sqlstateInvalidName},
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
	expectCommand(t, c, `RESET ALL`, "RESET")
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
	for _, policy := range []string{"follower", "stale"} {
		fs := expectError(t, c.query(`SET vibedb.read_policy = '`+policy+`'`), sqlstateFeatureNotSupported)
		if !strings.Contains(fs['M'], "vibedb.read_policy = "+policy) {
			t.Fatalf("refusal message %q", fs['M'])
		}
		expectReadPolicy(t, c, "strong")
	}
	// Nor does it have a bound to move: a non-default staleness would be
	// stored and ignored.
	fs := expectError(t, c.query(`SET vibedb.read_staleness = '5s'`), sqlstateFeatureNotSupported)
	if !strings.Contains(fs['M'], "vibedb.read_staleness") {
		t.Fatalf("refusal message %q", fs['M'])
	}
	expectReadStaleness(t, c, "3s")
	for _, test := range []struct{ sql, tag string }{
		{`SET vibedb.read_policy = 'strong'`, "SET"},
		{`SET vibedb.read_policy = 'STRONG'`, "SET"},
		{`RESET vibedb.read_policy`, "RESET"},
		{`SET vibedb.read_staleness = '3s'`, "SET"},
		{`SET vibedb.read_staleness = 3000`, "SET"},
		{`SET vibedb.read_staleness = DEFAULT`, "SET"},
		{`RESET vibedb.read_staleness`, "RESET"},
		{`RESET ALL`, "RESET"},
		{`DISCARD ALL`, "DISCARD"},
	} {
		expectCommand(t, c, test.sql, test.tag)
		expectReadPolicy(t, c, "strong")
	}
	expectError(t, c.query(`SET vibedb.read_staleness = 0`), sqlstateInvalidParameterValue)

	// A backend with the capability may still refuse the value.
	c, backend := connectReadPolicy(t, true)
	for _, policy := range []string{"follower", "stale"} {
		expectError(t, c.query(`SET vibedb.read_policy = '`+policy+`'`), sqlstateFeatureNotSupported)
		expectReadPolicy(t, c, "strong")
	}
	expectPolicyCalls(t, backend)
}

func expectReadStaleness(t *testing.T, c *testClient, want string) {
	t.Helper()
	rows := rowsOf(t, c.query(`SHOW vibedb.read_staleness`))
	if len(rows) != 1 || string(rows[0][0]) != want {
		t.Fatalf("SHOW vibedb.read_staleness = %q, want %q", rows, want)
	}
}

func expectStalenessCalls(t *testing.T, backend *readPolicyBackend, want ...time.Duration) {
	t.Helper()
	if got := backend.takeStalenessCalls(); !slices.Equal(got, want) {
		t.Fatalf("backend read-staleness calls = %v, want %v", got, want)
	}
}

func TestReadStalenessDefaultMatchesParameter(t *testing.T) {
	if got, ok := parseReadStaleness(parameters[readStalenessParameter].initial); !ok || got != DefaultReadStaleness {
		t.Fatalf("initial %q parses to %v, want DefaultReadStaleness %v",
			parameters[readStalenessParameter].initial, got, DefaultReadStaleness)
	}
}

func TestReadStalenessParameterRoundTrips(t *testing.T) {
	c, backend := connectReadPolicy(t, false)
	expectReadStaleness(t, c, "3s")
	expectStalenessCalls(t, backend)

	for _, test := range []struct {
		set, show string
		calls     []time.Duration
	}{
		// Setting it under strong is accepted and validated now; the bound
		// takes effect when the policy becomes stale.
		{`SET vibedb.read_staleness = '5s'`, "5s", []time.Duration{5 * time.Second}},
		{`SET VIBEDB.Read_Staleness TO 5000`, "5000", nil},
		{`SET SESSION vibedb.read_staleness = '5000ms'`, "5000ms", nil},
		{`SET vibedb.read_staleness = '1min'`, "1min", []time.Duration{time.Minute}},
		{`SET vibedb.read_staleness = 700`, "700", []time.Duration{testMinReadStaleness}},
		{`RESET vibedb.read_staleness`, "3s", []time.Duration{DefaultReadStaleness}},
		{`SET vibedb.read_staleness = '2h'`, "2h", []time.Duration{2 * time.Hour}},
		{`SET vibedb.read_staleness = DEFAULT`, "3s", []time.Duration{DefaultReadStaleness}},
		{`SET vibedb.read_staleness = '1d'`, "1d", []time.Duration{24 * time.Hour}},
		{`RESET ALL`, "3s", []time.Duration{DefaultReadStaleness}},
		{`RESET ALL`, "3s", nil},
	} {
		tag := "SET"
		if strings.HasPrefix(test.set, "RESET") {
			tag = "RESET"
		}
		expectCommand(t, c, test.set, tag)
		expectReadStaleness(t, c, test.show)
		expectStalenessCalls(t, backend, test.calls...)
		expectReadPolicy(t, c, "strong")
		expectPolicyCalls(t, backend)
	}

	// Moving the bound under stale moves it for the next read; the policy
	// is not re-applied.
	expectCommand(t, c, `SET vibedb.read_policy = 'stale'`, "SET")
	expectCommand(t, c, `SET vibedb.read_staleness = '10s'`, "SET")
	expectPolicyCalls(t, backend, ReadPolicyStale)
	expectStalenessCalls(t, backend, 10*time.Second)
	expectCommand(t, c, `DISCARD ALL`, "DISCARD")
	expectReadPolicy(t, c, "strong")
	expectReadStaleness(t, c, "3s")
	expectPolicyCalls(t, backend, ReadPolicyStrong)
	expectStalenessCalls(t, backend, DefaultReadStaleness)

	expectCommand(t, c, `SET vibedb.read_staleness = '4s'`, "SET")
	found := false
	for _, row := range rowsOf(t, c.query(`SHOW ALL`)) {
		if string(row[0]) == "vibedb.read_staleness" {
			found = string(row[1]) == "4s"
		}
	}
	if !found {
		t.Fatal("SHOW ALL does not list vibedb.read_staleness = 4s")
	}
}

// TestReadStalenessSyntaxMatchesStatementTimeout pins the duration syntax to
// statement_timeout's: the same text is accepted or refused by both, and SHOW
// echoes it the same way.
func TestReadStalenessSyntaxMatchesStatementTimeout(t *testing.T) {
	c, _ := connectReadPolicy(t, false)
	for _, value := range []string{`'5s'`, `5000`, `'5000'`, `'5000ms'`, `'5 s'`, `'2min'`, `'1h'`, `'1d'`} {
		expectCommand(t, c, `SET statement_timeout = `+value, "SET")
		expectCommand(t, c, `SET vibedb.read_staleness = `+value, "SET")
		timeout := rowsOf(t, c.query(`SHOW statement_timeout`))
		staleness := rowsOf(t, c.query(`SHOW vibedb.read_staleness`))
		if len(timeout) != 1 || len(staleness) != 1 || string(timeout[0][0]) != string(staleness[0][0]) {
			t.Fatalf("%s: SHOW statement_timeout = %q, SHOW vibedb.read_staleness = %q", value, timeout, staleness)
		}
	}
	expectCommand(t, c, `RESET statement_timeout`, "RESET")
	for _, value := range []string{`'-1s'`, `'1.5s'`, `'soon'`, `'5sec'`, `'5 seconds'`, `''`} {
		expectError(t, c.query(`SET statement_timeout = `+value), sqlstateInvalidParameterValue)
		expectError(t, c.query(`SET vibedb.read_staleness = `+value), sqlstateInvalidParameterValue)
	}
}

func TestReadStalenessParameterRefusals(t *testing.T) {
	c, backend := connectReadPolicy(t, false)
	expectCommand(t, c, `SET vibedb.read_staleness = '5s'`, "SET")
	expectStalenessCalls(t, backend, 5*time.Second)

	// Below the backend's minimum: the backend's refusal names it.
	for _, value := range []string{`'699ms'`, `1`, `'100ms'`} {
		fs := expectError(t, c.query(`SET vibedb.read_staleness = `+value), sqlstateInvalidParameterValue)
		if !strings.Contains(fs['M'], "vibedb.read_staleness") || !strings.Contains(fs['M'], "at least 700ms") {
			t.Fatalf("%s: message %q does not state the minimum", value, fs['M'])
		}
		expectReadStaleness(t, c, "5s")
	}
	// Not a positive, representable duration: refused before the backend.
	for _, value := range []string{`0`, `'0s'`, `'-1s'`, `-5`, `'soon'`, `''`, `'1.5s'`,
		`'9223372036854775807'`, `'9223372036854775s'`, `'106751991167301d'`} {
		fs := expectError(t, c.query(`SET vibedb.read_staleness = `+value), sqlstateInvalidParameterValue)
		if !strings.Contains(fs['M'], "vibedb.read_staleness") {
			t.Fatalf("%s: message %q", value, fs['M'])
		}
		expectReadStaleness(t, c, "5s")
	}
	expectStalenessCalls(t, backend)
}

func TestReadStalenessParameterInsideTransactions(t *testing.T) {
	c, backend := connectReadPolicy(t, false)
	expectCommand(t, c, `SET vibedb.read_policy = 'stale'`, "SET")
	expectCommand(t, c, `SET vibedb.read_staleness = '5s'`, "SET")
	expectPolicyCalls(t, backend, ReadPolicyStale)
	expectStalenessCalls(t, backend, 5*time.Second)

	for _, change := range []string{
		`SET vibedb.read_staleness = '10s'`,
		`SET LOCAL vibedb.read_staleness = '10s'`,
		`SET vibedb.read_staleness = '5s'`,
		`RESET vibedb.read_staleness`,
		`SET vibedb.read_policy = 'strong'`,
		`RESET ALL`,
	} {
		expectCommand(t, c, `BEGIN`, "BEGIN")
		expectPolicyCalls(t, backend, ReadPolicyStrong)
		expectError(t, c.query(change), sqlstateActiveSQLTransaction)
		if got := commandTagOf(t, c.query(`COMMIT`)); got != "ROLLBACK" {
			t.Fatalf("COMMIT after a refused %q: tag %q", change, got)
		}
		expectReadPolicy(t, c, "stale")
		expectReadStaleness(t, c, "5s")
		expectPolicyCalls(t, backend, ReadPolicyStale)
		expectStalenessCalls(t, backend)
	}

	// RESET ALL in a block is refused while only the bound is off default.
	expectCommand(t, c, `SET vibedb.read_policy = 'strong'`, "SET")
	expectPolicyCalls(t, backend, ReadPolicyStrong)
	expectCommand(t, c, `BEGIN`, "BEGIN")
	expectError(t, c.query(`RESET ALL`), sqlstateActiveSQLTransaction)
	c.query(`ROLLBACK`)
	expectReadStaleness(t, c, "5s")
	expectCommand(t, c, `RESET vibedb.read_staleness`, "RESET")
	expectStalenessCalls(t, backend, DefaultReadStaleness)
	expectCommand(t, c, `BEGIN`, "BEGIN")
	expectCommand(t, c, `RESET ALL`, "RESET")
	expectCommand(t, c, `COMMIT`, "COMMIT")
	expectStalenessCalls(t, backend)
	expectPolicyCalls(t, backend)
}

func TestReadPolicyStartupParameter(t *testing.T) {
	backend := &readPolicyBackend{embeddedBackend: embeddedBackend{database: testDatabase(t, "users", corpus)}}
	server := newReadPolicyServer(t, backend)
	c := dial(t, server)
	c.startup(map[string]string{"user": "tester", "database": "app", "vibedb.read_policy": "Follower"})
	expectPolicyCalls(t, backend, ReadPolicyFollower)
	expectReadPolicy(t, c, "follower")
	expectReadStaleness(t, c, "3s")
	expectStalenessCalls(t, backend)

	c = dial(t, server)
	c.startup(map[string]string{"user": "tester", "database": "app",
		"vibedb.read_policy": "STALE", "vibedb.read_staleness": "10s"})
	expectStalenessCalls(t, backend, 10*time.Second)
	expectPolicyCalls(t, backend, ReadPolicyStale)
	expectReadPolicy(t, c, "stale")
	expectReadStaleness(t, c, "10s")

	embedded := embeddedBackend{database: testDatabase(t, "users", corpus)}
	for _, test := range []struct {
		backend Backend
		value   string
		name    string
		code    string
	}{
		{backend, "eventual", "vibedb.read_policy", sqlstateInvalidParameterValue},
		// vibedb is a reserved prefix; a custom foo.bar is a placeholder,
		// accepted at startup as in PostgreSQL.
		{backend, "strong", "vibedb.other", sqlstateInvalidName},
		{backend, "100ms", "vibedb.read_staleness", sqlstateInvalidParameterValue},
		{backend, "0", "vibedb.read_staleness", sqlstateInvalidParameterValue},
		{backend, "-1s", "vibedb.read_staleness", sqlstateInvalidParameterValue},
		{backend, "soon", "vibedb.read_staleness", sqlstateInvalidParameterValue},
		{embedded, "follower", "vibedb.read_policy", sqlstateFeatureNotSupported},
		{embedded, "stale", "vibedb.read_policy", sqlstateFeatureNotSupported},
		{embedded, "5s", "vibedb.read_staleness", sqlstateFeatureNotSupported},
		{&readPolicyBackend{embeddedBackend: embedded, refuseReplicaReads: true},
			"follower", "vibedb.read_policy", sqlstateFeatureNotSupported},
		{&readPolicyBackend{embeddedBackend: embedded, refuseReplicaReads: true},
			"stale", "vibedb.read_policy", sqlstateFeatureNotSupported},
	} {
		c := dial(t, newReadPolicyServer(t, test.backend))
		c.sendStartup(map[string]string{"user": "tester", "database": "app", test.name: test.value})
		m := c.recv()
		if fs := errorFields(m.body); m.tag != msgErrorResponse || fs['C'] != test.code || fs['S'] != "FATAL" {
			t.Fatalf("startup %s=%s: %q %s, want FATAL %s", test.name, test.value, string(rune(m.tag)), formatError(m.body), test.code)
		}
	}

	// A backend without the capability still accepts the default explicitly.
	c = dial(t, newReadPolicyServer(t, embeddedBackend{database: testDatabase(t, "users", corpus)}))
	c.startup(map[string]string{"user": "tester", "database": "app",
		"vibedb.read_policy": "strong", "vibedb.read_staleness": "3000ms"})
	expectReadPolicy(t, c, "strong")
	expectReadStaleness(t, c, "3000ms")
}

func TestReadPolicyParameterNameScanner(t *testing.T) {
	for _, test := range []struct{ src, name, rest string }{
		{`vibedb.read_policy = 1`, "vibedb.read_policy", " = 1"},
		{`VibeDB.Read_Policy`, "VibeDB.Read_Policy", ""},
		{`vibedb.read_staleness TO 5s`, "vibedb.read_staleness", " TO 5s"},
		{`vibedb.a.b`, "vibedb.a.b", ""},
		{`"Foo.Bar".x = 1`, "Foo.Bar.x", " = 1"},
		{`foo.bar`, "foo.bar", ""},
		{`statement_timeout`, "statement_timeout", ""},
	} {
		s := newScanner(test.src, nil)
		if got := s.parameterName(); got != test.name || s.src[s.pos:] != test.rest {
			t.Fatalf("%q: name=%q rest=%q, want %q %q", test.src, got, s.src[s.pos:], test.name, test.rest)
		}
	}
}
