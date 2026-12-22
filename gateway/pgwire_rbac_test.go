package gateway

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

const rbacPSQLListRolesQuery = `SELECT r.rolname, r.rolsuper, r.rolinherit,
  r.rolcreaterole, r.rolcreatedb, r.rolcanlogin,
  r.rolconnlimit, r.rolvaliduntil
, r.rolreplication
, r.rolbypassrls
FROM pg_catalog.pg_roles r
WHERE r.rolname !~ '^pg_'
ORDER BY 1`

// dialSCRAMWireSession opens a pgwire connection over net.Pipe, performs a full
// RFC 5802 / RFC 7677 SCRAM-SHA-256 handshake (including server signature
// verification), and returns the ready session or an authentication error
// SQLSTATE + message if startup failed.
func dialSCRAMWireSession(
	t *testing.T,
	server *pgwire.Server,
	user, password, database string,
) (sqlDiagnosticWireSession, string, string, bool) {
	t.Helper()
	client, backend := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.ServeConn(backend)
	}()
	cleanup := func() {
		_ = client.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("pgwire SCRAM session did not close")
		}
	}
	reader := bufio.NewReader(client)

	// Send StartupMessage (protocol 3.0).
	var startup []byte
	startup = binary.BigEndian.AppendUint32(startup, 0)      // length placeholder
	startup = binary.BigEndian.AppendUint32(startup, 196608) // 3.0
	startup = append(startup, "user\x00"...)
	startup = append(startup, user...)
	startup = append(startup, 0)
	startup = append(startup, "database\x00"...)
	startup = append(startup, database...)
	startup = append(startup, 0, 0)
	binary.BigEndian.PutUint32(startup[:4], uint32(len(startup)))
	// Set both deadlines before startup. The server may close after writing
	// an error that is still buffered in reader.
	if err := client.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		cleanup()
		t.Fatal(err)
	}
	if _, err := client.Write(startup); err != nil {
		cleanup()
		t.Fatal(err)
	}

	readMsg := func() (byte, []byte) {
		t.Helper()
		var hdr [5]byte
		if _, err := io.ReadFull(reader, hdr[:]); err != nil {
			cleanup()
			t.Fatalf("readMsg(%s): %v", user, err)
		}
		n := int(binary.BigEndian.Uint32(hdr[1:])) - 4
		body := make([]byte, n)
		if _, err := io.ReadFull(reader, body); err != nil {
			cleanup()
			t.Fatalf("readMsg body(%s): %v", user, err)
		}
		return hdr[0], body
	}
	parseErr := func(body []byte) (string, string) {
		var code, msg string
		for i := 0; i < len(body) && body[i] != 0; {
			k := body[i]
			i++
			end := i
			for end < len(body) && body[end] != 0 {
				end++
			}
			val := string(body[i:end])
			if k == 'C' {
				code = val
			} else if k == 'M' {
				msg = val
			}
			i = end + 1
		}
		return code, msg
	}
	hmac256 := func(key []byte, text string) []byte {
		h := hmac.New(sha256.New, key)
		h.Write([]byte(text))
		return h.Sum(nil)
	}

	tag, body := readMsg()
	if tag == 'E' {
		code, msg := parseErr(body)
		cleanup()
		return sqlDiagnosticWireSession{}, code, msg, false
	}
	if tag != 'R' || len(body) < 4 || binary.BigEndian.Uint32(body[:4]) != 10 {
		cleanup()
		t.Fatalf("expected AuthenticationSASL, got %q (%x)", tag, body)
	}

	clientNonce := "rbacclientnonce012345"
	gs2Header := "n,,"
	clientFirstBare := "n=,r=" + clientNonce
	var saslInit []byte
	saslInit = append(saslInit, "SCRAM-SHA-256\x00"...)
	saslInit = binary.BigEndian.AppendUint32(saslInit, uint32(len(gs2Header)+len(clientFirstBare)))
	saslInit = append(saslInit, gs2Header...)
	saslInit = append(saslInit, clientFirstBare...)
	typedProtocolPipeline(client, typedProtocolFrame('p', saslInit))

	tag, body = readMsg()
	if tag == 'E' {
		code, msg := parseErr(body)
		cleanup()
		return sqlDiagnosticWireSession{}, code, msg, false
	}
	if tag != 'R' || len(body) < 4 || binary.BigEndian.Uint32(body[:4]) != 11 {
		cleanup()
		t.Fatalf("expected AuthenticationSASLContinue, got %q", tag)
	}
	serverFirst := string(body[4:])
	var nonce string
	var salt []byte
	var iterations int
	for _, part := range strings.Split(serverFirst, ",") {
		k, v, _ := strings.Cut(part, "=")
		switch k {
		case "r":
			nonce = v
		case "s":
			var err error
			salt, err = base64.StdEncoding.DecodeString(v)
			if err != nil {
				cleanup()
				t.Fatalf("decode salt: %v", err)
			}
		case "i":
			var err error
			iterations, err = strconv.Atoi(v)
			if err != nil {
				cleanup()
				t.Fatalf("parse iterations: %v", err)
			}
		}
	}

	clientFinalWithoutProof := "c=" + base64.StdEncoding.EncodeToString([]byte(gs2Header)) + ",r=" + nonce
	authMsg := clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof
	salted, err := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	if err != nil {
		cleanup()
		t.Fatalf("pbkdf2: %v", err)
	}
	clientKey := hmac256(salted, "Client Key")
	storedKey := sha256.Sum256(clientKey)
	clientSig := hmac256(storedKey[:], authMsg)
	proof := make([]byte, len(clientKey))
	for i := range proof {
		proof[i] = clientKey[i] ^ clientSig[i]
	}
	clientFinal := clientFinalWithoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)
	typedProtocolPipeline(client, typedProtocolFrame('p', []byte(clientFinal)))

	tag, body = readMsg()
	if tag == 'E' {
		code, msg := parseErr(body)
		cleanup()
		return sqlDiagnosticWireSession{}, code, msg, false
	}
	if tag != 'R' || len(body) < 4 || binary.BigEndian.Uint32(body[:4]) != 12 {
		cleanup()
		t.Fatalf("expected AuthenticationSASLFinal, got %q", tag)
	}
	serverKey := hmac256(salted, "Server Key")
	wantSig := "v=" + base64.StdEncoding.EncodeToString(hmac256(serverKey, authMsg))
	if gotSig := string(body[4:]); gotSig != wantSig {
		cleanup()
		t.Fatalf("SCRAM server signature mismatch: got %q want %q", gotSig, wantSig)
	}

	// Drain AuthenticationOk, ParameterStatus, BackendKeyData until ReadyForQuery.
	for {
		tag, body = readMsg()
		if tag == 'E' {
			code, msg := parseErr(body)
			cleanup()
			return sqlDiagnosticWireSession{}, code, msg, false
		}
		if tag == 'Z' {
			break
		}
	}
	t.Cleanup(cleanup)
	return sqlDiagnosticWireSession{conn: client, reader: reader}, "", "", true
}

func requireSCRAMSession(t *testing.T, server *pgwire.Server, user, password, db string) sqlDiagnosticWireSession {
	t.Helper()
	sess, code, msg, ok := dialSCRAMWireSession(t, server, user, password, db)
	if !ok {
		t.Fatalf("SCRAM login(%q) failed: SQLSTATE=%s %s", user, code, msg)
	}
	return sess
}

func assertWireSQLState(t *testing.T, op string, msgs map[byte][][]byte, wantCode string) {
	t.Helper()
	if len(msgs['E']) == 0 {
		t.Fatalf("%s: expected SQLSTATE %s error, got success: %v", op, wantCode, msgs)
	}
	fields := sqlDiagnosticErrorFields(t, msgs)
	if fields['C'] != wantCode {
		t.Fatalf("%s: SQLSTATE = %q (%s), want %q", op, fields['C'], fields['M'], wantCode)
	}
}

func TestPGWireRBACFullLifecycleAndEnforcement(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1

	var writeCount int
	var ddlCount int
	rbacStore := driver.NewMemoryRBACStore()
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			writeCount++
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
		},
		DDL: func(context.Context, serviceauthz.Authority, string) error {
			ddlCount++
			return nil
		},
		RBACStore:      rbacStore,
		ProcedureStore: new(procedureTestStore), // for CREATE SEQUENCE
	}
	srv, err := pgwire.NewServerWithBackend(backend, pgwire.Options{
		Auth:     pgwire.Trust(),
		Database: "app",
	})
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	sess := openSQLDiagnosticWireSession(t, srv)

	// 1. Role creation, hierarchy, cycle detection, and grants across objects.
	for _, stmt := range []string{
		`CREATE VIEW messages_v AS SELECT id, n FROM messages`,
		`CREATE SEQUENCE msg_seq`,
		`CREATE ROLE base_reader`,
		`CREATE ROLE analyst IN ROLE base_reader`,
		`CREATE USER alice WITH LOGIN CREATEROLE PASSWORD 'alice-pw' VALID UNTIL '2035-01-01T00:00:00Z' IN ROLE analyst`,
		`CREATE ROLE noinh WITH LOGIN NOINHERIT IN ROLE base_reader`,
		`CREATE ROLE builder WITH LOGIN`,
		`CREATE ROLE nopriv`,
		`CREATE ROLE r_su SUPERUSER`,
		`GRANT SELECT ON messages TO base_reader`,
		`GRANT SELECT ON messages_v TO base_reader`,
		`GRANT INSERT, UPDATE ON messages TO analyst`,
		`GRANT USAGE ON SEQUENCE msg_seq TO alice`,
		`GRANT CREATE, USAGE ON SCHEMA public TO builder`,
		`GRANT USAGE ON DATABASE app TO alice`,
	} {
		wireRequireOK(t, sess.query(t, stmt), 'I')
	}

	// Cycle detection: self, 2-cycle, 3-cycle all fail cleanly with 22023.
	assertWireSQLState(t, "self cycle", sess.query(t, `GRANT base_reader TO base_reader`), "22023")
	assertWireSQLState(t, "2-cycle", sess.query(t, `GRANT analyst TO base_reader`), "22023")
	assertWireSQLState(t, "3-cycle", sess.query(t, `GRANT alice TO base_reader`), "22023")

	// 2. Query pg_catalog.pg_roles (SELECT * and filtered) and pg_catalog.pg_auth_members.
	roleRows := wireRows(t, sess.query(t, `SELECT rolname, rolsuper, rolinherit, rolcreaterole, rolcanlogin, rolpassword FROM pg_catalog.pg_roles ORDER BY rolname`))
	if len(roleRows) != 7 {
		t.Fatalf("pg_roles rows = %v, want 7", roleRows)
	}
	if roleRows[0][0] != "alice" || roleRows[0][1] != "f" || roleRows[0][2] != "t" ||
		roleRows[0][3] != "t" || roleRows[0][4] != "t" || roleRows[0][5] != "********" {
		t.Fatalf("alice pg_roles row = %v", roleRows[0])
	}
	starRows := wireRows(t, sess.query(t, `SELECT * FROM pg_catalog.pg_roles WHERE rolname = 'alice'`))
	if len(starRows) != 1 || len(starRows[0]) != 12 || starRows[0][10] != "********" {
		t.Fatalf("SELECT * FROM pg_roles alice = %v", starRows)
	}

	amRows := wireRows(t, sess.query(t, `
		SELECT p.rolname, m.rolname
		FROM pg_catalog.pg_auth_members am
		JOIN pg_catalog.pg_roles p ON p.oid = am.roleid
		JOIN pg_catalog.pg_roles m ON m.oid = am.member
		ORDER BY m.rolname, p.rolname
	`))
	if len(amRows) != 3 {
		t.Fatalf("pg_auth_members rows = %v, want 3", amRows)
	}

	// 3. psql \du output over wire.
	duRows := wireRows(t, sess.query(t, rbacPSQLListRolesQuery))
	if len(duRows) != 7 {
		t.Fatalf("psql \\du rows = %v, want 7", duRows)
	}
	if duRows[0][0] != "alice" || duRows[0][7] != "2035-01-01T00:00:00Z" {
		t.Fatalf("psql \\du alice row = %v", duRows[0])
	}

	// 4. Enforcement as alice (transitively inherits SELECT from base_reader + INSERT/UPDATE from analyst).
	wireRequireOK(t, sess.query(t, `SET ROLE alice`), 'I')
	cuRows := wireRows(t, sess.query(t, `SELECT current_user, session_user`))
	if len(cuRows) != 1 || cuRows[0][0] != "alice" || cuRows[0][1] != "tester" {
		t.Fatalf("current_user/session_user as alice = %v, want [[alice tester]]", cuRows)
	}
	if rows := wireRows(t, sess.query(t, `SELECT id FROM messages WHERE id = 'a'`)); len(rows) != 1 {
		t.Fatalf("alice SELECT messages = %v", rows)
	}
	if rows := wireRows(t, sess.query(t, `SELECT id FROM messages_v WHERE id = 'a'`)); len(rows) != 1 {
		t.Fatalf("alice SELECT messages_v = %v", rows)
	}
	wireRequireOK(t, sess.query(t, `INSERT INTO messages (id, n) VALUES ('k2', 7)`), 'I')
	wireRequireOK(t, sess.query(t, `UPDATE messages SET n = 9 WHERE id = 'k1'`), 'I')

	// alice lacks DELETE, TRUNCATE, CREATE TABLE, and GRANT -> 42501.
	assertWireSQLState(t, "alice DELETE", sess.query(t, `DELETE FROM messages WHERE id = 'k1'`), "42501")
	assertWireSQLState(t, "alice TRUNCATE", sess.query(t, `TRUNCATE TABLE messages`), "42501")
	assertWireSQLState(t, "alice CREATE TABLE", sess.query(t, `CREATE TABLE sneaky (PRIMARY KEY (id))`), "42501")
	assertWireSQLState(t, "alice GRANT", sess.query(t, `GRANT DELETE ON messages TO alice`), "42501")

	// alice has CREATEROLE: can create a non-superuser role, CANNOT create a SUPERUSER role!
	wireRequireOK(t, sess.query(t, `CREATE ROLE delegated_user LOGIN`), 'I')
	assertWireSQLState(t, "alice CREATE SUPERUSER", sess.query(t, `CREATE ROLE hacked_su SUPERUSER`), "42501")

	// alice can SET ROLE to ancestor base_reader, cannot SET ROLE to unrelated nopriv.
	wireRequireOK(t, sess.query(t, `SET ROLE base_reader`), 'I')
	assertWireSQLState(t, "base_reader INSERT", sess.query(t, `INSERT INTO messages (id, n) VALUES ('k3', 1)`), "42501")
	assertWireSQLState(t, "base_reader SET ROLE nopriv", sess.query(t, `SET ROLE nopriv`), "42501")
	wireRequireOK(t, sess.query(t, `RESET ROLE`), 'I')

	// 5. NOINHERIT role: denied direct SELECT, allowed after SET ROLE base_reader.
	wireRequireOK(t, sess.query(t, `SET ROLE noinh`), 'I')
	assertWireSQLState(t, "noinh direct SELECT", sess.query(t, `SELECT id FROM messages`), "42501")
	wireRequireOK(t, sess.query(t, `SET ROLE base_reader`), 'I')
	if rows := wireRows(t, sess.query(t, `SELECT id FROM messages WHERE id = 'a'`)); len(rows) != 1 {
		t.Fatalf("noinh after SET ROLE base_reader = %v", rows)
	}
	wireRequireOK(t, sess.query(t, `RESET ROLE`), 'I')

	// 6. builder was granted CREATE ON SCHEMA public -> CREATE TABLE allowed!
	wireRequireOK(t, sess.query(t, `SET ROLE builder`), 'I')
	ddlBefore := ddlCount
	wireRequireOK(t, sess.query(t, `CREATE TABLE builder_tbl (PRIMARY KEY (id))`), 'I')
	if ddlCount != ddlBefore+1 {
		t.Fatalf("builder CREATE TABLE did not reach DDL handler")
	}
	wireRequireOK(t, sess.query(t, `RESET ROLE`), 'I')

	// 7. Prepared statement enforces live REVOKE immediately!
	typedProtocolPipeline(sess.conn,
		typedProtocolFrame('P', append(append(typedProtocolCString(nil, "sel_prep"), typedProtocolCString(nil, `SELECT id FROM messages WHERE id = 'a'`)...), 0, 0)),
		typedProtocolFrame('S', nil),
	)
	prepMsgs := sqlDiagnosticProtocolMessages(t, sess.conn, sess.reader)
	if len(prepMsgs['E']) != 0 {
		t.Fatalf("Parse sel_prep failed: %v", sqlDiagnosticErrorFields(t, prepMsgs))
	}
	execPrep := func() map[byte][][]byte {
		bindBody := typedProtocolCString(nil, "")
		bindBody = typedProtocolCString(bindBody, "sel_prep")
		bindBody = append(bindBody, 0, 0, 0, 0, 0, 0)
		execBody := typedProtocolCString(nil, "")
		execBody = binary.BigEndian.AppendUint32(execBody, 0)
		typedProtocolPipeline(sess.conn,
			typedProtocolFrame('B', bindBody),
			typedProtocolFrame('E', execBody),
			typedProtocolFrame('S', nil),
		)
		return sqlDiagnosticProtocolMessages(t, sess.conn, sess.reader)
	}
	wireRequireOK(t, sess.query(t, `SET ROLE base_reader`), 'I')
	if rows := wireRows(t, execPrep()); len(rows) != 1 {
		t.Fatalf("prepared SELECT before REVOKE = %v", rows)
	}
	wireRequireOK(t, sess.query(t, `RESET ROLE`), 'I')
	wireRequireOK(t, sess.query(t, `REVOKE SELECT ON messages FROM base_reader`), 'I')
	wireRequireOK(t, sess.query(t, `SET ROLE base_reader`), 'I')
	assertWireSQLState(t, "prepared SELECT after REVOKE", execPrep(), "42501")
	wireRequireOK(t, sess.query(t, `RESET ROLE`), 'I')

	// 8. DROP ROLE with dependent grants refused (2BP01), succeeds after REVOKE!
	assertWireSQLState(t, "DROP ROLE with view grant", sess.query(t, `DROP ROLE base_reader`), "2BP01")
	wireRequireOK(t, sess.query(t, `REVOKE SELECT ON messages_v FROM base_reader`), 'I')
	wireRequireOK(t, sess.query(t, `DROP ROLE base_reader`), 'I')
	wireRequireOK(t, sess.query(t, `DROP ROLE IF EXISTS base_reader`), 'I')
}

func TestPGWireRBACMultiGatewayCASConsistencyAndSCRAM(t *testing.T) {
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1

	adminVerifier, err := pgwire.NewVerifier("admin-bootstrap-pw")
	if err != nil {
		t.Fatalf("NewVerifier(admin): %v", err)
	}
	staticLookup := func(user string) (pgwire.Verifier, bool) {
		if user == "admin" {
			return adminVerifier, true
		}
		return pgwire.Verifier{}, false
	}

	makeGateway := func(store driver.RBACStore) (*PostgreSQLBackend, *pgwire.Server) {
		executor, _ := newSQLRF3TestExecutor(t)
		var backend *PostgreSQLBackend
		backend = &PostgreSQLBackend{
			ViewStore: &memoryViews{},
			Executor:  executor,
			AuthorizeCapabilities: func(id pgwire.SessionIdentity) (serviceauthz.Authority, serviceauthz.Capability, error) {
				if id.Database != "app" {
					return serviceauthz.Authority{}, 0, ErrReplicatedUnauthorized
				}
				if id.User == "admin" || backend.HasLoginRole(context.Background(), id.User) {
					return authority, serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite | serviceauthz.CapabilitySchema, nil
				}
				return serviceauthz.Authority{}, 0, ErrReplicatedUnauthorized
			},
			Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
				return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
			},
			DDL: func(context.Context, serviceauthz.Authority, string) error {
				return nil
			},
			RBACStore: store,
		}
		srv, err := pgwire.NewServerWithBackend(backend, pgwire.Options{
			Auth:     pgwire.SCRAM(backend.SCRAMVerifierLookupWithFallback(staticLookup)),
			Database: "app",
		})
		if err != nil {
			t.Fatalf("NewServerWithBackend: %v", err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		return backend, srv
	}

	// Both Gateway A and Gateway B share one durable FileRBACStore (and CAS semantics).
	rbacPath := filepath.Join(t.TempDir(), "shared-cluster.rbac")
	storeA, err := driver.NewFileRBACStore(rbacPath)
	if err != nil {
		t.Fatalf("NewFileRBACStore A: %v", err)
	}
	storeB, err := driver.NewFileRBACStore(rbacPath)
	if err != nil {
		t.Fatalf("NewFileRBACStore B: %v", err)
	}
	_, srvA := makeGateway(storeA)
	_, srvB := makeGateway(storeB)

	// 1. Admin connects to Gateway A via SCRAM, creates cluster roles + grants.
	adminA := requireSCRAMSession(t, srvA, "admin", "admin-bootstrap-pw", "app")
	for _, stmt := range []string{
		`CREATE ROLE analysts`,
		`CREATE ROLE bob WITH LOGIN PASSWORD 'bob-secret' IN ROLE analysts`,
		`CREATE ROLE nologin_user WITH NOLOGIN PASSWORD 'nope-secret'`,
		`CREATE ROLE expired_user WITH LOGIN PASSWORD 'exp-secret' VALID UNTIL '2000-01-01T00:00:00Z'`,
		`GRANT SELECT ON messages TO analysts`,
	} {
		wireRequireOK(t, adminA.query(t, stmt), 'I')
	}

	// 2. Gateway B IMMEDIATELY authenticates bob over SCRAM-SHA-256 and rejects
	// wrong password, NOLOGIN role, and expired VALID UNTIL role!
	if _, code, _, ok := dialSCRAMWireSession(t, srvB, "bob", "wrong-pw", "app"); ok || code != "28P01" {
		t.Fatalf("wrong password login = (ok=%v, code=%q), want (false, 28P01)", ok, code)
	}
	if _, code, _, ok := dialSCRAMWireSession(t, srvB, "nologin_user", "nope-secret", "app"); ok || code != "28P01" {
		t.Fatalf("NOLOGIN login = (ok=%v, code=%q), want (false, 28P01)", ok, code)
	}
	if _, code, _, ok := dialSCRAMWireSession(t, srvB, "expired_user", "exp-secret", "app"); ok || code != "28P01" {
		t.Fatalf("expired VALID UNTIL login = (ok=%v, code=%q), want (false, 28P01)", ok, code)
	}

	bobB := requireSCRAMSession(t, srvB, "bob", "bob-secret", "app")
	// Verify bob's current_user and session_user are both "bob".
	cuRows := wireRows(t, bobB.query(t, `SELECT current_user, session_user`))
	if len(cuRows) != 1 || cuRows[0][0] != "bob" || cuRows[0][1] != "bob" {
		t.Fatalf("bob current_user/session_user = %v, want [[bob bob]]", cuRows)
	}
	// bob inherits SELECT on messages on Gateway B; INSERT is denied with 42501.
	if rows := wireRows(t, bobB.query(t, `SELECT id FROM messages WHERE id = 'a'`)); len(rows) != 1 {
		t.Fatalf("bobB SELECT = %v", rows)
	}
	assertWireSQLState(t, "bobB INSERT", bobB.query(t, `INSERT INTO messages (id, n) VALUES ('x', 1)`), "42501")
	// Critical security invariant: non-superuser bob CANNOT escalate via RESET ROLE or SET ROLE NONE!
	wireRequireOK(t, bobB.query(t, `SET ROLE analysts`), 'I')
	cuRows = wireRows(t, bobB.query(t, `SELECT current_user, session_user`))
	if len(cuRows) != 1 || cuRows[0][0] != "analysts" || cuRows[0][1] != "bob" {
		t.Fatalf("bob after SET ROLE analysts = %v, want [[analysts bob]]", cuRows)
	}
	wireRequireOK(t, bobB.query(t, `RESET ROLE`), 'I')
	cuRows = wireRows(t, bobB.query(t, `SELECT current_user, session_user`))
	if len(cuRows) != 1 || cuRows[0][0] != "bob" || cuRows[0][1] != "bob" {
		t.Fatalf("bob after RESET ROLE = %v, want [[bob bob]]", cuRows)
	}
	assertWireSQLState(t, "bobB INSERT after RESET ROLE (no escalation)", bobB.query(t, `INSERT INTO messages (id, n) VALUES ('x', 1)`), "42501")

	// 3. Gateway A revokes SELECT -> Gateway B IMMEDIATELY denies bob on his existing session!
	wireRequireOK(t, adminA.query(t, `REVOKE SELECT ON messages FROM analysts`), 'I')
	assertWireSQLState(t, "bobB SELECT immediately after Gateway A REVOKE", bobB.query(t, `SELECT id FROM messages WHERE id = 'a'`), "42501")

	// Re-grant on Gateway A -> Gateway B immediately allows bob again!
	wireRequireOK(t, adminA.query(t, `GRANT SELECT ON messages TO analysts`), 'I')
	if rows := wireRows(t, bobB.query(t, `SELECT id FROM messages WHERE id = 'a'`)); len(rows) != 1 {
		t.Fatalf("bobB SELECT after re-grant = %v", rows)
	}

	// 4. Concurrent CAS mutations across Gateway A and Gateway B under -race!
	const perGateway = 6
	sessionsA := make([]sqlDiagnosticWireSession, perGateway)
	sessionsB := make([]sqlDiagnosticWireSession, perGateway)
	for i := 0; i < perGateway; i++ {
		sessionsA[i] = requireSCRAMSession(t, srvA, "admin", "admin-bootstrap-pw", "app")
		sessionsB[i] = requireSCRAMSession(t, srvB, "admin", "admin-bootstrap-pw", "app")
	}
	var wg sync.WaitGroup
	wg.Add(2 * perGateway)
	for i := 0; i < perGateway; i++ {
		i := i
		go func() {
			defer wg.Done()
			msgs := sessionsA[i].query(t, fmt.Sprintf(`CREATE ROLE gw_a_%02d LOGIN`, i))
			if len(msgs['E']) != 0 {
				t.Errorf("gw_a_%02d CREATE ROLE failed: %v", i, sqlDiagnosticErrorFields(t, msgs))
			}
		}()
		go func() {
			defer wg.Done()
			msgs := sessionsB[i].query(t, fmt.Sprintf(`CREATE ROLE gw_b_%02d LOGIN`, i))
			if len(msgs['E']) != 0 {
				t.Errorf("gw_b_%02d CREATE ROLE failed: %v", i, sqlDiagnosticErrorFields(t, msgs))
			}
		}()
	}
	wg.Wait()

	// Verify all concurrent roles committed cleanly and are visible on Gateway B!
	allRoles := wireRows(t, bobB.query(t, `SELECT rolname FROM pg_catalog.pg_roles ORDER BY rolname`))
	wantTotal := 4 + 2*perGateway
	if len(allRoles) != wantTotal {
		t.Fatalf("roles after concurrent multi-gateway CREATE = %d (%v), want %d", len(allRoles), allRoles, wantTotal)
	}

	// 5. Gateway C boots fresh after restart against the same FileRBACStore.
	storeC, err := driver.NewFileRBACStore(rbacPath)
	if err != nil {
		t.Fatalf("NewFileRBACStore C: %v", err)
	}
	_, srvC := makeGateway(storeC)
	bobC := requireSCRAMSession(t, srvC, "bob", "bob-secret", "app")
	if rows := wireRows(t, bobC.query(t, `SELECT id FROM messages WHERE id = 'a'`)); len(rows) != 1 {
		t.Fatalf("bobC SELECT after restart = %v", rows)
	}
	assertWireSQLState(t, "bobC INSERT after restart", bobC.query(t, `INSERT INTO messages (id, n) VALUES ('z', 9)`), "42501")
}

func TestPGWireRBACLiveRF3Cluster(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)

	rbacPath := filepath.Join(t.TempDir(), "live-rf3.rbac")
	rbacStore, err := driver.NewFileRBACStore(rbacPath)
	if err != nil {
		t.Fatalf("NewFileRBACStore: %v", err)
	}
	adminVerifier, err := pgwire.NewVerifier("rf3-admin-secret")
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}
	staticLookup := func(user string) (pgwire.Verifier, bool) {
		if user == "admin" {
			return adminVerifier, true
		}
		return pgwire.Verifier{}, false
	}

	var backend *PostgreSQLBackend
	backend = &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  h.executor,
		AuthorizeCapabilities: func(id pgwire.SessionIdentity) (serviceauthz.Authority, serviceauthz.Capability, error) {
			if id.Database != "app" {
				return serviceauthz.Authority{}, 0, ErrReplicatedUnauthorized
			}
			if id.User == "admin" || backend.HasLoginRole(context.Background(), id.User) {
				return h.userAuth, serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite | serviceauthz.CapabilitySchema, nil
			}
			return serviceauthz.Authority{}, 0, ErrReplicatedUnauthorized
		},
		DistributedTxn: h.coord,
		RBACStore:      rbacStore,
	}
	srv, err := pgwire.NewServerWithBackend(backend, pgwire.Options{
		Auth:     pgwire.SCRAM(backend.SCRAMVerifierLookupWithFallback(staticLookup)),
		Database: "app",
	})
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	// 1. Admin logs in via SCRAM, seeds live RF3 data across both shards, and
	// provisions cluster SQL roles + grants.
	admin := requireSCRAMSession(t, srv, "admin", "rf3-admin-secret", "app")
	wireRequireOK(t, admin.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100)`, h.leftKey)), 'I')
	wireRequireOK(t, admin.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 200)`, h.rightKey)), 'I')

	for _, stmt := range []string{
		`CREATE ROLE app_reader WITH LOGIN PASSWORD 'reader-secret'`,
		`CREATE ROLE app_writer WITH LOGIN PASSWORD 'writer-secret' IN ROLE app_reader`,
		`GRANT SELECT ON messages TO app_reader`,
		`GRANT INSERT, UPDATE ON messages TO app_writer`,
	} {
		wireRequireOK(t, admin.query(t, stmt), 'I')
	}

	// An autocommit point SELECT returns every column, alone or pipelined.
	point := `SELECT id, n FROM messages WHERE id = '` + h.rightKey + `'`
	want := [][]string{{`"` + h.rightKey + `"`, "200"}}
	if got := wireRows(t, admin.query(t, point)); !reflect.DeepEqual(got, want) {
		t.Fatalf("point SELECT = %v, want %v", got, want)
	}
	var frames [][]byte
	for _, q := range []string{
		`INSERT INTO messages (id, n) VALUES ('` + h.rightKey + `-extra', 300)`,
		point, point, point, point, `DELETE FROM messages WHERE id = '` + h.rightKey + `-extra'`,
	} {
		frames = append(frames, wireParseFrame("", q), wireBindFrame("", ""),
			wireDescribePortalFrame(""), wireExecuteFrame("", 0), wireSyncFrame())
	}
	typedProtocolPipeline(admin.conn, frames...)
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, admin.conn, admin.reader), 'I')
	for range 4 {
		if got := wireRows(t, sqlDiagnosticProtocolMessages(t, admin.conn, admin.reader)); !reflect.DeepEqual(got, want) {
			t.Fatalf("pipelined point SELECT = %v, want %v", got, want)
		}
	}
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, admin.conn, admin.reader), 'I')
	windowed := `SELECT sum(g + (SELECT MAX(n) FROM messages)) OVER () FROM generate_series(1, 2) g`
	if got := wireRows(t, admin.query(t, windowed)); !reflect.DeepEqual(got, [][]string{{"403"}, {"403"}}) {
		t.Fatalf("%s = %v", windowed, got)
	}

	// 2. app_reader authenticates via SCRAM, reads live RF3 shards, denied writes.
	reader := requireSCRAMSession(t, srv, "app_reader", "reader-secret", "app")
	rows := wireRows(t, reader.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(rows) != 2 {
		t.Fatalf("app_reader live RF3 SELECT = %v, want 2 rows", rows)
	}
	assertWireSQLState(t, "app_reader INSERT",
		reader.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s-extra', 1)`, h.leftKey)), "42501")

	// 3. app_writer authenticates via SCRAM, inherits SELECT, writes to live RF3
	// shards via UPDATE, denied DELETE, and tests SET ROLE / RESET ROLE.
	writer := requireSCRAMSession(t, srv, "app_writer", "writer-secret", "app")
	if wRows := wireRows(t, writer.query(t, `SELECT id, n FROM messages ORDER BY id`)); len(wRows) != 2 {
		t.Fatalf("app_writer inherited SELECT = %v, want 2 rows", wRows)
	}
	wireRequireOK(t, writer.query(t, fmt.Sprintf(`UPDATE messages SET n = 250 WHERE id = '%s'`, h.rightKey)), 'I')
	assertWireSQLState(t, "app_writer DELETE",
		writer.query(t, fmt.Sprintf(`DELETE FROM messages WHERE id = '%s'`, h.leftKey)), "42501")

	// Drop privileges dynamically via SET ROLE app_reader.
	wireRequireOK(t, writer.query(t, `SET ROLE app_reader`), 'I')
	cu := wireRows(t, writer.query(t, `SELECT current_user, session_user`))
	if len(cu) != 1 || cu[0][0] != "app_reader" || cu[0][1] != "app_writer" {
		t.Fatalf("SET ROLE app_reader current_user/session_user = %v", cu)
	}
	assertWireSQLState(t, "writer as app_reader UPDATE",
		writer.query(t, fmt.Sprintf(`UPDATE messages SET n = 300 WHERE id = '%s'`, h.rightKey)), "42501")

	// RESET ROLE returns to app_writer (never escalates to superuser!).
	wireRequireOK(t, writer.query(t, `RESET ROLE`), 'I')
	wireRequireOK(t, writer.query(t, fmt.Sprintf(`UPDATE messages SET n = 300 WHERE id = '%s'`, h.rightKey)), 'I')
	assertWireSQLState(t, "writer after RESET ROLE DELETE",
		writer.query(t, fmt.Sprintf(`DELETE FROM messages WHERE id = '%s'`, h.leftKey)), "42501")

	// Verify live RF3 committed value from app_reader!
	updated := wireRows(t, reader.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, h.rightKey)))
	if len(updated) != 1 || updated[0][0] != "300" {
		t.Fatalf("live RF3 updated value = %v, want [[300]]", updated)
	}

	// Verify pg_catalog.pg_roles and psql \du on the live RF3 cluster!
	pgRoles := wireRows(t, reader.query(t, `SELECT rolname, rolcanlogin, rolpassword FROM pg_catalog.pg_roles ORDER BY rolname`))
	if len(pgRoles) != 2 || pgRoles[0][0] != "app_reader" || pgRoles[0][2] != "********" ||
		pgRoles[1][0] != "app_writer" || pgRoles[1][2] != "********" {
		t.Fatalf("live RF3 pg_roles = %v", pgRoles)
	}
	du := wireRows(t, reader.query(t, rbacPSQLListRolesQuery))
	if len(du) != 2 || du[0][0] != "app_reader" || du[1][0] != "app_writer" {
		t.Fatalf("live RF3 \\du = %v", du)
	}

	// Verify COPY FROM STDIN without INSERT is rejected with 42501 before CopyIn.
	copyMsgs := reader.query(t, `COPY messages (id, n) FROM STDIN`)
	assertWireSQLState(t, "app_reader COPY FROM STDIN", copyMsgs, "42501")
	if len(copyMsgs['G']) != 0 {
		t.Fatal("live RF3 COPY FROM entered CopyIn mode despite missing INSERT privilege")
	}
}

var (
	_ pgwire.BackendStatementParseReuser              = (*postgresRBACStatement)(nil)
	_ pgwire.BackendStatementSessionLocal             = (*postgresRBACStatement)(nil)
	_ pgwire.BackendStatementRetainedBytes            = (*postgresRBACStatement)(nil)
	_ pgwire.BackendStatementParamTyper               = (*postgresRBACStatement)(nil)
	_ pgwire.BackendStatementParamTypePositioner      = (*postgresRBACStatement)(nil)
	_ pgwire.BackendStatementParamTypeTargetDefaulter = (*postgresRBACStatement)(nil)
)

// TestPostgreSQLRBACWrappedLargeValuesWritePreservesRetainedBytes verifies that
// RBAC statement wrapping forwards pgwire.BackendStatementRetainedBytes so a
// large multi-row INSERT VALUES (~300 KiB, as used by node memory qualification)
// stays under pgwire's 16 MiB prepared-input budget instead of falling back to
// the generic len(sql)*128 multiplier and failing with SQLSTATE 54000.
func TestPostgreSQLRBACWrappedLargeValuesWritePreservesRetainedBytes(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	writes := 0
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		RBACStore: driver.NewMemoryRBACStore(),
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			writes++
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 50}, nil
		},
	}

	payload := strings.Repeat("x", 6<<10)
	var b strings.Builder
	b.WriteString("INSERT INTO messages (id, v) VALUES ")
	for row := range 50 {
		if row > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "('row-%02d', '%s')", row, payload)
	}
	largeSQL := b.String()
	if len(largeSQL)*128 <= 16<<20 {
		t.Fatalf("test SQL too small to exercise 16 MiB fallback: len=%d", len(largeSQL))
	}

	session, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{User: "local"})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	stmt, err := session.Prepare(t.Context(), largeSQL)
	if err != nil {
		t.Fatalf("Prepare large VALUES with RBACStore: %v", err)
	}
	wrapped, ok := stmt.(*postgresRBACStatement)
	if !ok {
		t.Fatalf("expected *postgresRBACStatement wrapper when RBACStore is set, got %T", stmt)
	}
	retained, ok := wrapped.RetainedBytes()
	if !ok || retained <= len(largeSQL) || retained > len(largeSQL)+(4<<10) {
		t.Fatalf("RBAC wrapped RetainedBytes = (%d, %v), want exact bounded size near %d", retained, ok, len(largeSQL))
	}
	if err := stmt.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := wrapped.RetainedBytes(); ok {
		t.Fatal("closed RBAC-wrapped write still reported RetainedBytes=true")
	}

	// End-to-end extended Parse/Bind/Execute/Sync through pgwire.Server must not
	// fail with SQLSTATE 54000.
	server, err := pgwire.NewServerWithBackend(backend, pgwire.Options{
		Auth:     pgwire.Trust(),
		Database: "app",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	wire := openSQLDiagnosticWireSession(t, server)
	var parseBody []byte
	parseBody = append(parseBody, 0)
	parseBody = append(parseBody, largeSQL...)
	parseBody = append(parseBody, 0, 0, 0)
	bindBody := []byte{0, 0, 0, 0, 0, 0, 0, 0}
	execBody := []byte{0, 0, 0, 0, 0}
	typedProtocolPipeline(wire.conn,
		typedProtocolFrame('P', parseBody),
		typedProtocolFrame('B', bindBody),
		typedProtocolFrame('E', execBody),
		typedProtocolFrame('S', nil),
	)
	msgs := sqlDiagnosticProtocolMessages(t, wire.conn, wire.reader)
	wireRequireOK(t, msgs, 'I')
	if len(msgs['C']) != 1 || writes != 1 {
		t.Fatalf("extended large VALUES write: commandCompletes=%d writes=%d", len(msgs['C']), writes)
	}
}
