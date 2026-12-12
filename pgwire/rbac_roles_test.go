package pgwire

import (
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestPGWireSCRAMVerifierEncodeParseInterop(t *testing.T) {
	v1, err := NewVerifier("hunter2-scram-pass")
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}
	encoded, err := v1.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	v2, err := ParseVerifier(encoded)
	if err != nil || !v2.Valid() {
		t.Fatalf("ParseVerifier(%q) = (%+v, %v)", encoded, v2, err)
	}
	// Cross-package interoperability: verifier created by sql/driver.HashSCRAMSHA256
	// must parse cleanly in pgwire.ParseVerifier and authenticate over SCRAM.
	driverHash, err := sqldriver.HashSCRAMSHA256("driver-created-pw")
	if err != nil {
		t.Fatalf("HashSCRAMSHA256: %v", err)
	}
	v3, err := ParseVerifier(driverHash)
	if err != nil || !v3.Valid() {
		t.Fatalf("ParseVerifier(driverHash) = (%+v, %v)", v3, err)
	}
	if _, err := ParseVerifier("md5abcdef"); err == nil {
		t.Fatal("expected invalid SCRAM prefix error")
	}
}

func TestPGWirePGRolesDuCurrentUserAndCopyRBAC(t *testing.T) {
	c := connectSQLCatalog(t)
	for _, stmt := range []string{
		`CREATE TABLE docs (id STRING PRIMARY KEY, body STRING NOT NULL)`,
		`INSERT INTO docs (id, body) VALUES ('1', 'alpha')`,
		`CREATE ROLE reader_grp`,
		`GRANT SELECT ON docs TO reader_grp`,
		`CREATE ROLE alice WITH LOGIN CREATEROLE PASSWORD 'secret-pw' VALID UNTIL '2035-01-01T00:00:00Z' IN ROLE reader_grp`,
		`CREATE ROLE su_bob WITH SUPERUSER LOGIN`,
	} {
		if msgs := c.query(stmt); has(msgs, msgErrorResponse) {
			t.Fatalf("%s: %s", stmt, formatError(find(t, msgs, msgErrorResponse).body))
		}
	}

	// 1. psql \du returns live roles with exact PostgreSQL column names and OIDs.
	expectShimResult(t, c.query(catalogQueryFor(t, `\du`, "")),
		[]string{"rolname", "rolsuper", "rolinherit", "rolcreaterole", "rolcreatedb",
			"rolcanlogin", "rolconnlimit", "rolvaliduntil", "rolreplication", "rolbypassrls"},
		[]int32{oidText, oidBool, oidBool, oidBool, oidBool, oidBool,
			oidInt8, oidText, oidBool, oidBool},
		[][]any{
			{"alice", "f", "t", "t", "f", "t", "-1", "2035-01-01T00:00:00Z", "f", "f"},
			{"reader_grp", "f", "t", "f", "f", "f", "-1", nil, "f", "f"},
			{"su_bob", "t", "t", "f", "f", "t", "-1", nil, "f", "f"},
		})

	// 2. SELECT * FROM pg_catalog.pg_roles returns masked password and live attributes.
	roleRows := rowsOf(t, c.query(`SELECT rolname, rolsuper, rolcanlogin, rolpassword FROM pg_catalog.pg_roles ORDER BY rolname`))
	if len(roleRows) != 3 {
		t.Fatalf("pg_roles rows = %q, want 3", roleRows)
	}
	if string(roleRows[0][0]) != "alice" || string(roleRows[0][3]) != "********" {
		t.Fatalf("alice pg_roles row = %q", roleRows[0])
	}

	// 3. SELECT current_user, session_user tracks SET ROLE and RESET ROLE dynamically,
	// including across a named prepared statement!
	c.send(msgParse, parseMsg("cu_stmt", `SELECT current_user, session_user`))
	c.send(msgSync, nil)
	if msgs := c.until(msgReadyForQuery); has(msgs, msgErrorResponse) {
		t.Fatalf("Parse current_user: %s", formatError(find(t, msgs, msgErrorResponse).body))
	}
	execPreparedCU := func() (string, string) {
		t.Helper()
		c.send(msgBind, bindMsg("", "cu_stmt", nil, nil, nil))
		c.send(msgExecute, executeMsg("", 0))
		c.send(msgSync, nil)
		msgs := c.until(msgReadyForQuery)
		if has(msgs, msgErrorResponse) {
			t.Fatalf("Execute cu_stmt: %s", formatError(find(t, msgs, msgErrorResponse).body))
		}
		r := rowsOf(t, msgs)
		if len(r) != 1 || len(r[0]) != 2 {
			t.Fatalf("cu_stmt rows = %q", r)
		}
		return string(r[0][0]), string(r[0][1])
	}

	cu, su := execPreparedCU()
	if cu != "tester" || su != "tester" {
		t.Fatalf("before SET ROLE: current_user=%q session_user=%q, want tester/tester", cu, su)
	}

	if msgs := c.query(`SET ROLE alice`); has(msgs, msgErrorResponse) {
		t.Fatalf("SET ROLE alice: %s", formatError(find(t, msgs, msgErrorResponse).body))
	}
	cu, su = execPreparedCU()
	if cu != "alice" || su != "tester" {
		t.Fatalf("after SET ROLE alice: current_user=%q session_user=%q, want alice/tester", cu, su)
	}

	// 4. COPY FROM STDIN without INSERT privilege fails immediately with 42501
	// BEFORE entering CopyIn mode!
	copyErrMsgs := c.query(`COPY docs (id, body) FROM STDIN`)
	if !has(copyErrMsgs, msgErrorResponse) {
		t.Fatalf("COPY FROM STDIN as alice without INSERT unexpectedly succeeded: %v", copyErrMsgs)
	}
	if code := errorFields(find(t, copyErrMsgs, msgErrorResponse).body)['C']; code != "42501" {
		t.Fatalf("COPY FROM STDIN SQLSTATE = %q, want 42501", code)
	}
	if has(copyErrMsgs, msgCopyInResponse) {
		t.Fatal("server entered CopyIn mode before enforcing INSERT privilege")
	}

	// COPY TO STDOUT with inherited SELECT succeeds!
	copyOutMsgs := c.query(`COPY docs (id, body) TO STDOUT`)
	if has(copyOutMsgs, msgErrorResponse) {
		t.Fatalf("COPY TO STDOUT as alice failed: %s", formatError(find(t, copyOutMsgs, msgErrorResponse).body))
	}
	if !has(copyOutMsgs, msgCopyOutResponse) {
		t.Fatal("COPY TO STDOUT did not emit CopyOutResponse")
	}

	if msgs := c.query(`RESET ROLE`); has(msgs, msgErrorResponse) {
		t.Fatalf("RESET ROLE: %s", formatError(find(t, msgs, msgErrorResponse).body))
	}
	cu, su = execPreparedCU()
	if cu != "tester" || su != "tester" {
		t.Fatalf("after RESET ROLE: current_user=%q session_user=%q, want tester/tester", cu, su)
	}
}
