package gateway

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// setTransactionStep is one statement of a SET TRANSACTION scenario and what
// PostgreSQL answers: an error SQLSTATE and message, or success with an
// optional WARNING notice and an optional single-value result.
type setTransactionStep struct {
	sql      string
	extended bool
	code     string
	message  string
	notice   string
	value    string
}

func setTransactionFields(body []byte) map[byte]string {
	fields := make(map[byte]string)
	for len(body) > 0 && body[0] != 0 {
		kind := body[0]
		body = body[1:]
		end := 0
		for end < len(body) && body[end] != 0 {
			end++
		}
		fields[kind] = string(body[:end])
		if end < len(body) {
			end++
		}
		body = body[end:]
	}
	return fields
}

func runSetTransactionStep(t *testing.T, session sqlDiagnosticWireSession, step setTransactionStep) {
	t.Helper()
	var messages map[byte][][]byte
	if step.extended {
		messages = session.extendedQuery(t, step.sql)
	} else {
		messages = session.query(t, step.sql)
	}
	errs := messages['E']
	if step.code != "" {
		if len(errs) != 1 {
			t.Fatalf("%s: ErrorResponse count = %d, want %s %q", step.sql, len(errs), step.code, step.message)
		}
		fields := setTransactionFields(errs[0])
		if fields['C'] != step.code || fields['M'] != step.message {
			t.Fatalf("%s: error = %s %q, want %s %q", step.sql, fields['C'], fields['M'], step.code, step.message)
		}
		return
	}
	if len(errs) != 0 {
		fields := setTransactionFields(errs[0])
		t.Fatalf("%s: unexpected error %s %q", step.sql, fields['C'], fields['M'])
	}
	notices := messages['N']
	if step.notice == "" && len(notices) != 0 {
		fields := setTransactionFields(notices[0])
		t.Fatalf("%s: unexpected notice %s %q", step.sql, fields['C'], fields['M'])
	}
	if step.notice != "" {
		if len(notices) != 1 {
			t.Fatalf("%s: NoticeResponse count = %d, want %q", step.sql, len(notices), step.notice)
		}
		fields := setTransactionFields(notices[0])
		if fields['S'] != "WARNING" || fields['C'] != "25P01" || fields['M'] != step.notice {
			t.Fatalf("%s: notice = %s %s %q, want WARNING 25P01 %q", step.sql, fields['S'], fields['C'], fields['M'], step.notice)
		}
	}
	if step.value != "" {
		if got := sqlDiagnosticSingleRow(t, messages); got != step.value {
			t.Fatalf("%s = %q, want %q", step.sql, got, step.value)
		}
	}
}

// TestPostgreSQLSetTransactionStateChecksMatchPostgres pins PostgreSQL's
// SET TRANSACTION rules (variable.c check_transaction_isolation,
// check_transaction_read_only and check_transaction_deferrable) on the
// embedded pgwire server and on the cluster gateway: the isolation level,
// read-write mode and DEFERRABLE are fixed once the block's first snapshot is
// taken or a savepoint is open; READ ONLY may be set at any point and keeps
// the block's work; outside a block SET TRANSACTION only warns.
func TestPostgreSQLSetTransactionStateChecksMatchPostgres(t *testing.T) {
	const (
		isolationLate   = "SET TRANSACTION ISOLATION LEVEL must be called before any query"
		isolationSub    = "SET TRANSACTION ISOLATION LEVEL must not be called in a subtransaction"
		readWriteLate   = "transaction read-write mode must be set before any query"
		readWriteSub    = "cannot set transaction read-write mode inside a read-only transaction"
		deferrableLate  = "SET TRANSACTION [NOT] DEFERRABLE must be called before any query"
		deferrableSub   = "SET TRANSACTION [NOT] DEFERRABLE cannot be called within a subtransaction"
		outsideBlock    = "SET TRANSACTION can only be used in transaction blocks"
		localOutside    = "SET LOCAL can only be used in transaction blocks"
		readOnlyRefusal = "25006"
	)
	ok := func(sql string) setTransactionStep { return setTransactionStep{sql: sql} }
	show := func(sql, value string) setTransactionStep { return setTransactionStep{sql: sql, value: value} }
	fail := func(sql, code, message string) setTransactionStep {
		return setTransactionStep{sql: sql, code: code, message: message}
	}
	rollback := ok(`ROLLBACK`)

	cases := func(key func(int) string) []struct {
		name  string
		steps []setTransactionStep
	} {
		return []struct {
			name  string
			steps []setTransactionStep
		}{
			{"isolation_after_select", []setTransactionStep{ok(`BEGIN`), ok(`SELECT 1`),
				fail(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`, "25001", isolationLate), rollback}},
			{"isolation_after_table_query", []setTransactionStep{ok(`BEGIN`), ok(`SELECT n FROM messages LIMIT 1`),
				ok(`SELECT n FROM messages LIMIT 1`),
				fail(`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`, "25001", isolationLate), rollback}},
			{"isolation_after_extended_select", []setTransactionStep{ok(`BEGIN`), {sql: `SELECT 1`, extended: true},
				fail(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`, "25001", isolationLate), rollback}},
			{"same_isolation_after_select", []setTransactionStep{ok(`BEGIN ISOLATION LEVEL REPEATABLE READ`), ok(`SELECT 1`),
				ok(`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`), show(`SHOW transaction_isolation`, "repeatable read"), rollback}},
			{"isolation_parameter_after_select", []setTransactionStep{ok(`BEGIN`), ok(`SELECT 1`),
				fail(`SET transaction_isolation = 'serializable'`, "25001", isolationLate),
				rollback, ok(`BEGIN`), ok(`SELECT 1`),
				fail(`SET LOCAL transaction_isolation = 'serializable'`, "25001", isolationLate), rollback}},
			{"isolation_before_query", []setTransactionStep{ok(`BEGIN`), show(`SHOW transaction_isolation`, "read committed"),
				ok(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`),
				show(`SHOW transaction_isolation`, "serializable"), ok(`SELECT 1`),
				ok(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`), rollback}},
			{"isolation_after_deallocate", []setTransactionStep{ok(`BEGIN`), ok(`DEALLOCATE ALL`),
				fail(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`, "25001", isolationLate), rollback,
				ok(`BEGIN`), ok(`LISTEN setfix`), ok(`UNLISTEN setfix`),
				ok(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`), rollback}},
			{"read_write_after_select", []setTransactionStep{ok(`BEGIN READ ONLY`), ok(`SELECT 1`),
				fail(`SET TRANSACTION READ WRITE`, "25001", readWriteLate), rollback,
				ok(`BEGIN READ ONLY`), ok(`SELECT 1`),
				fail(`SET transaction_read_only = off`, "25001", readWriteLate), rollback}},
			{"deferrable_after_select", []setTransactionStep{ok(`BEGIN`), ok(`SELECT 1`),
				fail(`SET TRANSACTION DEFERRABLE`, "25001", deferrableLate), rollback,
				ok(`BEGIN`), ok(`SELECT 1`), fail(`SET TRANSACTION NOT DEFERRABLE`, "25001", deferrableLate), rollback,
				ok(`BEGIN`), ok(`SELECT 1`), fail(`SET transaction_deferrable = off`, "25001", deferrableLate), rollback}},
			{"read_only_after_write_keeps_work", []setTransactionStep{ok(`BEGIN`),
				ok(fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 7)`, key(0))),
				ok(`SET TRANSACTION READ ONLY`), show(`SHOW transaction_read_only`, "on"),
				ok(`COMMIT`),
				show(fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, key(0)), "7")}},
			{"read_only_after_select_refuses_writes", []setTransactionStep{ok(`BEGIN`), ok(`SELECT 1`),
				ok(`SET TRANSACTION READ ONLY`),
				{sql: fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 8)`, key(1)), code: readOnlyRefusal,
					message: "<any>"},
				rollback}},
			{"subtransaction", []setTransactionStep{ok(`BEGIN`), ok(`SAVEPOINT s`),
				fail(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`, "25001", isolationSub),
				rollback, ok(`BEGIN READ ONLY`), ok(`SAVEPOINT s`),
				fail(`SET TRANSACTION READ WRITE`, "25001", readWriteSub),
				rollback, ok(`BEGIN`), ok(`SAVEPOINT s`), fail(`SET TRANSACTION DEFERRABLE`, "25001", deferrableSub),
				rollback, ok(`BEGIN`), ok(`SELECT 1`), ok(`SAVEPOINT s`),
				fail(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`, "25001", isolationLate),
				rollback, ok(`BEGIN`), ok(`SAVEPOINT s`), ok(`RELEASE s`),
				ok(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`), show(`SHOW transaction_isolation`, "serializable"), rollback}},
			{"read_only_savepoint_reverts", []setTransactionStep{ok(`BEGIN`), ok(`SAVEPOINT s`),
				ok(`SET TRANSACTION READ ONLY`), show(`SHOW transaction_read_only`, "on"),
				ok(`ROLLBACK TO s`), show(`SHOW transaction_read_only`, "off"),
				ok(`SET TRANSACTION READ ONLY`), ok(`RELEASE s`), show(`SHOW transaction_read_only`, "off"),
				ok(fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 9)`, key(2))), rollback}},
			{"outside_block", []setTransactionStep{
				{sql: `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`, notice: outsideBlock},
				{sql: `SET TRANSACTION READ ONLY`, notice: outsideBlock},
				ok(`SET transaction_isolation = 'serializable'`),
				{sql: `SET LOCAL transaction_read_only = on`, notice: localOutside},
				show(`SHOW transaction_isolation`, "read committed"),
				show(`SHOW transaction_read_only`, "off")}},
			{"reset_refused", []setTransactionStep{
				fail(`RESET transaction_isolation`, "0A000", `parameter "transaction_isolation" cannot be reset`)}},
		}
	}

	h := newDistributedPGWireTestHarness(t)
	clusterKeys := []string{h.leftKey, h.rightKey, h.leftKey2}

	database, err := sqldriver.Open(filepath.Join(t.TempDir(), "embedded.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	seed, err := database.NewSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Exec(t.Context(), `CREATE TABLE messages (id TEXT PRIMARY KEY, n INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Exec(t.Context(), `INSERT INTO messages (id, n) VALUES ('seed', 1)`); err != nil {
		t.Fatal(err)
	}
	_ = seed.Close()
	embedded, err := pgwire.NewServer(database, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = embedded.Close() })

	for _, route := range []struct {
		name   string
		server *pgwire.Server
		key    func(int) string
	}{
		{"embedded", embedded, func(i int) string { return fmt.Sprintf("e%d", i) }},
		{"cluster", h.server, func(i int) string { return clusterKeys[i] }},
	} {
		t.Run(route.name, func(t *testing.T) {
			for _, c := range cases(route.key) {
				t.Run(c.name, func(t *testing.T) {
					session := openSQLDiagnosticWireSession(t, route.server)
					for _, step := range c.steps {
						if step.message == "<any>" {
							messages := session.query(t, step.sql)
							if len(messages['E']) != 1 {
								t.Fatalf("%s: want %s", step.sql, step.code)
							}
							if got := setTransactionFields(messages['E'][0])['C']; got != step.code {
								t.Fatalf("%s: SQLSTATE %s, want %s", step.sql, got, step.code)
							}
							continue
						}
						runSetTransactionStep(t, session, step)
					}
				})
			}
		})
	}
}
