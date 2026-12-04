package gateway

import (
	"testing"
)

// TestPostgreSQLGatewayUnknownTableIsUndefinedTable pins that the cluster
// endpoint reports a table missing from the serving catalog as PostgreSQL's
// undefined_table (42P01), as the embedded endpoint does, for every statement
// kind and at the protocol message that first names the table: a simple
// Query, an extended Parse, a Parse followed by Describe, and a full
// Parse/Bind/Execute, both in autocommit and inside an explicit transaction
// block. Before the gateway classified the planner's miss, every one of these
// reached the client as XX000.
func TestPostgreSQLGatewayUnknownTableIsUndefinedTable(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	statements := map[string]string{
		"select":       `SELECT * FROM missing_table`,
		"select_join":  `SELECT m.id FROM messages m JOIN missing_table x ON x.id = m.id`,
		"insert":       `INSERT INTO missing_table (id, n) VALUES ('x', 1)`,
		"update":       `UPDATE missing_table SET n = 2 WHERE id = 'x'`,
		"delete":       `DELETE FROM missing_table WHERE id = 'x'`,
		"copy_to":      `COPY missing_table TO STDOUT`,
		"copy_from":    `COPY missing_table FROM STDIN`,
		"cte_dormant":  `WITH unused AS (SELECT * FROM missing_table) SELECT id FROM messages`,
		"subquery_in":  `SELECT id FROM messages WHERE id IN (SELECT id FROM missing_table)`,
		"insert_query": `INSERT INTO messages (id, n) SELECT id, n FROM missing_table`,
		// The cluster endpoint serves its built-in virtual pg_catalog tables;
		// any nonexistent catalog relation still reports undefined_table (42P01).
		"pg_catalog": `SELECT * FROM pg_catalog.pg_nonexistent_catalog`,
	}
	type protocol struct {
		name   string
		frames func(sql string) [][]byte
		// utilityDeferred marks a protocol that stops before Execute. COPY is
		// a utility statement whose table PostgreSQL resolves only at
		// Execute, so there Parse and Describe alone report nothing.
		utilityDeferred bool
	}
	protocols := []protocol{
		{name: "simple", frames: func(sql string) [][]byte {
			return [][]byte{typedProtocolFrame('Q', typedProtocolCString(nil, sql))}
		}},
		{name: "parse", utilityDeferred: true, frames: func(sql string) [][]byte {
			return [][]byte{wireParseFrame("", sql), wireSyncFrame()}
		}},
		{name: "parse_describe", utilityDeferred: true, frames: func(sql string) [][]byte {
			return [][]byte{wireParseFrame("", sql), wireDescribeStatementFrame(""), wireSyncFrame()}
		}},
		{name: "execute", frames: func(sql string) [][]byte {
			return [][]byte{wireParseFrame("", sql), wireBindFrame("", ""), wireExecuteFrame("", 0), wireSyncFrame()}
		}},
	}
	for name, sql := range statements {
		for _, proto := range protocols {
			for _, block := range []bool{false, true} {
				label := name + "/" + proto.name + "/autocommit"
				if block {
					label = name + "/" + proto.name + "/block"
				}
				t.Run(label, func(t *testing.T) {
					session := openSQLDiagnosticWireSession(t, h.server)
					if block {
						wireRequireOK(t, session.query(t, `BEGIN`), 'T')
					}
					typedProtocolPipeline(session.conn, proto.frames(sql)...)
					messages := sqlDiagnosticProtocolMessages(t, session.conn, session.reader)
					if proto.utilityDeferred && (name == "copy_to" || name == "copy_from") {
						if len(messages['E']) != 0 {
							t.Fatalf("Parse of a utility statement reported %q", wireErrorSQLState(t, messages))
						}
						return
					}
					fields := sqlDiagnosticErrorFields(t, messages)
					if fields['C'] != "42P01" {
						t.Fatalf("SQLSTATE = %q (%s), want 42P01", fields['C'], fields['M'])
					}
					want := byte('I')
					if block {
						want = 'E'
					}
					if status := wireReadyStatus(t, messages); status != want {
						t.Fatalf("ReadyForQuery status = %q, want %q", status, want)
					}
				})
			}
		}
	}
}
