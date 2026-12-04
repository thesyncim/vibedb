package gateway

import (
	"strings"
	"testing"
)

func TestPostgreSQLClusterQueryablePGCatalogTables(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	session := openSQLDiagnosticWireSession(t, h.server)

	// Query pg_catalog.pg_class joined to pg_catalog.pg_namespace directly over cluster pgwire.
	msgs := session.query(t, `SELECT c.relname, n.nspname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid WHERE c.relkind = 'r' ORDER BY c.relname`)
	if len(msgs['E']) != 0 {
		t.Fatalf("pg_class JOIN pg_namespace failed: %+v", sqlDiagnosticErrorFields(t, msgs))
	}
	if len(msgs['D']) == 0 {
		t.Fatal("pg_class JOIN pg_namespace returned 0 rows, want declared cluster tables")
	}

	// Query pg_catalog.pg_attribute inside an explicit BEGIN transaction block.
	wireRequireOK(t, session.query(t, `BEGIN`), 'T')
	attrMsgs := session.query(t, `SELECT a.attname FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON a.attrelid = c.oid WHERE c.relname = 'messages' AND a.attnum > 0 ORDER BY a.attnum`)
	if len(attrMsgs['E']) != 0 {
		t.Fatalf("pg_attribute query inside BEGIN failed: %+v", sqlDiagnosticErrorFields(t, attrMsgs))
	}
	if len(attrMsgs['D']) == 0 {
		t.Fatal("pg_attribute query returned 0 rows for messages")
	}
	wireRequireOK(t, session.query(t, `COMMIT`), 'I')

	// Built-in pg_type catalog table is queryable too.
	typeMsgs := session.query(t, `SELECT typname FROM pg_catalog.pg_type WHERE oid = 2950`)
	if len(typeMsgs['E']) != 0 || len(typeMsgs['D']) != 1 || !strings.Contains(string(typeMsgs['D'][0]), "uuid") {
		t.Fatalf("pg_type(2950) = %q err=%v, want uuid", typeMsgs['D'], typeMsgs['E'])
	}
}
