package pgwire

import "testing"

func TestAlterTableAddColumnProtocol(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(
		`CREATE TABLE alter_wire_docs (id STRING PRIMARY KEY)`,
	))

	simple := c.query(
		`ALTER TABLE alter_wire_docs ADD COLUMN note STRING`,
	)
	requireWireOK(t, simple)
	if got := commandTagOf(t, simple); got != "ALTER TABLE" {
		t.Fatalf("simple ALTER TABLE tag = %q, want ALTER TABLE", got)
	}

	extended := extendedSQL(c,
		`ALTER TABLE alter_wire_docs ADD COLUMN score INTEGER`, nil,
	)
	requireWireOK(t, extended)
	if got := commandTagOf(t, extended); got != "ALTER TABLE" {
		t.Fatalf("extended ALTER TABLE tag = %q, want ALTER TABLE", got)
	}

	duplicate := c.query(
		`ALTER TABLE alter_wire_docs ADD COLUMN score INTEGER`,
	)
	expectError(t, duplicate, sqlstateDuplicateColumn)
	if has(duplicate, msgCommandComplete) {
		t.Fatalf("duplicate ALTER TABLE emitted CommandComplete: %s", tags(duplicate))
	}

	ifNotExists := c.query(
		`ALTER TABLE alter_wire_docs ADD COLUMN IF NOT EXISTS score STRING NOT NULL`,
	)
	requireWireOK(t, ifNotExists)
	if got := commandTagOf(t, ifNotExists); got != "ALTER TABLE" {
		t.Fatalf("ALTER TABLE IF NOT EXISTS tag = %q, want ALTER TABLE", got)
	}
	insertAfterNoOp := c.query(
		`INSERT INTO alter_wire_docs (id, score) VALUES ('kept', 7)`,
	)
	requireWireOK(t, insertAfterNoOp)
	if got := commandTagOf(t, insertAfterNoOp); got != "INSERT 0 1" {
		t.Fatalf("insert after ALTER TABLE no-op tag = %q, want INSERT 0 1", got)
	}

	// Transactional ALTER TABLE succeeds inside BEGIN and discards cleanly on ROLLBACK.
	assertReadyStatus(t, requireQueryReady(t, c, `BEGIN`), statusInTx)
	inTransaction := c.query(
		`ALTER TABLE alter_wire_docs ADD COLUMN tx_only STRING`,
	)
	requireWireOK(t, inTransaction)
	if got := commandTagOf(t, inTransaction); got != "ALTER TABLE" {
		t.Fatalf("in-transaction ALTER TABLE tag = %q, want ALTER TABLE", got)
	}
	assertReadyStatus(t, inTransaction, statusInTx)
	assertReadyStatus(t, requireQueryReady(t, c, `ROLLBACK`), statusIdle)

	// The rolled-back transaction must not have changed the table schema.
	afterRollback := c.query(
		`ALTER TABLE alter_wire_docs ADD COLUMN tx_only STRING`,
	)
	requireWireOK(t, afterRollback)
	if got := commandTagOf(t, afterRollback); got != "ALTER TABLE" {
		t.Fatalf("post-rollback ALTER TABLE tag = %q, want ALTER TABLE", got)
	}

	// READ ONLY transactions still refuse ALTER TABLE with 25006.
	assertReadyStatus(t, requireQueryReady(t, c, `BEGIN READ ONLY`), statusInTx)
	inReadOnly := c.query(
		`ALTER TABLE alter_wire_docs ADD COLUMN ro_only STRING`,
	)
	expectError(t, inReadOnly, sqlstateReadOnlyTransaction)
	if has(inReadOnly, msgCommandComplete) {
		t.Fatalf("read-only in-transaction ALTER TABLE emitted CommandComplete: %s",
			tags(inReadOnly))
	}
	assertReadyStatus(t, inReadOnly, statusFailedT)
	assertReadyStatus(t, requireQueryReady(t, c, `ROLLBACK`), statusIdle)
}
