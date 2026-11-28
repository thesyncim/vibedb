package pgwire

import "testing"

func TestForeignKeyProtocolSQLSTATEAndCascade(t *testing.T) {
	c := connectSQLCatalog(t)

	requireWireOK(t, c.query(`CREATE TABLE fk_users (id INTEGER PRIMARY KEY, code STRING UNIQUE, non_uq INTEGER)`))

	// Invalid FK referencing non-unique column -> SQLSTATE 42830.
	expectError(t, c.query(`CREATE TABLE fk_bad (id INTEGER PRIMARY KEY, x INTEGER REFERENCES fk_users(non_uq))`), sqlstateInvalidForeignKey)

	requireWireOK(t, c.query(`CREATE TABLE fk_orders (
		id INTEGER PRIMARY KEY,
		user_id INTEGER REFERENCES fk_users(id) ON DELETE CASCADE,
		user_code STRING REFERENCES fk_users(code) ON DELETE CASCADE ON UPDATE CASCADE
	)`))

	requireWireOK(t, c.query(`INSERT INTO fk_users (id, code, non_uq) VALUES (1, 'U1', 10), (2, 'U2', 20)`))
	requireWireOK(t, c.query(`INSERT INTO fk_orders (id, user_id, user_code) VALUES (100, 1, 'U1')`))

	// Foreign key violation on INSERT -> SQLSTATE 23503.
	expectError(t, c.query(`INSERT INTO fk_orders (id, user_id, user_code) VALUES (101, 999, 'U1')`), sqlstateForeignKeyViolation)

	// Extended protocol violation -> SQLSTATE 23503.
	expectError(t, extendedSQL(c, `INSERT INTO fk_orders (id, user_id, user_code) VALUES (102, 888, 'U1')`, nil), sqlstateForeignKeyViolation)

	// ON UPDATE CASCADE over wire protocol.
	requireWireOK(t, c.query(`UPDATE fk_users SET code = 'U1-NEW' WHERE id = 1`))
	rows := queryTextRows(t, c, `SELECT user_code FROM fk_orders WHERE id = 100`)
	if len(rows) != 1 || len(rows[0]) != 1 || (rows[0][0] != "U1-NEW" && rows[0][0] != `"U1-NEW"`) {
		t.Fatalf("cascaded user_code = %q, want U1-NEW", rows)
	}

	// ON DELETE CASCADE over wire protocol.
	requireWireOK(t, c.query(`DELETE FROM fk_users WHERE id = 1`))
	afterRows := queryTextRows(t, c, `SELECT COUNT(*) FROM fk_orders`)
	if len(afterRows) != 1 || len(afterRows[0]) != 1 || afterRows[0][0] != "0" {
		t.Fatalf("fk_orders count after ON DELETE CASCADE = %q, want 0", afterRows)
	}

	// DROP TABLE RESTRICT -> SQLSTATE 2BP01.
	expectError(t, c.query(`DROP TABLE fk_users`), sqlstateDependentObjectsStillExist)

	// DROP TABLE CASCADE succeeds and removes the FK on fk_orders.
	requireWireOK(t, c.query(`DROP TABLE fk_users CASCADE`))
	requireWireOK(t, c.query(`INSERT INTO fk_orders (id, user_id, user_code) VALUES (200, 12345, 'FREE')`))
}
