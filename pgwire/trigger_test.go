package pgwire

import "testing"

func TestTriggerWire(t *testing.T) {
	c := connectSQLCatalog(t)
	checkRoutineTag(t, c.query("CREATE TABLE stock(id INTEGER PRIMARY KEY, qty INTEGER)"), "CREATE TABLE")
	checkRoutineTag(t, c.query(`CREATE FUNCTION check_stock() RETURNS TRIGGER LANGUAGE plpgsql AS $$
		BEGIN IF NEW.qty < 0 THEN RAISE EXCEPTION 'invalid quantity'; END IF; RETURN NEW; END $$
	`), "CREATE FUNCTION")
	checkRoutineTag(t, extendedSQL(c, `CREATE TRIGGER validate_stock BEFORE INSERT OR UPDATE ON stock FOR EACH ROW EXECUTE FUNCTION check_stock()`, nil), "CREATE TRIGGER")
	expectError(t, c.query("DROP FUNCTION check_stock()"), "2BP01")
	expectError(t, c.query("INSERT INTO stock(id,qty) VALUES (1,-5)"), "P0001")
	checkRoutineTag(t, c.query("DROP TRIGGER validate_stock ON stock"), "DROP TRIGGER")
	checkRoutineTag(t, extendedSQL(c, "DROP FUNCTION check_stock()", nil), "DROP FUNCTION")
}
