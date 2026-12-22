package gateway

import (
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

const triggerGuardDDL = `CREATE TRIGGER qty_guard BEFORE INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION check_qty()`

func BenchmarkGatewayTriggerValidation(b *testing.B) {
	fn, err := sqlfunc.CompileTrigger(`BEGIN IF NEW.qty < 0 THEN RAISE EXCEPTION 'negative quantity'; END IF; RETURN NEW; END;`)
	if err != nil {
		b.Fatal(err)
	}
	name, check, err := driver.ReplicatedTriggerCheck(driver.TriggerInfo{Name: "guard", Function: "check_qty", Predicate: fn.Predicate, Message: fn.Message})
	if err != nil {
		b.Fatal(err)
	}
	compiled, err := driver.CompileClusterTableConstraints("CREATE TABLE items(id TEXT PRIMARY KEY, qty INTEGER, CONSTRAINT " + quoteSQLIdentifier(name) + " CHECK (" + check + "))")
	if err != nil {
		b.Fatal(err)
	}
	if err := compiled.ValidateCheck([]byte(`{"id":"a","qty":-1}`), query.Clock{}); err == nil {
		b.Fatal("invalid row accepted")
	}
	row := []byte(`{"id":"a","qty":12}`)
	b.ReportAllocs()
	for b.Loop() {
		if err := compiled.ValidateCheck(row, query.Clock{}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestLiveRF3PGWireTriggerRestart(t *testing.T) {
	c := newLiveRF3AlterCluster(t, `CREATE TABLE items (id TEXT PRIMARY KEY, qty INTEGER, CONSTRAINT limit_qty CHECK (qty < 99))`, `CREATE TABLE orders (id TEXT PRIMARY KEY, item_id TEXT)`)
	sess := openSQLDiagnosticWireSession(t, c.server)
	query := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	ok := func(text string) {
		t.Helper()
		wireRequireOK(t, query(text), 'I')
	}
	fail := func(text, state string) {
		t.Helper()
		if fields := sqlDiagnosticErrorFields(t, query(text)); fields['C'] != state {
			t.Fatalf("%s: got %q, want %s", text, fields, state)
		}
	}
	ok(`INSERT INTO items (id,qty) VALUES ('old',-1)`)
	fail(triggerGuardDDL, "42883")
	ok(`CREATE FUNCTION check_qty() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN IF NEW.qty < 0 THEN RAISE EXCEPTION 'negative quantity'; END IF; RETURN NEW; END; $$`)
	ok(triggerGuardDDL)
	fail(triggerGuardDDL, "42710")
	ok("CREATE OR REPLACE TRIGGER qty_guard BEFORE INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION check_qty()")
	fail("DROP FUNCTION check_qty()", "2BP01")
	fail("ALTER TABLE items DROP COLUMN qty", "2BP01")
	info, found := c.holder.Current().lookupDeclaration("items")
	if !found || len(info.Triggers) != 1 || info.Triggers[0].Name != "qty_guard" || len(info.CheckNames) != 1 || info.CheckNames[0] != "limit_qty" {
		t.Fatalf("trigger/check metadata = %+v", info)
	}
	name, _, err := driver.ReplicatedTriggerCheck(info.Triggers[0])
	if err != nil {
		t.Fatal(err)
	}
	fail("ALTER TABLE items DROP CONSTRAINT "+quoteSQLIdentifier(name), "0A000")
	keys := map[distribution.ShardID]string{}
	for i := 0; i < 100 && len(keys) < 2; i++ {
		key := fmt.Sprintf("key-%02d", i)
		if shard, ok := c.holder.Current().routeSingleKeyShard("items", distribution.NewString(key)); ok {
			keys[shard] = key
		}
	}
	if len(keys) != 2 {
		t.Fatalf("expected two shards, got %v", keys)
	}
	for _, k := range keys {
		fail(fmt.Sprintf("INSERT INTO items (id, qty) VALUES ('%s', -3)", k), "P0001")
		ok(fmt.Sprintf("INSERT INTO items (id, qty) VALUES ('%s', 1)", k))
	}
	c.restartFromDisk()
	sess = openSQLDiagnosticWireSession(t, c.server)
	if rows := wireRows(t, query("SELECT qty FROM items WHERE id = 'old'")); len(rows) != 1 || rows[0][0] != "-1" {
		t.Fatalf("historical row changed: %v", rows)
	}
	for _, k := range keys {
		fail(fmt.Sprintf("UPDATE items SET qty = -2 WHERE id = '%s'", k), "P0001")
		if rows := wireRows(t, query(fmt.Sprintf("SELECT qty FROM items WHERE id = '%s'", k))); len(rows) != 1 || rows[0][0] != "1" {
			t.Fatalf("rejected update changed %q: %v", k, rows)
		}
	}
	fail("INSERT INTO items (id,qty) VALUES ('bad',100)", "23514")
	ok("DROP TRIGGER qty_guard ON items")
	ok("DROP TRIGGER IF EXISTS qty_guard ON items")
	fail("DROP TRIGGER qty_guard ON items", "42704")
	ok("DROP FUNCTION check_qty()")
	ok("INSERT INTO items (id,qty) VALUES ('bad',-2)")
}

func TestGatewayReservedTriggerNames(t *testing.T) {
	for _, text := range []string{
		"CREATE TABLE t(id INTEGER PRIMARY KEY, CONSTRAINT __vibedb_trigger_v1_01 CHECK(id>0))",
		"CREATE TABLE t(id INTEGER PRIMARY KEY CONSTRAINT __vibedb_trigger_v1_02 CHECK(id>0))",
		"ALTER TABLE t RENAME CONSTRAINT public_check TO __vibedb_trigger_v1_01",
		"ALTER TABLE t DROP CONSTRAINT __vibedb_trigger_v1_01",
		"ALTER TABLE t ADD CONSTRAINT __vibedb_trigger_v1_01 CHECK(id>0)",
		"ALTER TABLE t ADD COLUMN n TEXT, DROP CONSTRAINT __vibedb_trigger_v1_01",
	} {
		parsed, err := sqlast.ParseStatement(text)
		if err != nil || !referencesPhysicalTrigger(parsed) {
			t.Errorf("expected reserved name in %s, parse error %v", text, err)
		}
	}
	ordinary, err := sqlast.ParseStatement("ALTER TABLE t RENAME COLUMN id TO __vibedb_trigger_v1_01")
	if err != nil || referencesPhysicalTrigger(ordinary) {
		t.Errorf("reserved constraint namespace applied to a column: %v", err)
	}
}
