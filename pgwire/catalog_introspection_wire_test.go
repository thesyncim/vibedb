package pgwire

import (
	"fmt"
	"sync"
	"testing"
)

func TestCatalogSequencesVirtualViews(t *testing.T) {
	c := connectSQLCatalog(t)

	// Empty state: both views return 0 rows cleanly.
	if rows := rowsOf(t, requireSelect(t, c, `SELECT sequencename FROM pg_catalog.pg_sequences`)); len(rows) != 0 {
		t.Fatalf("empty pg_sequences = %v, want 0 rows", rows)
	}
	if rows := rowsOf(t, requireSelect(t, c, `SELECT sequence_name FROM information_schema.sequences`)); len(rows) != 0 {
		t.Fatalf("empty information_schema.sequences = %v, want 0 rows", rows)
	}

	// Standalone sequence with custom options.
	requireWireOK(t, c.query(`CREATE SEQUENCE order_num_seq START WITH 100 INCREMENT BY 5 MINVALUE 10 MAXVALUE 500 CACHE 4 CYCLE`))

	pgSeqRows := rowsOf(t, requireSelect(t, c, `
		SELECT schemaname, sequencename, data_type, start_value, min_value, max_value, increment_by, cycle, cache_size, last_value
		FROM pg_catalog.pg_sequences
		WHERE sequencename = 'order_num_seq'
	`))
	if len(pgSeqRows) != 1 {
		t.Fatalf("pg_sequences rows = %d, want 1", len(pgSeqRows))
	}
	r := pgSeqRows[0]
	wantPrefix := []string{"public", "order_num_seq", "bigint", "100", "10", "500", "5", "true", "4"}
	for i, w := range wantPrefix {
		if string(r[i]) != w {
			t.Fatalf("pg_sequences col[%d] = %q, want %q", i, string(r[i]), w)
		}
	}
	if r[9] != nil {
		t.Fatalf("pg_sequences last_value before nextval = %q, want NULL", string(r[9]))
	}

	// information_schema.sequences check.
	infoSeqRows := queryTextRows(t, c, `
		SELECT sequence_schema, sequence_name, data_type, numeric_precision, start_value, minimum_value, maximum_value, increment, cycle_option
		FROM information_schema.sequences
		WHERE sequence_schema = 'public' AND sequence_name = 'order_num_seq'
	`)
	wantInfo := []string{"public", "order_num_seq", "bigint", "64", "100", "10", "500", "5", "YES"}
	if len(infoSeqRows) != 1 {
		t.Fatalf("information_schema.sequences rows = %v, want 1 row", infoSeqRows)
	}
	for i, w := range wantInfo {
		if infoSeqRows[0][i] != w {
			t.Fatalf("information_schema.sequences col[%d] = %q, want %q", i, infoSeqRows[0][i], w)
		}
	}

	// Advance sequence and verify live last_value in pg_sequences.
	if rows := queryTextRows(t, c, `SELECT nextval('order_num_seq')`); len(rows) != 1 || rows[0][0] != "100" {
		t.Fatalf("nextval = %v, want [[100]]", rows)
	}
	lastRows := rowsOf(t, requireSelect(t, c, `SELECT last_value FROM pg_sequences WHERE sequencename = 'order_num_seq'`))
	if len(lastRows) != 1 || lastRows[0][0] == nil || string(lastRows[0][0]) != "100" {
		t.Fatalf("pg_sequences last_value after nextval = %v, want 100", lastRows)
	}

	// ALTER SEQUENCE RESTART resets last_value to NULL and updates max_value.
	requireWireOK(t, c.query(`ALTER SEQUENCE order_num_seq MAXVALUE 999 RESTART WITH 200`))
	afterAlter := rowsOf(t, requireSelect(t, c, `SELECT max_value, last_value FROM pg_catalog.pg_sequences WHERE sequencename = 'order_num_seq'`))
	if len(afterAlter) != 1 || string(afterAlter[0][0]) != "999" || afterAlter[0][1] != nil {
		t.Fatalf("pg_sequences after ALTER RESTART = %v, want max_value=999, last_value=NULL", afterAlter)
	}
	if rows := queryTextRows(t, c, `SELECT nextval('order_num_seq')`); len(rows) != 1 || rows[0][0] != "200" {
		t.Fatalf("nextval after RESTART = %v, want [[200]]", rows)
	}
	afterNext := rowsOf(t, requireSelect(t, c, `SELECT last_value FROM pg_catalog.pg_sequences WHERE sequencename = 'order_num_seq'`))
	if len(afterNext) != 1 || afterNext[0][0] == nil || string(afterNext[0][0]) != "200" {
		t.Fatalf("pg_sequences last_value after RESTART+nextval = %v, want 200", afterNext)
	}

	// Owned sequences from SERIAL and IDENTITY columns.
	requireWireOK(t, c.query(`CREATE TABLE seq_serial_t (id SERIAL PRIMARY KEY, name TEXT)`))
	requireWireOK(t, c.query(`CREATE TABLE seq_ident_t (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 2) PRIMARY KEY, name TEXT)`))

	allSeqNames := queryTextRows(t, c, `SELECT sequencename, data_type FROM pg_catalog.pg_sequences ORDER BY sequencename`)
	wantAll := [][]string{
		{"order_num_seq", "bigint"},
		{"seq_ident_t_id_seq", "bigint"},
		{"seq_serial_t_id_seq", "integer"},
	}
	if len(allSeqNames) != len(wantAll) {
		t.Fatalf("all pg_sequences = %v, want %v", allSeqNames, wantAll)
	}
	for i := range wantAll {
		if allSeqNames[i][0] != wantAll[i][0] || allSeqNames[i][1] != wantAll[i][1] {
			t.Fatalf("all pg_sequences[%d] = %v, want %v", i, allSeqNames[i], wantAll[i])
		}
	}

	// DROP SEQUENCE and DROP TABLE remove their sequences.
	requireWireOK(t, c.query(`DROP SEQUENCE order_num_seq`))
	requireWireOK(t, c.query(`DROP TABLE seq_serial_t`))
	remaining := queryTextRows(t, c, `SELECT sequencename FROM pg_catalog.pg_sequences ORDER BY sequencename`)
	if len(remaining) != 1 || remaining[0][0] != "seq_ident_t_id_seq" {
		t.Fatalf("remaining pg_sequences after drops = %v, want [[seq_ident_t_id_seq]]", remaining)
	}
}

func TestCatalogForeignKeysAndConstraintsVirtualViews(t *testing.T) {
	c := connectSQLCatalog(t)

	requireWireOK(t, c.query(`
		CREATE TABLE fk_cat_users (
			id INTEGER PRIMARY KEY,
			email TEXT UNIQUE,
			age INTEGER CHECK (age >= 0)
		)
	`))
	requireWireOK(t, c.query(`
		CREATE TABLE fk_cat_orders (
			id INTEGER PRIMARY KEY,
			user_id INTEGER NOT NULL REFERENCES fk_cat_users(id) ON UPDATE RESTRICT ON DELETE CASCADE,
			user_email TEXT REFERENCES fk_cat_users(email) ON UPDATE CASCADE ON DELETE SET NULL,
			amount INTEGER CHECK (amount > 0),
			CONSTRAINT fk_cat_orders_custom_fk FOREIGN KEY (user_id) REFERENCES fk_cat_users(id) ON UPDATE NO ACTION ON DELETE SET DEFAULT
		)
	`))

	// information_schema.table_constraints
	tcRows := queryTextRows(t, c, `
		SELECT constraint_name, constraint_type
		FROM information_schema.table_constraints
		WHERE table_schema = 'public' AND table_name = 'fk_cat_orders'
		ORDER BY constraint_name
	`)
	wantTC := map[string]string{
		"fk_cat_orders_pkey":            "PRIMARY KEY",
		"fk_cat_orders_user_id_fkey":    "FOREIGN KEY",
		"fk_cat_orders_user_email_fkey": "FOREIGN KEY",
		"fk_cat_orders_custom_fk":       "FOREIGN KEY",
		"fk_cat_orders_amount_check":    "CHECK",
	}
	if len(tcRows) != len(wantTC) {
		t.Fatalf("table_constraints(fk_cat_orders) = %v, want %d rows (%v)", tcRows, len(wantTC), wantTC)
	}
	for _, row := range tcRows {
		if wantType, ok := wantTC[row[0]]; !ok || row[1] != wantType {
			t.Fatalf("unexpected constraint row %v; want map %v", row, wantTC)
		}
	}

	// Also verify UNIQUE + CHECK on parent table.
	parentTC := queryTextRows(t, c, `
		SELECT constraint_type
		FROM information_schema.table_constraints
		WHERE table_name = 'fk_cat_users'
		ORDER BY constraint_type
	`)
	wantParentTypes := []string{"CHECK", "PRIMARY KEY", "UNIQUE"}
	if len(parentTC) != len(wantParentTypes) {
		t.Fatalf("table_constraints(fk_cat_users) = %v, want %v", parentTC, wantParentTypes)
	}
	for i, w := range wantParentTypes {
		if parentTC[i][0] != w {
			t.Fatalf("table_constraints(fk_cat_users)[%d] = %q, want %q", i, parentTC[i][0], w)
		}
	}

	// information_schema.key_column_usage
	kcuRows := rowsOf(t, requireSelect(t, c, `
		SELECT constraint_name, column_name, ordinal_position, position_in_unique_constraint
		FROM information_schema.key_column_usage
		WHERE table_name = 'fk_cat_orders'
		ORDER BY constraint_name
	`))
	if len(kcuRows) != 4 {
		t.Fatalf("key_column_usage(fk_cat_orders) count = %d, want 4", len(kcuRows))
	}
	for _, row := range kcuRows {
		cName := string(row[0])
		if cName == "fk_cat_orders_pkey" {
			if string(row[1]) != "id" || string(row[2]) != "1" || row[3] != nil {
				t.Fatalf("PK key_column_usage = %v, want col=id ord=1 pos_in_unique=NULL", row)
			}
		} else {
			if string(row[2]) != "1" || row[3] == nil || string(row[3]) != "1" {
				t.Fatalf("FK key_column_usage(%s) = %v, want ord=1 pos_in_unique=1", cName, row)
			}
		}
	}

	// information_schema.referential_constraints
	rcRows := queryTextRows(t, c, `
		SELECT constraint_name, unique_constraint_name, match_option, update_rule, delete_rule
		FROM information_schema.referential_constraints
		ORDER BY constraint_name
	`)
	wantRC := [][]string{
		{"fk_cat_orders_custom_fk", "fk_cat_users_pkey", "NONE", "NO ACTION", "SET DEFAULT"},
		{"fk_cat_orders_user_email_fkey", "fk_cat_users_email_key", "NONE", "CASCADE", "SET NULL"},
		{"fk_cat_orders_user_id_fkey", "fk_cat_users_pkey", "NONE", "RESTRICT", "CASCADE"},
	}
	if len(rcRows) != len(wantRC) {
		t.Fatalf("referential_constraints = %v, want %v", rcRows, wantRC)
	}
	for i := range wantRC {
		for j := range wantRC[i] {
			if rcRows[i][j] != wantRC[i][j] {
				t.Fatalf("referential_constraints[%d][%d] = %q, want %q (all=%v)", i, j, rcRows[i][j], wantRC[i][j], rcRows)
			}
		}
	}

	// ALTER TABLE DROP CONSTRAINT removes it from all constraint views.
	requireWireOK(t, c.query(`ALTER TABLE fk_cat_orders DROP CONSTRAINT fk_cat_orders_custom_fk`))
	afterDropRC := queryTextRows(t, c, `SELECT constraint_name FROM information_schema.referential_constraints ORDER BY constraint_name`)
	if len(afterDropRC) != 2 {
		t.Fatalf("referential_constraints after DROP CONSTRAINT = %v, want 2 rows", afterDropRC)
	}

	// DROP TABLE CASCADE removes remaining referencing FKs on fk_cat_orders.
	requireWireOK(t, c.query(`DROP TABLE fk_cat_users CASCADE`))
	afterCascadeRC := queryTextRows(t, c, `SELECT constraint_name FROM information_schema.referential_constraints`)
	if len(afterCascadeRC) != 0 {
		t.Fatalf("referential_constraints after DROP TABLE CASCADE = %v, want 0 rows", afterCascadeRC)
	}
}

func TestCatalogColumnsGeneratedAndIdentityMetadata(t *testing.T) {
	c := connectSQLCatalog(t)

	requireWireOK(t, c.query(`
		CREATE TABLE col_meta_items (
			id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			ext_id BIGINT GENERATED BY DEFAULT AS IDENTITY,
			serial_id SERIAL,
			price INTEGER NOT NULL DEFAULT 10,
			qty INTEGER NOT NULL,
			total INTEGER GENERATED ALWAYS AS (price * qty) STORED
		)
	`))

	rows := rowsOf(t, requireSelect(t, c, `
		SELECT column_name, column_default, is_identity, identity_generation, is_generated, generation_expression
		FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'col_meta_items'
		ORDER BY column_name
	`))
	byCol := make(map[string]decodedRow, len(rows))
	for _, r := range rows {
		byCol[string(r[0])] = r
	}

	// id: GENERATED ALWAYS AS IDENTITY
	if r := byCol["id"]; r == nil || string(r[2]) != "YES" || string(r[3]) != "ALWAYS" || string(r[4]) != "NEVER" || r[5] != nil {
		t.Fatalf("id column metadata = %v, want is_identity=YES identity_generation=ALWAYS is_generated=NEVER", r)
	}
	// ext_id: GENERATED BY DEFAULT AS IDENTITY
	if r := byCol["ext_id"]; r == nil || string(r[2]) != "YES" || string(r[3]) != "BY DEFAULT" || string(r[4]) != "NEVER" {
		t.Fatalf("ext_id column metadata = %v, want is_identity=YES identity_generation=BY DEFAULT", r)
	}
	// serial_id: SERIAL -> nextval default, not identity, not generated
	if r := byCol["serial_id"]; r == nil || r[1] == nil || string(r[1]) != "nextval('col_meta_items_serial_id_seq'::regclass)" || string(r[2]) != "NO" || string(r[4]) != "NEVER" {
		t.Fatalf("serial_id column metadata = %v, want default=nextval(...) is_identity=NO is_generated=NEVER", r)
	}
	// price: explicit DEFAULT 10
	if r := byCol["price"]; r == nil || r[1] == nil || string(r[1]) != "10" || string(r[2]) != "NO" || string(r[4]) != "NEVER" {
		t.Fatalf("price column metadata = %v, want default=10 is_identity=NO is_generated=NEVER", r)
	}
	// total: GENERATED ALWAYS AS (price * qty) STORED
	if r := byCol["total"]; r == nil || string(r[2]) != "NO" || r[3] != nil || string(r[4]) != "ALWAYS" || r[5] == nil || string(r[5]) == "" {
		t.Fatalf("total column metadata = %v, want is_generated=ALWAYS with non-empty generation_expression", r)
	}

	// WHERE is_generated = 'ALWAYS' AND generation_expression IS NOT NULL
	genOnly := queryTextRows(t, c, `
		SELECT column_name
		FROM information_schema.columns
		WHERE table_name = 'col_meta_items' AND is_generated = 'ALWAYS' AND generation_expression IS NOT NULL
	`)
	if len(genOnly) != 1 || genOnly[0][0] != "total" {
		t.Fatalf("generated columns filter = %v, want [[total]]", genOnly)
	}

	// ALTER TABLE ADD COLUMN ... GENERATED ALWAYS AS (...) STORED
	requireWireOK(t, c.query(`ALTER TABLE col_meta_items ADD COLUMN double_price INTEGER GENERATED ALWAYS AS (price * 2) STORED`))
	genAfterAlter := queryTextRows(t, c, `
		SELECT column_name
		FROM information_schema.columns
		WHERE table_name = 'col_meta_items' AND is_generated = 'ALWAYS'
		ORDER BY column_name
	`)
	if len(genAfterAlter) != 2 || genAfterAlter[0][0] != "double_price" || genAfterAlter[1][0] != "total" {
		t.Fatalf("generated columns after ALTER TABLE = %v, want [[double_price] [total]]", genAfterAlter)
	}
}

func TestCatalogIntrospectionEdgeCases(t *testing.T) {
	c := connectSQLCatalog(t)

	// 1. ALTER SEQUENCE ... RESTART without prior pg_sequences query must not leak stale currval.
	requireWireOK(t, c.query(`CREATE SEQUENCE public.restart_unprobed_seq START WITH 1 INCREMENT BY 1 CYCLE`))
	if rows := queryTextRows(t, c, `SELECT nextval('restart_unprobed_seq')`); len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("nextval(restart_unprobed_seq) = %v, want [[1]]", rows)
	}
	requireWireOK(t, c.query(`ALTER SEQUENCE public.restart_unprobed_seq RESTART WITH 50`))
	afterRestart := rowsOf(t, requireSelect(t, c, `
		SELECT sequencename, last_value
		FROM pg_catalog.pg_sequences
		WHERE sequencename = 'restart_unprobed_seq'
	`))
	if len(afterRestart) != 1 || afterRestart[0][1] != nil {
		t.Fatalf("pg_sequences after unprobed RESTART = %v, want last_value=NULL", afterRestart)
	}

	// 2. SQL NULL three-valued logic in WHERE: = '' and != / <> must NOT match NULL rows.
	if rows := rowsOf(t, requireSelect(t, c, `SELECT sequencename FROM pg_catalog.pg_sequences WHERE last_value <> '1'`)); len(rows) != 0 {
		t.Fatalf("WHERE last_value <> '1' matched NULL row: %v", rows)
	}
	if rows := rowsOf(t, requireSelect(t, c, `SELECT sequencename FROM pg_catalog.pg_sequences WHERE last_value = ''`)); len(rows) != 0 {
		t.Fatalf("WHERE last_value = '' matched NULL row: %v", rows)
	}

	// 3. Unquoted boolean and integer literals in WHERE clauses.
	if rows := queryTextRows(t, c, `SELECT sequencename FROM pg_catalog.pg_sequences WHERE cycle = true AND increment_by = 1`); len(rows) != 1 || rows[0][0] != "restart_unprobed_seq" {
		t.Fatalf("WHERE cycle = true AND increment_by = 1 = %v, want [[restart_unprobed_seq]]", rows)
	}
	requireWireOK(t, c.query(`DROP SEQUENCE public.restart_unprobed_seq`))

	// 4. Composite FK with swapped column order + public.-qualified REFERENCES + parent RENAME COLUMN.
	requireWireOK(t, c.query(`
		CREATE TABLE comp_parent (
			id INTEGER PRIMARY KEY,
			a INTEGER NOT NULL,
			b INTEGER NOT NULL,
			code TEXT UNIQUE,
			UNIQUE (a, b)
		)
	`))
	requireWireOK(t, c.query(`
		CREATE TABLE comp_child (
			id INTEGER PRIMARY KEY,
			x INTEGER,
			y INTEGER,
			p_code TEXT REFERENCES public.comp_parent(code),
			CONSTRAINT comp_child_ab_fk FOREIGN KEY (x, y) REFERENCES public.comp_parent (b, a)
		)
	`))

	// referential_constraints must resolve comp_parent_a_b_key even though FK lists (b, a).
	rcRows := queryTextRows(t, c, `
		SELECT constraint_name, unique_constraint_name
		FROM information_schema.referential_constraints
		ORDER BY constraint_name
	`)
	wantRC := [][]string{
		{"comp_child_ab_fk", "comp_parent_a_b_key"},
		{"comp_child_p_code_fkey", "comp_parent_code_key"},
	}
	if len(rcRows) != len(wantRC) {
		t.Fatalf("referential_constraints = %v, want %v", rcRows, wantRC)
	}
	for i := range wantRC {
		if rcRows[i][0] != wantRC[i][0] || rcRows[i][1] != wantRC[i][1] {
			t.Fatalf("referential_constraints[%d] = %v, want %v", i, rcRows[i], wantRC[i])
		}
	}

	// key_column_usage must report position_in_unique_constraint = 2 for x (ref b) and 1 for y (ref a).
	kcuRows := queryTextRows(t, c, `
		SELECT column_name, ordinal_position, position_in_unique_constraint
		FROM information_schema.key_column_usage
		WHERE table_name = 'comp_child' AND constraint_name = 'comp_child_ab_fk'
		ORDER BY ordinal_position
	`)
	wantKCU := [][]string{
		{"x", "1", "2"},
		{"y", "2", "1"},
	}
	if len(kcuRows) != len(wantKCU) {
		t.Fatalf("key_column_usage(comp_child_ab_fk) = %v, want %v", kcuRows, wantKCU)
	}
	for i := range wantKCU {
		if kcuRows[i][0] != wantKCU[i][0] || kcuRows[i][1] != wantKCU[i][1] || kcuRows[i][2] != wantKCU[i][2] {
			t.Fatalf("key_column_usage[%d] = %v, want %v", i, kcuRows[i], wantKCU[i])
		}
	}
	// Unquoted integer filter on ordinal_position.
	kcuOrd1 := queryTextRows(t, c, `
		SELECT column_name
		FROM information_schema.key_column_usage
		WHERE table_name = 'comp_child' AND constraint_name = 'comp_child_ab_fk' AND ordinal_position = 1
	`)
	if len(kcuOrd1) != 1 || kcuOrd1[0][0] != "x" {
		t.Fatalf("key_column_usage ordinal_position = 1: %v, want [[x]]", kcuOrd1)
	}

	// ALTER TABLE parent RENAME COLUMN keeps referential_constraints pointing at comp_parent_code_key.
	requireWireOK(t, c.query(`ALTER TABLE comp_parent RENAME COLUMN code TO ext_code`))
	rcAfterRename := queryTextRows(t, c, `
		SELECT constraint_name, unique_constraint_name
		FROM information_schema.referential_constraints
		WHERE constraint_name = 'comp_child_p_code_fkey'
	`)
	if len(rcAfterRename) != 1 || rcAfterRename[0][1] != "comp_parent_code_key" {
		t.Fatalf("referential_constraints after parent RENAME COLUMN = %v, want comp_parent_code_key", rcAfterRename)
	}

	// 5. ALTER TABLE ADD COLUMN IF NOT EXISTS on an existing column must not overwrite default or add a phantom sequence.
	requireWireOK(t, c.query(`CREATE TABLE ine_tbl (id SERIAL PRIMARY KEY, v INTEGER DEFAULT 7)`))
	requireWireOK(t, c.query(`ALTER TABLE ine_tbl ADD COLUMN IF NOT EXISTS v INTEGER DEFAULT 999`))
	requireWireOK(t, c.query(`ALTER TABLE ine_tbl ADD COLUMN IF NOT EXISTS id SERIAL`))
	ineDefault := queryTextRows(t, c, `
		SELECT column_default
		FROM information_schema.columns
		WHERE table_name = 'ine_tbl' AND column_name = 'v'
	`)
	if len(ineDefault) != 1 || ineDefault[0][0] != "7" {
		t.Fatalf("column_default after ADD COLUMN IF NOT EXISTS = %v, want [[7]]", ineDefault)
	}
	ineSeqs := queryTextRows(t, c, `SELECT sequencename FROM pg_catalog.pg_sequences ORDER BY sequencename`)
	if len(ineSeqs) != 1 || ineSeqs[0][0] != "ine_tbl_id_seq" {
		t.Fatalf("pg_sequences after ADD COLUMN IF NOT EXISTS id SERIAL = %v, want [[ine_tbl_id_seq]]", ineSeqs)
	}

	// NULL != predicate on information_schema.columns must not match NULL generation_expression.
	if rows := queryTextRows(t, c, `
		SELECT column_name
		FROM information_schema.columns
		WHERE table_name = 'ine_tbl' AND generation_expression != 'foo'
	`); len(rows) != 0 {
		t.Fatalf("WHERE generation_expression != 'foo' matched NULL rows: %v", rows)
	}
}

func TestCatalogConcurrentDDLAndIntrospection(t *testing.T) {
	_, srv := connectSQLCatalogWithServer(t)
	const workers = 4
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c := dial(t, srv)
			c.startup(map[string]string{"user": "tester", "database": "vibedb"})

			seqName := fmt.Sprintf("conc_seq_%d", id)
			tblName := fmt.Sprintf("conc_tbl_%d", id)

			for _, q := range []string{
				fmt.Sprintf(`CREATE SEQUENCE %s START WITH 1`, seqName),
				fmt.Sprintf(`CREATE TABLE %s (id SERIAL PRIMARY KEY, val INTEGER DEFAULT %d)`, tblName, id),
				`SELECT sequencename, last_value FROM pg_catalog.pg_sequences`,
				`SELECT sequence_name FROM information_schema.sequences`,
				`SELECT constraint_name FROM information_schema.table_constraints`,
				`SELECT column_name FROM information_schema.key_column_usage`,
				`SELECT constraint_name FROM information_schema.referential_constraints`,
				`SELECT column_name, is_generated, is_identity FROM information_schema.columns`,
				fmt.Sprintf(`DROP TABLE %s`, tblName),
				fmt.Sprintf(`DROP SEQUENCE %s`, seqName),
			} {
				msgs := c.query(q)
				for _, m := range msgs {
					if m.tag == 'E' {
						errs <- fmt.Errorf("worker %d query %q failed: %q", id, q, string(m.body))
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
