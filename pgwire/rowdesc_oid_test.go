package pgwire

import (
	"context"
	"fmt"
	"hash/fnv"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// loadPGCatalogRelAndAttrs queries pg_catalog.pg_class and pg_catalog.pg_attribute
// over the same live pgwire session so every RowDescription assertion verifies
// exact wire-level agreement with the server's own SQL catalog views.
func loadPGCatalogRelAndAttrs(t *testing.T, c *testClient) (map[string]uint32, map[string]map[string]int16) {
	t.Helper()
	classMsgs := c.query(`SELECT oid, relname FROM pg_catalog.pg_class WHERE relkind IN ('r', 'v', 'm')`)
	requireWireOK(t, classMsgs)
	classRows := rowsOf(t, classMsgs)

	relOIDs := make(map[string]uint32, len(classRows))
	oidToRel := make(map[uint32]string, len(classRows))
	for _, row := range classRows {
		oidVal, err := strconv.ParseUint(strings.TrimSpace(string(row[0])), 10, 32)
		if err != nil {
			t.Fatalf("parse pg_class.oid %q: %v", row[0], err)
		}
		relName := strings.Trim(strings.TrimSpace(string(row[1])), `"`)
		relOIDs[relName] = uint32(oidVal)
		oidToRel[uint32(oidVal)] = relName
	}

	attrMsgs := c.query(`SELECT attrelid, attnum, attname FROM pg_catalog.pg_attribute`)
	requireWireOK(t, attrMsgs)
	attrRows := rowsOf(t, attrMsgs)

	attrs := make(map[string]map[string]int16, len(relOIDs))
	for _, row := range attrRows {
		relID, err := strconv.ParseUint(strings.TrimSpace(string(row[0])), 10, 32)
		if err != nil {
			t.Fatalf("parse pg_attribute.attrelid %q: %v", row[0], err)
		}
		attNum, err := strconv.ParseInt(strings.TrimSpace(string(row[1])), 10, 16)
		if err != nil {
			t.Fatalf("parse pg_attribute.attnum %q: %v", row[1], err)
		}
		attName := strings.Trim(strings.TrimSpace(string(row[2])), `"`)
		relName, ok := oidToRel[uint32(relID)]
		if !ok {
			continue
		}
		if attrs[relName] == nil {
			attrs[relName] = make(map[string]int16)
		}
		attrs[relName][attName] = int16(attNum)
	}
	return relOIDs, attrs
}

func assertRowDescOrigin(t *testing.T, desc []describedColumn, idx int, wantName string, wantOID uint32, wantAttr int16) {
	t.Helper()
	if idx >= len(desc) {
		t.Fatalf("col[%d]: RowDescription has only %d columns: %+v", idx, len(desc), desc)
	}
	got := desc[idx]
	if wantName != "" && got.name != wantName {
		t.Fatalf("col[%d].name = %q, want %q", idx, got.name, wantName)
	}
	if got.tableOID != wantOID || got.attrNum != wantAttr {
		t.Fatalf("col[%d] (%s): got (tableOID=%d, attrNum=%d), want (tableOID=%d, attrNum=%d)",
			idx, got.name, got.tableOID, got.attrNum, wantOID, wantAttr)
	}
}

func TestRowDescriptionTableOIDAndAttrNumSimpleAndTyped(t *testing.T) {
	c := connectSQLCatalog(t)

	requireWireOK(t, c.query(`CREATE TABLE alpha (id INTEGER PRIMARY KEY, note TEXT)`))
	requireWireOK(t, c.query(`CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER, email TEXT)`))
	requireWireOK(t, c.query(`CREATE INDEX users_email_idx ON users (email)`))
	requireWireOK(t, c.query(`CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, total DOUBLE PRECISION NOT NULL)`))
	requireWireOK(t, c.query(`CREATE TABLE zeta (id INTEGER PRIMARY KEY, flag BOOLEAN)`))

	requireWireOK(t, c.query(`INSERT INTO users (id, name, age, email) VALUES (1, 'Ada', 36, 'ada@example.com')`))
	requireWireOK(t, c.query(`INSERT INTO orders (id, user_id, total) VALUES (100, 1, 49.5)`))

	relOIDs, attrs := loadPGCatalogRelAndAttrs(t, c)
	usersOID := relOIDs["users"]
	ordersOID := relOIDs["orders"]
	if usersOID == 0 || ordersOID == 0 || usersOID == ordersOID {
		t.Fatalf("unexpected pg_class OIDs: users=%d orders=%d", usersOID, ordersOID)
	}
	for _, col := range []string{"id", "name", "age", "email"} {
		if attrs["users"][col] <= 0 {
			t.Fatalf("missing pg_attribute.attnum for users.%s: %+v", col, attrs["users"])
		}
	}

	// Verify both default mode (vibedb.typed_results = off) and typed_results = on.
	for _, typedMode := range []bool{false, true} {
		label := "default"
		if typedMode {
			label = "typed_results=on"
			requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
		} else {
			requireWireOK(t, c.query(`SET vibedb.typed_results = off`))
		}

		t.Run(label+"/direct_projections", func(t *testing.T) {
			msgs := c.query(`SELECT id, name, age, email FROM users`)
			requireWireOK(t, msgs)
			desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
			assertRowDescOrigin(t, desc, 0, "id", usersOID, attrs["users"]["id"])
			assertRowDescOrigin(t, desc, 1, "name", usersOID, attrs["users"]["name"])
			assertRowDescOrigin(t, desc, 2, "age", usersOID, attrs["users"]["age"])
			assertRowDescOrigin(t, desc, 3, "email", usersOID, attrs["users"]["email"])

			if !typedMode {
				for i, col := range desc {
					if col.oid != oidJSON {
						t.Fatalf("default mode col[%d] (%s) type OID = %d, want oidJSON (%d)", i, col.name, col.oid, oidJSON)
					}
				}
			} else {
				wantTypeOIDs := []int32{oidInt4, oidText, oidInt4, oidText}
				for i, want := range wantTypeOIDs {
					if desc[i].oid != want {
						t.Fatalf("typed mode col[%d] (%s) type OID = %d, want %d", i, desc[i].name, desc[i].oid, want)
					}
				}
			}
		})

		t.Run(label+"/aliased_and_qualified_columns", func(t *testing.T) {
			msgs := c.query(`SELECT u.name AS display_name, u.id AS user_id FROM public.users u`)
			requireWireOK(t, msgs)
			desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
			assertRowDescOrigin(t, desc, 0, "display_name", usersOID, attrs["users"]["name"])
			assertRowDescOrigin(t, desc, 1, "user_id", usersOID, attrs["users"]["id"])
		})

		t.Run(label+"/select_star_whole_row_and_derived_expansion", func(t *testing.T) {
			starMsgs := c.query(`SELECT * FROM users`)
			requireWireOK(t, starMsgs)
			starDesc := decodeRowDescription(t, find(t, starMsgs, msgRowDescription).body)
			if len(starDesc) != 4 {
				t.Fatalf("SELECT * FROM users columns = %+v, want 4 declared columns", starDesc)
			}
			for i, name := range []string{"id", "name", "age", "email"} {
				assertRowDescOrigin(t, starDesc, i, name, usersOID, int16(i+1))
			}
			qualified := c.query(`SELECT u.* FROM users AS u`)
			requireWireOK(t, qualified)
			qualifiedDesc := decodeRowDescription(t, find(t, qualified, msgRowDescription).body)
			if len(qualifiedDesc) != len(starDesc) {
				t.Fatalf("qualified star = %+v, want %+v", qualifiedDesc, starDesc)
			}
			for i, col := range starDesc {
				assertRowDescOrigin(t, qualifiedDesc, i, col.name, usersOID, int16(i+1))
			}
			// The explicit document has no individual attribute number.
			docMsgs := c.query(`SELECT u."$doc" FROM users AS u`)
			requireWireOK(t, docMsgs)
			docDesc := decodeRowDescription(t, find(t, docMsgs, msgRowDescription).body)
			if len(docDesc) != 1 {
				t.Fatalf("document columns = %+v, want one document", docDesc)
			}
			assertRowDescOrigin(t, docDesc, 0, "$doc", usersOID, 0)

			// Expanded wildcard over a derived subquery preserves underlying table OID & 1-based attnum.
			subMsgs := c.query(`SELECT * FROM (SELECT id, name FROM users) sub`)
			requireWireOK(t, subMsgs)
			subDesc := decodeRowDescription(t, find(t, subMsgs, msgRowDescription).body)
			if len(subDesc) != 2 {
				t.Fatalf("SELECT * FROM derived columns = %+v, want 2", subDesc)
			}
			assertRowDescOrigin(t, subDesc, 0, "id", usersOID, attrs["users"]["id"])
			assertRowDescOrigin(t, subDesc, 1, "name", usersOID, attrs["users"]["name"])
		})

		t.Run(label+"/multi_table_join", func(t *testing.T) {
			msgs := c.query(`SELECT u.id, u.name, o.id AS order_id, o.total FROM users u JOIN orders o ON u.id = o.user_id`)
			requireWireOK(t, msgs)
			desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
			if len(desc) != 4 {
				t.Fatalf("JOIN columns = %+v, want 4", desc)
			}
			assertRowDescOrigin(t, desc, 0, "id", usersOID, attrs["users"]["id"])
			assertRowDescOrigin(t, desc, 1, "name", usersOID, attrs["users"]["name"])
			assertRowDescOrigin(t, desc, 2, "order_id", ordersOID, attrs["orders"]["id"])
			assertRowDescOrigin(t, desc, 3, "total", ordersOID, attrs["orders"]["total"])

			// Mixed wildcard + qualified column across JOIN expands declared columns per PostgreSQL.
			mixMsgs := c.query(`SELECT u.*, o.total FROM users u JOIN orders o ON u.id = o.user_id`)
			requireWireOK(t, mixMsgs)
			mixDesc := decodeRowDescription(t, find(t, mixMsgs, msgRowDescription).body)
			if len(mixDesc) != 5 {
				t.Fatalf("mixed JOIN columns = %+v, want 5", mixDesc)
			}
			assertRowDescOrigin(t, mixDesc, 0, "id", usersOID, attrs["users"]["id"])
			assertRowDescOrigin(t, mixDesc, 1, "name", usersOID, attrs["users"]["name"])
			assertRowDescOrigin(t, mixDesc, 2, "age", usersOID, attrs["users"]["age"])
			assertRowDescOrigin(t, mixDesc, 3, "email", usersOID, attrs["users"]["email"])
			assertRowDescOrigin(t, mixDesc, 4, "o.total", ordersOID, attrs["orders"]["total"])
		})

		t.Run(label+"/computed_expressions_stay_zero", func(t *testing.T) {
			msgs := c.query(`SELECT id + 1 AS next_id, COUNT(*) AS cnt, 'lit' AS lit, CASE WHEN id > 0 THEN name ELSE 'none' END AS label, LOWER(name) AS lower_name, CAST(id AS TEXT) AS id_txt FROM users GROUP BY id, name`)
			requireWireOK(t, msgs)
			desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
			if len(desc) != 6 {
				t.Fatalf("computed columns = %+v, want 6", desc)
			}
			for i := range desc {
				assertRowDescOrigin(t, desc, i, "", 0, 0)
			}

			// Mix of real column and computed / window columns.
			winMsgs := c.query(`SELECT id, id + 1 AS plus_one, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM users`)
			requireWireOK(t, winMsgs)
			winDesc := decodeRowDescription(t, find(t, winMsgs, msgRowDescription).body)
			assertRowDescOrigin(t, winDesc, 0, "id", usersOID, attrs["users"]["id"])
			assertRowDescOrigin(t, winDesc, 1, "plus_one", 0, 0)
			assertRowDescOrigin(t, winDesc, 2, "rn", 0, 0)

			// UNION ALL must report TableOID=0, AttrNum=0 per PostgreSQL spec.
			unionMsgs := c.query(`SELECT id, name FROM users UNION ALL SELECT id, name FROM users`)
			requireWireOK(t, unionMsgs)
			unionDesc := decodeRowDescription(t, find(t, unionMsgs, msgRowDescription).body)
			assertRowDescOrigin(t, unionDesc, 0, "id", 0, 0)
			assertRowDescOrigin(t, unionDesc, 1, "name", 0, 0)

			// EXPLAIN must report TableOID=0, AttrNum=0.
			expMsgs := c.query(`EXPLAIN SELECT id FROM users`)
			requireWireOK(t, expMsgs)
			expDesc := decodeRowDescription(t, find(t, expMsgs, msgRowDescription).body)
			assertRowDescOrigin(t, expDesc, 0, "QUERY PLAN", 0, 0)

			// pg_catalog virtual tables and FROM-less literals report 0, 0.
			catMsgs := c.query(`SELECT oid, relname FROM pg_catalog.pg_class WHERE relname = 'users'`)
			requireWireOK(t, catMsgs)
			catDesc := decodeRowDescription(t, find(t, catMsgs, msgRowDescription).body)
			assertRowDescOrigin(t, catDesc, 0, "oid", 0, 0)
			assertRowDescOrigin(t, catDesc, 1, "relname", 0, 0)

			// CTE outputs report TableOID=0, AttrNum=0 per PostgreSQL spec.
			cteMsgs := c.query(`WITH u_cte AS (SELECT id, name FROM users) SELECT id, name FROM u_cte`)
			requireWireOK(t, cteMsgs)
			cteDesc := decodeRowDescription(t, find(t, cteMsgs, msgRowDescription).body)
			assertRowDescOrigin(t, cteDesc, 0, "id", 0, 0)
			assertRowDescOrigin(t, cteDesc, 1, "name", 0, 0)

			// Parenthesized direct column reference retains underlying table OID & attnum.
			parenMsgs := c.query(`SELECT (id) AS pid FROM users`)
			requireWireOK(t, parenMsgs)
			parenDesc := decodeRowDescription(t, find(t, parenMsgs, msgRowDescription).body)
			assertRowDescOrigin(t, parenDesc, 0, "pid", usersOID, attrs["users"]["id"])
		})
	}
}

func TestRowDescriptionTableOIDAndAttrNumDMLReturning(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, qty INTEGER NOT NULL)`))

	relOIDs, attrs := loadPGCatalogRelAndAttrs(t, c)
	itemsOID := relOIDs["items"]
	idAttr := attrs["items"]["id"]
	nameAttr := attrs["items"]["name"]
	qtyAttr := attrs["items"]["qty"]
	if itemsOID == 0 || idAttr <= 0 || nameAttr <= 0 || qtyAttr <= 0 {
		t.Fatalf("invalid catalog metadata: oid=%d attrs=%+v", itemsOID, attrs["items"])
	}

	// INSERT ... RETURNING explicit columns + computed expression.
	insColsMsgs := c.query(`INSERT INTO items (id, name, qty) VALUES (1, 'bolt', 10) RETURNING id, name AS item_name, qty + 1 AS next_qty`)
	requireWireOK(t, insColsMsgs)
	insColsDesc := decodeRowDescription(t, find(t, insColsMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, insColsDesc, 0, "id", itemsOID, idAttr)
	assertRowDescOrigin(t, insColsDesc, 1, "item_name", itemsOID, nameAttr)
	assertRowDescOrigin(t, insColsDesc, 2, "next_qty", 0, 0)

	// RETURNING * uses the target table attributes in declaration order.
	insStarMsgs := c.query(`INSERT INTO items (id, name, qty) VALUES (2, 'nut', 20) RETURNING *`)
	requireWireOK(t, insStarMsgs)
	insStarDesc := decodeRowDescription(t, find(t, insStarMsgs, msgRowDescription).body)
	if len(insStarDesc) != 3 {
		t.Fatalf("INSERT RETURNING * columns = %+v, want 3", insStarDesc)
	}
	assertRowDescOrigin(t, insStarDesc, 0, "id", itemsOID, idAttr)
	assertRowDescOrigin(t, insStarDesc, 1, "name", itemsOID, nameAttr)
	assertRowDescOrigin(t, insStarDesc, 2, "qty", itemsOID, qtyAttr)

	// UPDATE ... RETURNING id, name.
	updMsgs := c.query(`UPDATE items SET name = 'washer' WHERE id = 1 RETURNING id, name`)
	requireWireOK(t, updMsgs)
	updDesc := decodeRowDescription(t, find(t, updMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, updDesc, 0, "id", itemsOID, idAttr)
	assertRowDescOrigin(t, updDesc, 1, "name", itemsOID, nameAttr)

	// DELETE ... RETURNING id, qty.
	delMsgs := c.query(`DELETE FROM items WHERE id = 2 RETURNING id, qty`)
	requireWireOK(t, delMsgs)
	delDesc := decodeRowDescription(t, find(t, delMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, delDesc, 0, "id", itemsOID, idAttr)
	assertRowDescOrigin(t, delDesc, 1, "qty", itemsOID, qtyAttr)

	// MERGE ... RETURNING t.id, t.name.
	mergeMsgs := c.query(`
		MERGE INTO items AS t
		USING (SELECT 1 AS id, 'screw' AS name, 30 AS qty) AS s
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET name = s.name, qty = s.qty
		RETURNING t.id, t.name
	`)
	requireWireOK(t, mergeMsgs)
	mergeDesc := decodeRowDescription(t, find(t, mergeMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, mergeDesc, 0, "id", itemsOID, idAttr)
	assertRowDescOrigin(t, mergeDesc, 1, "name", itemsOID, nameAttr)
}

func TestRowDescriptionTableOIDAndAttrNumExtendedProtocol(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner TEXT NOT NULL, balance INTEGER NOT NULL)`))
	requireWireOK(t, c.query(`INSERT INTO accounts (id, owner, balance) VALUES (1, 'alice', 500), (2, 'bob', 750)`))

	relOIDs, attrs := loadPGCatalogRelAndAttrs(t, c)
	acctOID := relOIDs["accounts"]
	idAttr := attrs["accounts"]["id"]
	ownerAttr := attrs["accounts"]["owner"]
	balAttr := attrs["accounts"]["balance"]

	const sqlText = `SELECT id, owner AS holder, balance + 10 AS projected, balance FROM accounts WHERE id = $1`

	// Parse + Describe(Statement) + Bind + Describe(Portal) + Execute + Sync.
	c.send(msgParse, parseMsg("s_acct", sqlText))
	c.send(msgDescribe, append([]byte{targetStatement}, append([]byte("s_acct"), 0)...))
	c.send(msgBind, bindMsg("p_acct", "s_acct", nil, [][]byte{[]byte("1")}, nil))
	c.send(msgDescribe, append([]byte{targetPortal}, append([]byte("p_acct"), 0)...))
	c.send(msgExecute, executeMsg("p_acct", 0))
	c.send(msgSync, nil)

	msgs := c.until(msgReadyForQuery)
	requireWireOK(t, msgs)

	var descs [][]describedColumn
	for _, m := range msgs {
		if m.tag == msgRowDescription {
			descs = append(descs, decodeRowDescription(t, m.body))
		}
	}
	if len(descs) != 2 {
		t.Fatalf("expected 2 RowDescription frames (Describe Statement + Describe Portal), got %d", len(descs))
	}
	for pass, desc := range descs {
		if len(desc) != 4 {
			t.Fatalf("pass %d: len(desc) = %d, want 4", pass, len(desc))
		}
		assertRowDescOrigin(t, desc, 0, "id", acctOID, idAttr)
		assertRowDescOrigin(t, desc, 1, "holder", acctOID, ownerAttr)
		assertRowDescOrigin(t, desc, 2, "projected", 0, 0)
		assertRowDescOrigin(t, desc, 3, "balance", acctOID, balAttr)
	}

	// Re-bind and re-describe the cached named statement with binary format.
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	c.send(msgParse, parseMsg("s_acct_bin", sqlText))
	c.send(msgBind, bindMsg("", "s_acct_bin", nil, [][]byte{[]byte("2")}, []int16{formatBinary}))
	c.send(msgDescribe, []byte{targetPortal, 0})
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)

	binMsgs := c.until(msgReadyForQuery)
	requireWireOK(t, binMsgs)
	binDesc := decodeRowDescription(t, find(t, binMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, binDesc, 0, "id", acctOID, idAttr)
	assertRowDescOrigin(t, binDesc, 1, "holder", acctOID, ownerAttr)
	assertRowDescOrigin(t, binDesc, 2, "projected", 0, 0)
	assertRowDescOrigin(t, binDesc, 3, "balance", acctOID, balAttr)
	if binDesc[0].oid != oidInt4 || binDesc[1].oid != oidText || binDesc[3].oid != oidInt4 {
		t.Fatalf("typed binary OIDs = [%d %d %d %d], want [int4 text json int4]",
			binDesc[0].oid, binDesc[1].oid, binDesc[2].oid, binDesc[3].oid)
	}
	if binDesc[0].format != formatBinary || binDesc[1].format != formatBinary {
		t.Fatalf("expected binary result format on portal describe, got %+v", binDesc)
	}
}

func TestRowDescriptionTableOIDAndAttrNumViewsSchemalessAndAlterTable(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`CREATE TABLE docs (PRIMARY KEY (id))`))
	requireWireOK(t, c.query(`CREATE INDEX docs_tag_idx ON docs (tag)`))
	requireWireOK(t, c.query(`INSERT INTO docs VALUES ('{"id":"d1","tag":"go","extra":"x"}')`))

	requireWireOK(t, c.query(`CREATE TABLE profiles (id INTEGER PRIMARY KEY, handle TEXT NOT NULL)`))
	requireWireOK(t, c.query(`INSERT INTO profiles (id, handle) VALUES (1, 'ada')`))
	requireWireOK(t, c.query(`CREATE VIEW profile_view AS SELECT id, handle FROM profiles`))

	relOIDs, attrs := loadPGCatalogRelAndAttrs(t, c)

	// 1. Schemaless table: PK and indexed paths exist in pg_attribute; undeclared fields do not.
	docsOID := relOIDs["docs"]
	rawMsgs := c.query(`SELECT id, tag, extra FROM docs`)
	requireWireOK(t, rawMsgs)
	rawDesc := decodeRowDescription(t, find(t, rawMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, rawDesc, 0, "id", docsOID, attrs["docs"]["id"])
	assertRowDescOrigin(t, rawDesc, 1, "tag", docsOID, attrs["docs"]["tag"])
	assertRowDescOrigin(t, rawDesc, 2, "extra", 0, 0)

	// 2. View: SELECT * and explicit column SELECT emit view's pg_class.oid and 1-based pg_attribute.attnum.
	viewOID := relOIDs["profile_view"]
	if viewOID == 0 {
		t.Fatalf("missing profile_view in pg_class: %+v", relOIDs)
	}
	for _, q := range []string{`SELECT * FROM profile_view`, `SELECT id, handle FROM profile_view`} {
		vMsgs := c.query(q)
		requireWireOK(t, vMsgs)
		vDesc := decodeRowDescription(t, find(t, vMsgs, msgRowDescription).body)
		if len(vDesc) != 2 {
			t.Fatalf("%s columns = %+v, want 2", q, vDesc)
		}
		assertRowDescOrigin(t, vDesc, 0, "id", viewOID, attrs["profile_view"]["id"])
		assertRowDescOrigin(t, vDesc, 1, "handle", viewOID, attrs["profile_view"]["handle"])
	}

	// 2b. A view's columns have the types of the columns it reads.
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	requireWireOK(t, c.query(`CREATE VIEW handles (h, n) AS SELECT v.handle, p.id FROM profile_view v JOIN profiles p ON p.id = v.id`))
	for _, q := range []string{`SELECT * FROM handles`, `SELECT x.h, x.n FROM handles x`, `SELECT h, n FROM (SELECT * FROM handles) d`} {
		msgs := c.query(q)
		requireWireOK(t, msgs)
		desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
		if len(desc) != 2 || desc[0].oid != 25 || desc[1].oid != 23 {
			t.Fatalf("%s columns = %+v, want text and int4", q, desc)
		}
	}
	requireWireOK(t, c.query(`RESET vibedb.typed_results`))

	// 3. ALTER TABLE ADD COLUMN invalidates simple cache and updates attnums to match pg_attribute.
	const probeSQL = `SELECT id, handle FROM profiles`
	beforeMsgs := c.query(probeSQL)
	requireWireOK(t, beforeMsgs)
	beforeDesc := decodeRowDescription(t, find(t, beforeMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, beforeDesc, 0, "id", relOIDs["profiles"], attrs["profiles"]["id"])
	assertRowDescOrigin(t, beforeDesc, 1, "handle", relOIDs["profiles"], attrs["profiles"]["handle"])

	// Adding a lexically earlier name must not renumber the existing attributes.
	requireWireOK(t, c.query(`ALTER TABLE profiles ADD COLUMN alpha_bio TEXT`))
	relOIDsAfter, attrsAfter := loadPGCatalogRelAndAttrs(t, c)
	if attrsAfter["profiles"]["alpha_bio"] != 3 || attrsAfter["profiles"]["handle"] != attrs["profiles"]["handle"] ||
		attrsAfter["profiles"]["id"] != attrs["profiles"]["id"] {
		t.Fatalf("expected stable existing attributes and alpha_bio attnum=3, got %+v", attrsAfter["profiles"])
	}
	afterMsgs := c.query(probeSQL)
	requireWireOK(t, afterMsgs)
	afterDesc := decodeRowDescription(t, find(t, afterMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, afterDesc, 0, "id", relOIDsAfter["profiles"], attrsAfter["profiles"]["id"])
	assertRowDescOrigin(t, afterDesc, 1, "handle", relOIDsAfter["profiles"], attrsAfter["profiles"]["handle"])
}

func TestRowDescriptionJoinUsingAndFullJoinUsing(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`CREATE TABLE left_t (id INTEGER PRIMARY KEY, lv TEXT)`))
	requireWireOK(t, c.query(`CREATE TABLE right_t (id INTEGER PRIMARY KEY, rv TEXT)`))
	requireWireOK(t, c.query(`INSERT INTO left_t (id, lv) VALUES (1, 'L1')`))
	requireWireOK(t, c.query(`INSERT INTO right_t (id, rv) VALUES (1, 'R1')`))

	relOIDs, attrs := loadPGCatalogRelAndAttrs(t, c)

	// INNER JOIN ... USING (id): merged id comes from left_t.
	innerMsgs := c.query(`SELECT id, left_t.lv, right_t.rv FROM left_t JOIN right_t USING (id)`)
	requireWireOK(t, innerMsgs)
	innerDesc := decodeRowDescription(t, find(t, innerMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, innerDesc, 0, "id", relOIDs["left_t"], attrs["left_t"]["id"])
	assertRowDescOrigin(t, innerDesc, 1, "lv", relOIDs["left_t"], attrs["left_t"]["lv"])
	assertRowDescOrigin(t, innerDesc, 2, "rv", relOIDs["right_t"], attrs["right_t"]["rv"])

	// RIGHT JOIN ... USING (id): merged id comes from right_t.
	rightMsgs := c.query(`SELECT id, left_t.lv, right_t.rv FROM left_t RIGHT JOIN right_t USING (id)`)
	requireWireOK(t, rightMsgs)
	rightDesc := decodeRowDescription(t, find(t, rightMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, rightDesc, 0, "id", relOIDs["right_t"], attrs["right_t"]["id"])
	assertRowDescOrigin(t, rightDesc, 1, "lv", relOIDs["left_t"], attrs["left_t"]["lv"])
	assertRowDescOrigin(t, rightDesc, 2, "rv", relOIDs["right_t"], attrs["right_t"]["rv"])

	// FULL JOIN ... USING (id): merged id is COALESCE(left_t.id, right_t.id) -> (0, 0).
	fullMsgs := c.query(`SELECT id, left_t.lv, right_t.rv FROM left_t FULL JOIN right_t USING (id)`)
	requireWireOK(t, fullMsgs)
	fullDesc := decodeRowDescription(t, find(t, fullMsgs, msgRowDescription).body)
	assertRowDescOrigin(t, fullDesc, 0, "id", 0, 0)
	assertRowDescOrigin(t, fullDesc, 1, "lv", relOIDs["left_t"], attrs["left_t"]["lv"])
	assertRowDescOrigin(t, fullDesc, 2, "rv", relOIDs["right_t"], attrs["right_t"]["rv"])
}

func TestPGCatalogOIDFormulaParityAndCollisionSpill(t *testing.T) {
	// Verify pgCatalogBaseOID matches hash/fnv.New32a() exactly.
	keys := []struct {
		parts []string
		full  string
	}{
		{[]string{"rel:", "users"}, "rel:users"},
		{[]string{"idx:", "users", ":", "users", "_pkey"}, "idx:users:users_pkey"},
		{[]string{"idx:", "users", ":", "users_email_idx"}, "idx:users:users_email_idx"},
		{[]string{"view:", "active_users"}, "view:active_users"},
	}
	for _, tc := range keys {
		h := fnv.New32a()
		_, _ = h.Write([]byte(tc.full))
		want := pgCatalogMinOID + h.Sum32()%pgCatalogSpan
		if got := pgCatalogBaseOID(tc.parts...); got != want {
			t.Fatalf("pgCatalogBaseOID(%v) = %d, want %d", tc.parts, got, want)
		}
	}

	// Verify >64 objects spill cleanly from inline array to map with identical OIDs
	// and idempotent re-allocation for duplicate keys.
	var alloc pgCatalogOIDAlloc
	seen := make(map[uint32]string, 100)
	for i := range 90 {
		name := fmt.Sprintf("tbl_%03d", i)
		key := pgCatalogOIDKey{kind: oidKindRel, a: name}
		oid := alloc.alloc(key)
		if oid < pgCatalogMinOID || oid >= pgCatalogMaxOID {
			t.Fatalf("OID %d out of range [%d, %d)", oid, pgCatalogMinOID, pgCatalogMaxOID)
		}
		if prev, dup := seen[oid]; dup {
			t.Fatalf("OID collision %d between %q and %q", oid, prev, name)
		}
		seen[oid] = name
		// Duplicate key lookup must return the exact same OID.
		if again := alloc.alloc(key); again != oid {
			t.Fatalf("re-allocating %q returned %d, want %d", name, again, oid)
		}
	}
	if alloc.slots == nil {
		t.Fatal("expected >64 allocations to spill to hash slots")
	}
}

func TestEnrichExpandedTableWildcardColumns(t *testing.T) {
	// Directly test the expanded-table-star path (when cols has individual
	// column names rather than a single whole-document "*").
	tables := []sqldriver.TableInfo{{
		Name:       "users",
		PrimaryKey: "/id",
		Columns: []sqldriver.ColumnInfo{
			{Path: "/id", Types: sqlast.TypeInteger, Required: true},
			{Path: "/name", Types: sqlast.TypeString, Required: true},
		},
	}}
	var cat rowDescCatalog
	cat.initTables(tables)

	var p sqlast.Parser
	var stmt sqlast.Statement
	if err := p.ParseStatement(&stmt, `SELECT * FROM users`); err != nil {
		t.Fatal(err)
	}
	cols := []column{
		{name: "id", typ: typeJSON},
		{name: "name", typ: typeJSON},
	}
	cat.enrichSelect(cols, stmt.Select, "", true, true)
	wantOID := cat.tableOID(0)
	if cols[0].tableOID != wantOID || cols[0].attrNum != 1 || cols[0].typ != typeInt8 {
		t.Fatalf("col[0] = %+v, want tableOID=%d attrNum=1 typ=int8", cols[0], wantOID)
	}
	if cols[1].tableOID != wantOID || cols[1].attrNum != 2 || cols[1].typ != typeText {
		t.Fatalf("col[1] = %+v, want tableOID=%d attrNum=2 typ=text", cols[1], wantOID)
	}
}

func TestWarmRowDescriptionWithTableOIDIsAllocationFree(t *testing.T) {
	cols := []column{
		{name: "id", tableOID: 123456, attrNum: 1, typ: typeInt8},
		{name: "name", tableOID: 123456, attrNum: 2, typ: typeText},
		{name: "computed", tableOID: 0, attrNum: 0, typ: typeJSON},
	}
	w := newWriter(io.Discard, 1<<20)
	encode := func() {
		if err := w.rowDescription(cols, nil); err != nil {
			panic(err)
		}
	}
	encode()
	if allocs := testing.AllocsPerRun(200, encode); allocs != 0 {
		t.Fatalf("warm rowDescription with tableOID/attrNum allocated %.2f times, want zero", allocs)
	}
}

type countingTablesBackend struct {
	Backend
	tableCalls *atomic.Int64
	withEpoch  bool
}

type countingTablesSession struct {
	BackendSession
	tableCalls *atomic.Int64
}

func (s *countingTablesSession) Tables(ctx context.Context) ([]sqldriver.TableInfo, error) {
	s.tableCalls.Add(1)
	return s.BackendSession.Tables(ctx)
}

type countingTablesEpochSession struct {
	*countingTablesSession
	epochProvider BackendCatalogEpoch
}

func (s *countingTablesEpochSession) CatalogEpoch() uint64 {
	return s.epochProvider.CatalogEpoch()
}

func (b countingTablesBackend) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	inner, err := b.Backend.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	base := &countingTablesSession{BackendSession: inner, tableCalls: b.tableCalls}
	if b.withEpoch {
		if ep, ok := inner.(BackendCatalogEpoch); ok {
			return &countingTablesEpochSession{countingTablesSession: base, epochProvider: ep}, nil
		}
	}
	return base, nil
}

func TestRowDescCatalogGenerationCacheAndDDLInvalidation(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "rowdesc_cache.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var tableCalls atomic.Int64
	srv, err := NewServerWithBackend(
		countingTablesBackend{
			Backend:    embeddedBackend{database: db},
			tableCalls: &tableCalls,
			withEpoch:  true,
		},
		Options{Auth: Trust(), Database: "cache"},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester", "database": "cache"})
	requireWireOK(t, c.query(`CREATE TABLE t1 (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score DOUBLE PRECISION)`))
	requireWireOK(t, c.query(`CREATE TABLE t2 (id INTEGER PRIMARY KEY, label TEXT)`))
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))

	relOIDs, attrs := loadPGCatalogRelAndAttrs(t, c)
	tableCalls.Store(0)

	// 20 distinct uncached Prepares on different SQL texts should hit the
	// generation-pinned rowDescCatalog and invoke BackendSession.Tables() ONLY ONCE.
	for i := 0; i < 20; i++ {
		q := fmt.Sprintf(`SELECT id, name, score FROM t1 WHERE id = %d`, i)
		msgs := c.query(q)
		requireWireOK(t, msgs)
		desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
		assertRowDescOrigin(t, desc, 0, "id", relOIDs["t1"], attrs["t1"]["id"])
		assertRowDescOrigin(t, desc, 1, "name", relOIDs["t1"], attrs["t1"]["name"])
		assertRowDescOrigin(t, desc, 2, "score", relOIDs["t1"], attrs["t1"]["score"])
		if desc[0].oid != oidInt4 || desc[1].oid != oidText || desc[2].oid != oidFloat8 {
			t.Fatalf("iter %d: unexpected typed OIDs %+v", i, desc)
		}
	}
	if got := tableCalls.Load(); got != 1 {
		t.Fatalf("Tables() called %d times across 20 queries at same epoch, want 1", got)
	}

	// CREATE TABLE must advance CatalogEpoch and invalidate the cached catalog immediately.
	requireWireOK(t, c.query(`CREATE TABLE t3 (id INTEGER PRIMARY KEY, tag TEXT)`))
	relOIDs, attrs = loadPGCatalogRelAndAttrs(t, c)
	tableCalls.Store(0)
	msgs := c.query(`SELECT id, tag FROM t3`)
	requireWireOK(t, msgs)
	desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
	assertRowDescOrigin(t, desc, 0, "id", relOIDs["t3"], attrs["t3"]["id"])
	assertRowDescOrigin(t, desc, 1, "tag", relOIDs["t3"], attrs["t3"]["tag"])
	if desc[0].oid != oidInt4 || desc[1].oid != oidText {
		t.Fatalf("post-CREATE TABLE typed OIDs = %+v", desc)
	}
	if got := tableCalls.Load(); got != 1 {
		t.Fatalf("Tables() after CREATE TABLE = %d, want 1", got)
	}

	// ALTER TABLE ADD COLUMN must invalidate the cache and expose the new column's OID/attnum/type.
	requireWireOK(t, c.query(`ALTER TABLE t3 ADD COLUMN count INTEGER`))
	relOIDs, attrs = loadPGCatalogRelAndAttrs(t, c)
	tableCalls.Store(0)
	msgs = c.query(`SELECT id, tag, count FROM t3`)
	requireWireOK(t, msgs)
	desc = decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
	assertRowDescOrigin(t, desc, 2, "count", relOIDs["t3"], attrs["t3"]["count"])
	if desc[2].oid != oidInt4 {
		t.Fatalf("post-ALTER TABLE col[2] OID = %d, want oidInt4 (%d)", desc[2].oid, oidInt4)
	}
	if got := tableCalls.Load(); got != 1 {
		t.Fatalf("Tables() after ALTER TABLE = %d, want 1", got)
	}

	// DROP TABLE must invalidate the cache and keep remaining table OIDs exact.
	requireWireOK(t, c.query(`DROP TABLE t3`))
	relOIDs, attrs = loadPGCatalogRelAndAttrs(t, c)
	tableCalls.Store(0)
	msgs = c.query(`SELECT id, label FROM t2`)
	requireWireOK(t, msgs)
	desc = decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
	assertRowDescOrigin(t, desc, 0, "id", relOIDs["t2"], attrs["t2"]["id"])
	assertRowDescOrigin(t, desc, 1, "label", relOIDs["t2"], attrs["t2"]["label"])
	if got := tableCalls.Load(); got != 1 {
		t.Fatalf("Tables() after DROP TABLE = %d, want 1", got)
	}

	// Custom backend WITHOUT BackendCatalogEpoch must cleanly fall back to Tables() per prepare.
	var noEpochCalls atomic.Int64
	fallbackSrv, err := NewServerWithBackend(
		countingTablesBackend{
			Backend:    embeddedBackend{database: db},
			tableCalls: &noEpochCalls,
			withEpoch:  false,
		},
		Options{Auth: Trust(), Database: "cache"},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer fallbackSrv.Close()
	fc := dial(t, fallbackSrv)
	fc.startup(map[string]string{"user": "tester", "database": "cache"})
	for i := 0; i < 4; i++ {
		msgs := fc.query(fmt.Sprintf(`SELECT id, label FROM t2 WHERE id = %d`, i))
		requireWireOK(t, msgs)
		desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
		assertRowDescOrigin(t, desc, 0, "id", relOIDs["t2"], attrs["t2"]["id"])
	}
	if got := noEpochCalls.Load(); got != 4 {
		t.Fatalf("fallback backend without BackendCatalogEpoch called Tables() %d times for 4 queries, want 4", got)
	}
}

func TestRowDescWave8PG18Parity(t *testing.T) {
	// builtinTextArgument must NOT coerce integer arguments of regexp_* functions to text.
	if builtinTextArgument("regexp_count", 2, 4) || !builtinTextArgument("regexp_count", 3, 4) {
		t.Fatal("regexp_count arg typing mismatch")
	}
	if builtinTextArgument("regexp_substr", 2, 6) || builtinTextArgument("regexp_substr", 3, 6) ||
		!builtinTextArgument("regexp_substr", 4, 6) || builtinTextArgument("regexp_substr", 5, 6) {
		t.Fatal("regexp_substr arg typing mismatch")
	}
	if !builtinTextArgument("regexp_replace", 3, 4) || builtinTextArgument("regexp_replace", 3, 5) ||
		builtinTextArgument("regexp_replace", 4, 6) || !builtinTextArgument("regexp_replace", 5, 6) {
		t.Fatal("regexp_replace arg typing mismatch")
	}
	if !builtinTextArgument("jsonb_extract_path_text", 1, 2) || builtinTextArgument("jsonb_extract_path_text", 0, 2) {
		t.Fatal("jsonb_extract_path_text arg typing mismatch")
	}
	if !builtinReturnsText("chr") || !builtinReturnsText("jsonb_extract_path_text") || !builtinReturnsText("current_database") {
		t.Fatal("builtinReturnsText missing expected text-returning built-ins")
	}

	// Wire-level RowDescription OIDs for PG 18.6 built-ins under vibedb.typed_results = on.
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	requireWireOK(t, c.query(`CREATE TABLE docs (id INTEGER PRIMARY KEY, label TEXT NOT NULL)`))
	requireWireOK(t, c.query(`INSERT INTO docs VALUES (1, 'hello')`))

	cases := []struct {
		sql  string
		oids []int32
	}{
		{`SELECT ascii('A'), strpos('abc', 'b'), regexp_count('ababa', 'a'), cardinality(ARRAY['a','b'])`, []int32{oidInt4, oidInt4, oidInt4, oidInt4}},
		{`SELECT starts_with('abc', 'a'), regexp_like('abc', 'b')`, []int32{oidBool, oidBool}},
		{`SELECT gen_random_uuid()`, []int32{oidUUID}},
		{`SELECT pi(), random()`, []int32{oidFloat8, oidFloat8}},
		{`SELECT length('abc')`, []int32{oidInt4}},
		{`SELECT parse_ident('a.b')`, []int32{1009}},
		{`SELECT jsonb_array_length('[1,2,3]'::jsonb)`, []int32{oidInt4}},
	}
	for _, tc := range cases {
		msgs := c.query(tc.sql)
		requireWireOK(t, msgs)
		desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
		if len(desc) != len(tc.oids) {
			t.Fatalf("%s: got %d cols, want %d", tc.sql, len(desc), len(tc.oids))
		}
		for i, want := range tc.oids {
			if desc[i].oid != want {
				t.Fatalf("%s: col[%d] (%s) oid = %d, want %d", tc.sql, i, desc[i].name, desc[i].oid, want)
			}
		}
	}

	// Extended protocol: regexp_count integer start param stays unknown (0), not coerced to text.
	c.send(msgParse, parseMsg("rc", `SELECT regexp_count('ababa', $1, $2, $3)`))
	c.send(msgDescribe, describeMsg(targetStatement, "rc"))
	c.send(msgSync, nil)
	msgs := c.until(msgReadyForQuery)
	requireWireOK(t, msgs)
	pdesc := decodeParameterDescription(t, find(t, msgs, msgParameterDesc).body)
	if len(pdesc) != 3 || pdesc[0] != oidText || pdesc[1] != 0 || pdesc[2] != oidText {
		t.Fatalf("regexp_count ParameterDescription = %v, want [%d 0 %d]", pdesc, oidText, oidText)
	}

	// Extended protocol: ScalarLeft ExprIn + chr($1) text inference.
	c.send(msgParse, parseMsg("in_text", `SELECT id FROM docs WHERE upper(label) IN ($1, 'WORLD')`))
	c.send(msgDescribe, describeMsg(targetStatement, "in_text"))
	c.send(msgSync, nil)
	msgs = c.until(msgReadyForQuery)
	requireWireOK(t, msgs)
	pdesc = decodeParameterDescription(t, find(t, msgs, msgParameterDesc).body)
	if len(pdesc) != 1 || pdesc[0] != oidText {
		t.Fatalf("upper(label) IN ($1) ParameterDescription = %v, want [%d]", pdesc, oidText)
	}

	c.send(msgParse, parseMsg("chr_eq", `SELECT chr(65) = $1`))
	c.send(msgDescribe, describeMsg(targetStatement, "chr_eq"))
	c.send(msgSync, nil)
	msgs = c.until(msgReadyForQuery)
	requireWireOK(t, msgs)
	pdesc = decodeParameterDescription(t, find(t, msgs, msgParameterDesc).body)
	if len(pdesc) != 1 || pdesc[0] != oidText {
		t.Fatalf("chr(65) = $1 ParameterDescription = %v, want [%d]", pdesc, oidText)
	}

	// Derived subquery unaliased aggregate/function output names propagate via outputName.
	cat := &rowDescCatalog{}
	sel, err := sqlast.Parse(`SELECT count, upper FROM (SELECT count(*), upper(label) FROM docs GROUP BY label) s`)
	if err != nil {
		t.Fatal(err)
	}
	derived, ok := cat.resolveDerivedOutputs(sel.From[0].Query, 0)
	if !ok || len(derived) != 2 || derived[0].name != "count" || derived[1].name != "upper" {
		t.Fatalf("resolveDerivedOutputs = (%+v, %v), want [count, upper]", derived, ok)
	}

	// findView skips information_schema prefix just like findTable.
	if _, ok := cat.findView("information_schema.tables"); ok {
		t.Fatal("findView unexpectedly matched information_schema.tables")
	}
}
