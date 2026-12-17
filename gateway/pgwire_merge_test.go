package gateway

import (
	"context"
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func wireExtendedBindParamsFrame(portal, stmt string, params [][]byte) []byte {
	var body []byte
	body = typedProtocolCString(body, portal)
	body = typedProtocolCString(body, stmt)
	body = binary.BigEndian.AppendUint16(body, 0) // all text param formats
	body = binary.BigEndian.AppendUint16(body, uint16(len(params)))
	for _, p := range params {
		if p == nil {
			body = binary.BigEndian.AppendUint32(body, 0xffffffff)
		} else {
			body = binary.BigEndian.AppendUint32(body, uint32(len(p)))
			body = append(body, p...)
		}
	}
	body = binary.BigEndian.AppendUint16(body, 0) // all text result formats
	return typedProtocolFrame('B', body)
}

func wireParseWithOIDsFrame(name, query string, oids []uint32) []byte {
	var body []byte
	body = typedProtocolCString(body, name)
	body = typedProtocolCString(body, query)
	body = binary.BigEndian.AppendUint16(body, uint16(len(oids)))
	for _, oid := range oids {
		body = binary.BigEndian.AppendUint32(body, oid)
	}
	return typedProtocolFrame('P', body)
}

func wireExtendedQuery(t *testing.T, c sqlDiagnosticWireSession, sql string, params [][]byte) map[byte][][]byte {
	return wireExtendedQueryWithOIDs(t, c, sql, nil, params)
}

func wireExtendedQueryWithOIDs(t *testing.T, c sqlDiagnosticWireSession, sql string, oids []uint32, params [][]byte) map[byte][][]byte {
	t.Helper()
	var parseFrame []byte
	if len(oids) == 0 {
		parseFrame = wireParseFrame("", sql)
	} else {
		parseFrame = wireParseWithOIDsFrame("", sql, oids)
	}
	typedProtocolPipeline(c.conn,
		parseFrame,
		wireExtendedBindParamsFrame("", "", params),
		wireDescribePortalFrame(""),
		wireExecuteFrame("", 0),
		wireSyncFrame(),
	)
	return sqlDiagnosticProtocolMessages(t, c.conn, c.reader)
}

func newClusterMergeTestServer(
	t *testing.T,
	tables []struct {
		name string
		ddl  string
	},
) (*Executor, *Snapshot, *distributedtxn.InteractiveCoordinator, *pgwire.Server) {
	t.Helper()
	exec, snap := buildFKTestSnapshot(t, tables, false)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 9
	srv, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor:       exec,
			Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return exec, snap, coord, srv
}

func discoverTwoShardIntKeys(t *testing.T, exec *Executor, coord *distributedtxn.InteractiveCoordinator, snap *Snapshot, table string, perShard int) (leftIDs, rightIDs []int) {
	t.Helper()
	dtx, err := exec.BeginDistributedTxInto(context.Background(), coord, sqldriver.TxOptions{ReadOnly: true}, new(DistributedTxWorkspace))
	if err != nil {
		t.Fatalf("BeginDistributedTx: %v", err)
	}
	defer func() { _ = dtx.Rollback(context.Background()) }()
	for i := 1; i <= 500 && (len(leftIDs) < perShard || len(rightIDs) < perShard); i++ {
		sc, err := distribution.NewNumber(strconv.Itoa(i))
		if err != nil {
			t.Fatal(err)
		}
		_, shard, err := dtx.routeTableScalar(snap, table, sc)
		if err != nil {
			t.Fatalf("routeTableScalar(%s, %d): %v", table, i, err)
		}
		if shard == "left" && len(leftIDs) < perShard {
			leftIDs = append(leftIDs, i)
		} else if shard == "right" && len(rightIDs) < perShard {
			rightIDs = append(rightIDs, i)
		}
	}
	if len(leftIDs) < perShard || len(rightIDs) < perShard {
		t.Fatalf("could not find %d keys per shard for %s: left=%v right=%v", perShard, table, leftIDs, rightIDs)
	}
	return leftIDs, rightIDs
}

func TestClusterMergeMultiShardAllClausesAndSources(t *testing.T) {
	exec, snap, coord, srv := newClusterMergeTestServer(t, []struct {
		name string
		ddl  string
	}{
		{
			"inventory",
			`CREATE TABLE inventory (
				id INTEGER PRIMARY KEY,
				sku TEXT NOT NULL UNIQUE,
				qty INTEGER NOT NULL DEFAULT 0 CHECK (qty >= 0),
				unit_price INTEGER NOT NULL DEFAULT 10,
				total_value INTEGER GENERATED ALWAYS AS (qty * unit_price) STORED NOT NULL
			)`,
		},
		{
			"shipments",
			`CREATE TABLE shipments (
				id INTEGER PRIMARY KEY,
				sku TEXT NOT NULL,
				delta INTEGER NOT NULL,
				unit_price INTEGER NOT NULL,
				action TEXT NOT NULL
			)`,
		},
		{
			"def_tgt",
			`CREATE TABLE def_tgt (
				id SERIAL PRIMARY KEY,
				tag TEXT NOT NULL DEFAULT 'def'
			)`,
		},
	})

	leftIDs, rightIDs := discoverTwoShardIntKeys(t, exec, coord, snap, "inventory", 4)
	id1, id2, id3, id4 := leftIDs[0], rightIDs[0], leftIDs[1], rightIDs[1]
	id5, id6 := leftIDs[2], rightIDs[2]

	c := openSQLDiagnosticWireSession(t, srv)

	// Seed target across BOTH shards.
	wireRequireOK(t, c.query(t, fmt.Sprintf(
		`INSERT INTO inventory (id, sku, qty, unit_price) VALUES (%d, 'A', 10, 5), (%d, 'B', 20, 3), (%d, 'C', 5, 10)`,
		id1, id2, id3,
	)), 'I')

	// Seed shipments across BOTH shards:
	// id1 (left):  matched + action='skip'   -> DO NOTHING (excluded from MERGE count)
	// id2 (right): matched + action='delete' -> DELETE
	// id3 (left):  matched + action='add'    -> UPDATE qty = i.qty + s.delta (recomputes total_value!)
	// id4 (right): not matched + action='skip' -> DO NOTHING (excluded from MERGE count)
	// id5 (left):  not matched + action='add'  -> INSERT (computes total_value!)
	wireRequireOK(t, c.query(t, fmt.Sprintf(
		`INSERT INTO shipments (id, sku, delta, unit_price, action) VALUES
		(%d, 'A', 100, 5, 'skip'),
		(%d, 'B', 0, 3, 'delete'),
		(%d, 'C', 7, 10, 'add'),
		(%d, 'D', 1, 1, 'skip'),
		(%d, 'E', 4, 25, 'add')`,
		id1, id2, id3, id4, id5,
	)), 'I')

	// 1. Multi-shard MERGE INTO ... USING table with all 5 ordered WHEN branches.
	msgs := c.query(t, `
		MERGE INTO inventory AS i
		USING shipments AS s
		ON i.id = s.id
		WHEN MATCHED AND s.action = 'skip' THEN DO NOTHING
		WHEN MATCHED AND s.action = 'delete' THEN DELETE
		WHEN MATCHED THEN UPDATE SET qty = i.qty + s.delta
		WHEN NOT MATCHED AND s.action = 'skip' THEN DO NOTHING
		WHEN NOT MATCHED THEN INSERT (id, sku, qty, unit_price) VALUES (s.id, s.sku, s.delta, s.unit_price)
	`)
	wireRequireOK(t, msgs, 'I')
	if tag := wireCommandTag(t, msgs); tag != "MERGE 3" {
		t.Fatalf("MERGE tag = %q, want %q", tag, "MERGE 3")
	}

	rows := wireRows(t, c.query(t, `SELECT id, sku, qty, unit_price, total_value FROM inventory ORDER BY id`))
	gotByID := make(map[string][]string, len(rows))
	for _, r := range rows {
		gotByID[r[0]] = r
	}
	if len(gotByID) != 3 {
		t.Fatalf("inventory rows = %v, want 3 rows", rows)
	}
	checkRow := func(id int, sku string, qty, price, total int) {
		t.Helper()
		key := strconv.Itoa(id)
		r, ok := gotByID[key]
		if !ok {
			t.Fatalf("missing row id=%d in %v", id, rows)
		}
		if strings.Trim(r[1], `"`) != sku || r[2] != strconv.Itoa(qty) || r[3] != strconv.Itoa(price) || r[4] != strconv.Itoa(total) {
			t.Fatalf("row id=%d got %v, want [%d %s %d %d %d]", id, r, id, sku, qty, price, total)
		}
	}
	checkRow(id1, "A", 10, 5, 50)
	checkRow(id3, "C", 12, 10, 120)
	checkRow(id5, "E", 4, 25, 100)

	// 2. USING (VALUES (...)) AS s(col1, col2, ...) with UPDATE SET DEFAULT + INSERT!
	valMsgs := c.query(t, fmt.Sprintf(`
		MERGE INTO inventory AS i
		USING (VALUES (%d, 'A', 2), (%d, 'F', 3)) AS s(id, sku, delta)
		ON i.id = s.id
		WHEN MATCHED THEN UPDATE SET qty = i.qty + s.delta, unit_price = DEFAULT
		WHEN NOT MATCHED THEN INSERT (id, sku, qty) VALUES (s.id, s.sku, s.delta)
	`, id1, id6))
	wireRequireOK(t, valMsgs, 'I')
	if tag := wireCommandTag(t, valMsgs); tag != "MERGE 2" {
		t.Fatalf("VALUES MERGE tag = %q, want %q", tag, "MERGE 2")
	}
	// id1: qty 10+2=12, unit_price=DEFAULT(10), total=120; id6: qty=3, unit_price=DEFAULT(10), total=30.
	rows = wireRows(t, c.query(t, fmt.Sprintf(`SELECT id, sku, qty, unit_price, total_value FROM inventory WHERE id IN (%d, %d) ORDER BY id`, id1, id6)))
	gotByID = make(map[string][]string, len(rows))
	for _, r := range rows {
		gotByID[r[0]] = r
	}
	checkRow(id1, "A", 12, 10, 120)
	checkRow(id6, "F", 3, 10, 30)

	// 3. USING (SELECT ...) subquery + public.-qualified table names.
	subMsgs := c.query(t, fmt.Sprintf(`
		MERGE INTO public.inventory AS i
		USING (SELECT id, delta FROM public.shipments WHERE id = %d) AS s
		ON i.id = s.id
		WHEN MATCHED THEN UPDATE SET qty = i.qty + 1
	`, id3))
	wireRequireOK(t, subMsgs, 'I')
	if tag := wireCommandTag(t, subMsgs); tag != "MERGE 1" {
		t.Fatalf("subquery MERGE tag = %q, want %q", tag, "MERGE 1")
	}
	subCheck := wireRows(t, c.query(t, fmt.Sprintf(`SELECT qty, total_value FROM inventory WHERE id = %d`, id3)))
	if len(subCheck) != 1 || subCheck[0][0] != "13" || subCheck[0][1] != "130" {
		t.Fatalf("after subquery MERGE id3 = %v, want [[13 130]]", subCheck)
	}

	// 4. Self-merge: MERGE INTO inventory AS dst USING inventory AS src (pre-MERGE snapshot).
	selfMsgs := c.query(t, fmt.Sprintf(`
		MERGE INTO inventory AS dst
		USING inventory AS src
		ON dst.id = src.id AND src.id IN (%d, %d)
		WHEN MATCHED THEN UPDATE SET qty = dst.qty + src.qty
	`, id1, id6))
	wireRequireOK(t, selfMsgs, 'I')
	if tag := wireCommandTag(t, selfMsgs); tag != "MERGE 2" {
		t.Fatalf("self-merge tag = %q, want %q", tag, "MERGE 2")
	}
	selfRows := wireRows(t, c.query(t, fmt.Sprintf(`SELECT id, qty, total_value FROM inventory WHERE id IN (%d, %d) ORDER BY id`, id1, id6)))
	selfByID := map[string]string{selfRows[0][0]: selfRows[0][1], selfRows[1][0]: selfRows[1][1]}
	if selfByID[strconv.Itoa(id1)] != "24" || selfByID[strconv.Itoa(id6)] != "6" {
		t.Fatalf("after self-merge = %v, want {%d:24, %d:6}", selfByID, id1, id6)
	}

	// 5. Extended protocol parameterized $1..$N across USING, ON, WHEN AND, UPDATE SET, INSERT VALUES.
	id7 := leftIDs[3]
	extMsgs := wireExtendedQueryWithOIDs(t, c, `
		MERGE INTO inventory AS i
		USING (
			SELECT $1::INTEGER AS id, $2::TEXT AS sku, $3::INTEGER AS delta
			UNION ALL
			SELECT $4::INTEGER AS id, $5::TEXT AS sku, $6::INTEGER AS delta
		) AS s
		ON i.id = s.id AND s.delta > $7
		WHEN MATCHED AND i.qty >= $8 THEN UPDATE SET qty = i.qty + $9::INTEGER
		WHEN NOT MATCHED THEN INSERT (id, sku, qty) VALUES (s.id, s.sku, s.delta + $10::INTEGER)
	`, []uint32{0, 0, 0, 0, 0, 0, 23, 23, 0, 0}, [][]byte{
		[]byte(strconv.Itoa(id6)), []byte("F"), []byte("5"),
		[]byte(strconv.Itoa(id7)), []byte("G"), []byte("8"),
		[]byte("0"),
		[]byte("1"),
		[]byte("4"),
		[]byte("2"),
	})
	wireRequireOK(t, extMsgs, 'I')
	if tag := wireCommandTag(t, extMsgs); tag != "MERGE 2" {
		t.Fatalf("extended parameterized MERGE tag = %q, want %q", tag, "MERGE 2")
	}
	extRows := wireRows(t, c.query(t, fmt.Sprintf(`SELECT id, qty, total_value FROM inventory WHERE id IN (%d, %d) ORDER BY id`, id6, id7)))
	extByID := map[string]string{extRows[0][0]: extRows[0][1], extRows[1][0]: extRows[1][1]}
	if extByID[strconv.Itoa(id6)] != "10" || extByID[strconv.Itoa(id7)] != "10" {
		t.Fatalf("after extended MERGE = %v, want {%d:10, %d:10}", extByID, id6, id7)
	}

	// 5b. Extended protocol VALUES ($1, $2, $3) with typed PostgreSQL OIDs (INT4=23, TEXT=25).
	id8 := rightIDs[3]
	valExtMsgs := wireExtendedQueryWithOIDs(t, c, `
		MERGE INTO inventory AS i
		USING (VALUES ($1, $2, $3)) AS s(id, sku, delta)
		ON i.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, sku, qty) VALUES (s.id, s.sku, s.delta)
	`, []uint32{23, 25, 23}, [][]byte{
		[]byte(strconv.Itoa(id8)), []byte("H"), []byte("11"),
	})
	wireRequireOK(t, valExtMsgs, 'I')
	if tag := wireCommandTag(t, valExtMsgs); tag != "MERGE 1" {
		t.Fatalf("extended VALUES MERGE tag = %q, want %q", tag, "MERGE 1")
	}
	valExtCheck := wireRows(t, c.query(t, fmt.Sprintf(`SELECT sku, qty, total_value FROM inventory WHERE id = %d`, id8)))
	if len(valExtCheck) != 1 || strings.Trim(valExtCheck[0][0], `"`) != "H" || valExtCheck[0][1] != "11" || valExtCheck[0][2] != "110" {
		t.Fatalf("after extended VALUES MERGE id8 = %v, want [[H 11 110]]", valExtCheck)
	}

	// 6. WHEN NOT MATCHED THEN INSERT DEFAULT VALUES with SERIAL PRIMARY KEY.
	defMsgs := c.query(t, `
		MERGE INTO def_tgt AS d
		USING (VALUES (1), (2)) AS s(k)
		ON d.id = s.k
		WHEN NOT MATCHED THEN INSERT DEFAULT VALUES
	`)
	wireRequireOK(t, defMsgs, 'I')
	if tag := wireCommandTag(t, defMsgs); tag != "MERGE 2" {
		t.Fatalf("INSERT DEFAULT VALUES tag = %q, want %q", tag, "MERGE 2")
	}
	defCnt := wireRows(t, c.query(t, `SELECT COUNT(*) FROM def_tgt WHERE tag = 'def'`))
	if len(defCnt) != 1 || defCnt[0][0] != "2" {
		t.Fatalf("def_tgt count = %v, want [[2]]", defCnt)
	}

	// 7. EXPLAIN MERGE (non-mutating) and EXPLAIN ANALYZE MERGE (mutating + actual counts).
	expMsgs := c.query(t, fmt.Sprintf(`
		EXPLAIN MERGE INTO inventory AS i
		USING (VALUES (%d, 99)) AS s(id, delta)
		ON i.id = s.id
		WHEN MATCHED THEN UPDATE SET qty = i.qty + s.delta
	`, id6))
	wireRequireOK(t, expMsgs, 'I')
	expRows := wireRows(t, expMsgs)
	if len(expRows) != 1 || !strings.Contains(expRows[0][0], "Merge on inventory") || !strings.Contains(expRows[0][0], "Clause 1: WHEN MATCHED THEN UPDATE") {
		t.Fatalf("EXPLAIN MERGE = %v", expRows)
	}
	// Verify plain EXPLAIN did NOT modify id6.
	afterExp := wireRows(t, c.query(t, fmt.Sprintf(`SELECT qty FROM inventory WHERE id = %d`, id6)))
	if len(afterExp) != 1 || afterExp[0][0] != "10" {
		t.Fatalf("plain EXPLAIN mutated row id6: %v", afterExp)
	}

	analyzeMsgs := c.query(t, fmt.Sprintf(`
		EXPLAIN ANALYZE MERGE INTO inventory AS i
		USING (VALUES (%d, 5)) AS s(id, delta)
		ON i.id = s.id
		WHEN MATCHED THEN UPDATE SET qty = i.qty + s.delta
	`, id6))
	wireRequireOK(t, analyzeMsgs, 'I')
	analyzeRows := wireRows(t, analyzeMsgs)
	if len(analyzeRows) != 1 || !strings.Contains(analyzeRows[0][0], "Actual: rows=1 (inserted=0, updated=1, deleted=0)") {
		t.Fatalf("EXPLAIN ANALYZE MERGE = %v", analyzeRows)
	}
	afterAnalyze := wireRows(t, c.query(t, fmt.Sprintf(`SELECT qty FROM inventory WHERE id = %d`, id6)))
	if len(afterAnalyze) != 1 || afterAnalyze[0][0] != "15" {
		t.Fatalf("EXPLAIN ANALYZE id6 qty = %v, want [[15]]", afterAnalyze)
	}

	// 8. Undefined target or source table -> SQLSTATE 42P01.
	if code := wireErrorSQLState(t, c.query(t, `
		MERGE INTO no_such_table AS t
		USING (VALUES (1)) AS s(id)
		ON t.id = s.id
		WHEN MATCHED THEN DELETE
	`)); code != "42P01" {
		t.Fatalf("missing target SQLSTATE = %q, want 42P01", code)
	}
	if code := wireErrorSQLState(t, c.query(t, `
		MERGE INTO inventory AS t
		USING no_such_source AS s
		ON t.id = s.id
		WHEN MATCHED THEN DELETE
	`)); code != "42P01" {
		t.Fatalf("missing source SQLSTATE = %q, want 42P01", code)
	}
}

func TestClusterMergeReturning(t *testing.T) {
	exec, snap, coord, srv := newClusterMergeTestServer(t, []struct {
		name string
		ddl  string
	}{
		{
			"items",
			`CREATE TABLE items (
				id INTEGER PRIMARY KEY,
				tag TEXT NOT NULL,
				val INTEGER NOT NULL DEFAULT 1,
				doubled INTEGER GENERATED ALWAYS AS (val * 2) STORED NOT NULL
			)`,
		},
	})
	leftIDs, rightIDs := discoverTwoShardIntKeys(t, exec, coord, snap, "items", 3)
	id1, id2, id3, id4 := leftIDs[0], rightIDs[0], leftIDs[1], rightIDs[1]

	c := openSQLDiagnosticWireSession(t, srv)
	wireRequireOK(t, c.query(t, fmt.Sprintf(
		`INSERT INTO items (id, tag, val) VALUES (%d, 'del', 10), (%d, 'upd', 20), (%d, 'skip', 30)`,
		id1, id2, id3,
	)), 'I')

	// Mixed DELETE + UPDATE + DO NOTHING + INSERT with RETURNING target alias + expression + generated col.
	msgs := c.query(t, fmt.Sprintf(`
		MERGE INTO items AS t
		USING (VALUES
			(%d, 'del', 0),
			(%d, 'upd2', 25),
			(%d, 'skip', 99),
			(%d, 'ins4', 40)
		) AS s(id, tag, val)
		ON t.id = s.id
		WHEN MATCHED AND s.tag = 'skip' THEN DO NOTHING
		WHEN MATCHED AND s.tag = 'del' THEN DELETE
		WHEN MATCHED THEN UPDATE SET tag = s.tag, val = s.val
		WHEN NOT MATCHED THEN INSERT (id, tag, val) VALUES (s.id, s.tag, s.val)
		RETURNING t.id, t.tag, t.val + 1 AS bumped, t.doubled
	`, id1, id2, id3, id4))
	wireRequireOK(t, msgs, 'I')
	if tag := wireCommandTag(t, msgs); tag != "MERGE 3" {
		t.Fatalf("MERGE RETURNING tag = %q, want %q", tag, "MERGE 3")
	}
	retRows := wireRows(t, msgs)
	if len(retRows) != 3 {
		t.Fatalf("MERGE RETURNING rows = %v, want 3 rows", retRows)
	}
	want := [][]string{
		{strconv.Itoa(id1), "del", "11", "20"},  // deleted pre-image
		{strconv.Itoa(id2), "upd2", "26", "50"}, // updated post-image with recomputed doubled
		{strconv.Itoa(id4), "ins4", "41", "80"}, // inserted post-image with computed doubled
	}
	for i := range want {
		gotBumped, err := strconv.ParseFloat(retRows[i][2], 64)
		wantBumped, _ := strconv.ParseFloat(want[i][2], 64)
		if retRows[i][0] != want[i][0] || strings.Trim(retRows[i][1], `"`) != want[i][1] || err != nil || gotBumped != wantBumped || retRows[i][3] != want[i][3] {
			t.Fatalf("RETURNING row %d = %v, want %v", i, retRows[i], want[i])
		}
	}

	// 0-row MERGE RETURNING returns 0 rows and CommandComplete("MERGE 0").
	zeroMsgs := c.query(t, `
		MERGE INTO items AS t
		USING (VALUES (999999)) AS s(id)
		ON t.id = s.id
		WHEN MATCHED THEN DELETE
		RETURNING t.id, t.tag
	`)
	wireRequireOK(t, zeroMsgs, 'I')
	if tag := wireCommandTag(t, zeroMsgs); tag != "MERGE 0" {
		t.Fatalf("0-row MERGE RETURNING tag = %q, want %q", tag, "MERGE 0")
	}
	if zRows := wireRows(t, zeroMsgs); len(zRows) != 0 {
		t.Fatalf("0-row MERGE RETURNING rows = %v, want 0", zRows)
	}

	// Extended protocol parameterized MERGE ... RETURNING *.
	id5 := leftIDs[2]
	extRet := wireExtendedQuery(t, c, `
		MERGE INTO items AS t
		USING (SELECT $1::INTEGER AS id, $2::TEXT AS tag, $3::INTEGER AS val) AS s
		ON t.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, tag, val) VALUES (s.id, s.tag, s.val)
		RETURNING *
	`, [][]byte{[]byte(strconv.Itoa(id5)), []byte("ext_star"), []byte("7")})
	wireRequireOK(t, extRet, 'I')
	if tag := wireCommandTag(t, extRet); tag != "MERGE 1" {
		t.Fatalf("extended MERGE RETURNING * tag = %q, want %q", tag, "MERGE 1")
	}
	starRows := wireRows(t, extRet)
	if len(starRows) != 1 || !strings.Contains(starRows[0][0], `"ext_star"`) || !strings.Contains(starRows[0][0], `"doubled":14`) {
		t.Fatalf("extended MERGE RETURNING * = %v", starRows)
	}
}

func TestClusterMergeCardinality21000AndAtomicRollback(t *testing.T) {
	exec, snap, coord, srv := newClusterMergeTestServer(t, []struct {
		name string
		ddl  string
	}{
		{"items", `CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER NOT NULL)`},
	})
	leftIDs, rightIDs := discoverTwoShardIntKeys(t, exec, coord, snap, "items", 2)
	idLeft, idRight, idNew := leftIDs[0], rightIDs[0], leftIDs[1]

	c := openSQLDiagnosticWireSession(t, srv)
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO items (id, val) VALUES (%d, 10), (%d, 20)`, idLeft, idRight)), 'I')

	// Duplicate UPDATE touching idRight twice AFTER updating idLeft and inserting idNew -> SQLSTATE 21000 + atomic rollback!
	dupMsgs := c.query(t, fmt.Sprintf(`
		MERGE INTO items AS t
		USING (VALUES
			(%d, 111),
			(%d, 999),
			(%d, 222),
			(%d, 333)
		) AS s(id, val)
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET val = s.val
		WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)
	`, idLeft, idNew, idRight, idRight))
	if code := wireErrorSQLState(t, dupMsgs); code != "21000" {
		t.Fatalf("duplicate match SQLSTATE = %q, want 21000", code)
	}

	// Verify ZERO partial writes on BOTH shards!
	rows := wireRows(t, c.query(t, `SELECT id, val FROM items ORDER BY id`))
	if len(rows) != 2 {
		t.Fatalf("after 21000 rollback rows = %v, want 2 rows (zero partial writes)", rows)
	}
	byID := map[string]string{rows[0][0]: rows[0][1], rows[1][0]: rows[1][1]}
	if byID[strconv.Itoa(idLeft)] != "10" || byID[strconv.Itoa(idRight)] != "20" {
		t.Fatalf("after 21000 rollback values = %v, want {%d:10, %d:20}", byID, idLeft, idRight)
	}

	// UPDATE then DELETE on same row -> 21000 + atomic rollback!
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO items AS t
		USING (VALUES (%d, 'u', 55), (%d, 'd', 0)) AS s(id, op, val)
		ON t.id = s.id
		WHEN MATCHED AND s.op = 'u' THEN UPDATE SET val = s.val
		WHEN MATCHED AND s.op = 'd' THEN DELETE
	`, idLeft, idLeft))); code != "21000" {
		t.Fatalf("update+delete same row SQLSTATE = %q, want 21000", code)
	}

	// DO NOTHING then UPDATE on same target row -> succeeds (DO NOTHING does not affect row).
	okMsgs := c.query(t, fmt.Sprintf(`
		MERGE INTO items AS t
		USING (VALUES (%d, 'skip', 0), (%d, 'upd', 77)) AS s(id, op, val)
		ON t.id = s.id
		WHEN MATCHED AND s.op = 'skip' THEN DO NOTHING
		WHEN MATCHED THEN UPDATE SET val = s.val
	`, idLeft, idLeft))
	wireRequireOK(t, okMsgs, 'I')
	if tag := wireCommandTag(t, okMsgs); tag != "MERGE 1" {
		t.Fatalf("DO NOTHING + UPDATE tag = %q, want %q", tag, "MERGE 1")
	}
	after := wireRows(t, c.query(t, fmt.Sprintf(`SELECT val FROM items WHERE id = %d`, idLeft)))
	if len(after) != 1 || after[0][0] != "77" {
		t.Fatalf("after DO NOTHING + UPDATE idLeft = %v, want [[77]]", after)
	}
}

func TestClusterMergeConstraintsNotNullCheckUniqueFKAndGenerated(t *testing.T) {
	exec, snap, coord, srv := newClusterMergeTestServer(t, []struct {
		name string
		ddl  string
	}{
		{"parents", `CREATE TABLE parents (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`},
		{
			"children",
			`CREATE TABLE children (
				id INTEGER PRIMARY KEY,
				parent_id INTEGER NOT NULL REFERENCES parents (id) ON DELETE CASCADE,
				sku TEXT UNIQUE,
				qty INTEGER NOT NULL DEFAULT 1 CHECK (qty >= 0),
				total INTEGER GENERATED ALWAYS AS (qty * 10) STORED NOT NULL
			)`,
		},
		{
			"strict_refs",
			`CREATE TABLE strict_refs (
				id INTEGER PRIMARY KEY,
				parent_id INTEGER REFERENCES parents (id) ON DELETE RESTRICT
			)`,
		},
		{
			"notes",
			`CREATE TABLE notes (
				id INTEGER PRIMARY KEY,
				parent_id INTEGER REFERENCES parents (id) ON DELETE SET NULL
			)`,
		},
	})
	pLeft, pRight := discoverTwoShardIntKeys(t, exec, coord, snap, "parents", 2)
	cLeft, cRight := discoverTwoShardIntKeys(t, exec, coord, snap, "children", 3)
	p1, p2, p3 := pLeft[0], pRight[0], pLeft[1]
	c1, c2, c3, c4 := cLeft[0], cRight[0], cLeft[1], cRight[1]

	c := openSQLDiagnosticWireSession(t, srv)
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO parents (id, name) VALUES (%d, 'p1'), (%d, 'p2'), (%d, 'p3')`, p1, p2, p3)), 'I')
	wireRequireOK(t, c.query(t, fmt.Sprintf(
		`INSERT INTO children (id, parent_id, sku, qty) VALUES (%d, %d, 'SKU-1', 5), (%d, %d, 'SKU-2', 8)`,
		c1, p1, c2, p2,
	)), 'I')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO strict_refs (id, parent_id) VALUES (1, %d)`, p1)), 'I')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO notes (id, parent_id) VALUES (1, %d)`, p2)), 'I')

	// 1. NOT NULL violation (23502) on INSERT & UPDATE (with prior valid update rolled back!).
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO children AS t
		USING (VALUES (%d, %d, 'SKU-1', 99), (%d, %d, 'SKU-3', NULL)) AS s(id, pid, sku, qty)
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET qty = s.qty
		WHEN NOT MATCHED THEN INSERT (id, parent_id, sku, qty) VALUES (s.id, s.pid, s.sku, s.qty)
	`, c1, p1, c3, p1))); code != "23502" {
		t.Fatalf("NOT NULL INSERT SQLSTATE = %q, want 23502", code)
	}
	// Verify c1 was NOT modified (atomic rollback).
	if r := wireRows(t, c.query(t, fmt.Sprintf(`SELECT qty FROM children WHERE id = %d`, c1))); len(r) != 1 || r[0][0] != "5" {
		t.Fatalf("c1 qty after 23502 rollback = %v, want [[5]]", r)
	}
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO children AS t
		USING (VALUES (%d)) AS s(id)
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET qty = NULL
	`, c1))); code != "23502" {
		t.Fatalf("NOT NULL UPDATE SQLSTATE = %q, want 23502", code)
	}

	// 2. CHECK violation (23514) on UPDATE & INSERT.
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO children AS t
		USING (VALUES (%d, -5)) AS s(id, qty)
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET qty = s.qty
	`, c1))); code != "23514" {
		t.Fatalf("CHECK UPDATE SQLSTATE = %q, want 23514", code)
	}
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO children AS t
		USING (VALUES (%d, %d, 'SKU-NEG', -1)) AS s(id, pid, sku, qty)
		ON t.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, parent_id, sku, qty) VALUES (s.id, s.pid, s.sku, s.qty)
	`, c3, p1))); code != "23514" {
		t.Fatalf("CHECK INSERT SQLSTATE = %q, want 23514", code)
	}

	// 3. UNIQUE violation (23505) on UNIQUE column and duplicate PK in WHEN NOT MATCHED.
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO children AS t
		USING (VALUES (%d, %d, 'SKU-1', 2)) AS s(id, pid, sku, qty)
		ON t.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, parent_id, sku, qty) VALUES (s.id, s.pid, s.sku, s.qty)
	`, c3, p1))); code != "23505" {
		t.Fatalf("UNIQUE sku collision SQLSTATE = %q, want 23505", code)
	}
	// Duplicate PK across two WHEN NOT MATCHED rows -> 23505 + rollback.
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO children AS t
		USING (VALUES (%d, %d, 'SKU-X1', 1), (%d, %d, 'SKU-X2', 2)) AS s(id, pid, sku, qty)
		ON t.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, parent_id, sku, qty) VALUES (s.id, s.pid, s.sku, s.qty)
	`, c3, p1, c3, p1))); code != "23505" {
		t.Fatalf("duplicate PK in MERGE INSERT SQLSTATE = %q, want 23505", code)
	}
	// Multiple NULLs in UNIQUE sku column MUST succeed (SQL NULL semantics).
	wireRequireOK(t, c.query(t, fmt.Sprintf(`
		MERGE INTO children AS t
		USING (VALUES (%d, %d, NULL, 3), (%d, %d, NULL, 4)) AS s(id, pid, sku, qty)
		ON t.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, parent_id, sku, qty) VALUES (s.id, s.pid, s.sku, s.qty)
	`, c3, p1, c4, p2)), 'I')

	// 4. GENERATED ALWAYS AS (...) STORED explicit write -> 428C9.
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO children AS t
		USING (VALUES (%d, 999)) AS s(id, total)
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET total = s.total
	`, c1))); code != "428C9" {
		t.Fatalf("generated column UPDATE SQLSTATE = %q, want 428C9", code)
	}

	// 5. FOREIGN KEY violation (23503) on INSERT (with prior valid update rolled back!).
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO children AS t
		USING (VALUES (%d, %d, 'SKU-1', 77), (9999, 88888, 'SKU-ORPHAN', 1)) AS s(id, pid, sku, qty)
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET qty = s.qty
		WHEN NOT MATCHED THEN INSERT (id, parent_id, sku, qty) VALUES (s.id, s.pid, s.sku, s.qty)
	`, c1, p1))); code != "23503" {
		t.Fatalf("FK orphan INSERT SQLSTATE = %q, want 23503", code)
	}
	if r := wireRows(t, c.query(t, fmt.Sprintf(`SELECT qty FROM children WHERE id = %d`, c1))); len(r) != 1 || r[0][0] != "5" {
		t.Fatalf("c1 qty after FK 23503 rollback = %v, want [[5]]", r)
	}

	// 6. FOREIGN KEY ON DELETE RESTRICT (23503) when deleting p1.
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO parents AS p
		USING (VALUES (%d)) AS s(id)
		ON p.id = s.id
		WHEN MATCHED THEN DELETE
	`, p1))); code != "23503" {
		t.Fatalf("FK ON DELETE RESTRICT SQLSTATE = %q, want 23503", code)
	}

	// 7. FOREIGN KEY ON DELETE CASCADE (children) + ON DELETE SET NULL (notes) when deleting p2!
	delParentMsgs := c.query(t, fmt.Sprintf(`
		MERGE INTO parents AS p
		USING (VALUES (%d)) AS s(id)
		ON p.id = s.id
		WHEN MATCHED THEN DELETE
	`, p2))
	wireRequireOK(t, delParentMsgs, 'I')
	if tag := wireCommandTag(t, delParentMsgs); tag != "MERGE 1" {
		t.Fatalf("parent MERGE DELETE tag = %q, want %q", tag, "MERGE 1")
	}
	if cnt := wireRows(t, c.query(t, fmt.Sprintf(`SELECT COUNT(*) FROM children WHERE parent_id = %d`, p2))); len(cnt) != 1 || cnt[0][0] != "0" {
		t.Fatalf("children count after ON DELETE CASCADE = %v, want [[0]]", cnt)
	}
	if note := wireRows(t, c.query(t, `SELECT parent_id FROM notes WHERE id = 1`)); len(note) != 1 || note[0][0] != "<NULL>" {
		t.Fatalf("notes.parent_id after ON DELETE SET NULL = %v, want [[<NULL>]]", note)
	}
}

func TestClusterMergeInteractiveTxSavepointAndRollback(t *testing.T) {
	exec, snap, coord, srv := newClusterMergeTestServer(t, []struct {
		name string
		ddl  string
	}{
		{"accounts", `CREATE TABLE accounts (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL CHECK (bal >= 0))`},
	})
	leftIDs, rightIDs := discoverTwoShardIntKeys(t, exec, coord, snap, "accounts", 2)
	a1, a2, a3, a4 := leftIDs[0], rightIDs[0], leftIDs[1], rightIDs[1]

	c := openSQLDiagnosticWireSession(t, srv)
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO accounts (id, bal) VALUES (%d, 100), (%d, 200)`, a1, a2)), 'I')

	// BEGIN -> INSERT a3 -> SAVEPOINT sp1 -> MERGE (updates a1, deletes a2, updates uncommitted a3, inserts a4)
	// -> verify read-your-own-writes -> ROLLBACK TO sp1 -> verify MERGE undone -> MERGE again -> COMMIT.
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO accounts (id, bal) VALUES (%d, 300)`, a3)), 'T')
	wireRequireOK(t, c.query(t, `SAVEPOINT sp1`), 'T')

	mergeMsgs := c.query(t, fmt.Sprintf(`
		MERGE INTO accounts AS a
		USING (VALUES (%d, 50), (%d, 0), (%d, 25), (%d, 400)) AS s(id, delta)
		ON a.id = s.id
		WHEN MATCHED AND s.delta = 0 THEN DELETE
		WHEN MATCHED THEN UPDATE SET bal = a.bal + s.delta
		WHEN NOT MATCHED THEN INSERT (id, bal) VALUES (s.id, s.delta)
		RETURNING a.id, a.bal
	`, a1, a2, a3, a4))
	wireRequireOK(t, mergeMsgs, 'T')
	if tag := wireCommandTag(t, mergeMsgs); tag != "MERGE 4" {
		t.Fatalf("tx MERGE tag = %q, want %q", tag, "MERGE 4")
	}

	// Read-your-own-writes before ROLLBACK TO sp1: a1=150, a3=325, a4=400 (a2 deleted).
	midRows := wireRows(t, c.query(t, `SELECT id, bal FROM accounts ORDER BY id`))
	if len(midRows) != 3 {
		t.Fatalf("mid-tx rows = %v, want 3", midRows)
	}

	// ROLLBACK TO SAVEPOINT sp1 undoes the entire MERGE while keeping INSERT a3!
	wireRequireOK(t, c.query(t, `ROLLBACK TO SAVEPOINT sp1`), 'T')
	afterSP := wireRows(t, c.query(t, `SELECT id, bal FROM accounts ORDER BY id`))
	if len(afterSP) != 3 {
		t.Fatalf("after ROLLBACK TO sp1 rows = %v, want 3 (a1=100, a2=200, a3=300)", afterSP)
	}
	byID := map[string]string{afterSP[0][0]: afterSP[0][1], afterSP[1][0]: afterSP[1][1], afterSP[2][0]: afterSP[2][1]}
	if byID[strconv.Itoa(a1)] != "100" || byID[strconv.Itoa(a2)] != "200" || byID[strconv.Itoa(a3)] != "300" {
		t.Fatalf("after ROLLBACK TO sp1 values = %v, want {%d:100, %d:200, %d:300}", byID, a1, a2, a3)
	}

	// Failed MERGE (CHECK violation) inside tx -> ROLLBACK TO sp1 recovers cleanly.
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO accounts AS a
		USING (VALUES (%d, -500)) AS s(id, delta)
		ON a.id = s.id
		WHEN MATCHED THEN UPDATE SET bal = a.bal + s.delta
	`, a1))); code != "23514" {
		t.Fatalf("tx failed MERGE SQLSTATE = %q, want 23514", code)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK TO SAVEPOINT sp1`), 'T')

	// Valid MERGE + COMMIT.
	wireRequireOK(t, c.query(t, fmt.Sprintf(`
		MERGE INTO accounts AS a
		USING (VALUES (%d, 10), (%d, 450)) AS s(id, val)
		ON a.id = s.id
		WHEN MATCHED THEN UPDATE SET bal = a.bal + s.val
		WHEN NOT MATCHED THEN INSERT (id, bal) VALUES (s.id, s.val)
	`, a2, a4)), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	finalRows := wireRows(t, c.query(t, `SELECT id, bal FROM accounts ORDER BY id`))
	if len(finalRows) != 4 {
		t.Fatalf("post-commit rows = %v, want 4", finalRows)
	}
	finalByID := make(map[string]string, len(finalRows))
	for _, r := range finalRows {
		finalByID[r[0]] = r[1]
	}
	if finalByID[strconv.Itoa(a1)] != "100" || finalByID[strconv.Itoa(a2)] != "210" ||
		finalByID[strconv.Itoa(a3)] != "300" || finalByID[strconv.Itoa(a4)] != "450" {
		t.Fatalf("post-commit state = %v", finalByID)
	}

	// Full tx ROLLBACK discards MERGE writes.
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`
		MERGE INTO accounts AS a
		USING (VALUES (%d)) AS s(id)
		ON a.id = s.id
		WHEN MATCHED THEN DELETE
	`, a1)), 'T')
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
	if r := wireRows(t, c.query(t, fmt.Sprintf(`SELECT bal FROM accounts WHERE id = %d`, a1))); len(r) != 1 || r[0][0] != "100" {
		t.Fatalf("after ROLLBACK a1 = %v, want [[100]]", r)
	}

	// READ ONLY transaction rejects MERGE with 25006.
	wireRequireOK(t, c.query(t, `BEGIN READ ONLY`), 'T')
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(`
		MERGE INTO accounts AS a
		USING (VALUES (%d, 1)) AS s(id, val)
		ON a.id = s.id
		WHEN MATCHED THEN UPDATE SET bal = s.val
	`, a1))); code != "25006" {
		t.Fatalf("READ ONLY MERGE SQLSTATE = %q, want 25006", code)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
}

func TestClusterMergeStandaloneWritePathWithGlobalUniqueIndex(t *testing.T) {
	// Use the 2-shard rf3DMLCluster whose `accounts` table has a READY global
	// UNIQUE index on `/email`. DistributedTxn refuses global-index writes with
	// ErrGlobalIndexMaintenanceUnsupported, so standalone MERGE routes through
	// WriteBatch / Write and maintains the global unique index atomically.
	cluster, keys := newRF3DMLCluster(t)
	snap := cluster.snapshot

	distAdapter := NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())
	distAdapter.OnCommitSingleGroup = func(context.Context, uint64, uint64, hlc.Timestamp, hlc.Timestamp, [][]byte, []distributedtxn.WriteIntent) error {
		return ErrGlobalIndexMaintenanceUnsupported
	}
	distAdapter.OnStageIntents = func(context.Context, uint64, uint64, hlc.Timestamp, hlc.Timestamp, []distributedtxn.WriteIntent) error {
		return ErrGlobalIndexMaintenanceUnsupported
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: distAdapter,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}

	authority := serviceauthz.Authority{Node: rafttransport.NodeID{8}, Generation: 1}
	var batchCalls atomic.Int64
	applyQueries := func(ctx context.Context, auth serviceauthz.Authority, qs []Query) (*Result, error) {
		authCtx, err := serviceauthz.WithAuthority(ctx, auth)
		if err != nil {
			return nil, err
		}
		targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
			authCtx, snap, qs, cluster.planner.profileFor(ClassBatch), cluster.data,
		)
		if err != nil {
			return nil, err
		}
		if !handled {
			return nil, ErrReplicatedSQLTransactionUnsupported
		}
		affected, err := cluster.applyTargets(targets)
		if err != nil {
			return nil, err
		}
		return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: affected}, nil
	}
	server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor:  cluster.planner,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
		Write: func(ctx context.Context, auth serviceauthz.Authority, q Query) (*Result, error) {
			return applyQueries(ctx, auth, []Query{q})
		},
		WriteBatch: func(ctx context.Context, auth serviceauthz.Authority, qs []Query) (*Result, error) {
			batchCalls.Add(1)
			return applyQueries(ctx, auth, qs)
		},
		DistributedTxn: coord,
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	c := openSQLDiagnosticWireSession(t, server)
	wireRequireOK(t, c.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tier, email, active, n) VALUES ('%s', 'free', 'a@x.io', true, 10), ('%s', 'free', 'b@x.io', true, 20)`,
		keys[0], keys[1],
	)), 'I')

	// MERGE updates keys[0], deletes keys[1], inserts 'new-acc' with RETURNING via standalone WriteBatch!
	msgs := c.query(t, fmt.Sprintf(`
		MERGE INTO accounts AS a
		USING (VALUES ('%s', 'pro', 'a2@x.io', 50), ('%s', 'del', 'del@x.io', 0), ('new-acc', 'ent', 'c@x.io', 100)) AS s(id, tier, email, n)
		ON a.id = s.id
		WHEN MATCHED AND s.tier = 'del' THEN DELETE
		WHEN MATCHED THEN UPDATE SET tier = s.tier, email = s.email, n = s.n
		WHEN NOT MATCHED THEN INSERT (id, tier, email, active, n) VALUES (s.id, s.tier, s.email, true, s.n)
		RETURNING a.id, a.email, a.n
	`, keys[0], keys[1]))
	wireRequireOK(t, msgs, 'I')
	if tag := wireCommandTag(t, msgs); tag != "MERGE 3" {
		t.Fatalf("global-index MERGE tag = %q, want %q", tag, "MERGE 3")
	}
	if batchCalls.Load() == 0 {
		t.Fatal("expected MERGE on global-index table to dispatch via WriteBatch")
	}
	ret := wireRows(t, msgs)
	if len(ret) != 3 ||
		strings.Trim(ret[0][0], `"`) != keys[0] || strings.Trim(ret[0][1], `"`) != "a2@x.io" || ret[0][2] != "50" ||
		strings.Trim(ret[1][0], `"`) != keys[1] || strings.Trim(ret[1][1], `"`) != "b@x.io" || ret[1][2] != "20" ||
		strings.Trim(ret[2][0], `"`) != "new-acc" || strings.Trim(ret[2][1], `"`) != "c@x.io" || ret[2][2] != "100" {
		t.Fatalf("global-index MERGE RETURNING = %v", ret)
	}

	// Duplicate global unique index email -> SQLSTATE 23505 BEFORE dispatching WriteBatch!
	beforeBatches := batchCalls.Load()
	if code := wireErrorSQLState(t, c.query(t, `
		MERGE INTO accounts AS a
		USING (VALUES ('dup-acc', 'free', 'c@x.io', 1)) AS s(id, tier, email, n)
		ON a.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, tier, email, active, n) VALUES (s.id, s.tier, s.email, true, s.n)
	`)); code != "23505" {
		t.Fatalf("global-index UNIQUE violation SQLSTATE = %q, want 23505", code)
	}
	if batchCalls.Load() != beforeBatches {
		t.Fatalf("failed MERGE should not dispatch WriteBatch")
	}
}

func TestLiveRF3ClusterMergeCrossShardAtomicityAndDurability(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	c := openSQLDiagnosticWireSession(t, h.server)

	// Seed one row on left shard and one row on right shard.
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10), ('%s', 20)`, h.leftKey, h.rightKey)), 'I')

	// 1. Standalone multi-shard MERGE spanning left & right shards:
	//    - leftKey:  UPDATE n = t.n + s.n (10 + 5 = 15)
	//    - rightKey: DELETE
	//    - rightKey2: INSERT (n = 99)
	//    - leftKey2:  DO NOTHING
	msgs := c.query(t, fmt.Sprintf(`
		MERGE INTO messages AS t
		USING (VALUES
			('%s', 5, 'u'),
			('%s', 0, 'd'),
			('%s', 99, 'i'),
			('%s', 1, 'skip')
		) AS s(id, n, op)
		ON t.id = s.id
		WHEN MATCHED AND s.op = 'd' THEN DELETE
		WHEN MATCHED THEN UPDATE SET n = t.n + s.n
		WHEN NOT MATCHED AND s.op = 'skip' THEN DO NOTHING
		WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, s.n)
		RETURNING t.id, t.n
	`, h.leftKey, h.rightKey, h.rightKey2, h.leftKey2))
	wireRequireOK(t, msgs, 'I')
	if tag := wireCommandTag(t, msgs); tag != "MERGE 3" {
		t.Fatalf("live RF3 MERGE tag = %q, want %q", tag, "MERGE 3")
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked intents after live RF3 MERGE commit")
	}

	// 2. Duplicate-match cardinality violation (21000) across shards must roll back atomically!
	dupMsgs := c.query(t, fmt.Sprintf(`
		MERGE INTO messages AS t
		USING (VALUES
			('%s', 777),
			('%s', 500),
			('%s', 600)
		) AS s(id, n)
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET n = s.n
		WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, s.n)
	`, h.leftKey2, h.rightKey2, h.rightKey2))
	if code := wireErrorSQLState(t, dupMsgs); code != "21000" {
		t.Fatalf("live RF3 duplicate match SQLSTATE = %q, want 21000", code)
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked intents after live RF3 21000 rollback")
	}

	// 3. Interactive BEGIN -> SAVEPOINT -> MERGE -> ROLLBACK TO -> MERGE -> COMMIT over real RF3!
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `SAVEPOINT sp_merge`), 'T')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`
		MERGE INTO messages AS t
		USING (VALUES ('%s', 1234)) AS s(id, n)
		ON t.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, s.n)
	`, h.leftKey2)), 'T')
	wireRequireOK(t, c.query(t, `ROLLBACK TO SAVEPOINT sp_merge`), 'T')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`
		MERGE INTO messages AS t
		USING (VALUES ('%s', 25), ('%s', 42)) AS s(id, n)
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET n = t.n + s.n
		WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, s.n)
	`, h.leftKey, h.leftKey2)), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	// 4. Crash & reopen brand-new gateway stack -> verify durability across both RF3 Raft groups!
	_, _, reopenedSrv := h.openGatewayStack(t)
	reopened := openSQLDiagnosticWireSession(t, reopenedSrv)
	rows := wireRows(t, reopened.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(rows) != 3 {
		t.Fatalf("reopened live RF3 rows = %v, want 3 durable rows", rows)
	}
	got := make(map[string]string, len(rows))
	for _, r := range rows {
		got[r[0]] = r[1]
	}
	if got[strconv.Quote(h.leftKey)] != "40" || got[strconv.Quote(h.leftKey2)] != "42" || got[strconv.Quote(h.rightKey2)] != "99" {
		t.Fatalf("reopened live RF3 state = %v, want {%q:40, %q:42, %q:99}", got, h.leftKey, h.leftKey2, h.rightKey2)
	}
	_ = sqlast.KindMerge
}
