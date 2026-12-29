package pgwire

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestMutationCTEParametersArityAndTimestampWireTypes(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "mutcte"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "mutcte"})

	requireWireOK(t, c.query(`CREATE TABLE cte_items (id TEXT PRIMARY KEY, tag TEXT NOT NULL)`))
	requireWireOK(t, c.query(`CREATE TABLE cte_ref (id TEXT PRIMARY KEY, tag TEXT NOT NULL)`))
	requireWireOK(t, c.query(`INSERT INTO cte_ref (id, tag) VALUES ('ref-1', 'mid-tag')`))
	requireWireOK(t, c.query(`CREATE TABLE cte_ts (
		id TEXT PRIMARY KEY,
		local_ts TIMESTAMP(3) NOT NULL,
		aware_ts TIMESTAMPTZ(6) NOT NULL
	)`))
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))

	runExtended := func(name, sql string, params [][]byte) [][]byte {
		t.Helper()
		c.send(msgParse, parseMsg(name, sql))
		c.send(msgBind, bindMsg("", name, nil, params, nil))
		c.send(msgExecute, executeMsg("", 0))
		c.send(msgSync, nil)
		msgs := c.until(msgReadyForQuery)
		requireWireOK(t, msgs)
		rows := rowsOf(t, msgs)
		if len(rows) != 1 {
			t.Fatalf("%s returned %d rows, want 1", name, len(rows))
		}
		return rows[0]
	}

	// 1. $1 in CTE, $2 outside.
	row := runExtended(
		"cte_1_2",
		`WITH m AS (INSERT INTO cte_items (id, tag) VALUES ($1, 't1') RETURNING id, tag) SELECT id, tag FROM m WHERE tag = $2`,
		[][]byte{[]byte("w1"), []byte("t1")},
	)
	if string(row[0]) != "w1" || string(row[1]) != "t1" {
		t.Fatalf("cte_1_2 got (%q, %q), want (w1, t1)", row[0], row[1])
	}

	// 2. $2 in CTE, $1 outside.
	row = runExtended(
		"cte_2_1",
		`WITH m AS (INSERT INTO cte_items (id, tag) VALUES ($2, 't2') RETURNING id, tag) SELECT id, tag FROM m WHERE tag = $1`,
		[][]byte{[]byte("t2"), []byte("w2")},
	)
	if string(row[0]) != "w2" || string(row[1]) != "t2" {
		t.Fatalf("cte_2_1 got (%q, %q), want (w2, t2)", row[0], row[1])
	}

	// 3. Shared $1 across two mutation CTEs and outer query.
	row = runExtended(
		"cte_shared",
		`WITH m1 AS (INSERT INTO cte_items (id, tag) VALUES ($1, 'sh') RETURNING id, tag),
		      m2 AS (INSERT INTO cte_items (id, tag) VALUES ($2, $1) RETURNING id, tag)
		 SELECT m1.id, m2.tag FROM m1 JOIN m2 ON m1.id = m2.tag WHERE m1.id = $1`,
		[][]byte{[]byte("w3-shared"), []byte("w3-other")},
	)
	if string(row[0]) != "w3-shared" || string(row[1]) != "w3-shared" {
		t.Fatalf("cte_shared got (%q, %q), want (w3-shared, w3-shared)", row[0], row[1])
	}

	// 4. Parameterized non-mutation CTE between two mutation CTEs (out-of-order $n).
	row = runExtended(
		"cte_mid",
		`WITH m1 AS (INSERT INTO cte_items (id, tag) VALUES ($6, $5) RETURNING id, tag),
		      mid AS (SELECT id, tag FROM cte_ref WHERE tag = $4),
		      m2 AS (INSERT INTO cte_items (id, tag) VALUES ($3, $2) RETURNING id, tag)
		 SELECT m1.id, mid.id, m2.id FROM m1, mid, m2 WHERE m2.tag = $1`,
		[][]byte{[]byte("tag-b"), []byte("tag-b"), []byte("w4-b"), []byte("mid-tag"), []byte("tag-a"), []byte("w4-a")},
	)
	if string(row[0]) != "w4-a" || string(row[1]) != "ref-1" || string(row[2]) != "w4-b" {
		t.Fatalf("cte_mid got (%q, %q, %q), want (w4-a, ref-1, w4-b)", row[0], row[1], row[2])
	}

	// 5. Arity mismatch at Bind MUST fail BEFORE any mutation CTE executes.
	beforeRows := rowsOf(t, c.query(`SELECT COUNT(*) FROM cte_items`))
	beforeCount := string(beforeRows[0][0])

	c.send(msgParse, parseMsg("cte_arity", `WITH m AS (INSERT INTO cte_items (id, tag) VALUES ($1, 'ghost') RETURNING id, tag) SELECT id FROM m WHERE tag = $2`))
	c.send(msgBind, bindMsg("", "cte_arity", nil, [][]byte{[]byte("ghost-1")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	arityMsgs := c.until(msgReadyForQuery)
	_ = find(t, arityMsgs, msgErrorResponse)

	c.send(msgBind, bindMsg("", "cte_arity", nil, [][]byte{[]byte("ghost-2"), []byte("ghost"), []byte("extra")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	surplusMsgs := c.until(msgReadyForQuery)
	_ = find(t, surplusMsgs, msgErrorResponse)

	afterRows := rowsOf(t, c.query(`SELECT COUNT(*) FROM cte_items`))
	if got := string(afterRows[0][0]); got != beforeCount {
		t.Fatalf("mutation CTE committed despite arity error: count %s -> %s", beforeCount, got)
	}

	// 6. Wire type preservation: TIMESTAMP(3) vs TIMESTAMPTZ(6) returned through a mutation CTE
	//    MUST preserve oidTimestamp (1114) vs oidTimestamptz (1184), TableOID=0/AttrNum=0,
	//    and exact text and binary encodings.
	tsSQL := `
		WITH ins AS (
			INSERT INTO cte_ts (id, local_ts, aware_ts)
			VALUES ($1, $2, $3)
			RETURNING id, local_ts, aware_ts
		)
		SELECT id, local_ts, aware_ts FROM ins WHERE id = $1
	`
	c.send(msgParse, parseMsg("cte_ts_stmt", tsSQL))
	c.send(msgDescribe, describeMsg(targetStatement, "cte_ts_stmt"))
	c.send(msgSync, nil)
	descMsgs := c.until(msgReadyForQuery)
	requireWireOK(t, descMsgs)

	paramOIDs := decodeParameterDescription(t, find(t, descMsgs, msgParameterDesc).body)
	if len(paramOIDs) != 3 || paramOIDs[1] != oidTimestamp || paramOIDs[2] != oidTimestamptz {
		t.Fatalf("cte_ts ParameterDescription = %v, want [*, %d, %d]", paramOIDs, oidTimestamp, oidTimestamptz)
	}
	rowDesc := decodeRowDescription(t, find(t, descMsgs, msgRowDescription).body)
	if len(rowDesc) != 3 {
		t.Fatalf("cte_ts RowDescription len = %d, want 3", len(rowDesc))
	}
	if rowDesc[1].oid != oidTimestamp || rowDesc[2].oid != oidTimestamptz {
		t.Fatalf("cte_ts RowDescription OIDs = [%d, %d, %d], want [*, %d, %d]",
			rowDesc[0].oid, rowDesc[1].oid, rowDesc[2].oid, oidTimestamp, oidTimestamptz)
	}
	for i, col := range rowDesc {
		if col.tableOID != 0 || col.attrNum != 0 {
			t.Fatalf("CTE col[%d] (%s) origin = (%d, %d), want (0, 0)", i, col.name, col.tableOID, col.attrNum)
		}
	}

	// Execute with text format params containing +02:00 offset:
	//   local_ts (TIMESTAMP) discards offset -> 2026-05-01 14:30:15.123456
	//   aware_ts (TIMESTAMPTZ) shifts offset -> 2026-05-01 12:30:15.123456+00
	c.send(msgBind, bindMsg("", "cte_ts_stmt", []int16{formatText}, [][]byte{
		[]byte("ts-text"),
		[]byte("2026-05-01 14:30:15.123456+02:00"),
		[]byte("2026-05-01 14:30:15.123456+02:00"),
	}, []int16{formatText}))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	tsTxtMsgs := c.until(msgReadyForQuery)
	requireWireOK(t, tsTxtMsgs)
	tsTxtRows := rowsOf(t, tsTxtMsgs)
	if len(tsTxtRows) != 1 ||
		string(tsTxtRows[0][0]) != "ts-text" ||
		string(tsTxtRows[0][1]) != "2026-05-01 14:30:15.123456" ||
		string(tsTxtRows[0][2]) != "2026-05-01 12:30:15.123456+00" {
		t.Fatalf("cte_ts text rows = %q", tsTxtRows)
	}

	// Execute with binary format params and binary result format -> bit-for-bit round trip.
	localVal := time.Date(2026, 5, 1, 14, 30, 15, 123456000, time.UTC)
	awareVal := time.Date(2026, 5, 1, 12, 30, 15, 123456000, time.UTC)
	localBin := encodeBinaryInt64(pgMicrosOf(localVal))
	awareBin := encodeBinaryInt64(pgMicrosOf(awareVal))
	c.send(msgBind, bindMsg("", "cte_ts_stmt", []int16{formatText, formatBinary, formatBinary}, [][]byte{
		[]byte("ts-bin"),
		localBin,
		awareBin,
	}, []int16{formatText, formatBinary, formatBinary}))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	tsBinMsgs := c.until(msgReadyForQuery)
	requireWireOK(t, tsBinMsgs)
	tsBinRows := rowsOf(t, tsBinMsgs)
	if len(tsBinRows) != 1 ||
		string(tsBinRows[0][0]) != "ts-bin" ||
		!bytes.Equal(tsBinRows[0][1], localBin) ||
		!bytes.Equal(tsBinRows[0][2], awareBin) {
		t.Fatalf("cte_ts binary round-trip mismatch: got %x / %x, want %x / %x",
			tsBinRows[0][1], tsBinRows[0][2], localBin, awareBin)
	}

	// 7. P1-7: End-to-end self-joined CTE Describe + direct 4-way diamond CTE chain
	//    benchmark proving hasEnrichableSource and resolveCTEOutputs memoize in O(N).
	c.send(msgParse, parseMsg("cte_selfjoin", `WITH c0 AS (SELECT id, local_ts, aware_ts FROM cte_ts) SELECT a.id, a.local_ts, b.aware_ts FROM c0 a JOIN c0 b ON a.id = b.id`))
	c.send(msgDescribe, describeMsg(targetStatement, "cte_selfjoin"))
	c.send(msgSync, nil)
	sjMsgs := c.until(msgReadyForQuery)
	requireWireOK(t, sjMsgs)
	sjDesc := decodeRowDescription(t, find(t, sjMsgs, msgRowDescription).body)
	if len(sjDesc) != 3 || sjDesc[1].oid != oidTimestamp || sjDesc[2].oid != oidTimestamptz {
		t.Fatalf("self-joined CTE RowDescription OIDs = [%d, %d, %d], want [*, %d, %d]",
			sjDesc[0].oid, sjDesc[1].oid, sjDesc[2].oid, oidTimestamp, oidTimestamptz)
	}

	var diamond strings.Builder
	diamond.WriteString(`WITH c0 AS (SELECT id, local_ts, aware_ts FROM cte_ts)`)
	for k := 1; k <= 7; k++ {
		diamond.WriteString(fmt.Sprintf(
			`, c%d AS (SELECT a.id, b.local_ts, c.aware_ts FROM c%d a JOIN c%d b ON a.id = b.id JOIN c%d c ON a.id = c.id JOIN c%d d ON a.id = d.id)`,
			k, k-1, k-1, k-1, k-1,
		))
	}
	diamond.WriteString(` SELECT id, local_ts, aware_ts FROM c7`)
	parsedDiamond, err := sqlast.ParseStatement(diamond.String())
	if err != nil {
		t.Fatalf("ParseStatement 4-way CTE diamond: %v", err)
	}
	cat := rowDescCatalog{
		tables: []sqldriver.TableInfo{{
			Name: "cte_ts",
			Columns: []sqldriver.ColumnInfo{
				{Path: "/id", SQLType: "TEXT"},
				{Path: "/local_ts", SQLType: "TIMESTAMP(3)"},
				{Path: "/aware_ts", SQLType: "TIMESTAMPTZ(6)"},
			},
		}},
	}
	cols := []column{
		{name: "id", typ: typeJSON},
		{name: "local_ts", typ: typeJSON},
		{name: "aware_ts", typ: typeJSON},
	}
	start := time.Now()
	if !hasEnrichableSource(parsedDiamond.Select, "", true, 0) {
		t.Fatalf("hasEnrichableSource(diamond) = false, want true")
	}
	cat.enrichSelect(cols, parsedDiamond.Select, "", true, true)
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("4-way CTE diamond memoized enrich took %v, want < 50ms", elapsed)
	}
	if cols[1].typ != typeTimestamp || cols[2].typ != typeTimestamptz {
		t.Fatalf("diamond resolved types = (%v, %v), want (timestamp, timestamptz)", cols[1].typ, cols[2].typ)
	}
}
