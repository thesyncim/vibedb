package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func buildBindExecSyncFormats(stmtName string, params []string, resultFormats []int16) []byte {
	var body []byte
	body = append(body, 0) // unnamed portal
	body = append(body, stmtName...)
	body = append(body, 0)
	body = binary.BigEndian.AppendUint16(body, 0) // text param formats
	body = binary.BigEndian.AppendUint16(body, uint16(len(params)))
	for _, p := range params {
		body = binary.BigEndian.AppendUint32(body, uint32(len(p)))
		body = append(body, p...)
	}
	body = binary.BigEndian.AppendUint16(body, uint16(len(resultFormats)))
	for _, f := range resultFormats {
		body = binary.BigEndian.AppendUint16(body, uint16(f))
	}
	var exec [5]byte
	var out []byte
	out = appendPGMsg(out, 'B', body)
	out = appendPGMsg(out, 'E', exec[:])
	out = appendPGMsg(out, 'S', nil)
	return out
}

func setupVRS1DirectDB(t *testing.T, rows int) (*sqldriver.Database, *Server) {
	t.Helper()
	db, err := sqldriver.Open(t.TempDir() + "/vrs1_direct.vdb")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	if _, err := sess.Exec(context.Background(), `CREATE TABLE vdirect (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		score DOUBLE PRECISION,
		active BOOLEAN NOT NULL,
		label TEXT
	)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := sess.Begin(context.Background(), sqldriver.TxOptions{}); err != nil {
		t.Fatalf("begin: %v", err)
	}
	var sb strings.Builder
	for start := 0; start < rows; start += 64 {
		end := min(start+64, rows)
		sb.Reset()
		sb.WriteString("INSERT INTO vdirect (id, grp, score, active, label) VALUES ")
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			id := i + 1
			grp := i % 16
			active := i%2 == 0
			score := fmt.Sprintf("%.2f", float64(i)*1.25)
			if i%19 == 0 {
				score = "NULL"
			}
			label := fmt.Sprintf("'row-%04d'", id)
			if i%23 == 0 {
				label = "NULL"
			}
			fmt.Fprintf(&sb, "(%d, %d, %s, %t, %s)", id, grp, score, active, label)
		}
		if _, err := sess.Exec(context.Background(), sb.String()); err != nil {
			_ = sess.Rollback(context.Background())
			t.Fatalf("insert: %v", err)
		}
	}
	if err := sess.Commit(context.Background()); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := db.RefreshTableVRS1("vdirect"); err != nil {
		t.Fatalf("RefreshTableVRS1: %v", err)
	}
	srv := newTestServerWithDB(t, db, Options{})
	return db, srv
}

func newTestServerWithDB(t *testing.T, db *sqldriver.Database, opts Options) *Server {
	t.Helper()
	opts.Auth = Trust()
	srv, err := NewServer(db, opts)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return srv
}

func collectDataRows(t *testing.T, msgs []backendMessage) [][]byte {
	t.Helper()
	var out [][]byte
	for _, m := range msgs {
		if m.tag == msgErrorResponse {
			t.Fatalf("unexpected error: %s", string(m.body))
		}
		if m.tag == msgDataRow {
			cp := make([]byte, len(m.body))
			copy(cp, m.body)
			out = append(out, cp)
		}
	}
	return out
}

func TestVRS1DirectWireParityAllShapesAndFormats(t *testing.T) {
	_, srv := setupVRS1DirectDB(t, 2000)

	queries := []struct {
		name    string
		sql     string
		params  []string
		formats [][]int16
	}{
		{
			name:    "count_all",
			sql:     `SELECT COUNT(*) FROM vdirect`,
			formats: [][]int16{nil, {0}, {1}},
		},
		{
			name:    "point_pk_hit",
			sql:     `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`,
			params:  []string{"42"},
			formats: [][]int16{nil, {1}, {0, 1, 0, 1, 0}},
		},
		{
			name:    "point_pk_miss",
			sql:     `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`,
			params:  []string{"999999"},
			formats: [][]int16{nil, {1}},
		},
		{
			name:    "range_pk_asc",
			sql:     `SELECT id, grp, score, active, label FROM vdirect WHERE id BETWEEN $1 AND $2`,
			params:  []string{"100", "163"},
			formats: [][]int16{nil, {1}, {1, 0, 1, 0, 1}},
		},
		{
			name:    "full_scan_multichunk_typed",
			sql:     `SELECT id, grp, score, active, label FROM vdirect`,
			formats: [][]int16{nil, {1}},
		},
		{
			name:    "range_pk_desc",
			sql:     `SELECT id, grp, score, active, label FROM vdirect WHERE id BETWEEN $1 AND $2 ORDER BY id DESC`,
			params:  []string{"100", "163"},
			formats: [][]int16{nil, {1}},
		},
		{
			name:    "order_limit_20",
			sql:     `SELECT id, grp, score, active, label FROM vdirect ORDER BY grp DESC LIMIT 20`,
			formats: [][]int16{nil, {1}},
		},
		{
			name:    "group_by_agg",
			sql:     `SELECT grp, COUNT(*), SUM(id), MIN(id), MAX(id) FROM vdirect GROUP BY grp ORDER BY grp`,
			formats: [][]int16{nil, {1}},
		},
		{
			name:    "full_scan_multichunk",
			sql:     `SELECT id, grp, active, label FROM vdirect`,
			formats: [][]int16{nil, {1}},
		},
	}

	for _, typedMode := range []string{"off", "on"} {
		t.Run("typed_"+typedMode, func(t *testing.T) {
			c := dial(t, srv)
			c.startup(map[string]string{"user": "alice", "database": "appdb"})
			_ = c.query("SET vibedb.typed_results = " + typedMode)

			for _, q := range queries {
				if q.name == "full_scan_multichunk_typed" && typedMode != "on" {
					continue
				}
				for fi, fmts := range q.formats {
					t.Run(fmt.Sprintf("%s_fmt%d", q.name, fi), func(t *testing.T) {
						// 1. Direct path (idle session).
						stmtName := fmt.Sprintf("q_%s_%d_%s", q.name, fi, typedMode)
						c.send(msgParse, parseMsg(stmtName, q.sql))
						c.send(msgSync, nil)
						_ = c.until(msgReadyForQuery)

						var paramBytes [][]byte
						for _, p := range q.params {
							paramBytes = append(paramBytes, []byte(p))
						}
						c.send(msgBind, bindMsg("", stmtName, nil, paramBytes, fmts))
						c.send(msgExecute, executeMsg("", 0))
						c.send(msgSync, nil)
						directRows := collectDataRows(t, c.until(msgReadyForQuery))

						// 2. Standard fallback path (inside explicit transaction).
						_ = c.query("BEGIN")
						c.send(msgBind, bindMsg("", stmtName, nil, paramBytes, fmts))
						c.send(msgExecute, executeMsg("", 0))
						c.send(msgSync, nil)
						stdRows := collectDataRows(t, c.until(msgReadyForQuery))
						_ = c.query("COMMIT")

						if len(directRows) != len(stdRows) {
							t.Fatalf("row count mismatch: direct=%d std=%d", len(directRows), len(stdRows))
						}
						for i := range directRows {
							if !bytes.Equal(directRows[i], stdRows[i]) {
								t.Fatalf("row %d byte mismatch:\n  direct=%x\n  std   =%x", i, directRows[i], stdRows[i])
							}
						}
					})
				}
			}
		})
	}
}

func TestVRS1DirectWireFallbackEscapedAndFloatEdgeCases(t *testing.T) {
	db, err := sqldriver.Open(t.TempDir() + "/vrs1_edge.vdb")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	if _, err := sess.Exec(context.Background(), `CREATE TABLE vedge (
		id BIGINT PRIMARY KEY,
		score DOUBLE PRECISION,
		label TEXT
	)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := sess.Begin(context.Background(), sqldriver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 140; i++ {
		score := fmt.Sprintf("%g", float64(i)*1.5)
		label := fmt.Sprintf("'plain-%d'", i)
		if i == 1 {
			label = `'quote"and\slash'`
			score = "1e-9"
		} else if i == 2 {
			label = `'café'`
			score = "1e20"
		}
		if _, err := sess.Exec(context.Background(), fmt.Sprintf(
			`INSERT INTO vedge (id, score, label) VALUES (%d, %s, %s)`, i, score, label,
		)); err != nil {
			_ = sess.Rollback(context.Background())
			t.Fatal(err)
		}
	}
	if err := sess.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = sess.Close()
	if _, err := db.RefreshTableVRS1("vedge"); err != nil {
		t.Fatal(err)
	}

	srv := newTestServerWithDB(t, db, Options{})
	c := dial(t, srv)
	c.startup(map[string]string{"user": "alice", "database": "appdb"})
	_ = c.query("SET vibedb.typed_results = off")

	for _, id := range []string{"1", "2", "3"} {
		c.send(msgParse, parseMsg("edge_pt", `SELECT id, score, label FROM vedge WHERE id = $1`))
		c.send(msgSync, nil)
		_ = c.until(msgReadyForQuery)

		c.send(msgBind, bindMsg("", "edge_pt", nil, [][]byte{[]byte(id)}, nil))
		c.send(msgExecute, executeMsg("", 0))
		c.send(msgSync, nil)
		directRows := collectDataRows(t, c.until(msgReadyForQuery))

		_ = c.query("BEGIN")
		c.send(msgBind, bindMsg("", "edge_pt", nil, [][]byte{[]byte(id)}, nil))
		c.send(msgExecute, executeMsg("", 0))
		c.send(msgSync, nil)
		stdRows := collectDataRows(t, c.until(msgReadyForQuery))
		_ = c.query("COMMIT")

		if len(directRows) != 1 || len(stdRows) != 1 || !bytes.Equal(directRows[0], stdRows[0]) {
			t.Fatalf("id=%s mismatch: direct=%x std=%x", id, directRows, stdRows)
		}
		_ = c.query("DEALLOCATE edge_pt")
	}
}

func TestVRS1DirectWireZeroAllocsAndStats(t *testing.T) {
	_, srv := setupVRS1DirectDB(t, 1000)

	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "alice", Database: "appdb"})
	if err != nil {
		t.Fatal(err)
	}
	defer sqlSess.Close()

	conn := &x5CountingConn{}
	s := &session{
		server:     srv,
		sql:        sqlSess,
		user:       "alice",
		database:   "appdb",
		statements: make(map[string]*prepared),
		portals:    make(map[string]*portal),
	}
	s.setTransport(conn)
	defer func() {
		if p := s.unnamedPortal; p != nil {
			p.release()
		}
		for _, p := range s.portals {
			p.release()
		}
		if st := s.unnamedStmt; st != nil {
			st.release()
		}
		for _, st := range s.statements {
			st.release()
		}
	}()

	shapes := []struct {
		name string
		sql  string
		args []string
		want int64
	}{
		{"count_all", `SELECT COUNT(*) FROM vdirect`, nil, 1},
		{"point_pk", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, []string{"42"}, 1},
		{"range_64", `SELECT id, grp, score, active, label FROM vdirect WHERE id BETWEEN $1 AND $2`, []string{"100", "163"}, 64},
		{"order_limit_20", `SELECT id, grp, score, active, label FROM vdirect ORDER BY grp DESC LIMIT 20`, nil, 20},
		{"group_by", `SELECT grp, COUNT(*), SUM(id), MIN(id), MAX(id) FROM vdirect GROUP BY grp ORDER BY grp`, nil, 16},
	}

	for _, sh := range shapes {
		t.Run(sh.name, func(t *testing.T) {
			var parseBody []byte
			parseBody = append(parseBody, sh.name...)
			parseBody = append(parseBody, 0)
			parseBody = append(parseBody, sh.sql...)
			parseBody = append(parseBody, 0)
			parseBody = binary.BigEndian.AppendUint16(parseBody, 0)
			parseReq := append(appendPGMsg(nil, msgParse, parseBody), appendPGMsg(nil, msgSync, nil)...)
			conn.in.Reset(parseReq)
			for {
				tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
				if err != nil {
					break
				}
				if err := s.dispatch(tag, body); err != nil {
					t.Fatal(err)
				}
			}

			req := buildBindExecSyncFormats(sh.name, sh.args, nil)
			runOnce := func() {
				conn.in.Reset(req)
				for {
					tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
					if err != nil {
						break
					}
					if err := s.dispatch(tag, body); err != nil {
						t.Fatal(err)
					}
				}
			}
			// Warm twice to populate VRS1 cache, stmtStats cache, and buffers.
			runOnce()
			runOnce()
			allocs := testing.AllocsPerRun(200, runOnce)
			if allocs != 0 {
				t.Fatalf("%s warm allocs/run = %.2f, want 0", sh.name, allocs)
			}

			// Verify pg_stat_statements recorded calls & rows accurately.
			var normBuf [256]byte
			_, wantNorm := normalizeSQLForStats(normBuf[:0], sh.sql)
			wantNormStr := string(wantNorm)
			found := false
			for _, st := range srv.statementStatsSnapshot() {
				if st.query == wantNormStr {
					found = true
					if st.calls < 202 {
						t.Fatalf("%s stmtStats calls = %d, want >= 202", sh.name, st.calls)
					}
					if st.rows != int64(st.calls)*sh.want {
						t.Fatalf("%s stmtStats rows = %d, want %d", sh.name, st.rows, int64(st.calls)*sh.want)
					}
				}
			}
			if !found {
				t.Fatalf("%s not recorded in stmtStats", sh.name)
			}
		})
	}
}
