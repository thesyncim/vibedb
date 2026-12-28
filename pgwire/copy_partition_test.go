package pgwire

import (
	"path/filepath"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func execWireMust(t *testing.T, c *testClient, sql string) {
	t.Helper()
	for _, m := range c.query(sql) {
		if m.tag == msgErrorResponse {
			t.Fatalf("SQL %q failed: %s", sql, string(m.body))
		}
	}
}

func queryWireSingleInt(t *testing.T, c *testClient, sql string) string {
	t.Helper()
	var val string
	found := false
	for _, m := range c.query(sql) {
		switch m.tag {
		case msgErrorResponse:
			t.Fatalf("SQL %q failed: %s", sql, string(m.body))
		case msgDataRow:
			cols := decodeDataRow(t, m.body)
			if len(cols) > 0 {
				val = string(cols[0])
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("SQL %q returned no rows", sql)
	}
	return val
}

func copyWireData(t *testing.T, c *testClient, sql string, chunks ...string) []backendMessage {
	t.Helper()
	c.send(msgQuery, append([]byte(sql), 0))
	resp := c.recv()
	if resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse for %q, got %q (%s)", sql, resp.tag, string(resp.body))
	}
	for _, ch := range chunks {
		c.send(msgCopyData, []byte(ch))
	}
	c.send(msgCopyDone, nil)
	return c.until(msgReadyForQuery)
}

func TestPGWireCopyFromPartitionedParent(t *testing.T) {
	for _, access := range []string{"", "USING columnar"} {
		name := "row"
		if access != "" {
			name = "columnar"
		}
		t.Run(name, func(t *testing.T) {
			db, err := sqldriver.Open(filepath.Join(t.TempDir(), "copy_part_"+name+".vdb"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
			if err != nil {
				t.Fatal(err)
			}
			c := dial(t, srv)
			c.startup(map[string]string{"user": "postgres", "database": "test"})

			execWireMust(t, c, `CREATE TABLE events (
				id BIGINT PRIMARY KEY,
				ts BIGINT NOT NULL,
				val TEXT NOT NULL
			) `+access+` PARTITION BY RANGE (ts)`)
			execWireMust(t, c, `CREATE TABLE events_p0 PARTITION OF events FOR VALUES FROM (0) TO (100)`)
			execWireMust(t, c, `CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (100) TO (200)`)
			execWireMust(t, c, `CREATE TABLE events_p2 PARTITION OF events FOR VALUES FROM (200) TO (300)`)

			// 1. Autocommit COPY FROM STDIN (text) spanning all 3 partitions.
			done := copyWireData(t, c, `COPY events (id, ts, val) FROM STDIN`,
				"1\t10\ta\n",
				"2\t120\tb\n",
				"3\t230\tc\n",
				"\\.\n",
			)
			if tag := copyCommandTag(t, done); tag != "COPY 3" {
				t.Fatalf("COPY tag = %q, want COPY 3", tag)
			}
			if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events`); got != "3" {
				t.Fatalf("parent count = %s, want 3", got)
			}
			for _, part := range []string{"events_p0", "events_p1", "events_p2"} {
				if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM `+part); got != "1" {
					t.Fatalf("%s count = %s, want 1", part, got)
				}
			}

			// 2. Explicit BEGIN -> COPY FROM STDIN -> visibility -> COMMIT.
			execWireMust(t, c, `BEGIN`)
			done = copyWireData(t, c, `COPY events (id, ts, val) FROM STDIN`,
				"4\t20\td\n",
				"5\t130\te\n",
				"\\.\n",
			)
			if tag := copyCommandTag(t, done); tag != "COPY 2" {
				t.Fatalf("tx COPY tag = %q, want COPY 2", tag)
			}
			if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events`); got != "5" {
				t.Fatalf("parent count inside tx = %s, want 5", got)
			}
			if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events_p0`); got != "2" {
				t.Fatalf("p0 count inside tx = %s, want 2", got)
			}
			if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events_p1`); got != "2" {
				t.Fatalf("p1 count inside tx = %s, want 2", got)
			}
			execWireMust(t, c, `COMMIT`)

			// 3. Failed autocommit COPY with duplicate PK on partition 2 must roll back partition 1!
			done = copyWireData(t, c, `COPY events (id, ts, val) FROM STDIN`,
				"10\t50\trollback_p0\n",
				"2\t150\tdup_p1\n",
				"\\.\n",
			)
			sawErr := false
			for _, m := range done {
				if m.tag == msgErrorResponse {
					sawErr = true
				}
			}
			if !sawErr {
				t.Fatal("expected error from COPY with duplicate PK on p1")
			}
			if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events_p0`); got != "2" {
				t.Fatalf("p0 was partially committed by failed COPY: count=%s want 2", got)
			}
			if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events_p1`); got != "2" {
				t.Fatalf("p1 count=%s want 2", got)
			}
			if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events`); got != "5" {
				t.Fatalf("parent count=%s want 5", got)
			}
		})
	}
}
