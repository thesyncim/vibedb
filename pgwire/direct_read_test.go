//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"
)

// bindFrames is Bind, Describe, Execute and Sync of a portal of statement st.
func bindFrames(portal string, formats []int16, params ...string) []byte {
	name := append([]byte(portal), 0)
	body := append(bytes.Clone(name), "st\x00\x00\x00"...)
	body = binary.BigEndian.AppendUint16(body, uint16(len(params)))
	for _, p := range params {
		body = append(binary.BigEndian.AppendUint32(body, uint32(len(p))), p...)
	}
	body = binary.BigEndian.AppendUint16(body, uint16(len(formats)))
	for _, f := range formats {
		body = binary.BigEndian.AppendUint16(body, uint16(f))
	}
	out := appendPGMsg(nil, msgBind, body)
	out = appendPGMsg(out, msgDescribe, append([]byte{targetPortal}, name...))
	out = appendPGMsg(out, msgExecute, append(bytes.Clone(name), 0, 0, 0, 0))
	return appendPGMsg(out, msgSync, nil)
}

// A row read by its key gets the same answer from the stored columns as from
// the executor, which answers a named portal.
func TestReadByKeyMatchesExecutor(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	sql, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sql.Close()
	exec := func(statement string) {
		t.Helper()
		if _, err := sql.Exec(context.Background(), statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	exec(`CREATE TABLE d (id BIGINT PRIMARY KEY, i INT, s SMALLINT, f DOUBLE PRECISION, r REAL, b BOOLEAN, t TEXT, v VARCHAR(40), n NUMERIC(12,2), j JSONB, ts TIMESTAMP)`)
	var rows []string
	for i := range 1000 {
		row := fmt.Sprintf(`(%d, %d, %d, %d.25, %d.5, %t, 'text %d "q" é \ x', 'v%d', %d.50, '{"a": [%d]}', '2024-01-02 03:04:05')`,
			i, i*7-900, i%100, i*3, i, i%3 == 0, i, i%5, i, i)
		if i%11 == 0 {
			row = fmt.Sprintf(`(%d, null, null, null, null, null, null, null, null, null, null)`, i)
		}
		rows = append(rows, row)
	}
	exec(`INSERT INTO d VALUES ` + strings.Join(rows, ","))
	exec(`UPDATE d SET f = 1e15, i = 5 WHERE id = 20`)
	exec(`UPDATE d SET f = -1e300, t = '' WHERE id = 21`)
	exec(`UPDATE d SET f = 0.00001, t = E'line\nnext\ttab' WHERE id = 23`)
	exec(`UPDATE d SET f = 9007199254740993, t = null WHERE id = 24`)
	exec(`DELETE FROM d WHERE id = 25`)

	for _, typed := range []bool{true, false} {
		s, conn := newFusedTestSession(t, srv, typed)
		for _, test := range []struct {
			query  string
			params int
			direct bool
		}{
			{`SELECT id, i, s, f, b, t, v FROM d WHERE id = $1`, 1, true},
			{`SELECT t, t, id FROM d WHERE id = $1`, 1, true},
			{`SELECT * FROM d WHERE id = $1`, 1, false},
			{`SELECT r FROM d WHERE id = $1`, 1, false},
			{`SELECT n, j, ts FROM d WHERE id = $1`, 1, false},
			{`SELECT i AS renamed FROM d WHERE id = 23`, 0, true},
			{`SELECT i FROM d WHERE id = $1 AND i > 0`, 1, false},
			{`SELECT i + 1 FROM d WHERE id = $1`, 1, false},
			{`SELECT i FROM d WHERE id > $1 ORDER BY id LIMIT 1`, 1, false},
			{`SELECT count(*) FROM d WHERE id = $1`, 1, false},
			{`SELECT val FROM items WHERE id = $1`, 1, true},
		} {
			delete(s.statements, "st")
			runSessionBytes(t, s, conn, appendPGMsg(appendPGMsg(nil, msgParse, []byte("st\x00"+test.query+"\x00\x00\x00")), msgSync, nil))
			direct := 0
			for _, id := range []int{-5, 0, 1, 2, 11, 20, 21, 22, 23, 24, 25, 500, 999, 1000} {
				params := []string{strconv.Itoa(id)}[:test.params]
				for _, formats := range [][]int16{nil, {1}} {
					want := runSessionBytes(t, s, conn, bindFrames("p", formats, params...))
					delete(s.portals, "p")
					frames := bindFrames("", formats, params...)
					got, used := drainInlineFrames(s, frames, nil)
					if used == 0 {
						continue
					}
					direct++
					if used != len(frames) || !bytes.Equal(got, want) {
						t.Errorf("%s of %d, formats %v, typed %v\n got %q\nwant %q", test.query, id, formats, typed, got, want)
					}
				}
			}
			if typed && test.direct && direct == 0 {
				t.Errorf("%s took the executor", test.query)
			}
		}
	}
}

// A range of keys gets the same rows from the stored columns as from the
// executor.
func TestReadKeyRangeMatchesExecutor(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	sql, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sql.Close()
	exec := func(statement string) {
		t.Helper()
		if _, err := sql.Exec(context.Background(), statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	exec(`CREATE TABLE d (id BIGINT PRIMARY KEY, i INT, f DOUBLE PRECISION, b BOOLEAN, t TEXT, n NUMERIC(12,2))`)
	var rows []string
	for i := -200; i < 2000; i++ {
		row := fmt.Sprintf(`(%d, %d, %d.25, %t, 'text %d "q" é \ x', %d.50)`, i*3, i*7-900, i*3, i%3 == 0, i, i)
		if i%11 == 0 {
			row = fmt.Sprintf(`(%d, null, null, null, null, null)`, i*3)
		}
		rows = append(rows, row)
	}
	exec(`INSERT INTO d VALUES ` + strings.Join(rows, ","))
	exec(`UPDATE d SET f = 1e15, i = 5 WHERE id = 21`)
	exec(`UPDATE d SET f = 0.00001, t = E'line\nnext\ttab' WHERE id = 24`)
	exec(`DELETE FROM d WHERE id BETWEEN 30 AND 36`)
	exec(`INSERT INTO d VALUES (31, 1, 1, true, 'one', 1), (32, 2, 2, false, 'two', 2), (100000, 3, 3, null, 'far', 3)`)

	bounds := [][2]int64{{0, 60}, {-700, -500}, {-5, 5}, {24, 24}, {25, 26}, {60, 0}, {20, 10}, {5000, 200000}, {5, 5000}, {math.MinInt64, -580}, {99000, math.MaxInt64}}
	s, conn := newFusedTestSession(t, srv, true)
	for _, test := range []struct {
		query  string
		direct bool
	}{
		{`SELECT id, i, f, b, t FROM d WHERE id BETWEEN $1 AND $2 ORDER BY id`, true},
		{`SELECT t, id FROM d WHERE id BETWEEN $1 AND $2`, true},
		{`SELECT i FROM d WHERE id BETWEEN $1 AND $2 ORDER BY id ASC LIMIT 7`, true},
		{`SELECT id FROM d WHERE id >= $1 AND id < $2`, true},
		{`SELECT id FROM d WHERE id > $1 AND id <= $2 ORDER BY id`, true},
		{`SELECT id FROM d WHERE id > $1 AND id < $2 AND id > 21`, true},
		{`SELECT id, t FROM d WHERE id > $1 ORDER BY id LIMIT $2`, true},
		{`SELECT id, t FROM d WHERE id < $1 LIMIT $2`, true},
		{`SELECT id FROM d WHERE id BETWEEN $1 AND $2 ORDER BY id DESC`, false},
		{`SELECT id FROM d WHERE id BETWEEN $1 AND $2 ORDER BY i, id`, false},
		{`SELECT id FROM d WHERE id BETWEEN $1 AND $2 ORDER BY id LIMIT 3 OFFSET 2`, false},
		{`SELECT id FROM d WHERE id NOT BETWEEN $1 AND $2`, false},
		{`SELECT id FROM d WHERE id >= $1 OR id < $2`, false},
		{`SELECT id FROM d WHERE id > $1 AND i < $2`, false},
		{`SELECT n FROM d WHERE id BETWEEN $1 AND $2`, false},
		{`SELECT DISTINCT i FROM d WHERE id BETWEEN $1 AND $2`, false},
		{`SELECT count(*) FROM d WHERE id BETWEEN $1 AND $2`, false},
		{`SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id`, true},
	} {
		delete(s.statements, "st")
		runSessionBytes(t, s, conn, appendPGMsg(appendPGMsg(nil, msgParse, []byte("st\x00"+test.query+"\x00\x00\x00")), msgSync, nil))
		direct := 0
		for _, b := range bounds {
			params := []string{strconv.FormatInt(b[0], 10), strconv.FormatInt(b[1], 10)}
			for _, formats := range [][]int16{nil, {1}} {
				want := runSessionBytes(t, s, conn, bindFrames("p", formats, params...))
				delete(s.portals, "p")
				frames := bindFrames("", formats, params...)
				got, used := drainInlineFrames(s, frames, nil)
				if used == 0 {
					if test.direct && b == bounds[0] {
						t.Errorf("%s of %v took the executor", test.query, b)
					}
					continue
				}
				direct++
				if used != len(frames) || !bytes.Equal(got, want) {
					t.Errorf("%s of %v, formats %v\n got %.900q\nwant %.900q", test.query, b, formats, got, want)
				}
			}
		}
		if test.direct != (direct != 0) {
			t.Errorf("%s: %d answers from the columns", test.query, direct)
		}
	}
}

// Reading a range of keys allocates nothing, prepared or as plain text.
func TestReadKeyRangeDoesNotAllocate(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	query := "SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id"
	runSessionBytes(t, s, conn, appendPGMsg(appendPGMsg(nil, msgParse, []byte("st\x00"+query+"\x00\x00\x00")), msgSync, nil))
	text := appendPGMsg(nil, msgQuery, []byte("SELECT id, val FROM items WHERE id BETWEEN 20 AND 83 ORDER BY id\x00"))
	for range 3 { // to keep its plan
		runSessionBytes(t, s, conn, text)
	}
	out := make([]byte, 0, 8192)
	for name, frames := range map[string][]byte{"prepared": bindFrames("", nil, "20", "83"), "text": text} {
		if allocs := testing.AllocsPerRun(200, func() {
			if got, used := drainInlineFrames(s, frames, out); used != len(frames) || bytes.Count(got, []byte("SELECT 64")) != 1 {
				t.Fatalf("%s: took the executor", name)
			}
		}); allocs != 0 {
			t.Fatalf("%s: %v allocations", name, allocs)
		}
	}
}

// Reading a row by its key allocates nothing, with or without a Describe.
func TestReadByKeyDoesNotAllocate(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	runSessionBytes(t, s, conn, appendPGMsg(appendPGMsg(nil, msgParse, []byte("st\x00SELECT id, val FROM items WHERE id = $1\x00\x00\x00")), msgSync, nil))
	frames := bindFrames("", nil, "42")
	out := make([]byte, 0, 1024)
	if allocs := testing.AllocsPerRun(200, func() {
		if _, used := drainInlineFrames(s, frames, out); used != len(frames) {
			t.Fatal("took the executor")
		}
	}); allocs != 0 {
		t.Fatalf("%v allocations", allocs)
	}
}
