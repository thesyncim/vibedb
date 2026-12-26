//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestShapeScan(t *testing.T) {
	for _, test := range []struct {
		text, shape string
		values      []string
	}{
		{`SELECT * FROM t WHERE a = 5`, "SELECT * FROM t WHERE a = \x01", []string{"5"}},
		{`select * from t2 where a1 = 3000000000 ; `, "select * from t2 where a1 = \x02 ", []string{"3000000000"}},
		{`SELECT * FROM t WHERE a = - 7 AND b=-8`, "SELECT * FROM t WHERE a = \x01 AND b=\x01", []string{"-7", "-8"}},
		{`UPDATE t SET a = a -5, b = b - 6 WHERE c IN (-1,2)`, "UPDATE t SET a = a -\x01, b = b - \x01 WHERE c IN (\x01,\x01)", []string{"5", "6", "-1", "2"}},
		{`INSERT INTO "t 1" (a) VALUES ('it''s', '', '''', 1.5, 2e3, 99999999999999999999)`,
			"INSERT INTO \"t 1\" (a) VALUES (\x03, \x03, \x03, 1.5, 2e3, 99999999999999999999)", []string{"it's", "", "'"}},
		{`DELETE FROM t WHERE a = -9223372036854775808`, "", nil},
		{`SELECT 1; SELECT 2`, "", nil},
		{`SELECT a FROM t`, "", nil},
		{`SELECT E'a' WHERE a = 1`, "", nil},
		{`SELECT /* 5 */ 1`, "", nil},
		{`SELECT 1 -- 5`, "", nil},
		{`SELECT $1 WHERE a = 1`, "", nil},
		{"SELECT 1 \x01", "", nil},
		{`SELECT 'a`, "", nil},
		{`BEGIN 5`, "", nil},
	} {
		var p simpleShape
		if !p.scan(test.text) {
			if test.shape != "" {
				t.Errorf("%s was not read", test.text)
			}
			continue
		}
		var values []string
		for _, raw := range p.bind(test.text) {
			values = append(values, string(raw))
		}
		if test.shape == "" && !strings.Contains(test.text, "922337") || test.shape != "" && (string(p.text) != test.shape || !slices.Equal(values, test.values)) {
			t.Errorf("%s has shape %q of %q", test.text, p.text, values)
		}
		with := p.parameterized()
		for at := range test.text {
			// Every byte outside the values is where position says.
			if at >= p.values[0].at {
				break
			}
			if with[at] != test.text[at] || p.position(at) != at {
				t.Errorf("%s: byte %d is at %d", test.text, at, p.position(at))
			}
		}
		if last := p.values[len(p.values)-1]; p.position(len(strings.TrimRight(with, " "))-1) < last.at {
			t.Errorf("%s: the end is at %d", test.text, p.position(len(with)-1))
		}
	}
}

// A statement answers the same whether it takes the plan of its shape or one
// of its own, which the comment before it makes sure of.
func TestSimpleQueriesOfOneShape(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	sql, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sql.Close()
	for _, table := range []string{"sa", "sb"} {
		for _, statement := range []string{
			`CREATE TABLE %s (id BIGINT PRIMARY KEY, i INT, s SMALLINT, f DOUBLE PRECISION, n NUMERIC(12,2), b BOOLEAN, t TEXT, v VARCHAR(5), ts TIMESTAMP, d DATE, u UUID, j JSONB, CHECK (i < 1000000))`,
			`INSERT INTO %s SELECT g, g * 3, g % 100, g / 4.0, g / 8.0, g % 2 = 0, 'text ' || g, 'v' || g, '2024-01-01 00:00:00', '2024-02-03', '00000000-0000-0000-0000-000000000001', '{"a": 1}' FROM generate_series(1, 400) g`,
			`CREATE INDEX ON %s (i)`,
		} {
			if _, err := sql.Exec(context.Background(), strings.ReplaceAll(statement, "%s", table)); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
	}
	s, conn := newFusedTestSession(t, srv, true)
	run := func(text string) []byte {
		return bytes.Clone(runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, append([]byte(text), 0))))
	}
	taken := func(text string) bool {
		return s.shape.scan(text) && s.cachedSimple(string(s.shape.text), true) != nil
	}
	compare := func(format string, args ...any) {
		t.Helper()
		text := fmt.Sprintf(format, args...)
		got := run(strings.ReplaceAll(text, "%T", "sa"))
		want := run("/**/ " + strings.ReplaceAll(text, "%T", "sb"))
		got = bytes.ReplaceAll(got, []byte("sa"), []byte("sb"))
		if got, want = comparable(got), comparable(want); !bytes.Equal(got, want) {
			t.Errorf("%s\n got %q\nwant %q", text, got, want)
		}
	}
	for _, test := range []struct {
		format string
		shaped bool
		args   []any
	}{
		{`SELECT id, i, s, f, b, t, v FROM %%T WHERE id = %v`, true, []any{1, 2, 3, 77, -1, int64(3000000000), "'5'", "'x'", "'7'", 2.5, "NULL"}},
		{`SELECT * FROM %%T WHERE id = %v`, true, []any{1, 2, 3, 401}},
		{`SELECT id FROM %%T WHERE i = %v ORDER BY id`, true, []any{3, 6, 9, "'12'", "'15'", "'18'"}},
		{`SELECT id FROM %%T WHERE t = %v`, true, []any{"'text 1'", "'text 2'", "'text 3'", "''", 5, 6, 7}},
		{`SELECT id FROM %%T WHERE v = %v`, true, []any{"'v1'", "'v2'", "'v3'", "'longer than five'"}},
		{`SELECT id FROM %%T WHERE f = %v`, true, []any{1, 2, 3, "'4'", "'5'", "'6.25'", 1.25}},
		{`SELECT id FROM %%T WHERE n >= %v ORDER BY id LIMIT 3`, true, []any{1, 2, 3, "'4'", "'5.125'", "'6'"}},
		{`SELECT id FROM %%T WHERE b = %v ORDER BY id LIMIT 2`, true, []any{"true", "false", "'t'", "'f'", "'true'"}},
		{`SELECT id FROM %%T WHERE ts = %v ORDER BY id LIMIT 2`, true, []any{"'2024-01-01'", "'2024-01-01 00:00:00'", "'2023-01-01'", "'nonsense'"}},
		{`SELECT id FROM %%T WHERE d > %v ORDER BY id LIMIT 2`, true, []any{"'2024-01-01'", "'2024-02-01'", "'2025-01-01'"}},
		{`SELECT id FROM %%T WHERE u = %v ORDER BY id LIMIT 2`, true, []any{"'00000000-0000-0000-0000-000000000001'", "'00000000-0000-0000-0000-000000000002'", "'00000000000000000000000000000001'"}},
		{`SELECT count(*), sum(i) FROM %%T WHERE id BETWEEN %v AND 50`, true, []any{1, 2, 3, 60}},
		{`SELECT id FROM %%T WHERE id IN (%v, 9) ORDER BY id`, true, []any{1, 2, 3, "'4'"}},
		{`SELECT id FROM %%T WHERE NOT (id > %v OR i = 6) ORDER BY id`, true, []any{3, 4, 5}},
		{`SELECT id FROM %%T ORDER BY id LIMIT 2 OFFSET %v`, true, []any{1, 2, 3, "'1'", "'2'", "'3'"}},
		{`SELECT s, array_agg(id ORDER BY id), count(DISTINCT i) FROM %%T GROUP BY s ORDER BY s LIMIT %v`, true, []any{2, 3, 4}},
		{`SELECT s, array_agg(id ORDER BY id), count(DISTINCT i) FROM %%T GROUP BY s HAVING count(*) > 1 ORDER BY s LIMIT 5 OFFSET %v`, false, []any{2, 3, 4}},
		{`SELECT DISTINCT ON (s) s, id FROM %%T ORDER BY s, id DESC LIMIT %v`, true, []any{2, 3, 4}},
		{`SELECT id, lag(i) OVER (ORDER BY id) FROM %%T ORDER BY id LIMIT %v`, true, []any{2, 3, 4}},
		{`SELECT id, i FROM %%T WHERE id < 5 ORDER BY %v`, false, []any{1, 2, 1, 2}},
		{`SELECT i + %v FROM %%T WHERE id = 1`, false, []any{1, 2, 3}},
		{`SELECT %v`, false, []any{1, 2, 3, "'a'", "'b'", "'c'"}},
		{`SELECT t || %v FROM %%T WHERE id = 1`, false, []any{"'a'", "'b'", "'c'"}},
		{`SELECT id FROM %%T WHERE t LIKE %v ORDER BY id LIMIT 2`, false, []any{"'text 1%%'", "'text 2%%'", "'%%3'"}},
		{`SELECT i %% %v, count(*) FROM %%T GROUP BY 1 ORDER BY 1`, false, []any{2, 3, 4}},
		{`UPDATE %%T SET i = i + %v WHERE id = 5`, true, []any{1, 2, 3, -4, 5000000, 6000000, 7000000, int64(3000000000), int64(4000000000), int64(5000000000)}},
		{`UPDATE %%T SET i = %v, t = 'it''s' WHERE id = 6`, true, []any{1, 2, 3, "'4'", "'5'", "'bad'"}},
		{`UPDATE %%T SET s = %v WHERE id = 7`, true, []any{1, 2, 3, 40000, 50000}},
		{`UPDATE %%T SET t = %v WHERE id = 8`, true, []any{"'a'", "'b'", "'c'"}},
		{`UPDATE %%T SET v = %v WHERE id = 9`, true, []any{"'a'", "'b'", "'c'", "'longer than five'"}},
		{`UPDATE %%T SET f = %v, n = %[1]v WHERE id = 10`, true, []any{1, 2, 3, "'4'", "'5.125'", "'6'"}},
		{`UPDATE %%T SET j = %v WHERE id = 11`, true, []any{`'{"b": 2}'`, `'[1]'`, `'"x"'`, `'5'`, `'bad'`, 5, 6, 7}},
		{`UPDATE %%T SET b = i > %v WHERE id = 12`, false, []any{1, 2, 3}},
		{`UPDATE %%T SET ts = %v, d = '2020-02-02' WHERE id = 13`, true, []any{"'2024-05-05'", "'2024-05-05 01:02:03'", "'2024-05-05 01:02:03.5'"}},
		{`DELETE FROM %%T WHERE id = %v`, true, []any{20, 21, 22, 22}},
		{`INSERT INTO %%T (id, i, s, f, n, t, v) VALUES (%v, 4, 5, 6, 7, 'it''s', 'v')`, true, []any{1001, 1002, 1003, 1003, int64(5000000000), int64(5000000001), int64(5000000002)}},
		{`INSERT INTO %%T (id, i) VALUES (2001, %v), (2002, 5) ON CONFLICT (id) DO NOTHING`, true, []any{1, 2, 3}},
		{`INSERT INTO %%T (id, i) VALUES (2001, %v) ON CONFLICT (id) DO UPDATE SET i = 77`, false, []any{1, 2, 3}},
		{`INSERT INTO %%T (id, i, t) VALUES (3000, 1, %v) RETURNING id, t`, true, []any{"'a'", "'b'", "'c'"}},
	} {
		shaped := false
		for _, arg := range test.args {
			compare(test.format, arg)
			shaped = shaped || taken(strings.ReplaceAll(fmt.Sprintf(test.format, arg), "%T", "sa"))
		}
		if shaped != test.shaped {
			t.Logf("%s: planned by shape %v", test.format, shaped)
			if test.shaped {
				t.Fail()
			}
		}
	}
	compare(`SELECT * FROM %%T ORDER BY id`)

	// In a transaction, and after the table changes.
	run(`BEGIN`)
	for _, id := range []int{31, 32, 33} {
		compare(`UPDATE %%T SET i = 0 WHERE id = %d`, id)
		compare(`SELECT id, i FROM %%T WHERE id = %d`, id)
	}
	run(`ROLLBACK`)
	for _, statement := range []string{`ALTER TABLE %T ADD COLUMN extra INT`, `UPDATE %T SET extra = id`} {
		run(strings.ReplaceAll(statement, "%T", "sa"))
		run(strings.ReplaceAll(statement, "%T", "sb"))
	}
	for _, id := range []int{31, 32, 33} {
		compare(`SELECT * FROM %%T WHERE id = %d`, id)
	}
}

// comparable leaves out of reply what the table and the comment change: the
// table's OID and the position of an error.
func comparable(reply []byte) []byte {
	var out []byte
	for len(reply) >= 5 {
		end := 1 + int(binary.BigEndian.Uint32(reply[1:]))
		body := reply[5:end]
		out = append(out, ' ', reply[0], ' ')
		switch reply[0] {
		case msgErrorResponse:
			for _, field := range bytes.Split(body, []byte{0}) {
				if len(field) != 0 && field[0] != 'P' {
					out = append(append(out, field...), '|')
				}
			}
		case msgRowDescription:
			for body = body[2:]; len(body) != 0; {
				name := bytes.IndexByte(body, 0)
				out = append(append(out, body[:name]...), body[name+5:name+19]...)
				body = body[name+19:]
			}
		default:
			out = append(out, body...)
		}
		reply = reply[end:]
	}
	return out
}

// A row read by its key with a query that has its value in its text allocates
// nothing.
func TestSimpleReadByKeyDoesNotAllocate(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	query := func(id int) []byte {
		return appendPGMsg(nil, msgQuery, fmt.Appendf(nil, "SELECT id, val FROM items WHERE id = %d\x00", id))
	}
	runSessionBytes(t, s, conn, query(1))
	runSessionBytes(t, s, conn, query(2))
	message, out := query(42), make([]byte, 0, 1024)
	if allocs := testing.AllocsPerRun(200, func() {
		if _, used := drainInlineFrames(s, message, out); used != len(message) {
			t.Fatal("took the executor")
		}
	}); allocs != 0 {
		t.Fatalf("%v allocations", allocs)
	}
}

func TestPlanShapeReusesCachedShape(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	const q = "SELECT id, val FROM items WHERE id = 42"
	msg := appendPGMsg(nil, msgQuery, append([]byte(q), 0))
	runSessionBytes(t, s, conn, msg)
	runSessionBytes(t, s, conn, msg)
	if !s.shape.scan(q) {
		t.Fatal("expected query to scan as a shape")
	}
	shapeKey := string(s.shape.text)
	first := s.cachedSimple(shapeKey, true)
	if first == nil {
		t.Fatal("expected shape to be cached after second execution")
	}
	for range 5 {
		runSessionBytes(t, s, conn, msg)
		if got := s.cachedSimple(shapeKey, true); got != first {
			t.Fatalf("planShape replaced cached shape pointer: got %p, want %p", got, first)
		}
	}
}
