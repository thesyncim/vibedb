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

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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
		{`SELECT a, count(*) FROM t WHERE b=7 GROUP BY 1, (b + 2), 3 ORDER  by 2 DESC,1 LIMIT 5`,
			"SELECT a, count(*) FROM t WHERE b=\x01 GROUP BY 1, (b + \x01), 3 ORDER  by 2 DESC,1 LIMIT \x01", []string{"7", "2", "5"}},
		{`SELECT j->'a'->>1, j #> '{b}' FROM t WHERE j -> 'c'>'d' AND x>'e' AND y>7`,
			"SELECT j->'a'->>1, j #> '{b}' FROM t WHERE j -> 'c'>\x03 AND x>\x03 AND y>\x01", []string{"d", "e", "7"}},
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
		{`SELECT s, array_agg(id ORDER BY id), count(DISTINCT i) FROM %%T GROUP BY s HAVING count(*) > 1 ORDER BY s LIMIT 5 OFFSET %v`, true, []any{2, 3, 4}},
		{`SELECT DISTINCT ON (s) s, id FROM %%T ORDER BY s, id DESC LIMIT %v`, true, []any{2, 3, 4}},
		{`SELECT id, lag(i) OVER (ORDER BY id) FROM %%T ORDER BY id LIMIT %v`, true, []any{2, 3, 4}},
		{`SELECT id, i FROM %%T WHERE id < 5 ORDER BY %v`, true, []any{1, 2, 1, 2}},
		{`SELECT i + %v FROM %%T WHERE id = 1`, true, []any{1, 2, 3}},
		{`SELECT %v`, true, []any{1, 2, 3, "'a'", "'b'", "'c'"}},
		{`SELECT t || %v FROM %%T WHERE id = 1`, true, []any{"'a'", "'b'", "'c'"}},
		{`SELECT id FROM %%T WHERE t LIKE %v ORDER BY id LIMIT 2`, true, []any{"'text 1%%'", "'text 2%%'", "'%%3'"}},
		{`SELECT i %% %v, count(*) FROM %%T GROUP BY 1 ORDER BY 1`, true, []any{2, 3, 4}},
		{`SELECT %v + 1, %[1]v * 2.5`, true, []any{1, 2, 2147483647, 2147483646, int64(2147483648), int64(3000000000), int64(3000000001)}},
		{`SELECT %v AS a, id, i / 7, i %% 5, -i FROM %%T WHERE id = 40`, true, []any{1, 2, 3, "'a'", "'b'", "'c'", "NULL"}},
		{`SELECT i / %v FROM %%T WHERE id = 40`, true, []any{1, 2, 7, 0}},
		{`SELECT sum(i), avg(n), max(t) FROM %%T WHERE id BETWEEN %v AND %[1]v + 50`, true, []any{1, 2, 3, "'4'", "'5'", "'6'"}},
		{`SELECT sum(i + %v), count(*) FILTER (WHERE i > %[1]v) FROM %%T WHERE id < 100`, true, []any{1, 2, 33}},
		{`SELECT sum(CASE WHEN i > %v THEN 1 ELSE 0 END) FROM %%T`, true, []any{1, 200, 300}},
		{`SELECT id, CASE WHEN t = %v THEN 'yes' ELSE 'no' END FROM %%T WHERE id < 5 ORDER BY id`, true, []any{"'text 1'", "'text 2'", "'text 3'"}},
		{`SELECT id, coalesce(t, %v), round(n, 1) FROM %%T WHERE id < 5 ORDER BY id`, true, []any{"'a'", "'b'", "'c'"}},
		{`SELECT substr(t, %v, 3), left(t, %[1]v) FROM %%T WHERE id < 5 ORDER BY id`, true, []any{1, 2, 3}},
		{`SELECT upper(t || %v) FROM %%T WHERE id < 5 ORDER BY id`, true, []any{"'a'", "'b'", "'c'"}},
		{`SELECT date_trunc(%v, ts) FROM %%T WHERE id < 3 ORDER BY id`, true, []any{"'day'", "'month'", "'year'", "'bad'"}},
		{`SELECT id FROM %%T WHERE i * 2 > %v ORDER BY id LIMIT 3`, true, []any{100, 200, 300, "'400'"}},
		{`SELECT id FROM %%T WHERE lower(t) = %v`, true, []any{"'text 3'", "'text 4'", "'text 5'"}},
		{`SELECT id FROM %%T WHERE length(t) > %v ORDER BY id LIMIT 3`, true, []any{5, 6, 7}},
		{`SELECT id FROM %%T WHERE ts > %v::timestamp ORDER BY id LIMIT 3`, true, []any{"'2023-01-01'", "'2024-01-01'", "'2022-01-01'"}},
		{`SELECT %v::text, %[1]v::bigint`, true, []any{"'1'", "'2'", "'3'", 4, 5, 6}},
		{`SELECT id FROM %%T WHERE j->>'a' = %v ORDER BY id LIMIT 2`, true, []any{"'1'", "'2'", "'3'"}},
		{`SELECT s, count(*) FROM %%T GROUP BY s HAVING count(*) > %v ORDER BY s LIMIT 5`, true, []any{1, 2, 4}},
		{`SELECT s, sum(i) FROM %%T WHERE i > %v GROUP BY s HAVING sum(i) > 1200 ORDER BY 2 DESC, 1 LIMIT 5`, true, []any{1, 2, 3}},
		{`SELECT a.id, b.t FROM %%T a JOIN %%T b ON b.id = a.id AND b.i > %v WHERE a.id < 20 ORDER BY a.id`, true, []any{10, 20, 30}},
		{`SELECT id FROM %%T WHERE i IN (SELECT i FROM %%T WHERE id < %v) ORDER BY id`, true, []any{3, 4, 5}},
		{`SELECT id, (SELECT count(*) FROM %%T b WHERE b.i < a.i + %v) FROM %%T a WHERE id < 6 ORDER BY id`, true, []any{3, 4, 5}},
		{`WITH x AS (SELECT id, i FROM %%T WHERE id < %v) SELECT count(*), sum(i) FROM x WHERE i > 6`, true, []any{30, 40, 50}},
		{`SELECT id FROM %%T WHERE id < %v UNION ALL SELECT i FROM %%T WHERE id = 7 ORDER BY 1`, true, []any{3, 4, 5}},
		{`SELECT x.id FROM (SELECT id FROM %%T ORDER BY id LIMIT %v) x WHERE x.id > 1 ORDER BY x.id`, true, []any{3, 4, 5}},
		{`SELECT id FROM %%T WHERE id = 5 AND t <> 'x' ORDER BY id LIMIT %v`, true, []any{0, 1, 2}},
		{`SELECT id FROM %%T WHERE t NOT LIKE %v AND t ILIKE 'TEXT 1%%' ORDER BY id LIMIT 3`, true, []any{"'text 1'", "'text 2%%'", "'text 1_'"}},
		{`SELECT id, row_number() OVER (ORDER BY id) + %v FROM %%T WHERE id < 5 ORDER BY id`, false, []any{1, 2, 3}},
		{`UPDATE %%T SET t = 'n' || i || %v WHERE id = 14`, true, []any{1, 2, 300}},
		{`INSERT INTO %%T (id, i, t) VALUES (2001, 5, 'a') ON CONFLICT (id) DO UPDATE SET i = excluded.i + %v, t = 'b' WHERE excluded.i < 900`, true, []any{1, 2, 3}},
		{`INSERT INTO %%T (id, i, t) VALUES (2001, 5, 'a') ON CONFLICT (id) DO UPDATE SET i = excluded.i + %v, t = 'b'`, true, []any{1, 2, 3}},
		{`SELECT s, j->'a', count(*) FROM %%T WHERE i > %v GROUP BY s, 2 ORDER BY 1 LIMIT 3`, true, []any{1, 2, 3}},
		{`SELECT s, max(id) OVER (PARTITION BY s ORDER BY id) FROM %%T WHERE id < %v ORDER BY s, 2 LIMIT 4`, true, []any{300, 200, 100}},
		{`UPDATE %%T SET i = CASE WHEN i > 5 THEN %v ELSE i END WHERE id = 15`, true, []any{1, 6, 7, 8}},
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
		{`INSERT INTO %%T (id, i) VALUES (2001, %v) ON CONFLICT (id) DO UPDATE SET i = 77`, true, []any{1, 2, 3}},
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

// An expression has the type that PostgreSQL gives it, whether its values are
// constants or parameters whose type the client declared.
func TestResultTypesOfExpressions(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, []byte("CREATE TABLE ty (id BIGINT PRIMARY KEY, i INT, t TEXT)\x00")))
	ints, texts := []int32{oidInt4, oidInt4}, []int32{oidText, oidText}
	for _, test := range []struct {
		query    string
		declared []int32
		want     []int32
	}{
		{`SELECT sum(i), max(t), min(i) FROM ty WHERE id + 1 > 5`, nil, []int32{oidInt8, oidText, oidInt4}},
		{`SELECT sum(i), max(t), min(i) FROM ty WHERE id + $1 > $2`, ints, []int32{oidInt8, oidText, oidInt4}},
		{`SELECT id, (SELECT max(t) FROM ty b WHERE b.i = a.i), coalesce(t, 'x') FROM ty a`, nil, []int32{oidInt8, oidText, oidText}},
		{`SELECT i, coalesce(max(t), 'none'), max(t) || 'x' FROM ty GROUP BY i`, nil, []int32{oidInt4, oidText, oidText}},
		{`SELECT i + $1, i % $2, $1, -$1 FROM ty`, ints, []int32{oidInt4, oidInt4, oidInt4, oidInt4}},
		{`SELECT sum(i + $1), sum(CASE WHEN i > $1 THEN $2 ELSE 0 END) FROM ty`, ints, []int32{oidInt8, oidInt8}},
		{`SELECT id + $1, $1 + $2 FROM ty`, []int32{oidInt4, oidInt8}, []int32{oidInt8, oidInt8}},
		{`SELECT coalesce(t, $1), CASE WHEN i > 1 THEN $1 ELSE $2 END, t || $1 FROM ty`, texts, []int32{oidText, oidText, oidText}},
	} {
		stmt, err := s.prepare("", test.query, test.declared)
		if err != nil {
			t.Errorf("%s: %v", test.query, err)
			continue
		}
		var got []int32
		for _, c := range stmt.cols {
			got = append(got, c.typ.oid)
		}
		if !slices.Equal(got, test.want) {
			t.Errorf("%s of %v has types %v, want %v", test.query, test.declared, got, test.want)
		}
		stmt.release()
	}
}

// Aggregates below which the planner stages rows answer as over the table.
func TestAggregatesOverStagedRows(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	run := func(query string) string {
		return string(runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, append([]byte(query), 0))))
	}
	run(`CREATE TABLE st (id BIGINT PRIMARY KEY, g INT, ts TIMESTAMPTZ, f DOUBLE PRECISION, t TEXT, d DATE)`)
	run(`INSERT INTO st VALUES (1, 1, '2024-01-01 10:00:00+00', 0.1, 'b', '2024-01-05'), (2, 1, '2024-01-01 11:00:00+05', 0.2, 'B', '2023-01-05'), (3, 2, '2023-12-31 23:00:00-08', 0.3, 'a', '2024-03-05'), (4, 2, NULL, NULL, NULL, NULL)`)
	for _, query := range []string{
		`SELECT max(ts), min(ts), sum(f), avg(f), max(f), max(t), min(t), max(d) FROM st`,
		`SELECT max(ts), min(t), sum(f) FROM st GROUP BY g ORDER BY g`,
		`SELECT coalesce(max(t), 'none'), max(ts) FROM st GROUP BY g ORDER BY g`,
	} {
		want := run(query)
		if strings.Contains(want, "SERROR") {
			t.Fatalf("%s: %q", query, want)
		}
		if got := run(strings.Replace(query, "FROM st", "FROM st WHERE id + 1 > 1", 1)); got != want {
			t.Errorf("%s\n got %q\nwant %q", query, got, want)
		}
	}
	if got := run(`SELECT (SELECT max(t) FROM st b WHERE b.g = a.g) FROM st a WHERE id = 1`); !strings.Contains(got, "\x00\x01\x00\x00\x00\x01b") {
		t.Errorf("text of a subquery: %q", got)
	}
}

// Writes that differ in their values share a plan, with and without a list of
// columns.
func TestWritesShareAPlan(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	run := func(query string) string {
		return string(runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, append([]byte(query), 0))))
	}
	run(`CREATE TABLE sw (id BIGINT PRIMARY KEY, g INT, t TEXT)`)
	for _, query := range []string{
		`INSERT INTO sw VALUES (%d, 5, 'x')`,
		`INSERT INTO sw VALUES (1%d, 5, 'x') ON CONFLICT DO NOTHING`,
		`INSERT INTO sw (id, t) VALUES (2%d, 'x') ON CONFLICT DO NOTHING`,
		`UPDATE sw SET g = %d WHERE id = 1`,
		`DELETE FROM sw WHERE id = %d`,
	} {
		for i := 1; i < 6; i++ {
			text := fmt.Sprintf(query, i)
			if out := run(text); strings.Contains(out, "SERROR") {
				t.Fatalf("%s: %q", text, out)
			}
		}
		if s.shaped(fmt.Sprintf(query, 7)) == nil {
			t.Errorf("%s has no shared plan", query)
		}
	}
}

// Memory sessions do not pin catalog layouts, so planShape must not
// speculatively prepare parameterized variants and abort an active or
// implicit transaction with SQLSTATE 25P02.
func TestMemorySessionRepeatedQuotedWritesDoNotFailTx(t *testing.T) {
	srv, err := NewServerWithBackend(
		NewSessionBackend(func(context.Context, SessionIdentity) (*sqldriver.Session, error) {
			return sqldriver.NewMemorySession(), nil
		}),
		Options{Auth: Trust()},
	)
	if err != nil {
		t.Fatal(err)
	}
	s, conn := newFusedTestSession(t, srv, true)
	run := func(query string) string {
		return string(runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, append([]byte(query), 0))))
	}
	for _, q := range []string{
		`CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, m INTEGER)`,
		`CREATE TABLE o (id INTEGER PRIMARY KEY, n INTEGER, note TEXT)`,
		`CREATE TABLE r (id INTEGER PRIMARY KEY, n INTEGER)`,
		`INSERT INTO t (id, i, m) VALUES (1, 5, 0), (2, 42, 0)`,
		`INSERT INTO r (id, n) VALUES (2, 42), (3, 5), (9, 7)`,
		`INSERT INTO o (id, n, note) VALUES (1, 5, 'a'), (2, 42, 'b'), (3, 7, 'c'), (4, NULL, 'd'), (5, 9, 'e')`,
		`UPDATE t SET m = 1 WHERE i < '6'`,
		`BEGIN`,
		`UPDATE t SET m = 1 WHERE i < '6'`,
		`ROLLBACK`,
		`BEGIN`,
		`DELETE FROM o WHERE id IN (SELECT id FROM r WHERE n > '9')`,
		`ROLLBACK`,
		`DELETE FROM o WHERE id IN (SELECT id FROM r WHERE n > '9')`,
	} {
		if out := run(q); strings.Contains(out, "25P02") || strings.Contains(out, "SERROR") {
			t.Fatalf("%s => %q", q, out)
		}
	}
}

// planShape must not speculatively prepare shapes inside an active explicit
// transaction on any engine, so a speculative failure cannot abort it with
// SQLSTATE 25P02.
func TestPlanShapeSkipsActiveTransaction(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	run := func(query string) string {
		return string(runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, append([]byte(query), 0))))
	}
	for _, q := range []string{
		`CREATE TABLE txshape (id INTEGER PRIMARY KEY, i INTEGER, m INTEGER)`,
		`INSERT INTO txshape (id, i, m) VALUES (1, 5, 0), (2, 42, 0)`,
		`BEGIN`,
		`SELECT id FROM txshape WHERE i < 6`,
		`SELECT id FROM txshape WHERE i < 7`,
		`UPDATE txshape SET m = 1 WHERE i < '6'`,
		`UPDATE txshape SET m = 1 WHERE i < '7'`,
	} {
		if out := run(q); strings.Contains(out, "25P02") || strings.Contains(out, "SERROR") {
			t.Fatalf("%s => %q", q, out)
		}
	}
	if state := s.sql.State(); state != sqldriver.SessionInTransaction {
		t.Fatalf("expected active transaction state %v, got %v", sqldriver.SessionInTransaction, state)
	}
	for _, q := range []string{
		`SELECT id FROM txshape WHERE i < 6`,
		`UPDATE txshape SET m = 1 WHERE i < '6'`,
	} {
		if !s.shape.scan(q) {
			t.Fatalf("expected query to scan as a shape: %s", q)
		}
		if s.cachedSimple(string(s.shape.text), true) != nil {
			t.Fatalf("expected shape not to be cached during active transaction: %s", q)
		}
	}
	if out := run(`ROLLBACK`); strings.Contains(out, "SERROR") {
		t.Fatalf("ROLLBACK => %q", out)
	}
	for _, q := range []string{
		`SELECT id FROM txshape WHERE i < 6`,
		`SELECT id FROM txshape WHERE i < 7`,
	} {
		if out := run(q); strings.Contains(out, "SERROR") {
			t.Fatalf("%s => %q", q, out)
		}
	}
	if !s.shape.scan(`SELECT id FROM txshape WHERE i < 6`) || s.cachedSimple(string(s.shape.text), true) == nil {
		t.Fatal("expected shape to be cached once session is idle")
	}
}
