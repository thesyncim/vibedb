//go:build darwin || linux

package gatewayruntime

import (
	"encoding/binary"
	"testing"
)

// engineParityTypedLiterals compares columns of every type with quoted
// literals and with untyped text parameters. A comparison that read them as
// strings would match other rows, because numbers and booleans sort before
// every string and dates and UUIDs have several spellings; the scenario checks
// the rows each write leaves, in autocommit and in a transaction.
func engineParityTypedLiterals() engineParityScenario {
	scenario := engineParityScenario{
		name: "typed_literals",
		schema: []string{
			`CREATE TABLE {p}t (id INTEGER PRIMARY KEY, i INTEGER, b BIGINT, n NUMERIC, f DOUBLE PRECISION, o BOOLEAN, d DATE, ts TIMESTAMP, u UUID, m INTEGER)`,
			`CREATE TABLE {p}s (id INTEGER PRIMARY KEY, i INTEGER)`,
			`CREATE TABLE {p}checked (id INTEGER PRIMARY KEY, i INTEGER CHECK (i < '100'))`,
			`CREATE TABLE {p}keyed (u UUID PRIMARY KEY, i INTEGER)`,
			`CREATE INDEX {p}t_i ON {p}t (i)`,
		},
		postgres: map[string]string{},
		params:   map[string][]string{},
	}
	add := func(name, sql, want string, params ...string) {
		scenario.script = append(scenario.script, engineParityStatement{name, sql})
		if want != "" {
			scenario.postgres[name] = want
		}
		if params != nil {
			scenario.params[name] = params
		}
	}
	const (
		rows   = `INSERT INTO {p}t (id, i, b, n, f, o, d, ts, u, m) VALUES (1, 5, 5, 5.5, 5.5, false, '2024-01-05', '2024-01-05 10:00:00', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a01', 0), (2, 42, 42, 42.5, 42.5, true, '2024-10-01', '2024-10-01 10:00:00', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a02', 0), (3, -1, -1, -1.5, -1.5, false, '2023-12-31', '2023-12-31 10:00:00', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a03', 0), (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0)`
		left   = `SELECT id FROM {p}t ORDER BY id`
		marked = `SELECT id FROM {p}t WHERE m = 1 ORDER BY id`
	)
	add("seed", rows, "")
	for _, c := range []struct {
		column, op, literal, param string
		matched, rest              string
		bad, code                  string
	}{
		{"i", "<", "6", "6", "1;3", "2;4", "abc", "22P02"},
		{"b", "<", "6", "6", "1;3", "2;4", "abc", "22P02"},
		{"n", "<", "5.50001", "5.50001", "1;3", "2;4", "abc", "22P02"},
		{"f", "<", "6e0", "6e0", "1;3", "2;4", "abc", "22P02"},
		{"o", "<", "t", "true", "1;3", "2;4", "abc", "22P02"},
		{"d", "<", "2024-1-6", "2024-01-06", "1;3", "2;4", "abc", "22007"},
		{"ts", "<", "2024-1-5 11:00", "2024-01-05 11:00:00", "1;3", "2;4", "abc", "22007"},
		{"u", "=", "{A0EEBC999C0B4EF8BB6D6BB9BD380A01}", "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A01", "1", "2;3;4", "abc", "22P02"},
	} {
		literal := c.column + " " + c.op + " '" + c.literal + "'"
		bound := c.column + " " + c.op + " $1"
		add(c.column+" select", `SELECT id FROM {p}t WHERE `+literal+` ORDER BY id`, c.matched)
		add(c.column+" select param", `SELECT id FROM {p}t WHERE `+bound+` ORDER BY id`, c.matched, c.param)
		add(c.column+" bad input", `DELETE FROM {p}t WHERE id > 0 AND `+c.column+` <> '`+c.bad+`'`, c.code)
		add(c.column+" rows after bad input", left, "1;2;3;4")
		add(c.column+" update", `UPDATE {p}t SET m = 1 WHERE `+literal, "")
		add(c.column+" rows updated", marked, c.matched)
		add(c.column+" update param back", `UPDATE {p}t SET m = 0 WHERE `+bound, "", c.param)
		add(c.column+" rows updated back", `SELECT count(*) FROM {p}t WHERE m = 1`, "0")
		for i, where := range []string{literal, bound} {
			name, params := c.column+" tx", []string(nil)
			if i == 1 {
				name, params = c.column+" tx param", []string{c.param}
			}
			add(name+" begin", `BEGIN`, "")
			add(name+" update", `UPDATE {p}t SET m = 1 WHERE `+where, "", params...)
			add(name+" rows updated", marked, c.matched)
			add(name+" delete", `DELETE FROM {p}t WHERE `+where, "", params...)
			add(name+" rows left", left, c.rest)
			add(name+" rollback", `ROLLBACK`, "")
		}
		add(c.column+" delete", `DELETE FROM {p}t WHERE `+literal, "")
		add(c.column+" rows left", left, c.rest)
		add(c.column+" empty", `DELETE FROM {p}t`, "")
		add(c.column+" reseed", rows, "")
		add(c.column+" delete param", `DELETE FROM {p}t WHERE `+bound, "", c.param)
		add(c.column+" rows left param", left, c.rest)
		add(c.column+" empty again", `DELETE FROM {p}t`, "")
		add(c.column+" reseed again", rows, "")
	}
	for _, c := range [][3]string{
		{"range", `i = '99999999999'`, "22003"},
		{"bigint range", `b = '9223372036854775808'`, "22003"},
		{"text cast", `i < '5'::text`, "42883"},
		{"list", `i IN ('5', 'x')`, "22P02"},
	} {
		add(c[0], `DELETE FROM {p}t WHERE `+c[1], c[2])
		add(c[0]+" rows left", left, "1;2;3;4")
	}
	add("range param", `DELETE FROM {p}t WHERE i <> $1`, "22003", "99999999999")
	add("range param rows left", left, "1;2;3;4")
	add("text param", `DELETE FROM {p}t WHERE i < $1::text`, "42883", "5")
	add("text param rows left", left, "1;2;3;4")
	add("in", `SELECT id FROM {p}t WHERE i IN ('5', '42') ORDER BY id`, "1;2")
	add("between", `SELECT id FROM {p}t WHERE i BETWEEN '0' AND '10'`, "1")
	add("between param", `SELECT id FROM {p}t WHERE i BETWEEN $1 AND $2`, "1", "0", "10")

	add("source rows", `INSERT INTO {p}s (id, i) VALUES (1, 5), (2, 42), (3, -1), (5, 7)`, "")
	add("join", `SELECT t.id FROM {p}t t JOIN {p}s s ON s.id = t.id AND s.i < '6' WHERE t.b < '5' ORDER BY t.id`, "3")
	add("subquery", `SELECT id FROM {p}s WHERE id IN (SELECT id FROM {p}t WHERE i > '9') ORDER BY id`, "2")
	add("derived star", `SELECT id FROM (SELECT * FROM {p}s) x WHERE i > '9'`, "2")
	add("source delete", `DELETE FROM {p}s WHERE i > '9'`, "")
	add("source delete rows left", `SELECT id FROM {p}s ORDER BY id`, "1;3;5")
	add("merge", `MERGE INTO {p}t t USING {p}s s ON t.id = s.id WHEN MATCHED AND t.i < '5' THEN UPDATE SET m = 1 WHEN MATCHED AND s.i >= '5' THEN UPDATE SET m = 2`, "")
	add("merge rows", `SELECT id, m FROM {p}t ORDER BY id`, "1,2;2,0;3,1;4,0")
	add("merge param", `MERGE INTO {p}t t USING {p}s s ON t.id = s.id WHEN MATCHED AND t.d < $1 THEN DELETE`, "", "2024-01-05")
	add("merge param rows left", left, "1;2;4")
	add("merge bad input", `MERGE INTO {p}t t USING {p}s s ON t.id = s.id WHEN MATCHED AND t.i < 'x' THEN DELETE`, "22P02")
	add("merge bad input rows left", left, "1;2;4")
	add("upsert", `INSERT INTO {p}t (id, i) VALUES (1, 0), (2, 0) ON CONFLICT (id) DO UPDATE SET m = 9 WHERE {p}t.i < '6'`, "")
	add("upsert rows", `SELECT id, m FROM {p}t ORDER BY id`, "1,9;2,0;4,0")
	add("upsert param", `INSERT INTO {p}t (id, i) VALUES (1, 0), (2, 0) ON CONFLICT (id) DO UPDATE SET m = 8 WHERE {p}t.i > $1`, "", "6")
	add("upsert param rows", `SELECT id, m FROM {p}t ORDER BY id`, "1,9;2,8;4,0")

	add("check passes", `INSERT INTO {p}checked (id, i) VALUES (1, 99)`, "")
	add("check fails", `INSERT INTO {p}checked (id, i) VALUES (2, 100)`, "23514")
	add("key rows", `INSERT INTO {p}keyed (u, i) VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a01', 1), ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a02', 2)`, "")
	add("key point", `SELECT i FROM {p}keyed WHERE u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A01'`, "1")
	add("key delete", `DELETE FROM {p}keyed WHERE u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A01'`, "")
	add("key rows left", `SELECT i FROM {p}keyed`, "2")
	add("integer key delete", `DELETE FROM {p}t WHERE id = '2'`, "")
	add("integer key rows left", left, "1;4")
	return scenario
}

// runBound runs one statement through Parse, Bind, Describe and Execute with
// text parameters whose types the client leaves to the server.
func (e *engineParityEngine) runBound(t *testing.T, sqlText string, params []string) engineParityResult {
	t.Helper()
	message := func(dst []byte, kind byte, body []byte) []byte {
		return append(binary.BigEndian.AppendUint32(append(dst, kind), uint32(len(body)+4)), body...)
	}
	bind := binary.BigEndian.AppendUint16([]byte{0, 0, 0, 0}, uint16(len(params)))
	for _, value := range params {
		bind = append(binary.BigEndian.AppendUint32(bind, uint32(len(value))), value...)
	}
	out := message(nil, 'P', []byte("\x00"+sqlText+"\x00\x00\x00"))
	out = message(out, 'B', append(bind, 0, 0))
	out = message(out, 'D', []byte{'P', 0})
	out = message(out, 'E', []byte{0, 0, 0, 0, 0})
	out = message(out, 'S', nil)
	if _, err := e.conn.Write(out); err != nil {
		t.Fatalf("%s: %s: %v", e.name, sqlText, err)
	}
	result, err := e.collect()
	if err != nil {
		t.Fatalf("%s: %s: %v", e.name, sqlText, err)
	}
	return result
}
