//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"regexp"
	"strings"
	"testing"
)

var duplicateKey = regexp.MustCompile(`C23505\|M[^|]*`)

// Writes that take the direct path store and answer what the executor does,
// which runs those of a named portal. Those of one test case are sent at once.
func TestDirectWritesMatchExecutor(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	sql, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sql.Close()
	for _, table := range []string{"wa", "wb"} {
		for _, statement := range []string{
			`CREATE TABLE ` + table + ` (id BIGINT PRIMARY KEY, i INT NOT NULL, s SMALLINT NOT NULL, big BIGINT NOT NULL, v VARCHAR(5), t TEXT, f DOUBLE PRECISION)`,
			`CREATE UNIQUE INDEX ` + table + `_t ON ` + table + ` (t)`,
			`INSERT INTO ` + table + ` SELECT g, g, g, g, 'v', 'text ' || g, g FROM generate_series(1, 40) AS g`,
		} {
			if _, err := sql.Exec(context.Background(), statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
	}
	type rows = [][]string
	const insert = `INSERT INTO %T (id, i, s, big, v, t, f) VALUES ($1, $2, $3, 4, $4, $5, 6)`
	for _, typed := range []bool{true, false} {
		s, conn := newFusedTestSession(t, srv, typed)
		for _, test := range []struct {
			query  string
			direct bool
			params rows
		}{
			{`UPDATE %T SET i = i + 1 WHERE id = $1`, true, rows{{"1"}, {"2"}, {"1"}, {"99"}, {"-3"}}},
			{`UPDATE %T SET i = i + $2 WHERE id = $1`, true, rows{{"3", "2147483640"}, {"3", "100"}, {"3", "-100"}, {"4", "1"}}},
			{`UPDATE %T SET s = s - 30000 WHERE id = $1`, true, rows{{"5"}, {"5"}, {"6"}}},
			{`UPDATE %T SET s = $1 WHERE id = $2`, true, rows{{"32767", "7"}, {"32768", "8"}, {"-32768", "9"}, {"12", "8"}}},
			{`UPDATE %T SET big = big + $1 WHERE id = $2`, true, rows{{"9223372036854775800", "10"}, {"9223372036854775800", "10"}, {"5", "10"}, {"5", "11"}}},
			{`UPDATE %T SET i = $1 WHERE id = $2`, false, rows{{"5000000000", "12"}}},
			{`UPDATE %T SET f = $1 WHERE id = $2`, false, rows{{"5", "13"}, {"5.5", "14"}}},
			{`DELETE FROM %T WHERE id = $1`, false, rows{{"20"}, {"20"}, {"21"}}},
			{insert, true, rows{{"100", "1", "2", "abc", "one"}, {"101", "1", "2", "abc", "two"}, {"102", "1", "2", "", ""}}},
			{insert, false, rows{{"110", "1", "2", "abc", "three"}, {"110", "1", "2", "abc", "four"}, {"111", "1", "2", "abc", "three"}}},
			{insert, false, rows{{"120", "3000000000", "2", "abc", "five"}}},
			{insert, false, rows{{"121", "1", "40000", "abc", "six"}, {"122", "1", "4", "abc", "seven"}}},
			{insert, false, rows{{"123", "1", "4", "too long", "eight"}, {"124", "1", "4", "é\"\\\n", "é\"\\\n"}, {"x", "1", "4", "x", "nine"}}},
			{`INSERT INTO %T VALUES ($1, 5, 6, 7, 'v', $2, 8)`, true, rows{{"130", "ten"}, {"131", "eleven"}}},
			{`INSERT INTO %T VALUES ($1, 5, 6, 7, 'v', $2, 8) ON CONFLICT DO NOTHING`, true, rows{{"130", "x"}, {"132", "twelve"}, {"1", "y"}}},
			{`INSERT INTO %T VALUES ($1, 5000000000, 6, 7, 'v', $2, 8)`, false, rows{{"140", "thirteen"}}},
			{`INSERT INTO %T (id, i, s, big, t) VALUES ($1, $1, 6, 7, $2)`, false, rows{{"150", "fourteen"}}},
			{`INSERT INTO %T (t, f, v, id, i, s, big) VALUES ($2, 1, 'w', $1, $1, $1, $1)`, true, rows{{"151", "fifteen"}, {"152", "sixteen"}}},
		} {
			reply := map[string][]byte{}
			direct := 0
			for _, table := range []string{"wa", "wb"} {
				s.statements.delete("st")
				runSessionBytes(t, s, conn, appendPGMsg(appendPGMsg(nil, msgParse, []byte("st\x00"+strings.ReplaceAll(test.query, "%T", table)+"\x00\x00\x00")), msgSync, nil))
				if table == "wb" {
					for _, params := range test.params {
						reply[table] = append(reply[table], runSessionBytes(t, s, conn, bindFrames("p", nil, params...))...)
						s.portals.delete("p")
					}
					continue
				}
				var frames []byte
				for _, params := range test.params {
					frames = append(frames, bindFrames("", nil, params...)...)
				}
				var sink bytes.Buffer
				conn.out = &sink
				for conn.in.Reset(frames); ; {
					tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
					if err != nil {
						break
					}
					if tag == msgBind {
						if handled, err := s.tryFusedWrites(body); err != nil {
							t.Fatal(err)
						} else if handled {
							s.r.discardPending()
							direct++
							continue
						}
					}
					if err := s.dispatch(tag, body); err != nil {
						t.Fatalf("%s: %v", test.query, err)
					}
				}
				if err := s.flush(); err != nil {
					t.Fatal(err)
				}
				conn.out = nil
				reply[table] = sink.Bytes()
			}
			got, want := comparable(reply["wa"]), comparable(bytes.ReplaceAll(reply["wb"], []byte("wb"), []byte("wa")))
			got, want = duplicateKey.ReplaceAll(got, []byte("duplicate")), duplicateKey.ReplaceAll(want, []byte("duplicate"))
			if !bytes.Equal(got, want) {
				t.Errorf("%s, typed %v\n got %q\nwant %q", test.query, typed, got, want)
			}
			if typed && test.direct && direct == 0 {
				t.Errorf("%s, typed %v took the executor", test.query, typed)
			}
		}
		read := func(table string) []byte {
			return comparable(runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, []byte("SELECT * FROM "+table+" ORDER BY id\x00"))))
		}
		if a, b := read("wa"), read("wb"); !bytes.Equal(a, b) {
			t.Fatalf("typed %v: the tables differ\n%q\n%q", typed, a, b)
		}
		if _, err := sql.Exec(context.Background(), `DELETE FROM wa WHERE id >= 100`); err != nil {
			t.Fatal(err)
		}
		if _, err := sql.Exec(context.Background(), `DELETE FROM wb WHERE id >= 100`); err != nil {
			t.Fatal(err)
		}
	}
}

// A write of one row allocates nothing, prepared or as text.
func TestDirectWritesDoNotAllocate(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)
	runSessionBytes(t, s, conn, appendPGMsg(appendPGMsg(nil, msgParse, []byte("st\x00UPDATE items SET val = val + 1 WHERE id = $1\x00\x00\x00")), msgSync, nil))
	query := func(text string) []byte { return appendPGMsg(nil, msgQuery, []byte(text+"\x00")) }
	for _, id := range []string{"1", "2", "3"} {
		runSessionBytes(t, s, conn, query("UPDATE items SET val = val + 1 WHERE id = "+id))
	}
	var sink bytes.Buffer
	conn.out = &sink
	for name, request := range map[string][]byte{
		"prepared": bindFrames("", nil, "4"),
		"text":     query("UPDATE items SET val = val + 1 WHERE id = 5"),
	} {
		run := func() {
			sink.Reset()
			conn.in.Reset(request)
			tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.dispatch(tag, body); err != nil {
				t.Fatal(err)
			}
		}
		for range 600 { // past what the transactions before it left queued
			run()
		}
		if !bytes.Contains(sink.Bytes(), []byte("UPDATE 1")) {
			t.Fatalf("%s: %q", name, sink.Bytes())
		}
		if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
			t.Errorf("%s: %v allocations", name, allocs)
		}
	}
}

func TestFusedInsertDeclineRebindsOriginalRow(t *testing.T) {
	s, _, probe, _ := binaryWriteFixture()
	s.sql = spyIdleSession{}
	stmt := s.binaryStmts[0]
	stmt.paramOIDs = []int32{oidInt8, oidText}
	s.statements.set("st", stmt)
	probe.declineBatch = true
	frame := bindFrames("", nil, "4096", "abc")
	body, tail, ok := sliceBindFrame(frame)
	if !ok {
		t.Fatal("bad fixture")
	}
	run, ok := s.runFusedWrites(nil, body, append(bytes.Clone(tail), frame...))
	if !ok || run.n != 1 || run.used != len(tail) || probe.calls != 2 || probe.invalid {
		t.Fatalf("single retry lost original arguments: ok=%v n=%d used=%d calls=%d invalid=%v", ok, run.n, run.used, probe.calls, probe.invalid)
	}
	checkInsertReleased(t, s)
}
