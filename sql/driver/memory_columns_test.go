package driver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func columnSession(t testing.TB) *Session {
	t.Helper()
	s := NewMemorySession()
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	memoryViewExec(t, s, "CREATE TABLE facts(id BIGINT PRIMARY KEY, n BIGINT NOT NULL, label TEXT NOT NULL)")
	return s
}

func columnExec(t testing.TB, s *Session, sql string, args ...any) {
	t.Helper()
	if _, err := s.Exec(t.Context(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

const insertFact = "INSERT INTO facts(id,n,label) VALUES (?,?,?)"

func TestMemoryColumnsRoundTrip(t *testing.T) {
	s := columnSession(t)
	plain := columnSession(t)
	// A CHECK forces the regular writer, including its JSON encoder.
	columnExec(t, plain, "ALTER TABLE facts ADD CONSTRAINT present CHECK (n IS NOT NULL)")
	columnExec(t, s, "CREATE INDEX label_idx ON facts(label)")
	ctx := t.Context()
	insert := runtimePrepare(t, s, "INSERT INTO facts(label,id,n) VALUES ($3,$1,$2)")
	lookup := runtimePrepare(t, s, "SELECT n AS value,label,id,n FROM facts WHERE id=$1")
	old := runtimePrepare(t, plain, insertFact)
	var cur Cursor
	values := []int64{0, 1, -1, 127, -128, 128, -129, 32767, 32768, -32769, math.MaxInt32, math.MinInt32 - 1, math.MaxInt64, math.MinInt64}
	labels := []string{"", "a", "b", "c", "d", "e\n", "<>&", "héllo世界", "\\\"", "\u2028", string([]byte{0})}
	rng := rand.New(rand.NewPCG(42, 44))
	count := 2*columnPageRows + 29
	ids := make([]int64, count)
	id := int64(-101)
	for i := range count {
		if i > columnPageRows/2 {
			id += int64(rng.IntN(11))
		}
		ids[i] = id
		args := []any{id, values[i%len(values)], labels[i%len(labels)]}
		if _, err := insert.Exec(ctx, args); err != nil {
			t.Fatal(err)
		}
		if _, err := old.Exec(ctx, args); err != nil {
			t.Fatal(err)
		}
		id++
	}
	m := &s.conn.temps.tables.get("facts").rows
	if plain.conn.temps.tables.get("facts").rows.columns != nil {
		t.Fatal("missing row reference")
	}
	if m.columns == nil || m.count != count || m.columns.gap == 0 || len(m.order) != 0 || len(m.pages) != 0 {
		t.Fatal("expected sparse columns only")
	}
	for _, i := range rng.Perm(count) {
		if err := lookup.QueryInto(ctx, []any{ids[i]}, &cur); err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatalf("missing %d", i)
		}
		v, ok := cur.Cell(0).Int64()
		str, ok2 := cur.Cell(1).Text()
		k, _ := cur.Cell(2).Int64()
		if !ok || !ok2 || v != values[i%len(values)] || str != labels[i%len(labels)] || k != ids[i] || string(cur.Cell(3).Payload()) != strconv.FormatInt(v, 10) || cur.Next() {
			t.Fatalf("bad row %d %q %d %d", i, str, v, k)
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if lookup.statement.projection == nil {
		t.Fatal("expected typed projection")
	}
	for _, key := range []int64{math.MinInt64, ids[0] - 1, id, math.MaxInt64} {
		if err := lookup.QueryInto(ctx, []any{key}, &cur); err != nil || cur.Next() {
			t.Fatalf("miss %d: %v", key, err)
		}
		cur.Close()
	}
	assertColumnDocs(t, s, plain)
	memoryViewInt(t, s, "SELECT count(*) FROM facts", int64(count))
	if m.columns == nil {
		t.Fatal("scan expanded the table")
	}
	// An out-of-order key switches the representation without changing order.
	for _, db := range []*Session{s, plain} {
		columnExec(t, db, insertFact, -102, 11, "other")
	}
	if m.columns != nil {
		t.Fatal("out-of-order insert missed fallback")
	}
	assertColumnDocs(t, s, plain)
}

func assertColumnDocs(t testing.TB, a, b *Session) {
	t.Helper()
	got, _ := a.TempTableDocs("facts")
	want, _ := b.TempTableDocs("facts")
	if len(got) != len(want) {
		t.Fatalf("count %d want %d", len(got), len(want))
	}
	for i := range want {
		if !slices.Equal(got[i], want[i]) {
			t.Fatalf("row %d: %s want %s", i, got[i], want[i])
		}
	}
}

func TestMemoryColumnSnapshotsAndFallback(t *testing.T) {
	s := columnSession(t)
	ctx := t.Context()
	columnExec(t, s, insertFact, 1, 1, "abc")
	columnExec(t, s, insertFact, 2, 2, "def")
	q := runtimePrepare(t, s, "SELECT n,label FROM facts WHERE id=?")
	update := runtimePrepare(t, s, "UPDATE facts SET n=$2 WHERE id=$1")
	check := func(want int64, label string) {
		t.Helper()
		var c Cursor
		if err := q.QueryInto(ctx, []any{1}, &c); err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if !c.Next() {
			t.Fatal("missing row")
		}
		n, _ := c.Cell(0).Int64()
		l, _ := c.Cell(1).Text()
		if n != want || l != label {
			t.Fatalf("got %d %q", n, l)
		}
	}
	check(1, "abc")
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := update.Exec(ctx, []any{1, int64(math.MinInt64)}); err != nil {
		t.Fatal(err)
	}
	columnExec(t, s, "UPDATE facts SET label=? WHERE id=?", "escaped\n", 1)
	if err := s.Savepoint(ctx, "mark"); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if _, err := update.Exec(ctx, []any{1, 77}); err != nil {
			t.Fatal(err)
		}
		columnExec(t, s, "UPDATE facts SET label=? WHERE id=?", "next", 1)
		columnExec(t, s, insertFact, 9, i, "new")
		check(77, "next")
		if err := s.RollbackTo(ctx, "mark"); err != nil {
			t.Fatal(err)
		}
		check(math.MinInt64, "escaped\n")
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	check(1, "abc")
	if s.conn.temps.tables.get("facts").rows.columns == nil {
		t.Fatal("transaction expanded the table")
	}
	columnExec(t, s, "UPDATE facts SET n=n+4 WHERE id=1")
	check(5, "abc")
	memoryViewInt(t, s, "UPDATE facts SET n=n+9999 WHERE id=1 RETURNING n", 10004)
	check(10004, "abc")
	if s.conn.temps.tables.get("facts").rows.columns == nil {
		t.Fatal("scalar edit expanded table")
	}
	columnExec(t, s, "DELETE FROM facts WHERE id=2")
	memoryViewInt(t, s, "SELECT count(*) FROM facts", 1)
	memoryViewExec(t, s, "DROP TABLE facts", "CREATE TABLE facts(id INTEGER PRIMARY KEY, label TEXT NOT NULL, other INTEGER, n INTEGER NOT NULL)")
	columnExec(t, s, "INSERT INTO facts(id,label,other,n) VALUES (?,?,?,?)", 1, "new", 88, 22)
	check(22, "new")
}

func TestMemoryColumnsFallbackAndAdmission(t *testing.T) {
	s := columnSession(t)
	ctx := t.Context()
	columnExec(t, s, insertFact, 1, 42, "blue")
	for _, errArgs := range [][]any{{2, 0, "new", 1, 9, "dup"}, {2, 10, "new", 3, nil, "null"}, {2, 7, "new", 3, true, "bool"}} {
		_, err := s.Exec(ctx, insertFact+",(?,?,?)", errArgs...)
		if err == nil {
			t.Fatal("invalid batch succeeded")
		}
		memoryViewInt(t, s, "SELECT count(*) FROM facts", 1)
	}
	columnExec(t, s, "TRUNCATE facts")
	columnExec(t, s, insertFact, 1, 42, "blue")
	var cur Cursor
	for _, sql := range []string{"SELECT n FROM facts WHERE id=? AND n<0", "SELECT n FROM facts WHERE id=? LIMIT 0", "SELECT n FROM facts WHERE id=? OFFSET 1"} {
		q := runtimePrepare(t, s, sql)
		if err := q.QueryInto(ctx, []any{1}, &cur); err != nil || cur.Next() {
			t.Fatalf("predicate %s: %v", sql, err)
		}
		cur.Close()
	}
	q := runtimePrepare(t, s, "SELECT n FROM facts WHERE id=?")
	if err := s.SetResultLimits(1, 1); err != nil {
		t.Fatal(err)
	}
	if err := q.QueryInto(ctx, []any{1}, &cur); err == nil {
		t.Fatal("bypassed result budget")
	}
	if err := s.SetResultLimits(0, 0); err != nil {
		t.Fatal(err)
	}
	var flag query.CancelFlag
	if err := s.SetCancelFlag(&flag); err != nil {
		t.Fatal(err)
	}
	flag.Cancel()
	if err := q.QueryInto(ctx, []any{1}, &cur); err == nil {
		t.Fatal("bypassed cancellation")
	}
	flag.Reset()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.Exec(canceled, insertFact, 2, 0, "new"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	memoryViewInt(t, s, "SELECT count(*) FROM facts", 1)
	columnExec(t, s, "CREATE UNIQUE INDEX unique_label ON facts(label)")
	if _, err := s.Exec(ctx, insertFact, 2, 99, "blue"); err == nil {
		t.Fatal("bypassed unique index")
	}
	columnExec(t, s, insertFact, 2, 99, strings.Repeat("x", maxColumnTextBytes+1))
	memoryViewInt(t, s, "SELECT n FROM facts WHERE id=2", 99)
}

func TestMemoryColumnsDictionary(t *testing.T) {
	s := columnSession(t)
	p := runtimePrepare(t, s, insertFact)
	for i := range 257 {
		if _, err := p.Exec(t.Context(), []any{i, i, fmt.Sprintf("label%d", i)}); err != nil {
			t.Fatal(err)
		}
		if (s.conn.temps.tables.get("facts").rows.columns != nil) != (i < 256) {
			t.Fatalf("unexpected layout at %d", i)
		}
	}
	memoryViewInt(t, s, "SELECT count(*) FROM facts", 257)
	memoryViewInt(t, s, "SELECT n FROM facts WHERE label='label255'", 255)
}

func TestMemoryColumnReuseLimits(t *testing.T) {
	s := columnSession(t)
	tc := s.conn.temps
	columnExec(t, s, insertFact, 1, 7, "old")
	m := &tc.tables.get("facts").rows
	d := m.columns
	columnExec(t, s, "TRUNCATE facts")
	if tc.recycled != d || d == nil {
		t.Fatal("small private pages were discarded")
	}
	if dict := d.fields[d.index("label")].text; dict.codes.Len() != 0 || len(dict.values) != 0 {
		t.Fatal("truncated labels survived")
	}
	columnExec(t, s, insertFact, -17, 9, "fresh")
	if m.columns != d || tc.recycled != nil {
		t.Fatal("did not consume recycled pages")
	}
	memoryViewInt(t, s, "SELECT n FROM facts WHERE label='fresh'", 9)
	snapshot := m.clone()
	columnExec(t, s, "TRUNCATE facts")
	if tc.recycled != nil {
		t.Fatal("retained a shared page")
	}
	columnExec(t, s, insertFact, 3, 44, "another")
	for _, doc := range snapshot.all {
		if string(doc) != "{\"id\":-17,\"label\":\"fresh\",\"n\":9}" {
			t.Fatalf("snapshot changed: %s", doc)
		}
	}
	large := m.columns
	field := &large.fields[large.index("n")]
	field.pages = append(field.pages, integerPage{data: make([]byte, maxRecycledColumnBytes)})
	columnExec(t, s, "TRUNCATE facts")
	if tc.recycled != nil {
		t.Fatal("retained an oversized column set")
	}
}

func TestMemoryColumnBatchRewind(t *testing.T) {
	s := columnSession(t)
	columnExec(t, s, insertFact, 1, 11, "a")
	d := s.conn.temps.tables.get("facts").rows.columns
	dict := d.fields[d.index("label")].text
	p := runtimePrepare(t, s, insertFact+",(?,?,?)")
	// Force a new key gap and dictionary entry before a later long label
	// requires the general writer. Repeated retries cannot grow the arena.
	before := len(dict.raw)
	args := []any{7, 55, "b", 8, 88, strings.Repeat("x", maxColumnTextBytes+1)}
	for range 30 {
		if ok, err := p.statement.insertColumns(t.Context(), s.conn.temps.tables.get("facts"), args); err != nil || ok {
			t.Fatalf("expected fallback, got %v, %v", ok, err)
		}
		if dict.codes.Len() != 1 || len(dict.raw) != before || d.gap != 0 {
			t.Fatal("failed column append retained uncommitted key or text")
		}
	}
	if _, err := p.Exec(t.Context(), args); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "SELECT n FROM facts WHERE id=7", 55)
}
