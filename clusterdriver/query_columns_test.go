package clusterdriver

import (
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/query"
)

type recordingColumnSink struct {
	rows []string
}

func (s *recordingColumnSink) SplitShapes() bool { return false }

func (s *recordingColumnSink) AppendBlocks(rows int, blocks []storeio.ColumnBlock, outputs []int) error {
	dense := make([]int, len(blocks))
	var buf []byte
	for r := range rows {
		var row strings.Builder
		for _, out := range outputs {
			b := &blocks[out]
			missing := len(b.Nulls) != 0 && (b.Nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0
			if missing || b.Kind == storeio.ColumnBlockMissing {
				row.WriteString("null|")
				continue
			}
			d := dense[out]
			dense[out]++
			switch b.Kind {
			case storeio.ColumnBlockInts:
				buf = strconv.AppendInt(buf[:0], b.Ints[d], 10)
				row.Write(buf)
			case storeio.ColumnBlockNullInts:
				if b.IsNull[d] {
					row.WriteString("null")
				} else {
					buf = strconv.AppendInt(buf[:0], b.Ints[d], 10)
					row.Write(buf)
				}
			case storeio.ColumnBlockDict:
				row.Write(b.Entries[b.Codes[d]])
			case storeio.ColumnBlockDigits:
				buf = strconv.AppendInt(buf[:0], b.Ints[d], 10)
				row.Write(b.Prefix)
				for range b.Width - len(buf) {
					row.WriteByte('0')
				}
				row.Write(buf)
				row.Write(b.Suffix)
			case storeio.ColumnBlockJSON:
				sp := b.Spans[d]
				row.Write(b.Data[sp.Start:sp.End])
			default:
				return fmt.Errorf("unexpected column block kind %d", b.Kind)
			}
			row.WriteByte('|')
		}
		s.rows = append(s.rows, row.String())
	}
	return nil
}

func (s *recordingColumnSink) AppendSpellings(values [][]byte, outputs []int) error {
	var row strings.Builder
	for _, out := range outputs {
		if len(values[out]) == 0 {
			row.WriteString("null")
		} else {
			row.Write(values[out])
		}
		row.WriteByte('|')
	}
	s.rows = append(s.rows, row.String())
	return nil
}

// readBothWays runs p as columns and through a cursor, fails unless the rows
// are the same, and returns them with whether columns were delivered.
func readBothWays(t *testing.T, p *Prepared, args ...any) (rows []string, streamed bool) {
	t.Helper()
	columns := len(p.Columns())
	var sink recordingColumnSink
	var cursor Cursor
	streamed, err := p.QueryColumnsInto(t.Context(), args, &sink, &cursor)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	if streamed {
		got = sink.rows
		if cursor.Next() {
			t.Fatal("streamed columns also opened a cursor")
		}
	} else {
		if len(sink.rows) != 0 {
			t.Fatalf("a declined read delivered %d rows", len(sink.rows))
		}
		got = drainRows(&cursor, columns)
	}
	if err := cursor.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.QueryInto(t.Context(), args, &cursor); err != nil {
		t.Fatal(err)
	}
	rows = drainRows(&cursor, columns)
	if err := cursor.Close(); err != nil {
		t.Fatal(err)
	}
	if len(rows) != len(got) {
		t.Fatalf("columns (streamed %v) returned %d rows, the cursor %d", streamed, len(got), len(rows))
	}
	for i := range rows {
		if rows[i] != got[i] {
			t.Fatalf("row %d (streamed %v) = %s, the cursor has %s", i, streamed, got[i], rows[i])
		}
	}
	return rows, streamed
}

func drainRows(cursor *Cursor, columns int) (rows []string) {
	for cursor.Next() {
		row := ""
		for c := range columns {
			row += string(cursor.Cell(c).AppendJSON(nil)) + "|"
		}
		rows = append(rows, row)
	}
	return rows
}

// TestQueryColumnsMatchesCursor reads the same transaction both ways while
// other sessions commit and roll back inserts, updates, deletes and rows long
// enough to be stored out of line, and with writes of its own pending.
func TestQueryColumnsMatchesCursor(t *testing.T) {
	ctx := t.Context()
	db, err := Open(filepath.Join(t.TempDir(), "columns.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	session := func() *Session {
		s, err := db.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	setup := session()
	if err := testRuntimeExec(setup, "CREATE TABLE docs (id TEXT PRIMARY KEY, n INTEGER, label TEXT, doc JSONB)", nil); err != nil {
		t.Fatal(err)
	}
	const keys = 1200
	if err := setup.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := range keys {
		if err := testRuntimeExec(setup, "INSERT INTO docs (id, n, label, doc) VALUES (?, ?, ?, ?)",
			[]any{fmt.Sprintf("k%05d", i*2), i, "base", `{"a":1}`}); err != nil {
			t.Fatal(err)
		}
	}
	if err := setup.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	writes := func(s *Session, rng *rand.Rand, n int) error {
		for range n {
			key := fmt.Sprintf("k%05d", rng.Intn(2*keys))
			label := []string{"x", "", "é\n\"", strings.Repeat("long ", 300)}[rng.Intn(4)]
			var err error
			switch rng.Intn(4) {
			case 0:
				err = testRuntimeExec(s, "DELETE FROM docs WHERE id = ?", []any{key})
			case 1:
				err = testRuntimeExec(s, "UPDATE docs SET n = NULL, label = ? WHERE id = ?", []any{label, key})
			default:
				err = testRuntimeExec(s, "INSERT INTO docs (id, n, label) VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET n = excluded.n, label = excluded.label",
					[]any{key, rng.Intn(1e6), label})
			}
			if err != nil {
				return err
			}
		}
		return nil
	}
	writer := session()
	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		rng := rand.New(rand.NewSource(3))
		for round := 0; ; round++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			err := writer.Begin(context.Background(), TxOptions{})
			if err == nil {
				err = writes(writer, rng, 8)
			}
			if err == nil && round%3 == 0 {
				err = writer.Rollback(context.Background())
			} else if err == nil {
				err = writer.Commit(context.Background())
			}
			if err != nil && !errors.Is(err, ErrTransactionConflict) {
				done <- err
				return
			}
		}
	}()
	finished := false
	finish := func() {
		if !finished {
			finished = true
			close(stop)
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	}
	defer finish()

	reads := []struct {
		sql     string
		args    []any
		columns bool // a plain projection of stored rows
	}{
		{"SELECT id, n, label, doc FROM docs", nil, true},
		{"SELECT * FROM docs", nil, true},
		{"SELECT label, doc->'a' FROM docs LIMIT 333", nil, true},
		{"SELECT id, label FROM docs WHERE id > ? AND id <= ?", []any{"k00100", "k01301"}, true},
		{"SELECT id, n FROM docs WHERE id >= ? ORDER BY id LIMIT 77", []any{"k00501"}, true},
		{"SELECT id FROM docs WHERE id > ? AND id < ?", []any{"k00100", "k00100"}, false},
		{"SELECT id, n FROM docs WHERE id = ?", []any{"k00200"}, false},
		{"SELECT id FROM docs WHERE n > ?", []any{600}, false},
		{"SELECT id, n + 1 FROM docs", nil, false},
		{"SELECT id, n FROM docs ORDER BY n, id LIMIT 50", nil, false},
		{"SELECT label, COUNT(*) FROM docs GROUP BY label ORDER BY label", nil, false},
	}
	reader := session()
	rng := rand.New(rand.NewSource(5))
	seen := map[string]bool{}
	for round := range 6 {
		if err := reader.Begin(ctx, TxOptions{Isolation: IsolationSnapshot}); err != nil {
			t.Fatal(err)
		}
		check := func(pending bool) (all []string) {
			t.Helper()
			for i, read := range reads {
				p, err := reader.Prepare(ctx, read.sql)
				if err != nil {
					t.Fatal(read.sql, err)
				}
				rows, streamed := readBothWays(t, p, read.args...)
				if streamed && (pending || !read.columns) {
					t.Fatalf("%s: streamed columns (pending writes %v)", read.sql, pending)
				}
				if streamed {
					seen[read.sql] = true
				}
				if i == 0 {
					all = rows
				}
				if err := p.Close(); err != nil {
					t.Fatal(err)
				}
			}
			return all
		}
		before := check(false)
		if err := testRuntimeExec(reader, "SAVEPOINT s", nil); err != nil {
			t.Fatal(err)
		}
		own := fmt.Sprintf("k0%d-own", round)
		if err := testRuntimeExec(reader, "INSERT INTO docs (id, n) VALUES (?, 7)", []any{own}); err != nil {
			t.Fatal(err)
		}
		if err := writes(reader, rng, 5); err != nil {
			if !errors.Is(err, ErrTransactionConflict) {
				t.Fatal(err)
			}
			// Concurrent writer committed a row update inside the snapshot; roll
			// back cleanly and verify the snapshot still matches before().
			if rerr := reader.Rollback(ctx); rerr != nil {
				t.Fatal(rerr)
			}
			continue
		}
		if !strings.Contains(strings.Join(check(true), "\n"), own) {
			t.Fatal("the transaction does not see its own insert")
		}
		if err := testRuntimeExec(reader, "ROLLBACK TO SAVEPOINT s", nil); err != nil {
			t.Fatal(err)
		}
		if after := check(false); strings.Join(after, "\n") != strings.Join(before, "\n") {
			t.Fatal("the snapshot changed")
		}
		if err := reader.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, read := range reads {
		if read.columns && !seen[read.sql] {
			t.Errorf("%s never streamed columns", read.sql)
		}
	}
	finish()
}

// TestQueryColumnsKeepsOwnedRows reads a replica that still stores rows of a
// range it gave away: only owned rows may leave it.
func TestQueryColumnsKeepsOwnedRows(t *testing.T) {
	for _, sql := range []string{"SELECT id, target_id FROM docs", "SELECT id FROM docs WHERE id >= 0 AND id < 256"} {
		p, owned := partialCursorInput(t, sql)
		if rows, streamed := readBothWays(t, p); streamed || len(rows) != owned {
			t.Fatalf("%s: streamed %v, %d rows, owns %d", sql, streamed, len(rows), owned)
		}
	}
}

// TestQueryColumnsErrors leaves the session usable after a read that failed
// with rows already delivered.
func TestQueryColumnsErrors(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "errors.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := db.NewSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := testRuntimeExec(s, "CREATE TABLE docs (id INTEGER PRIMARY KEY)", nil); err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		if err := testRuntimeExec(s, "INSERT INTO docs (id) VALUES (?)", []any{i}); err != nil {
			t.Fatal(err)
		}
	}
	p, err := s.Prepare(t.Context(), "SELECT id FROM docs")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	inTx := func(read func()) {
		t.Helper()
		if err := s.Begin(t.Context(), TxOptions{}); err != nil {
			t.Fatal(err)
		}
		read()
		if err := s.Rollback(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var cursor Cursor
	for _, bound := range []struct {
		rows  int
		bytes int64
	}{{rows: 99}, {bytes: 2000}} {
		options := s.conn.exec.Options
		s.conn.exec.Options.ResultRows, s.conn.exec.Options.ResultBytes = bound.rows, bound.bytes
		var columnErr, cellErr error
		inTx(func() {
			_, columnErr = p.QueryColumnsInto(t.Context(), nil, &recordingColumnSink{}, &cursor)
		})
		inTx(func() { cellErr = p.QueryInto(t.Context(), nil, &cursor) })
		s.conn.exec.Options = options
		if !errors.Is(columnErr, query.ErrResultBudget) || !errors.Is(cellErr, query.ErrResultBudget) {
			t.Fatalf("columns: %v; cursor: %v", columnErr, cellErr)
		}
	}
	if s.conn.columns != nil {
		t.Fatal("the sink outlived its read")
	}
	inTx(func() {
		if rows, streamed := readBothWays(t, p); !streamed || len(rows) != 100 {
			t.Fatal(streamed, len(rows))
		}
	})
}
