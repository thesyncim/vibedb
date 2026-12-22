package driver

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// openAccess opens a file transaction over table t with rows a and b and
// hands its adapter to fn.
func openAccess(t *testing.T, fn func(*txAccess, *txTableAccess)) {
	t.Helper()
	ctx := t.Context()
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "access.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	one, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close()
	for _, text := range []string{
		`CREATE TABLE t (id TEXT PRIMARY KEY, v INTEGER)`,
		`INSERT INTO t (id, v) VALUES ('a', 1), ('b', 2)`,
	} {
		if _, err := one.ExecContext(ctx, text); err != nil {
			t.Fatalf("%s: %v", text, err)
		}
	}
	txn, err := one.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer txn.Rollback()
	if _, err := txn.ExecContext(ctx, `INSERT INTO t (id, v) VALUES ('early', 0)`); err != nil {
		t.Fatal(err)
	}
	if err := one.Raw(func(raw any) error {
		access := (*txAccess)(raw.(*conn).tx)
		w, err := access.table("t")
		if err != nil {
			return err
		}
		fn(access, w)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func accessKey(t *testing.T, w *txTableAccess, id string) []byte {
	t.Helper()
	key, err := txTableDocumentKey(w.state, accessDoc(id), w.state.limits.MaxKeyBytes)
	if err != nil {
		t.Fatal(err)
	}
	return []byte(key)
}

func accessDoc(id string) []byte { return fmt.Appendf(nil, `{"id":%q}`, id) }

func requireTxSpill(t *testing.T) {
	t.Helper()
	if !txSpillSupported {
		t.Skip("transaction spill is not supported on this platform")
	}
}

func TestFileTransactionAccess(t *testing.T) {
	for _, spilled := range []bool{false, true} {
		t.Run(fmt.Sprintf("spilled=%v", spilled), func(t *testing.T) {
			if spilled {
				requireTxSpill(t)
			}
			openAccess(t, func(access *txAccess, w *txTableAccess) {
				ctx := context.Background()
				if spilled {
					if err := w.t.spillWrites(w.state); err != nil {
						t.Fatal(err)
					}
				}
				key := func(id string) []byte { return accessKey(t, w, id) }
				exists := func(id string) bool {
					t.Helper()
					var rows tableaccess.RowBatch
					var found [1]bool
					if err := w.Get(ctx, [][]byte{key(id)}, &rows, found[:]); err != nil {
						t.Fatal(err)
					}
					return found[0]
				}
				touched := func(since tableaccess.Mark, id string) bool {
					t.Helper()
					var out [1]bool
					if err := w.Touched(ctx, since, [][]byte{key(id)}, out[:]); err != nil {
						t.Fatal(err)
					}
					return out[0]
				}
				depth := len(access.savepoints)
				mark, err := access.Mark(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if touched(mark, "early") || !touched(tableaccess.Mark{}, "early") || touched(mark, "a") {
					t.Fatal("wrong rows touched before the statement writes")
				}
				for range 2 {
					var c tableaccess.Changes
					c.Update(key("a"), accessDoc("a"), key("moved"), accessDoc("moved"))
					c.Insert(key("a"), accessDoc("a"))
					c.Delete(key("early"), accessDoc("early"))
					c.Update(key("b"), accessDoc("b"), key("b"), accessDoc("b"))
					c.Insert(key("new"), accessDoc("new"))
					if n, err := w.Apply(ctx, &c); err != nil || n != 5 {
						t.Fatalf("applied %d: %v", n, err)
					}
					for id, want := range map[string]bool{"a": true, "moved": true, "early": false, "b": true, "new": true} {
						if exists(id) != want || !touched(mark, id) {
							t.Fatalf("%s: exists %v, touched %v", id, exists(id), touched(mark, id))
						}
					}
					c.Reset()
					c.Insert(key("other"), accessDoc("other"))
					c.Insert(key("b"), accessDoc("b"))
					if n, err := w.Apply(ctx, &c); !errors.Is(err, ErrDuplicatePrimaryKey) || n != 1 || exists("other") {
						t.Fatalf("a stored key: applied %d: %v", n, err)
					}
					if err := access.RollbackTo(ctx, mark); err != nil {
						t.Fatal(err)
					}
					for id, want := range map[string]bool{"a": true, "moved": false, "early": true, "b": true, "new": false} {
						if exists(id) != want || touched(mark, id) {
							t.Fatalf("%s after rollback: exists %v, touched %v", id, exists(id), touched(mark, id))
						}
					}
				}
				if err := access.Release(ctx, mark); err != nil || len(access.savepoints) != depth {
					t.Fatalf("release leaves %d marks, want %d: %v", len(access.savepoints), depth, err)
				}
			})
		})
	}
}

// TestInsertStatementUndo checks on every local engine that a failed INSERT
// leaves nothing behind, also when earlier batches were written, and leaks no
// savepoint.
func TestInsertStatementUndo(t *testing.T) {
	for _, engine := range []struct {
		name, dsn string
		tx        bool
		rows      int // the largest statement
	}{
		{"file transaction", "file", true, 600},
		{"file", "file", false, 40},
		{"memory transaction", ":memory:", true, 600},
		{"memory", ":memory:", false, 600},
	} {
		t.Run(engine.name, func(t *testing.T) {
			dsn := engine.dsn
			if dsn == "file" {
				dsn = filepath.Join(t.TempDir(), "undo.vdb")
			}
			db, err := sql.Open("vibedb", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, text := range []string{
				`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER CHECK (v < 1000), p INTEGER REFERENCES t(id), u INTEGER UNIQUE)`,
				`INSERT INTO t (id, v) VALUES (7, 7)`,
				`CREATE TABLE plain (id INTEGER PRIMARY KEY, v INTEGER CHECK (v < 1000))`,
				`INSERT INTO plain (id, v) VALUES (7, 7), (8, 8)`,
			} {
				if _, err := db.Exec(text); err != nil {
					t.Fatalf("%s: %v", text, err)
				}
			}
			var run interface {
				Exec(string, ...any) (sql.Result, error)
				QueryRow(string, ...any) *sql.Row
			} = db
			if engine.tx {
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				run = tx
			}
			count := func(table string) (n, sum int) {
				t.Helper()
				if err := run.QueryRow(`SELECT count(*), sum(v) FROM `+table).Scan(&n, &sum); err != nil {
					t.Fatal(err)
				}
				return n, sum
			}
			rows := func(n int, last string) string {
				text := `INSERT INTO t (id, v, p, u) VALUES `
				for i := range n {
					text += fmt.Sprintf(`(%d, 1, NULL, NULL), `, 1000+i)
				}
				return text + last
			}
			for i := range 3 * maxSavepointFrames {
				n := 3
				if i < 8 {
					n = engine.rows
				}
				text := []string{
					rows(n, `(7, 1, NULL, NULL)`),
					rows(n, `(1, 1000, NULL, NULL)`),
					rows(n, `(1, 1, 99, NULL)`),
					rows(n, `(1, 1, NULL, 5), (2, 1, NULL, 5)`),
				}[i%4]
				if _, err := run.Exec(text); err == nil {
					t.Fatalf("statement %d succeeded", i)
				}
				if n, sum := count("t"); n != 1 || sum != 7 {
					t.Fatalf("%d rows, sum %d after failed statement %d", n, sum, i)
				}
			}
			// One batch and no steps after it: the statement takes no mark.
			for _, last := range []string{`(7, 1)`, `(9, 1)`, `(NULL, 1)`, `(1, 1000)`} {
				if _, err := run.Exec(`INSERT INTO plain (id, v) VALUES (9, 9), (10, 10), ` + last); err == nil {
					t.Fatalf("a row %s was stored", last)
				}
				if n, sum := count("plain"); n != 2 || sum != 15 {
					t.Fatalf("%d rows, sum %d after a row %s failed", n, sum, last)
				}
			}
			// RETURNING keeps a memory table of plain columns off its own path.
			var id int
			if err := run.QueryRow(`INSERT INTO plain (id, v) VALUES (9, 9), (7, 1) RETURNING id`).Scan(&id); err == nil {
				t.Fatal("a duplicate key was stored")
			}
			if n, sum := count("plain"); n != 2 || sum != 15 {
				t.Fatalf("%d rows, sum %d after a failed INSERT into plain", n, sum)
			}
			if err := run.QueryRow(`INSERT INTO plain (id, v) VALUES (9, 9) RETURNING id`).Scan(&id); err != nil || id != 9 {
				t.Fatalf("returned %d: %v", id, err)
			}
			// A row may refer to one that comes later in the same statement.
			if _, err := run.Exec(rows(engine.rows, `(1, 1, 2, 5), (2, 1, 1, 6)`)); err != nil {
				t.Fatal(err)
			}
			if n, _ := count("t"); n != engine.rows+3 {
				t.Fatalf("%d rows, want %d", n, engine.rows+3)
			}
			if tx, ok := run.(*sql.Tx); ok {
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func scanRowsSorted(t testing.TB, r tableaccess.Reader, span tableaccess.Span, push *tableaccess.Pushdown, batchRows int) []string {
	t.Helper()
	var got []string
	var kept tableaccess.RowBatch
	if err := r.Scan(context.Background(), span, push, batchRows, func(b *tableaccess.RowBatch) error {
		if b.Len() == 0 {
			t.Fatal("empty batch delivered")
		}
		if batchRows > 0 && b.Len() > batchRows {
			t.Fatalf("batch of %d rows exceeds limit %d", b.Len(), batchRows)
		}
		b.Take(&kept)
		for i := range kept.Len() {
			got = append(got, fmt.Sprintf("%s=%s", kept.Key(i), kept.Doc(i)))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	return got
}

func TestTxTableAccessScan(t *testing.T) {
	push, err := tableaccess.NewPushdown([]string{"v"}, []tableaccess.Term{
		{Column: 0, Op: tableaccess.OpGE, Kind: tableaccess.LitNumber, Lit: []byte("10")},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, spilled := range []bool{false, true} {
		t.Run(fmt.Sprintf("spilled=%v", spilled), func(t *testing.T) {
			if spilled {
				requireTxSpill(t)
			}
			openAccess(t, func(access *txAccess, w *txTableAccess) {
				ctx := context.Background()
				if spilled {
					if err := w.t.spillWrites(w.state); err != nil {
						t.Fatal(err)
					}
				}
				key := func(id string) []byte { return accessKey(t, w, id) }
				doc := func(id string, v int) []byte { return fmt.Appendf(nil, `{"id":%q,"v":%d}`, id, v) }
				row := func(id string, v int) string { return fmt.Sprintf("%s=%s", key(id), doc(id, v)) }

				// Pre-scan state:
				// base has a=1, b=2; tx already inserted early=0.
				// Stage update(a=10), delete(b), insert(c=20), delete+reinsert(d=30).
				var c tableaccess.Changes
				c.Update(key("a"), doc("a", 1), key("a"), doc("a", 10))
				c.Delete(key("b"), doc("b", 2))
				c.Insert(key("c"), doc("c", 20))
				c.Insert(key("d"), doc("d", 5))
				if _, err := w.Apply(ctx, &c); err != nil {
					t.Fatal(err)
				}
				c.Reset()
				c.Delete(key("d"), doc("d", 5))
				if _, err := w.Apply(ctx, &c); err != nil {
					t.Fatal(err)
				}
				c.Reset()
				c.Insert(key("d"), doc("d", 30))
				if _, err := w.Apply(ctx, &c); err != nil {
					t.Fatal(err)
				}

				wantAll := []string{row("a", 10), row("c", 20), row("d", 30), row("early", 0)}
				slices.Sort(wantAll)
				for _, batchRows := range []int{0, 1, 2, 7} {
					got := scanRowsSorted(t, w, tableaccess.Span{}, nil, batchRows)
					if !slices.Equal(got, wantAll) {
						t.Fatalf("batchRows=%d: got %v, want %v", batchRows, got, wantAll)
					}
				}

				// Span and pushdown.
				wantSpan := []string{row("c", 20)}
				gotSpan := scanRowsSorted(t, w, tableaccess.Span{Lower: key("c"), Upper: key("d")}, nil, 2)
				if !slices.Equal(gotSpan, wantSpan) {
					t.Fatalf("span: got %v, want %v", gotSpan, wantSpan)
				}
				wantPush := []string{row("a", 10), row("c", 20), row("d", 30)}
				slices.Sort(wantPush)
				gotPush := scanRowsSorted(t, w, tableaccess.Span{}, push, 1)
				if !slices.Equal(gotPush, wantPush) {
					t.Fatalf("push: got %v, want %v", gotPush, wantPush)
				}

				// ErrStop ends early in both base and staged sections.
				for stopAt := 1; stopAt <= len(wantAll); stopAt++ {
					seen := 0
					if err := w.Scan(ctx, tableaccess.Span{}, nil, 1, func(b *tableaccess.RowBatch) error {
						seen += b.Len()
						if seen == stopAt {
							return tableaccess.ErrStop
						}
						return nil
					}); err != nil || seen != stopAt {
						t.Fatalf("stopAt=%d: seen=%d err=%v", stopAt, seen, err)
					}
				}

				// Cancelled context.
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				if err := w.Scan(cancelled, tableaccess.Span{}, nil, 1, func(*tableaccess.RowBatch) error {
					t.Fatal("sink called on cancelled context")
					return nil
				}); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled: got %v, want context.Canceled", err)
				}

				// Read-your-own-writes isolation: mutate every scanned row and insert a new one
				// inside the sink, while an outer savepoint mark is active.
				outer, err := access.Mark(ctx)
				if err != nil {
					t.Fatal(err)
				}
				depth := len(access.savepoints)
				var visited []string
				var kept tableaccess.RowBatch
				if err := w.Scan(ctx, tableaccess.Span{}, nil, 1, func(b *tableaccess.RowBatch) error {
					b.Take(&kept)
					for i := range kept.Len() {
						k, d := kept.Key(i), kept.Doc(i)
						visited = append(visited, fmt.Sprintf("%s=%s", k, d))
						var mut tableaccess.Changes
						mut.Update(k, d, append([]byte("moved-"), k...), doc("moved", 999))
						mut.Delete(append([]byte("moved-"), k...), doc("moved", 999))
						mut.Insert(append([]byte("ins-"), k...), doc("ins", 777))
						// Overwrite with a new doc directly on the scanned key.
						var ow tableaccess.Changes
						ow.Update(k, d, k, doc("overwrite", 888))
						if _, err := w.Apply(ctx, &ow); err != nil {
							return err
						}
						mut.Reset()
						mut.Insert(append([]byte("new-"), k...), doc("new", 555))
						if _, err := w.Apply(ctx, &mut); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if len(access.savepoints) != depth {
					t.Fatalf("scan leaked savepoints: got %d, want %d", len(access.savepoints), depth)
				}
				slices.Sort(visited)
				if !slices.Equal(visited, wantAll) {
					t.Fatalf("mid-scan mutation leaked:\ngot  %v\nwant %v", visited, wantAll)
				}
				// Rollback to outer mark restores exact pre-scan rows.
				if err := access.RollbackTo(ctx, outer); err != nil {
					t.Fatal(err)
				}
				gotAfter := scanRowsSorted(t, w, tableaccess.Span{}, nil, 2)
				if !slices.Equal(gotAfter, wantAll) {
					t.Fatalf("after rollback: got %v, want %v", gotAfter, wantAll)
				}
				if err := access.Release(ctx, outer); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestTxTableAccessScanAllocs(t *testing.T) {
	push, err := tableaccess.NewPushdown([]string{"v"}, []tableaccess.Term{
		{Column: 0, Op: tableaccess.OpGE, Kind: tableaccess.LitNumber, Lit: []byte("0")},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	openAccess(t, func(_ *txAccess, w *txTableAccess) {
		ctx := context.Background()
		var kept tableaccess.RowBatch
		sink := func(b *tableaccess.RowBatch) error { b.Take(&kept); return nil }
		for _, tc := range []struct {
			name string
			push *tableaccess.Pushdown
		}{{"plain", nil}, {"push", push}} {
			t.Run("staged-"+tc.name, func(t *testing.T) {
				run := func() {
					if err := w.Scan(ctx, tableaccess.Span{}, tc.push, 0, sink); err != nil {
						t.Fatal(err)
					}
				}
				for range 4 {
					run()
				}
				if allocs := testing.AllocsPerRun(20, run); allocs != 0 {
					t.Fatalf("staged %s: %.1f allocs/scan, want 0", tc.name, allocs)
				}
			})
		}
		// Clean table fast path (0 staged writes).
		w.state.writes.clear()
		for _, tc := range []struct {
			name string
			push *tableaccess.Pushdown
		}{{"plain", nil}, {"push", push}} {
			t.Run("clean-"+tc.name, func(t *testing.T) {
				run := func() {
					if err := w.Scan(ctx, tableaccess.Span{}, tc.push, 0, sink); err != nil {
						t.Fatal(err)
					}
				}
				for range 4 {
					run()
				}
				if allocs := testing.AllocsPerRun(20, run); allocs != 0 {
					t.Fatalf("clean %s: %.1f allocs/scan, want 0", tc.name, allocs)
				}
			})
		}
	})
}

func TestTxTableAccessScanEmptyTable(t *testing.T) {
	ctx := t.Context()
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "empty.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	one, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close()
	if _, err := one.ExecContext(ctx, `CREATE TABLE t (id TEXT PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatal(err)
	}
	txn, err := one.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer txn.Rollback()
	if _, err := txn.ExecContext(ctx, `INSERT INTO t (id, v) VALUES ('a', 1), ('b', 2)`); err != nil {
		t.Fatal(err)
	}
	if err := one.Raw(func(raw any) error {
		access := (*txAccess)(raw.(*conn).tx)
		w, err := access.table("t")
		if err != nil {
			return err
		}
		got := scanRowsSorted(t, w, tableaccess.Span{}, nil, 1)
		if len(got) != 2 {
			t.Fatalf("got %d rows, want 2: %v", len(got), got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func openMemoryAccess(t testing.TB, ddl string, inserts []string, fn func(*memoryAccess)) {
	t.Helper()
	ctx := context.Background()
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	one, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close()
	if _, err := one.ExecContext(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	for _, q := range inserts {
		if _, err := one.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := one.Raw(func(raw any) error {
		c := raw.(*conn)
		table := c.temps.tables["t"]
		if table == nil {
			t.Fatal("missing memory table t")
		}
		a := &memoryAccess{c: c, table: table}
		fn(a)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryAccessScanAndCursor(t *testing.T) {
	push, err := tableaccess.NewPushdown([]string{"v"}, []tableaccess.Term{
		{Column: 0, Op: tableaccess.OpGE, Kind: tableaccess.LitNumber, Lit: []byte("2")},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		ddl     string
		inserts []string
	}{
		{
			name: "columnar",
			ddl:  `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`,
			inserts: []string{
				`INSERT INTO t (id, v) VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)`,
			},
		},
		{
			name: "rowdir",
			ddl:  `CREATE TABLE t (id TEXT PRIMARY KEY, v INTEGER)`,
			inserts: []string{
				`INSERT INTO t (id, v) VALUES ('a', 1), ('b', 2), ('c', 3), ('d', 4), ('e', 5)`,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			openMemoryAccess(t, tc.ddl, tc.inserts, func(a *memoryAccess) {
				ctx := context.Background()
				wantAll := scanRowsSorted(t, a, tableaccess.Span{}, nil, 0)
				if len(wantAll) != 5 {
					t.Fatalf("got %d rows, want 5", len(wantAll))
				}
				for _, bs := range []int{1, 2, 3, 10} {
					got := scanRowsSorted(t, a, tableaccess.Span{}, nil, bs)
					if !slices.Equal(got, wantAll) {
						t.Fatalf("batchRows=%d: got %v, want %v", bs, got, wantAll)
					}
				}
				gotPush := scanRowsSorted(t, a, tableaccess.Span{}, push, 2)
				if len(gotPush) != 4 {
					t.Fatalf("push: got %d rows, want 4: %v", len(gotPush), gotPush)
				}

				// Pause/resume cursor with mid-scan Apply and Rewind.
				cur, err := a.OpenScan(tableaccess.Span{}, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer cur.Close()
				var first, rest, rewound []string
				var kept tableaccess.RowBatch
				// Read first 2 rows, pausing with ErrStop on row 2.
				more, err := cur.Next(ctx, 2, func(b *tableaccess.RowBatch) error {
					b.Take(&kept)
					for i := range kept.Len() {
						first = append(first, fmt.Sprintf("%s=%s", kept.Key(i), kept.Doc(i)))
					}
					return tableaccess.ErrStop
				})
				if err != nil || !more || len(first) != 2 {
					t.Fatalf("first pause: more=%v len=%d err=%v", more, len(first), err)
				}
				// Mutate live table while cursor is paused.
				var c tableaccess.Changes
				k0, _, _ := bytes.Cut([]byte(first[0]), []byte("="))
				c.Update(k0, nil, k0, []byte(`{"id":999,"v":999}`))
				if tc.name == "columnar" {
					c.Insert([]byte("\x2a\x00\x00\x00\x00\x00\x00\x00\x64"), []byte(`{"id":100,"v":100}`))
				} else {
					c.Insert([]byte("z-new"), []byte(`{"id":"z","v":100}`))
				}
				if _, err := a.Apply(ctx, &c); err != nil {
					t.Fatal(err)
				}
				// Resume: must finish with pre-mutation rows.
				for {
					m, err := cur.Next(ctx, 2, func(b *tableaccess.RowBatch) error {
						b.Take(&kept)
						for i := range kept.Len() {
							rest = append(rest, fmt.Sprintf("%s=%s", kept.Key(i), kept.Doc(i)))
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}
					if !m {
						break
					}
				}
				gotCombined := append(slices.Clone(first), rest...)
				if !slices.Equal(gotCombined, wantAll) {
					t.Fatalf("paused+mutated:\ngot  %v\nwant %v", gotCombined, wantAll)
				}
				// Rewind repeats exact same rows in exact same order.
				if !cur.Rewind() {
					t.Fatal("Rewind returned false")
				}
				for {
					m, err := cur.Next(ctx, 3, func(b *tableaccess.RowBatch) error {
						b.Take(&kept)
						for i := range kept.Len() {
							rewound = append(rewound, fmt.Sprintf("%s=%s", kept.Key(i), kept.Doc(i)))
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}
					if !m {
						break
					}
				}
				if !slices.Equal(rewound, gotCombined) {
					t.Fatalf("rewound:\ngot  %v\nwant %v", rewound, gotCombined)
				}
				cur.Close()

				// A new cursor opened after Close sees the new write.
				afterClose := scanRowsSorted(t, a, tableaccess.Span{}, nil, 0)
				if len(afterClose) != 6 {
					t.Fatalf("after close: got %d rows, want 6", len(afterClose))
				}

				// Cancelled context.
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				if err := a.Scan(cancelled, tableaccess.Span{}, nil, 1, func(*tableaccess.RowBatch) error {
					t.Fatal("sink called on cancelled context")
					return nil
				}); !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled: got %v, want context.Canceled", err)
				}
			})
		})
	}
}

func TestMemoryAccessScanAllocs(t *testing.T) {
	push, err := tableaccess.NewPushdown([]string{"v"}, []tableaccess.Term{
		{Column: 0, Op: tableaccess.OpGE, Kind: tableaccess.LitNumber, Lit: []byte("0")},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		ddl     string
		inserts []string
	}{
		{"columnar", `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`, []string{`INSERT INTO t (id, v) VALUES (1, 1), (2, 2), (3, 3), (4, 4)`}},
		{"rowdir", `CREATE TABLE t (id TEXT PRIMARY KEY, v INTEGER)`, []string{`INSERT INTO t (id, v) VALUES ('a', 1), ('b', 2), ('c', 3), ('d', 4)`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			openMemoryAccess(t, tc.ddl, tc.inserts, func(a *memoryAccess) {
				ctx := context.Background()
				var kept tableaccess.RowBatch
				sink := func(b *tableaccess.RowBatch) error { b.Take(&kept); return nil }
				for _, ptc := range []struct {
					name string
					push *tableaccess.Pushdown
				}{{"plain", nil}, {"push", push}} {
					t.Run(ptc.name, func(t *testing.T) {
						run := func() {
							if err := a.Scan(ctx, tableaccess.Span{}, ptc.push, 0, sink); err != nil {
								t.Fatal(err)
							}
						}
						for range 4 {
							run()
						}
						if allocs := testing.AllocsPerRun(20, run); allocs != 0 {
							t.Fatalf("%s/%s: %.1f allocs/scan, want 0", tc.name, ptc.name, allocs)
						}
					})
				}
			})
		})
	}
}

func BenchmarkTxTableAccessScan(b *testing.B) {
	for _, rows := range []int{32, 4096} {
		for _, staged := range []bool{false, true} {
			name := fmt.Sprintf("rows=%d/staged=%v", rows, staged)
			b.Run(name, func(b *testing.B) {
				ctx := context.Background()
				db, err := sql.Open("vibedb", filepath.Join(b.TempDir(), "bench.vdb"))
				if err != nil {
					b.Fatal(err)
				}
				defer db.Close()
				one, err := db.Conn(ctx)
				if err != nil {
					b.Fatal(err)
				}
				defer one.Close()
				if _, err := one.ExecContext(ctx, `CREATE TABLE t (id TEXT PRIMARY KEY, v INTEGER)`); err != nil {
					b.Fatal(err)
				}
				tx, err := one.BeginTx(ctx, nil)
				if err != nil {
					b.Fatal(err)
				}
				for i := range rows {
					if _, err := tx.ExecContext(ctx, `INSERT INTO t (id, v) VALUES (?, ?)`, fmt.Sprintf("k%05d", i), i); err != nil {
						b.Fatal(err)
					}
				}
				if err := tx.Commit(); err != nil {
					b.Fatal(err)
				}
				txn, err := one.BeginTx(ctx, nil)
				if err != nil {
					b.Fatal(err)
				}
				defer txn.Rollback()
				if staged {
					for i := range max(1, rows/8) {
						if _, err := txn.ExecContext(ctx, `INSERT INTO t (id, v) VALUES (?, ?)`, fmt.Sprintf("s%05d", i), i); err != nil {
							b.Fatal(err)
						}
					}
				} else {
					var n int
					if err := txn.QueryRowContext(ctx, `SELECT count(*) FROM t`).Scan(&n); err != nil {
						b.Fatal(err)
					}
				}
				var kept tableaccess.RowBatch
				sink := func(rb *tableaccess.RowBatch) error { rb.Take(&kept); return nil }
				if err := one.Raw(func(raw any) error {
					access := (*txAccess)(raw.(*conn).tx)
					w, err := access.table("t")
					if err != nil {
						return err
					}
					for range 4 {
						if err := w.Scan(ctx, tableaccess.Span{}, nil, 0, sink); err != nil {
							return err
						}
					}
					b.ReportAllocs()
					b.ResetTimer()
					for b.Loop() {
						if err := w.Scan(ctx, tableaccess.Span{}, nil, 0, sink); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			})
		}
	}
}

func BenchmarkMemoryAccessScan(b *testing.B) {
	for _, rows := range []int{32, 4096} {
		for _, kind := range []string{"columnar", "rowdir"} {
			b.Run(fmt.Sprintf("rows=%d/%s", rows, kind), func(b *testing.B) {
				ddl := `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`
				if kind == "rowdir" {
					ddl = `CREATE TABLE t (id TEXT PRIMARY KEY, v INTEGER)`
				}
				ctx := context.Background()
				db, err := sql.Open("vibedb", ":memory:")
				if err != nil {
					b.Fatal(err)
				}
				defer db.Close()
				one, err := db.Conn(ctx)
				if err != nil {
					b.Fatal(err)
				}
				defer one.Close()
				if _, err := one.ExecContext(ctx, ddl); err != nil {
					b.Fatal(err)
				}
				tx, err := one.BeginTx(ctx, nil)
				if err != nil {
					b.Fatal(err)
				}
				for i := range rows {
					if kind == "rowdir" {
						if _, err := tx.ExecContext(ctx, `INSERT INTO t (id, v) VALUES (?, ?)`, fmt.Sprintf("k%05d", i), i); err != nil {
							b.Fatal(err)
						}
					} else {
						if _, err := tx.ExecContext(ctx, `INSERT INTO t (id, v) VALUES (?, ?)`, i, i); err != nil {
							b.Fatal(err)
						}
					}
				}
				if err := tx.Commit(); err != nil {
					b.Fatal(err)
				}
				var kept tableaccess.RowBatch
				sink := func(rb *tableaccess.RowBatch) error { rb.Take(&kept); return nil }
				if err := one.Raw(func(raw any) error {
					c := raw.(*conn)
					a := &memoryAccess{c: c, table: c.temps.tables["t"]}
					for range 4 {
						if err := a.Scan(ctx, tableaccess.Span{}, nil, 0, sink); err != nil {
							return err
						}
					}
					b.ReportAllocs()
					b.ResetTimer()
					for b.Loop() {
						if err := a.Scan(ctx, tableaccess.Span{}, nil, 0, sink); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			})
		}
	}
}
