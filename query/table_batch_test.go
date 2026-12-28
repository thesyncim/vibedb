package query

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

var tableBatchColumns = map[string][]string{
	"orders":    {"amount", "customer", "id", "meta", "note"},
	"customers": {"id", "name", "region"},
	"regions":   {"code", "title"},
	"empty":     {"id"},
}

var tableBatchRows = map[string][][]string{
	"orders": {
		{`10`, `1`, `1`, `{"tags":["a","b"],"k":{"n":7}}`, `"plain"`},
		{`2.50`, `2`, `2`, `{"tags":[]}`, `"quo\"te \u00e9"`},
		{`-3`, `1`, `3`, `null`, `null`},
		{`9223372036854775807`, `9`, `4`, `[1,2]`, `"é"`},
		{`1.0`, `null`, `5`, `{"k":{"n":null}}`, `""`},
		{`7`, `1.0`, `6`, `{"k":{"n":8}}`, `"plain"`},
	},
	"customers": {
		{`1`, `"Ann"`, `"n"`},
		{`2`, `"B\nob"`, `"s"`},
		{`3`, `null`, `null`},
	},
	"regions": {{`"n"`, `"North"`}, {`"s"`, `"South"`}},
	"empty":   nil,
}

// tableBatchSources returns the rows as columns, in batches of at most size
// rows, and as stored documents.
func tableBatchSources(t *testing.T, size int, driving string) (batches, documents Source) {
	t.Helper()
	var all []TableBatch
	var named []NamedSnapshot
	for _, table := range []string{"orders", "customers", "regions", "empty"} {
		names, rows := tableBatchColumns[table], tableBatchRows[table]
		stored := new(store.Table)
		for i, row := range rows {
			members := make([]string, len(names))
			for c, name := range names {
				members[c] = fmt.Sprintf("%q:%s", name, row[c])
			}
			if _, err := stored.Put(fmt.Appendf(nil, "%04d", i), []byte("{"+strings.Join(members, ",")+"}")); err != nil {
				t.Fatal(err)
			}
		}
		snapshot, err := stored.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		named = append(named, NamedSnapshot{Name: table, Snapshot: snapshot})
		for part := range slices.Chunk(rows, size) {
			batch := TableBatch{Table: table, Rows: len(part), Columns: make([][]Cell, len(names))}
			for c := range names {
				for _, row := range part {
					cell, err := ParseJSONCell([]byte(row[c]))
					if err != nil {
						t.Fatal(err)
					}
					if v, ok := cell.Int64(); ok && !strings.Contains(row[c], ".") {
						cell = Int64Cell(v) // as the wire returns integers
					}
					batch.Columns[c] = append(batch.Columns[c], cell)
				}
			}
			all = append(all, batch)
		}
	}
	return FromTableBatches(all), FromNamedSnapshots(named, driving)
}

func tableBatchResult(t *testing.T, s *Statement, src Source, args []any) string {
	t.Helper()
	var exec Exec
	defer exec.Release()
	cursor, err := s.RunInto(&exec, src, args)
	if err != nil {
		return "error: " + err.Error()
	}
	return s.tableBatchText(&cursor)
}

func (s *Statement) tableBatchText(cursor *Cursor) string {
	var out strings.Builder
	for cursor.Next() {
		for c := range s.Columns() {
			out.WriteString(cursor.Cell(c).String() + "|")
		}
		out.WriteByte('\n')
	}
	return out.String()
}

func BenchmarkPrepareTableBatchJoin(b *testing.B) {
	const sql = `SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id`
	tree, err := sqlast.Parse(sql)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		s, err := PrepareTableBatchJoin(sql, tree, nil, tableBatchColumns)
		if err != nil {
			b.Fatal(err)
		}
		if !s.ReadsTableBatches() {
			b.Fatal("the join does not read batches")
		}
		s.Release()
	}
}

func TestTableBatchJoinSchemas(t *testing.T) {
	const sql = `SELECT a.id FROM a CROSS JOIN b ORDER BY a.id`
	for _, extra := range []int{0, 20} {
		columns := map[string][]string{"a": {"id"}, "b": nil}
		for i := range extra {
			columns["unused"+strconv.Itoa(i)] = []string{"id"}
		}
		prepare := func() *Statement {
			t.Helper()
			tree, err := sqlast.Parse(sql)
			if err != nil {
				t.Fatal(err)
			}
			s, err := PrepareTableBatchJoin(sql, tree, nil, columns)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Release)
			return s
		}

		s := prepare()
		if !s.ReadsTableBatches() {
			t.Fatalf("catalog size %d missed a table with no projected fields", len(columns))
		}
		src := FromTableBatches([]TableBatch{int64Batch("a", 9, 3), {Table: "b", Rows: 2}})
		if got, want := tableBatchResult(t, s, src, nil), "3|\n3|\n9|\n9|\n"; got != want {
			t.Fatalf("catalog size %d got %q, want %q", len(columns), got, want)
		}
		delete(columns, "b")
		if prepare().ReadsTableBatches() {
			t.Fatalf("catalog size %d accepted a missing table", len(columns))
		}
	}
}

func TestTableBatchJoinMatchesDocuments(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		args []any
	}{
		{sql: `SELECT o.id, c.name, o.note, o.amount FROM orders o JOIN customers c ON o.customer = c.id ORDER BY o.id`},
		{sql: `SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON o.customer = c.id ORDER BY o.id`},
		{sql: `SELECT o.id, c.id FROM orders o RIGHT JOIN customers c ON o.customer = c.id ORDER BY c.id, o.id`},
		{sql: `SELECT o.id, c.id FROM orders o FULL JOIN customers c ON o.customer = c.id ORDER BY c.id, o.id`},
		{sql: `SELECT c.region, COUNT(*), SUM(o.amount), MIN(o.note) FROM orders o JOIN customers c ON o.customer = c.id GROUP BY c.region ORDER BY c.region`},
		{sql: `SELECT c.region, SUM(o.amount) FROM orders o JOIN customers c ON o.customer = c.id GROUP BY c.region HAVING SUM(o.amount) > 5 ORDER BY c.region`},
		{sql: `SELECT o.id, c.name, r.title FROM orders o JOIN customers c ON o.customer = c.id JOIN regions r ON c.region = r.code WHERE o.amount > ? ORDER BY o.id`, args: []any{int64(0)}},
		{sql: `SELECT o.id, r.title FROM orders o JOIN customers c ON o.customer = c.id LEFT JOIN regions r ON c.region = r.code AND r.title = 'North' ORDER BY o.id`},
		{sql: `SELECT o.id, o.meta.k.n, o.meta.tags[1], o.meta FROM orders o JOIN customers c ON o.customer = c.id ORDER BY o.id`},
		{sql: `SELECT a.id, b.id FROM orders a JOIN orders b ON a.customer = b.customer AND a.id < b.id ORDER BY a.id, b.id`},
		{sql: `SELECT id, o.note FROM orders o JOIN customers c USING (id) ORDER BY id`},
		{sql: `SELECT o.id, r.code FROM orders o CROSS JOIN regions r WHERE o.id < 3 ORDER BY o.id, r.code`},
		{sql: `SELECT o.id, c.name FROM orders o, customers c WHERE o.customer = c.id AND c.region = 'n' ORDER BY o.id`},
		{sql: `SELECT o.id, UPPER(c.name), o.amount * 2 FROM orders o JOIN customers c ON o.customer = c.id ORDER BY o.amount * 2, o.id LIMIT 2`},
		{sql: `SELECT COUNT(*) FROM orders o CROSS JOIN regions r`},
		{sql: `SELECT o.id, e.id FROM orders o LEFT JOIN empty e ON o.id = e.id ORDER BY o.id`},
		{sql: `SELECT o.id FROM orders o JOIN customers c ON o.note = c.id`}, // text = integer
	} {
		t.Run(tc.sql, func(t *testing.T) {
			tree, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			want, err := PrepareParsedStatement(tc.sql, tree)
			if err != nil {
				t.Fatal(err)
			}
			defer want.Release()
			got, err := PrepareTableBatchJoin(tc.sql, tree, nil, tableBatchColumns)
			if err != nil {
				t.Fatal(err)
			}
			defer got.Release()
			if !got.ReadsTableBatches() {
				t.Fatal("the join does not read batches")
			}
			if !slices.Equal(got.Columns(), want.Columns()) {
				t.Fatalf("columns %q, want %q", got.Columns(), want.Columns())
			}
			for _, size := range []int{1, 2, 100} {
				batches, documents := tableBatchSources(t, size, want.Table())
				rows := tableBatchResult(t, want, documents, tc.args)
				for range 2 { // a prepared statement runs again
					if columns := tableBatchResult(t, got, batches, tc.args); columns != rows {
						t.Fatalf("batches of %d rows:\n%swant\n%s", size, columns, rows)
					}
				}
			}
		})
	}
}

// Multi-table non-plain-join shapes and nested JSON paths also read batches
// directly and match documents cell-for-cell.
func TestTableBatchJoinShapes(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		args []any
	}{
		{sql: `SELECT o.id FROM orders o JOIN customers c ON o.customer = c.id WHERE EXISTS (SELECT 1 FROM regions)`},
		{sql: `SELECT o.id FROM orders o JOIN (SELECT id FROM customers) c ON o.customer = c.id ORDER BY o.id`},
		{sql: `WITH c AS (SELECT id FROM customers) SELECT o.id FROM orders o JOIN c ON o.customer = c.id ORDER BY o.id`},
		{sql: `SELECT o.id, ROW_NUMBER() OVER (ORDER BY o.id) FROM orders o JOIN customers c ON o.customer = c.id ORDER BY o.id`},
		{sql: `SELECT DISTINCT ON (c.region) c.region, o.id FROM orders o JOIN customers c ON o.customer = c.id ORDER BY c.region, o.id`},
		{sql: `SELECT c.region, string_agg(o.note, ',' ORDER BY o.id) FROM orders o JOIN customers c ON o.customer = c.id GROUP BY c.region ORDER BY c.region`},
		{sql: `SELECT id FROM orders UNION ALL SELECT id FROM customers ORDER BY 1`},
		{sql: `WITH c AS (SELECT id FROM customers WHERE id <= ?) SELECT id FROM c UNION ALL TABLE c ORDER BY 1`, args: []any{int64(2)}},
		{sql: `SELECT o.id FROM orders o JOIN customers c ON o.customer = c.id UNION ALL SELECT id FROM customers ORDER BY 1`},
		{sql: `SELECT id FROM orders WHERE customer IN (SELECT id FROM customers WHERE region = 'n') ORDER BY id`},
		{sql: `SELECT id, (SELECT COUNT(*) FROM regions) FROM orders ORDER BY id`},
		{sql: `WITH c AS (SELECT id, meta.k.n AS kn FROM orders WHERE meta.k.n > 6) SELECT c.id, c.kn, cu.name FROM c JOIN customers cu ON c.id = cu.id ORDER BY c.id`},
		{sql: `SELECT d.id, d.name FROM (SELECT o.id AS id, c.name AS name FROM orders o JOIN customers c ON o.customer = c.id) AS d ORDER BY d.id`},
		{sql: `SELECT id, meta.k.n, meta.tags[1] FROM orders WHERE meta.k.n >= 7 ORDER BY id`},
		{sql: `SELECT id, meta.k.n FROM orders WHERE meta @> '{"k":{"n":7}}' ORDER BY id`},
		{sql: `SELECT id, meta.k.n FROM orders WHERE meta.k.n = ? ORDER BY id`, args: []any{int64(7)}},
		{sql: `SELECT COUNT(*), SUM(meta.k.n), MAX(meta.k.n) FROM orders`},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			tree, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatal(tc.sql, err)
			}
			want, err := PrepareParsedStatement(tc.sql, tree)
			if err != nil {
				t.Fatal(tc.sql, err)
			}
			defer want.Release()
			got, err := PrepareTableBatchJoin(tc.sql, tree, nil, tableBatchColumns)
			if err != nil {
				t.Fatal(tc.sql, err)
			}
			defer got.Release()
			if !got.ReadsTableBatches() {
				t.Fatalf("%s does not read batches", tc.sql)
			}
			if !slices.Equal(got.Columns(), want.Columns()) {
				t.Fatalf("columns %q, want %q", got.Columns(), want.Columns())
			}
			for _, size := range []int{1, 2, 100} {
				batches, documents := tableBatchSources(t, size, want.Table())
				rows := tableBatchResult(t, want, documents, tc.args)
				for range 2 {
					if columns := tableBatchResult(t, got, batches, tc.args); columns != rows {
						t.Fatalf("batches of %d rows:\n%swant\n%s", size, columns, rows)
					}
				}
			}
		})
	}
}

func int64Batch(table string, values ...int64) TableBatch {
	cells := make([]Cell, len(values))
	for i, v := range values {
		cells[i] = Int64Cell(v)
	}
	return TableBatch{Table: table, Rows: len(values), Columns: [][]Cell{cells}}
}

// Both sides of a self join can hold rows of their own under private names, and
// match bits number the rows a table keeps across its batches.
func TestTableBatchPagedOuterJoin(t *testing.T) {
	const (
		sql   = `SELECT a.id, b.id FROM t a RIGHT JOIN t b ON a.id = b.id WHERE b.id > 1`
		other = "\x00b"
	)
	tree, err := sqlast.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	tree.From[1].Name = other
	s, err := PrepareTableBatchJoin(sql, tree, nil, map[string][]string{"t": {"id"}, other: {"id"}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	if !s.ReadsTableBatches() {
		t.Fatal("the join does not read batches")
	}
	s.ProveSQLPathComparisonDomains(func(string, string) SQLPathDomain { return SQLPathDomainNumeric })
	right := []TableBatch{int64Batch(other, 1, 2), int64Batch(other, 3)}
	pages := make([]MultiOuterPage, 2)
	var got string
	run := func(left TableBatch) {
		var exec Exec
		defer exec.Release()
		cursor, err := s.RunMultiOuterInto(&exec, FromTableBatches(append([]TableBatch{left}, right...)), nil, pages)
		if err != nil {
			t.Fatal(err)
		}
		got += s.tableBatchText(&cursor)
	}
	run(int64Batch("t", 1, 7))
	run(int64Batch("t", 3))
	if pages[1].RightMatches != 0b10 {
		t.Fatalf("matched right rows %b, want only the last row", pages[1].RightMatches)
	}
	pages[1].Anti, pages[1].SkipRight = true, pages[1].RightMatches
	run(int64Batch("t"))
	if want := "3|3|\nnull|2|\n"; got != want {
		t.Fatalf("got\n%swant\n%s", got, want)
	}
}

func TestTableBatchJoinRefusesOtherSources(t *testing.T) {
	const sql = `SELECT o.id FROM orders o JOIN customers c ON o.customer = c.id`
	tree, err := sqlast.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	s, err := PrepareTableBatchJoin(sql, tree, nil, tableBatchColumns)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	_, documents := tableBatchSources(t, 1, "orders")
	short := []Cell{Int64Cell(1)}
	for _, src := range []Source{
		documents,
		FromTableBatches([]TableBatch{{Table: "orders", Rows: 1, Columns: [][]Cell{short}}}),
		FromTableBatches([]TableBatch{{Table: "orders", Rows: 2, Columns: [][]Cell{short, short, short, short, short}}}),
	} {
		var exec Exec
		if _, err := s.RunInto(&exec, src, nil); !errors.Is(err, errTableBatch) {
			t.Fatalf("got %v", err)
		}
		exec.Release()
	}
}

// A join's rows cost their pairs and the columns the statement reads, not a
// copy of both inputs. Reading documents, the same join is refused from 458 rows.
func TestTableBatchFanOutJoin(t *testing.T) {
	const (
		rows = 460
		sql  = `SELECT COUNT(*), SUM(a.n), MAX(b.doc.v) FROM t a JOIN t b ON a.k = b.k WHERE b.n >= 0`
	)
	tree, err := sqlast.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	s, err := PrepareTableBatchJoin(sql, tree, nil, map[string][]string{"t": {"doc", "k", "n"}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	doc, err := ParseJSONCell([]byte(`{"v":3}`))
	if err != nil {
		t.Fatal(err)
	}
	batch := TableBatch{Table: "t", Rows: rows, Columns: make([][]Cell, 3)}
	for i := range rows {
		for c, cell := range []Cell{doc, Int64Cell(1), Int64Cell(int64(i))} {
			batch.Columns[c] = append(batch.Columns[c], cell)
		}
	}
	src := FromTableBatches([]TableBatch{batch})
	if got, want := tableBatchResult(t, s, src, nil), fmt.Sprintf("%d|%d|3|\n", rows*rows, rows*rows*(rows-1)/2); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	exec := Exec{Options: ExecOptions{JoinPairBytes: 16 << 20}}
	defer exec.Release()
	if _, err := s.RunInto(&exec, src, nil); !errors.Is(err, ErrJoinPairBudget) {
		t.Fatalf("a join over JoinPairBytes: %v", err)
	}
}

// Pairs without a column to read are counted, not limited like stored rows.
func TestTableBatchCrossJoinWithoutColumns(t *testing.T) {
	const (
		rows = 1100
		sql  = `SELECT COUNT(*) FROM t a CROSS JOIN t b`
	)
	tree, err := sqlast.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	s, err := PrepareTableBatchJoin(sql, tree, nil, map[string][]string{"t": {}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	if got, want := tableBatchResult(t, s, FromTableBatches([]TableBatch{{Table: "t", Rows: rows}}), nil), fmt.Sprintf("%d|\n", rows*rows); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestSingleTableBatchMatchesDocuments(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		args []any
	}{
		{sql: `SELECT id FROM orders ORDER BY id`},
		{sql: `SELECT id, note, amount FROM orders WHERE id >= 2 ORDER BY id`},
		{sql: `SELECT id, note FROM orders WHERE customer = ? ORDER BY id`, args: []any{int64(1)}},
		{sql: `SELECT id, note FROM orders WHERE note = ? ORDER BY id`, args: []any{"plain"}},
		{sql: `SELECT id, amount FROM orders WHERE amount > 0 ORDER BY amount DESC, id ASC LIMIT 3 OFFSET 1`},
		{sql: `SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount), AVG(amount) FROM orders`},
		{sql: `SELECT COUNT(*), SUM(id), MIN(note), MAX(note) FROM orders WHERE id >= 2`},
		{sql: `SELECT customer, COUNT(*), SUM(amount), MIN(id), MAX(id) FROM orders GROUP BY customer ORDER BY customer`},
		{sql: `SELECT customer, SUM(amount) FROM orders GROUP BY customer HAVING SUM(amount) > 5 ORDER BY customer`},
		{sql: `SELECT id, id + 1, UPPER(note) FROM orders WHERE id > 1 ORDER BY id`},
		{sql: `SELECT DISTINCT ON (customer) customer, id, note FROM orders ORDER BY customer, id`},
		{sql: `SELECT customer, id, ROW_NUMBER() OVER (PARTITION BY customer ORDER BY id) FROM orders ORDER BY customer, id`},
		{sql: `SELECT customer, string_agg(note, ',' ORDER BY id) FROM orders GROUP BY customer ORDER BY customer`},
		{sql: `SELECT COUNT(*) FROM empty`},
		{sql: `SELECT id FROM empty ORDER BY id`},
		{sql: `SELECT id FROM orders WHERE false`},
		{sql: `SELECT COUNT(*) FROM orders WHERE id > 999`},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			tree, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			want, err := PrepareParsedStatement(tc.sql, tree)
			if err != nil {
				t.Fatal(err)
			}
			defer want.Release()
			got, err := PrepareTableBatchJoin(tc.sql, tree, nil, tableBatchColumns)
			if err != nil {
				t.Fatal(err)
			}
			defer got.Release()
			if !got.ReadsTableBatches() {
				t.Fatalf("%s does not read table batches", tc.sql)
			}
			if !slices.Equal(got.Columns(), want.Columns()) {
				t.Fatalf("columns %q, want %q", got.Columns(), want.Columns())
			}
			for _, size := range []int{1, 2, 100} {
				batches, documents := tableBatchSources(t, size, want.Table())
				rows := tableBatchResult(t, want, documents, tc.args)
				for range 2 {
					if columns := tableBatchResult(t, got, batches, tc.args); columns != rows {
						t.Fatalf("batches of %d rows:\n%swant\n%s", size, columns, rows)
					}
				}
			}
		})
	}
}

func TestSingleTableBatchWarmZeroAllocs(t *testing.T) {
	batches, _ := tableBatchSources(t, 100, "orders")
	for _, tc := range []struct {
		name string
		sql  string
		args []any
	}{
		{"filter_order", `SELECT id, note, amount FROM orders WHERE id >= 2 ORDER BY id`, nil},
		{"ungrouped_agg", `SELECT COUNT(*), SUM(id), MIN(id), MAX(id) FROM orders`, nil},
		{"grouped_agg", `SELECT customer, COUNT(*), SUM(id) FROM orders GROUP BY customer`, nil},
		{"param_filter", `SELECT id, note FROM orders WHERE customer = ? ORDER BY id`, []any{int64(1)}},
		{"scalar_expr", `SELECT id, id + 1 FROM orders WHERE id > 1 ORDER BY id`, nil},
		{"nested_path_filter_order", `SELECT id, meta.k.n, meta.tags[1] FROM orders WHERE id = 1 ORDER BY id`, nil},
		{"nested_path_contains", `SELECT id, meta.k.n FROM orders WHERE meta @> '{"k":{"n":7}}' ORDER BY id`, nil},
		{"nested_path_param", `SELECT id, meta.k.n FROM orders WHERE id = ? ORDER BY id`, []any{int64(1)}},
		{"nested_path_agg", `SELECT COUNT(*), SUM(meta.k.n), MAX(meta.k.n) FROM orders WHERE id <> 4`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tree, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			s, err := PrepareTableBatchJoin(tc.sql, tree, nil, tableBatchColumns)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Release()
			if !s.ReadsTableBatches() {
				t.Fatalf("%s does not read table batches", tc.sql)
			}
			var exec Exec
			defer exec.Release()
			// Warm up high-water marks.
			for range 3 {
				if _, err := s.RunInto(&exec, batches, tc.args); err != nil {
					t.Fatal(err)
				}
			}
			allocs := alloctest.PerRun(50, func() {
				cur, err := s.RunInto(&exec, batches, tc.args)
				if err != nil {
					t.Fatal(err)
				}
				for cur.Next() {
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/run warm, want 0", tc.name, allocs)
			}
		})
	}
}

func TestBorrowCellsPointerFreePrimitives(t *testing.T) {
	const n = 256
	numCells := make([]Cell, n)
	boolCells := make([]Cell, n)
	nullCells := make([]Cell, n)
	rawNums := make([][]byte, n)
	for i := range n {
		rawNums[i] = strconv.AppendInt(nil, int64(i*17+3), 10)
		numCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i*17 + 3), raw: rawNums[i]}
		if i&1 == 0 {
			boolCells[i] = Cell{kind: TypeBool, flag: cellTrue, raw: []byte("true")}
		} else {
			boolCells[i] = Cell{kind: TypeBool, raw: []byte("false")}
		}
		if i&1 == 0 {
			nullCells[i] = Cell{kind: TypeNull, raw: nullBytes}
		} else {
			nullCells[i] = Cell{kind: TypeNull, flag: cellMissing}
		}
	}

	var spool relationSpool
	frame := statementFrame{intermediate: intermediateBudget{limit: 16 << 20}}
	if err := spool.beginGrow(n, 3); err != nil {
		t.Fatal(err)
	}
	var charge int64
	if err := spool.borrowCells(spool.columns[0].cells, numCells, &frame, nil, "test", &charge); err != nil {
		t.Fatal(err)
	}
	if err := spool.borrowCells(spool.columns[1].cells, boolCells, &frame, nil, "test", &charge); err != nil {
		t.Fatal(err)
	}
	if err := spool.borrowCells(spool.columns[2].cells, nullCells, &frame, nil, "test", &charge); err != nil {
		t.Fatal(err)
	}
	if got := len(spool.extScalars); got != 0 {
		t.Fatalf("expected 0 extScalars entries for borrowed primitive cells, got %d", got)
	}
	for i := range n {
		sc := spool.scalarAt(0, i)
		if sc.kind != kindNumber || !sc.isInt || sc.ival != int64(i*17+3) || string(sc.raw) != string(rawNums[i]) {
			t.Fatalf("num[%d] mismatch: %+v", i, sc)
		}
		bc := spool.scalarAt(1, i)
		if bc.kind != kindBool || bc.bval != (i&1 == 0) {
			t.Fatalf("bool[%d] mismatch: %+v", i, bc)
		}
		nc := spool.scalarAt(2, i)
		if nc.kind != kindNull {
			t.Fatalf("null[%d] mismatch: %+v", i, nc)
		}
		if i&1 == 0 && len(nc.raw) == 0 {
			t.Fatalf("null[%d] lost nullBytes raw", i)
		}
		if i&1 == 1 && len(nc.raw) != 0 {
			t.Fatalf("missing[%d] gained unexpected raw %q", i, nc.raw)
		}
	}
	spool.release()
}

func BenchmarkBorrowCellsPrimitives(b *testing.B) {
	const n = 4096
	numCells := make([]Cell, n)
	boolCells := make([]Cell, n)
	nullCells := make([]Cell, n)
	for i := range n {
		raw := strconv.AppendInt(nil, int64(i*17+3), 10)
		numCells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i*17 + 3), raw: raw}
		if i&1 == 0 {
			boolCells[i] = Cell{kind: TypeBool, flag: cellTrue, raw: []byte("true")}
			nullCells[i] = Cell{kind: TypeNull, raw: nullBytes}
		} else {
			boolCells[i] = Cell{kind: TypeBool, raw: []byte("false")}
			nullCells[i] = Cell{kind: TypeNull, flag: cellMissing}
		}
	}
	var spool relationSpool
	frame := statementFrame{intermediate: intermediateBudget{limit: 16 << 20}}
	if err := spool.beginGrow(n, 3); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		spool.reset()
		frame.intermediate.used = 0
		if err := spool.beginGrow(n, 3); err != nil {
			b.Fatal(err)
		}
		var charge int64
		if err := spool.borrowCells(spool.columns[0].cells, numCells, &frame, nil, "bench", &charge); err != nil {
			b.Fatal(err)
		}
		if err := spool.borrowCells(spool.columns[1].cells, boolCells, &frame, nil, "bench", &charge); err != nil {
			b.Fatal(err)
		}
		if err := spool.borrowCells(spool.columns[2].cells, nullCells, &frame, nil, "bench", &charge); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(spool.extScalars)), "extScalars")
	spool.release()
}
