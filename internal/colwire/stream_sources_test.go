package colwire

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// checkWire fails unless wire decodes to exactly the rows left in cursor.
func checkWire(t *testing.T, sql string, wire []byte, cursor query.Cursor, columns int) int {
	t.Helper()
	var dec Decoder
	at := 0
	for len(wire) != 0 {
		var err error
		if wire, err = dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		cells := make([][]query.Cell, columns)
		for c := range cells {
			if cells[c], err = dec.Column(c); err != nil {
				t.Fatal(err)
			}
		}
		for r := range dec.Rows() {
			if !cursor.Next() {
				t.Fatalf("%s: extra row %d", sql, at)
			}
			for c := range cells {
				want, got := cursor.Cell(c), cells[c][r]
				if want.IsNull() != got.IsNull() || !want.IsNull() &&
					(want.Kind() != got.Kind() || !bytes.Equal(want.AppendJSON(nil), got.AppendJSON(nil))) {
					t.Fatalf("%s: row %d column %d = %s, want %s", sql, at, c, got.AppendJSON(nil), want.AppendJSON(nil))
				}
			}
			at++
		}
	}
	if cursor.Next() {
		t.Fatalf("%s: missing row %d", sql, at)
	}
	return at
}

// streamLike runs sql over source both ways and reports whether the column
// path served it, how many rows came back, and the column path's statistics.
func streamLike(t *testing.T, sql string, source query.Source) (bool, int, query.ExecStats) {
	t.Helper()
	statement, err := query.PrepareStatement(sql)
	if err != nil {
		t.Fatal(sql, err)
	}
	var exec, oracle query.Exec
	defer exec.Release()
	defer oracle.Release()
	columns := len(statement.Columns())
	writer := NewStreamWriter(columns, StreamOptions{BatchRows: 700})
	cursor, err := statement.RunInto(&oracle, source, nil)
	if err != nil {
		t.Fatal(sql, err)
	}
	served, err := statement.StreamColumns(&exec, source, nil, writer)
	if err != nil {
		t.Fatal("column path: ", sql, err)
	}
	if !served {
		if writer.Rows() != 0 {
			t.Fatalf("%s: a declined run delivered %d rows", sql, writer.Rows())
		}
		return false, oracle.Result.RowCount, exec.Stats
	}
	return true, checkWire(t, sql, writer.Finish(), cursor, columns), exec.Stats
}

func keySpan(lo, hi int, path, covers string) query.FileRangeSource {
	span := query.NewFileRangeSource(fmt.Appendf(nil, "k-%09d", lo), fmt.Appendf(nil, "k-%09d", hi), false)
	span.BindPrimaryOrder(path)
	if covers != "" {
		span.BindPrimaryPredicate(covers)
	}
	return span
}

// TestStreamColumnsPredicates serves a WHERE only when the span is certified
// to be all of it.
func TestStreamColumnsPredicates(t *testing.T) {
	snapshot := openShape(t, cw.Shapes[1], 3000)
	bounds := " WHERE id >= 'k-000000500' AND id < 'k-000000900'"
	covered := keySpan(500, 900, "/id", "/id")
	if served, rows, _ := streamLike(t, "SELECT c0, c2 FROM docs"+bounds, query.FromFileRange(snapshot, &covered)); !served || rows != 400 {
		t.Fatal(served, rows)
	}
	if served, rows, _ := streamLike(t, "SELECT c0, c2 FROM docs"+bounds+" ORDER BY id LIMIT 7", query.FromFileRange(snapshot, &covered)); !served || rows != 7 {
		t.Fatal(served, rows)
	}
	residual := keySpan(500, 900, "/id", "")
	if served, rows, _ := streamLike(t, "SELECT c0, c2 FROM docs"+bounds+" AND c1 > 10000", query.FromFileRange(snapshot, &residual)); served || rows == 0 || rows == 400 {
		t.Fatal(served, rows)
	}
	other := keySpan(500, 900, "/id", "/c1")
	for _, source := range []query.Source{query.FromFile(snapshot), query.FromFileRange(snapshot, &other)} {
		if served, _, _ := streamLike(t, "SELECT c0 FROM docs WHERE c1 > 10000", source); served {
			t.Fatal("served an uncertified predicate")
		}
	}
}

// TestStreamColumnsDeclines lists plans the column path must leave to cells.
func TestStreamColumnsDeclines(t *testing.T) {
	snapshot := openShape(t, cw.Shapes[1], 1000)
	span := keySpan(100, 600, "/id", "/id")
	for _, sql := range []string{
		"SELECT c0 FROM docs ORDER BY id DESC",
		"SELECT c0 FROM docs ORDER BY c3",
		"SELECT c0 FROM docs ORDER BY id, c0",
		"SELECT DISTINCT c1 FROM docs",
		"SELECT c0, c1 + 1 FROM docs",
		"SELECT c0 FROM docs LIMIT 10 OFFSET 5",
		"SELECT COUNT(*) FROM docs",
		"SELECT c1, COUNT(*) FROM docs GROUP BY c1 HAVING COUNT(*) > 1",
	} {
		for _, source := range []query.Source{query.FromFile(snapshot), query.FromFileRange(snapshot, &span)} {
			if served, _, _ := streamLike(t, sql, source); served {
				t.Errorf("served %s", sql)
			}
		}
	}
	for _, sql := range []string{"SELECT c0 FROM docs LIMIT 0", "SELECT c0 FROM docs LIMIT 5000"} {
		streamLike(t, sql, query.FromFile(snapshot))
	}
}

// TestStreamColumnsNestedPaths reads members, elements and containers below
// the top level, present and missing.
func TestStreamColumnsNestedPaths(t *testing.T) {
	table := createShape(t, documents, 0)
	rng := rand.New(rand.NewSource(5))
	const rows = 3000
	for at := 0; at < rows; at += 100 {
		if err := table.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < at+100; i++ {
				key := fmt.Sprintf("k-%09d", i)
				value := []string{
					fmt.Sprintf(`{"b":{"n":%d,"s":"v%d"},"list":[%d,"x",{"deep":%d.50}]}`, i, i%5, i%7, i%9),
					fmt.Sprintf(`{"b":%d,"list":[]}`, i),
					`{"b":{"n":null},"list":[{},{"k":1},{"deep":[]}],"b":{"s":"last"}}`,
					`{"b":{"a\"q":1,"n":{"deep":[1,{}]}},"list":[[1,2]]}`,
					`"scalar"`,
				}[rng.Intn(5)]
				if err := batch.Put([]byte(key), fmt.Appendf(nil, `{"id":%q,"c0":%s,"c1":{"b":{"n":%d}}}`, key, value, i)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	served := 0
	for _, column := range []string{
		"c0.b.n", "c0.b.s", "c0.b", "c0.list", "c1.b", "c1.b.n", "c1.none.deeper", "c0->'list'->0", "c0->'list'->2->'deep'",
	} {
		ok, n, stats := streamLike(t, "SELECT id, "+column+" FROM docs", query.FromFile(snapshot))
		if n != rows {
			t.Fatalf("%s: %d rows", column, n)
		}
		if ok {
			served++
			if stats.ProjectedRows != rows {
				t.Errorf("%s: %d of %d rows took the column path", column, stats.ProjectedRows, rows)
			}
		}
	}
	if served != 9 {
		t.Fatalf("%d nested paths were served", served)
	}
}

// TestStreamColumnsPathErrors fails where the cell path fails: a member name
// applied to an array.
func TestStreamColumnsPathErrors(t *testing.T) {
	table := createShape(t, cw.Shapes[0], 0)
	if _, err := table.Put([]byte("k-0"), []byte(`{"id":"k-0","c0":[1,{"n":2}]}`)); err != nil {
		t.Fatal(err)
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	statement, err := query.PrepareStatement("SELECT c0.b FROM docs")
	if err != nil {
		t.Fatal(err)
	}
	var exec query.Exec
	defer exec.Release()
	_, cells := statement.RunInto(&exec, query.FromFile(snapshot), nil)
	served, columns := statement.StreamColumns(&exec, query.FromFile(snapshot), nil, NewStreamWriter(1, StreamOptions{}))
	if served && (cells == nil) != (columns == nil) {
		t.Fatalf("cells: %v, columns: %v", cells, columns)
	}
}

// TestStreamColumnsMutatedTable compares both paths on snapshots taken
// between rounds of updates, shape changes, deletes, splits and growth to out
// of line values, while a writer keeps changing the table.
func TestStreamColumnsMutatedTable(t *testing.T) {
	table := createShape(t, cw.Shapes[1], 3000)
	rng := rand.New(rand.NewSource(9))
	mutate := func(rng *rand.Rand, writes int) error {
		return table.Update(func(batch *durable.WriteBatch) error {
			for range writes {
				i := rng.Intn(3600)
				key := fmt.Sprintf("k-%09d", i)
				if i%3 == 0 {
					key += fmt.Sprintf("-%03d", rng.Intn(1000)) // splits full leaves
				}
				var err error
				switch rng.Intn(8) {
				case 0:
					err = batch.Delete([]byte(key))
				case 1:
					err = batch.Put([]byte(key), wireDocument(nil, key, []string{"1.50", `{"a":[1,2]}`, "", `"é\n"`, "-0", "null"}))
				case 2:
					err = batch.Put([]byte(key), wireDocument(nil, key, []string{`"` + strings.Repeat("wide ", 4000) + `"`, "2"}))
				default:
					err = batch.Put([]byte(key), wireDocument(nil, key, []string{strconv.Itoa(rng.Intn(1e6)), strconv.Itoa(rng.Intn(9)), `"s` + strconv.Itoa(rng.Intn(9)) + `"`, "1.25", "3", `"t"`}))
				}
				if err != nil {
					return err
				}
			}
			return nil
		})
	}
	list := columnList(cw.Shapes[1].Cols)
	compare := func(snapshot *durable.Snapshot) {
		t.Helper()
		served, rows, stats := streamLike(t, "SELECT id, "+list+" FROM docs", query.FromFile(snapshot))
		if !served || uint64(rows) != snapshot.Len() || stats.ProjectedRows == 0 {
			t.Fatal(served, rows, snapshot.Len(), stats.ProjectedRows)
		}
		for range 5 {
			lo := rng.Intn(3000)
			span := keySpan(lo, lo+1+rng.Intn(500), "/id", "/id")
			if served, _, _ := streamLike(t, "SELECT "+list+", id FROM docs", query.FromFileRange(snapshot, &span)); !served {
				t.Fatal("range declined")
			}
		}
	}
	take := func() *durable.Snapshot {
		t.Helper()
		snapshot, err := table.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		return snapshot
	}
	before := take()
	defer before.Close()
	first := before.Len()
	for range 8 {
		for range 6 {
			if err := mutate(rng, 40); err != nil {
				t.Fatal(err)
			}
		}
		snapshot := take()
		// The held snapshots are read while this writer rewrites their leaves.
		stop, done := make(chan struct{}), make(chan error, 1)
		seed := rng.Int63()
		go func() {
			writer := rand.New(rand.NewSource(seed))
			for {
				select {
				case <-stop:
					done <- nil
					return
				default:
				}
				if err := mutate(writer, 10); err != nil {
					done <- err
					return
				}
			}
		}()
		compare(snapshot)
		compare(before)
		close(stop)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		snapshot.Close()
	}
	if before.Len() != first {
		t.Fatal("snapshot changed")
	}
}

// TestAppendCursorMatchesCursor drives the cell path with cursors that skip
// and stop, at batch sizes that split their runs.
func TestAppendCursorMatchesCursor(t *testing.T) {
	snapshot := openShape(t, cw.Shapes[1], 1500)
	for _, sql := range []string{
		"SELECT c1, COUNT(*) FROM docs GROUP BY c1 HAVING COUNT(*) > 1",
		"SELECT c1, COUNT(*) FROM docs GROUP BY c1 HAVING COUNT(*) > 100000",
		"SELECT c0, c2, c3 FROM docs ORDER BY c3 LIMIT 95 OFFSET 13",
		"SELECT c0, c2, c3 FROM docs LIMIT 1 OFFSET 9",
		"SELECT c0, c2, c3, c1 + 1 FROM docs",
		"SELECT c0 FROM docs LIMIT 0",
	} {
		statement, err := query.PrepareStatement(sql)
		if err != nil {
			t.Fatal(err)
		}
		var exec query.Exec
		cursor, err := statement.RunInto(&exec, query.FromFile(snapshot), nil)
		if err != nil {
			t.Fatal(err)
		}
		columns := len(statement.Columns())
		for _, size := range []int{1, 7, 64, 4096} {
			writer := NewStreamWriter(columns, StreamOptions{BatchRows: size})
			writer.Reset(columns, nil)
			read := cursor
			if err := writer.AppendCursor(&read, nil); err != nil {
				t.Fatal(err)
			}
			wire := writer.Finish()
			if n := checkWire(t, sql, wire, cursor, columns); n != writer.Rows() {
				t.Fatalf("%s: %d rows, writer says %d", sql, n, writer.Rows())
			}
		}
		exec.Release()
	}
}

// TestFewStoredRows reads a few stored rows of awkward values back from a
// plain batch.
func TestFewStoredRows(t *testing.T) {
	for _, shape := range append(append([]cw.Shape(nil), cw.Shapes...), hostile, sparse, documents) {
		snapshot := openShape(t, shape, 400)
		for offset := range 400 {
			limit := 1 + offset%(fewRows-1)
			statement, err := query.PrepareStatement(fmt.Sprintf("SELECT %s FROM docs LIMIT %d OFFSET %d", columnList(shape.Cols), limit, offset))
			if err != nil {
				t.Fatal(err)
			}
			var exec query.Exec
			cursor, err := statement.RunInto(&exec, query.FromFile(snapshot), nil)
			if err != nil {
				t.Fatal(err)
			}
			writer := NewStreamWriter(shape.Cols, StreamOptions{})
			read := cursor
			if err := writer.AppendCursor(&read, nil); err != nil {
				t.Fatal(err)
			}
			var dec Decoder
			var got Rows
			if err := dec.DecodeRows(&got, writer.Finish(), rowLimits(shape.Cols)); err != nil {
				t.Fatal(err)
			}
			for r := 0; cursor.Next(); r++ {
				for c := range shape.Cols {
					g, w := got.Cell(r, c), cursor.Cell(c)
					if !bytes.Equal(g.AppendJSON(nil), w.AppendJSON(nil)) || g.Kind() != w.Kind() {
						t.Fatalf("%s row %d column %d = %s, want %s", shape.Name, offset+r, c, g.AppendJSON(nil), w.AppendJSON(nil))
					}
				}
			}
			if want := min(limit, 400-offset); got.Len() != want {
				t.Fatalf("%d rows, want %d", got.Len(), want)
			}
			exec.Release()
		}
	}
}

// TestStreamWriterBytes holds a result to its uncompressed size, whatever the
// stream takes.
func TestStreamWriterBytes(t *testing.T) {
	const rows = 6000
	snapshot := openShape(t, cw.Shapes[4], rows)
	list := columnList(cw.Shapes[4].Cols)
	run := func(limit int, streamed bool) (*StreamWriter, error) {
		statement, err := query.PrepareStatement("SELECT " + list + " FROM docs")
		if err != nil {
			t.Fatal(err)
		}
		var exec query.Exec
		defer exec.Release()
		writer := NewStreamWriter(cw.Shapes[4].Cols, StreamOptions{MaxBytes: limit})
		if streamed {
			_, err = statement.StreamColumns(&exec, query.FromFile(snapshot), nil, writer)
			return writer, err
		}
		cursor, err := statement.RunInto(&exec, query.FromFile(snapshot), nil)
		if err != nil {
			t.Fatal(err)
		}
		return writer, writer.AppendCursor(&cursor, nil)
	}
	for _, streamed := range []bool{true, false} {
		writer, err := run(1<<20, streamed)
		if err != nil {
			t.Fatal(err)
		}
		size := 0
		for wire := writer.Finish(); len(wire) != 0; {
			var dec Decoder
			if wire, err = dec.Decode(wire); err != nil {
				t.Fatal(err)
			}
			for c := range dec.Columns() {
				cells, err := dec.Column(c)
				if err != nil {
					t.Fatal(err)
				}
				for i := range cells {
					size += len(cells[i].AppendJSON(nil))
				}
			}
		}
		if len(writer.Finish()) > size/8 {
			t.Fatal("the shape does not compress; the limit under test is the wire's")
		}
		writer, err = run(size/2, streamed)
		if !errors.Is(err, ErrStreamBytes) || writer.Rows() == 0 || writer.Rows() == rows {
			t.Fatalf("limit of half the values: %d rows, %v", writer.Rows(), err)
		}
	}
	// A lone row is held to the limit too.
	statement, err := query.PrepareStatement("SELECT " + list + " FROM docs LIMIT 1")
	if err != nil {
		t.Fatal(err)
	}
	var exec query.Exec
	defer exec.Release()
	cursor, err := statement.RunInto(&exec, query.FromFile(snapshot), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := NewStreamWriter(cw.Shapes[4].Cols, StreamOptions{MaxBytes: 8}).AppendCursor(&cursor, nil); !errors.Is(err, ErrStreamBytes) {
		t.Fatal(err)
	}
}

// keepSink delivers a random subset of each block and records the keys of all
// rows visited, proving AppendKey and AppendKeptBlocks agree with reading the
// rows back by key.
type keepSink struct {
	w       *StreamWriter
	scratch *durable.ColumnBlockScratch
	rng     *rand.Rand
	key     []byte
	keys    []string
	kept    []int
	keep    []uint64
	outputs []int
}

func (s *keepSink) visit(rows int, blocks []storeio.ColumnBlock) error {
	words := (rows + 63) >> 6
	if cap(s.keep) < words {
		s.keep = make([]uint64, words)
	}
	keep := s.keep[:words]
	clear(keep)
	kept := 0
	for r := range rows {
		var ok bool
		if s.key, ok = s.scratch.AppendKey(s.key[:0], r); !ok {
			return fmt.Errorf("missing key for row %d", r)
		}
		if s.rng.Intn(3) != 0 {
			keep[r>>6] |= uint64(1) << (r & 63)
			s.kept = append(s.kept, len(s.keys))
			kept++
		}
		s.keys = append(s.keys, string(s.key))
	}
	outputs := s.outputs
	if len(outputs) != len(blocks) {
		outputs = make([]int, len(blocks))
		for i := range outputs {
			outputs[i] = i
		}
		s.outputs = outputs
	}
	return s.w.AppendKeptBlocks(rows, kept, keep, blocks, outputs)
}

// TestAppendKeptBlocks compares filtered columns with the same rows read by
// key, on a table whose leaves mix column kinds, gaps and out-of-line rows.
func TestAppendKeptBlocks(t *testing.T) {
	for _, shape := range cw.Shapes {
		snapshot := openShape(t, shape, 3000)
		paths := []string{"/id"}
		for c := range shape.Cols {
			paths = append(paths, "/c"+strconv.Itoa(c))
		}
		filter, err := durable.NewProjectionFilter(paths)
		if err != nil {
			t.Fatal(err)
		}
		var scratch durable.ColumnBlockScratch
		sink := &keepSink{w: NewStreamWriter(len(paths), StreamOptions{BatchRows: 500}), scratch: &scratch, rng: rand.New(rand.NewSource(2))}
		if _, err := snapshot.VisitColumnBlocks(filter, nil, nil, false, -1, 0, nil, &scratch, sink.visit, func([]byte) error {
			return errors.New("a row out of line")
		}); err != nil {
			t.Fatal(shape.Name, err)
		}
		if _, ok := scratch.AppendKey(nil, 0); ok {
			t.Fatal("a key outside the scan")
		}
		if len(sink.keys) != 3000 {
			t.Fatal(len(sink.keys))
		}
		statement, err := query.PrepareStatement("SELECT id, " + columnList(shape.Cols) + " FROM docs")
		if err != nil {
			t.Fatal(err)
		}
		var exec query.Exec
		if _, err := statement.RunInto(&exec, query.FromFile(snapshot), nil); err != nil {
			t.Fatal(err)
		}
		at := 0
		var dec Decoder
		for wire := sink.w.Finish(); len(wire) != 0; {
			if wire, err = dec.Decode(wire); err != nil {
				t.Fatal(shape.Name, err)
			}
			for c := range paths {
				cells, err := dec.Column(c)
				if err != nil {
					t.Fatal(err)
				}
				for r := range cells {
					want := exec.Result.Columns[c].Cells[sink.kept[at+r]]
					if !bytes.Equal(want.AppendJSON(nil), cells[r].AppendJSON(nil)) {
						t.Fatalf("%s: row %d column %d = %s, want %s", shape.Name, at+r, c, cells[r].AppendJSON(nil), want.AppendJSON(nil))
					}
				}
			}
			at += dec.Rows()
		}
		if at != len(sink.kept) {
			t.Fatal(at, len(sink.kept))
		}
		for i, key := range sink.keys {
			if i > 0 && key <= sink.keys[i-1] {
				t.Fatal("keys out of order")
			}
		}
		exec.Release()
	}
}

func TestAppendKeptBlocksZeroAllocs(t *testing.T) {
	const rows = 128
	ints := make([]int64, 0, rows)
	nulls := make([]uint64, (rows+63)>>6)
	for i := range rows {
		if i%5 == 0 {
			nulls[i>>6] |= uint64(1) << (i & 63)
		} else {
			ints = append(ints, int64(i*7))
		}
	}
	keep := []uint64{0x5555555555555555, 0xaaaaaaaaaaaaaaaa}
	kept := 64
	blocks := []storeio.ColumnBlock{
		{Kind: storeio.ColumnBlockInts, Count: len(ints), Ints: ints, Nulls: nulls},
	}
	outputs := []int{0}
	enc := NewEncoder(1, Options{})
	enc.AppendKeptBlocks(rows, kept, keep, blocks, outputs)
	enc.Reset(1)
	allocs := testing.AllocsPerRun(100, func() {
		enc.AppendKeptBlocks(rows, kept, keep, blocks, outputs)
		enc.Reset(1)
	})
	if allocs != 0 {
		t.Fatalf("AppendKeptBlocks warm allocs = %v, want 0", allocs)
	}
}

func BenchmarkAppendKeptBlocks(b *testing.B) {
	const rows = 1024
	ints := make([]int64, 0, rows)
	nulls := make([]uint64, (rows+63)>>6)
	keep := make([]uint64, (rows+63)>>6)
	kept := 0
	for i := range rows {
		if i%5 == 0 {
			nulls[i>>6] |= uint64(1) << (i & 63)
		} else {
			ints = append(ints, int64(i*13))
		}
		if i&1 == 0 {
			keep[i>>6] |= uint64(1) << (i & 63)
			kept++
		}
	}
	blocks := []storeio.ColumnBlock{
		{Kind: storeio.ColumnBlockInts, Count: len(ints), Ints: ints, Nulls: nulls},
	}
	outputs := []int{0}
	enc := NewEncoder(1, Options{})
	enc.AppendKeptBlocks(rows, kept, keep, blocks, outputs)
	enc.Reset(1)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		enc.AppendKeptBlocks(rows, kept, keep, blocks, outputs)
		enc.Reset(1)
	}
}
