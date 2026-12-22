package colwire

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// hostile mixes every value class and layout switch inside single columns.
var hostile = cw.Shape{Name: "hostile", Cols: 9, Gen: func(rng *rand.Rand, row int) []string {
	pick := func(vals ...string) string { return vals[rng.Intn(len(vals))] }
	phase := row / 700 % 4
	mixed := pick("1", "-0", "1.50", "1e2", "true", "null", `"a"`, `"é\n"`, "9223372036854775807",
		"9223372036854775808", "-9223372036854775808", "0.1234567890123456789", "", `""`, "0", "-12.5")
	layout := []string{
		pick(`"x"`, `"yy"`, "null"),
		fmt.Sprintf(`"doc-%06d-z9"`, row*3),
		fmt.Sprintf(`"%x"`, rng.Uint64()),
		strconv.Itoa(rng.Intn(5)),
	}[phase]
	long := ""
	if row%977 == 5 {
		long = `"` + strings.Repeat("wide ", 4000) + `"`
	}
	return []string{
		mixed,
		layout,
		pick("null", "", "7"),
		fmt.Sprintf(`"2024-%02d-%02d"`, 1+rng.Intn(12), 1+rng.Intn(28)),
		fmt.Sprintf(`"%d/%d"`, rng.Intn(1000), rng.Intn(1000)),
		pick("true", "false"),
		fmt.Sprintf("%d.%d", rng.Intn(100), rng.Intn(1000)),
		long,
		strconv.FormatInt(rng.Int63()-rng.Int63(), 10),
	}
}}

// wireDocument is row's stored document; a NULL cell is an absent member.
func wireDocument(dst []byte, key string, row []string) []byte {
	dst = append(append(append(dst, `{"id":"`...), key...), '"')
	for c, spelling := range row {
		if spelling != "" {
			dst = append(dst, `,"c`+strconv.Itoa(c)+`":`+spelling...)
		}
	}
	return append(dst, '}')
}

// createShape stores rows of shape through ordinary write batches.
func createShape(tb testing.TB, shape cw.Shape, rows int) *durable.Table {
	tb.Helper()
	file, err := os.CreateTemp(tb.TempDir(), "wire-*")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { file.Close() })
	table, err := durable.Create(file, durable.Options{ResidentBytes: 128 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { table.Close() })
	spelled := cw.Spelled(shape, rows, 7)
	for at := 0; at < rows; at += 128 {
		if err := table.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < min(rows, at+128); i++ {
				key := fmt.Sprintf("k-%09d", i)
				if err := batch.Put([]byte(key), wireDocument(nil, key, spelled[i])); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}
	return table
}

// sparse has optional columns, so most rows of a leaf differ in shape.
var sparse = cw.Shape{Name: "sparse", Cols: 12, Gen: func(rng *rand.Rand, row int) []string {
	out := make([]string, 12)
	for c := range out {
		if rng.Intn(2) == 0 {
			out[c] = []string{strconv.Itoa(rng.Intn(100)), "1.5", `"s"`, `{"a":[]}`}[c%4]
		}
	}
	return out
}}

// documents varies containers: arrays of any length, empty containers,
// escaped keys and strings, and nesting.
var documents = cw.Shape{Name: "documents", Cols: 2, Gen: func(rng *rand.Rand, row int) []string {
	array := "["
	for i := range rng.Intn(4) {
		if i > 0 {
			array += ","
		}
		array += strconv.Itoa(rng.Intn(9))
	}
	array += "]"
	return []string{
		[]string{array, `{}`, `[]`, `{"a\"b":{"c":` + array + `,"d":"x\ny"}}`, `[[],{},null,true]`, "null"}[rng.Intn(6)],
		`{"k":` + array + `,"k2":{"e":-0,"f":1.50}}`,
	}
}}

func openShape(tb testing.TB, shape cw.Shape, rows int) *durable.Snapshot {
	tb.Helper()
	snapshot, err := createShape(tb, shape, rows).Snapshot()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { snapshot.Close() })
	return snapshot
}

func columnList(n int) string {
	names := make([]string, n)
	for c := range names {
		names[c] = "c" + strconv.Itoa(c)
	}
	return strings.Join(names, ", ")
}

// TestStreamColumnsMatchesCursor compares the leaf-to-wire path with the cell
// path over the same stored rows: whole scans, ranges at every leaf offset
// class, limits, and duplicated columns.
func TestStreamColumnsMatchesCursor(t *testing.T) {
	const rows = 4000
	for _, shape := range append(append([]cw.Shape(nil), cw.Shapes...), hostile, sparse, documents) {
		t.Run(shape.Name, func(t *testing.T) {
			snapshot := openShape(t, shape, rows)
			var exec, oracle query.Exec
			defer exec.Release()
			defer oracle.Release()
			writer := NewStreamWriter(shape.Cols, StreamOptions{BatchRows: 1000})
			var dec Decoder
			native, rowsRead, outOfLine := uint64(0), uint64(0), uint64(0)
			check := func(sql string, columns int, source func() query.Source) {
				t.Helper()
				statement, err := query.PrepareStatement(sql)
				if err != nil {
					t.Fatal(err)
				}
				cursor, err := statement.RunInto(&oracle, source(), nil)
				if err != nil {
					t.Fatal(err)
				}
				writer.Reset(columns, nil)
				served, err := statement.StreamColumns(&exec, source(), nil, writer)
				if err != nil || !served {
					t.Fatalf("%s: served=%t err=%v", sql, served, err)
				}
				native += exec.Stats.ProjectedRows
				rowsRead += exec.Stats.RowsScanned
				wire := writer.Finish()
				at := 0
				for len(wire) != 0 {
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
						if columns == hostile.Cols && !cells[7][r].IsNull() && shape.Name == hostile.Name {
							outOfLine++
						}
						at++
					}
				}
				if cursor.Next() {
					t.Fatalf("%s: missing row %d", sql, at)
				}
			}
			list := columnList(shape.Cols)
			file := func() query.Source { return query.FromFile(snapshot) }
			check("SELECT "+list+" FROM docs", shape.Cols, file)
			check("SELECT "+list+" FROM docs LIMIT 777", shape.Cols, file)
			rng := rand.New(rand.NewSource(3))
			for range 30 {
				lo := rng.Intn(rows)
				hi := min(rows, lo+1+rng.Intn(400))
				span := query.NewFileRangeSource(fmt.Appendf(nil, "k-%09d", lo), fmt.Appendf(nil, "k-%09d", hi), rng.Intn(2) == 0)
				span.BindPrimaryOrder("/id")
				span.BindPrimaryPredicate("/id")
				check("SELECT "+list+" FROM docs", shape.Cols, func() query.Source { return query.FromFileRange(snapshot, &span) })
			}
			// Only out-of-line rows may leave the column path.
			if native != rowsRead-outOfLine {
				t.Fatalf("%d of %d rows took the column path, with %d out of line", native, rowsRead, outOfLine)
			}
			if (shape.Name == hostile.Name) != (outOfLine != 0) {
				t.Fatalf("%d out-of-line rows", outOfLine)
			}
		})
	}
}

func TestStreamColumnsZeroAlloc(t *testing.T) {
	for _, shape := range cw.Shapes {
		snapshot := openShape(t, shape, 5000)
		statement, err := query.PrepareStatement("SELECT " + columnList(shape.Cols) + " FROM docs")
		if err != nil {
			t.Fatal(err)
		}
		var exec query.Exec
		writer := NewStreamWriter(shape.Cols, StreamOptions{})
		var buf []byte
		run := func() {
			writer.Reset(shape.Cols, buf[:0])
			if served, err := statement.StreamColumns(&exec, query.FromFile(snapshot), nil, writer); err != nil || !served {
				t.Fatal(served, err)
			}
			buf = writer.Finish()
		}
		run()
		if n := testing.AllocsPerRun(20, run); n != 0 {
			t.Errorf("%s: %v allocs per scan", shape.Name, n)
		}
		exec.Release()
	}
}

// TestStreamColumnsDuplicateOutputs repeats a stored column in the output.
func TestStreamColumnsDuplicateOutputs(t *testing.T) {
	snapshot := openShape(t, cw.Shapes[0], 300)
	statement, err := query.PrepareStatement("SELECT c0, id, c0 FROM docs")
	if err != nil {
		t.Fatal(err)
	}
	var exec query.Exec
	defer exec.Release()
	writer := NewStreamWriter(3, StreamOptions{})
	if served, err := statement.StreamColumns(&exec, query.FromFile(snapshot), nil, writer); err != nil || !served {
		t.Fatal(served, err)
	}
	var dec Decoder
	if _, err := dec.Decode(writer.Finish()); err != nil {
		t.Fatal(err)
	}
	first, id, last := dec.View(0).Ints(), dec.View(1).Strings(), dec.View(2).Ints()
	for r := range dec.Rows() {
		if want := fmt.Sprintf("k-%09d", r); first[r] != int64(1_000_000+r) || last[r] != first[r] || string(id.At(r)) != want {
			t.Fatalf("row %d = %d %s %d", r, first[r], id.At(r), last[r])
		}
	}
}
