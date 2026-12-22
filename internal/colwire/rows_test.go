package colwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
)

func mustCell(t testing.TB, raw string) query.Cell {
	t.Helper()
	cell, err := query.ParseJSONCell([]byte(raw))
	if err != nil {
		t.Fatalf("%s: %v", raw, err)
	}
	return cell
}

// mixedRows holds every value kind, NULLs, dictionaries, templates and
// spellings the typed sets cannot hold.
func mixedRows(t testing.TB, n int) Rows {
	t.Helper()
	rnd := rand.New(rand.NewPCG(1, 2))
	odd := []string{`1e400`, `"a\u00e9\n"`, `-0`, `1.50`, `[1,{"a":null}]`, `{"k":"v"}`, `true`, `12345678901234567890`, `""`}
	rows := NewRows(6, n)
	for i := range n {
		row := []query.Cell{
			mustCell(t, fmt.Sprint(i)),
			mustCell(t, fmt.Sprintf("%d.%02d", rnd.IntN(999), rnd.IntN(100))),
			mustCell(t, fmt.Sprintf(`"status-%d"`, i%3)),
			mustCell(t, fmt.Sprintf(`"2026-01-02T03:%02d:%02dZ"`, i/60%60, i%60)),
			mustCell(t, odd[rnd.IntN(len(odd))]),
			query.NullCell(),
		}
		if i%5 == 0 {
			row[1] = query.NullCell()
		}
		rows.AppendRow(row...)
	}
	return rows
}

func encodeRows(t testing.TB, rows *Rows, batch int) []byte {
	t.Helper()
	w := NewStreamWriter(rows.Columns(), StreamOptions{BatchRows: batch})
	if err := w.EncodeRows(rows); err != nil {
		t.Fatal(err)
	}
	return bytes.Clone(w.Finish())
}

func requireSameRows(t testing.TB, got, want *Rows) {
	t.Helper()
	if got.Len() != want.Len() || got.Columns() != want.Columns() {
		t.Fatalf("got %d rows of %d columns, want %d of %d", got.Len(), got.Columns(), want.Len(), want.Columns())
	}
	for r := range want.Len() {
		for c := range want.Columns() {
			g, w := got.Cell(r, c), want.Cell(r, c)
			if g.Kind() != w.Kind() || g.String() != w.String() {
				t.Fatalf("row %d column %d: got %s, want %s", r, c, g, w)
			}
		}
	}
}

func rowLimits(columns int) DecodeLimits {
	return DecodeLimits{Columns: columns, Rows: 1 << 20, Cells: 1 << 22, Bytes: 1 << 26}
}

func TestDecodeRowsRoundTrip(t *testing.T) {
	var dec Decoder
	var got Rows
	for _, n := range []int{0, 1, 2, 31, 500, 2000} {
		want := mixedRows(t, n)
		for _, batch := range []int{7, 256, 4096} {
			if err := dec.DecodeRows(&got, encodeRows(t, &want, batch), rowLimits(6)); err != nil {
				t.Fatalf("%d rows, batches of %d: %v", n, batch, err)
			}
			requireSameRows(t, &got, &want)
		}
	}
}

// TestDecodeRowsDetach keeps a result alive while its decoder decodes others.
func TestDecodeRowsDetach(t *testing.T) {
	var dec Decoder
	first := mixedRows(t, 300)
	var got Rows
	if err := dec.DecodeRows(&got, encodeRows(t, &first, 64), rowLimits(6)); err != nil {
		t.Fatal(err)
	}
	dec.Detach()
	for i := range 3 {
		other := mixedRows(t, 200+i)
		var next Rows
		if err := dec.DecodeRows(&next, encodeRows(t, &other, 64), rowLimits(6)); err != nil {
			t.Fatal(err)
		}
	}
	requireSameRows(t, &got, &first)
}

func TestDecodeRowsLimits(t *testing.T) {
	rows := mixedRows(t, 300)
	stream := encodeRows(t, &rows, 64)
	var dec Decoder
	var got Rows
	for name, limits := range map[string]DecodeLimits{
		"columns": {Columns: 5, Rows: 300, Cells: 1800, Bytes: 1 << 26},
		"rows":    {Columns: 6, Rows: 299, Cells: 1800, Bytes: 1 << 26},
		"cells":   {Columns: 6, Rows: 300, Cells: 1799, Bytes: 1 << 26},
		"bytes":   {Columns: 6, Rows: 300, Cells: 1800, Bytes: 100},
	} {
		if err := dec.DecodeRows(&got, stream, limits); !errors.Is(err, ErrCorrupt) || got.Len() != 0 {
			t.Fatalf("%s: %d rows, %v", name, got.Len(), err)
		}
	}
	if err := dec.DecodeRows(&got, stream, DecodeLimits{Columns: 6, Rows: 300, Cells: 1800, Bytes: 1 << 26}); err != nil {
		t.Fatal(err)
	}
	requireSameRows(t, &got, &rows)
	for i := range stream {
		if err := dec.DecodeRows(&got, stream[:i], rowLimits(6)); err == nil && got.Len() >= rows.Len() {
			t.Fatalf("a stream cut at %d decoded whole", i)
		}
		bad := bytes.Clone(stream)
		bad[i] ^= 0x41
		if err := dec.DecodeRows(&got, bad, rowLimits(6)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("byte %d changed: %v", i, err)
		}
	}
}

func TestRowsOperations(t *testing.T) {
	rows := mixedRows(t, 10)
	picked := rows.Select([]int{9, 0, 4})
	var appended Rows
	appended.AppendRange(&rows, 9, 10)
	appended.AppendRange(&rows, 0, 1)
	appended.AppendRow(rows.Row(nil, 4)...)
	requireSameRows(t, &picked, &appended)

	// Appending to a slice must not write into the result it came from.
	head := rows.Slice(0, 2)
	head.AppendRange(&rows, 9, 10)
	want := mixedRows(t, 10)
	requireSameRows(t, &rows, &want)

	dropped := rows.DropColumn(2)
	if dropped.Columns() != 5 || rows.Columns() != 6 {
		t.Fatalf("columns %d and %d", dropped.Columns(), rows.Columns())
	}
	if got := dropped.Cell(3, 2); got.String() != want.Cell(3, 3).String() {
		t.Fatal(got)
	}
	clone := rows.Clone()
	rows.Reset(6)
	requireSameRows(t, &clone, &want)
}

func TestRowsAllocs(t *testing.T) {
	want := mixedRows(t, 300)
	for c := range want.Columns() { // the escaped and out-of-range spellings parse
		if c == 4 {
			want.SetColumn(c, want.Column(0))
		}
	}
	w := NewStreamWriter(6, StreamOptions{BatchRows: 128})
	var (
		dec Decoder
		got Rows
		buf []byte
	)
	run := func() {
		w.Reset(6, buf[:0])
		if err := w.EncodeRows(&want); err != nil {
			t.Fatal(err)
		}
		buf = w.Finish()
		if err := dec.DecodeRows(&got, buf, rowLimits(6)); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		run()
	}
	if n := testing.AllocsPerRun(50, run); n != 0 {
		t.Fatalf("%v allocs", n)
	}
	requireSameRows(t, &got, &want)
}

// FuzzDecodeRows feeds a reply decoder arbitrary streams. Each input also runs
// with its checksums made right, so mutations reach the value decoders.
func FuzzDecodeRows(f *testing.F) {
	for i, s := range cw.Shapes {
		rows := RowsOf(cw.Rows(s, 40, 1)...)
		f.Add(encodeRows(f, &rows, 1+i*16), uint8(s.Cols))
		few := rows.Slice(0, 1+i)
		f.Add(encodeRows(f, &few, 1+i*16), uint8(s.Cols))
	}
	f.Fuzz(func(t *testing.T, data []byte, columns uint8) {
		sealed := bytes.Clone(data)
		for rest := sealed; len(rest) >= batchHeader; {
			size := binary.LittleEndian.Uint32(rest)
			end := batchHeader + int(size&^lastBatch)
			if end > len(rest) {
				break
			}
			sealBatch(rest[:end], 0)
			if size&lastBatch != 0 {
				markLast(rest)
			}
			rest = rest[end:]
		}
		limits := DecodeLimits{Columns: int(columns), Rows: 1 << 12, Cells: 1 << 14, Bytes: 1 << 20}
		var dec Decoder
		var rows Rows
		for _, stream := range [][]byte{data, sealed} {
			if err := dec.DecodeRows(&rows, stream, limits); err != nil {
				if !errors.Is(err, ErrCorrupt) || rows.Len() != 0 {
					t.Fatalf("refused stream: %v with %d rows", err, rows.Len())
				}
				continue
			}
			if rows.Len() > limits.Rows || rows.Len()*rows.Columns() > limits.Cells {
				t.Fatalf("%d rows of %d columns pass the limits", rows.Len(), rows.Columns())
			}
			var text []byte
			for c := range rows.Columns() {
				for _, cell := range rows.Column(c) {
					text = cell.AppendJSON(text[:0])
				}
			}
		}
		dec.Detach()
	})
}

// A result under 16 rows travels as plain cells, which both readers give back
// as they were.
func TestPlainBatches(t *testing.T) {
	inputs := []Rows{mixedRows(t, 40)}
	for _, s := range cw.Shapes {
		inputs = append(inputs, RowsOf(cw.Rows(s, 40, 3)...))
	}
	limitsOf := func(rows *Rows) DecodeLimits { return rowLimits(rows.Columns()) }
	for _, input := range inputs {
		for from := 0; from < 20; from += 4 {
			for n := 1; n <= fewRows; n++ {
				want := input.Slice(from, from+n)
				wire := encodeRows(t, &want, 4096)
				if plain := wire[batchHeader]&1 != 0; plain != (n < fewRows) {
					t.Fatalf("%d rows: plain %v", n, plain)
				}
				var dec Decoder
				var got Rows
				if err := dec.DecodeRows(&got, wire, limitsOf(&want)); err != nil {
					t.Fatal(err)
				}
				requireSameRows(t, &got, &want)
				if rest, err := dec.Decode(wire); err != nil || len(rest) != 0 {
					t.Fatal(rest, err)
				}
				for c := range want.Columns() {
					cells, err := dec.Column(c)
					if err != nil {
						t.Fatal(err)
					}
					for r := range cells {
						if g, w := cells[r].AppendJSON(nil), want.Column(c)[r].AppendJSON(nil); !bytes.Equal(g, w) {
							t.Fatalf("column %d row %d = %s, want %s", c, r, g, w)
						}
					}
				}
			}
		}
	}
}

func TestPlainBatchRefusesDamage(t *testing.T) {
	good := mixedRows(t, 5)
	body := encodeRows(t, &good, 4096)[batchHeader:]
	limits := rowLimits(good.Columns())
	decode := func(body []byte) error {
		stream := append(make([]byte, batchHeader), body...)
		sealBatch(stream, 0)
		markLast(stream)
		var dec Decoder
		var rows Rows
		err := dec.DecodeRows(&rows, stream, limits)
		if err != nil && (!errors.Is(err, ErrCorrupt) || rows.Len() != 0) {
			t.Fatalf("%v with %d rows", err, rows.Len())
		}
		dec.Decode(stream)
		return err
	}
	for cut := range body {
		if decode(body[:cut]) == nil {
			t.Fatalf("a body cut at %d decodes", cut)
		}
	}
	if decode(append(bytes.Clone(body), 0)) == nil {
		t.Fatal("a body with a byte too many decodes")
	}
	for i := range body {
		for v := range 256 {
			bad := bytes.Clone(body)
			bad[i] = byte(v)
			decode(bad)
		}
	}
}

// A short result under Small is never larger than its plain form, and shrinks
// where its columns repeat a pattern.
func TestSmallKeepsTheSmallerForm(t *testing.T) {
	for n := 1; n < 2*fewRows; n++ {
		var rows Rows
		for i := range n {
			rows.AppendRow(
				query.QuotedStringCell(fmt.Appendf(nil, `"customer-%07d"`, i*7919)),
				query.Int64Cell(int64(i%9)),
				query.QuotedStringCell(fmt.Appendf(nil, `"%c"`, 'a'+rune(i*i%26))),
			)
		}
		plain := encodeRows(t, &rows, 4096)
		w := NewStreamWriter(rows.Columns(), StreamOptions{Options: Options{LZ4: true}, Small: true})
		for range 2 { // the writer is reused
			w.Reset(rows.Columns(), nil)
			if err := w.EncodeRows(&rows); err != nil {
				t.Fatal(err)
			}
			small := w.Finish()
			if len(small) > len(plain) || n == fewRows-1 && 2*len(small) > len(plain) {
				t.Fatalf("%d rows take %d bytes, %d in the default form", n, len(small), len(plain))
			}
			var dec Decoder
			var got Rows
			if err := dec.DecodeRows(&got, small, DecodeLimits{Columns: 3, Rows: 64, Cells: 256, Bytes: 1 << 16}); err != nil {
				t.Fatal(n, err)
			}
			requireSameRows(t, &got, &rows)
		}
	}
}
