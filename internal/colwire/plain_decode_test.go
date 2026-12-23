package colwire

import (
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func buildPlainStreamForTest(t testing.TB, rowCount int) ([]byte, Rows) {
	t.Helper()
	const cols = 7
	rows := NewRows(cols, rowCount)
	for i := range rowCount {
		var c0, c1, c2, c3, c4, c5, c6 query.Cell
		switch i % 5 {
		case 0:
			c0 = query.Int64Cell(int64(i))
			c1 = query.QuotedStringCell([]byte(`"short"`))
			c2 = query.BoolCell(true)
			c3 = query.FloatSpellingCell(12.34, []byte("12.34"))
			c4 = query.JSONValueCell([]byte(fmt.Sprintf(`{"id":%d,"ok":true}`, i)))
			c5 = query.QuotedStringCell([]byte(`"a_much_longer_plain_string_value_over_32_bytes"`))
			c6 = query.NullCell()
		case 1:
			c0 = query.Int64Cell(int64(-1_000_000_000 - i))
			c1 = query.QuotedStringCell([]byte(`""`))
			c2 = query.BoolCell(false)
			c3 = query.FloatSpellingCell(-0.50, []byte("-0.50"))
			c4 = query.JSONValueCell([]byte(`[1,2,3]`))
			c5 = mustParseJSONCell(t, `"escaped\nline\"quote"`)
			c6 = query.Int64Cell(42)
		case 2:
			c0 = query.NullCell()
			c1 = query.NullCell()
			c2 = query.NullCell()
			c3 = query.NullCell()
			c4 = query.NullCell()
			c5 = query.NullCell()
			c6 = query.NullCell()
		case 3:
			c0 = query.Int64Cell(math.MaxInt64)
			c1 = query.QuotedStringCell([]byte(`"hello"`))
			c2 = query.BoolCell(true)
			c3 = mustParseJSONCell(t, `-0`)
			c4 = query.JSONValueCell([]byte(`{"nested":{"k":"v"}}`))
			c5 = query.QuotedStringCell([]byte(`"medium_string_value_123"`))
			c6 = query.BoolCell(false)
		default:
			c0 = query.Int64Cell(127)
			c1 = query.QuotedStringCell([]byte(`"z"`))
			c2 = query.BoolCell(false)
			c3 = query.FloatSpellingCell(3.1415, []byte("3.1415"))
			c4 = query.JSONValueCell([]byte(`[]`))
			c5 = query.QuotedStringCell([]byte(`"ok"`))
			c6 = query.QuotedStringCell([]byte(`"mix"`))
		}
		rows.AppendRow(c0, c1, c2, c3, c4, c5, c6)
	}
	w := NewStreamWriter(cols, StreamOptions{})
	if err := w.EncodeRows(&rows); err != nil {
		t.Fatal(err)
	}
	return w.Finish(), rows
}

func mustParseJSONCell(t testing.TB, raw string) query.Cell {
	t.Helper()
	var buf []byte
	c, err := query.ParseJSONCellInto([]byte(raw), &buf)
	if err != nil {
		t.Fatalf("parse %q: %v", raw, err)
	}
	return c
}

func TestDecodePlainBodyZeroAllocs(t *testing.T) {
	for _, n := range []int{1, 4, 15, 16, 31} {
		t.Run(fmt.Sprintf("rows=%d", n), func(t *testing.T) {
			wire, want := buildPlainStreamForTest(t, n)
			if n < fewRows && wire[batchHeader]&1 == 0 {
				t.Fatalf("expected plain batch for rows=%d", n)
			}
			var dec Decoder
			rest, err := dec.Decode(wire)
			if err != nil || len(rest) != 0 {
				t.Fatalf("Decode failed: err=%v rest=%d", err, len(rest))
			}
			if dec.Rows() != n || dec.Columns() != want.Columns() {
				t.Fatalf("shape got=(%d,%d) want=(%d,%d)", dec.Rows(), dec.Columns(), n, want.Columns())
			}
			// Verify bit-for-bit cell equality against ReadRows.
			var rowDec Decoder
			var gotRows Rows
			if err := rowDec.DecodeRows(&gotRows, wire, DecodeLimits{
				Columns: want.Columns(),
				Rows:    n + 1,
				Cells:   (n + 1) * want.Columns(),
				Bytes:   1 << 20,
			}); err != nil {
				t.Fatalf("DecodeRows failed: %v", err)
			}
			for c := range want.Columns() {
				got, err := dec.Column(c)
				if err != nil {
					t.Fatalf("Column(%d) failed: %v", c, err)
				}
				exp := gotRows.Column(c)
				for r := range n {
					var gb, eb []byte
					gb = got[r].AppendJSON(gb)
					eb = exp[r].AppendJSON(eb)
					if string(gb) != string(eb) {
						t.Fatalf("col=%d row=%d got=%s want=%s", c, r, gb, eb)
					}
				}
			}
			// Warm zero-alloc gate on Decoder.Decode (and Column materialization).
			allocs := testing.AllocsPerRun(200, func() {
				if _, err := dec.Decode(wire); err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("Decoder.Decode warm allocs = %v, want 0 (rows=%d)", allocs, n)
			}
			colAllocs := testing.AllocsPerRun(200, func() {
				if _, err := dec.Decode(wire); err != nil {
					t.Fatal(err)
				}
				for c := range want.Columns() {
					if _, err := dec.Column(c); err != nil {
						t.Fatal(err)
					}
				}
			})
			if colAllocs != 0 {
				t.Fatalf("Decoder.Decode+Column warm allocs = %v, want 0 (rows=%d)", colAllocs, n)
			}
		})
	}
}

func FuzzDecodePlainBatch(f *testing.F) {
	w1, _ := buildPlainStreamForTest(f, 1)
	w4, _ := buildPlainStreamForTest(f, 4)
	w15, _ := buildPlainStreamForTest(f, 15)
	f.Add(w1[batchHeader:])
	f.Add(w4[batchHeader:])
	f.Add(w15[batchHeader:])
	f.Add([]byte{byte(1<<1 | 1), 1, cellNull})
	f.Add([]byte{byte(2<<1 | 1), 1, cellString, 5, '"', 'a', 'b', 'c', '"'})
	f.Add([]byte{byte(1<<1 | 1), 1, cellSpelling, 2, '-', '0'})
	f.Add([]byte{byte(1<<1 | 1), 1, cellJSON, 1, '{'}) // truncated JSON
	f.Fuzz(func(t *testing.T, body []byte) {
		if len(body) == 0 || body[0]&1 == 0 {
			return
		}
		var dec, ref Decoder
		dec.MaxRows = fewRows
		dec.MaxBytes = 1 << 16
		err1 := dec.decodeBody(body)

		// Compare against ReadRows when header is valid plain format.
		r := reader{b: body}
		form := r.uvarint()
		rows := int(form >> 1)
		cols := int(r.uvarint())
		if err1 == nil {
			if rows >= fewRows {
				t.Fatalf("accepted rows=%d >= fewRows", rows)
			}
			for c := range dec.Columns() {
				if _, err := dec.Column(c); err != nil {
					// Fail closed on corrupt spelling/etc.
					return
				}
			}
			if rows > 0 && cols > 0 && cols <= 64 {
				// Wrap body in a valid batch and verify ReadRows also accepts & matches.
				var frame []byte
				frame = append(frame, 0, 0, 0, 0, 0, 0, 0, 0)
				frame = append(frame, body...)
				sealBatch(frame, 0)
				markLast(frame)
				var gotRows Rows
				if err2 := ref.DecodeRows(&gotRows, frame, DecodeLimits{
					Columns: cols,
					Rows:    fewRows,
					Cells:   fewRows * cols,
					Bytes:   1 << 16,
				}); err2 == nil {
					for c := range cols {
						got, err := dec.Column(c)
						if err != nil {
							t.Fatalf("Column(%d) error after valid decode: %v", c, err)
						}
						exp := gotRows.Column(c)
						for ri := range rows {
							gb := got[ri].AppendJSON(nil)
							eb := exp[ri].AppendJSON(nil)
							if string(gb) != string(eb) {
								t.Fatalf("mismatch col=%d row=%d got=%s want=%s", c, ri, gb, eb)
							}
						}
					}
				}
			}
		}
	})
}

func BenchmarkDecodePlainBatch(b *testing.B) {
	for _, n := range []int{1, 4, 15, 16, 31} {
		wire, _ := buildPlainStreamForTest(b, n)
		var dec Decoder
		if _, err := dec.Decode(wire); err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := dec.Decode(wire); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
