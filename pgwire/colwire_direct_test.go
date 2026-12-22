package pgwire

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

type cwFixture struct {
	name    string
	cols    []column
	formats []int16
	wire    []byte
}

func encodeFixtureBatch(t testing.TB, cols []column, rows int, fn func(enc *colwire.Encoder, r int)) []byte {
	t.Helper()
	enc := colwire.NewEncoder(len(cols), colwire.Options{Shred: true})
	for r := range rows {
		fn(enc, r)
		enc.EndRow()
	}
	return enc.AppendBatch(nil)
}

func buildPGDirectFixtures(t testing.TB, rows int) []cwFixture {
	t.Helper()
	statuses := [][]byte{[]byte(`"ok"`), []byte(`"slow"`), []byte(`"error"`), []byte(`"queued"`)}
	regions := [][]byte{[]byte(`"us-east-1"`), []byte(`"us-west-2"`), []byte(`"eu-west-1"`)}
	tsVals := [][]byte{[]byte(`"2026-12-22T12:34:56.789Z"`), []byte(`"2026-12-22T13:00:00Z"`)}
	return []cwFixture{
		{
			name:    "int",
			cols:    []column{{name: "id", typ: typeInt8}, {name: "n", typ: typeInt4}, {name: "s", typ: typeInt2}},
			formats: []int16{formatText, formatText, formatText},
			wire: encodeFixtureBatch(t, []column{{}, {}, {}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.Int64Cell(int64(r)*17-100))
				enc.AppendCell(1, query.Int64Cell(int64(r%10000)))
				enc.AppendCell(2, query.Int64Cell(int64(r%100)))
			}),
		},
		{
			name:    "int_binary",
			cols:    []column{{name: "id", typ: typeInt8}, {name: "n", typ: typeInt4}, {name: "s", typ: typeInt2}},
			formats: []int16{formatBinary, formatBinary, formatBinary},
			wire: encodeFixtureBatch(t, []column{{}, {}, {}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.Int64Cell(int64(r)*17-100))
				enc.AppendCell(1, query.Int64Cell(int64(r%10000)))
				enc.AppendCell(2, query.Int64Cell(int64(r%100)))
			}),
		},
		{
			name: "mixed",
			cols: []column{
				{name: "id", typ: typeInt8},
				{name: "ok", typ: typeBool},
				{name: "status", typ: typeText},
				{name: "price", typ: typeNumeric},
				{name: "opt", typ: typeInt8},
			},
			formats: []int16{formatText, formatText, formatText, formatText, formatText},
			wire: encodeFixtureBatch(t, []column{{}, {}, {}, {}, {}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.Int64Cell(int64(r)))
				if r%2 == 1 {
					enc.AppendCell(1, query.NullCell())
				} else {
					enc.AppendSpelling(1, []byte("true"))
				}
				enc.AppendCell(2, query.QuotedStringCell(statuses[r%len(statuses)]))
				enc.AppendSpelling(3, fmt.Appendf(nil, "%d.%02d", r+1, r%100))
				if r%3 == 0 {
					enc.AppendCell(4, query.NullCell())
				} else {
					enc.AppendCell(4, query.Int64Cell(int64(r*3)))
				}
			}),
		},
		{
			name:    "json_shapes",
			cols:    []column{{name: "doc", typ: typeJSON}},
			formats: []int16{formatText},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendSpelling(0, fmt.Appendf(nil, `{"id":%d,"ok":%t,"status":%s,"region":%s}`,
					r, r%2 == 0, statuses[r%len(statuses)], regions[r%len(regions)]))
			}),
		},
		{
			name:    "jsonb_binary_shapes",
			cols:    []column{{name: "doc", typ: typeJSONB}},
			formats: []int16{formatBinary},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendSpelling(0, fmt.Appendf(nil, `{"id":%d,"ok":%t,"status":%s,"region":%s}`,
					r, r%2 == 0, statuses[r%len(statuses)], regions[r%len(regions)]))
			}),
		},
		{
			name:    "count",
			cols:    []column{{name: "count", typ: typeInt8}},
			formats: []int16{formatText},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.Int64Cell(int64(42+r)))
			}),
		},
		{
			name:    "timestamp",
			cols:    []column{{name: "ts", typ: typeTimestamptz}},
			formats: []int16{formatText},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.QuotedStringCell(tsVals[r%len(tsVals)]))
			}),
		},
		{
			name:    "timestamp_binary",
			cols:    []column{{name: "ts", typ: typeTimestamptz}},
			formats: []int16{formatBinary},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.QuotedStringCell(tsVals[r%len(tsVals)]))
			}),
		},
		{
			name:    "two_strings",
			cols:    []column{{name: "status", typ: typeText}, {name: "region", typ: typeText}},
			formats: []int16{formatText, formatText},
			wire: encodeFixtureBatch(t, []column{{}, {}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.QuotedStringCell(statuses[r%len(statuses)]))
				enc.AppendCell(1, query.QuotedStringCell(regions[r%len(regions)]))
			}),
		},
	}
}

func encodeViaRowEncoder(t testing.TB, dec *colwire.Decoder, enc *rowEncoder, dst []byte, cols []column, formats []int16) []byte {
	t.Helper()
	enc.reset(cols, formats)
	defer enc.release()
	for c := range cols {
		cells, err := dec.Column(c)
		if err != nil {
			t.Fatal(err)
		}
		enc.cols[c].cells = cells
	}
	for r := range dec.Rows() {
		var err error
		if dst, err = enc.appendRow(dst, r); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

func TestColwireDirectMatchesRowEncoder(t *testing.T) {
	var dec colwire.Decoder
	var cw ColwireDataRowWriter
	var re rowEncoder
	var got, want []byte

	for _, rows := range []int{1, 32, 257} {
		for _, fx := range buildPGDirectFixtures(t, rows) {
			t.Run(fmt.Sprintf("%s/rows=%d", fx.name, rows), func(t *testing.T) {
				if _, err := dec.Decode(fx.wire); err != nil {
					t.Fatal(err)
				}
				var err error
				got, err = cw.AppendBatch(got[:0], &dec, fx.cols, fx.formats)
				if err != nil {
					t.Fatalf("direct: %v", err)
				}
				want = encodeViaRowEncoder(t, &dec, &re, want[:0], fx.cols, fx.formats)
				if !bytes.Equal(got, want) {
					t.Fatalf("DataRow bytes differ:\n got (%d B): %q\nwant (%d B): %q", len(got), got, len(want), want)
				}
			})
		}
	}

	// Verify mid-batch fallback (exponent numeric at row 5) matches rowEncoder
	// byte-for-byte with zero duplicate rows.
	t.Run("mid_batch_exponent_fallback", func(t *testing.T) {
		cols := []column{{name: "id", typ: typeInt8}, {name: "n", typ: typeNumeric}}
		formats := []int16{formatText, formatText}
		wire := encodeFixtureBatch(t, cols, 12, func(enc *colwire.Encoder, r int) {
			enc.AppendCell(0, query.Int64Cell(int64(r)))
			if r == 5 {
				enc.AppendSpelling(1, []byte(`1.25e3`))
			} else {
				enc.AppendSpelling(1, []byte(`42.50`))
			}
		})
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		var err error
		got, err = cw.AppendBatch(got[:0], &dec, cols, formats)
		if err != nil {
			t.Fatal(err)
		}
		want = encodeViaRowEncoder(t, &dec, &re, want[:0], cols, formats)
		if !bytes.Equal(got, want) {
			t.Fatalf("mid-batch fallback mismatch:\n got (%d B): %q\nwant (%d B): %q", len(got), got, len(want), want)
		}
	})
}

func TestColwireDirectZeroAllocs(t *testing.T) {
	var dec colwire.Decoder
	var cw ColwireDataRowWriter
	dst := make([]byte, 0, 256<<10)
	for _, fx := range buildPGDirectFixtures(t, 128) {
		t.Run(fx.name, func(t *testing.T) {
			if _, err := dec.Decode(fx.wire); err != nil {
				t.Fatal(err)
			}
			var err error
			if dst, err = cw.AppendBatch(dst[:0], &dec, fx.cols, fx.formats); err != nil {
				t.Fatal(err)
			}
			allocs := testing.AllocsPerRun(100, func() {
				if _, err := dec.Decode(fx.wire); err != nil {
					t.Fatal(err)
				}
				dst, err = cw.AppendBatch(dst[:0], &dec, fx.cols, fx.formats)
				if err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm decode+AppendBatch allocs = %v, want 0", fx.name, allocs)
			}
		})
	}
}

func BenchmarkColwireToPGWire(b *testing.B) {
	for _, rows := range []int{1, 32, 1024, 4096} {
		for _, fx := range buildPGDirectFixtures(b, rows) {
			switch fx.name {
			case "int", "mixed", "json_shapes", "count", "timestamp", "two_strings":
			default:
				continue
			}
			b.Run(fmt.Sprintf("%s/rows=%d/before", fx.name, rows), func(b *testing.B) {
				var dec colwire.Decoder
				var re rowEncoder
				dst := make([]byte, 0, 512<<10)
				if _, err := dec.Decode(fx.wire); err != nil {
					b.Fatal(err)
				}
				dst = encodeViaRowEncoder(b, &dec, &re, dst[:0], fx.cols, fx.formats)
				wireBytes := len(dst)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if _, err := dec.Decode(fx.wire); err != nil {
						b.Fatal(err)
					}
					dst = encodeViaRowEncoder(b, &dec, &re, dst[:0], fx.cols, fx.formats)
				}
				b.StopTimer()
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
				b.ReportMetric(float64(wireBytes)/float64(rows), "wireB/row")
			})
			b.Run(fmt.Sprintf("%s/rows=%d/after", fx.name, rows), func(b *testing.B) {
				var dec colwire.Decoder
				var cw ColwireDataRowWriter
				dst := make([]byte, 0, 512<<10)
				if _, err := dec.Decode(fx.wire); err != nil {
					b.Fatal(err)
				}
				var err error
				dst, err = cw.AppendBatch(dst[:0], &dec, fx.cols, fx.formats)
				if err != nil {
					b.Fatal(err)
				}
				wireBytes := len(dst)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if _, err := dec.Decode(fx.wire); err != nil {
						b.Fatal(err)
					}
					dst, err = cw.AppendBatch(dst[:0], &dec, fx.cols, fx.formats)
					if err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
				b.ReportMetric(float64(wireBytes)/float64(rows), "wireB/row")
			})
		}
	}
}
