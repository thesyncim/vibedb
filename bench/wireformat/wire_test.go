package wireformat

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/compress"
	"github.com/apache/arrow/go/v15/arrow/memory"
	"github.com/thesyncim/vibedb/internal/colwire"
	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
)

// TestWireFormatTable prints B/row, encode and decode CPU ns/row, and allocs
// per batch for every format on every shape, measured back to back. It runs
// only with WIRE_TABLE=1 (and -timeout large enough):
//
//	WIRE_TABLE=1 WIRE_ITERS=200 go test -run TestWireFormatTable -v -timeout 3600s
//
// Encode input: colwire and JSON take the query cells a shard cursor yields;
// Arrow and ClickHouse take already-typed Go values. Decode output: colwire
// and JSON produce a result cell per value; Arrow and ClickHouse read every
// value through their column accessors.
func TestWireFormatTable(t *testing.T) {
	if os.Getenv("WIRE_TABLE") == "" {
		t.Skip("set WIRE_TABLE=1")
	}
	iters := 100
	if v := os.Getenv("WIRE_ITERS"); v != "" {
		fmt.Sscan(v, &iters)
	}
	const rows = 4096
	var lines []string
	for _, s := range cw.Shapes {
		spelled := cw.Spelled(s, rows, 5)
		cells := cw.Cells(spelled)
		typed := Typed(s, spelled)
		for _, f := range formats(s, cells, typed) {
			size, enc, encAllocs := measure(iters, f.encode)
			_, dec, decAllocs := measure(iters, f.decode)
			lines = append(lines, fmt.Sprintf("| %-10s | %-20s | %7.2f | %8.1f | %8.1f | %6.0f | %6.0f |",
				s.Name, f.name, float64(size)/rows, enc/rows, dec/rows, encAllocs, decAllocs))
		}
	}
	t.Logf("\n| shape | format | B/row | enc cpu-ns/row | dec cpu-ns/row | enc allocs | dec allocs |\n|---|---|---|---|---|---|---|\n%s",
		strings.Join(lines, "\n"))
}

type format struct {
	name   string
	encode func() int // returns encoded bytes
	decode func() int
}

func formats(s cw.Shape, cells [][]query.Cell, typed []Column) []format {
	var out []format

	jsonBuf := cw.AppendJSONRows(nil, cells)
	jsonCols := make([][]query.Cell, s.Cols)
	for i := range jsonCols {
		jsonCols[i] = make([]query.Cell, len(cells))
	}
	var scratch []byte
	out = append(out, format{"json rows (today)",
		func() int { jsonBuf = cw.AppendJSONRows(jsonBuf[:0], cells); return len(jsonBuf) },
		func() int {
			if err := cw.DecodeJSONRows(jsonBuf, jsonCols, &scratch); err != nil {
				panic(err)
			}
			return len(jsonBuf)
		}})

	for _, mode := range []struct {
		name string
		opts colwire.Options
	}{{"colwire", colwire.Options{}}, {"colwire+lz4", colwire.Options{LZ4: true}},
		{"colwire+shred", colwire.Options{Shred: true}}, {"colwire+shred+lz4", colwire.Options{Shred: true, LZ4: true}}} {
		if mode.opts.Shred && s.Name != "jsondoc" {
			continue // no other shape has objects
		}
		enc := colwire.NewEncoder(s.Cols, mode.opts)
		var buf []byte
		var dec colwire.Decoder
		encode := func() int {
			for _, row := range cells {
				for c, cell := range row {
					enc.AppendCell(c, cell)
				}
				enc.EndRow()
			}
			buf = enc.AppendBatch(buf[:0])
			return len(buf)
		}
		encode()
		out = append(out, format{mode.name + " (cells)", encode, func() int {
			if _, err := dec.Decode(buf); err != nil {
				panic(err)
			}
			for c := 0; c < dec.Columns(); c++ {
				if _, err := dec.Column(c); err != nil {
					panic(err)
				}
			}
			return len(buf)
		}})
		out = append(out, format{mode.name + " (views)", encode, func() int {
			if _, err := dec.Decode(buf); err != nil {
				panic(err)
			}
			touchViews(&dec)
			return len(buf)
		}})
	}

	for _, codec := range []string{"", "lz4", "zstd"} {
		enc := NewArrowEncoder(typed, codec)
		mem := memory.NewGoAllocator()
		var buf []byte
		encode := func() int { buf = enc.Encode(typed); return len(buf) }
		encode()
		name := "arrow ipc"
		if codec != "" {
			name += "+" + codec
		}
		out = append(out, format{name, encode, func() int { ArrowDecode(mem, buf); return len(buf) }})
	}

	for _, m := range []struct {
		name   string
		method compress.Method
	}{{"clickhouse+lz4", compress.LZ4}, {"clickhouse+zstd", compress.ZSTD}} {
		enc := NewCHEncoder(typed, m.method)
		dec := NewCHDecoder(typed)
		var buf []byte
		encode := func() int { buf = append(buf[:0], enc.Encode(typed)...); return len(buf) }
		encode()
		rows := len(cells)
		out = append(out, format{m.name, encode, func() int { dec.Decode(buf, rows); return len(buf) }})
	}
	return out
}

func cpuNow() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// measure runs f iters times after a warm-up and returns its last result,
// CPU ns per call, and allocations per call.
func measure(iters int, f func() int) (int, float64, float64) {
	size := f()
	allocs := testing.AllocsPerRun(3, func() { f() })
	start := cpuNow()
	for range iters {
		size = f()
	}
	return size, float64((cpuNow() - start).Nanoseconds()) / float64(iters), allocs
}

// touchViews reads every value through the typed views, as touchArrow does.
func touchViews(d *colwire.Decoder) int64 {
	var sum int64
	for c := 0; c < d.Columns(); c++ {
		v := d.View(c)
		if err := d.ExpandAll(v); err != nil {
			panic(err)
		}
		for _, x := range v.Ints() {
			sum += x
		}
		for _, x := range v.Bools() {
			sum += x
		}
		m, _ := v.Decimals()
		for _, x := range m {
			sum += x
		}
		for _, s := range []*colwire.Strings{v.Strings(), v.Spelled()} {
			for i := 0; i < s.Len(); i++ {
				sum += int64(len(s.At(i)))
			}
		}
		// Decode and ExpandAll already unpacked every nested column.
		if j := v.JSON(); j != nil {
			sum += int64(j.Len())
		}
	}
	return sum
}

// TestStreamSizes compares sizes on streams of many batches, where each format
// may use what it carries from batch to batch: Arrow its schema and delta
// dictionaries, colwire its symbol tables and document catalogs. ClickHouse
// blocks stand alone. Run with WIRE_STREAMS=64,256.
func TestStreamSizes(t *testing.T) {
	list := os.Getenv("WIRE_STREAMS")
	if list == "" {
		t.Skip("set WIRE_STREAMS=64,256")
	}
	const rows = 4096
	var lines []string
	for _, field := range strings.Split(list, ",") {
		batches, err := strconv.Atoi(field)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range append([]cw.Shape{randomGaps()}, cw.Shapes...) {
			lines = append(lines, streamSizes(t, s, batches, rows, false))
			if s.Name == "jsondoc" {
				lines = append(lines, streamSizes(t, s, batches, rows, true))
			}
		}
	}
	t.Logf("\n| shape | batches | json rows | colwire | clickhouse+lz4 | arrow ipc+zstd |\n|---|---|---|---|---|---|\n%s",
		strings.Join(lines, "\n"))
}

func streamSizes(t *testing.T, s cw.Shape, batches, rows int, shred bool) string {
	rng := rand.New(rand.NewSource(5))
	enc := colwire.NewEncoder(s.Cols, colwire.Options{Shred: shred, Stream: true})
	var dec colwire.Decoder
	var arrow *ArrowEncoder
	var ch *CHEncoder
	var buf []byte
	var json, col, block int
	spelled := make([][]string, rows)
	for b := range batches {
		for i := range spelled {
			spelled[i] = s.Gen(rng, b*rows+i)
		}
		cells, typed := cw.Cells(spelled), Typed(s, spelled)
		if arrow == nil {
			arrow, ch = NewArrowEncoder(typed, "zstd"), NewCHEncoder(typed, compress.LZ4)
		}
		buf = cw.AppendJSONRows(buf[:0], cells)
		json += len(buf)
		for c := range s.Cols {
			for _, row := range cells {
				enc.AppendCell(c, row[c])
			}
		}
		enc.EndRows(rows)
		buf = enc.AppendBatch(buf[:0])
		col += len(buf)
		if _, err := dec.Decode(buf); err != nil {
			t.Fatal(err)
		}
		for c := range s.Cols {
			got, err := dec.Column(c)
			if err != nil {
				t.Fatal(err)
			}
			for i := range got {
				if !bytes.Equal(got[i].AppendJSON(nil), cells[i][c].AppendJSON(nil)) {
					t.Fatalf("%s batch %d row %d column %d differs", s.Name, b, i, c)
				}
			}
		}
		arrow.Append(typed)
		block += len(ch.Encode(typed))
	}
	name := s.Name
	if shred {
		name += ", shredded"
	}
	per := func(n int) float64 { return float64(n) / float64(batches*rows) }
	against := func(n int) string {
		return fmt.Sprintf("%.2f (%.0f%% smaller)", per(n), 100*(1-float64(col)/float64(n)))
	}
	return fmt.Sprintf("| %s | %d | %.1f | %.2f | %s | %s |", name, batches, per(json), per(col),
		against(block), against(len(arrow.Finish())))
}

// randomGaps is a column of timestamps one to five seconds apart. Those of the
// timestamps shape tick evenly, which suits a straight line better than
// clocks do.
func randomGaps() cw.Shape {
	at := time.Date(2024, 3, 1, 9, 0, 0, 0, time.UTC)
	return cw.Shape{Name: "timestamps, random gaps", Cols: 1, Kinds: []string{"timestamp"}, Gen: func(rng *rand.Rand, _ int) []string {
		at = at.Add(time.Duration(1+rng.Intn(5)) * time.Second)
		return []string{cw.Quote(at.Format("2006-01-02T15:04:05Z"))}
	}}
}
