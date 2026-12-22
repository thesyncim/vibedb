package colwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"strconv"
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
)

// want is what the gateway reads today for cell: its JSON spelling parsed.
func want(t testing.TB, cell query.Cell) query.Cell {
	if cell.IsNull() {
		return query.NullCell()
	}
	w, err := query.ParseJSONCell(cell.AppendJSON(nil))
	if err != nil {
		t.Fatalf("oracle parse %q: %v", cell.AppendJSON(nil), err)
	}
	return w
}

func sameCell(t testing.TB, where string, got, w query.Cell) {
	t.Helper()
	if got.Kind() != w.Kind() {
		t.Fatalf("%s: kind %v, want %v (%s vs %s)", where, got.Kind(), w.Kind(), got, w)
	}
	if !bytes.Equal(got.AppendJSON(nil), w.AppendJSON(nil)) {
		t.Fatalf("%s: spelling %s, want %s", where, got, w)
	}
	gi, gok := got.Int64()
	wi, wok := w.Int64()
	if gi != wi || gok != wok {
		t.Fatalf("%s: Int64 %d %v, want %d %v", where, gi, gok, wi, wok)
	}
	gf, gok := got.Float64()
	wf, wok := w.Float64()
	if math.Float64bits(gf) != math.Float64bits(wf) || gok != wok {
		t.Fatalf("%s: Float64 %v %v, want %v %v", where, gf, gok, wf, wok)
	}
	gt, gok := got.Text()
	wt, wok := w.Text()
	if gt != wt || gok != wok {
		t.Fatalf("%s: Text %q %v, want %q %v", where, gt, gok, wt, wok)
	}
	gb, gok := got.Bool()
	wb, wok := w.Bool()
	if gb != wb || gok != wok {
		t.Fatalf("%s: Bool %v %v, want %v %v", where, gb, gok, wb, wok)
	}
	if w.Kind() == query.TypeString || w.Kind() == query.TypeJSON {
		if !bytes.Equal(got.Payload(), w.Payload()) {
			t.Fatalf("%s: payload %q, want %q", where, got.Payload(), w.Payload())
		}
	}
}

func roundTrip(t testing.TB, rows [][]query.Cell, cols int, opts Options) []byte {
	t.Helper()
	enc := NewEncoder(cols, opts)
	for _, row := range rows {
		for c, cell := range row {
			enc.AppendCell(c, cell)
		}
		enc.EndRow()
	}
	bound := enc.Bound()
	batch := enc.AppendBatch([]byte("prefix"))[len("prefix"):]
	if len(batch) > bound {
		t.Fatalf("batch %d bytes exceeds bound %d", len(batch), bound)
	}
	var dec Decoder
	rest, err := dec.Decode(append(batch, 0xEE))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(rest) != 1 || rest[0] != 0xEE {
		t.Fatalf("rest %x", rest)
	}
	if dec.Rows() != len(rows) || dec.Columns() != cols {
		t.Fatalf("decoded %dx%d, want %dx%d", dec.Rows(), dec.Columns(), len(rows), cols)
	}
	got := make([][]query.Cell, cols)
	for c := range got {
		cells, err := dec.Column(c)
		if err != nil {
			t.Fatalf("column %d: %v", c, err)
		}
		got[c] = cells
	}
	for r, row := range rows {
		for c, cell := range row {
			sameCell(t, "row "+strconv.Itoa(r)+" col "+strconv.Itoa(c), got[c][r], want(t, cell))
		}
	}
	return batch
}

var spellings = []string{
	"", "null", "true", "false", "0", "-0", "1", "-1", "42", "9223372036854775807",
	"-9223372036854775808", "9223372036854775808", "1e2", "1E2", "1.5e3", "0.1", "-0.1",
	"0.0", "-0.0", "1.50", "12.345", "0.05", "10.05", "123456789012345.6", "1234567890123456.7",
	"9007199254740993.1", "0.0000000000000000000001", "0.00000000000000000000001",
	`""`, `"a"`, `"hello world"`, `"a\"b"`, `"line\nbreak"`, `"\u00e9t\u00e9"`, `"été"`,
	`"2024-03-01T09:00:00Z"`, `{}`, `[]`, `{"a":1}`, `[1,"x",{"b":null}]`, `"<&>"`,
	"3.14159", "-2.5", "100.0", "5.0",
}

func TestRoundTripMixed(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, rows := range []int{0, 1, 2, 7, 64, 65, 1000} {
		for _, cols := range []int{1, 3} {
			data := make([][]query.Cell, rows)
			for r := range data {
				row := make([]query.Cell, cols)
				for c := range row {
					row[c] = cw.SpellCell(spellings[rng.Intn(len(spellings))])
				}
				data[r] = row
			}
			roundTrip(t, data, cols, Options{})
			roundTrip(t, data, cols, Options{LZ4: true})
		}
	}
}

func TestRoundTripSingleKinds(t *testing.T) {
	for _, sp := range spellings {
		for _, rows := range []int{1, 9, 300} {
			data := make([][]query.Cell, rows)
			for r := range data {
				data[r] = []query.Cell{cw.SpellCell(sp)}
			}
			roundTrip(t, data, 1, Options{})
		}
	}
}

func TestRoundTripComputedCells(t *testing.T) {
	rows := [][]query.Cell{}
	for i := -3; i < 300; i++ {
		_, ic := query.AppendInt64Cell(nil, int64(i*i*7919))
		_, tc, err := query.AppendTextCell(nil, "v"+strconv.Itoa(i%5))
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, []query.Cell{query.Int64Cell(int64(i)), ic, tc, query.BoolCell(i%3 == 0)})
	}
	roundTrip(t, rows, 4, Options{})
}

func TestRoundTripShapes(t *testing.T) {
	for _, s := range cw.Shapes {
		for _, n := range []int{1, 100, 4096} {
			roundTrip(t, cw.Rows(s, n, 7), s.Cols, Options{})
			roundTrip(t, cw.Rows(s, n, 7), s.Cols, Options{LZ4: true})
		}
	}
}

func TestEncodingsChosen(t *testing.T) {
	rows := 4096
	stamps := make([][]query.Cell, rows)
	statusRows := make([][]query.Cell, rows)
	for r := range stamps {
		stamps[r] = []query.Cell{cw.SpellCell(cw.ISOAt(r, rand.New(rand.NewSource(int64(r)))))}
		statusRows[r] = []query.Cell{cw.SpellCell(cw.Quote(cw.Statuses[r%len(cw.Statuses)]))}
	}
	if got := len(roundTrip(t, stamps, 1, Options{})); got > rows*2 {
		t.Fatalf("timestamps: %d bytes for %d rows, want template encoding under 2 B/row", got, rows)
	}
	if got := len(roundTrip(t, statusRows, 1, Options{})); got > rows/2 {
		t.Fatalf("statuses: %d bytes for %d rows, want dictionary codes", got, rows)
	}
	seq := make([][]query.Cell, rows)
	for r := range seq {
		seq[r] = []query.Cell{query.Int64Cell(int64(1_000_000_000 + r))}
	}
	if got := len(roundTrip(t, seq, 1, Options{})); got > 32 {
		t.Fatalf("sequence: %d bytes, want delta encoding", got)
	}
}

func TestDecodeRejectsCorruption(t *testing.T) {
	rows := cw.Rows(cw.Shapes[2], 300, 3)
	batch := roundTrip(t, rows, cw.Shapes[2].Cols, Options{LZ4: true})
	var dec Decoder
	for i := range batch {
		for _, flip := range []byte{0x01, 0x80, 0xFF} {
			bad := bytes.Clone(batch)
			bad[i] ^= flip
			if _, err := dec.Decode(bad); err == nil {
				t.Fatalf("flip %x at %d passed the checksum", flip, i)
			}
			if i >= batchHeader {
				// Must fail closed, never panic.
				if dec.decodeBody(bad[batchHeader:]) == nil {
					for c := 0; c < dec.Columns(); c++ {
						dec.Column(c)
					}
				}
			}
		}
		if _, err := dec.Decode(batch[:i]); err == nil {
			t.Fatalf("truncation at %d decoded", i)
		}
	}
}

func FuzzDecode(f *testing.F) {
	for i, s := range cw.Shapes {
		batch := roundTrip(f, cw.Rows(s, 40, 1), s.Cols, Options{LZ4: i%2 == 1})
		f.Add(batch)
		f.Add(batch[batchHeader:])
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		dec := Decoder{MaxRows: 1 << 16, MaxBytes: 1 << 24}
		for _, src := range [][]byte{data} {
			if _, err := dec.Decode(src); err == nil {
				for c := 0; c < dec.Columns(); c++ {
					dec.Column(c)
				}
			}
		}
		if dec.decodeBody(data) == nil {
			for c := 0; c < dec.Columns(); c++ {
				dec.Column(c)
			}
		}
		dec.Release()
	})
}

func TestZeroAllocsSteadyState(t *testing.T) {
	for _, s := range cw.Shapes {
		rows := cw.Rows(s, 4096, 11)
		enc := NewEncoder(s.Cols, Options{})
		var dec Decoder
		buf := make([]byte, 0, 1<<20)
		run := func() {
			for _, row := range rows {
				for c, cell := range row {
					enc.AppendCell(c, cell)
				}
				enc.EndRow()
			}
			buf = enc.AppendBatch(buf[:0])
			if _, err := dec.Decode(buf); err != nil {
				t.Fatal(err)
			}
			for c := 0; c < s.Cols; c++ {
				if _, err := dec.Column(c); err != nil {
					t.Fatal(err)
				}
			}
		}
		run()
		run()
		if allocs := testing.AllocsPerRun(5, run); allocs != 0 {
			t.Fatalf("%s: %v allocs per batch, want 0", s.Name, allocs)
		}
	}
}

func TestDecimalDigits(t *testing.T) {
	for _, u := range []uint64{0, 1, 9, 10, 99, 100, 999, 1000, 1<<63 - 1, 1 << 63, ^uint64(0), 1e18, 1e18 - 1, 1e19, 1e19 - 1} {
		if got, want := decimalDigits(u), len(strconv.FormatUint(u, 10)); got != want {
			t.Fatalf("decimalDigits(%d) = %d, want %d", u, got, want)
		}
	}
	for i := 0; i < 100000; i++ {
		u := rand.Uint64() >> uint(rand.Intn(64))
		if got, want := decimalDigits(u), len(strconv.FormatUint(u, 10)); got != want {
			t.Fatalf("decimalDigits(%d) = %d, want %d", u, got, want)
		}
	}
}

// A few bytes can claim any number of NULL rows, which take no vector.
func TestDecodeBoundsRows(t *testing.T) {
	batch := func(rows uint64) []byte {
		enc := NewEncoder(1, Options{})
		enc.AppendNull(0)
		enc.EndRow()
		b := binary.AppendUvarint(make([]byte, batchHeader), rows<<1)
		b = append(b, enc.AppendBatch(nil)[batchHeader+1:]...)
		binary.LittleEndian.PutUint32(b, uint32(len(b)-batchHeader))
		binary.LittleEndian.PutUint32(b[4:], crc32.Checksum(b[batchHeader:], castagnoli))
		return b
	}
	for _, tc := range []struct {
		rows           uint64
		maxRows, bytes int
		decodes, cells bool
	}{
		{rows: 1000, bytes: 1 << 20, decodes: true, cells: true},
		{rows: 1000, maxRows: 1000, decodes: true, cells: true},
		{rows: 1001, maxRows: 1000},
		{rows: 1 << 20, bytes: 1 << 20, decodes: true},
		{rows: 1<<20 + 1, bytes: 1 << 20},
		{rows: 30188125631, bytes: 1 << 20},
		{rows: 1 << 31}, // rows are numbered in 32 bits
	} {
		dec := Decoder{MaxRows: tc.maxRows, MaxBytes: tc.bytes}
		_, err := dec.Decode(batch(tc.rows))
		if (err == nil) != tc.decodes || err != nil && !errors.Is(err, ErrCorrupt) {
			t.Errorf("%+v: decode: %v", tc, err)
		}
		if err != nil {
			continue
		}
		cells, err := dec.Column(0)
		if (err == nil) != tc.cells || err != nil && !errors.Is(err, ErrCorrupt) {
			t.Errorf("%+v: column: %v", tc, err)
		}
		if err == nil && len(cells) != int(tc.rows) {
			t.Errorf("%+v: %d cells", tc, len(cells))
		}
	}
}

func TestSpellDigits(t *testing.T) {
	check := func(v uint32) {
		if got := binary.LittleEndian.AppendUint64(nil, spellDigits(v)); string(got) != fmt.Sprintf("%08d", v) {
			t.Fatalf("%d spells %q", v, got)
		}
	}
	for v := range uint32(10000) {
		check(v)
		check(v * 10000)
		check(v*10000 + 9999)
	}
	for range 100000 {
		check(rand.Uint32() % 1e8)
	}
}
