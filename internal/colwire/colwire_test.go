package colwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func mustCell(t testing.TB, raw string) query.Cell {
	t.Helper()
	c, err := query.ParseJSONCell([]byte(raw))
	if err != nil {
		t.Fatalf("ParseJSONCell(%q): %v", raw, err)
	}
	return c
}

// column generators produce JSON spellings (or native cells) with varied
// distributions so every encoding path is exercised.
type gen func(r *rand.Rand, row int) query.Cell

func jsonGen(t testing.TB, f func(r *rand.Rand, row int) string) gen {
	return func(r *rand.Rand, row int) query.Cell { return mustCell(t, f(r, row)) }
}

var words = []string{"pending", "paid", "shipped", "cancelled", "refunded"}

func randText(r *rand.Rand, n int) string {
	const alpha = "abcdefghijklmnopqrstuvwxyz ABCDEFG0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = alpha[r.IntN(len(alpha))]
	}
	return string(b)
}

func generators(t testing.TB) map[string]gen {
	q := strconv.Quote
	return map[string]gen{
		"const_int":   jsonGen(t, func(r *rand.Rand, row int) string { return "42" }),
		"asc_id":      jsonGen(t, func(r *rand.Rand, row int) string { return strconv.Itoa(1000 + row) }),
		"asc_gaps":    jsonGen(t, func(r *rand.Rand, row int) string { return strconv.Itoa(row*7 + r.IntN(3)) }),
		"small_range": jsonGen(t, func(r *rand.Rand, row int) string { return strconv.Itoa(r.IntN(100) - 50) }),
		"wide_int":    jsonGen(t, func(r *rand.Rand, row int) string { return strconv.FormatInt(int64(r.Uint64()), 10) }),
		"lowcard_big": jsonGen(t, func(r *rand.Rand, row int) string {
			return strconv.FormatInt([]int64{1 << 60, -1 << 59, 7, 1<<40 + 3}[r.IntN(4)], 10)
		}),
		"runs": jsonGen(t, func(r *rand.Rand, row int) string { return strconv.Itoa(row / 50 * 1000003) }),
		"extreme": jsonGen(t, func(r *rand.Rand, row int) string {
			return strconv.FormatInt([]int64{math.MinInt64, math.MaxInt64, 0, -1}[r.IntN(4)], 10)
		}),
		"price": jsonGen(t, func(r *rand.Rand, row int) string {
			return strconv.FormatFloat(float64(r.IntN(100000))/100+0.01, 'f', -1, 64)
		}),
		"float_rand": jsonGen(t, func(r *rand.Rand, row int) string {
			return strconv.FormatFloat(r.NormFloat64()*1e6, 'g', -1, 64)
		}),
		"float_lowcard": jsonGen(t, func(r *rand.Rand, row int) string {
			return []string{"0.1", "3.14159", "2.718281828", "1e-07", "6.02e+23"}[r.IntN(5)]
		}),
		"float_const": jsonGen(t, func(r *rand.Rand, row int) string { return "0.5" }),
		"numtext": jsonGen(t, func(r *rand.Rand, row int) string {
			return []string{"1.50", "1e2", "123456789012345678901234567890", "-0", "0.0", "1E+2", "-0.0"}[r.IntN(7)]
		}),
		"bool":       jsonGen(t, func(r *rand.Rand, row int) string { return strconv.FormatBool(r.IntN(2) == 0) }),
		"bool_const": jsonGen(t, func(r *rand.Rand, row int) string { return "true" }),
		"status":     jsonGen(t, func(r *rand.Rand, row int) string { return q(words[r.IntN(len(words))]) }),
		"sorted_status": jsonGen(t, func(r *rand.Rand, row int) string {
			return q(words[min(row/100, len(words)-1)])
		}),
		"text": jsonGen(t, func(r *rand.Rand, row int) string { return q(randText(r, r.IntN(40))) }),
		"ts": jsonGen(t, func(r *rand.Rand, row int) string {
			return q(fmt.Sprintf("2024-%02d-%02dT%02d:%02d:%02dZ", 1+r.IntN(12), 1+r.IntN(28), r.IntN(24), r.IntN(60), r.IntN(60)))
		}),
		"ts_micro": jsonGen(t, func(r *rand.Rand, row int) string {
			return q(fmt.Sprintf("2024-%02d-%02dT%02d:%02d:%02d.%06dZ-%09d", 1+r.IntN(12), 1+r.IntN(28), r.IntN(24), r.IntN(60), r.IntN(60), r.IntN(1e6), r.IntN(1e9)))
		}),
		"zip": jsonGen(t, func(r *rand.Rand, row int) string { return q(fmt.Sprintf("%05d", r.IntN(1000))) }),
		"escaped": jsonGen(t, func(r *rand.Rand, row int) string {
			return []string{`"a\nb"`, `"tab\there"`, `"\u00e9t\u00e9"`, `"q\"uote"`, `"plain"`, `"é"`, `"\/"`, `""`}[r.IntN(8)]
		}),
		"json": jsonGen(t, func(r *rand.Rand, row int) string {
			return fmt.Sprintf(`{"id":%d,"name":%q,"tags":["a","b"],"ok":true}`, r.IntN(1000), randText(r, 8))
		}),
		"mixed": jsonGen(t, func(r *rand.Rand, row int) string {
			return []string{"1", "2.5", `"x"`, "true", "null", `{"a":1}`, "[1,2]", "1.50", `"\u0041"`}[r.IntN(9)]
		}),
		"native": func(r *rand.Rand, row int) query.Cell {
			switch r.IntN(6) {
			case 0:
				return query.Int64Cell(int64(r.Uint64()))
			case 1:
				return query.Float64Cell(r.Float64())
			case 2:
				return query.StringCell("na\"tive\n" + randText(r, 5))
			case 3:
				_, c, _ := query.AppendTextCell(nil, "<html>&")
				return c
			case 4:
				return query.Float64Cell(math.Copysign(0, -1))
			default:
				return query.BoolCell(true)
			}
		},
		"all_null": jsonGen(t, func(r *rand.Rand, row int) string { return "null" }),
	}
}

func withNulls(g gen, frac float64) gen {
	return func(r *rand.Rand, row int) query.Cell {
		if r.Float64() < frac {
			return query.NullCell()
		}
		return g(r, row)
	}
}

func checkCell(t *testing.T, where string, got, want query.Cell) {
	t.Helper()
	if got.Kind() != want.Kind() {
		t.Fatalf("%s: kind %v, want %v (want %s)", where, got.Kind(), want.Kind(), want.String())
	}
	g, w := got.AppendJSON(nil), want.AppendJSON(nil)
	if !bytes.Equal(g, w) {
		t.Fatalf("%s: json %q, want %q", where, g, w)
	}
}

func roundTrip(t *testing.T, src []query.Cell, rows, cols int, opts Options) []byte {
	t.Helper()
	var b Builder
	b.Reset(cols)
	for r := 0; r < rows; r++ {
		if err := b.AppendRow(src[r*cols : (r+1)*cols]); err != nil {
			t.Fatal(err)
		}
	}
	buf, err := b.AppendBatch(nil, opts)
	if err != nil {
		t.Fatal(err)
	}
	if hint := b.EncodedSizeHint(); hint < len(buf) && buf[1]&flagCompMask == 0 {
		t.Fatalf("EncodedSizeHint %d < encoded %d", hint, len(buf))
	}
	verify(t, buf, src, rows, cols)
	// Borrowing, and switching modes row by row, must not change a byte.
	for mode := 0; mode < 2; mode++ {
		var bb Builder
		bb.SetBorrow(true)
		bb.Reset(cols)
		for r := 0; r < rows; r++ {
			if mode == 1 {
				bb.SetBorrow(r%2 == 0)
			}
			if err := bb.AppendRow(src[r*cols : (r+1)*cols]); err != nil {
				t.Fatal(err)
			}
		}
		got, err := bb.AppendBatch(nil, opts)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, buf) {
			t.Fatalf("borrow mode %d encodes differently", mode)
		}
	}
	return buf
}

func verify(t *testing.T, buf []byte, src []query.Cell, rows, cols int) {
	t.Helper()
	for _, validate := range []bool{false, true} {
		ws := &Workspace{Validate: validate}
		bt, err := ParseBatch(buf, ws)
		if err != nil {
			t.Fatalf("ParseBatch(validate=%v): %v", validate, err)
		}
		if bt.Rows() != rows || bt.Cols() != cols {
			t.Fatalf("shape %dx%d", bt.Rows(), bt.Cols())
		}
		rm := bt.DecodeRowMajor(nil)
		for i := range src {
			checkCell(t, fmt.Sprintf("rowmajor[%d]", i), rm[i], src[i])
		}
		for c := 0; c < cols; c++ {
			col := bt.DecodeColumn(c, nil)
			for r := 0; r < rows; r++ {
				want := src[r*cols+c]
				checkCell(t, fmt.Sprintf("col %d row %d", c, r), col[r], want)
				checkCell(t, "Cell", bt.Cell(r, c), want)
				if bt.IsNull(r, c) != want.IsNull() {
					t.Fatalf("IsNull(%d,%d)", r, c)
				}
				if g, w := bt.AppendJSON(r, c, nil), want.AppendJSON(nil); !bytes.Equal(g, w) {
					t.Fatalf("AppendJSON(%d,%d)=%q want %q", r, c, g, w)
				}
			}
		}
		owned, arena := bt.DecodeRowMajorOwned(nil, nil)
		_ = arena
		for i := range src {
			checkCell(t, "owned", owned[i], src[i])
		}
	}
}

func TestRoundTripPerGenerator(t *testing.T) {
	gens := generators(t)
	for name, g := range gens {
		for _, nullFrac := range []float64{0, 0.002, 0.2, 0.9} {
			for _, rows := range []int{1, 2, 7, 64, 65, 300, 4096} {
				t.Run(fmt.Sprintf("%s/n%g/r%d", name, nullFrac, rows), func(t *testing.T) {
					r := rand.New(rand.NewPCG(uint64(rows), 7))
					gg := withNulls(g, nullFrac)
					src := make([]query.Cell, rows)
					for i := range src {
						src[i] = gg(r, i)
					}
					roundTrip(t, src, rows, 1, Options{})
					roundTrip(t, src, rows, 1, Options{forceBytesEnc: encOff32})
					roundTrip(t, src, rows, 1, Options{CompressThreshold: 1})
				})
			}
		}
	}
}

func TestRoundTripRandomWide(t *testing.T) {
	gens := generators(t)
	names := make([]string, 0, len(gens))
	for n := range gens {
		names = append(names, n)
	}
	r := rand.New(rand.NewPCG(1, 2))
	for iter := 0; iter < 60; iter++ {
		cols := 1 + r.IntN(10)
		rows := r.IntN(600)
		gs := make([]gen, cols)
		for c := range gs {
			gs[c] = withNulls(gens[names[r.IntN(len(names))]], r.Float64()*r.Float64())
		}
		src := make([]query.Cell, rows*cols)
		for i := range src {
			src[i] = gs[i%cols](r, i/cols)
		}
		opts := Options{}
		if iter%2 == 1 {
			opts.CompressThreshold = 1
			opts.MinCompressSavingPct = 1
		}
		roundTrip(t, src, rows, cols, opts)
	}
}

func TestQueryConstructorsMatchParse(t *testing.T) {
	for _, v := range []int64{0, -1, 1, math.MaxInt64, math.MinInt64} {
		checkCell(t, "int", query.Int64Cell(v), mustCell(t, strconv.FormatInt(v, 10)))
	}
	for _, f := range []float64{0.5, 19.99, 1e-7, 6.02e23, -3.25} {
		checkCell(t, "float", query.Float64Cell(f), mustCell(t, strconv.FormatFloat(f, 'g', -1, 64)))
	}
	checkCell(t, "bool", query.BoolCell(true), mustCell(t, "true"))
	checkCell(t, "bool", query.BoolCell(false), mustCell(t, "false"))
	checkCell(t, "str", query.StringCell("a\"b\n"), mustCell(t, `"a\"b\n"`))
	checkCell(t, "json", query.JSONValueCell([]byte(`{"a":1}`)), mustCell(t, `{"a":1}`))
	for _, s := range []string{"1.50", "1e2", "-0", "123456789012345678901234567890"} {
		c, err := query.NumberTextCell([]byte(s))
		if err != nil {
			t.Fatal(err)
		}
		checkCell(t, "numtext", c, mustCell(t, s))
	}
	if _, err := query.NumberTextCell([]byte(`"1"`)); err == nil {
		t.Fatal("NumberTextCell accepted a string")
	}
}

// TestEncodingsChosen pins the encoding the cost model picks for canonical
// shapes, through the column's first vector byte.
func TestEncodingsChosen(t *testing.T) {
	cases := []struct {
		name string
		f    func(i int) query.Cell
		kind uint8
		enc  uint8
	}{
		{"const", func(i int) query.Cell { return query.Int64Cell(5) }, kindInt, encConst},
		{"delta", func(i int) query.Cell { return query.Int64Cell(int64(1e12 + i)) }, kindInt, encDelta},
		{"for", func(i int) query.Cell { return query.Int64Cell(int64(i*7919%1000 + 1e9)) }, kindInt, encFOR},
		{"rle", func(i int) query.Cell { return query.Int64Cell(int64(i/512) * 1e15) }, kindInt, encRLE},
		{"dict", func(i int) query.Cell { return query.Int64Cell([]int64{1 << 62, -1 << 61, 3}[i*7%3]) }, kindInt, encDict},
		{"plain", func(i int) query.Cell { return query.Int64Cell(int64(mix64(uint64(i)))) }, kindInt, encPlain},
		{"alp", func(i int) query.Cell {
			return mustCell(t, strconv.FormatFloat(float64(i*7919%100000*10+1)/1000, 'f', -1, 64))
		}, kindFloat, encALP},
		{"fplain", func(i int) query.Cell { return query.Float64Cell(math.Float64frombits(mix64(uint64(i))>>2 | 1)) }, kindFloat, encPlain},
		{"fdict", func(i int) query.Cell { return query.Float64Cell([]float64{math.Pi, math.E, math.Sqrt2}[i%3]) }, kindFloat, encDict},
		{"fconst", func(i int) query.Cell { return query.Float64Cell(math.Pi) }, kindFloat, encConst},
		{"bitmap", func(i int) query.Cell { return query.BoolCell(i*7%3 == 0) }, kindBool, encBitmap},
		{"sdict", func(i int) query.Cell { return query.StringCell(words[i%5]) }, kindStr, encDict},
		{"splain", func(i int) query.Cell { return query.StringCell(strconv.Itoa(i * 7919)) }, kindStr, encPlain},
		{"template", func(i int) query.Cell {
			return query.StringCell(fmt.Sprintf("2024-01-%02dT%02d:%02d:%02dZ", 1+i/3600%28, i/60%24, i%60, (i*7)%60))
		}, kindStr, encTemplate},
		{"sconst", func(i int) query.Cell { return query.StringCell("x") }, kindStr, encConst},
	}
	for _, tc := range cases {
		var b Builder
		b.Reset(1)
		src := make([]query.Cell, 4096)
		for i := range src {
			src[i] = tc.f(i)
			b.AppendRow(src[i : i+1])
		}
		buf, err := b.AppendBatch(nil, Options{Compression: CompressNone})
		if err != nil {
			t.Fatal(err)
		}
		if buf[headerSize] != tc.kind || buf[headerSize+1] != tc.enc {
			t.Errorf("%s: kind %d enc %d, want kind %d enc %d (size %d)", tc.name, buf[headerSize], buf[headerSize+1], tc.kind, tc.enc, len(buf))
		}
		verify(t, buf, src, len(src), 1)
	}
}

func TestLimits(t *testing.T) {
	var b Builder
	b.Reset(2)
	if err := b.AppendRow([]query.Cell{query.Int64Cell(1)}); err != ErrShape {
		t.Fatalf("short row: %v", err)
	}
	for i := 0; i < 10; i++ {
		b.AppendRow([]query.Cell{query.Int64Cell(int64(i)), query.StringCell(randText(rand.New(rand.NewPCG(1, 1)), 100))})
	}
	if _, err := b.AppendBatch(nil, Options{MaxRows: 9}); err != ErrLimit {
		t.Fatalf("rows: %v", err)
	}
	if _, err := b.AppendBatch(nil, Options{MaxCols: 1}); err != ErrLimit {
		t.Fatalf("cols: %v", err)
	}
	if _, err := b.AppendBatch(nil, Options{MaxBytes: 50}); err != ErrLimit {
		t.Fatalf("bytes: %v", err)
	}
	buf, err := b.AppendBatch(nil, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseBatch(buf, &Workspace{Limits: DecodeLimits{MaxRows: 9}}); err != ErrLimit {
		t.Fatalf("decode rows: %v", err)
	}
	if _, err := ParseBatch(buf, &Workspace{Limits: DecodeLimits{MaxCells: 19}}); err != ErrLimit {
		t.Fatalf("decode cells: %v", err)
	}
	b.Append(0, query.Int64Cell(1))
	if _, err := b.AppendBatch(nil, Options{}); err != ErrShape {
		t.Fatalf("ragged: %v", err)
	}
}

func TestSchemaRoundTrip(t *testing.T) {
	buf, err := AppendSchema(nil, []string{"id", "", "naïve"}, []Hint{HintInt, HintNone, HintText})
	if err != nil {
		t.Fatal(err)
	}
	var s Schema
	if err := ParseSchema(buf, &s); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(s.Names, s.Hints) != fmt.Sprint([]string{"id", "", "naïve"}, []Hint{HintInt, HintNone, HintText}) {
		t.Fatalf("got %v %v", s.Names, s.Hints)
	}
	for i := 0; i < len(buf); i++ {
		if err := ParseSchema(buf[:i], &s); err == nil {
			t.Fatalf("truncated schema %d accepted", i)
		}
	}
}

func TestUnpackAllWidths(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 9))
	for w := uint(0); w <= 64; w++ {
		for _, n := range []int{0, 1, 3, 4, 5, 8, 9, 31, 64, 100, 1000} {
			vals := make([]int64, n)
			for i := range vals {
				u := r.Uint64()
				if w < 64 {
					u &= 1<<w - 1
				}
				vals[i] = int64(u) - 12345
			}
			buf := appendPacked(nil, vals, -12345, w)
			if len(buf) != packedLen(n, w) {
				t.Fatalf("w=%d n=%d len %d want %d", w, n, len(buf), packedLen(n, w))
			}
			got := make([]int64, n)
			unpack(got, buf, w, -12345)
			for i := range vals {
				if got[i] != vals[i] {
					t.Fatalf("w=%d n=%d i=%d got %d want %d", w, n, i, got[i], vals[i])
				}
			}
		}
	}
}

func mix64(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	return x ^ x>>33
}

func TestCanonicalInt(t *testing.T) {
	for _, s := range []string{"0", "-0", "00", "01", "-01", "1", "-1", "9223372036854775807", "-9223372036854775808",
		"9223372036854775808", "18446744073709551617", "12a", "-", "", "+1", "1e2"} {
		v, err := strconv.ParseInt(s, 10, 64)
		want := err == nil && strconv.FormatInt(v, 10) == s
		if got := canonicalInt([]byte(s), v); got != want {
			t.Errorf("%q: got %v want %v", s, got, want)
		}
	}
	if canonicalInt([]byte("2"), 1) || canonicalInt([]byte("18446744073709551617"), 1) {
		t.Fatal("mismatched value accepted")
	}
}

func TestCanonicalIntRandom(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 5))
	for i := 0; i < 300000; i++ {
		v := int64(r.Uint64() >> r.IntN(64))
		if r.IntN(2) == 0 {
			v = -v
		}
		s := strconv.FormatInt(v, 10)
		if !canonicalInt([]byte(s), v) {
			t.Fatalf("%q rejected", s)
		}
		b := []byte(s)
		b[r.IntN(len(b))] = byte(r.IntN(256))
		v2, err := strconv.ParseInt(string(b), 10, 64)
		want := err == nil && strconv.FormatInt(v2, 10) == string(b)
		if got := canonicalInt(b, v2); got != want {
			t.Fatalf("%q (v=%d): got %v want %v", b, v2, got, want)
		}
		if canonicalInt([]byte(s), v+1) {
			t.Fatalf("%q accepted for %d", s, v+1)
		}
	}
}

func TestZeroAllocSteadyState(t *testing.T) {
	for _, d := range benchDatasets() {
		var b Builder
		var ws Workspace
		var dst []query.Cell
		var buf []byte
		for _, opts := range []Options{{Compression: CompressNone}, {CompressThreshold: 1, MinCompressSavingPct: 1}} {
			run := func() {
				b.Reset(d.cols)
				for r := 0; r < benchRows; r++ {
					b.AppendRow(d.cells[r*d.cols : (r+1)*d.cols])
				}
				var err error
				buf, err = b.AppendBatch(buf[:0], opts)
				if err != nil {
					t.Fatal(err)
				}
				bt, err := ParseBatch(buf, &ws)
				if err != nil {
					t.Fatal(err)
				}
				dst = bt.DecodeRowMajor(dst)
				_ = bt.AppendJSON(3, 0, nil)
			}
			run()
			if a := testing.AllocsPerRun(5, func() {
				b.Reset(d.cols)
				for r := 0; r < benchRows; r++ {
					b.AppendRow(d.cells[r*d.cols : (r+1)*d.cols])
				}
				buf, _ = b.AppendBatch(buf[:0], opts)
			}); a != 0 {
				t.Errorf("%s encode: %v allocs", d.name, a)
			}
			if a := testing.AllocsPerRun(5, func() {
				bt, _ := ParseBatch(buf, &ws)
				dst = bt.DecodeRowMajor(dst)
				for c := 0; c < bt.Cols(); c++ {
					dst = bt.DecodeColumn(c, dst)
				}
			}); a != 0 {
				t.Errorf("%s decode: %v allocs", d.name, a)
			}
		}
	}
}

func TestCorruptionNeverPanics(t *testing.T) {
	r := rand.New(rand.NewPCG(8, 8))
	gens := generators(t)
	ws := &Workspace{Limits: DecodeLimits{MaxCells: 1 << 16}}
	for name, g := range gens {
		var b Builder
		b.Reset(1)
		for i := 0; i < 300; i++ {
			b.Append(0, withNulls(g, 0.1)(r, i))
		}
		for _, opts := range []Options{{}, {CompressThreshold: 1, MinCompressSavingPct: 1}} {
			buf, _ := b.AppendBatch(nil, opts)
			for i := 0; i < 2000; i++ {
				m := append([]byte(nil), buf...)
				switch r.IntN(3) {
				case 0:
					m[r.IntN(len(m))] ^= byte(1 << r.IntN(8))
				case 1:
					m = m[:r.IntN(len(m))]
				default:
					m[r.IntN(len(m))] = byte(r.IntN(256))
				}
				func() {
					defer func() {
						if p := recover(); p != nil {
							t.Fatalf("%s: panic %v", name, p)
						}
					}()
					if bt, err := ParseBatch(m, ws); err == nil {
						bt.DecodeRowMajor(nil)
						for row := 0; row < bt.Rows(); row++ {
							bt.AppendJSON(row, 0, nil)
						}
					}
				}()
			}
		}
	}
}

func TestSwarDigits8(t *testing.T) {
	r := rand.New(rand.NewPCG(2, 3))
	for i := 0; i < 1000000; i++ {
		x := uint64(r.IntN(1e8))
		if i < 10000 {
			x = uint64(i)
		}
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], swarDigits8(x))
		if want := fmt.Sprintf("%08d", x); string(b[:]) != want {
			t.Fatalf("%d: %q want %q", x, b[:], want)
		}
	}
}

// TestBuilderCopiesValues checks the default copy semantics: the source
// bytes may be overwritten right after Append, across many slabs.
func TestBuilderCopiesValues(t *testing.T) {
	const rows = 3000
	var b Builder
	for batch := 0; batch < 3; batch++ {
		b.Reset(2)
		var want []string
		var srcs [][]byte
		for r := 0; r < rows; r++ {
			text := strings.Repeat(string(rune('a'+r%26)), 1+(r*7+batch)%40)
			if r%500 == 0 {
				text = strings.Repeat("x", 3*slabMin) // larger than a slab
			}
			raw := []byte(strconv.Quote(text))
			c, err := query.ParseJSONCell(raw)
			if err != nil {
				t.Fatal(err)
			}
			doc := []byte(fmt.Sprintf(`{"r":%d}`, r))
			if err := b.AppendRow([]query.Cell{c, query.JSONValueCell(doc)}); err != nil {
				t.Fatal(err)
			}
			want = append(want, string(raw), string(doc))
			srcs = append(srcs, raw, doc)
		}
		for _, s := range srcs {
			for i := range s {
				s[i] = '#'
			}
		}
		buf, err := b.AppendBatch(nil, Options{})
		if err != nil {
			t.Fatal(err)
		}
		var ws Workspace
		bt, err := ParseBatch(buf, &ws)
		if err != nil {
			t.Fatal(err)
		}
		for r := 0; r < rows; r++ {
			for c := 0; c < 2; c++ {
				if got := string(bt.AppendJSON(r, c, nil)); got != want[2*r+c] {
					t.Fatalf("batch %d row %d col %d: %q, want %q", batch, r, c, got, want[2*r+c])
				}
			}
		}
	}
}
