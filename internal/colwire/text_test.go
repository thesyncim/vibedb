package colwire

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/query"
)

func textColumn(values ...string) Rows {
	rows := NewRows(1, len(values))
	for _, v := range values {
		rows.AppendRow(cw.SpellCell(v))
	}
	return rows
}

// textSeeds are small columns that take the number layout and the symbol
// section.
func textSeeds() []Rows {
	var numbers, words, documents []string
	for i := range 24 {
		numbers = append(numbers, cw.Quote(fmt.Sprintf("user%d@example.com", i*i*37)))
		words = append(words, cw.Quote(fmt.Sprintf("delivered to the front desk, parcel %c%c left", 'a'+i, 'z'-i)))
		documents = append(documents, fmt.Sprintf(`{"note":"delivered to door %d","n":%d}`, i%7, i))
	}
	return []Rows{textColumn(numbers...), textColumn(words...), textColumn(documents...)}
}

// layout returns the string mode, or for a document column the section mode,
// that a one-column batch without NULLs chose.
func stringMode(batch []byte) byte {
	r := reader{b: batch[batchHeader:]}
	r.uvarint()
	r.uvarint()
	r.u8()
	return r.u8()
}

func TestNumberStrings(t *testing.T) {
	seq := func(f string, n int) (out []string) {
		for i := range n {
			out = append(out, cw.Quote(fmt.Sprintf(f, i*i*i)))
		}
		return out
	}
	for _, tc := range []struct {
		name   string
		values []string
		number bool
	}{
		{"prefix and suffix", seq("user%d@example.com", 100), true},
		{"digits only", seq("%d", 100), true},
		{"digits in the text", seq("v2-%d/3x", 100), true},
		{"shared leading digit", []string{`"a10"`, `"a11"`, `"a12"`, `"a13"`, `"a14"`, `"a15"`, `"a1"`, `"a100"`, `"a1000000"`}, true},
		{"shared trailing digit", []string{`"10a"`, `"20a"`, `"130a"`, `"1240a"`, `"50a"`, `"60a"`, `"70a"`, `"80a"`}, true},
		{"largest", seq("n9999999999999%d", 40), true},
		{"too many digits", append(seq("n%d", 40), `"n1000000000000000000"`), false},
		{"leading zero", append(seq("n%d", 40), `"n007"`), false},
		{"empty number", append(seq("n%d", 40), `"n"`), false},
		{"other text at the end", append(seq("n%d", 40), `"m5"`), false},
		{"escaped text", append(seq("n%d", 40), `"n\n5"`), false},
	} {
		rows := textColumn(tc.values...)
		batch := encodeRows(t, &rows, 4096)
		if got := stringMode(batch) == strNumber; got != tc.number {
			t.Errorf("%s: number layout %v, want %v", tc.name, got, tc.number)
		}
		var dec Decoder
		var got Rows
		if err := dec.DecodeRows(&got, batch, rowLimits(1)); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		sameRows(t, tc.name, &got, &rows)
	}
}

func sameRows(t *testing.T, name string, got, want *Rows) {
	t.Helper()
	if got.Len() != want.Len() {
		t.Fatalf("%s: %d rows, want %d", name, got.Len(), want.Len())
	}
	for c := range want.Columns() {
		for i := range want.Len() {
			a, b := got.Cell(i, c), want.Cell(i, c)
			if x, y := a.AppendJSON(nil), b.AppendJSON(nil); a.Kind() != b.Kind() || !bytes.Equal(x, y) {
				t.Fatalf("%s: row %d column %d is %s, want %s", name, i, c, x, y)
			}
		}
	}
}

// Sections of every texture come back exact and never grow.
func TestSymbolSections(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	alphabets := []string{"a", "ab", "0123456789abcdef", "the quick brown fox ", "\x00\xff\xfe\x01"}
	var all []byte
	for i := range 256 {
		all = append(all, byte(i))
	}
	alphabets = append(alphabets, string(all))
	used := 0
	for trial := range 400 {
		alphabet := alphabets[trial%len(alphabets)]
		data := make([]byte, 512+rng.IntN(20_000))
		for i := range data {
			data[i] = alphabet[rng.IntN(len(alphabet))]
			if i > 40 && rng.IntN(3) != 0 {
				data[i] = data[i-1-rng.IntN(1+trial%40)]
			}
		}
		if trial%5 == 0 { // runs of one phrase
			copy(data, bytes.Repeat([]byte("status: delivered; "), len(data)/19))
		}
		enc := NewEncoder(1, Options{})
		out, ok := enc.appendSymbols([]byte("head"), data)
		if !ok {
			if len(out) != 4 {
				t.Fatal("a refused section left bytes behind")
			}
			continue
		}
		used++
		if len(out)-4 > len(data)/2 {
			t.Fatalf("%d bytes became %d", len(data), len(out)-4)
		}
		var dec Decoder
		r := reader{b: out[4:]}
		if got := dec.readSection(&r, len(data)); r.bad || r.off != len(out)-4 || !bytes.Equal(got, data) {
			t.Fatalf("trial %d: %d bytes do not come back (bad=%v)", trial, len(data), r.bad)
		}
		// A wrong size or a cut section is refused, never overrun.
		for _, size := range []int{0, 1, len(data) - 1, len(data) + 1, 9 * len(data)} {
			var dec Decoder
			if r := (reader{b: out[4:]}); dec.readSection(&r, size) != nil || !r.bad {
				t.Fatalf("trial %d: read %d bytes as %d", trial, len(data), size)
			}
		}
		for range 30 {
			var dec Decoder
			bad := bytes.Clone(out[4:])
			bad[1+rng.IntN(len(bad)-1)] ^= 1 << rng.IntN(8)
			r := reader{b: bad[:rng.IntN(len(bad)+1)]}
			if got := dec.readSection(&r, len(data)); !r.bad && len(got) != len(data) {
				t.Fatal("a damaged section has the wrong size")
			}
		}
	}
	if used < 100 {
		t.Fatalf("only %d sections took symbols", used)
	}
}

// A small batch must not expand past the reader's limit.
func TestSymbolSectionLimits(t *testing.T) {
	rows := textColumn(bytesOf(4096, cw.Quote("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"))...)
	rows.SetColumn(0, append(rows.Column(0)[:4000:4000], textColumn(bytesOf(96, `"b"`)...).cols[0]...))
	for i, cell := range rows.cols[0] { // distinct, so no dictionary
		text, _ := cell.Text()
		rows.cols[0][i] = query.QuotedStringCell([]byte(cw.Quote(fmt.Sprintf("%s%x", text, i*7919))))
	}
	stream := encodeRows(t, &rows, 4096)
	var dec Decoder
	var got Rows
	limits := DecodeLimits{Columns: 1, Rows: 4096, Cells: 4096, Bytes: 1 << 20}
	if err := dec.DecodeRows(&got, stream, limits); err != nil {
		t.Fatal(err)
	}
	limits.Bytes = len(stream)
	if err := dec.DecodeRows(&got, stream, limits); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("%d bytes expanded past a limit of the same size: %v", len(stream), err)
	}
}

func bytesOf(n int, s string) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = s
	}
	return out
}

// encodeText encodes a column with symbols in sections of any size.
func encodeText(rows *Rows) []byte {
	enc := NewEncoder(1, Options{})
	enc.symbolsFrom = 1
	enc.AppendColumn(0, rows.Column(0))
	enc.EndRows(rows.Len())
	return enc.AppendBatch(nil)
}

// The seeds must reach the readers they are there for, and decode exactly.
func TestTextSeedsUseTheirLayouts(t *testing.T) {
	for i, rows := range textSeeds() {
		batch := encodeText(&rows)
		if i == 0 {
			if mode := stringMode(batch); mode != strNumber {
				t.Errorf("number seed took mode %d", mode)
			}
		} else if stored := encodeRows(t, &rows, 4096); len(batch) >= len(stored)*7/8 {
			t.Errorf("text seed %d takes %d bytes, %d without symbols", i, len(batch), len(stored))
		}
		var dec Decoder
		var got Rows
		if err := dec.DecodeRows(&got, batch, rowLimits(1)); err != nil {
			t.Fatal(err)
		}
		sameRows(t, "seed", &got, &rows)
	}
}
