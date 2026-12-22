package colwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"slices"
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

// textBlock holds spellings as a scan hands over a stored text column.
func textBlock(values []string) []storeio.ColumnBlock {
	b := storeio.ColumnBlock{Kind: storeio.ColumnBlockJSON, Count: len(values)}
	for _, v := range values {
		at := uint32(len(b.Data))
		b.Data = append(b.Data, v...)
		b.Spans = append(b.Spans, storeio.ColumnSpan{Start: at, End: uint32(len(b.Data))})
	}
	return []storeio.ColumnBlock{b}
}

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
	for i := range 90 {
		numbers = append(numbers, cw.Quote(fmt.Sprintf("user%d@example.com", i*i*37)))
		words = append(words, cw.Quote(fmt.Sprintf("delivered to the front desk, parcel %c%c left", 'a'+i%26, 'a'+i/26)))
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
		out, ok := enc.appendSymbols([]byte("head"), data, &symbolMemory{})
		if !ok {
			if len(out) != 4 {
				t.Fatal("a refused section left bytes behind")
			}
			continue
		}
		used++
		if len(out)-4 > symbolLimit(len(data)) {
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
	stream := encodeText(&rows)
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

// textDocs are documents with text leaves of every compressed layout.
func textDocs(n int) []string {
	docs := make([]string, n)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"note":"left at the front desk, parcel %x","city":"new york city %d","n":%d,"list":["returned to sender %x"]}`,
			i*7919, i%50, i, i*31)
	}
	return docs
}

func encodeTextDocs(docs []string, opts Options) []byte {
	enc := NewEncoder(1, opts)
	enc.symbolsFrom = 1
	encodeDocs(enc, docs)
	return enc.AppendBatch(nil)
}

// readLeaves walks every path of a decoded column to its strings.
func readLeaves(d *Decoder, v *View, visit func(*View) error) error {
	if err := visit(v); err != nil {
		return err
	}
	j := v.JSON()
	if j == nil {
		return nil
	}
	for i := range j.cols {
		if err := readLeaves(d, &j.cols[i], visit); err != nil {
			return err
		}
	}
	if len(j.lens) != 0 {
		return readLeaves(d, j.elem, visit)
	}
	return nil
}

func TestExpandOneLeaf(t *testing.T) {
	docs := textDocs(600)
	for _, opts := range []Options{{Shred: true}, {Shred: true, LZ4: true}} {
		batch := encodeTextDocs(docs, opts)
		var dec Decoder
		var l Located
		read := func() {
			if _, err := dec.Decode(batch); err != nil {
				t.Fatal(err)
			}
			dec.Locate(0, &l)
			if !l.Field([]byte("note")) {
				t.Fatal("documents not shredded")
			}
			if err := l.Expand(); err != nil {
				t.Fatal(err)
			}
		}
		read()
		packed := 0
		if err := readLeaves(&dec, dec.View(0), func(v *View) error {
			if v.strs.packed != nil {
				packed++
			}
			return nil
		}); err != nil || packed != 1 {
			t.Fatalf("%d leaves still packed after reading one of two, %v", packed, err)
		}
		notes := l.View.Strings()
		for i := range docs {
			if want := fmt.Sprintf("left at the front desk, parcel %x", i*7919); string(notes.At(i)) != want {
				t.Fatalf("note %d is %q", i, notes.At(i))
			}
		}
		if n := testing.AllocsPerRun(20, func() {
			if err := l.Expand(); err != nil || len(notes.At(5)) == 0 {
				t.Fatal(err)
			}
		}); n != 0 {
			t.Errorf("reading an expanded leaf again: %v allocs", n)
		}
		if n := testing.AllocsPerRun(20, read); n != 0 {
			t.Errorf("decoding and expanding one leaf: %v allocs", n)
		}
		// Rendering the whole column afterwards expands the rest.
		checkDocs(t, &dec, docs)
	}
}

// Damage anywhere is an error of Decode or of Expand, never a panic, and
// expanding stays within the size Decode charged.
func TestExpandDamagedSections(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	for _, opts := range []Options{{Shred: true}, {Shred: true, LZ4: true}} {
		batch := encodeTextDocs(textDocs(300), opts)
		late := 0
		for trial := range 6000 {
			bad := bytes.Clone(batch)
			at := batchHeader + trial%(len(bad)-batchHeader)
			bad[at] ^= byte(1 + rng.IntN(255))
			reseal(bad)
			dec := Decoder{MaxBytes: 1 << 20}
			if _, err := dec.Decode(bad); err != nil {
				continue
			}
			spent := dec.spent
			if err := expandLeaves(&dec); err != nil {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatal(err)
				}
				late++
			}
			if dec.spent != spent || len(dec.arena) > spent {
				t.Fatalf("expanding took %d bytes of %d charged", len(dec.arena), spent)
			}
		}
		if late == 0 {
			t.Error("no damage reached Expand")
		}
	}
}

func reseal(batch []byte) {
	binary.LittleEndian.PutUint32(batch[4:], crc32.Checksum(batch[batchHeader:], castagnoli))
}

// expandLeaves expands and reads every string of the batch on its own.
func expandLeaves(d *Decoder) error {
	for c := range d.Columns() {
		if err := readLeaves(d, d.View(c), func(v *View) error {
			if err := d.Expand(v); err != nil {
				return err
			}
			for i, s := 0, v.Strings(); i < s.Len(); i++ {
				s.At(i)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func FuzzExpand(f *testing.F) {
	for _, opts := range []Options{{Shred: true}, {Shred: true, LZ4: true}, {}} {
		f.Add(encodeTextDocs(textDocs(40), opts))
	}
	for _, rows := range textSeeds() {
		f.Add(encodeText(&rows))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < batchHeader {
			return
		}
		data = bytes.Clone(data)
		binary.LittleEndian.PutUint32(data, uint32(len(data)-batchHeader))
		reseal(data)
		dec := Decoder{MaxBytes: 1 << 20}
		if _, err := dec.Decode(data); err != nil {
			return
		}
		var l Located
		for c := range dec.Columns() {
			for _, key := range []string{"note", "city", "n", "list"} {
				dec.Locate(c, &l)
				if !l.Field([]byte(key)) || key == "list" && !l.Index(0) || l.Expand() != nil {
					continue
				}
				l.SelectTextEqual(nil, []byte("new york city 7"))
			}
		}
		leaves := expandLeaves(&dec)
		if leaves != nil && !errors.Is(leaves, ErrCorrupt) {
			t.Fatal(leaves)
		}
		for c := range dec.Columns() {
			if _, err := dec.Column(c); err != nil && !errors.Is(err, ErrCorrupt) {
				t.Fatal(err)
			}
		}
	})
}

// A table serves the stream it was trained in, and no other: a reused writer
// sends exactly what a fresh one would.
func TestSymbolTablesStayInTheirStream(t *testing.T) {
	column := func(text string) []string {
		var values []string
		for i := range 9000 {
			values = append(values, cw.Quote(fmt.Sprintf("%s number %x stays", text, i*7919)))
		}
		return values
	}
	secret, public := column("the secret launch code"), column("weather report for lisbon")
	stream := func(w *StreamWriter, values []string) []byte {
		w.Reset(1, nil)
		for part := range slices.Chunk(values, 1000) {
			if err := w.AppendBlocks(len(part), textBlock(part), []int{0}); err != nil {
				t.Fatal(err)
			}
		}
		return bytes.Clone(w.Finish())
	}
	fresh := stream(NewStreamWriter(1, StreamOptions{BatchRows: 3000}), public)
	reused := NewStreamWriter(1, StreamOptions{BatchRows: 3000})
	stream(reused, secret)
	m := &reused.enc.cols[0].strSymbols
	if len(m.syms) == 0 {
		t.Fatal("the column kept no table")
	}
	if got := stream(reused, public); !bytes.Equal(got, fresh) {
		t.Fatal("a reused writer's stream depends on the stream before it")
	}
}

// Symbols are for rows read as stored columns. Text that arrives finished, as
// a whole document or a cell, is sent as it is, and a batch of both goes by
// the larger part.
func TestSymbolsOnlyForStoredColumns(t *testing.T) {
	for _, kind := range []string{"string", "document"} {
		values := make([]string, 4000)
		size := 0
		for i := range values {
			values[i] = fmt.Sprintf("left at the front desk of building %x by the porter", i*7919)
			if kind == "string" {
				values[i] = cw.Quote(values[i])
			} else {
				values[i] = fmt.Sprintf(`{"note":%s}`, cw.Quote(values[i]))
			}
			size += len(values[i])
		}
		rows := textColumn(values...)
		for _, tc := range []struct {
			name           string
			blocks, copied int
			cells          bool
			coded          bool
		}{
			{"blocks", 4000, 0, false, true},
			{"stored whole", 0, 4000, false, false},
			{"cells", 0, 4000, true, false},
			{"mostly blocks", 2500, 1500, false, true},
			{"mostly stored whole", 1500, 2500, false, false},
			{"mostly cells", 1500, 2500, true, false},
		} {
			w := NewStreamWriter(1, StreamOptions{BatchRows: 1 << 20})
			// Two streams: the first one's choice must not reach the second.
			for range 2 {
				w.Reset(1, nil)
				if tc.blocks != 0 {
					if err := w.AppendBlocks(tc.blocks, textBlock(values[:tc.blocks]), []int{0}); err != nil {
						t.Fatal(err)
					}
				}
				if tc.cells {
					if err := w.encodeRange(&rows, tc.blocks, len(values)); err != nil {
						t.Fatal(err)
					}
				} else {
					for _, v := range values[tc.blocks:] {
						if err := w.AppendSpellings([][]byte{[]byte(v)}, []int{0}); err != nil {
							t.Fatal(err)
						}
					}
				}
				stream := w.Finish()
				if coded := len(stream) < size*2/3; coded != tc.coded {
					t.Errorf("%s, %s: %d bytes of %d, coded %v", kind, tc.name, len(stream), size, coded)
				}
				var dec Decoder
				var got Rows
				if err := dec.DecodeRows(&got, stream, rowLimits(1)); err != nil {
					t.Fatal(err)
				}
				sameRows(t, tc.name, &got, &rows)
			}
		}
	}
}
