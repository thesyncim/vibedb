package colwire

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	cw "github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/internal/jsonb"
	"github.com/thesyncim/vibedb/query"
)

// spaced is the jsonb text of doc: PostgreSQL's key order and spacing.
func spaced(t testing.TB, doc string) string {
	v, err := jsonb.Encode(nil, []byte(doc))
	if err != nil {
		t.Fatalf("%.200s: %v", doc, err)
	}
	return string(jsonb.Value(v).AppendText(nil))
}

// hardDocs are values whose exact spelling is easy to lose.
var hardDocs = []string{
	`{}`, `[]`, `{"a":1}`, `{"a": 1}`, `{ "a":1}`, `{"a":1 }`, `{"a" :1}`, `{"a":  1}`, "{\"a\":\t1}",
	`{"a":1,"b":2}`, `{"a": 1, "b": 2}`, `{"a":1, "b":2}`, `{"a": 1,"b": 2}`, `{"a":1,"a":2}`,
	`{"":""}`, `{"a\"b":1}`, `{"\u0061":1,"a":2}`, `{"a":"x\ny","b":"\u00e9","c":"é"}`,
	`[1]`, `[1,2]`, `[1, 2]`, `[1 ,2]`, `[ ]`, `{ }`, `[[],[[]],{}]`, `[{"a":[{"a":[{"a":null}]}]}]`,
	`{"n":-0}`, `{"n":-0.0}`, `{"n":1.50,"m":1.5}`, `{"n":1e5}`, `{"n":1E-7}`, `{"n":9223372036854775807}`,
	`{"n":-9223372036854775808}`, `{"n":9223372036854775808}`, `{"n":0.00000000000000000000001}`,
	`{"a":null,"b":true,"c":false,"d":{"e":[null,true]}}`, `{"a":{"b":1, "c":2},"d":[1,2]}`,
	`{"k":"} ] , : \" {"}`, `{"a":"","b":{},"c":[]}`,
}

func nestedDoc(depth int) string {
	return strings.Repeat(`{"a":[`, depth) + "1" + strings.Repeat(`]}`, depth)
}

func shredDocs(t testing.TB) [][]string {
	hard := append([]string(nil), hardDocs...)
	hard = append(hard, nestedDoc(3), nestedDoc(40), nestedDoc(5000))
	sets := [][]string{hard}
	for range 40 { // repeated, so that shredding them pays
		sets[0] = append(sets[0], hardDocs...)
	}
	for _, c := range cw.Corpora(400) {
		sets = append(sets, c.Docs)
		var pg []string
		for _, d := range c.Docs {
			pg = append(pg, spaced(t, d))
		}
		sets = append(sets, pg)
	}
	r := rand.New(rand.NewPCG(3, 4))
	var random, mixed []string
	for range 600 {
		random = append(random, randomDoc(r, 0))
		mixed = append(mixed, sets[r.IntN(len(sets))][r.IntN(40)])
	}
	return append(sets, random, mixed)
}

// randomDoc is an object or array over a small key and value alphabet, so
// shapes repeat, nest and conflict in type.
func randomDoc(r *rand.Rand, depth int) string {
	value := func() string {
		if depth < 4 && r.IntN(3) == 0 {
			return randomDoc(r, depth+1)
		}
		return []string{"null", "true", "false", "0", strconv.Itoa(r.IntN(1000) - 500), "1.5", "2.50", `"x"`,
			`"` + strconv.Itoa(r.IntN(50)) + `"`, `"e\t"`, "1e3"}[r.IntN(11)]
	}
	n := r.IntN(5)
	var parts []string
	if r.IntN(3) == 0 {
		for range n {
			parts = append(parts, value())
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	for _, k := range r.Perm(7)[:n] {
		parts = append(parts, fmt.Sprintf(`"k%d":%s`, k, value()))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// encodeDocs adds one column of documents; "" is NULL.
func encodeDocs(enc *Encoder, docs []string) {
	for _, d := range docs {
		if d == "" {
			enc.AppendNull(0)
		} else {
			enc.AppendCell(0, query.JSONValueCell([]byte(d)))
		}
		enc.EndRow()
	}
}

func checkDocs(t testing.TB, dec *Decoder, docs []string) {
	t.Helper()
	cells, err := dec.Column(0)
	if err != nil {
		t.Fatal(err)
	}
	if len(cells) != len(docs) {
		t.Fatalf("%d rows, want %d", len(cells), len(docs))
	}
	for i, d := range docs {
		if d == "" {
			d = "null"
		}
		if got := string(cells[i].AppendJSON(nil)); got != d {
			t.Fatalf("row %d:\n got %.300s\nwant %.300s", i, got, d)
		}
	}
}

// TestAppendSpelling: stored spellings and the cells parsed from them encode
// to the same batch.
func TestAppendSpelling(t *testing.T) {
	cells, raw := NewEncoder(1, Options{Shred: true}), NewEncoder(1, Options{Shred: true})
	for _, sp := range append(append([]string{"null"}, spellings...), hardDocs...) {
		if sp == "" {
			continue
		}
		cells.AppendCell(0, cw.SpellCell(sp))
		cells.EndRow()
		raw.AppendSpelling(0, []byte(sp))
		raw.EndRow()
	}
	if a, b := cells.AppendBatch(nil), raw.AppendBatch(nil); !bytes.Equal(a, b) {
		t.Fatalf("batches differ: %d and %d bytes", len(a), len(b))
	}
}

func boundedBatch(t testing.TB, enc *Encoder) []byte {
	t.Helper()
	bound := enc.Bound()
	batch := enc.AppendBatch(nil)
	if len(batch) > bound {
		t.Fatalf("%d bytes over bound %d", len(batch), bound)
	}
	return batch
}

func TestShredExactText(t *testing.T) {
	for _, docs := range shredDocs(t) {
		for _, lz := range []bool{false, true} {
			// All at once, and as a stream of uneven batches through one
			// encoder and decoder.
			enc := NewEncoder(1, Options{Shred: true, LZ4: lz})
			encodeDocs(enc, docs)
			var dec Decoder
			if _, err := dec.Decode(boundedBatch(t, enc)); err != nil {
				t.Fatal(err)
			}
			checkDocs(t, &dec, docs)

			enc = NewEncoder(1, Options{LZ4: lz})
			encodeDocs(enc, docs)
			if _, err := dec.Decode(boundedBatch(t, enc)); err != nil {
				t.Fatal(err)
			}
			if j := dec.View(0).JSON(); j != nil {
				if _, ok := j.Text(); !ok {
					t.Fatal("shredded without Options.Shred")
				}
			}
			checkDocs(t, &dec, docs)

			enc, dec = NewEncoder(1, Options{Shred: true, LZ4: lz, Stream: true}), Decoder{}
			for at, n := 0, 1; at < len(docs); at, n = at+n, n%37+3 {
				part := append([]string{""}, docs[at:min(at+n, len(docs))]...)
				encodeDocs(enc, part)
				if _, err := dec.Decode(boundedBatch(t, enc)); err != nil {
					t.Fatalf("stream at %d: %v", at, err)
				}
				checkDocs(t, &dec, part)
				if n%2 == 0 {
					dec.Release()
				}
			}
		}
	}
}

// TestShredFallsBackToText: whatever the documents, a batch is no larger than
// one that carries their text, or with LZ4 no more than 1/32 larger: bare
// scalars between the documents leave the text for vectors of their own, and
// repeated ones compress better beside the documents they repeat with.
func TestShredFallsBackToText(t *testing.T) {
	r := rand.New(rand.NewPCG(8, 9))
	var dataKeys []string
	for range 200 {
		dataKeys = append(dataKeys, fmt.Sprintf(`{"user%d":%d}`, r.IntN(1e9), r.IntN(9)))
	}
	for set, docs := range append(shredDocs(t), dataKeys) {
		for _, lz := range []bool{false, true} {
			for _, n := range []int{1, 2, 20, len(docs)} {
				enc := NewEncoder(1, Options{Shred: true, LZ4: lz})
				enc.symbolsFrom = 512
				encodeDocs(enc, docs[:n])
				got := len(enc.AppendBatch(nil))
				enc = NewEncoder(1, Options{LZ4: lz})
				enc.symbolsFrom = 512
				encodeDocs(enc, docs[:n])
				limit := len(enc.AppendBatch(nil))
				if lz {
					limit += limit / 32
				}
				if got > limit {
					t.Fatalf("set %d lz4 %v, %d docs: %d bytes, text %d", set, lz, n, got, limit)
				}
			}
		}
	}
}

// TestShredStreamOrder: a batch read out of its stream fails instead of
// taking keys from the wrong catalog.
func TestShredStreamOrder(t *testing.T) {
	docs := cw.Corpora(30)[0].Docs
	enc := NewEncoder(1, Options{Shred: true, Stream: true})
	encodeDocs(enc, docs[:10])
	enc.AppendBatch(nil)
	encodeDocs(enc, docs[10:20])
	second := enc.AppendBatch(nil)
	var dec Decoder
	if _, err := dec.Decode(second); err == nil {
		t.Fatal("second batch decoded without the first")
	}
	enc.Reset(1)
	encodeDocs(enc, docs[20:])
	if _, err := dec.Decode(enc.AppendBatch(nil)); err != nil {
		t.Fatalf("a new stream after Reset: %v", err)
	}
	checkDocs(t, &dec, docs[20:])
}

// TestShredCatalogBound: keys that are data, mixed with documents worth
// shredding, do not grow the stream's catalog past its credit, and writer and
// reader agree on what it holds.
func TestShredCatalogBound(t *testing.T) {
	enc := NewEncoder(1, Options{Shred: true, Stream: true})
	var dec Decoder
	r := rand.New(rand.NewPCG(5, 6))
	logs := cw.Corpora(6000)[0].Docs
	for b := range 300 {
		docs := logs[b*20 : b*20+20]
		for range 4 {
			docs = append(docs, fmt.Sprintf(`{"user%d":%d,"user%d":1}`, r.IntN(1e9), r.IntN(9), int64(1e9)+r.Int64N(1e9)))
		}
		encodeDocs(enc, docs)
		if _, err := dec.Decode(enc.AppendBatch(nil)); err != nil {
			t.Fatal(err)
		}
		checkDocs(t, &dec, docs)
		n := enc.cols[0].node
		if held := dec.cols[0].json.held; held.keys != n.sentKeys || held.shapes != n.sentShapes {
			t.Fatalf("batch %d: reader holds %v, writer sent %d keys and %d shapes", b, held, n.sentKeys, n.sentShapes)
		}
	}
	// The ten log keys and their shape earn about 90 bytes a batch.
	n := enc.cols[0].node
	if keys, _, size := n.stats(); size > catalogCredit+300*100 || len(n.keys) > 4*keys+1024 {
		t.Fatalf("catalog holds %d keys, %d bytes; the encoder %d keys", keys, size, len(n.keys))
	}
}

// stats counts the entries the reader holds and the bytes charged for them.
func (n *jsonNode) stats() (keys, shapes, bytes int) {
	if n == nil {
		return
	}
	add := func(m *jsonNode) {
		k, s, b := m.stats()
		keys, shapes, bytes = keys+k, shapes+s, bytes+b
	}
	for i := range n.keys {
		if n.keys[i].wire >= 0 {
			keys++
			bytes += len(n.keys[i].text) + 16
		}
		add(n.cols[i].node)
	}
	for _, s := range n.shapes {
		if s.wire >= 0 {
			shapes++
			bytes += 16 + 5*len(s.cols)
		}
	}
	if n.elem != nil {
		add(n.elem.node)
	}
	return
}

// locate runs a path whose decimal steps index arrays.
func locate(dec *Decoder, path []string) (*Located, bool) {
	var l Located
	dec.Locate(0, &l)
	for _, p := range path {
		var ok bool
		if n, err := strconv.Atoi(p); err == nil {
			ok = l.Index(n)
		} else {
			ok = l.Field([]byte(p))
		}
		if !ok {
			return nil, false
		}
	}
	return &l, true
}

func TestShredPaths(t *testing.T) {
	paths := [][]string{{"status"}, {"level"}, {"latency_ms"}, {"actor", "login"}, {"public"},
		{"payload", "commits", "0", "author", "name"}, {"payload", "commits", "-1", "message"}, {"payload", "commits", "7"},
		{"attr_33"}, {"flag_03"}, {"readings", "40"}, {"readings", "-1"}, {"k1"}, {"k1", "k2"}, {"0"}, {"k3", "1"},
		{"0", "k0", "k1"}, {"missing"}, {"k1", "missing"}}
	answered := 0
	for set, docs := range shredDocs(t) {
		docs = append([]string{""}, docs...)
		enc := NewEncoder(1, Options{Shred: true})
		encodeDocs(enc, docs)
		var dec Decoder
		if _, err := dec.Decode(enc.AppendBatch(nil)); err != nil {
			t.Fatal(err)
		}
		for _, path := range paths {
			l, ok := locate(&dec, path)
			if !ok {
				continue
			}
			answered++
			keys := make([][]byte, len(path))
			for i := range path {
				keys[i] = []byte(path[i])
			}
			// The oracle is the binary value, itself checked against
			// PostgreSQL 16 goldens.
			want := map[int32]string{}
			wantText := map[int32]string{}
			for r, d := range docs {
				if d == "" {
					continue
				}
				v, err := jsonb.Encode(nil, []byte(d))
				if err != nil {
					t.Fatal(err)
				}
				if got, ok := jsonb.Value(v).Path(keys); ok {
					want[int32(r)] = string(got.AppendText(nil))
					if got.Kind() != jsonb.Null {
						wantText[int32(r)] = string(got.AppendUnquoted(nil))
					}
				}
			}
			if len(l.Rows) != len(want) || len(l.At) != len(want) {
				t.Fatalf("set %d %v: %d rows, want %d", set, path, len(l.Rows), len(want))
			}
			if len(want) == 0 {
				continue
			}
			var texts []string
			l.View.rewind()
			for range l.View.rows {
				texts = append(texts, string(l.View.appendNext(nil, maxInt)))
			}
			for i, row := range l.Rows {
				if got := spaced(t, "["+texts[l.At[i]]+"]"); got != "["+want[row]+"]" {
					t.Fatalf("set %d %v row %d: %s, want [%s]", set, path, row, got, want[row])
				}
			}
			for _, probe := range []string{"true", "false", "", "1.5", "2.50", "-3", "0",
				wantText[l.Rows[0]], wantText[l.Rows[len(l.Rows)/2]]} {
				sel, ok := l.SelectTextEqual(nil, []byte(probe))
				if !ok {
					continue
				}
				var exp []int32
				for _, row := range l.Rows {
					if text, ok := wantText[row]; ok && text == probe {
						exp = append(exp, row)
					}
				}
				if fmt.Sprint(sel) != fmt.Sprint(exp) {
					t.Fatalf("set %d %v = %q: rows %v, want %v", set, path, probe, sel, exp)
				}
			}
		}
	}
	if answered < 150 {
		t.Fatalf("only %d paths were answered in place", answered)
	}
}

func TestShredZeroAllocs(t *testing.T) {
	for _, c := range cw.Corpora(512) {
		for _, stream := range []bool{false, true} {
			enc := NewEncoder(1, Options{Shred: true, Stream: stream})
			var dec Decoder
			var l Located
			cells := make([]query.Cell, len(c.Docs))
			for i, d := range c.Docs {
				cells[i] = query.JSONValueCell([]byte(d))
			}
			var steps [][]byte
			for _, p := range c.Path {
				steps = append(steps, []byte(p))
			}
			var buf []byte
			sel := make([]int32, 0, len(cells))
			run := func() {
				for _, cell := range cells {
					enc.AppendCell(0, cell)
					enc.EndRow()
				}
				buf = enc.AppendBatch(buf[:0])
				if _, err := dec.Decode(buf); err != nil {
					t.Fatal(err)
				}
				if _, err := dec.Column(0); err != nil {
					t.Fatal(err)
				}
				dec.Locate(0, &l)
				for _, s := range steps {
					ok := false
					if n, isInt := parseInt(s); isInt {
						ok = l.Index(int(n))
					} else {
						ok = l.Field(s)
					}
					if !ok {
						t.Fatal("not answered in place")
					}
				}
				sel, _ = l.SelectTextEqual(sel[:0], steps[0])
			}
			for range 4 {
				run()
			}
			if n := testing.AllocsPerRun(5, run); n != 0 {
				t.Errorf("%s stream %v: %v allocs per batch", c.Name, stream, n)
			}
		}
	}
}

// TestShredMaxBytes: a small batch whose text is huge, an array that repeats
// one long string, is refused before the text is built.
func TestShredMaxBytes(t *testing.T) {
	long := `"` + strings.Repeat("x", 10000) + `"`
	doc := "[" + long + strings.Repeat(","+long, 2000) + "]"
	enc := NewEncoder(1, Options{Shred: true})
	encodeDocs(enc, []string{doc})
	batch := enc.AppendBatch(nil)
	if len(batch) > 20000 {
		t.Fatalf("%d bytes: the string is not shared", len(batch))
	}
	dec := Decoder{MaxBytes: 1 << 20}
	if _, err := dec.Decode(batch); err != nil {
		t.Fatal(err)
	}
	if _, err := dec.Column(0); err == nil {
		t.Fatalf("rendered %d bytes under a 1 MiB limit", len(doc))
	}
	if cap(dec.text) > 4<<20 {
		t.Fatalf("held %d bytes under a 1 MiB limit", cap(dec.text))
	}
	dec = Decoder{}
	if _, err := dec.Decode(batch); err != nil {
		t.Fatal(err)
	}
	checkDocs(t, &dec, []string{doc})
}

func FuzzShred(f *testing.F) {
	for _, d := range hardDocs {
		f.Add([]byte(d), []byte(`{"a":1}`))
	}
	f.Fuzz(func(t *testing.T, a, b []byte) {
		enc := NewEncoder(1, Options{Shred: true, Stream: true})
		var dec Decoder
		var docs []string
		for _, raw := range [][]byte{a, b, a, a, b} {
			if _, err := query.ParseJSONCell(raw); err == nil && len(raw) > 0 && (raw[0] == '{' || raw[0] == '[') {
				docs = append(docs, string(raw))
			}
		}
		for range 3 {
			encodeDocs(enc, docs)
			if _, err := dec.Decode(boundedBatch(t, enc)); err != nil {
				t.Fatal(err)
			}
			checkDocs(t, &dec, docs)
		}
	})
}

func FuzzDecodeShredded(f *testing.F) {
	for _, docs := range shredDocs(f) {
		enc := NewEncoder(1, Options{Shred: true, Stream: true})
		encodeDocs(enc, docs[:20])
		first := enc.AppendBatch(nil)[batchHeader:]
		encodeDocs(enc, docs[60:80])
		f.Add(first, enc.AppendBatch(nil)[batchHeader:])
	}
	f.Fuzz(func(t *testing.T, a, b []byte) {
		dec := Decoder{MaxRows: 1 << 12, MaxBytes: 1 << 22}
		for _, body := range [][]byte{a, b} {
			if dec.decodeBody(bytes.Clone(body)) != nil {
				return
			}
			for c := range dec.Columns() {
				var l Located
				dec.Locate(c, &l)
				l.Index(0)
				if l.Field([]byte("a")) {
					l.SelectTextEqual(nil, []byte("1"))
				}
				dec.Column(c)
			}
			dec.Release()
		}
	})
}
