package tableaccess

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"
)

func TestPushdownProjection(t *testing.T) {
	rows := map[string]string{
		"a": `{"id":"a","n":1,"big":"xxxxxxxxxxxxxxxx","s":"keep"}`,
		"b": `{"id":"b","n":9,"big":"yyyyyyyyyyyyyyyy"}`,
		"c": `{ "s" : "x\"y" , "n" : 3 , "id":"c"}`,
	}
	push, err := NewPushdown([]string{"n", "s", "id"},
		[]Term{{Column: 0, Op: OpLT, Kind: LitNumber, Lit: []byte("5")}}, []int{1, 0})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"a": `{"s":"keep","n":1}`, "c": `{"s":"x\"y","n":3}`}
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			reader, _, closeFn := be.open(t, rows)
			defer closeFn()
			got := map[string]string{}
			if err := reader().Scan(context.Background(), Span{}, push, 0, func(b *RowBatch) error {
				for i := 0; i < b.Len(); i++ {
					got[string(b.Key(i))] = string(b.Doc(i))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("projected %v, want %v", got, want)
			}
		})
	}
}

// A transaction's staged rows pass through the same pushdown as the base's.
func TestPushdownOverStagedWrites(t *testing.T) {
	rows := seedRows(50)
	push, err := NewPushdown([]string{"n"}, []Term{{Column: 0, Op: OpGE, Kind: LitNumber, Lit: []byte("40")}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			reader, publisher, closeFn := be.open(t, rows)
			defer closeFn()
			txn := NewLocalTxn(map[string]LocalTable{"t": {Reader: reader(), Publisher: publisher}}, false)
			w, _ := txn.Writer("t")
			ctx := context.Background()
			_ = storeRow(ctx, w, []byte("k0001"), []byte(`{"n":100}`)) // now qualifies
			_ = storeRow(ctx, w, []byte("k0045"), []byte(`{"n":1}`))   // no longer qualifies
			_ = deleteRow(ctx, w, []byte("k0046"))
			_ = storeRow(ctx, w, []byte("zz"), []byte(`{"n":41}`))
			view, _ := txn.Reader("t")
			got := scanKeys(t, view, push)
			want := []string{"k0001", "k0040", "k0041", "k0042", "k0043", "k0044", "k0047", "k0048", "k0049", "zz"}
			if !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

func scanKeys(t *testing.T, r Reader, push *Pushdown) []string {
	t.Helper()
	var got []string
	if err := r.Scan(context.Background(), Span{}, push, 4, func(b *RowBatch) error {
		for i := 0; i < b.Len(); i++ {
			got = append(got, string(b.Key(i)))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	return got
}

func TestPushdownCodecRoundTrip(t *testing.T) {
	push, err := NewPushdown([]string{"n", "s", "b", "x/y~"},
		[]Term{
			{Column: 0, Op: OpGT, Kind: LitNumber, Lit: []byte("-12.5e3")},
			{Column: 1, Op: OpEQ, Kind: LitString, Lit: []byte("a\"b")},
			{Column: 2, Op: OpNE, Kind: LitBool, Lit: []byte("true")},
			{Column: 3, Op: OpIsNull},
			{Column: 0, Op: OpLT, Kind: LitNull},
		}, []int{3, 1})
	if err != nil {
		t.Fatal(err)
	}
	wire := push.AppendBinary([]byte("prefix"))[len("prefix"):]
	back, n, err := DecodePushdown(append(wire, "trailer"...))
	if err != nil {
		t.Fatal(err)
	}
	if n != len(wire) || back.String() != push.String() || !bytes.Equal(back.AppendBinary(nil), wire) {
		t.Fatalf("round trip: %d of %d bytes, %s vs %s", n, len(wire), back, push)
	}
	whole, _ := NewPushdown([]string{"n"}, []Term{{Column: 0, Op: OpGT, Kind: LitNumber, Lit: []byte("5")}}, nil)
	t.Logf("wire: %d bytes for %s; %d bytes for %s", len(wire), push, len(whole.AppendBinary(nil)), whole)
	for i := 0; i < len(wire); i++ {
		if _, _, err := DecodePushdown(wire[:i]); err == nil {
			t.Fatalf("truncated spec of %d bytes decoded", i)
		}
	}
}

func FuzzDecodePushdown(f *testing.F) {
	push, _ := NewPushdown([]string{"n", "s"},
		[]Term{{Column: 0, Op: OpGE, Kind: LitNumber, Lit: []byte("5")}, {Column: 1, Op: OpNotNull}}, []int{1})
	f.Add(push.AppendBinary(nil))
	f.Add([]byte{})
	f.Add([]byte{1, 1, 'n', 1, 0, 1, 2, 1, '5', 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		p, n, err := DecodePushdown(data)
		if err != nil {
			return
		}
		if n > len(data) {
			t.Fatalf("consumed %d of %d bytes", n, len(data))
		}
		// A decoded spec re-encodes to the bytes it came from, and runs.
		if !bytes.Equal(p.AppendBinary(nil), data[:n]) {
			t.Fatalf("re-encoding differs")
		}
		var b RowBatch
		b.Append([]byte("k"), []byte(`{"n":5,"s":"x","b":null}`))
		var e PushEval
		_ = e.Apply(p, &b, 0)
	})
}

// topField agrees with the validating pointer lookup on every document it
// accepts, including last-occurrence duplicates and nested strings.
func TestTopFieldMatchesPointer(t *testing.T) {
	docs := []string{
		`{}`, ` { "a" : 1 , "b":"x\"}" ,"a":[1,{"a":2}],"c":{"d":"]"}} `, `{"a":"\\"}`,
		`{"a":null,"b":true}`, `{"a\u0062":1}`, `[1]`, `{"a":-1.5e3}`, `{"x":"\\\"","a":"y"}`,
	}
	for _, d := range docs {
		for _, name := range []string{"a", "b", "c", "ab", "z"} {
			val, found, ok := topField([]byte(d), name)
			if !ok {
				continue
			}
			ptr, _ := NewPushdown([]string{name}, nil, nil)
			raw, has, err := ptr.columns[0].pointer.GetRaw([]byte(d))
			if err != nil || has != found || string(raw.Src) != string(val) {
				t.Fatalf("%s %s: topField %q %v, pointer %q %v %v", d, name, val, found, raw.Src, has, err)
			}
		}
	}
}

// BenchmarkPushEval isolates the evaluator on one cache-resident batch of
// 1024 lent rows: an integer comparison keeping 10%.
func BenchmarkPushEval(b *testing.B) {
	docs := make([][]byte, 1024)
	keys := make([][]byte, 1024)
	for i := range docs {
		keys[i] = []byte(fmt.Sprintf("k%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"id":"k%04d","n":%d}`, i, i))
	}
	push, _ := NewPushdown([]string{"n"}, []Term{{Column: 0, Op: OpLT, Kind: LitNumber, Lit: []byte("103")}}, nil)
	var batch RowBatch
	var e PushEval
	b.ReportAllocs()
	for b.Loop() {
		batch.Reset()
		for i := range docs {
			batch.appendBorrowed(keys[i], docs[i])
		}
		if err := e.Apply(push, &batch, 0); err != nil {
			b.Fatal(err)
		}
		if batch.Len() != 103 {
			b.Fatalf("kept %d", batch.Len())
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(docs)), "ns/row")
}
