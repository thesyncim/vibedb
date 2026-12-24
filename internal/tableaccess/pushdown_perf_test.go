package tableaccess

import (
	"fmt"
	"testing"

	vibejson "github.com/thesyncim/vibejson"
)

func TestParseFastInt64Parity(t *testing.T) {
	cases := []string{
		"", "0", "-0", "00", "01", "-01", "1", "-1", "42", "-42",
		"999999999999999999", "-999999999999999999",
		"1000000000000000000", "9223372036854775807", "-9223372036854775808",
		"1.0", "1e2", "1.5", `"1"`, "true", "null", "-",
	}
	for _, s := range cases {
		fv, fok := parseFastInt64([]byte(s))
		if fok {
			rv, rok := (vibejson.RawValue{Src: []byte(s)}).Int64()
			if !rok || fv != rv {
				t.Fatalf("parseFastInt64(%q) = (%d, true), RawValue.Int64 = (%d, %v)", s, fv, rv, rok)
			}
		}
	}
}

func TestMultiColumnProjectionParityAndZeroAllocs(t *testing.T) {
	push, err := NewPushdown(
		[]string{"c", "a", "missing", "b"},
		[]Term{{Column: 1, Op: OpGE, Kind: LitNumber, Lit: []byte("0")}},
		[]int{0, 1, 2, 3},
	)
	if err != nil {
		t.Fatal(err)
	}
	docs := []string{
		`{"b":"hi","a":1,"c":true}`,
		`{"a":1,"a":2,"b":"x","c":false,"d":{"nested":[1,2,3]}}`,
		`{"\u0061":3,"b":"esc","c":null}`,
		`{"a":4}`,
		`{}`,
	}
	for _, doc := range docs {
		got, err := push.appendProjected(nil, []byte(doc))
		if err != nil {
			t.Fatalf("appendProjected(%s): %v", doc, err)
		}
		// Compare against reference per-column extraction.
		var want []byte
		want = append(want, '{')
		first := true
		for _, c := range push.project {
			col := &push.columns[c]
			raw, has, err := col.pointer.GetRaw([]byte(doc))
			if err != nil {
				t.Fatalf("pointer.GetRaw(%s, %s): %v", doc, col.name, err)
			}
			if !has {
				continue
			}
			if !first {
				want = append(want, ',')
			}
			first = false
			want = append(want, col.quoted...)
			want = append(want, raw.Src...)
		}
		want = append(want, '}')
		if string(got) != string(want) {
			t.Fatalf("doc=%s: got %s, want %s", doc, got, want)
		}
	}

	sample := []byte(`{"id":"k0042","a":42,"x":1,"y":"foo","z":true,"b":"bar","c":99,"w":null}`)
	dst := make([]byte, 0, len(sample))
	if allocs := testing.AllocsPerRun(500, func() {
		out, err := push.appendProjected(dst[:0], sample)
		if err != nil || len(out) == 0 {
			panic("appendProjected failed")
		}
	}); allocs != 0 {
		t.Fatalf("appendProjected allocs/run = %v, want 0", allocs)
	}
}

func TestPushEvalIntZeroAllocs(t *testing.T) {
	docs := make([][]byte, 1024)
	keys := make([][]byte, 1024)
	for i := range docs {
		keys[i] = []byte(fmt.Sprintf("k%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"id":"k%04d","n":%d}`, i, i))
	}
	push, err := NewPushdown([]string{"n"}, []Term{{Column: 0, Op: OpLT, Kind: LitNumber, Lit: []byte("103")}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var batch RowBatch
	var e PushEval
	// Warm once.
	for i := range docs {
		batch.appendBorrowed(keys[i], docs[i])
	}
	if err := e.Apply(push, &batch, 0); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		batch.Reset()
		for i := range docs {
			batch.appendBorrowed(keys[i], docs[i])
		}
		if err := e.Apply(push, &batch, 0); err != nil {
			panic(err)
		}
		if batch.Len() != 103 {
			panic("wrong count")
		}
	}); allocs != 0 {
		t.Fatalf("PushEval.Apply allocs/run = %v, want 0", allocs)
	}
}

func BenchmarkMultiColumnProjection(b *testing.B) {
	docs := make([][]byte, 1024)
	for i := range docs {
		docs[i] = []byte(fmt.Sprintf(`{"id":"k%04d","a":%d,"x":1,"y":"foo","z":true,"b":"bar","c":%d,"w":null}`, i, i, i*2))
	}
	push, err := NewPushdown([]string{"c", "a", "b", "id"}, nil, []int{0, 1, 2, 3})
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, 0, 256)
	b.ReportAllocs()
	for b.Loop() {
		for _, doc := range docs {
			out, err := push.appendProjected(dst[:0], doc)
			if err != nil || len(out) == 0 {
				b.Fatal(err)
			}
			dst = out
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(docs)), "ns/row")
}
