package tableaccess

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestLane32DTopFieldEdgeCases(t *testing.T) {
	longClean := strings.Repeat("a", 120)
	longEscaped := strings.Repeat("b", 40) + `\"` + strings.Repeat("c", 60) + `\\` + strings.Repeat("d", 30)
	docs := []string{
		`{}`,
		`{"":1,"a":2}`,
		`{"a":1,"a":2,"b":"x\"y\\z","c":true,"d":false,"e":null}`,
		`{"a":"` + longClean + `","z":42}`,
		`{"a":"` + longEscaped + `","z":99}`,
		`{"nested":{"a":[1,2,{"a":"inner\"}"}]},"z":-12345}`,
		`{"arr":["a","b\"c",{"k":[1,true,false,null]}],"z":3.14e-2}`,
		`{"k":"trailing\\","z":7}`,
		`{"long_field_name_over_16_bytes":123456,"z":8}`,
		`{"a\u0062":1,"z":9}`,
		`{ "z" : 11 , "a" : 22 }`,
		`{"a":truee}`,
		`{"a":123`,
		`{"a":"unterminated`,
		`{"a":"bad\`,
		`not json`,
	}
	names := []string{"", "a", "b", "c", "d", "e", "z", "nested", "arr", "k", "long_field_name_over_16_bytes", "ab", "missing"}
	for _, d := range docs {
		for _, name := range names {
			val, found, ok := topField([]byte(d), name)
			if !ok {
				continue
			}
			p, err := NewPushdown([]string{name}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			raw, has, err := p.columns[0].pointer.GetRaw([]byte(d))
			if err != nil || has != found || !bytes.Equal(raw.Src, val) {
				t.Fatalf("doc=%q name=%q: topField=(%q,%v,true) pointer=(%q,%v,%v)", d, name, val, found, raw.Src, has, err)
			}
		}
	}
}

func TestLane32DDecodePushdownLargeAndBool(t *testing.T) {
	// Exercise >8 columns/terms/projections so both stack-buffer and heap paths run.
	const n = 12
	cols := make([]Column, n)
	terms := make([]Term, n)
	proj := make([]int, n)
	for i := range n {
		cols[i] = Column{Name: fmt.Sprintf("col_%02d", i), Purpose: PurposeFilter | PurposeOutputText}
		proj[i] = n - 1 - i
		switch i % 4 {
		case 0:
			terms[i] = Term{Column: i, Op: OpGE, Kind: LitNumber, Lit: fmt.Appendf(nil, "%d", i)}
		case 1:
			terms[i] = Term{Column: i, Op: OpEQ, Kind: LitBool, Lit: []byte("true")}
		case 2:
			terms[i] = Term{Column: i, Op: OpNE, Kind: LitBool, Lit: []byte("false")}
		case 3:
			terms[i] = Term{Column: i, Op: OpEQ, Kind: LitString, Lit: fmt.Appendf(nil, "v%d", i)}
		}
	}
	spec, err := NewPushdownColumns(cols, terms, proj)
	if err != nil {
		t.Fatal(err)
	}
	wire := spec.AppendBinary(nil)
	back, consumed, err := DecodePushdown(wire)
	if err != nil || consumed != len(wire) {
		t.Fatalf("DecodePushdown: consumed=%d/%d err=%v", consumed, len(wire), err)
	}
	if back.String() != spec.String() || !bytes.Equal(back.AppendBinary(nil), wire) {
		t.Fatalf("round-trip mismatch:\n got %s\nwant %s", back.String(), spec.String())
	}
	// Small spec (<8) round-trip with empty key and bool literal.
	small, err := NewPushdown([]string{"", "flag"}, []Term{
		{Column: 0, Op: OpEQ, Kind: LitNumber, Lit: []byte("1")},
		{Column: 1, Op: OpEQ, Kind: LitBool, Lit: []byte("false")},
	}, []int{0, 1})
	if err != nil {
		t.Fatal(err)
	}
	swire := small.AppendBinary(nil)
	sback, sn, err := DecodePushdown(swire)
	if err != nil || sn != len(swire) || sback.String() != small.String() {
		t.Fatalf("small round-trip mismatch: %d/%d %v %s vs %s", sn, len(swire), err, sback, small)
	}
}

func TestLane32DMergeReaderGetBatchedRuns(t *testing.T) {
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			open, _, closeFn := be.open(t, seedRows(20))
			defer closeFn()
			ws := &WriteSet{log: &writeLog{}}
			ws.stage([]byte("k0003"), []byte(`{"n":300}`), false)
			ws.stage([]byte("k0007"), nil, true)
			ws.stage([]byte("k0012"), []byte(`{"n":1200}`), false)
			r := new(MergeReader)
			r.Reset(open(), &stagedAt{ws, len(ws.log.versions)})
			keys := [][]byte{
				[]byte("k0000"), []byte("k0001"), []byte("k0002"), // unshadowed run
				[]byte("k0003"),                                     // shadowed replace
				[]byte("k0004"), []byte("missing"), []byte("k0006"), // unshadowed run with miss
				[]byte("k0007"),                  // shadowed delete
				[]byte("k0010"), []byte("k0011"), // unshadowed run
				[]byte("k0012"),                  // shadowed replace
				[]byte("k0015"), []byte("k0019"), // trailing unshadowed run
			}
			var dst RowBatch
			found := make([]bool, len(keys))
			if err := r.Get(t.Context(), keys, &dst, found); err != nil {
				t.Fatal(err)
			}
			wantFound := []bool{true, true, true, true, true, false, true, false, true, true, true, true, true}
			if !slices.Equal(found, wantFound) {
				t.Fatalf("found=%v, want %v", found, wantFound)
			}
			var gotKeys []string
			for i := range dst.Len() {
				gotKeys = append(gotKeys, string(dst.Key(i)))
			}
			wantKeys := []string{"k0000", "k0001", "k0002", "k0003", "k0004", "k0006", "k0010", "k0011", "k0012", "k0015", "k0019"}
			if !slices.Equal(gotKeys, wantKeys) {
				t.Fatalf("keys=%v, want %v", gotKeys, wantKeys)
			}
			// Verify replaced values match staged docs.
			if string(dst.Doc(3)) != `{"n":300}` || string(dst.Doc(8)) != `{"n":1200}` {
				t.Fatalf("shadowed docs wrong: %q %q", dst.Doc(3), dst.Doc(8))
			}
		})
	}
}

func TestLane32DClaimsAllInsertAndAllDelete(t *testing.T) {
	var c Changes
	var cl Claims
	empty := &noRows{}
	ctx := context.Background()

	// All deletes.
	c.Delete([]byte("a"), nil)
	c.Delete([]byte("b"), nil)
	if err := cl.Read(ctx, empty, &c); err != nil {
		t.Fatal(err)
	}
	if len(cl.keys) != 0 || !cl.Take(&c, 0) || !cl.Take(&c, 1) {
		t.Fatalf("all-delete failed: keys=%d", len(cl.keys))
	}

	// All inserts (duplicate key detected).
	c.Reset()
	c.Insert([]byte("a"), []byte(`{}`))
	c.Insert([]byte("b"), []byte(`{}`))
	c.Insert([]byte("a"), []byte(`{}`))
	if err := cl.Read(ctx, empty, &c); err != nil {
		t.Fatal(err)
	}
	if !cl.Take(&c, 0) || !cl.Take(&c, 1) || cl.Take(&c, 2) {
		t.Fatalf("all-insert duplicate check failed")
	}
}

func BenchmarkLane32DDecodePushdown(b *testing.B) {
	spec, err := NewPushdown([]string{"n", "s", "b", "id"}, []Term{
		{Column: 0, Op: OpGE, Kind: LitNumber, Lit: []byte("100")},
		{Column: 1, Op: OpEQ, Kind: LitString, Lit: []byte("active")},
		{Column: 2, Op: OpEQ, Kind: LitBool, Lit: []byte("true")},
	}, []int{3, 0, 1})
	if err != nil {
		b.Fatal(err)
	}
	wire := spec.AppendBinary(nil)
	b.ReportAllocs()
	for b.Loop() {
		p, n, err := DecodePushdown(wire)
		if err != nil || n != len(wire) || p == nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane32DTopField(b *testing.B) {
	shortDoc := []byte(`{"id":"k0042","a":42,"x":1,"y":"foo","z":true,"b":"bar","c":99,"w":null}`)
	longDoc := []byte(`{"id":"k0042","long_key_name":"` + strings.Repeat("x", 80) + `","desc":"hello \"world\" \\ end","n":123456,"flag":true}`)
	b.Run("short", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			v, found, ok := topField(shortDoc, "c")
			if !ok || !found || len(v) != 2 {
				b.Fatal("bad lookup")
			}
		}
	})
	b.Run("long_escaped", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			v, found, ok := topField(longDoc, "n")
			if !ok || !found || len(v) != 6 {
				b.Fatal("bad lookup")
			}
		}
	})
}

func BenchmarkLane32DPushEvalSelectivity(b *testing.B) {
	const rows = 1024
	keys := make([][]byte, rows)
	docs := make([][]byte, rows)
	for i := range rows {
		keys[i] = fmt.Appendf(nil, "k%04d", i)
		docs[i] = fmt.Appendf(nil, `{"id":"k%04d","n":%d,"s":"%s"}`, i, i, []string{"alpha", "beta", "gamma", "delta"}[i&3])
	}
	for _, tc := range []struct {
		name   string
		cutoff string
		want   int
	}{
		{"int_10pct", "103", 103},
		{"int_50pct", "512", 512},
		{"int_90pct", "922", 922},
	} {
		push, err := NewPushdown([]string{"n"}, []Term{{Column: 0, Op: OpLT, Kind: LitNumber, Lit: []byte(tc.cutoff)}}, nil)
		if err != nil {
			b.Fatal(err)
		}
		var batch RowBatch
		var e PushEval
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				batch.Reset()
				for i := range rows {
					batch.appendBorrowed(keys[i], docs[i])
				}
				if err := e.Apply(push, &batch, 0); err != nil {
					b.Fatal(err)
				}
				if batch.Len() != tc.want {
					b.Fatalf("got %d, want %d", batch.Len(), tc.want)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
		})
	}
	strPush, err := NewPushdown([]string{"s"}, []Term{{Column: 0, Op: OpEQ, Kind: LitString, Lit: []byte("beta")}}, nil)
	if err != nil {
		b.Fatal(err)
	}
	var batch RowBatch
	var e PushEval
	b.Run("string_eq_25pct", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			batch.Reset()
			for i := range rows {
				batch.appendBorrowed(keys[i], docs[i])
			}
			if err := e.Apply(strPush, &batch, 0); err != nil {
				b.Fatal(err)
			}
			if batch.Len() != rows/4 {
				b.Fatalf("got %d, want %d", batch.Len(), rows/4)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	})
}

func BenchmarkLane32DMergeReaderGet(b *testing.B) {
	open, _, closeFn := openHeap(b, seedRows(4096))
	defer closeFn()
	ws := &WriteSet{log: &writeLog{}}
	for i := 0; i < 4096; i += 64 {
		ws.stage(fmt.Appendf(nil, "k%04d", i), []byte(`{"n":999}`), false)
	}
	r := new(MergeReader)
	r.Reset(open(), &stagedAt{ws, len(ws.log.versions)})
	keys := make([][]byte, 256)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "k%04d", i*7)
	}
	found := make([]bool, len(keys))
	var dst RowBatch
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		dst.Reset()
		if err := r.Get(ctx, keys, &dst, found); err != nil {
			b.Fatal(err)
		}
	}
}
