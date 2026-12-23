package query

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestJSONBGinZeroUnsafe(t *testing.T) {
	data, err := os.ReadFile("sota_jsonb_gin_exec.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `"unsafe"`) {
		t.Fatal("sota_jsonb_gin_exec.go must not import unsafe")
	}
}

func makeJSONBGinFixture() [][]byte {
	return [][]byte{
		[]byte(`{"tenant_id":"t1","active":true,"score":42,"profile":{"tier":"pro","age":30},"tags":["alpha","beta"],"nullable":null}`),
		[]byte(`{"tenant_id":"t1","active":false,"score":42.0,"profile":{"tier":"free","age":25},"tags":["beta","gamma"],"empty_obj":{},"empty_arr":[]}`),
		[]byte(`{"tenant_id":"t2","active":true,"score":100,"profile":{"tier":"pro","age":40},"tags":[]}`),
		nil, // SQL NULL row
		[]byte(`["alpha","delta"]`),
		[]byte(`{"tenant_id":"t3","nullable":null,"tags":["epsilon"]}`),
		[]byte(`{"tenant_id":"t1","active":true,"profile":{"tier":"pro","nested":{"flag":true}},"tags":["alpha","gamma"]}`),
		[]byte(`{}`),
	}
}

func refJSONBExists(docs [][]byte, key string) []uint32 {
	var out []uint32
	for i, d := range docs {
		if d == nil {
			continue
		}
		var v any
		if json.Unmarshal(d, &v) != nil {
			continue
		}
		switch x := v.(type) {
		case map[string]any:
			if _, ok := x[key]; ok {
				out = append(out, uint32(i))
			}
		case []any:
			for _, e := range x {
				if s, ok := e.(string); ok && s == key {
					out = append(out, uint32(i))
					break
				}
			}
		}
	}
	return out
}

func refJSONBNotExists(docs [][]byte, key string) []uint32 {
	exist := make(map[uint32]bool)
	for _, id := range refJSONBExists(docs, key) {
		exist[id] = true
	}
	var out []uint32
	for i, d := range docs {
		if d == nil {
			continue
		}
		if !exist[uint32(i)] {
			out = append(out, uint32(i))
		}
	}
	return out
}

func TestJSONBGinOperatorsParityAndSerialization(t *testing.T) {
	docs := makeJSONBGinFixture()
	idx, err := BuildJSONBGinIndex(docs)
	if err != nil {
		t.Fatalf("BuildJSONBGinIndex: %v", err)
	}
	sc := NewJSONBGinScratch(idx.DocCount())

	// Strict PG `?`: key exists even when JSON value is null; absent key is false; SQL NULL excluded.
	for _, key := range []string{"nullable", "tenant_id", "empty_obj", "empty_arr", "alpha", "missing_key"} {
		want := refJSONBExists(docs, key)
		got := idx.EvalExists(key, sc)
		if !slices.Equal(got, want) {
			t.Fatalf("EvalExists(%q): got=%v want=%v", key, got, want)
		}
		wantNot := refJSONBNotExists(docs, key)
		gotNot := idx.EvalNotExists(key, sc)
		if !slices.Equal(gotNot, wantNot) {
			t.Fatalf("EvalNotExists(%q): got=%v want=%v", key, gotNot, wantNot)
		}
	}

	// Strict PG `?|`, `?&` on top-level object keys & top-level array elements.
	if got := idx.EvalExistsAny([]string{"alpha", "empty_obj"}, sc); !slices.Equal(got, []uint32{1, 4}) {
		t.Fatalf("EvalExistsAny got=%v want=[1 4]", got)
	}
	if got := idx.EvalExistsAll([]string{"tenant_id", "nullable"}, sc); !slices.Equal(got, []uint32{0, 5}) {
		t.Fatalf("EvalExistsAll got=%v want=[0 5]", got)
	}

	// Text-array `&&` (overlap) and `@> ARRAY[...]` (containment) over top-level string arrays.
	arrDocs := [][]byte{
		[]byte(`["alpha","beta"]`),
		[]byte(`["beta","gamma"]`),
		[]byte(`["alpha","gamma"]`),
		nil, // SQL NULL row
		[]byte(`[]`),
	}
	arrIdx, err := BuildJSONBGinIndex(arrDocs)
	if err != nil {
		t.Fatalf("BuildJSONBGinIndex(arrDocs): %v", err)
	}
	arrSC := NewJSONBGinScratch(arrIdx.DocCount())
	if got := arrIdx.EvalArrayOverlap([]string{"gamma", "delta"}, arrSC); !slices.Equal(got, []uint32{1, 2}) {
		t.Fatalf("EvalArrayOverlap got=%v want=[1 2]", got)
	}
	if got := arrIdx.EvalArrayContains([]string{"alpha", "gamma"}, arrSC); !slices.Equal(got, []uint32{2}) {
		t.Fatalf("EvalArrayContains got=%v want=[2]", got)
	}

	// `@>` containment: nested objects, numeric equivalence (42 == 42.0), bool, null, empty obj/arr.
	containsCases := []struct {
		probe string
		want  []uint32
	}{
		{`{"tenant_id":"t1","active":true}`, []uint32{0, 6}},
		{`{"score":42}`, []uint32{0, 1}},
		{`{"profile":{"tier":"pro"}}`, []uint32{0, 2, 6}},
		{`{"tags":["beta"]}`, []uint32{0, 1}},
		{`{"nullable":null}`, []uint32{0, 5}},
		{`{"empty_obj":{}}`, []uint32{1}},
		{`{"empty_arr":[]}`, []uint32{1}},
		{`{"profile":{"nested":{"flag":true}}}`, []uint32{6}},
		{`{}`, []uint32{0, 1, 2, 5, 6, 7}},
		{`{"nonexistent":1}`, nil},
	}
	for _, tc := range containsCases {
		got, err := idx.EvalContains([]byte(tc.probe), sc)
		if err != nil {
			t.Fatalf("EvalContains(%s): %v", tc.probe, err)
		}
		if !slices.Equal(got, tc.want) {
			t.Fatalf("EvalContains(%s): got=%v want=%v", tc.probe, got, tc.want)
		}
	}

	// `->>` text extraction (including JSON null -> SQL NULL, absent -> SQL NULL, string unquoted, bool, number).
	var buf []byte
	for _, tc := range []struct {
		docID uint32
		key   string
		want  string
		ok    bool
	}{
		{0, "tenant_id", "t1", true},
		{0, "active", "true", true},
		{0, "score", "42", true},
		{0, "nullable", "", false},
		{0, "missing", "", false},
		{3, "tenant_id", "", false},
		{1, "score", "42.0", true},
	} {
		got, ok := idx.ExtractTextInto(tc.docID, tc.key, buf[:0])
		buf = got
		if ok != tc.ok || (ok && string(got) != tc.want) {
			t.Fatalf("ExtractTextInto(%d,%q): got=(%q,%v) want=(%q,%v)", tc.docID, tc.key, got, ok, tc.want, tc.ok)
		}
	}

	// Serialization round-trip + CRC32C fail-closed checks.
	raw := idx.MarshalAppend(nil)
	idx2, err := OpenJSONBGinIndex(raw)
	if err != nil {
		t.Fatalf("OpenJSONBGinIndex: %v", err)
	}
	if got, err := idx2.EvalContains([]byte(`{"profile":{"tier":"pro"},"active":true}`), sc); err != nil || !slices.Equal(got, []uint32{0, 2, 6}) {
		t.Fatalf("round-trip EvalContains got=%v want=[0 2 6] err=%v", got, err)
	}
	// Truncation + bit-flip fail closed.
	if _, err := OpenJSONBGinIndex(raw[:len(raw)-1]); err == nil {
		t.Fatal("expected error on truncated index")
	}
	for _, pos := range []int{0, 4, 20, len(raw) - 1} {
		bad := append([]byte(nil), raw...)
		bad[pos] ^= 0x01
		if _, err := OpenJSONBGinIndex(bad); err == nil {
			t.Fatalf("expected error on bit flip at %d", pos)
		}
	}
}

func TestJSONBGinDenseContainerAndZeroAllocWarm(t *testing.T) {
	const n = 10_000
	rng := rand.New(rand.NewPCG(19, 23))
	docs := make([][]byte, n)
	tenants := []string{"t1", "t2", "t3", "t4"}
	for i := range n {
		docs[i] = []byte(fmt.Sprintf(
			`{"tenant_id":"%s","active":true,"tier":"%s","tags":["g%d","common"]}`,
			tenants[rng.IntN(len(tenants))],
			[]string{"pro", "std", "free"}[rng.IntN(3)],
			i%32,
		))
	}
	idx, err := BuildJSONBGinIndex(docs)
	if err != nil {
		t.Fatal(err)
	}
	// Verify serialization round-trip preserves dense bitmap containers (>4096 docs).
	raw := idx.MarshalAppend(nil)
	idx2, err := OpenJSONBGinIndex(raw)
	if err != nil {
		t.Fatal(err)
	}
	sc := NewJSONBGinScratch(idx2.DocCount())
	probe := []byte(`{"tenant_id":"t1","tier":"pro"}`)
	if got := idx2.EvalExists("active", sc); len(got) != n {
		t.Fatalf("dense active count=%d want=%d", len(got), n)
	}
	if _, err := idx2.EvalContains(probe, sc); err != nil {
		t.Fatal(err)
	}
	var textBuf [64]byte

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if allocs := testing.AllocsPerRun(100, fn); allocs != 0 {
			t.Fatalf("%s warm allocs=%.2f, want 0.00", name, allocs)
		}
	}
	check("EvalExists", func() { _ = idx2.EvalExists("active", sc) })
	check("EvalNotExists", func() { _ = idx2.EvalNotExists("missing", sc) })
	check("EvalExistsAny", func() { _ = idx2.EvalExistsAny([]string{"g1", "g2"}, sc) })
	check("EvalExistsAll", func() { _ = idx2.EvalExistsAll([]string{"tenant_id", "active"}, sc) })
	check("EvalContains", func() {
		if _, e := idx2.EvalContains(probe, sc); e != nil {
			t.Fatal(e)
		}
	})
	check("ExtractTextInto", func() { _, _ = idx2.ExtractTextInto(0, "tenant_id", textBuf[:0]) })
}

var jsonbGinBenchSink int

func BenchmarkJSONBGinVsGenericScan(b *testing.B) {
	const n = 20_000
	rng := rand.New(rand.NewPCG(91, 97))
	docs := make([][]byte, n)
	for i := range n {
		tid := fmt.Sprintf("t%d", rng.IntN(20))
		tier := []string{"pro", "std", "free", "ent"}[rng.IntN(4)]
		tag := fmt.Sprintf("g%d", rng.IntN(50))
		docs[i] = []byte(fmt.Sprintf(
			`{"tenant_id":"%s","profile":{"tier":"%s"},"tags":["%s","all"],"active":true}`,
			tid, tier, tag,
		))
	}
	idx, err := BuildJSONBGinIndex(docs)
	if err != nil {
		b.Fatal(err)
	}
	sc := NewJSONBGinScratch(idx.DocCount())
	probe := []byte(`{"tenant_id":"t3","profile":{"tier":"pro"}}`)

	b.Run("Contains/GenericScan", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			hits := 0
			for i := range docs {
				if jsonbContainsExact(docs[i], probe) {
					hits++
				}
			}
			jsonbGinBenchSink = hits
		}
	})
	b.Run("Contains/GINBitmap", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			got, e := idx.EvalContains(probe, sc)
			if e != nil {
				b.Fatal(e)
			}
			jsonbGinBenchSink = len(got)
		}
	})
	b.Run("Exists/GenericUnmarshal", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			hits := 0
			for i := range docs {
				var m map[string]any
				if json.Unmarshal(docs[i], &m) == nil {
					if _, ok := m["profile"]; ok {
						hits++
					}
				}
			}
			jsonbGinBenchSink = hits
		}
	})
	b.Run("Exists/GINBitmap", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			jsonbGinBenchSink = len(idx.EvalExists("profile", sc))
		}
	})
	b.Run("ExtractText/GINZeroAlloc", func(b *testing.B) {
		var buf [64]byte
		b.ReportAllocs()
		for range b.N {
			out, _ := idx.ExtractTextInto(123, "tenant_id", buf[:0])
			jsonbGinBenchSink = len(out)
		}
	})
}
