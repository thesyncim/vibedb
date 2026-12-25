package durable

import (
	"bytes"
	"math/rand/v2"
	"os"
	"runtime/pprof"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/benchcorpus"
)

func TestASCIICanonParityAndZeroAllocs(t *testing.T) {
	docs := benchcorpus.Corpus(256, false)
	var tbl Table
	var dst [1024]byte
	for i, d := range docs {
		want, err := tbl.canonicalPrimaryMutationValueSlow(d.JSON)
		if err != nil {
			t.Fatalf("doc %d slow err: %v", i, err)
		}
		got, isCanon, ok := tryCanonicalizeASCIIObject(dst[:0], d.JSON, asciiCanonMaxDepth)
		if !ok {
			t.Fatalf("doc %d unexpectedly declined fast path", i)
		}
		if isCanon != bytes.Equal(d.JSON, want) {
			t.Fatalf("doc %d isCanon=%v want=%v", i, isCanon, bytes.Equal(d.JSON, want))
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("doc %d mismatch:\ngot  %s\nwant %s", i, got, want)
		}
		// Re-canonicalizing canonical output must report isCanon=true.
		got2, isCanon2, ok2 := tryCanonicalizeASCIIObject(dst[:0], want, asciiCanonMaxDepth)
		if !ok2 || !isCanon2 || !bytes.Equal(got2, want) {
			t.Fatalf("doc %d recanon: ok=%v isCanon=%v", i, ok2, isCanon2)
		}
	}
	// Edge cases: empty object, empty key, duplicate keys, escaped string,
	// whitespace, non-ASCII, invalid numbers, nested arrays.
	cases := []struct {
		src        string
		expectFast bool
	}{
		{`{}`, true},
		{`{"":1,"a":2}`, true},
		{`{"b":1,"":2}`, true},
		{`{"b":1,"a":2,"b":3}`, true},
		{`{"z":true,"a":false,"m":null,"n":-0.5e+2}`, true},
		{`{"a":"escaped \"quote\""}`, false},
		{`{"a": 1}`, false},
		{`{"a":"café"}`, false},
		{`{"a":01}`, false},
		{`{"a":1.}`, false},
		{`{"a":[[1]]}`, false},
	}
	for _, tc := range cases {
		src := []byte(tc.src)
		got, _, ok := tryCanonicalizeASCIIObject(dst[:0], src, asciiCanonMaxDepth)
		if ok != tc.expectFast {
			t.Fatalf("%s: ok=%v want=%v", tc.src, ok, tc.expectFast)
		}
		if ok {
			want, err := tbl.canonicalPrimaryMutationValueSlow(src)
			if err != nil {
				t.Fatalf("%s slow err: %v", tc.src, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("%s mismatch: got %s want %s", tc.src, got, want)
			}
		}
	}
	sample := docs[0].JSON
	if allocs := alloctest.PerRun(100, func() {
		_, _, ok := tryCanonicalizeASCIIObject(dst[:0], sample, asciiCanonMaxDepth)
		if !ok {
			t.Fatal("expected fast path")
		}
	}); allocs != 0 {
		t.Fatalf("tryCanonicalizeASCIIObject allocated %.2f times/run, want 0", allocs)
	}
}

func TestOverlayPutDeleteValueLengthParity(t *testing.T) {
	const n = 512
	docs := benchcorpus.Corpus(n, false)
	f, err := os.CreateTemp(t.TempDir(), "overlay-parity-*.vdb")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tbl, err := Create(f, Options{
		Durability:         DurabilityBufferedVisible,
		Backend:            BackendPortable,
		CheckpointStrength: CheckpointFilesystem,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	var tmp Table
	for i := range n {
		if _, err := tbl.Put([]byte(docs[i].Key), docs[i].JSON); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	// Overwrite every base row (exercises stripe.ValueLength fast path),
	// overwrite hot subset again (overlay-on-overlay), and delete subset.
	for i := range n {
		alt := docs[(i+1)%n].JSON
		created, err := tbl.Put([]byte(docs[i].Key), alt)
		if err != nil || created {
			t.Fatalf("overwrite %d: created=%v err=%v", i, created, err)
		}
	}
	for i := 0; i < n; i += 4 {
		deleted, err := tbl.Delete([]byte(docs[i].Key))
		if err != nil || !deleted {
			t.Fatalf("delete %d: deleted=%v err=%v", i, deleted, err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	var gotBuf []byte
	for i := range n {
		var found bool
		gotBuf, found, err = tbl.AppendRaw(gotBuf[:0], []byte(docs[i].Key))
		if err != nil {
			t.Fatalf("get %d: %v", i, err)
		}
		if i%4 == 0 {
			if found {
				t.Fatalf("deleted key %d still present", i)
			}
			continue
		}
		want, err := tmp.canonicalPrimaryMutationValueSlow(docs[(i+1)%n].JSON)
		if err != nil {
			t.Fatal(err)
		}
		if !found || !bytes.Equal(gotBuf, want) {
			t.Fatalf("key %d mismatch: found=%v got=%s want=%s", i, found, gotBuf, want)
		}
	}
}

func TestProfileOverlayPut20k(t *testing.T) {
	profPath := os.Getenv("O4_CPUPROF")
	if profPath == "" {
		t.Skip("set O4_CPUPROF to run")
	}
	const n = 20_000
	docs := benchcorpus.Corpus(n, false)
	keys := make([][]byte, n)
	for i := range n {
		keys[i] = []byte(docs[i].Key)
	}
	f, err := os.CreateTemp(t.TempDir(), "overlay-*.vdb")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tbl, err := Create(f, Options{
		Durability:         DurabilityBufferedVisible,
		Backend:            BackendPortable,
		CheckpointStrength: CheckpointFilesystem,
		ResidentBytes:      64 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	for i := range n {
		if _, err := tbl.Put(keys[i], docs[i].JSON); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(1, 2))
	order := make([]int, 20_000)
	for i := range order {
		order[i] = rng.IntN(n)
	}
	pf, err := os.Create(profPath)
	if err != nil {
		t.Fatal(err)
	}
	defer pf.Close()
	if err := pprof.StartCPUProfile(pf); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		for _, idx := range order {
			if _, err := tbl.Put(keys[idx], docs[idx].JSON); err != nil {
				t.Fatal(err)
			}
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	pprof.StopCPUProfile()
}

func BenchmarkCanonicalizeBenchcorpus(b *testing.B) {
	docs := benchcorpus.Corpus(256, false)
	var tbl Table
	var dst [1024]byte
	canonDocs := make([][]byte, len(docs))
	for i, d := range docs {
		out, err := tbl.canonicalPrimaryMutationValueSlow(d.JSON)
		if err != nil {
			b.Fatal(err)
		}
		canonDocs[i] = append([]byte(nil), out...)
	}
	b.Run("unsorted/vibejson_index_path", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			src := docs[i&255].JSON
			i++
			out, err := tbl.canonicalPrimaryMutationValueSlow(src)
			if err != nil || len(out) == 0 {
				b.Fatal(err)
			}
		}
	})
	b.Run("unsorted/ascii_fast_path", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			src := docs[i&255].JSON
			i++
			out, _, ok := tryCanonicalizeASCIIObject(dst[:0], src, asciiCanonMaxDepth)
			if !ok || len(out) == 0 {
				b.Fatal(ok)
			}
		}
	})
	b.Run("canonical/vibejson_index_path", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			src := canonDocs[i&255]
			i++
			out, err := tbl.canonicalPrimaryMutationValueSlow(src)
			if err != nil || len(out) == 0 {
				b.Fatal(err)
			}
		}
	})
	b.Run("canonical/ascii_fast_path", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			src := canonDocs[i&255]
			i++
			out, isCanon, ok := tryCanonicalizeASCIIObject(dst[:0], src, asciiCanonMaxDepth)
			if !ok || !isCanon || len(out) == 0 {
				b.Fatal(ok, isCanon)
			}
		}
	})
}
