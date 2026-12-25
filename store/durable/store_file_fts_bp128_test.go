package durable

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/pgfts"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func buildTestBP128Table(t testing.TB, count int) (*Table, string, []string, []string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "docs.vibe")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	table, err := Create(f, Options{Backend: BackendPortable})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = table.Close() })

	vocab := []string{
		"quantum", "lattice", "storage", "columnar", "durable", "raft",
		"consensus", "vector", "search", "posting", "bitmap", "index",
		"compression", "ledger", "snapshot", "checkpoint",
	}
	keys := make([]string, count)
	bodies := make([]string, count)
	for i := range count {
		k := fmt.Sprintf("doc:%06d", i)
		w1 := vocab[(i*3)%len(vocab)]
		w2 := vocab[(i*5+1)%len(vocab)]
		w3 := vocab[(i*7+2)%len(vocab)]
		extra := ""
		if i%11 == 0 {
			extra = " quantum quantum lattice"
		}
		if i%17 == 0 {
			extra += " raft consensus"
		}
		body := fmt.Sprintf("%s %s %s document %d%s", w1, w2, w3, i, extra)
		doc := fmt.Sprintf(`{"id":%d,"body":"%s"}`, i, body)
		if _, err := table.Put([]byte(k), []byte(doc)); err != nil {
			t.Fatal(err)
		}
		keys[i] = k
		bodies[i] = body
	}
	return table, path, keys, bodies
}

func TestDurableBP128SidecarParityFallbackAndZeroAllocs(t *testing.T) {
	const count = 300
	table, tablePath, _, bodies := buildTestBP128Table(t, count)
	sidecar := BP128SidecarPath(tablePath, "/body")

	// Cold build + atomic save.
	idx1, loaded, err := OpenOrBuildBP128TableIndex(table, sidecar, "/body", pgfts.ConfigEnglish)
	if err != nil {
		t.Fatal(err)
	}
	if loaded {
		t.Fatal("expected cold build on first open")
	}
	if idx1.NumDocs() != count {
		t.Fatalf("NumDocs=%d want %d", idx1.NumDocs(), count)
	}

	// Warm load from persisted BP1S+PGB1 sidecar.
	idx2, loaded, err := OpenOrBuildBP128TableIndex(table, sidecar, "/body", pgfts.ConfigEnglish)
	if err != nil {
		t.Fatal(err)
	}
	if !loaded {
		t.Fatal("expected sidecar cache hit on second open")
	}
	if idx2.Generation() != table.Generation() {
		t.Fatalf("generation=%d want %d", idx2.Generation(), table.Generation())
	}

	// Parity across OR, AND, AND NOT vs direct pgfts index built over the same docs.
	refBuilder := pgfts.NewBP128Builder(pgfts.ConfigEnglish)
	for _, b := range bodies {
		refBuilder.AddDocBytes([]byte(b))
	}
	ref := refBuilder.Build()
	var refSc pgfts.BP128Scratch
	var tabSc BP128TableScratch
	hits := make([]BP128TableHit, 0, 10)
	for _, expr := range []string{
		"quantum | lattice",
		"quantum & lattice",
		"quantum & !raft",
		"(storage | columnar) & !bitmap",
	} {
		var q pgfts.TSQuery
		if err := pgfts.ToTSQueryInto(&q, pgfts.ConfigEnglish, expr); err != nil {
			t.Fatal(err)
		}
		got, handled, err := idx2.SearchBP128TopKInto(&q, 10, hits[:0], &tabSc)
		if err != nil || !handled {
			t.Fatalf("query %q: handled=%v err=%v", expr, handled, err)
		}
		want, _, err := ref.SearchBM25ExactInto(&q, 10, nil, &refSc)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Fatalf("query %q len=%d want %d", expr, len(got), len(want))
		}
		for i := range want {
			if got[i].DocID != want[i].DocID || math.Abs(float64(got[i].Score-want[i].Score)) > 1e-4 {
				t.Fatalf("query %q rank %d: got %+v want %+v", expr, i, got[i], want[i])
			}
			wantKey := fmt.Sprintf("doc:%06d", want[i].DocID)
			if string(got[i].Key) != wantKey {
				t.Fatalf("query %q rank %d key=%q want %q", expr, i, got[i].Key, wantKey)
			}
		}
	}

	// Unsupported phrase query falls back fail-closed (handled=false).
	var qPhrase pgfts.TSQuery
	if err := pgfts.ToTSQueryInto(&qPhrase, pgfts.ConfigEnglish, "quantum <-> lattice"); err != nil {
		t.Fatal(err)
	}
	if _, handled, err := idx2.SearchBP128TopKInto(&qPhrase, 10, hits[:0], &tabSc); err != nil || handled {
		t.Fatalf("expected phrase fallback, got handled=%v err=%v", handled, err)
	}

	// Warm zero-alloc gate.
	var qBool pgfts.TSQuery
	if err := pgfts.ToTSQueryInto(&qBool, pgfts.ConfigEnglish, "quantum & !raft"); err != nil {
		t.Fatal(err)
	}
	hits = make([]BP128TableHit, 0, 10)
	run := func() {
		var ok bool
		var e error
		hits, ok, e = idx2.SearchBP128TopKInto(&qBool, 10, hits, &tabSc)
		if e != nil || !ok {
			t.Fatalf("warm SearchBP128TopKInto failed: ok=%v err=%v", ok, e)
		}
	}
	for range 4 {
		run()
	}
	if allocs := alloctest.PerRun(50, run); allocs != 0 {
		t.Fatalf("SearchBP128TopKInto warm allocs=%v, want 0", allocs)
	}

	// Corrupt sidecar bytes must be rejected by DecodeBP128TableIndex and auto-rebuilt.
	raw, err := os.ReadFile(sidecar)
	if err != nil {
		t.Fatal(err)
	}
	bad := slices.Clone(raw)
	bad[len(bad)-1] ^= 0xff
	if _, err := DecodeBP128TableIndex(bad, "/body", pgfts.ConfigEnglish); err == nil {
		t.Fatal("expected corrupt BP1S sidecar error")
	}
	if err := os.WriteFile(sidecar, bad, 0o644); err != nil {
		t.Fatal(err)
	}
	idxRebuilt, loaded, err := OpenOrBuildBP128TableIndex(table, sidecar, "/body", pgfts.ConfigEnglish)
	if err != nil || loaded || idxRebuilt.NumDocs() != count {
		t.Fatalf("corrupt auto-rebuild failed: loaded=%v docs=%d err=%v", loaded, idxRebuilt.NumDocs(), err)
	}

	// Mutation advances generation -> stale sidecar auto-rebuilds transparently.
	if _, err := table.Put([]byte("doc:999999"), []byte(`{"id":999999,"body":"quantum lattice quantum lattice raft"}`)); err != nil {
		t.Fatal(err)
	}
	idxAfter, loaded, err := OpenOrBuildBP128TableIndex(table, sidecar, "/body", pgfts.ConfigEnglish)
	if err != nil || loaded || idxAfter.NumDocs() != count+1 {
		t.Fatalf("stale auto-rebuild failed: loaded=%v docs=%d err=%v", loaded, idxAfter.NumDocs(), err)
	}
	if !bytes.Equal(idxAfter.Key(uint32(count)), []byte("doc:999999")) {
		t.Fatalf("new doc key=%q want doc:999999", idxAfter.Key(uint32(count)))
	}
}

func BenchmarkDurableBP128VsLinearScan(b *testing.B) {
	const count = 2000
	table, tablePath, _, _ := buildTestBP128Table(b, count)
	sidecar := BP128SidecarPath(tablePath, "/body")
	idx, _, err := OpenOrBuildBP128TableIndex(table, sidecar, "/body", pgfts.ConfigEnglish)
	if err != nil {
		b.Fatal(err)
	}
	fi, err := os.Stat(sidecar)
	if err != nil {
		b.Fatal(err)
	}
	var q pgfts.TSQuery
	if err := pgfts.ToTSQueryInto(&q, pgfts.ConfigEnglish, "quantum & lattice"); err != nil {
		b.Fatal(err)
	}
	b.Run("bp128_top10", func(b *testing.B) {
		var sc BP128TableScratch
		hits := make([]BP128TableHit, 0, 10)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var ok bool
			var e error
			hits, ok, e = idx.SearchBP128TopKInto(&q, 10, hits, &sc)
			if e != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, e)
			}
		}
		b.ReportMetric(float64(fi.Size()), "sidecar-B")
		b.ReportMetric(float64(idx.Index().BytesPerPosting()), "B/post")
	})
	b.Run("linear_scan_match", func(b *testing.B) {
		var parser tinRowParser
		var tsv pgfts.TSVector
		var scratch []byte
		ptr, err := vibejson.CompilePointer("/body")
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		matched := 0
		for range b.N {
			matched = 0
			scratch, err = table.RangeRawCurrentBuffer(scratch, func(_, value []byte) error {
				doc, pErr := parser.parse(value)
				if pErr != nil {
					return nil
				}
				cell, found, ptrErr := doc.PointerCompiled(ptr)
				if ptrErr != nil || !found {
					return nil
				}
				text, ok := parser.nodeText(cell)
				if !ok {
					return nil
				}
				pgfts.ToTSVectorBytesInto(&tsv, pgfts.ConfigEnglish, byteview.Bytes(text))
				if pgfts.Match(&tsv, &q) {
					matched++
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
		if matched == 0 {
			b.Fatal("expected matches")
		}
	})
}
