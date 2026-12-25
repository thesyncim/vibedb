package query

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildFileBP128TestTable(t testing.TB, rows int) (tablePath string, tbl *durable.Table, snap *durable.Snapshot) {
	t.Helper()
	tablePath = filepath.Join(t.TempDir(), "qbp128.vjc")
	f, err := os.Create(tablePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err = durable.Create(f, durable.Options{
		ResidentBytes:     64 << 20,
		Backend:           durable.BackendPortable,
		MaxBatchDocuments: 128,
		Indexes:           []store.IndexDefinition{{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	vocab := []string{
		"quantum", "lattice", "photon", "electron", "boson", "fermion",
		"tunneling", "wavefunction", "entropy", "gauge", "spin", "orbital",
	}
	tags := []string{"physics", "optics", "theory"}
	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := tbl.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < end; i++ {
				w0 := vocab[i%len(vocab)]
				w1 := vocab[(i*3+1)%len(vocab)]
				w2 := vocab[(i*7+2)%len(vocab)]
				extra := ""
				if i%11 == 0 {
					extra = " quantum quantum"
				} else if i%13 == 0 {
					extra = " lattice"
				}
				body := fmt.Sprintf("%s %s %s doc_%d%s", w0, w1, w2, i, extra)
				doc := fmt.Appendf(nil, `{"id":%q,"tag":%q,"body":%q}`, fmt.Sprintf("d%04d", i), tags[i%len(tags)], body)
				if err := batch.Put(fmt.Appendf(nil, "k-%06d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snap, err = tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	return tablePath, tbl, snap
}

type bp128Row struct {
	id    string
	score float64
}

func runBP128SQL(t testing.TB, snap *durable.Snapshot, sqlText string) ([]bp128Row, ExecStats) {
	t.Helper()
	stmt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatalf("PrepareStatement(%q): %v", sqlText, err)
	}
	defer stmt.Release()
	var e Exec
	cur, err := stmt.RunInto(&e, FromFile(snap), nil)
	if err != nil {
		t.Fatalf("RunInto(%q): %v", sqlText, err)
	}
	var rows []bp128Row
	for cur.Next() {
		id, ok := cur.Cell(0).Text()
		if !ok {
			t.Fatalf("%q: id cell = %s, want string", sqlText, cur.Cell(0).JSON())
		}
		sc, ok := cur.Cell(1).Float64()
		if !ok {
			t.Fatalf("%q: score cell = %s, want number", sqlText, cur.Cell(1).JSON())
		}
		rows = append(rows, bp128Row{id: id, score: sc})
	}
	return rows, e.Stats
}

func TestFileExecuteFTSBP128ParityAndFallbacks(t *testing.T) {
	tablePath, tbl, snap := buildFileBP128TestTable(t, 320)
	if snap.PrimaryRouter() == nil {
		t.Fatalf("expected non-nil primary router on durable table")
	}

	sidecar := durable.BP128SidecarPath(tablePath, "/body")
	idx, loaded, err := durable.OpenOrBuildBP128TableIndex(tbl, sidecar, "/body", pgfts.ConfigSimple)
	if err != nil || loaded {
		t.Fatalf("OpenOrBuildBP128TableIndex initial: loaded=%v err=%v", loaded, err)
	}
	// Reload from disk to verify persisted BP1S+PGB1 path end-to-end.
	reloaded, loaded, err := durable.OpenOrBuildBP128TableIndex(tbl, sidecar, "/body", pgfts.ConfigSimple)
	if err != nil || !loaded {
		t.Fatalf("OpenOrBuildBP128TableIndex reload: loaded=%v err=%v", loaded, err)
	}

	// Verify corrupt BP1S bytes are rejected fail-closed.
	raw, err := os.ReadFile(sidecar)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), raw...)
	corrupt[len(corrupt)-1] ^= 0xFF
	if _, decErr := durable.DecodeBP128TableIndex(corrupt, "/body", pgfts.ConfigSimple); decErr == nil {
		t.Fatalf("expected DecodeBP128TableIndex to reject corrupt BP1S sidecar")
	}
	_ = idx

	queries := []struct {
		name string
		sql  string
	}{
		{"SingleTerm_Top10", `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC LIMIT 10`},
		{"ImplicitAND_Top8", `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum lattice' ORDER BY SCORE() DESC LIMIT 8`},
		{"ExplicitAND_Top8", `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum AND lattice' ORDER BY SCORE() DESC LIMIT 8`},
		{"Or_Top12", `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum OR photon' ORDER BY SCORE() DESC LIMIT 12`},
		{"Limit0", `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC LIMIT 0`},
		{"OffsetPastEnd", `SELECT id, SCORE() FROM docs WHERE body ==> 'nonexistentxyz' ORDER BY SCORE() DESC LIMIT 10 OFFSET 5`},
		{"OffsetInside", `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC LIMIT 5 OFFSET 3`},
		{"PhraseFallback", `SELECT id, SCORE() FROM docs WHERE body ==> '"quantum lattice"' ORDER BY SCORE() DESC LIMIT 5`},
		{"PrefixFallback", `SELECT id, SCORE() FROM docs WHERE body ==> 'quant*' ORDER BY SCORE() DESC LIMIT 5`},
		{"ScoreAscFallback", `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() ASC LIMIT 5`},
		{"ResidualFallback", `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' AND tag = 'physics' ORDER BY SCORE() DESC LIMIT 5`},
	}

	// Capture baseline results without BP128 attached.
	DetachFileBP128(snap)
	baselines := make(map[string][]bp128Row, len(queries))
	for _, tc := range queries {
		res, _ := runBP128SQL(t, snap, tc.sql)
		baselines[tc.name] = res
	}

	// Attach BP128 and verify exact parity across every query and fallback.
	if !AttachFileBP128(snap, reloaded) {
		t.Fatalf("AttachFileBP128 returned false")
	}
	t.Cleanup(func() { DetachFileBP128(snap) })

	for _, tc := range queries {
		got, stats := runBP128SQL(t, snap, tc.sql)
		want := baselines[tc.name]
		if len(got) != len(want) {
			t.Fatalf("%s: RowCount got %d want %d", tc.name, len(got), len(want))
		}
		for r := range got {
			if got[r].id != want[r].id {
				t.Fatalf("%s row %d id got %q want %q", tc.name, r, got[r].id, want[r].id)
			}
			if math.Abs(got[r].score-want[r].score) > 1e-5 {
				t.Fatalf("%s row %d score got %v want %v", tc.name, r, got[r].score, want[r].score)
			}
		}
		if tc.name == "SingleTerm_Top10" && !stats.IndexBounded {
			t.Fatalf("%s: expected IndexBounded=true", tc.name)
		}
	}

	// Insert a new matching doc and confirm stale generation fails closed to tin.
	if err := tbl.Update(func(batch *durable.WriteBatch) error {
		return batch.Put([]byte("k-999999"), []byte(`{"id":"d9999","tag":"physics","body":"uniquebp128stale"}`))
	}); err != nil {
		t.Fatal(err)
	}
	snap2, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap2.Close() })
	gotStale, _ := runBP128SQL(t, snap2, `SELECT id, SCORE() FROM docs WHERE body ==> 'uniquebp128stale' ORDER BY SCORE() DESC LIMIT 5`)
	if len(gotStale) != 1 {
		t.Fatalf("stale generation fallback: got %d rows, want 1", len(gotStale))
	}
	if gotStale[0].id != "d9999" {
		t.Fatalf("stale generation fallback: got id %q, want d9999", gotStale[0].id)
	}
}

func TestFileExecuteFTSBP128WarmZeroAllocs(t *testing.T) {
	tablePath, tbl, snap := buildFileBP128TestTable(t, 256)
	sidecar := durable.BP128SidecarPath(tablePath, "/body")
	idx, _, err := durable.OpenOrBuildBP128TableIndex(tbl, sidecar, "/body", pgfts.ConfigSimple)
	if err != nil {
		t.Fatal(err)
	}
	if !AttachFileBP128(snap, idx) {
		t.Fatalf("AttachFileBP128 returned false")
	}
	t.Cleanup(func() { DetachFileBP128(snap) })

	var sc fileBP128Scratch
	if !translateFileTINQLToPGFTS(&sc.tsq, "quantum lattice", &sc.terms) {
		t.Fatalf("translateFileTINQLToPGFTS declined eligible query")
	}
	hits, ok, err := idx.SearchBP128TopKInto(&sc.tsq, 10, sc.hits[:0], &sc.tableScratch)
	sc.hits = hits
	if err != nil || !ok || len(hits) == 0 {
		t.Fatalf("SearchBP128TopKInto warm setup: len=%d ok=%v err=%v", len(hits), ok, err)
	}
	allocs := alloctest.PerRun(50, func() {
		if !translateFileTINQLToPGFTS(&sc.tsq, "quantum lattice", &sc.terms) {
			t.Fatal("unexpected decline")
		}
		sc.hits, ok, err = idx.SearchBP128TopKInto(&sc.tsq, 10, sc.hits[:0], &sc.tableScratch)
		if err != nil || !ok {
			t.Fatalf("search failed: ok=%v err=%v", ok, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("translate+SearchBP128TopKInto warm allocs=%v, want 0", allocs)
	}
}

func TestFileExecuteFTSBP128BMWParityAndZeroAllocs(t *testing.T) {
	tablePath, tbl, snap := buildFileBP128TestTable(t, 5120)
	sidecar := durable.BP128SidecarPath(tablePath, "/body")
	idx, _, err := durable.OpenOrBuildBP128TableIndex(tbl, sidecar, "/body", pgfts.ConfigSimple)
	if err != nil {
		t.Fatal(err)
	}
	if !AttachFileBP128(snap, idx) {
		t.Fatalf("AttachFileBP128 returned false")
	}
	t.Cleanup(func() { DetachFileBP128(snap) })

	bundle := lookupFileBP128(snap, "/body")
	if bundle == nil || bundle.BMW == nil {
		t.Fatalf("expected AttachFileBP128 to build and cache BMW index")
	}

	var sc fileBP128Scratch
	sc.bmwScratch.RecordStats = true
	for _, q := range []string{"quantum", "quantum lattice", "quantum OR photon", "quantum AND lattice"} {
		if !translateFileTINQLToPGFTS(&sc.tsq, q, &sc.terms) {
			t.Fatalf("translateFileTINQLToPGFTS declined %q", q)
		}
		got, usedBMW, ok, err := bundle.searchTopKInto(&sc.tsq, 10, &sc)
		if err != nil || !ok || !usedBMW {
			t.Fatalf("%q: usedBMW=%v ok=%v err=%v", q, usedBMW, ok, err)
		}
		want, okW, errW := bundle.Table.SearchBP128TopKInto(&sc.tsq, 10, nil, &sc.tableScratch)
		if errW != nil || !okW {
			t.Fatalf("%q exhaustive: ok=%v err=%v", q, okW, errW)
		}
		if len(got) != len(want) {
			t.Fatalf("%q len got=%d want=%d", q, len(got), len(want))
		}
		for i := range want {
			if got[i].DocID != want[i].DocID || math.Float32bits(got[i].Score) != math.Float32bits(want[i].Score) {
				t.Fatalf("%q rank %d: got (%d,%.9g) want (%d,%.9g)",
					q, i, got[i].DocID, got[i].Score, want[i].DocID, want[i].Score)
			}
		}
		t.Logf("BMW %q: blocks total=%d decoded=%d skipped=%d (%.1f%%) docsScored=%d",
			q, sc.bmwScratch.Stats.BlocksTotal, sc.bmwScratch.Stats.BlocksDecoded,
			sc.bmwScratch.Stats.BlocksSkipped,
			100*float64(sc.bmwScratch.Stats.BlocksSkipped)/float64(max(1, sc.bmwScratch.Stats.BlocksTotal)),
			sc.bmwScratch.Stats.DocsScored)
	}

	// Warm 0 B/op, 0 allocs/op gate on BMW path.
	sc.bmwScratch.RecordStats = false
	_ = translateFileTINQLToPGFTS(&sc.tsq, "quantum OR photon", &sc.terms)
	if _, usedBMW, ok, err := bundle.searchTopKInto(&sc.tsq, 10, &sc); err != nil || !ok || !usedBMW {
		t.Fatalf("warm setup failed: usedBMW=%v ok=%v err=%v", usedBMW, ok, err)
	}
	if allocs := alloctest.PerRun(50, func() {
		if !translateFileTINQLToPGFTS(&sc.tsq, "quantum OR photon", &sc.terms) {
			t.Fatal("unexpected decline")
		}
		if _, usedBMW, ok, err := bundle.searchTopKInto(&sc.tsq, 10, &sc); err != nil || !ok || !usedBMW {
			t.Fatalf("warm BMW failed: usedBMW=%v ok=%v err=%v", usedBMW, ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("BMW searchTopKInto warm allocs=%v, want 0", allocs)
	}
}

func BenchmarkFileExecuteFTSBP128BMWVsExhaustive(b *testing.B) {
	tablePath, tbl, snap := buildFileBP128TestTable(b, 8192)
	sidecar := durable.BP128SidecarPath(tablePath, "/body")
	idx, _, err := durable.OpenOrBuildBP128TableIndex(tbl, sidecar, "/body", pgfts.ConfigSimple)
	if err != nil {
		b.Fatal(err)
	}
	if !AttachFileBP128(snap, idx) {
		b.Fatal("AttachFileBP128 returned false")
	}
	b.Cleanup(func() { DetachFileBP128(snap) })
	bundle := lookupFileBP128(snap, "/body")

	for _, queryText := range []string{"quantum", "quantum OR photon", "quantum AND lattice"} {
		var sc fileBP128Scratch
		if !translateFileTINQLToPGFTS(&sc.tsq, queryText, &sc.terms) {
			b.Fatal("unexpected decline")
		}
		b.Run(queryText+"/exhaustive_bp128", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				hits, ok, err := bundle.Table.SearchBP128TopKInto(&sc.tsq, 10, sc.hits[:0], &sc.tableScratch)
				sc.hits = hits
				if err != nil || !ok {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
			}
		})
		b.Run(queryText+"/bmw_live", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, usedBMW, ok, err := bundle.searchTopKInto(&sc.tsq, 10, &sc)
				if err != nil || !ok || !usedBMW {
					b.Fatalf("usedBMW=%v ok=%v err=%v", usedBMW, ok, err)
				}
			}
		})
	}
}
