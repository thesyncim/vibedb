package driver

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/pgfts"
)

func buildSkewedBM25Doc(rng *rand.Rand, id int) string {
	var sb strings.Builder
	// Mix common terms (appear in many blocks) with rare/bursty terms so
	// Block-Max WAND pruning has realistic skew and variable doc lengths.
	sb.WriteString("common ")
	if id%2 == 0 {
		sb.WriteString("alpha ")
	}
	if id%3 == 0 {
		sb.WriteString("beta ")
	}
	if id%5 == 0 {
		sb.WriteString("gamma ")
	}
	if id%97 == 0 {
		sb.WriteString("alpha alpha alpha alpha ")
	}
	if id%131 == 0 {
		sb.WriteString("beta beta beta rarehit ")
	}
	if id%193 == 0 {
		sb.WriteString("gamma gamma rarehit ")
	}
	extra := 3 + rng.IntN(14)
	for j := range extra {
		if j > 0 {
			sb.WriteByte(' ')
		}
		fmt.Fprintf(&sb, "w%d", rng.IntN(40))
	}
	return sb.String()
}

func makeTestTSQuery(t testing.TB, raw string) *pgfts.TSQuery {
	t.Helper()
	var q pgfts.TSQuery
	if err := pgfts.ParseTSQueryInto(&q, raw); err != nil {
		t.Fatalf("ParseTSQueryInto(%q): %v", raw, err)
	}
	return &q
}

func assertBM25HitsExact(t *testing.T, label string, got, want []pgfts.BM25Hit) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: len got=%d want=%d (got=%v want=%v)", label, len(got), len(want), got, want)
	}
	for i := range want {
		if got[i].DocID != want[i].DocID || math.Float32bits(got[i].Score) != math.Float32bits(want[i].Score) {
			t.Fatalf("%s: hit[%d] got=(%d,%.9g) want=(%d,%.9g)",
				label, i, got[i].DocID, got[i].Score, want[i].DocID, want[i].Score)
		}
	}
}

func TestPGFTSBMWParityAndNoTINRevival(t *testing.T) {
	ctx := context.Background()
	_, sess := openBenchSession(t, "pgfts_bmw_parity.db")
	for _, q := range []string{
		`CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
		`CREATE INDEX docs_tsv_gin ON docs USING gin (tsv)`,
	} {
		if _, err := sess.Exec(ctx, q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}

	const numDocs = 2000
	rng := rand.New(rand.NewPCG(20261224, 99))
	const batch = 250
	for start := 1; start <= numDocs; start += batch {
		end := min(start+batch-1, numDocs)
		var sb strings.Builder
		sb.WriteString(`INSERT INTO docs (id, body) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d,'%s')", id, buildSkewedBM25Doc(rng, id))
		}
		if _, err := sess.Exec(ctx, sb.String()); err != nil {
			t.Fatalf("seed batch %d: %v", start, err)
		}
	}

	entry := sess.conn.db.pgftsIdx.lookup("docs", "/tsv")
	if entry == nil {
		t.Fatal("missing pgfts entry")
	}
	sess.conn.db.mu.RLock()
	tbl := sess.conn.db.tables.get("docs")
	sess.conn.db.mu.RUnlock()
	entry.ensureBP128(tbl)
	entry.mu.Lock()
	entry.mergeBP128DeltaLocked()
	entry.mu.Unlock()

	entry.mu.RLock()
	if entry.bp128 == nil || entry.bp128BMW == nil || entry.idx != nil || entry.bp128Stale {
		entry.mu.RUnlock()
		t.Fatalf("unexpected initial state: bp128=%v bmw=%v idx=%v stale=%v",
			entry.bp128 != nil, entry.bp128BMW != nil, entry.idx != nil, entry.bp128Stale)
	}
	bpp := entry.bp128BMW.ExtraBytesPerPosting()
	entry.mu.RUnlock()
	t.Logf("BP128BMW overhead: %.5f B/posting", bpp)

	queries := []string{
		"alpha",
		"beta",
		"alpha | beta",
		"alpha | beta | gamma",
		"alpha & beta",
		"alpha & beta & gamma",
		"alpha | rarehit",
		"beta & rarehit",
	}
	ks := []int{1, 10, 20}

	var w pgftsBP128Worker
	w.bmwScratch.RecordStats = true
	var refSc pgfts.BP128Scratch
	var refHits, gotHits []pgfts.BM25Hit

	// 1. Clean base: BMW must run directly with exact parity and block skipping.
	var totalSkipped, totalBlocks uint64
	entry.mu.RLock()
	for _, qs := range queries {
		q := makeTestTSQuery(t, qs)
		for _, k := range ks {
			var handled, usedBMW bool
			var err error
			gotHits, handled, usedBMW, err = entry.searchTopKBM25Locked(q, k, gotHits[:0], &w)
			if err != nil || !handled || !usedBMW {
				entry.mu.RUnlock()
				t.Fatalf("clean %q k=%d: handled=%v usedBMW=%v err=%v", qs, k, handled, usedBMW, err)
			}
			totalSkipped += w.bmwScratch.Stats.BlocksSkipped
			totalBlocks += w.bmwScratch.Stats.BlocksTotal

			// Exhaustive scoring oracle (full candidate cap = numDocs).
			refHits, _, err = entry.bp128.SearchBM25ExactInto(q, entry.bp128.NumDocs(), refHits[:0], &refSc)
			if err != nil {
				entry.mu.RUnlock()
				t.Fatalf("oracle %q: %v", qs, err)
			}
			want := refHits
			if len(want) > k {
				want = want[:k]
			}
			assertBM25HitsExact(t, fmt.Sprintf("clean/%s/k=%d", qs, k), gotHits, want)
		}
	}
	entry.mu.RUnlock()
	if totalBlocks == 0 || totalSkipped == 0 {
		t.Fatalf("expected non-zero BMW block skipping, got skipped=%d total=%d", totalSkipped, totalBlocks)
	}
	t.Logf("Clean 2k corpus BMW block skip: %d/%d (%.1f%%)", totalSkipped, totalBlocks, float64(totalSkipped)*100/float64(totalBlocks))

	// 2. Apply live INSERT, UPDATE, and DELETE mutations into BP128DeltaOverlay.
	for _, m := range []string{
		`INSERT INTO docs (id, body) VALUES (2001, 'alpha beta gamma rarehit rarehit rarehit')`,
		`INSERT INTO docs (id, body) VALUES (2002, 'deltaonly alpha beta')`,
		`UPDATE docs SET body = 'beta gamma rarehit rarehit' WHERE id = 97`,
		`DELETE FROM docs WHERE id IN (131, 193, 194)`,
	} {
		if _, err := sess.Exec(ctx, m); err != nil {
			t.Fatalf("mutate %q: %v", m, err)
		}
	}
	entry.mu.RLock()
	if entry.idx != nil || entry.bp128Stale {
		entry.mu.RUnlock()
		t.Fatalf("mutation revived tin.Index or staled bp128: idx=%v stale=%v", entry.idx != nil, entry.bp128Stale)
	}
	// Verify exact parity vs SearchBM25ExactWithDeltaInto (which computes exact live N/avgDocLen/DF).
	for _, qs := range append(queries, "deltaonly", "deltaonly | rarehit") {
		q := makeTestTSQuery(t, qs)
		for _, k := range ks {
			var handled bool
			var err error
			gotHits, handled, _, err = entry.searchTopKBM25Locked(q, k, gotHits[:0], &w)
			if err != nil || !handled {
				entry.mu.RUnlock()
				t.Fatalf("delta %q k=%d: handled=%v err=%v", qs, k, handled, err)
			}
			refHits, _, err = pgfts.SearchBM25ExactWithDeltaInto(entry.bp128, entry.bp128Delta, q, k, refHits[:0], &refSc)
			if err != nil {
				entry.mu.RUnlock()
				t.Fatalf("delta ref %q k=%d: %v", qs, k, err)
			}
			assertBM25HitsExact(t, fmt.Sprintf("delta/%s/k=%d", qs, k), gotHits, refHits)
		}
	}
	entry.mu.RUnlock()

	// 3. Merge delta back into BP128Index + rebuild BP128BMWIndex: BMW must resume cleanly with idx == nil.
	entry.mu.Lock()
	entry.mergeBP128DeltaLocked()
	if entry.idx != nil || entry.bp128BMW == nil || !entry.bp128Delta.IsEmpty() {
		entry.mu.Unlock()
		t.Fatalf("post-merge unexpected state: idx=%v bmw=%v deltaEmpty=%v",
			entry.idx != nil, entry.bp128BMW != nil, entry.bp128Delta.IsEmpty())
	}
	for _, qs := range append(queries, "deltaonly", "deltaonly | rarehit") {
		q := makeTestTSQuery(t, qs)
		for _, k := range ks {
			var handled, usedBMW bool
			var err error
			gotHits, handled, usedBMW, err = entry.searchTopKBM25Locked(q, k, gotHits[:0], &w)
			if err != nil || !handled || !usedBMW {
				entry.mu.RUnlock()
				t.Fatalf("merged %q k=%d: handled=%v usedBMW=%v err=%v", qs, k, handled, usedBMW, err)
			}
			// Compare against exhaustive oracle (k = numDocs avoids legacy
			// SearchBM25Into block-local early-termination bug).
			refHits, _, err = entry.bp128.SearchBM25ExactInto(q, entry.bp128.NumDocs(), refHits[:0], &refSc)
			if err != nil {
				entry.mu.RUnlock()
				t.Fatalf("merged ref %q k=%d: %v", qs, k, err)
			}
			want := refHits
			if len(want) > k {
				want = want[:k]
			}
			assertBM25HitsExact(t, fmt.Sprintf("merged/%s/k=%d", qs, k), gotHits, want)
		}
	}
	entry.mu.Unlock()
}

func TestPGFTSBMWZeroAllocsWarm(t *testing.T) {
	ctx := context.Background()
	_, sess := openBenchSession(t, "pgfts_bmw_allocs.db")
	for _, q := range []string{
		`CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
		`CREATE INDEX docs_tsv_gin ON docs USING gin (tsv)`,
	} {
		if _, err := sess.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	rng := rand.New(rand.NewPCG(7, 13))
	var sb strings.Builder
	sb.WriteString(`INSERT INTO docs (id, body) VALUES `)
	for id := 1; id <= 1000; id++ {
		if id > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d,'%s')", id, buildSkewedBM25Doc(rng, id))
	}
	if _, err := sess.Exec(ctx, sb.String()); err != nil {
		t.Fatal(err)
	}
	entry := sess.conn.db.pgftsIdx.lookup("docs", "/tsv")
	sess.conn.db.mu.RLock()
	tbl := sess.conn.db.tables.get("docs")
	sess.conn.db.mu.RUnlock()
	entry.ensureBP128(tbl)
	entry.mu.Lock()
	entry.mergeBP128DeltaLocked()
	entry.mu.Unlock()

	var w pgftsBP128Worker
	hits := make([]pgfts.BM25Hit, 0, 20)
	checkZero := func(label string, qs string, wantBMW bool) {
		t.Helper()
		q := makeTestTSQuery(t, qs)
		entry.mu.RLock()
		defer entry.mu.RUnlock()
		for range 5 {
			var h, u bool
			var err error
			hits, h, u, err = entry.searchTopKBM25Locked(q, 20, hits[:0], &w)
			if err != nil || !h || u != wantBMW {
				t.Fatalf("%s warmup: handled=%v usedBMW=%v (want %v) err=%v", label, h, u, wantBMW, err)
			}
		}
		allocs := testing.AllocsPerRun(50, func() {
			var err error
			hits, _, _, err = entry.searchTopKBM25Locked(q, 20, hits[:0], &w)
			if err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0.00", label, allocs)
		}
	}

	checkZero("clean/single", "alpha", true)
	checkZero("clean/or", "alpha | beta | gamma", true)
	checkZero("clean/and", "alpha & beta", true)

	// Mutate via delta overlay and verify 0.00 allocs/run warm with live delta too.
	if _, err := sess.Exec(ctx, `INSERT INTO docs (id, body) VALUES (1001, 'alpha beta gamma rarehit')`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `DELETE FROM docs WHERE id = 97`); err != nil {
		t.Fatal(err)
	}
	checkZero("delta/or", "alpha | beta | gamma", false)
	checkZero("delta/and", "alpha & beta", false)
}

func BenchmarkPGFTSBMWTopK(b *testing.B) {
	for _, numDocs := range []int{10_000, 100_000} {
		rng := rand.New(rand.NewPCG(uint64(numDocs), 42))
		builder := pgfts.NewBP128Builder(pgfts.ConfigSimple)
		for id := 1; id <= numDocs; id++ {
			builder.AddDocBytes([]byte(buildSkewedBM25Doc(rng, id)))
		}
		bp := builder.Build()
		entry := &pgftsIndexEntry{
			bp128:    bp,
			bp128BMW: pgfts.BuildBP128BMW(bp),
		}
		for _, tc := range []struct {
			name string
			qs   string
		}{
			{"OR3", "alpha | beta | gamma"},
			{"AND2", "alpha & beta"},
			{"OR_Rare", "alpha | rarehit"},
		} {
			q := makeTestTSQuery(b, tc.qs)
			for _, k := range []int{10, 20} {
				var w pgftsBP128Worker
				w.bmwScratch.RecordStats = true
				hits := make([]pgfts.BM25Hit, 0, k)
				var refSc pgfts.BP128Scratch

				// Record exact block skip % once.
				entry.mu.RLock()
				hits, _, _, _ = entry.searchTopKBM25Locked(q, k, hits[:0], &w)
				skipPct := 0.0
				if w.bmwScratch.Stats.BlocksTotal > 0 {
					skipPct = float64(w.bmwScratch.Stats.BlocksSkipped) * 100.0 / float64(w.bmwScratch.Stats.BlocksTotal)
				}
				entry.mu.RUnlock()

				baseLabel := fmt.Sprintf("docs=%d/%s/k=%d", numDocs, tc.name, k)
				b.Run(baseLabel+"/BMW", func(b *testing.B) {
					b.ReportAllocs()
					b.ReportMetric(skipPct, "skip%")
					b.ReportMetric(entry.bp128BMW.ExtraBytesPerPosting(), "B/post")
					entry.mu.RLock()
					for range b.N {
						var err error
						hits, _, _, err = entry.searchTopKBM25Locked(q, k, hits[:0], &w)
						if err != nil {
							b.Fatal(err)
						}
					}
					entry.mu.RUnlock()
				})

				b.Run(baseLabel+"/ExactNoBMW", func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						var err error
						hits, _, err = bp.SearchBM25ExactInto(q, k, hits[:0], &refSc)
						if err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}
