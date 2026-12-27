package shardservice

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibejson/x/byteview"
)

func TestFTSBP128TranslationReusesScratch(t *testing.T) {
	var q pgfts.TSQuery
	var terms []ftsBP128TermInfo
	for _, tc := range []struct {
		raw  string
		root pgfts.QueryOp
		n    int
	}{
		{"  ONE_2  ", pgfts.OpLexeme, 1},
		{"one AND two\tthree", pgfts.OpAnd, 3},
		{"one OR two OR three", pgfts.OpOr, 3},
	} {
		if !ftsTranslateTINQLToPGFTS(&q, tc.raw, &terms, nil) ||
			q.Empty() || q.Nodes[q.Root].Op != tc.root || len(terms) != tc.n || len(q.Nodes) != 2*tc.n-1 {
			t.Fatalf("translation of %q: root=%d nodes=%v terms=%v", tc.raw, q.Root, q.Nodes, terms)
		}
		for i := 1; i < len(terms); i++ {
			if terms[i-1].hash >= terms[i].hash {
				t.Fatalf("hash order for %q: %v", tc.raw, terms)
			}
		}
	}
	for _, raw := range []string{
		"", " ", "OR one", "one AND", "one OR AND two", "one OR two three",
		"one two OR three", "one AND ONE", "one NOT two", "one*", "café", "(one)",
	} {
		if ftsTranslateTINQLToPGFTS(&q, raw, &terms, nil) || !q.Empty() ||
			len(terms) != 0 || len(q.Arena) != 0 || len(q.Nodes) != 0 {
			t.Fatalf("expected fallback with empty scratch for %q", raw)
		}
	}
}

func TestFTSScoreTableGenerationWrap(t *testing.T) {
	var scratch ftsConnScratch
	// With 128 slots the hash of 64 lands in the half hidden by a
	// subsequent 64-slot search. A wrapped generation must clear both.
	scratch.resetDocScores(64)
	large, gen := scratch.resetDocScores(64)
	*ftsDocScoreSlot(large, gen, 64) = ftsDocScoreEntry{doc: 64, gen: gen, score: 42}
	scratch.resetDocScores(17)
	scratch.docScoreGen = math.MaxUint32
	scratch.resetDocScores(17)
	large, gen = scratch.resetDocScores(64)
	if ftsDocScoreSlot(large, gen, 64).gen == gen {
		t.Fatal("a score from before generation wrap is visible")
	}
}

func TestFTSBP128LiveDispatchParity(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)
	docs := makeBenchFTSCorpus(256)
	seedFTSTable(t, conn, docs)

	warmQuery := "quantum lattice"
	_ = decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", warmQuery, 0)))

	entry, _ := srv.ftsCache.get(ftsCacheKey{table: "docs", path: "/body"})
	if entry == nil || entry.bp128 == nil {
		t.Fatalf("expected cached entry with non-nil BP128Index for ASCII corpus")
	}
	if entry.bp128.NumDocs() != len(docs) {
		t.Fatalf("bp128 NumDocs=%d, want %d", entry.bp128.NumDocs(), len(docs))
	}

	compare := func(name, query, sqlText string, cfg FTSGlobalScoreRequest, wantBP128 bool) {
		t.Helper()
		ss := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", query, 0)))
		var gs tin.GlobalStats
		tin.MergeGlobalStats([]tin.ShardStats{ss}, &gs)
		cfg.Query = query
		cfg.GlobalStats = gs.AppendEncode(nil)

		// Verify cached BP128 path returns identical bytes to uncached tin path.
		cachedResp := roundTrip(t, conn, ftsGlobalScoreReq(sqlText, cfg))
		if cachedResp.Kind != ResponseRows {
			t.Fatalf("%s cached error: %s: %s", name, cachedResp.ErrorKind, cachedResp.ErrorMessage)
		}

		srv.invalidateFTSCache()
		uncachedResp := roundTrip(t, conn, ftsGlobalScoreReq(sqlText, cfg))
		if uncachedResp.Kind != ResponseRows {
			t.Fatalf("%s uncached error: %s: %s", name, uncachedResp.ErrorKind, uncachedResp.ErrorMessage)
		}

		// Re-warm cache for subsequent sub-checks.
		_ = decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", warmQuery, 0)))

		if cachedResp.Rows.Len() != uncachedResp.Rows.Len() {
			t.Fatalf("%s row count mismatch: cached=%d uncached=%d", name, cachedResp.Rows.Len(), uncachedResp.Rows.Len())
		}
		for i := range cachedResp.Rows.Len() {
			cr := JSONRow(&cachedResp.Rows, i)
			ur := JSONRow(&uncachedResp.Rows, i)
			if string(cr[0].Bytes) != string(ur[0].Bytes) {
				t.Fatalf("%s row %d id mismatch: cached=%q uncached=%q", name, i, cr[0].Bytes, ur[0].Bytes)
			}
			cs := parseFloatCell(t, cr[1])
			us := parseFloatCell(t, ur[1])
			if math.Abs(cs-us) > 1e-12 {
				t.Fatalf("%s row %d score mismatch: cached=%.17g uncached=%.17g", name, i, cs, us)
			}
		}

		if wantBP128 {
			entry, _ := srv.ftsCache.get(ftsCacheKey{table: "docs", path: "/body"})
			if entry == nil || entry.bp128 == nil {
				t.Fatalf("%s: expected bp128 entry present", name)
			}
		}
	}

	compare("SingleTerm_TopK10", "quantum",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 10}, true)
	compare("SingleTerm_TopK32", "quantum",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 32}, true)
	compare("ImplicitAND_TopK10", "quantum lattice",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum lattice'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 10}, true)
	compare("ExplicitAND_TopK8", "quantum AND lattice",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum AND lattice'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 8}, true)
	compare("Or_TopK12", "quantum OR photon",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum OR photon'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 12}, true)
	compare("MissingTerm_TopK5", "nonexistenttermxyz",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'nonexistenttermxyz'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 5}, true)
	compare("PhraseFallback_TopK5", `"quantum lattice"`,
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> '"quantum lattice"'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 5}, false)
	compare("NegationFallback_TopK5", "quantum AND NOT lattice",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum AND NOT lattice'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 5}, false)
	compare("MixedAndOrFallback_TopK5", "quantum AND lattice OR photon",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum AND lattice OR photon'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 5}, false)
	compare("ScoreAscFallback_TopK5", "quantum",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, ScoreAsc: true, TopK: 5}, false)
}

func TestFTSBP128NonASCIIFailsClosed(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)
	docs := []struct{ id, body, cat string }{
		{"d1", "quantum lattice physics", "a"},
		{"d2", "caf\u00e9 quantum lattice", "b"},
	}
	seedFTSTable(t, conn, docs)

	ss := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", "quantum", 0)))
	entry, _ := srv.ftsCache.get(ftsCacheKey{table: "docs", path: "/body"})
	if entry == nil {
		t.Fatalf("expected cached entry")
	}
	if entry.bp128 != nil {
		t.Fatalf("expected bp128 == nil for non-ASCII corpus, got non-nil")
	}
	var gs tin.GlobalStats
	tin.MergeGlobalStats([]tin.ShardStats{ss}, &gs)
	resp := roundTrip(t, conn, ftsGlobalScoreReq(
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`,
		FTSGlobalScoreRequest{
			Query:        "quantum",
			GlobalStats:  gs.AppendEncode(nil),
			ScoreCols:    []int32{1},
			TextCol:      2,
			StripTextCol: true,
			OrderByScore: true,
			TopK:         2,
		},
	))
	if resp.Kind != ResponseRows || resp.Rows.Len() != 2 {
		t.Fatalf("expected 2 rows from fallback, got kind=%v len=%d", resp.Kind, resp.Rows.Len())
	}
}

func TestFTSBP128WarmZeroAllocs(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)
	// Build a corpus with distinct top-10 BM25 scores (no 25-way tie at rank 10)
	// so Block-Max WAND pruning resolves TopK=10 directly via BP128.
	docs := make([]struct{ id, body, cat string }, 256)
	for i := range docs {
		var body string
		switch {
		case i < 10:
			// Top 10 strictly decreasing doc lengths -> strictly distinct BM25 scores.
			body = "quantum lattice" + strings.Repeat(" filler", i)
		case i < 20:
			body = "quantum lattice" + strings.Repeat(" filler", 15+i)
		default:
			body = "photonics waveguide resonator crystal" + strings.Repeat(" note", i%7)
		}
		docs[i] = struct{ id, body, cat string }{
			id:   fmt.Sprintf("doc-%04d", i),
			body: body,
			cat:  "physics",
		}
	}
	seedFTSTable(t, conn, docs)

	ss := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", "quantum lattice", 0)))
	var gs tin.GlobalStats
	tin.MergeGlobalStats([]tin.ShardStats{ss}, &gs)
	entry, _ := srv.ftsCache.get(ftsCacheKey{table: "docs", path: "/body"})
	if entry == nil || entry.bp128 == nil {
		t.Fatalf("expected cached BP128 index")
	}

	sess, err := srv.db.NewSession(context.Background())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { _ = sess.Close() })
	sc := &shardConn{server: srv, sess: sess}

	sqlText := `SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum lattice'`
	prep, err := sess.Prepare(context.Background(), sqlText)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	t.Cleanup(func() { _ = prep.Close() })
	baseResp := sc.executeQuery(context.Background(), sqlText, prep, responseColumns(prep), nil, PrimaryKeyReadRequest{})
	n := baseResp.Rows.Len()
	if n <= 10 {
		t.Fatalf("expected >10 rows, got %d", n)
	}
	rowDocIDs := make([]tin.DocID, n)
	textCells := baseResp.Rows.Column(2)
	for i, cell := range textCells {
		s, ok := cell.Text()
		if !ok {
			rowDocIDs[i] = ftsNoDocID
			continue
		}
		rowDocIDs[i], _ = entry.textToDoc.Get(byteview.Bytes(s))
	}
	scores := make([]float64, n)
	order, allMatched, handled := sc.tryScoreTopKWithBP128(entry, "quantum lattice", 11, 10, rowDocIDs, textCells, &gs, scores)
	if !handled {
		t.Fatalf("expected tryScoreTopKWithBP128 to handle warm query")
	}
	if !allMatched && len(order) != 10 {
		t.Fatalf("expected 10 winning rows, got %d", len(order))
	}

	allocs := alloctest.PerRun(50, func() {
		_, _, _ = sc.tryScoreTopKWithBP128(entry, "quantum lattice", 11, 10, rowDocIDs, textCells, &gs, scores)
	})
	if allocs != 0 {
		t.Fatalf("tryScoreTopKWithBP128 warm allocs=%v, want 0", allocs)
	}
}
