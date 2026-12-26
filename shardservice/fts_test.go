package shardservice

import (
	"context"
	"fmt"
	"math"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/tin"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
)

func ftsStatsReq(table, path, query string, shardID uint32) *ShardRequest {
	own := testOwner()
	return &ShardRequest{
		Distribution:         own.Distribution,
		Shard:                own.Shard,
		AllocationGeneration: own.AllocationGeneration,
		RoutingVersion:       own.RoutingVersion,
		OwnershipEpoch:       own.Epoch,
		ExecutionMode:        ExecutionReadOnly,
		FTSStats: FTSStatsRequest{
			Table:   table,
			Path:    path,
			Query:   query,
			ShardID: shardID,
		},
	}
}

func ftsGlobalScoreReq(sqlText string, cfg FTSGlobalScoreRequest) *ShardRequest {
	own := testOwner()
	return &ShardRequest{
		SQL:                  sqlText,
		Distribution:         own.Distribution,
		Shard:                own.Shard,
		AllocationGeneration: own.AllocationGeneration,
		RoutingVersion:       own.RoutingVersion,
		OwnershipEpoch:       own.Epoch,
		ExecutionMode:        ExecutionReadOnly,
		FTSGlobalScore:       cfg,
	}
}

func decodeFTSStatsResp(t testing.TB, resp *ShardResponse) tin.ShardStats {
	t.Helper()
	if resp.Kind != ResponseRecords {
		t.Fatalf("expected ResponseRecords, got %v (err=%s: %s)", resp.Kind, resp.ErrorKind, resp.ErrorMessage)
	}
	if len(resp.Records) != 1 || len(resp.Records[0]) != 1 {
		t.Fatalf("expected 1x1 stats response, got %d records", len(resp.Records))
	}
	var ss tin.ShardStats
	if err := ss.Decode(resp.Records[0][0].Bytes); err != nil {
		t.Fatalf("decode ShardStats: %v", err)
	}
	return ss
}

func parseJSONStringCell(t testing.TB, cell Cell) string {
	t.Helper()
	val, err := vibejson.Parse(cell.Bytes)
	if err != nil {
		t.Fatalf("parse JSON cell %q: %v", string(cell.Bytes), err)
	}
	s, ok := val.Text()
	if !ok {
		t.Fatalf("expected JSON string cell, got %q", string(cell.Bytes))
	}
	return s
}

func parseFloatCell(t testing.TB, cell Cell) float64 {
	t.Helper()
	f, err := strconv.ParseFloat(string(cell.Bytes), 64)
	if err != nil {
		t.Fatalf("parse float cell %q: %v", string(cell.Bytes), err)
	}
	return f
}

func seedFTSTable(t testing.TB, conn net.Conn, docs []struct{ id, body, cat string }) {
	t.Helper()
	execTB(t, conn, ownedRequest(`CREATE TABLE docs (id STRING PRIMARY KEY, body STRING NOT NULL, cat STRING NOT NULL)`))
	execTB(t, conn, ownedRequest(`CREATE INDEX docs_body_tin ON docs (body) USING tin`))
	for _, d := range docs {
		execTB(t, conn, ownedRequest(
			`INSERT INTO docs (id, body, cat) VALUES (?, ?, ?)`,
			StringParam(d.id), StringParam(d.body), StringParam(d.cat),
		))
	}
}

func roundTripTB(t testing.TB, conn net.Conn, req *ShardRequest) *ShardResponse {
	t.Helper()
	if err := EncodeRequest(conn, req); err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	resp, err := DecodeResponse(conn)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}
	return resp
}

func execTB(t testing.TB, conn net.Conn, req *ShardRequest) *ShardResponse {
	t.Helper()
	resp := roundTripTB(t, conn, req)
	if resp.Kind == ResponseError {
		t.Fatalf("statement %q returned error: %s: %s", req.SQL, resp.ErrorKind, resp.ErrorMessage)
	}
	return resp
}

func newBenchServer(b *testing.B) (*Server, net.Conn) {
	b.Helper()
	path := filepath.Join(b.TempDir(), "bench.vdb")
	owner := testOwner()
	db, err := sqldriver.InitializeShardStore(path, sqldriver.ShardStoreBinding{
		Distribution: owner.Distribution, Shard: owner.Shard,
		AllocationGeneration: owner.AllocationGeneration,
	})
	if err != nil {
		b.Fatalf("InitializeShardStore: %v", err)
	}
	b.Cleanup(func() { _ = db.Close() })
	srv, err := NewServer(db, owner, Options{})
	if err != nil {
		b.Fatalf("NewServer: %v", err)
	}
	b.Cleanup(func() { _ = srv.Close() })
	client, server := net.Pipe()
	go srv.ServeConn(server)
	b.Cleanup(func() { _ = client.Close() })
	return srv, client
}

func refShardStats(t testing.TB, texts []string, query string, shardID uint32) tin.ShardStats {
	t.Helper()
	ix := tin.NewIndex()
	for i, text := range texts {
		ix.Add(tin.DocID(i), text)
	}
	q, err := ix.ParseTINQL(query)
	if err != nil {
		t.Fatalf("ParseTINQL(%q): %v", query, err)
	}
	var ss tin.ShardStats
	if ftsIsPureTermQuery(q) {
		var termBuf [16]uint64
		terms := ftsExtractSortedUniqueTerms(q, termBuf[:0])
		tin.CollectShardStats(shardID, ix, terms, &ss)
	} else {
		ftsCollectPreorderShardStats(shardID, ix, q, &ss)
	}
	return ss
}

func assertShardStatsEqual(t testing.TB, label string, got, want tin.ShardStats) {
	t.Helper()
	if got.ShardID != want.ShardID || got.DocCount != want.DocCount || got.TotalDocLen != want.TotalDocLen {
		t.Fatalf("%s: stats header mismatch: got=%+v want=%+v", label, got, want)
	}
	if len(got.TermDFs) != len(want.TermDFs) {
		t.Fatalf("%s: TermDFs len mismatch: got=%d want=%d (%+v vs %+v)", label, len(got.TermDFs), len(want.TermDFs), got.TermDFs, want.TermDFs)
	}
	for i := range got.TermDFs {
		if got.TermDFs[i] != want.TermDFs[i] {
			t.Fatalf("%s: TermDFs[%d] mismatch: got=%+v want=%+v", label, i, got.TermDFs[i], want.TermDFs[i])
		}
	}
}

func TestFTSCacheWarmStatsZeroScans(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)

	docs := []struct{ id, body, cat string }{
		{"d01", "quantum lattice dynamics and quantum entanglement", "physics"},
		{"d02", "quantum computing uses qubits and gates", "physics"},
		{"d03", "photonics waveguides and laser cavities", "optics"},
		{"d04", "distributed consensus across replicated shards", "systems"},
		{"d05", "quantum lattice quantum lattice repeated phrase", "physics"},
	}
	seedFTSTable(t, conn, docs)

	texts := make([]string, len(docs))
	for i, d := range docs {
		texts[i] = d.body
	}

	// Cold call: builds the cache once.
	queries := []string{
		"quantum",
		"quantum lattice",
		"quantum OR photonics",
		`"quantum lattice"`,
		"quantum ANDNOT qubits",
		"nonexistentterm",
		"",
	}
	for i, q := range queries {
		resp := roundTrip(t, conn, ftsStatsReq("docs", "/body", q, 3))
		got := decodeFTSStatsResp(t, resp)
		want := refShardStats(t, texts, q, 3)
		assertShardStatsEqual(t, fmt.Sprintf("query[%d]=%q", i, q), got, want)
		if builds := srv.ftsCache.buildCount(); builds != 1 {
			t.Fatalf("after query %q: expected buildCount=1 (zero rescans), got %d", q, builds)
		}
	}

	// Empty table: builds once and caches empty index.
	exec(t, conn, ownedRequest(`CREATE TABLE empty_docs (id STRING PRIMARY KEY, body STRING NOT NULL)`))
	buildsBefore := srv.ftsCache.buildCount()
	for i := 0; i < 3; i++ {
		resp := roundTrip(t, conn, ftsStatsReq("empty_docs", "/body", "quantum", 1))
		got := decodeFTSStatsResp(t, resp)
		if got.DocCount != 0 || got.TotalDocLen != 0 {
			t.Fatalf("empty table: expected 0 docs/tokens, got %+v", got)
		}
	}
	if srv.ftsCache.buildCount() != buildsBefore+1 {
		t.Fatalf("empty table: expected exactly 1 build, got %d", srv.ftsCache.buildCount()-buildsBefore)
	}

	// Missing table returns error and does not cache.
	errResp := roundTrip(t, conn, ftsStatsReq("no_such_table", "/body", "quantum", 1))
	if errResp.Kind != ResponseError {
		t.Fatalf("missing table: expected ResponseError, got %v", errResp.Kind)
	}

	// Invalid JSON pointer returns ErrorMalformedRequest.
	badPtr := roundTrip(t, conn, ftsStatsReq("docs", "/bad~9", "quantum", 1))
	if badPtr.Kind != ResponseError || badPtr.ErrorKind != ErrorMalformedRequest {
		t.Fatalf("invalid pointer: expected ErrorMalformedRequest, got %v (%v)", badPtr.Kind, badPtr.ErrorKind)
	}
}

func TestFTSCacheInvalidationParityOnMutations(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)

	docs := []struct{ id, body, cat string }{
		{"d01", "quantum lattice dynamics", "physics"},
		{"d02", "photonics waveguides laser", "optics"},
		{"d03", "quantum computing qubits", "physics"},
	}
	seedFTSTable(t, conn, docs)

	checkParity := func(step string, expectedTexts []string, expectedIDs map[string]string) {
		t.Helper()
		// Phase 1 stats check.
		resp1 := roundTrip(t, conn, ftsStatsReq("docs", "/body", "quantum", 0))
		gotSS := decodeFTSStatsResp(t, resp1)
		wantSS := refShardStats(t, expectedTexts, "quantum", 0)
		assertShardStatsEqual(t, step+" Phase1", gotSS, wantSS)

		// Second Phase 1 call must hit cache (zero additional builds).
		builds := srv.ftsCache.buildCount()
		resp1b := roundTrip(t, conn, ftsStatsReq("docs", "/body", "quantum", 0))
		assertShardStatsEqual(t, step+" Phase1-warm", decodeFTSStatsResp(t, resp1b), wantSS)
		if srv.ftsCache.buildCount() != builds {
			t.Fatalf("%s: expected warm hit (builds=%d), got %d", step, builds, srv.ftsCache.buildCount())
		}

		// Phase 2 global score parity against reference tin.Index.
		var gs tin.GlobalStats
		tin.MergeGlobalStats([]tin.ShardStats{gotSS}, &gs)
		gsBytes := gs.AppendEncode(nil)
		resp2 := roundTrip(t, conn, ftsGlobalScoreReq(
			`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`,
			FTSGlobalScoreRequest{
				Query:        "quantum",
				GlobalStats:  gsBytes,
				ScoreCols:    []int32{1},
				TextCol:      2,
				StripTextCol: true,
				OrderByScore: true,
				TopK:         10,
			},
		))
		if resp2.Kind != ResponseRows {
			t.Fatalf("%s Phase2 error: %s: %s", step, resp2.ErrorKind, resp2.ErrorMessage)
		}

		refIx := tin.NewIndex()
		idOrder := make([]string, 0, len(expectedIDs))
		for id, body := range expectedIDs {
			refIx.Add(tin.DocID(len(idOrder)), body)
			idOrder = append(idOrder, id)
		}
		q, err := refIx.ParseTINQL("quantum")
		if err != nil {
			t.Fatalf("ParseTINQL: %v", err)
		}
		refHits, ok := tin.SearchShardWithGlobalStats(refIx, q, len(idOrder), &gs, nil)
		if !ok {
			t.Fatalf("ref SearchShardWithGlobalStats failed")
		}
		wantScoreByID := make(map[string]float64, len(refHits))
		for _, h := range refHits {
			wantScoreByID[idOrder[h.Doc]] = h.Score
		}
		if resp2.Rows.Len() != len(wantScoreByID) {
			t.Fatalf("%s Phase2 row count mismatch: got %d want %d", step, resp2.Rows.Len(), len(wantScoreByID))
		}
		for _, row := range JSONRows(&resp2.Rows) {
			id := parseJSONStringCell(t, row[0])
			sc := parseFloatCell(t, row[1])
			wantSc, ok := wantScoreByID[id]
			if !ok {
				t.Fatalf("%s Phase2 unexpected id %q", step, id)
			}
			if math.Abs(sc-wantSc) > 1e-12 {
				t.Fatalf("%s Phase2 score mismatch for %q: got %.17g want %.17g", step, id, sc, wantSc)
			}
		}
	}

	cur := map[string]string{
		"d01": "quantum lattice dynamics",
		"d02": "photonics waveguides laser",
		"d03": "quantum computing qubits",
	}
	textsOf := func(m map[string]string) []string {
		out := make([]string, 0, len(m))
		for _, v := range m {
			out = append(out, v)
		}
		return out
	}

	checkParity("initial", textsOf(cur), cur)

	// 1. INSERT
	exec(t, conn, ownedRequest(`INSERT INTO docs (id, body, cat) VALUES (?, ?, ?)`,
		StringParam("d04"), StringParam("quantum quantum super boost"), StringParam("physics")))
	cur["d04"] = "quantum quantum super boost"
	checkParity("after INSERT", textsOf(cur), cur)

	// 2. UPDATE
	exec(t, conn, ownedRequest(`UPDATE docs SET body = ? WHERE id = ?`,
		StringParam("classical mechanics only"), StringParam("d03")))
	cur["d03"] = "classical mechanics only"
	checkParity("after UPDATE", textsOf(cur), cur)

	// 3. DELETE
	exec(t, conn, ownedRequest(`DELETE FROM docs WHERE id = ?`, StringParam("d01")))
	delete(cur, "d01")
	checkParity("after DELETE", textsOf(cur), cur)

	// 4. INSERT ... RETURNING (mutating query returning rows!)
	retIns := exec(t, conn, ownedRequest(
		`INSERT INTO docs (id, body, cat) VALUES (?, ?, ?) RETURNING id`,
		StringParam("d05"), StringParam("quantum optics laser"), StringParam("optics"),
	))
	if retIns.Kind != ResponseRows || retIns.Rows.Len() != 1 {
		t.Fatalf("INSERT RETURNING: expected 1 row, got %+v", retIns)
	}
	cur["d05"] = "quantum optics laser"
	checkParity("after INSERT RETURNING", textsOf(cur), cur)

	// 5. UPDATE ... RETURNING
	retUpd := exec(t, conn, ownedRequest(
		`UPDATE docs SET body = ? WHERE id = ? RETURNING id`,
		StringParam("quantum photonics interferometer"), StringParam("d02"),
	))
	if retUpd.Kind != ResponseRows || retUpd.Rows.Len() != 1 {
		t.Fatalf("UPDATE RETURNING: expected 1 row, got %+v", retUpd)
	}
	cur["d02"] = "quantum photonics interferometer"
	checkParity("after UPDATE RETURNING", textsOf(cur), cur)

	// 6. DELETE ... RETURNING
	retDel := exec(t, conn, ownedRequest(`DELETE FROM docs WHERE id = ? RETURNING id`, StringParam("d04")))
	if retDel.Kind != ResponseRows || retDel.Rows.Len() != 1 {
		t.Fatalf("DELETE RETURNING: expected 1 row, got %+v", retDel)
	}
	delete(cur, "d04")
	checkParity("after DELETE RETURNING", textsOf(cur), cur)

	// 7. DROP TABLE + recreate
	exec(t, conn, ownedRequest(`DROP TABLE docs`))
	errResp := roundTrip(t, conn, ftsStatsReq("docs", "/body", "quantum", 0))
	if errResp.Kind != ResponseError {
		t.Fatalf("after DROP TABLE: expected error, got %v", errResp.Kind)
	}
	exec(t, conn, ownedRequest(`CREATE TABLE docs (id STRING PRIMARY KEY, body STRING NOT NULL, cat STRING NOT NULL)`))
	exec(t, conn, ownedRequest(`CREATE INDEX docs_body_tin ON docs (body) USING tin`))
	exec(t, conn, ownedRequest(`INSERT INTO docs (id, body, cat) VALUES (?, ?, ?)`,
		StringParam("d10"), StringParam("quantum fresh table"), StringParam("physics")))
	cur = map[string]string{"d10": "quantum fresh table"}
	checkParity("after DROP+CREATE+INSERT", textsOf(cur), cur)
}

func TestFTSGlobalScoreCachedBlockMaxWANDParity(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)

	// Include duplicate texts, boundary ties, rare categories, and multi-term docs.
	docs := []struct{ id, body, cat string }{
		{"d01", "quantum lattice quantum lattice quantum lattice", "physics"},
		{"d02", "quantum lattice dynamics in crystals", "physics"},
		{"d03", "quantum lattice dynamics in crystals", "optics"}, // duplicate text of d02!
		{"d04", "quantum computing qubits", "physics"},
		{"d05", "quantum computing qubits", "rare"}, // duplicate text of d04, rare cat!
		{"d06", "lattice gauge theory on discrete lattice", "physics"},
		{"d07", "photonics waveguides and quantum photonics", "optics"},
		{"d08", "quantum", "rare"},
		{"d09", "quantum mechanics tunneling", "physics"},
		{"d10", "short quantum lattice", "rare"},
	}
	seedFTSTable(t, conn, docs)

	// Also create a second table + second column on docs to verify SQL matching/disambiguation.
	exec(t, conn, ownedRequest(`CREATE TABLE articles (id STRING PRIMARY KEY, body STRING NOT NULL)`))
	exec(t, conn, ownedRequest(`INSERT INTO articles (id, body) VALUES ('a1', 'quantum article text')`))

	// Warm cache for both tables.
	_ = decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("articles", "/body", "quantum", 0)))

	// Helper to run Phase 1 + Phase 2 and compare cached vs uncached (freshly invalidated) results bit-for-bit.
	compareCachedVsUncached := func(name, query, sqlText string, cfg FTSGlobalScoreRequest) {
		t.Helper()
		ss := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", query, 0)))
		var gs tin.GlobalStats
		tin.MergeGlobalStats([]tin.ShardStats{ss}, &gs)
		cfg.Query = query
		cfg.GlobalStats = gs.AppendEncode(nil)

		// Warm cached run.
		buildsBefore := srv.ftsCache.buildCount()
		cachedResp := roundTrip(t, conn, ftsGlobalScoreReq(sqlText, cfg))
		if cachedResp.Kind != ResponseRows {
			t.Fatalf("%s cached error: %s: %s", name, cachedResp.ErrorKind, cachedResp.ErrorMessage)
		}
		if srv.ftsCache.buildCount() != buildsBefore {
			t.Fatalf("%s: Phase 2 unexpectedly triggered cache rebuild", name)
		}

		// Force cache invalidation so Phase 2 runs uncached fallback path.
		srv.invalidateFTSCache()
		uncachedResp := roundTrip(t, conn, ftsGlobalScoreReq(sqlText, cfg))
		if uncachedResp.Kind != ResponseRows {
			t.Fatalf("%s uncached error: %s: %s", name, uncachedResp.ErrorKind, uncachedResp.ErrorMessage)
		}

		if len(cachedResp.Columns) != len(uncachedResp.Columns) {
			t.Fatalf("%s columns mismatch: %+v vs %+v", name, cachedResp.Columns, uncachedResp.Columns)
		}
		if cachedResp.Rows.Len() != uncachedResp.Rows.Len() {
			t.Fatalf("%s row count mismatch: cached=%d uncached=%d", name, cachedResp.Rows.Len(), uncachedResp.Rows.Len())
		}
		for i := range cachedResp.Rows.Len() {
			if cachedResp.Rows.Columns() != uncachedResp.Rows.Columns() {
				t.Fatalf("%s row %d arity mismatch", name, i)
			}
			for j := range JSONRow(&cachedResp.Rows, i) {
				if string(JSONRow(&cachedResp.Rows, i)[j].Bytes) != string(JSONRow(&uncachedResp.Rows, i)[j].Bytes) ||
					JSONRow(&cachedResp.Rows, i)[j].Null != JSONRow(&uncachedResp.Rows, i)[j].Null {
					t.Fatalf("%s row %d col %d mismatch: cached=%q uncached=%q",
						name, i, j, string(JSONRow(&cachedResp.Rows, i)[j].Bytes), string(JSONRow(&uncachedResp.Rows, i)[j].Bytes))
				}
			}
		}
	}

	compareCachedVsUncached("OpTerm_TopK3", "quantum",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 3})

	compareCachedVsUncached("OpTerm_TopK2_TieBoundary", "quantum",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 2})

	compareCachedVsUncached("OpAnd_TopK2", "quantum lattice",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum lattice'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 2})

	compareCachedVsUncached("OpOr_TopK4", "quantum OR photonics",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum OR photonics'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 4})

	compareCachedVsUncached("ExtraWhereRareCat_TopK2", "quantum",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum' AND cat = 'rare'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 2})

	compareCachedVsUncached("ScoreAsc", "quantum",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, ScoreAsc: true, TopK: 4})

	compareCachedVsUncached("UnorderedNoStrip", "quantum",
		`SELECT id, 0 AS "score", body FROM docs WHERE body ==> 'quantum'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: false, OrderByScore: false})

	compareCachedVsUncached("OpPhrase", `"quantum lattice"`,
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> '"quantum lattice"'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 3})

	compareCachedVsUncached("OpAndNot", "quantum ANDNOT qubits",
		`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum ANDNOT qubits'`,
		FTSGlobalScoreRequest{ScoreCols: []int32{1}, TextCol: 2, StripTextCol: true, OrderByScore: true, TopK: 5})
}

func TestFTSCacheConcurrentReadsAndWritesRace(t *testing.T) {
	srv, _ := newServer(t, Options{})
	setupConn := dial(t, srv)

	exec(t, setupConn, ownedRequest(`CREATE TABLE docs (id STRING PRIMARY KEY, body STRING NOT NULL, cat STRING NOT NULL)`))
	exec(t, setupConn, ownedRequest(`CREATE INDEX docs_body_tin ON docs (body) USING tin`))
	for i := 0; i < 20; i++ {
		exec(t, setupConn, ownedRequest(
			`INSERT INTO docs (id, body, cat) VALUES (?, ?, ?)`,
			StringParam(fmt.Sprintf("init-%02d", i)),
			StringParam(fmt.Sprintf("quantum lattice document number %d", i)),
			StringParam("physics"),
		))
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	reportErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	// 4 concurrent readers issuing Phase-1 FTSStats and Phase-2 FTSGlobalScore.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			conn := dial(t, srv)
			for !stop.Load() {
				resp1, err := roundTripErr(conn, ftsStatsReq("docs", "/body", "quantum", uint32(rid)))
				if err != nil {
					reportErr(fmt.Errorf("reader %d stats transport: %w", rid, err))
					return
				}
				if resp1.Kind != ResponseRecords {
					reportErr(fmt.Errorf("reader %d stats error: %s: %s", rid, resp1.ErrorKind, resp1.ErrorMessage))
					return
				}
				var ss tin.ShardStats
				if err := ss.Decode(resp1.Records[0][0].Bytes); err != nil {
					reportErr(fmt.Errorf("reader %d decode stats: %w", rid, err))
					return
				}
				var gs tin.GlobalStats
				tin.MergeGlobalStats([]tin.ShardStats{ss}, &gs)
				gsBytes := gs.AppendEncode(nil)
				resp2, err := roundTripErr(conn, ftsGlobalScoreReq(
					`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`,
					FTSGlobalScoreRequest{
						Query:        "quantum",
						GlobalStats:  gsBytes,
						ScoreCols:    []int32{1},
						TextCol:      2,
						StripTextCol: true,
						OrderByScore: true,
						TopK:         5,
					},
				))
				if err != nil {
					reportErr(fmt.Errorf("reader %d search transport: %w", rid, err))
					return
				}
				if resp2.Kind != ResponseRows {
					reportErr(fmt.Errorf("reader %d search error: %s: %s", rid, resp2.ErrorKind, resp2.ErrorMessage))
					return
				}
			}
		}(r)
	}

	// 2 concurrent writers doing INSERT, UPDATE, DELETE.
	var writeWG sync.WaitGroup
	for w := 0; w < 2; w++ {
		writeWG.Add(1)
		go func(wid int) {
			defer writeWG.Done()
			conn := dial(t, srv)
			for i := 0; i < 30; i++ {
				id := fmt.Sprintf("w%d-%02d", wid, i)
				resp, err := roundTripErr(conn, ownedRequest(
					`INSERT INTO docs (id, body, cat) VALUES (?, ?, ?)`,
					StringParam(id),
					StringParam(fmt.Sprintf("quantum writer %d iter %d", wid, i)),
					StringParam("physics"),
				))
				if err != nil || resp.Kind == ResponseError {
					reportErr(fmt.Errorf("writer %d insert %s: err=%v resp=%+v", wid, id, err, resp))
					return
				}
				if i%3 == 0 {
					resp, err = roundTripErr(conn, ownedRequest(
						`UPDATE docs SET body = ? WHERE id = ?`,
						StringParam(fmt.Sprintf("quantum updated %d iter %d", wid, i)),
						StringParam(id),
					))
					if err != nil || resp.Kind == ResponseError {
						reportErr(fmt.Errorf("writer %d update %s: err=%v resp=%+v", wid, id, err, resp))
						return
					}
				}
				if i%5 == 0 {
					resp, err = roundTripErr(conn, ownedRequest(
						`DELETE FROM docs WHERE id = ?`,
						StringParam(id),
					))
					if err != nil || resp.Kind == ResponseError {
						reportErr(fmt.Errorf("writer %d delete %s: err=%v resp=%+v", wid, id, err, resp))
						return
					}
				}
			}
		}(w)
	}

	writeWG.Wait()
	stop.Store(true)
	wg.Wait()

	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}

	// After all writers finished, verify cache reflects exact final DB state
	// (no stale snapshot poisoned the cache during concurrent mutations).
	finalRows := exec(t, setupConn, ownedRequest(`SELECT body FROM docs`))
	expectedTexts := make([]string, finalRows.Rows.Len())
	for i, row := range JSONRows(&finalRows.Rows) {
		expectedTexts[i] = parseJSONStringCell(t, row[0])
	}
	gotFinal := decodeFTSStatsResp(t, roundTrip(t, setupConn, ftsStatsReq("docs", "/body", "quantum", 0)))
	wantFinal := refShardStats(t, expectedTexts, "quantum", 0)
	assertShardStatsEqual(t, "post-race final state", gotFinal, wantFinal)
}

func TestFTSMatchSQLAdversarialAndNestedPaths(t *testing.T) {
	// Nil cache safety.
	var nilCache *ftsIndexCache
	if got, gen := nilCache.get(ftsCacheKey{table: "docs", path: "/body"}); got != nil || gen != 0 {
		t.Fatalf("nil cache get = (%v, %d), want (nil, 0)", got, gen)
	}
	nilCache.invalidate()
	if got := nilCache.matchSQL(`SELECT id FROM docs WHERE body ==> 'q'`, "__fts_text"); got != nil {
		t.Fatalf("nil cache matchSQL = %v, want nil", got)
	}

	cache := newFTSIndexCache()
	gen := cache.generation()
	newTestTextToDoc := func(s string) *bytemap.Table[tin.DocID] {
		tbl := bytemap.NewTable[tin.DocID](1)
		tbl.Put([]byte(s), 0)
		return tbl
	}
	eBody := &ftsCacheEntry{ix: tin.NewIndex(), textToDoc: newTestTextToDoc("b")}
	eTitle := &ftsCacheEntry{ix: tin.NewIndex(), textToDoc: newTestTextToDoc("t")}
	eMetaBody := &ftsCacheEntry{ix: tin.NewIndex(), textToDoc: newTestTextToDoc("mb")}
	eOtherBody := &ftsCacheEntry{ix: tin.NewIndex(), textToDoc: newTestTextToDoc("ob")}

	// Case 1: Only /title cached on docs; query on /body must NOT bind to /title.
	cache.putIfGen(ftsCacheKey{table: "docs", path: "/title"}, gen, eTitle)
	if got := cache.matchSQL(`SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`, "__fts_text"); got != nil {
		t.Fatalf("single cached /title falsely matched /body query")
	}
	if got := cache.matchSQL(`SELECT id, 0 AS "score", title AS "__fts_text" FROM docs WHERE title ==> 'quantum'`, "__fts_text"); got != eTitle {
		t.Fatalf("expected /title match, got %v", got)
	}

	// Case 2: Multiple columns including nested paths cached on docs.
	cache.putIfGen(ftsCacheKey{table: "docs", path: "/body"}, gen, eBody)
	cache.putIfGen(ftsCacheKey{table: "docs", path: "/meta/body"}, gen, eMetaBody)
	cache.putIfGen(ftsCacheKey{table: "docs", path: "/other/body"}, gen, eOtherBody)

	cases := []struct {
		name        string
		sql         string
		textColName string
		want        *ftsCacheEntry
	}{
		{
			name:        "string literal containing fake match operator",
			sql:         `SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE note = 'title ==> fake' AND body ==> 'quantum'`,
			textColName: "__fts_text",
			want:        eBody,
		},
		{
			name:        "block comment containing fake FROM and match operator",
			sql:         `SELECT /* FROM fake WHERE title ==> 'x' */ id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`,
			textColName: "__fts_text",
			want:        eBody,
		},
		{
			name:        "line comment containing fake match operator",
			sql:         "SELECT id, 0 AS \"score\", body AS \"__fts_text\" FROM docs -- title ==> fake\nWHERE body ==> 'quantum'",
			textColName: "__fts_text",
			want:        eBody,
		},
		{
			name:        "dot-prefixed column named from with table alias",
			sql:         `SELECT d.from, 0 AS "score", d.body AS "__fts_text" FROM docs AS d WHERE d.body ==> 'quantum'`,
			textColName: "__fts_text",
			want:        eBody,
		},
		{
			name:        "nested JSON path without alias",
			sql:         `SELECT id, 0 AS "score", meta.body AS "__fts_text" FROM docs WHERE meta.body ==> 'quantum'`,
			textColName: "__fts_text",
			want:        eMetaBody,
		},
		{
			name:        "nested JSON path with AS alias",
			sql:         `SELECT d.id, 0 AS "score", d.other.body AS "__fts_text" FROM docs AS d WHERE d.other.body ==> 'quantum'`,
			textColName: "__fts_text",
			want:        eOtherBody,
		},
		{
			name:        "nested JSON path with implicit alias and quoted segments",
			sql:         `SELECT d.id, 0 AS "score", "d"."meta"."body" AS "__fts_text" FROM docs d WHERE "d"."meta"."body" ==> 'quantum'`,
			textColName: "__fts_text",
			want:        eMetaBody,
		},
		{
			name:        "nested JSON path prefixed with table name",
			sql:         `SELECT id, 0 AS "score", docs.meta.body AS "__fts_text" FROM docs WHERE docs.meta.body ==> 'quantum'`,
			textColName: "__fts_text",
			want:        eMetaBody,
		},
		{
			name:        "uncached nested path returns nil",
			sql:         `SELECT id, 0 AS "score", extra.body AS "__fts_text" FROM docs WHERE extra.body ==> 'quantum'`,
			textColName: "__fts_text",
			want:        nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := cache.matchSQL(tc.sql, tc.textColName); got != tc.want {
				t.Fatalf("matchSQL(%q) = %p, want %p", tc.sql, got, tc.want)
			}
		})
	}
}

func TestFTSGlobalScoreJSONEscapedStringsParity(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)

	docs := []struct{ id, body, cat string }{
		{"e01", "quantum \"quoted\" lattice\nsecond line", "physics"},
		{"e02", "quantum\tcomputing\\backslashes and \"quotes\"", "physics"},
		{"e03", "plain quantum document without escapes", "physics"},
		{"e04", "quantum \"quoted\" lattice\nsecond line", "optics"}, // duplicate escaped text
	}
	seedFTSTable(t, conn, docs)

	ss := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", "quantum", 0)))
	var gs tin.GlobalStats
	tin.MergeGlobalStats([]tin.ShardStats{ss}, &gs)

	sqlText := `SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum'`
	cfg := FTSGlobalScoreRequest{
		Query:        "quantum",
		GlobalStats:  gs.AppendEncode(nil),
		ScoreCols:    []int32{1},
		TextCol:      2,
		StripTextCol: true,
		OrderByScore: true,
		TopK:         3,
	}

	cachedResp := roundTrip(t, conn, ftsGlobalScoreReq(sqlText, cfg))
	if cachedResp.Kind != ResponseRows {
		t.Fatalf("cached escaped strings error: %s: %s", cachedResp.ErrorKind, cachedResp.ErrorMessage)
	}

	srv.invalidateFTSCache()
	uncachedResp := roundTrip(t, conn, ftsGlobalScoreReq(sqlText, cfg))
	if uncachedResp.Kind != ResponseRows {
		t.Fatalf("uncached escaped strings error: %s: %s", uncachedResp.ErrorKind, uncachedResp.ErrorMessage)
	}

	if cachedResp.Rows.Len() != uncachedResp.Rows.Len() || cachedResp.Rows.Len() != 3 {
		t.Fatalf("row count mismatch: cached=%d uncached=%d", cachedResp.Rows.Len(), uncachedResp.Rows.Len())
	}
	for i := range cachedResp.Rows.Len() {
		for j := range JSONRow(&cachedResp.Rows, i) {
			if string(JSONRow(&cachedResp.Rows, i)[j].Bytes) != string(JSONRow(&uncachedResp.Rows, i)[j].Bytes) {
				t.Fatalf("row %d col %d mismatch: cached=%q uncached=%q",
					i, j, string(JSONRow(&cachedResp.Rows, i)[j].Bytes), string(JSONRow(&uncachedResp.Rows, i)[j].Bytes))
			}
		}
	}
}

func TestFTSCacheInvalidationOnDistributedTargetApply(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)

	docs := []struct{ id, body, cat string }{
		{"d01", "quantum lattice dynamics", "physics"},
		{"d02", "photonics waveguides", "optics"},
	}
	seedFTSTable(t, conn, docs)

	// Warm the FTS cache.
	before := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", "quantum", 0)))
	if before.DocCount != 2 || len(before.TermDFs) != 1 || before.TermDFs[0].DF != 1 {
		t.Fatalf("unexpected initial stats: %+v", before)
	}
	genBefore := srv.ftsCache.generation()

	// Apply a 2PC distributed target mutation inserting a new quantum doc.
	owner := testOwner()
	id := testTransactionID(77)
	mutation, err := AppendMutationBatch(nil, []MutationStatement{{
		SQL:    `INSERT INTO docs (id, body, cat) VALUES (?, ?, ?)`,
		Params: []Param{StringParam("d03"), StringParam("quantum distributed target"), StringParam("systems")},
	}})
	if err != nil {
		t.Fatalf("AppendMutationBatch: %v", err)
	}
	digest := distributedtxn.TargetDigest(0, nil, mutation)
	record, err := distributedtxn.AppendTarget(nil, distributedtxn.TargetRecord{
		ID: id, State: distributedtxn.TargetStaged, Revision: 1,
		RoutingVersion:            uint64(owner.RoutingVersion),
		AllocationGeneration:      uint64(owner.AllocationGeneration),
		OwnershipEpoch:            uint64(owner.Epoch),
		CoordinatorDistribution:   []byte(owner.Distribution),
		CoordinatorShard:          []byte(owner.Shard),
		CoordinatorAllocation:     uint64(owner.AllocationGeneration),
		CoordinatorRoutingVersion: uint64(owner.RoutingVersion),
		CoordinatorOwnershipEpoch: uint64(owner.Epoch),
		MutationDigest:            digest,
		Mutation:                  mutation,
	})
	if err != nil {
		t.Fatalf("AppendTarget: %v", err)
	}

	stage := ownedRequest("")
	stage.Transaction = TransactionRequest{Operation: TransactionStageTarget, Record: record}
	exec(t, conn, stage)

	prepare := ownedRequest("")
	prepare.Transaction = TransactionRequest{Operation: TransactionPrepareTarget, ID: id, Revision: 1}
	exec(t, conn, prepare)

	apply := ownedRequest("")
	apply.Transaction = TransactionRequest{Operation: TransactionApplyTarget, ID: id, Revision: 2}
	applied := exec(t, conn, apply)
	if applied.RowsAffected != 1 {
		t.Fatalf("apply RowsAffected = %d, want 1", applied.RowsAffected)
	}

	release := ownedRequest("")
	release.Transaction = TransactionRequest{Operation: TransactionReleaseTarget, ID: id, Revision: 3}
	exec(t, conn, release)

	if srv.ftsCache.generation() <= genBefore {
		t.Fatalf("expected FTS cache generation to advance after TransactionApplyTarget: before=%d after=%d",
			genBefore, srv.ftsCache.generation())
	}

	after := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", "quantum", 0)))
	if after.DocCount != 3 || len(after.TermDFs) != 1 || after.TermDFs[0].DF != 2 {
		t.Fatalf("expected updated stats (DocCount=3, DF=2) after 2PC apply, got %+v", after)
	}
}

func TestFTSCacheTextCapFallback(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)

	docs := []struct{ id, body, cat string }{
		{"d01", "quantum lattice dynamics", "physics"},
		{"d02", "quantum quantum boost", "physics"},
		{"d03", "photonics waveguides", "optics"},
	}
	seedFTSTable(t, conn, docs)

	// Warm the cache, then simulate a corpus exceeding ftsMaxCachedTextBytes by
	// publishing a cached entry with nil textToDoc.
	ss := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", "quantum", 0)))
	entry, gen := srv.ftsCache.get(ftsCacheKey{table: "docs", path: "/body"})
	if entry == nil {
		t.Fatalf("expected cached entry")
	}
	srv.ftsCache.invalidate()
	newGen := srv.ftsCache.generation()
	if newGen <= gen {
		t.Fatalf("expected generation bump")
	}
	srv.ftsCache.putIfGen(ftsCacheKey{table: "docs", path: "/body"}, newGen, &ftsCacheEntry{
		ix:        entry.ix,
		textToDoc: nil,
	})

	// Phase-1 must still hit the cached tin.Index with zero rescans.
	buildsBefore := srv.ftsCache.buildCount()
	ss2 := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("docs", "/body", "quantum", 0)))
	assertShardStatsEqual(t, "nil-textToDoc Phase1", ss2, ss)
	if srv.ftsCache.buildCount() != buildsBefore {
		t.Fatalf("expected zero rescans on Phase1 with nil textToDoc, got %d", srv.ftsCache.buildCount()-buildsBefore)
	}

	// Phase-2 must fall back cleanly to local scoring with exact parity.
	var gs tin.GlobalStats
	tin.MergeGlobalStats([]tin.ShardStats{ss2}, &gs)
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
		t.Fatalf("expected 2 rows from Phase2 fallback, got kind=%v len=%d", resp.Kind, resp.Rows.Len())
	}
	if gotID := parseJSONStringCell(t, JSONRow(&resp.Rows, 0)[0]); gotID != "d02" {
		t.Fatalf("expected top doc d02, got %q", gotID)
	}
}

func roundTripErr(conn net.Conn, req *ShardRequest) (*ShardResponse, error) {
	if err := EncodeRequest(conn, req); err != nil {
		return nil, err
	}
	return DecodeResponse(conn)
}

func makeBenchFTSCorpus(n int) []struct{ id, body, cat string } {
	vocab := []string{
		"quantum", "lattice", "photonics", "entanglement", "waveguide",
		"consensus", "distributed", "inverted", "compression", "scoring",
		"fermions", "superconducting", "resonator", "interferometer", "crystal",
		"storage", "engine", "sharded", "atomic", "vector",
	}
	docs := make([]struct{ id, body, cat string }, n)
	var b strings.Builder
	for i := 0; i < n; i++ {
		b.Reset()
		for w := 0; w < 12; w++ {
			if w > 0 {
				b.WriteByte(' ')
			}
			b.WriteString(vocab[(i*7+w*3)%len(vocab)])
		}
		if i%5 == 0 {
			b.WriteString(" quantum lattice")
		}
		docs[i] = struct{ id, body, cat string }{
			id:   fmt.Sprintf("doc-%05d", i),
			body: b.String(),
			cat:  fmt.Sprintf("cat-%d", i%4),
		}
	}
	return docs
}

func BenchmarkFTSStatsWarm(b *testing.B) {
	srv, conn := newBenchServer(b)
	seedFTSTable(b, conn, makeBenchFTSCorpus(1000))

	req := ftsStatsReq("docs", "/body", "quantum lattice", 0)
	// Warm the cache once.
	_ = decodeFTSStatsResp(b, roundTripTB(b, conn, req))
	if srv.ftsCache.buildCount() != 1 {
		b.Fatalf("expected 1 cache build, got %d", srv.ftsCache.buildCount())
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp := roundTripTB(b, conn, req)
		if resp.Kind != ResponseRecords {
			b.Fatalf("unexpected kind %v: %s", resp.Kind, resp.ErrorMessage)
		}
	}
	b.StopTimer()
	if srv.ftsCache.buildCount() != 1 {
		b.Fatalf("expected buildCount to remain 1 during warm benchmark, got %d", srv.ftsCache.buildCount())
	}
}

func BenchmarkFTSStatsCold(b *testing.B) {
	srv, conn := newBenchServer(b)
	seedFTSTable(b, conn, makeBenchFTSCorpus(1000))
	req := ftsStatsReq("docs", "/body", "quantum lattice", 0)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		srv.invalidateFTSCache()
		resp := roundTripTB(b, conn, req)
		if resp.Kind != ResponseRecords {
			b.Fatalf("unexpected kind %v: %s", resp.Kind, resp.ErrorMessage)
		}
	}
}

func BenchmarkFTSGlobalScoreWarmTopK(b *testing.B) {
	benchmarkFTSGlobalScoreTopK(b, true)
}

func BenchmarkFTSGlobalScoreColdTopK(b *testing.B) {
	benchmarkFTSGlobalScoreTopK(b, false)
}

func benchmarkFTSGlobalScoreTopK(b *testing.B, warmCache bool) {
	srv, conn := newBenchServer(b)
	seedFTSTable(b, conn, makeBenchFTSCorpus(1000))

	ss := decodeFTSStatsResp(b, roundTripTB(b, conn, ftsStatsReq("docs", "/body", "quantum lattice", 0)))
	var gs tin.GlobalStats
	tin.MergeGlobalStats([]tin.ShardStats{ss}, &gs)
	gsBytes := gs.AppendEncode(nil)

	if !warmCache {
		srv.invalidateFTSCache()
	}

	// Measure direct applyFTSGlobalScore on pre-fetched rows (isolating Phase-2 scoring
	// from SQL execution and pipe framing) using a real shardConn.
	sess, err := srv.db.NewSession(context.Background())
	if err != nil {
		b.Fatalf("NewSession: %v", err)
	}
	b.Cleanup(func() { _ = sess.Close() })
	sc := &shardConn{server: srv, sess: sess}

	sqlText := `SELECT id, 0 AS "score", body AS "__fts_text" FROM docs WHERE body ==> 'quantum lattice'`
	prep, err := sess.Prepare(context.Background(), sqlText)
	if err != nil {
		b.Fatalf("Prepare: %v", err)
	}
	b.Cleanup(func() { _ = prep.Close() })
	cols := responseColumns(prep)
	baseResp := sc.executeQuery(context.Background(), sqlText, prep, cols, nil, PrimaryKeyReadRequest{})
	if baseResp.Kind != ResponseRows || baseResp.Rows.Len() == 0 {
		b.Fatalf("expected matching rows, got %d", baseResp.Rows.Len())
	}

	req := ftsGlobalScoreReq(sqlText, FTSGlobalScoreRequest{
		Query:        "quantum lattice",
		GlobalStats:  gsBytes,
		ScoreCols:    []int32{1},
		TextCol:      2,
		StripTextCol: true,
		OrderByScore: true,
		TopK:         10,
	})

	// Clone base rows once per iter into a reusable scratch slice so StripTextCol
	// does not mutate baseResp.
	workCols := make([]Column, len(baseResp.Columns))
	workRows := make([][]Cell, baseResp.Rows.Len())
	rowCells := make([][]Cell, baseResp.Rows.Len())
	for i := range baseResp.Rows.Len() {
		rowCells[i] = make([]Cell, baseResp.Rows.Columns())
	}
	resp := &ShardResponse{Kind: ResponseRows}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		copy(workCols, baseResp.Columns)
		for r := range baseResp.Rows.Len() {
			copy(rowCells[r], JSONRow(&baseResp.Rows, r))
			workRows[r] = rowCells[r]
		}
		resp.Columns = workCols
		resp.Rows = rowsOfJSON(workRows)
		out := sc.applyFTSGlobalScore(req, resp)
		if out.Kind != ResponseRows || out.Rows.Len() != 10 {
			b.Fatalf("expected 10 rows, got %d (kind=%v)", out.Rows.Len(), out.Kind)
		}
	}
}

func BenchmarkFTSStatsHandlerWarmDirect(b *testing.B) {
	srv, conn := newBenchServer(b)
	seedFTSTable(b, conn, makeBenchFTSCorpus(1000))

	sess, err := srv.db.NewSession(context.Background())
	if err != nil {
		b.Fatalf("NewSession: %v", err)
	}
	b.Cleanup(func() { _ = sess.Close() })
	sc := &shardConn{server: srv, sess: sess}

	req := ftsStatsReq("docs", "/body", "quantum lattice", 0)
	req.Deadline = 5 * time.Second
	// Warm the cache once.
	if resp := sc.executeFTSStats(req); resp.Kind != ResponseRecords {
		b.Fatalf("warm executeFTSStats failed (kind=%v): %s", resp.Kind, resp.ErrorMessage)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp := sc.executeFTSStats(req)
		if resp.Kind != ResponseRecords {
			b.Fatalf("executeFTSStats failed (kind=%v): %s", resp.Kind, resp.ErrorMessage)
		}
	}
}

func TestFTSCacheLRUEvictionEntryCountAndBytes(t *testing.T) {
	// 1. Entry-count LRU eviction: touching an older entry promotes it so the
	// least recently used entry is evicted when capacity is exceeded.
	cache := newFTSIndexCacheWithLimits(3, 1<<30)
	gen := cache.tableGeneration("docs")
	kA := ftsCacheKey{table: "docs", path: "/a"}
	kB := ftsCacheKey{table: "docs", path: "/b"}
	kC := ftsCacheKey{table: "docs", path: "/c"}
	kD := ftsCacheKey{table: "docs", path: "/d"}

	eA := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 1000}
	eB := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 1000}
	eC := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 1000}
	eD := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 1000}

	cache.putIfGen(kA, gen, eA)
	cache.putIfGen(kB, gen, eB)
	cache.putIfGen(kC, gen, eC)
	if cache.entryCount() != 3 {
		t.Fatalf("entryCount = %d, want 3", cache.entryCount())
	}
	// Access A so B becomes the LRU victim.
	if got, _ := cache.get(kA); got != eA {
		t.Fatalf("expected hit for A")
	}
	cache.putIfGen(kD, gen, eD)
	if cache.entryCount() != 3 {
		t.Fatalf("entryCount after eviction = %d, want 3", cache.entryCount())
	}
	if got, _ := cache.get(kB); got != nil {
		t.Fatalf("expected LRU entry B to be evicted")
	}
	for name, k := range map[string]ftsCacheKey{"A": kA, "C": kC, "D": kD} {
		if got, _ := cache.get(k); got == nil {
			t.Fatalf("expected %s to remain cached", name)
		}
	}

	// 2. Byte-cap LRU eviction and oversized-entry guard.
	byteCache := newFTSIndexCacheWithLimits(64, 25_000)
	bGen := byteCache.tableGeneration("docs")
	bA := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 10_000}
	bB := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 10_000}
	bC := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 10_000}
	bOversized := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 30_000}

	byteCache.putIfGen(kA, bGen, bA)
	byteCache.putIfGen(kB, bGen, bB)
	if byteCache.approxBytes() != 20_000 {
		t.Fatalf("approxBytes = %d, want 20000", byteCache.approxBytes())
	}
	// Promote A so B is evicted when C pushes total to 30_000 > 25_000.
	if got, _ := byteCache.get(kA); got != bA {
		t.Fatalf("expected hit for bA")
	}
	byteCache.putIfGen(kC, bGen, bC)
	if byteCache.approxBytes() > 25_000 || byteCache.entryCount() != 2 {
		t.Fatalf("byte-cap eviction failed: count=%d bytes=%d", byteCache.entryCount(), byteCache.approxBytes())
	}
	if got, _ := byteCache.get(kB); got != nil {
		t.Fatalf("expected bB to be evicted by byte cap")
	}
	if got, _ := byteCache.get(kA); got != bA {
		t.Fatalf("expected bA to stay cached")
	}
	if got, _ := byteCache.get(kC); got != bC {
		t.Fatalf("expected bC to stay cached")
	}

	// Oversized entry (> maxBytes) returns uncached without evicting A or C.
	if got := byteCache.putIfGen(kD, bGen, bOversized); got != bOversized {
		t.Fatalf("oversized putIfGen did not return entry")
	}
	if got, _ := byteCache.get(kD); got != nil {
		t.Fatalf("oversized entry must not be cached")
	}
	if byteCache.entryCount() != 2 || byteCache.approxBytes() != 20_000 {
		t.Fatalf("oversized entry disturbed existing cache: count=%d bytes=%d",
			byteCache.entryCount(), byteCache.approxBytes())
	}
}

func TestFTSCachePerTableInvalidation(t *testing.T) {
	cache := newFTSIndexCache()
	kDocsBody := ftsCacheKey{table: "docs", path: "/body"}
	kDocsTitle := ftsCacheKey{table: "docs", path: "/title"}
	kArtBody := ftsCacheKey{table: "articles", path: "/body"}
	kArtTitle := ftsCacheKey{table: "articles", path: "/title"}

	_, genDocs := cache.get(kDocsBody)
	_, genArt := cache.get(kArtBody)

	eDocsBody := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 5_000}
	eDocsTitle := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 5_000}
	eArtBody := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 7_000}
	eArtTitle := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 6_000}

	cache.putIfGen(kDocsBody, genDocs, eDocsBody)
	cache.putIfGen(kDocsTitle, genDocs, eDocsTitle)
	cache.putIfGen(kArtBody, genArt, eArtBody)

	// Invalidating only "docs" must drop docs entries while preserving "articles"
	// entries AND allowing an in-flight build of "articles" at genArt to publish.
	cache.invalidateTable("docs")

	if got, _ := cache.get(kDocsBody); got != nil {
		t.Fatalf("expected docs/body to be invalidated")
	}
	if got, _ := cache.get(kDocsTitle); got != nil {
		t.Fatalf("expected docs/title to be invalidated")
	}
	if got, newGenArt := cache.get(kArtBody); got != eArtBody || newGenArt != genArt {
		t.Fatalf("articles/body affected by docs invalidation: got=%v gen=%d wantGen=%d", got, newGenArt, genArt)
	}
	if cache.tableGeneration("docs") <= genDocs {
		t.Fatalf("docs generation did not advance: before=%d after=%d", genDocs, cache.tableGeneration("docs"))
	}
	if cache.approxBytes() != 7_000 {
		t.Fatalf("approxBytes after docs invalidation = %d, want 7000", cache.approxBytes())
	}

	// A stale build for docs at genDocs must NOT poison the cache.
	staleDocs := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 4_000}
	cache.putIfGen(kDocsBody, genDocs, staleDocs)
	if got, _ := cache.get(kDocsBody); got != nil {
		t.Fatalf("stale docs build poisoned cache after invalidateTable")
	}

	// An in-flight build for articles at genArt MUST still publish cleanly.
	cache.putIfGen(kArtTitle, genArt, eArtTitle)
	if got, _ := cache.get(kArtTitle); got != eArtTitle {
		t.Fatalf("in-flight articles build was rejected after unrelated docs invalidation")
	}
	if cache.entryCount() != 2 || cache.approxBytes() != 13_000 {
		t.Fatalf("unexpected cache state: count=%d bytes=%d", cache.entryCount(), cache.approxBytes())
	}

	// Full invalidation drops all tables and advances all table generations.
	genArtBeforeFull := cache.tableGeneration("articles")
	cache.invalidate()
	if cache.entryCount() != 0 || cache.approxBytes() != 0 {
		t.Fatalf("full invalidate did not clear cache: count=%d bytes=%d", cache.entryCount(), cache.approxBytes())
	}
	if cache.tableGeneration("articles") <= genArtBeforeFull {
		t.Fatalf("full invalidate did not advance articles generation")
	}
}

func TestFTSCacheSingleflightDeduplicationAndCancellation(t *testing.T) {
	// 1. N concurrent cold queries on the same (table, path, gen) run exactly 1 build.
	cache := newFTSIndexCache()
	key := ftsCacheKey{table: "docs", path: "/body"}
	const workers = 16

	var buildCalls atomic.Int32
	buildStarted := make(chan struct{})
	releaseBuild := make(chan struct{})
	builtEntry := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 4_096}

	results := make([]*ftsCacheEntry, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(idx int) {
			defer wg.Done()
			entry, errResp := cache.getOrBuild(context.Background(), key, func(context.Context) (*ftsCacheEntry, *ShardResponse) {
				if buildCalls.Add(1) == 1 {
					close(buildStarted)
				}
				<-releaseBuild
				return builtEntry, nil
			})
			if errResp != nil {
				t.Errorf("worker %d unexpected error: %s", idx, errResp.ErrorMessage)
				return
			}
			results[idx] = entry
		}(i)
	}

	<-buildStarted
	// Give remaining goroutines a brief moment to join the inflight call.
	time.Sleep(15 * time.Millisecond)
	close(releaseBuild)
	wg.Wait()

	if got := buildCalls.Load(); got != 1 {
		t.Fatalf("singleflight build calls = %d, want 1", got)
	}
	for i, got := range results {
		if got != builtEntry {
			t.Fatalf("worker %d got %p, want shared %p", i, got, builtEntry)
		}
	}

	// 2. Waiter cancellation does not cancel leader; leader cancellation lets a
	// still-active waiter take over and succeed cleanly.
	cache2 := newFTSIndexCache()
	leaderStarted := make(chan struct{})
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	waiterCanceledCtx, cancelWaiter := context.WithCancel(context.Background())
	var attempts atomic.Int32
	freshEntry := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 4_096}

	buildFn := func(ctx context.Context) (*ftsCacheEntry, *ShardResponse) {
		n := attempts.Add(1)
		if n == 1 {
			close(leaderStarted)
			<-ctx.Done()
			return nil, classifyError(ctx.Err())
		}
		return freshEntry, nil
	}

	leaderDone := make(chan *ShardResponse, 1)
	go func() {
		_, errResp := cache2.getOrBuild(leaderCtx, key, buildFn)
		leaderDone <- errResp
	}()
	<-leaderStarted

	// Start a waiter that cancels its own context immediately while leader is blocked.
	waiter1Done := make(chan *ShardResponse, 1)
	go func() {
		_, errResp := cache2.getOrBuild(waiterCanceledCtx, key, buildFn)
		waiter1Done <- errResp
	}()
	// Start an active waiter that must take over after the leader cancels.
	waiter2Done := make(chan *ftsCacheEntry, 1)
	go func() {
		entry, errResp := cache2.getOrBuild(context.Background(), key, buildFn)
		if errResp != nil {
			t.Errorf("active waiter failed after leader cancel: %s", errResp.ErrorMessage)
		}
		waiter2Done <- entry
	}()

	time.Sleep(15 * time.Millisecond)
	cancelWaiter()
	if errResp := <-waiter1Done; errResp == nil || errResp.ErrorKind != ErrorDeadlineExceeded {
		t.Fatalf("canceled waiter resp = %+v, want ErrorDeadlineExceeded", errResp)
	}
	cancelLeader()
	if errResp := <-leaderDone; errResp == nil || errResp.ErrorKind != ErrorDeadlineExceeded {
		t.Fatalf("canceled leader resp = %+v, want ErrorDeadlineExceeded", errResp)
	}
	if got := <-waiter2Done; got != freshEntry {
		t.Fatalf("active waiter got %p, want %p", got, freshEntry)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2 (1 canceled leader + 1 takeover)", attempts.Load())
	}

	// 3. Concurrent invalidation during a cold build starts an independent flight
	// at the new generation without allowing the stale flight to poison the cache.
	cache3 := newFTSIndexCache()
	staleStarted := make(chan struct{})
	releaseStale := make(chan struct{})
	staleEntry := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 4_096}
	newEntry := &ftsCacheEntry{ix: tin.NewIndex(), approxBytes: 4_096}

	staleDone := make(chan *ftsCacheEntry, 1)
	go func() {
		entry, _ := cache3.getOrBuild(context.Background(), key, func(context.Context) (*ftsCacheEntry, *ShardResponse) {
			close(staleStarted)
			<-releaseStale
			return staleEntry, nil
		})
		staleDone <- entry
	}()
	<-staleStarted

	cache3.invalidateTable("docs")
	gotNew, errResp := cache3.getOrBuild(context.Background(), key, func(context.Context) (*ftsCacheEntry, *ShardResponse) {
		return newEntry, nil
	})
	if errResp != nil || gotNew != newEntry {
		t.Fatalf("post-invalidation build = (%p, %v), want %p", gotNew, errResp, newEntry)
	}
	close(releaseStale)
	if gotStale := <-staleDone; gotStale != staleEntry {
		t.Fatalf("stale caller got %p, want %p", gotStale, staleEntry)
	}
	if cached, _ := cache3.get(key); cached != newEntry {
		t.Fatalf("cache was poisoned by stale flight: got %p, want %p", cached, newEntry)
	}
}

func TestFTSMutationTargetTableParsing(t *testing.T) {
	cases := []struct {
		name  string
		kind  sqlast.Kind
		sql   string
		want  string
		match bool
	}{
		{"insert_plain", sqlast.KindInsert, `INSERT INTO docs (id, body) VALUES (?, ?)`, "docs", true},
		{"insert_comments_and_quotes", sqlast.KindInsert, "-- lead\n/* c */ insert /* x */ into \"docs\" (id) VALUES (?)", "docs", true},
		{"insert_escaped_quote", sqlast.KindInsert, `INSERT INTO "my""table" (id) VALUES (?)`, `my"table`, true},
		{"update_plain", sqlast.KindUpdate, `UPDATE docs SET body = ? WHERE id = ?`, "docs", true},
		{"update_alias", sqlast.KindUpdate, `UPDATE docs AS d SET body = ? WHERE d.id = ? RETURNING id`, "docs", true},
		{"delete_plain", sqlast.KindDelete, `DELETE FROM docs WHERE id = ?`, "docs", true},
		{"delete_returning", sqlast.KindDelete, `DELETE /* c */ FROM "docs" WHERE id = ? RETURNING id`, "docs", true},
		{"merge_plain", sqlast.KindMerge, `MERGE INTO docs USING src ON docs.id = src.id WHEN MATCHED THEN DELETE`, "docs", true},
		{"qualified_rejected", sqlast.KindInsert, `INSERT INTO public.docs (id) VALUES (?)`, "", false},
		{"ddl_create_fallback", sqlast.KindCreateTable, `CREATE TABLE docs (id STRING PRIMARY KEY)`, "", false},
		{"ddl_drop_fallback", sqlast.KindDropTable, `DROP TABLE docs`, "", false},
		{"ddl_truncate_fallback", sqlast.KindTruncate, `TRUNCATE TABLE docs`, "", false},
		{"ddl_alter_fallback", sqlast.KindAlterTable, `ALTER TABLE docs RENAME TO docs2`, "", false},
		{"select_fallback", sqlast.KindSelect, `SELECT * FROM docs`, "", false},
		{"unterminated_comment", sqlast.KindInsert, `/* unterminated INSERT INTO docs VALUES (?)`, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ftsMutationTargetTable(tc.kind, tc.sql)
			if ok != tc.match || got != tc.want {
				t.Fatalf("ftsMutationTargetTable(%v, %q) = (%q, %v), want (%q, %v)",
					tc.kind, tc.sql, got, ok, tc.want, tc.match)
			}
		})
	}
}

func TestFTSPerTableWriteInvalidationKeepsUnrelatedTableWarm(t *testing.T) {
	srv, _ := newServer(t, Options{})
	conn := dial(t, srv)

	exec(t, conn, ownedRequest(`CREATE TABLE table_a (id STRING PRIMARY KEY, body STRING NOT NULL)`))
	exec(t, conn, ownedRequest(`CREATE INDEX table_a_body_tin ON table_a (body) USING tin`))
	exec(t, conn, ownedRequest(`INSERT INTO table_a (id, body) VALUES (?, ?)`,
		StringParam("a1"), StringParam("quantum lattice dynamics")))
	exec(t, conn, ownedRequest(`INSERT INTO table_a (id, body) VALUES (?, ?)`,
		StringParam("a2"), StringParam("classical optics")))

	exec(t, conn, ownedRequest(`CREATE TABLE table_b (id STRING PRIMARY KEY, body STRING NOT NULL)`))
	exec(t, conn, ownedRequest(`CREATE INDEX table_b_body_tin ON table_b (body) USING tin`))
	exec(t, conn, ownedRequest(`INSERT INTO table_b (id, body) VALUES (?, ?)`,
		StringParam("b1"), StringParam("quantum photonics waveguide")))
	exec(t, conn, ownedRequest(`INSERT INTO table_b (id, body) VALUES (?, ?)`,
		StringParam("b2"), StringParam("distributed consensus protocol")))

	// Warm both table_a and table_b FTS caches.
	ssA0 := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("table_a", "/body", "quantum", 0)))
	if ssA0.DocCount != 2 || len(ssA0.TermDFs) != 1 || ssA0.TermDFs[0].DF != 1 {
		t.Fatalf("initial table_a stats = %+v, want DocCount=2 DF=1", ssA0)
	}
	ssB0 := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("table_b", "/body", "quantum", 0)))
	if ssB0.DocCount != 2 || len(ssB0.TermDFs) != 1 || ssB0.TermDFs[0].DF != 1 {
		t.Fatalf("initial table_b stats = %+v, want DocCount=2 DF=1", ssB0)
	}
	if builds := srv.ftsCache.buildCount(); builds != 2 {
		t.Fatalf("initial buildCount = %d, want 2", builds)
	}
	genBInitial := srv.ftsCache.tableGeneration("table_b")

	verifyTableBWarmAndTableARebuilt := func(step string, wantADocs, wantADF uint64) {
		t.Helper()
		if gotGenB := srv.ftsCache.tableGeneration("table_b"); gotGenB != genBInitial {
			t.Fatalf("%s: table_b generation changed: got %d, want %d", step, gotGenB, genBInitial)
		}
		// Querying table_b MUST hit the warm cache with zero rebuilds.
		buildsBeforeB := srv.ftsCache.buildCount()
		ssB := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("table_b", "/body", "quantum", 0)))
		assertShardStatsEqual(t, step+" table_b", ssB, ssB0)
		if got := srv.ftsCache.buildCount(); got != buildsBeforeB {
			t.Fatalf("%s: table_b triggered unexpected FTS rebuild: before=%d after=%d", step, buildsBeforeB, got)
		}
		// Querying table_a MUST rebuild exactly once and reflect the new data.
		buildsBeforeA := srv.ftsCache.buildCount()
		ssA := decodeFTSStatsResp(t, roundTrip(t, conn, ftsStatsReq("table_a", "/body", "quantum", 0)))
		if ssA.DocCount != wantADocs || len(ssA.TermDFs) != 1 || ssA.TermDFs[0].DF != wantADF {
			t.Fatalf("%s: table_a stats = %+v, want DocCount=%d DF=%d", step, ssA, wantADocs, wantADF)
		}
		if got := srv.ftsCache.buildCount(); got != buildsBeforeA+1 {
			t.Fatalf("%s: table_a buildCount delta = %d, want 1", step, got-buildsBeforeA)
		}
	}

	// 1. INSERT into table_a (executeExec)
	exec(t, conn, ownedRequest(`INSERT INTO table_a (id, body) VALUES (?, ?)`,
		StringParam("a3"), StringParam("quantum entanglement")))
	verifyTableBWarmAndTableARebuilt("INSERT", 3, 2)

	// 2. UPDATE on table_a (executeExec)
	exec(t, conn, ownedRequest(`UPDATE table_a SET body = ? WHERE id = ?`,
		StringParam("classical mechanics"), StringParam("a1")))
	verifyTableBWarmAndTableARebuilt("UPDATE", 3, 1)

	// 3. DELETE from table_a (executeExec)
	exec(t, conn, ownedRequest(`DELETE FROM table_a WHERE id = ?`, StringParam("a2")))
	verifyTableBWarmAndTableARebuilt("DELETE", 2, 1)

	// 4. INSERT ... RETURNING on table_a (executeQuery)
	retIns := exec(t, conn, ownedRequest(`INSERT INTO table_a (id, body) VALUES (?, ?) RETURNING id`,
		StringParam("a4"), StringParam("quantum optics")))
	if retIns.Kind != ResponseRows || retIns.Rows.Len() != 1 {
		t.Fatalf("INSERT RETURNING: got %+v", retIns)
	}
	verifyTableBWarmAndTableARebuilt("INSERT RETURNING", 3, 2)

	// 5. UPDATE ... RETURNING on table_a with comment and quoted identifier (executeQuery)
	retUpd := exec(t, conn, ownedRequest(`/* c */ UPDATE "table_a" SET body = ? WHERE id = ? RETURNING id`,
		StringParam("classical only"), StringParam("a3")))
	if retUpd.Kind != ResponseRows || retUpd.Rows.Len() != 1 {
		t.Fatalf("UPDATE RETURNING: got %+v", retUpd)
	}
	verifyTableBWarmAndTableARebuilt("UPDATE RETURNING", 3, 1)

	// 6. DELETE ... RETURNING on table_a (executeQuery)
	retDel := exec(t, conn, ownedRequest(`DELETE FROM table_a WHERE id = ? RETURNING id`, StringParam("a4")))
	if retDel.Kind != ResponseRows || retDel.Rows.Len() != 1 {
		t.Fatalf("DELETE RETURNING: got %+v", retDel)
	}
	verifyTableBWarmAndTableARebuilt("DELETE RETURNING", 2, 0)

	// 7. Distributed target apply (executeTargetMutation) writing only to table_a.
	owner := testOwner()
	txID := testTransactionID(91)
	mutation, err := AppendMutationBatch(nil, []MutationStatement{{
		SQL:    `INSERT INTO table_a (id, body) VALUES (?, ?)`,
		Params: []Param{StringParam("a5"), StringParam("quantum distributed write")},
	}})
	if err != nil {
		t.Fatalf("AppendMutationBatch: %v", err)
	}
	digest := distributedtxn.TargetDigest(0, nil, mutation)
	record, err := distributedtxn.AppendTarget(nil, distributedtxn.TargetRecord{
		ID: txID, State: distributedtxn.TargetStaged, Revision: 1,
		RoutingVersion:            uint64(owner.RoutingVersion),
		AllocationGeneration:      uint64(owner.AllocationGeneration),
		OwnershipEpoch:            uint64(owner.Epoch),
		CoordinatorDistribution:   []byte(owner.Distribution),
		CoordinatorShard:          []byte(owner.Shard),
		CoordinatorAllocation:     uint64(owner.AllocationGeneration),
		CoordinatorRoutingVersion: uint64(owner.RoutingVersion),
		CoordinatorOwnershipEpoch: uint64(owner.Epoch),
		MutationDigest:            digest,
		Mutation:                  mutation,
	})
	if err != nil {
		t.Fatalf("AppendTarget: %v", err)
	}
	stage := ownedRequest("")
	stage.Transaction = TransactionRequest{Operation: TransactionStageTarget, Record: record}
	exec(t, conn, stage)
	prepare := ownedRequest("")
	prepare.Transaction = TransactionRequest{Operation: TransactionPrepareTarget, ID: txID, Revision: 1}
	exec(t, conn, prepare)
	apply := ownedRequest("")
	apply.Transaction = TransactionRequest{Operation: TransactionApplyTarget, ID: txID, Revision: 2}
	exec(t, conn, apply)
	release := ownedRequest("")
	release.Transaction = TransactionRequest{Operation: TransactionReleaseTarget, ID: txID, Revision: 3}
	exec(t, conn, release)
	verifyTableBWarmAndTableARebuilt("TransactionApplyTarget", 3, 1)

	// 8. Concurrent -race stress: repeated writes to table_a must never evict or
	// force redundant rebuilds of warm table_b under concurrent FTS readers.
	buildsBeforeRace := srv.ftsCache.buildCount()
	const readerCount = 4
	const writeIters = 30
	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	for range readerCount {
		rConn := dial(t, srv)
		readerWG.Add(1)
		go func(c net.Conn) {
			defer readerWG.Done()
			req := ftsStatsReq("table_b", "/body", "quantum", 0)
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				resp, err := roundTripErr(c, req)
				if err != nil {
					t.Errorf("concurrent table_b read error: %v", err)
					return
				}
				ss := decodeFTSStatsResp(t, resp)
				if ss.DocCount != 2 || len(ss.TermDFs) != 1 || ss.TermDFs[0].DF != 1 {
					t.Errorf("concurrent table_b stats mismatch: %+v", ss)
					return
				}
			}
		}(rConn)
	}
	for i := range writeIters {
		exec(t, conn, ownedRequest(`UPDATE table_a SET body = ? WHERE id = ?`,
			StringParam(fmt.Sprintf("quantum revision %d", i)), StringParam("a5")))
	}
	close(stopReaders)
	readerWG.Wait()

	if got := srv.ftsCache.buildCount(); got != buildsBeforeRace {
		t.Fatalf("concurrent table_a writes forced table_b rebuilds: before=%d after=%d", buildsBeforeRace, got)
	}
	if gotGenB := srv.ftsCache.tableGeneration("table_b"); gotGenB != genBInitial {
		t.Fatalf("table_b generation changed during concurrent table_a writes: got %d, want %d", gotGenB, genBInitial)
	}

	// 9. DDL falls back safely to global invalidation (advancing table_b too).
	exec(t, conn, ownedRequest(`CREATE TABLE table_c (id STRING PRIMARY KEY, body STRING NOT NULL)`))
	if srv.ftsCache.tableGeneration("table_b") <= genBInitial {
		t.Fatalf("expected DDL to fall back to global invalidation and advance table_b generation")
	}
}

func TestFTSTextToDocBufferOverwriteSafe(t *testing.T) {
	tbl := bytemap.NewTable[tin.DocID](4)
	buf := []byte("alpha bravo charlie")
	tbl.Put(buf, 7)
	// Overwrite the caller buffer in place and verify the table retained an owned copy.
	copy(buf, "zzzzz zzzzz zzzzzzz")
	if id, ok := tbl.Get([]byte("alpha bravo charlie")); !ok || id != 7 {
		t.Fatalf("Get after overwrite = (%d, %v), want (7, true)", id, ok)
	}
	if _, ok := tbl.Get(buf); ok {
		t.Fatalf("overwritten buffer unexpectedly matched table entry")
	}
}

func TestFTSIndexCacheLargeBytemapAndEviction(t *testing.T) {
	const maxEntries = 12 // exceeds ftsCacheInlineLimit (8)
	c := newFTSIndexCacheWithLimits(maxEntries, 1<<30)
	entries := make([]*ftsCacheEntry, 16)
	for i := range 16 {
		k := ftsCacheKey{table: fmt.Sprintf("tbl_%02d", i), path: "/body"}
		e := &ftsCacheEntry{approxBytes: 1024}
		entries[i] = e
		got, errResp := c.getOrBuild(context.Background(), k, func(context.Context) (*ftsCacheEntry, *ShardResponse) {
			return e, nil
		})
		if errResp != nil || got != e {
			t.Fatalf("getOrBuild(%v) = (%p, %v), want %p", k, got, errResp, e)
		}
	}
	if got := c.entryCount(); got != maxEntries {
		t.Fatalf("entryCount = %d, want %d", got, maxEntries)
	}
	// Entries 0..3 were evicted (FIFO/LRU with untouched ref bits); 4..15 remain.
	for i := 4; i < 16; i++ {
		k := ftsCacheKey{table: fmt.Sprintf("tbl_%02d", i), path: "/body"}
		if got, _ := c.get(k); got != entries[i] {
			t.Fatalf("get(%v) = %p, want %p", k, got, entries[i])
		}
	}
	for i := 0; i < 4; i++ {
		k := ftsCacheKey{table: fmt.Sprintf("tbl_%02d", i), path: "/body"}
		if got, _ := c.get(k); got != nil {
			t.Fatalf("evicted key %v still present", k)
		}
	}
	// Invalidate one table; others stay warm and effectiveGen updates.
	c.invalidateTable("tbl_05")
	if got, _ := c.get(ftsCacheKey{table: "tbl_05", path: "/body"}); got != nil {
		t.Fatal("invalidated table still cached")
	}
	if got, _ := c.get(ftsCacheKey{table: "tbl_06", path: "/body"}); got != entries[6] {
		t.Fatal("unrelated table evicted by invalidateTable")
	}
	if c.tableGeneration("tbl_05") <= c.tableGeneration("tbl_06") {
		t.Fatal("expected tbl_05 generation > tbl_06 generation")
	}
}
