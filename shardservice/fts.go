package shardservice

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibetin/pgfts"
	"github.com/thesyncim/vibetin/tin"
)

const ftsNoDocID = tin.DocID(math.MaxUint64)

// ftsConnScratch holds per-connection reusable buffers for FTS Phase-1 stats
// and Phase-2 global scoring. Each shardConn is single-goroutine, so no locks
// are needed.
type ftsConnScratch struct {
	ss           tin.ShardStats
	gs           tin.GlobalStats
	encBuf       []byte
	scoredBuf    []tin.Scored
	rowDocIDs    []tin.DocID
	scores       []float64
	order        []int
	keptBuf      []float64
	spelledBuf   []byte
	cellsBuf     []query.Cell
	colsBuf      []Column
	docScores    []ftsDocScoreEntry
	docScoreGen  uint32
	bp128Query   pgfts.TSQuery
	bp128Scratch pgfts.BP128Scratch
	bp128Stats   pgfts.BP128ShardStats
	bp128Hits    []pgfts.BM25Hit
	bp128DFs     []uint64
	bp128Terms   []ftsBP128TermInfo
	statsCols    [1]Column
	statsCell    [1]Cell
	statsRow     [1][]Cell
	statsResp    ShardResponse
}

// buildFTSCacheEntry performs one paginated document scan over table, indexes
// all non-null text values at ptr into a sealed tin.Index, and builds a bounded
// text->DocID map for Phase-2 global scoring.
func (c *shardConn) buildFTSCacheEntry(
	ctx context.Context,
	table string,
	ptr vibejson.CompiledPointer,
) (*ftsCacheEntry, *ShardResponse) {
	ix := tin.NewIndex()
	bp128Builder := pgfts.NewBP128Builder(pgfts.ConfigSimple)
	textToDoc := bytemap.NewTable[tin.DocID](0)
	textBytes := 0
	var indexedBytes int64

	var (
		after []byte
		docID tin.DocID
	)
	const (
		scanPageRows  = 4096
		scanPageBytes = 64 << 20
	)
	for {
		if err := ctx.Err(); err != nil {
			return nil, classifyError(err)
		}
		next, complete, scanErr := c.sess.ScanDocumentsAfter(
			ctx, table, after, scanPageRows, scanPageBytes,
			func(_, document []byte) error {
				val, parseErr := vibejson.Parse(document)
				if parseErr != nil {
					return parseErr
				}
				cell, found, ptrErr := val.PointerCompiled(ptr)
				if ptrErr != nil {
					return ptrErr
				}
				if !found {
					return nil
				}
				text, ok := cell.Text()
				if !ok {
					return nil
				}
				data := byteview.Bytes(text)
				ix.AddBytes(docID, data)
				if bp128Builder != nil {
					if isBP128SimpleASCII(text) {
						bp128Builder.AddDocBytes(data)
					} else {
						bp128Builder = nil
					}
				}
				indexedBytes += int64(len(data))
				if textToDoc != nil && !textToDoc.Has(data) {
					if len(data) > ftsMaxCachedTextBytes-textBytes {
						textToDoc = nil
					} else {
						textToDoc.Put(data, docID)
						textBytes += len(data)
					}
				}
				docID++
				return nil
			},
		)
		if scanErr != nil {
			if errors.Is(scanErr, sqldriver.ErrDocumentScanPageTooSmall) {
				return nil, NewErrorResponse(ErrorResourceLimit, scanErr.Error())
			}
			return nil, classifyError(scanErr)
		}
		if complete {
			break
		}
		after = next
	}

	ix.Seal()
	var bp128 *pgfts.BP128Index
	if bp128Builder != nil && docID > 0 {
		bp128 = bp128Builder.Build()
	}
	if c.server != nil && c.server.ftsCache != nil {
		c.server.ftsCache.builds.Add(1)
	}
	approxBytes := int64(ftsEntryBaseApproxBytes) + indexedBytes + int64(docID)*24
	if bp128 != nil {
		approxBytes += int64(bp128.MarshalSize())
	}
	if textToDoc != nil {
		approxBytes += int64(textToDoc.ArenaBytes()) + int64(textToDoc.SlotCount())*25
	}
	return &ftsCacheEntry{
		ix:          ix,
		bp128:       bp128,
		textToDoc:   textToDoc,
		approxBytes: approxBytes,
	}, nil
}

// executeFTSStats collects exact shard-local BM25 corpus statistics
// (tin.ShardStats) for (Table, Path, Query) over the shard's snapshot and
// returns the compact binary wire encoding in resp.Records[0][0].Bytes.
//
// On warm reads, stats are served directly from the generation-invalidated
// cached tin.Index in O(query terms) with zero document scans. Concurrent cold
// queries for the same (table, path, generation) share a single index build.
func (c *shardConn) executeFTSStats(req *ShardRequest) *ShardResponse {
	if req.ExecutionMode != ExecutionReadOnly || req.SQL != "" || len(req.Params) != 0 ||
		!req.FTSStats.present() || !req.FTSStats.canonical() {
		return NewErrorResponse(ErrorMalformedRequest, "shardservice: invalid FTS stats request")
	}
	if err := c.server.baseCtx.Err(); err != nil {
		return classifyError(err)
	}

	key := ftsCacheKey{table: req.FTSStats.Table, path: req.FTSStats.Path}
	entry, _ := c.server.ftsCache.get(key)
	if entry == nil {
		ptr, err := vibejson.CompilePointer(req.FTSStats.Path)
		if err != nil {
			return NewErrorResponse(ErrorMalformedRequest, "shardservice: invalid FTS JSON pointer: "+err.Error())
		}
		ctx, cancel := c.server.requestContext(req)
		var errResp *ShardResponse
		entry, errResp = c.server.ftsCache.getOrBuild(
			ctx, key,
			func(buildCtx context.Context) (*ftsCacheEntry, *ShardResponse) {
				return c.buildFTSCacheEntry(buildCtx, req.FTSStats.Table, ptr)
			},
		)
		cancel()
		if errResp != nil {
			return errResp
		}
	}

	q, err := entry.ix.ParseTINQL(req.FTSStats.Query)
	if err != nil {
		return classifyError(err)
	}

	if ftsIsPureTermQuery(q) {
		var termBuf [16]uint64
		terms := ftsExtractSortedUniqueTerms(q, termBuf[:0])
		tin.CollectShardStats(req.FTSStats.ShardID, entry.ix, terms, &c.fts.ss)
	} else {
		ftsCollectPreorderShardStats(req.FTSStats.ShardID, entry.ix, q, &c.fts.ss)
	}

	c.fts.encBuf = c.fts.ss.AppendEncode(c.fts.encBuf[:0])
	c.fts.statsCols[0] = Column{Name: "__fts_stats", TypeOID: pgOIDJSON}
	c.fts.statsCell[0] = Cell{Bytes: c.fts.encBuf}
	c.fts.statsRow[0] = c.fts.statsCell[:]
	c.fts.statsResp = ShardResponse{
		Kind:    ResponseRecords,
		Columns: c.fts.statsCols[:],
		Records: c.fts.statsRow[:],
	}
	return &c.fts.statsResp
}

// applyFTSGlobalScore scores resp.Rows under the exact cluster-wide
// tin.GlobalStats carried by req.FTSGlobalScore, populates ScoreCols,
// optionally sorts and prunes to TopK, and optionally strips the hidden TextCol.
//
// On warm reads, pure-term queries execute Block-Max WAND directly against the
// shard's cached sealed tin.Index without rebuilding an index over resp.Rows.
func resolveFTSCol(col int32, numCols int) (int, bool) {
	idx := int(col)
	if idx < 0 {
		idx += numCols
	}
	return idx, idx >= 0 && idx < numCols
}

func (c *shardConn) applyFTSGlobalScore(req *ShardRequest, resp *ShardResponse) *ShardResponse {
	cfg := &req.FTSGlobalScore
	numCols := len(resp.Columns)
	textCol, ok := resolveFTSCol(cfg.TextCol, numCols)
	if !ok {
		return NewErrorResponse(ErrorMalformedRequest, "shardservice: FTS text column out of range")
	}
	for _, sc := range cfg.ScoreCols {
		if _, ok := resolveFTSCol(sc, numCols); !ok {
			return NewErrorResponse(ErrorMalformedRequest, "shardservice: FTS score column out of range")
		}
	}

	if err := c.fts.gs.Decode(cfg.GlobalStats); err != nil {
		return NewErrorResponse(ErrorMalformedRequest, "shardservice: invalid FTS GlobalStats: "+err.Error())
	}

	n := resp.Rows.Len()
	if n == 0 {
		if cfg.StripTextCol {
			c.fts.colsBuf = removeColumnAtInto(c.fts.colsBuf, resp.Columns, textCol)
			resp.Columns = c.fts.colsBuf
		}
		return resp
	}

	if cap(c.fts.scores) < n {
		c.fts.scores = make([]float64, n)
	} else {
		c.fts.scores = c.fts.scores[:n]
		clear(c.fts.scores)
	}
	scores := c.fts.scores
	if c.fts.gs.DocCount > 0 {
		order, err := c.scoreFTSRows(req, resp, scores)
		if err != nil {
			return classifyError(err)
		}
		if order != nil {
			return c.finishFTSOrdered(resp, cfg, scores, order)
		}
	}
	if !cfg.OrderByScore {
		return c.finishFTSRows(resp, cfg, scores)
	}
	if cap(c.fts.order) < n {
		c.fts.order = make([]int, n)
	}
	order := c.fts.order[:n]
	c.fts.order = order
	for i := range order {
		order[i] = i
	}
	if cfg.ScoreAsc {
		slices.SortStableFunc(order, func(a, b int) int {
			return compareFTSScores(scores[a], scores[b])
		})
	} else {
		sortFTSDescending(order, scores)
	}
	if cfg.TopK > 0 && uint64(n) > uint64(cfg.TopK) {
		order = order[:cfg.TopK]
	}
	return c.finishFTSOrdered(resp, cfg, scores, order)
}

func compareFTSScores(a, b float64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func sortFTSDescending(order []int, scores []float64) {
	slices.SortStableFunc(order, func(a, b int) int {
		return compareFTSScores(scores[b], scores[a])
	})
}

// scoreFTSRows fills scores in row order. A non-nil order means the search
// already proved the descending top K and only those rows need scores.
func (c *shardConn) scoreFTSRows(req *ShardRequest, resp *ShardResponse, scores []float64) ([]int, error) {
	cfg := &req.FTSGlobalScore
	wantK := 0
	if cfg.OrderByScore && !cfg.ScoreAsc && cfg.TopK > 0 && uint64(len(scores)) > uint64(cfg.TopK) {
		wantK = int(cfg.TopK)
	}
	textCol, _ := resolveFTSCol(cfg.TextCol, len(resp.Columns))
	cells := resp.Rows.Column(textCol)
	entry := c.server.ftsCache.matchSQL(req.SQL, resp.Columns[textCol].Name)
	if entry != nil && entry.textToDoc != nil {
		q, err := entry.ix.ParseTINQL(cfg.Query)
		if err != nil {
			return nil, err
		}
		if ftsIsPureTermQuery(q) && c.fts.lookupRowDocIDs(entry, cells) {
			if order, ok := c.scoreCachedFTS(entry, cfg.Query, q, cells, scores, wantK); ok {
				return order, nil
			}
		}
	}
	// A miss, newly written text or a non-term query needs a local index.
	return c.fts.scoreLocalFTS(cfg.Query, cells, scores, wantK)
}

func (s *ftsConnScratch) lookupRowDocIDs(entry *ftsCacheEntry, cells []query.Cell) bool {
	if cap(s.rowDocIDs) < len(cells) {
		s.rowDocIDs = make([]tin.DocID, len(cells))
	}
	s.rowDocIDs = s.rowDocIDs[:len(cells)]
	for i, cell := range cells {
		text, ok := cell.Text()
		if !ok {
			s.rowDocIDs[i] = ftsNoDocID
			continue
		}
		id, found := entry.textToDoc.Get(byteview.Bytes(text))
		if !found {
			return false
		}
		s.rowDocIDs[i] = id
	}
	return true
}

func (c *shardConn) scoreCachedFTS(entry *ftsCacheEntry, raw string, q tin.Query, cells []query.Cell, scores []float64, wantK int) ([]int, bool) {
	s := &c.fts
	if wantK > 0 {
		// Fetch one extra hit to prove no unseen document can tie the Kth
		// row. wantK is strictly smaller than the number of rows.
		searchK := wantK + 1
		if order, _, handled := c.tryScoreTopKWithBP128(
			entry, raw, searchK, wantK, s.rowDocIDs, cells, &s.gs, scores,
		); handled {
			return order, true
		}
		if s.scoreCachedHits(entry.ix, q, searchK, scores) {
			if len(s.scoredBuf) < searchK {
				return nil, true
			}
			cutoff := s.scoredBuf[searchK-1].Score
			order := s.order[:0]
			for i, score := range scores {
				if score > cutoff {
					order = append(order, i)
				}
			}
			s.order = order
			if len(order) >= wantK {
				sortFTSDescending(order, scores)
				return order[:wantK], true
			}
			clear(scores)
		}
	}
	return nil, s.scoreCachedHits(entry.ix, q, entry.ix.Docs(), scores)
}

func (s *ftsConnScratch) scoreCachedHits(ix *tin.Index, q tin.Query, k int, scores []float64) bool {
	hits, ok := tin.SearchShardWithGlobalStats(ix, q, k, &s.gs, s.scoredBuf[:0])
	if ok {
		s.scoredBuf = hits
		s.populateScoresFromHits(hits, s.rowDocIDs, scores)
	}
	return ok
}

func (s *ftsConnScratch) scoreLocalFTS(raw string, cells []query.Cell, scores []float64, wantK int) ([]int, error) {
	ix := tin.NewIndex()
	for i, cell := range cells {
		if text, ok := cell.Text(); ok {
			ix.AddBytes(tin.DocID(i), byteview.Bytes(text))
		}
	}
	q, err := ix.ParseTINQL(raw)
	if err != nil {
		return nil, err
	}
	if ftsIsPureTermQuery(q) {
		searchK := len(scores)
		if wantK > 0 {
			searchK = wantK
		}
		if hits, ok := tin.SearchShardWithGlobalStats(ix, q, searchK, &s.gs, s.scoredBuf[:0]); ok {
			s.scoredBuf = hits
			if wantK > 0 && len(hits) == wantK {
				order := s.order[:0]
				for _, hit := range hits {
					scores[hit.Doc] = hit.Score
					order = append(order, int(hit.Doc))
				}
				s.order = order
				return order, nil
			}
			for _, hit := range hits {
				if int(hit.Doc) < len(scores) {
					scores[hit.Doc] = hit.Score
				}
			}
			return nil, nil
		}
	}
	for i, cell := range cells {
		if text, ok := cell.Text(); ok {
			scores[i] = ftsScoreDocWithGlobalStats(byteview.Bytes(text), q, &s.gs)
		}
	}
	return nil, nil
}

// finishFTSOrdered keeps the rows of order, in that order.
func (c *shardConn) finishFTSOrdered(
	resp *ShardResponse,
	cfg *FTSGlobalScoreRequest,
	scores []float64,
	order []int,
) *ShardResponse {
	resp.Rows = resp.Rows.Select(order)
	if cap(c.fts.keptBuf) < len(order) {
		c.fts.keptBuf = make([]float64, len(order))
	} else {
		c.fts.keptBuf = c.fts.keptBuf[:len(order)]
	}
	kept := c.fts.keptBuf
	for i, row := range order {
		kept[i] = scores[row]
	}
	return c.finishFTSRows(resp, cfg, kept)
}

// finishFTSRows fills the score columns, one score per row, and drops the text
// column when the caller does not want it.
func (c *shardConn) finishFTSRows(resp *ShardResponse, cfg *FTSGlobalScoreRequest, scores []float64) *ShardResponse {
	if len(cfg.ScoreCols) != 0 && len(scores) != 0 {
		needBytes := len(scores) * 24
		if cap(c.fts.spelledBuf) < needBytes {
			c.fts.spelledBuf = make([]byte, 0, needBytes)
		} else {
			c.fts.spelledBuf = c.fts.spelledBuf[:0]
		}
		spelled := c.fts.spelledBuf
		if cap(c.fts.cellsBuf) < len(scores) {
			c.fts.cellsBuf = make([]query.Cell, len(scores))
		} else {
			c.fts.cellsBuf = c.fts.cellsBuf[:len(scores)]
		}
		cells := c.fts.cellsBuf
		for i, score := range scores {
			if math.IsNaN(score) || math.IsInf(score, 0) {
				score = 0
			}
			if n := int64(score); math.Abs(score) < 1<<53 && float64(n) == score {
				cells[i] = query.Int64Cell(n)
				continue
			}
			start := len(spelled)
			spelled = strconv.AppendFloat(spelled, score, 'f', -1, 64)
			cells[i] = query.FloatSpellingCell(score, spelled[start:len(spelled):len(spelled)])
		}
		c.fts.spelledBuf = spelled
		for _, col := range cfg.ScoreCols {
			if idx, ok := resolveFTSCol(col, len(resp.Columns)); ok {
				resp.Rows.SetColumn(idx, cells)
			}
		}
	}
	if cfg.StripTextCol {
		textCol, _ := resolveFTSCol(cfg.TextCol, len(resp.Columns))
		c.fts.colsBuf = removeColumnAtInto(c.fts.colsBuf, resp.Columns, textCol)
		resp.Columns = c.fts.colsBuf
		resp.Rows = resp.Rows.DropColumn(textCol)
	}
	return resp
}

func removeColumnAtInto(dst, cols []Column, idx int) []Column {
	need := len(cols) - 1
	if cap(dst) < need {
		dst = make([]Column, 0, need)
	} else {
		dst = dst[:0]
	}
	dst = append(dst, cols[:idx]...)
	dst = append(dst, cols[idx+1:]...)
	return dst
}
