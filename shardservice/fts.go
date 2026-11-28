package shardservice

import (
	"errors"
	"math"
	"sort"
	"strconv"

	"github.com/thesyncim/vibedb/internal/tin"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	ftsBM25K1 = 1.2
	ftsBM25B  = 0.75
	// idf(1, 1) = ln(1 + (1 - 1 + 0.5) / (1 + 0.5)) = ln(4/3).
	ftsOneDocIDF = 0.2876820724517809 // math.Log(4.0 / 3.0)
)

// executeFTSStats collects exact shard-local BM25 corpus statistics
// (tin.ShardStats) for (Table, Path, Query) over the shard's snapshot and
// returns the compact binary wire encoding in resp.FTSStats.Stats.
func (c *shardConn) executeFTSStats(req *ShardRequest) *ShardResponse {
	if req.ExecutionMode != ExecutionReadOnly || req.SQL != "" || len(req.Params) != 0 ||
		!req.FTSStats.present() || !req.FTSStats.canonical() {
		return NewErrorResponse(ErrorMalformedRequest, "shardservice: invalid FTS stats request")
	}
	ptr, err := vibejson.CompilePointer(req.FTSStats.Path)
	if err != nil {
		return NewErrorResponse(ErrorMalformedRequest, "shardservice: invalid FTS JSON pointer: "+err.Error())
	}
	ctx, cancel := c.server.requestContext(req)
	defer cancel()

	ix := tin.NewIndex()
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
			return classifyError(err)
		}
		next, complete, scanErr := c.sess.ScanDocumentsAfter(
			ctx, req.FTSStats.Table, after, scanPageRows, scanPageBytes,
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
				ix.AddBytes(docID, byteview.Bytes(text))
				docID++
				return nil
			},
		)
		if scanErr != nil {
			if errors.Is(scanErr, sqldriver.ErrDocumentScanPageTooSmall) {
				return NewErrorResponse(ErrorResourceLimit, scanErr.Error())
			}
			return classifyError(scanErr)
		}
		if complete {
			break
		}
		after = next
	}

	q, err := ix.ParseTINQL(req.FTSStats.Query)
	if err != nil {
		return classifyError(err)
	}

	var ss tin.ShardStats
	if ftsIsPureTermQuery(q) {
		var termBuf [16]uint64
		terms := ftsExtractSortedUniqueTerms(q, termBuf[:0])
		tin.CollectShardStats(req.FTSStats.ShardID, ix, terms, &ss)
	} else {
		ftsCollectPreorderShardStats(req.FTSStats.ShardID, ix, q, &ss)
	}

	encoded := ss.AppendEncode(nil)
	return RowsResponse(
		[]Column{{Name: "__fts_stats", TypeOID: pgOIDJSON}},
		[][]Cell{{{Bytes: encoded}}},
	)
}

// applyFTSGlobalScore scores resp.Rows under the exact cluster-wide
// tin.GlobalStats carried by req.FTSGlobalScore, populates ScoreCols,
// optionally sorts and prunes to TopK, and optionally strips the hidden TextCol.
func (c *shardConn) applyFTSGlobalScore(req *ShardRequest, resp *ShardResponse) *ShardResponse {
	cfg := &req.FTSGlobalScore
	numCols := len(resp.Columns)
	if int(cfg.TextCol) >= numCols {
		return NewErrorResponse(ErrorMalformedRequest, "shardservice: FTS text column out of range")
	}
	for _, sc := range cfg.ScoreCols {
		if int(sc) >= numCols {
			return NewErrorResponse(ErrorMalformedRequest, "shardservice: FTS score column out of range")
		}
	}

	var gs tin.GlobalStats
	if err := gs.Decode(cfg.GlobalStats); err != nil {
		return NewErrorResponse(ErrorMalformedRequest, "shardservice: invalid FTS GlobalStats: "+err.Error())
	}

	if len(resp.Rows) == 0 {
		if cfg.StripTextCol {
			resp.Columns = removeColumnAt(resp.Columns, int(cfg.TextCol))
		}
		return resp
	}

	// Extract unescaped text for every matching row and build a local tin.Index
	// over the matching rows only (O(matched), never O(corpus)).
	texts := make([]string, len(resp.Rows))
	hasText := make([]bool, len(resp.Rows))
	ix := tin.NewIndex()
	textCol := int(cfg.TextCol)
	for i, row := range resp.Rows {
		if textCol >= len(row) || row[textCol].Null {
			continue
		}
		val, err := vibejson.Parse(row[textCol].Bytes)
		if err != nil {
			continue
		}
		if s, ok := val.Text(); ok {
			texts[i] = s
			hasText[i] = true
			ix.AddBytes(tin.DocID(i), byteview.Bytes(s))
		}
	}

	q, err := ix.ParseTINQL(cfg.Query)
	if err != nil {
		return classifyError(err)
	}

	scores := make([]float64, len(resp.Rows))
	if gs.DocCount > 0 {
		scoredFast := false
		if ftsIsPureTermQuery(q) {
			if scored, ok := tin.SearchShardWithGlobalStats(ix, q, len(resp.Rows), &gs, nil); ok {
				for _, hit := range scored {
					if int(hit.Doc) < len(scores) {
						scores[hit.Doc] = hit.Score
					}
				}
				scoredFast = true
			}
		}
		if !scoredFast {
			for i := range resp.Rows {
				if hasText[i] {
					scores[i] = ftsScoreDocWithGlobalStats(byteview.Bytes(texts[i]), q, &gs)
				}
			}
		}
	}

	// Format exact global BM25 scores into every SCORE() output column.
	var numArena []byte
	if len(cfg.ScoreCols) > 0 {
		numArena = make([]byte, 0, len(resp.Rows)*24)
		for i := range resp.Rows {
			sc := scores[i]
			if math.IsNaN(sc) || math.IsInf(sc, 0) {
				sc = 0
			}
			start := len(numArena)
			numArena = strconv.AppendFloat(numArena, sc, 'f', -1, 64)
			formatted := numArena[start:len(numArena):len(numArena)]
			for _, col := range cfg.ScoreCols {
				resp.Rows[i][col] = Cell{Bytes: formatted}
			}
		}
	}

	// Optionally sort by global score and prune to shard-local TopK.
	if cfg.OrderByScore {
		n := len(resp.Rows)
		order := make([]int, n)
		for i := range order {
			order[i] = i
		}
		if cfg.ScoreAsc {
			sort.SliceStable(order, func(a, b int) bool {
				return scores[order[a]] < scores[order[b]]
			})
		} else {
			sort.SliceStable(order, func(a, b int) bool {
				return scores[order[a]] > scores[order[b]]
			})
		}
		keep := n
		if cfg.TopK > 0 && uint64(keep) > uint64(cfg.TopK) {
			keep = int(cfg.TopK)
		}
		sorted := make([][]Cell, keep)
		for i := 0; i < keep; i++ {
			sorted[i] = resp.Rows[order[i]]
		}
		resp.Rows = sorted
	}

	if cfg.StripTextCol {
		resp.Columns = removeColumnAt(resp.Columns, textCol)
		for i := range resp.Rows {
			resp.Rows[i] = removeCellAt(resp.Rows[i], textCol)
		}
	}
	return resp
}

func removeColumnAt(cols []Column, idx int) []Column {
	out := make([]Column, 0, len(cols)-1)
	out = append(out, cols[:idx]...)
	out = append(out, cols[idx+1:]...)
	return out
}

func removeCellAt(row []Cell, idx int) []Cell {
	out := make([]Cell, 0, len(row)-1)
	out = append(out, row[:idx]...)
	out = append(out, row[idx+1:]...)
	return out
}

// ftsIsPureTermQuery reports whether q is directly supported by
// tin.SearchShardWithGlobalStats (OpTerm, all-term OpAnd, or all-term OpOr).
func ftsIsPureTermQuery(q tin.Query) bool {
	switch q.Op {
	case tin.OpTerm:
		return true
	case tin.OpAnd, tin.OpOr:
		if len(q.Kids) == 0 {
			return false
		}
		for _, k := range q.Kids {
			if k.Op != tin.OpTerm {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func ftsExtractSortedUniqueTerms(q tin.Query, dst []uint64) []uint64 {
	dst = dst[:0]
	switch q.Op {
	case tin.OpTerm:
		return append(dst, q.Term)
	case tin.OpAnd, tin.OpOr:
		for _, k := range q.Kids {
			dst = append(dst, k.Term)
		}
		for i := 1; i < len(dst); i++ {
			v := dst[i]
			j := i - 1
			for j >= 0 && dst[j] > v {
				dst[j+1] = dst[j]
				j--
			}
			dst[j+1] = v
		}
		w := 0
		for i := range dst {
			if w == 0 || dst[i] != dst[w-1] {
				dst[w] = dst[i]
				w++
			}
		}
		return dst[:w]
	default:
		return dst
	}
}

// ftsCollectPreorderShardStats collects shard-local DocCount, TotalDocLen, and
// per-IDF-bearing-node DF in preorder (mirroring tin.RefreshScoreStats /
// tin.ScoreSingleBytes) keyed by strictly increasing preorder ordinal 0, 1, ...
func ftsCollectPreorderShardStats(shardID uint32, ix *tin.Index, q tin.Query, dst *tin.ShardStats) {
	tin.CollectShardStats(shardID, ix, nil, dst)
	var (
		matchBuf []tin.DocID
		termSS   tin.ShardStats
		termOne  [1]uint64
		ordinal  uint64
		walk     func(node tin.Query)
	)
	walk = func(node tin.Query) {
		switch node.Op {
		case tin.OpTerm:
			termOne[0] = node.Term
			tin.CollectShardStats(shardID, ix, termOne[:], &termSS)
			var df uint64
			if len(termSS.TermDFs) > 0 {
				df = termSS.TermDFs[0].DF
			}
			dst.TermDFs = append(dst.TermDFs, tin.TermDF{Term: ordinal, DF: df})
			ordinal++
		case tin.OpPhrase,
			tin.OpThen, tin.OpNear, tin.OpWithin,
			tin.OpEncloses, tin.OpEnclosedBy, tin.OpOverlapping, tin.OpBefore, tin.OpAfter,
			tin.OpFilter:
			matchBuf = ix.Match(node, matchBuf[:0])
			dst.TermDFs = append(dst.TermDFs, tin.TermDF{Term: ordinal, DF: uint64(len(matchBuf))})
			ordinal++
		case tin.OpAnd, tin.OpOr, tin.OpAndNot, tin.OpAtLeast:
			for _, k := range node.Kids {
				walk(k)
			}
		}
	}
	walk(q)
}

func ftsBoostOf(q tin.Query) float64 {
	if q.Boost == 0 {
		return 1
	}
	return float64(q.Boost)
}

func ftsBM25One(idf, avg, boost, tf, dl float64) float64 {
	if avg == 0 {
		return 0
	}
	norm := (1 - ftsBM25B) + float64(ftsBM25B*(dl/avg))
	den := tf + float64(ftsBM25K1*norm)
	return boost * idf * tf * (ftsBM25K1 + 1) / den
}

// ftsRecoverOneDocTF recovers the exact integer term/span frequency tf from a
// 1-document tin.Index score where N=1, df=1, avg=dl (so norm=1 and
// idf=ln(4/3)).
func ftsRecoverOneDocTF(oneDocScore, boost float64) float64 {
	denom := boost * ftsOneDocIDF * (ftsBM25K1 + 1)
	if denom == 0 {
		return 0
	}
	r := oneDocScore / denom
	if r <= 0 || r >= 1 {
		return 0
	}
	return math.Round((r * ftsBM25K1) / (1 - r))
}

// ftsScoreDocWithGlobalStats computes exact global BM25 for arbitrary TINQL
// queries (including OpPhrase, OpNear, OpThen, OpAndNot, OpAtLeast, nested
// boolean combinations) by evaluating each IDF-bearing node on a 1-doc
// tin.Index to obtain exact span frequency tf and document length dl, then
// applying exact cluster-wide GlobalStats IDF & AvgDocLen.
func ftsScoreDocWithGlobalStats(text []byte, q tin.Query, gs *tin.GlobalStats) float64 {
	if gs == nil || gs.DocCount == 0 || gs.AvgDocLen == 0 {
		return 0
	}
	ix1 := tin.NewIndex()
	ix1.AddBytes(1, text)
	var ss tin.ShardStats
	tin.CollectShardStats(0, ix1, nil, &ss)
	dl := float64(ss.TotalDocLen)

	var (
		scoreBuf []tin.Scored
		ordinal  uint64
		eval     func(node tin.Query) (float64, bool)
	)
	eval = func(node tin.Query) (float64, bool) {
		switch node.Op {
		case tin.OpTerm, tin.OpPhrase,
			tin.OpThen, tin.OpNear, tin.OpWithin,
			tin.OpEncloses, tin.OpEnclosedBy, tin.OpOverlapping, tin.OpBefore, tin.OpAfter,
			tin.OpFilter:
			nodeIDF := gs.IDF(ordinal)
			ordinal++
			scoreBuf = ix1.Score(node, 1, scoreBuf[:0])
			if len(scoreBuf) == 0 {
				return 0, false
			}
			boost := ftsBoostOf(node)
			tf := ftsRecoverOneDocTF(scoreBuf[0].Score, boost)
			if tf <= 0 {
				return 0, false
			}
			return ftsBM25One(nodeIDF, gs.AvgDocLen, boost, tf, dl), true
		case tin.OpAnd:
			if len(node.Kids) == 0 {
				return 0, false
			}
			var sum float64
			matched := true
			for _, k := range node.Kids {
				s, ok := eval(k)
				if !ok {
					matched = false
					continue
				}
				sum += s
			}
			if !matched {
				return 0, false
			}
			return sum * ftsBoostOf(node), true
		case tin.OpOr:
			var sum float64
			matched := false
			for _, k := range node.Kids {
				s, ok := eval(k)
				if ok {
					matched = true
					sum += s
				}
			}
			if !matched {
				return 0, false
			}
			return sum * ftsBoostOf(node), true
		case tin.OpAndNot:
			if len(node.Kids) == 0 {
				return 0, false
			}
			s, ok := eval(node.Kids[0])
			for _, k := range node.Kids[1:] {
				_, banned := eval(k)
				if banned {
					ok = false
				}
			}
			if !ok {
				return 0, false
			}
			return s * ftsBoostOf(node), true
		case tin.OpAll:
			return ftsBoostOf(node), true
		case tin.OpAtLeast:
			var sum float64
			matched := 0
			for _, k := range node.Kids {
				s, ok := eval(k)
				if ok {
					matched++
					sum += s
				}
			}
			if matched < node.Threshold {
				return 0, false
			}
			return sum * ftsBoostOf(node), true
		default:
			for _, k := range node.Kids {
				eval(k)
			}
			return 0, false
		}
	}
	sc, _ := eval(q)
	return sc
}
