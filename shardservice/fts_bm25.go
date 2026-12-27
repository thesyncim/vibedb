package shardservice

import (
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/tin"
)

const (
	ftsBM25K1 = 1.2
	ftsBM25B  = 0.75
	// idf(1, 1) = ln(1 + (1 - 1 + 0.5) / (1 + 0.5)) = ln(4/3).
	ftsOneDocIDF = 0.2876820724517809 // math.Log(4.0 / 3.0)
)

// ftsDocScoreEntry is a pointer-free open-addressed hash slot mapping tin.DocID
// to its BM25 score with a generation stamp for O(1) reset between queries.
type ftsDocScoreEntry struct {
	doc   tin.DocID
	score float64
	gen   uint32
}

// populateScoresFromHits maps tin.Scored hits from a cached index onto
// resp.Rows via rowDocIDs. Uses zero-alloc linear scan for small hit sets
// (typical Top-K) and a reusable pointer-free generation-stamped open-addressed
// hash table for larger sets.
func (s *ftsConnScratch) populateScoresFromHits(scored []tin.Scored, rowDocIDs []tin.DocID, scores []float64) {
	if len(scored) == 0 {
		return
	}
	if len(scored) <= 16 {
		for i, docID := range rowDocIDs {
			if docID == ftsNoDocID {
				continue
			}
			for _, hit := range scored {
				if hit.Doc == docID {
					scores[i] = hit.Score
					break
				}
			}
		}
		return
	}
	table, gen := s.resetDocScores(len(scored))
	for _, hit := range scored {
		slot := ftsDocScoreSlot(table, gen, hit.Doc)
		*slot = ftsDocScoreEntry{doc: hit.Doc, score: hit.Score, gen: gen}
	}
	for i, docID := range rowDocIDs {
		if docID == ftsNoDocID {
			continue
		}
		if slot := ftsDocScoreSlot(table, gen, docID); slot.gen == gen {
			scores[i] = slot.score
		}
	}
}

// Both scoring engines use the same power-of-two table with a maximum
// load factor of 50%. Advancing the generation makes every previous entry vacant.
func (s *ftsConnScratch) resetDocScores(n int) ([]ftsDocScoreEntry, uint32) {
	size := 1 << bits.Len(uint(2*n-1))
	if cap(s.docScores) < size {
		s.docScores = make([]ftsDocScoreEntry, size)
		s.docScoreGen = 0
	}
	s.docScoreGen++
	if s.docScoreGen == 0 {
		// A later query can reuse slots beyond the current table size.
		clear(s.docScores[:cap(s.docScores)])
		s.docScoreGen = 1
	}
	s.docScores = s.docScores[:size]
	return s.docScores, s.docScoreGen
}

// ftsDocScoreSlot finds doc or the first vacant slot in this generation.
func ftsDocScoreSlot(table []ftsDocScoreEntry, gen uint32, doc tin.DocID) *ftsDocScoreEntry {
	mask := uint64(len(table) - 1)
	i := (uint64(doc) * 0x9e3779b97f4a7c15) & mask
	for table[i].gen == gen && table[i].doc != doc {
		i = (i + 1) & mask
	}
	return &table[i]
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
		slices.Sort(dst)
		return slices.Compact(dst)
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
		case tin.OpAnd, tin.OpOr, tin.OpAtLeast:
			required := node.Threshold
			switch node.Op {
			case tin.OpAnd:
				required = max(1, len(node.Kids))
			case tin.OpOr:
				required = 1
			}
			// Visit every child even when the outcome is known. IDFs use
			// the same preorder ordinals assigned during stats collection.
			var sum float64
			matched := 0
			for _, k := range node.Kids {
				if s, ok := eval(k); ok {
					matched++
					sum += s
				}
			}
			if matched < required {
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
