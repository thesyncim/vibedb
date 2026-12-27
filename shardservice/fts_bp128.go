package shardservice

import (
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/query"
)

type ftsBP128TermInfo struct {
	hash uint64
	idf  float64
	tf   uint32
}

const (
	ftsBP128FNVOffset uint64 = 14695981039346656037
	ftsBP128FNVPrime  uint64 = 1099511628211
)

// isBP128SimpleASCII reports whether s contains only ASCII bytes so
// pgfts.ConfigSimple and tin.AnalyzerDefault produce identical tokens,
// document lengths, and term frequencies.
func isBP128SimpleASCII(s string) bool {
	for i := range len(s) {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func ftsIsASCIIWordByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func ftsFoldASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func ftsIsTINQLWS(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', '\v', '\f':
		return true
	}
	return false
}

func ftsIsReservedTINQLKeyword(w string) bool {
	switch w {
	case "OR", "AND", "NOT", "THEN", "NEAR", "WITHIN",
		"IN", "TO", "ENCLOSES", "ENCLOSED", "OVERLAPPING",
		"BEFORE", "AFTER", "OF", "LEAST", "FIRST", "LAST",
		"MIDDLE", "WORDS", "BY", "AT", "MATCHES":
		return true
	}
	return false
}

// ftsTranslateTINQLToPGFTS accepts a single ASCII term or a flat sequence
// joined by AND (including whitespace) or OR. Mixed operators, duplicate
// terms and other TINQL constructs must fall back to the full scorer.
func ftsTranslateTINQLToPGFTS(dst *pgfts.TSQuery, raw string, termBuf *[]ftsBP128TermInfo, gs *tin.GlobalStats) bool {
	dst.Reset()
	dst.Config = pgfts.ConfigSimple
	terms := (*termBuf)[:0]
	reject := func() bool {
		dst.Reset()
		*termBuf = terms[:0]
		return false
	}

	var join, pending pgfts.QueryOp
	for i := 0; i < len(raw); {
		if ftsIsTINQLWS(raw[i]) {
			i++
			continue
		}
		start := i
		for i < len(raw) && !ftsIsTINQLWS(raw[i]) {
			if !ftsIsASCIIWordByte(raw[i]) {
				return reject()
			}
			i++
		}
		word := raw[start:i]
		if word == "AND" || word == "OR" {
			if dst.Root == pgfts.NoNode || pending != 0 {
				return reject()
			}
			pending = pgfts.OpAnd
			if word == "OR" {
				pending = pgfts.OpOr
			}
			continue
		}
		if ftsIsReservedTINQLKeyword(word) {
			return reject()
		}
		if dst.Root != pgfts.NoNode {
			if pending == 0 {
				pending = pgfts.OpAnd
			}
			if join != 0 && join != pending {
				return reject()
			}
			join, pending = pending, 0
		}

		offset := uint32(len(dst.Arena))
		h := ftsBP128FNVOffset
		for j := range len(word) {
			b := ftsFoldASCII(word[j])
			dst.Arena = append(dst.Arena, b)
			h = (h ^ uint64(b)) * ftsBP128FNVPrime
		}
		for j := range terms {
			if terms[j].hash == h {
				return reject()
			}
		}
		var idf float64
		if gs != nil && gs.DocCount > 0 {
			idf = gs.IDF(h)
		}
		terms = append(terms, ftsBP128TermInfo{hash: h, idf: idf})
		node := int32(len(dst.Nodes))
		dst.Nodes = append(dst.Nodes, pgfts.QueryNode{
			Op: pgfts.OpLexeme, Left: pgfts.NoNode, Right: pgfts.NoNode,
			LexOff: offset, LexLen: uint32(len(word)),
			RawOff: offset, RawLen: uint32(len(word)),
		})
		if dst.Root == pgfts.NoNode {
			dst.Root = node
		} else {
			dst.Nodes = append(dst.Nodes, pgfts.QueryNode{Op: join, Left: dst.Root, Right: node})
			dst.Root = int32(len(dst.Nodes) - 1)
		}
	}
	if dst.Root == pgfts.NoNode || pending != 0 {
		return reject()
	}
	// Sort terms by hash ascending so exact float64 summation order matches tin.
	for a := 1; a < len(terms); a++ {
		v := terms[a]
		b := a - 1
		for b >= 0 && terms[b].hash > v.hash {
			terms[b+1] = terms[b]
			b--
		}
		terms[b+1] = v
	}
	*termBuf = terms
	return true
}

// ftsScoreASCIIExactFloat64 computes exact float64 Okapi BM25 for an ASCII doc
// against a sorted slice of pure query terms with zero allocations.
func ftsScoreASCIIExactFloat64(text string, terms []ftsBP128TermInfo, avgDocLen float64) float64 {
	if avgDocLen <= 0 || len(terms) == 0 {
		return 0
	}
	for k := range terms {
		terms[k].tf = 0
	}
	var dl uint32
	n := len(text)
	for i := 0; i < n; {
		for i < n && !ftsIsASCIIWordByte(text[i]) {
			i++
		}
		if i >= n {
			break
		}
		h := ftsBP128FNVOffset
		for i < n && ftsIsASCIIWordByte(text[i]) {
			h = (h ^ uint64(ftsFoldASCII(text[i]))) * ftsBP128FNVPrime
			i++
		}
		dl++
		lo, hi := 0, len(terms)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if terms[mid].hash < h {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < len(terms) && terms[lo].hash == h {
			terms[lo].tf++
		}
	}
	if dl == 0 {
		return 0
	}
	dlf := float64(dl)
	var sum float64
	for k := range terms {
		if terms[k].tf > 0 {
			sum += ftsBM25One(terms[k].idf, avgDocLen, 1.0, float64(terms[k].tf), dlf)
		}
	}
	return sum
}

// tryScoreTopKWithBP128 uses entry.bp128's Block-Max WAND index to prune
// candidate documents to the top searchK hits and computes bit-exact float64
// BM25 scores only for the winning rows. Returns handled=false on any
// ineligible query, non-ASCII corpus, or tie/filter uncertainty so the caller
// falls back cleanly to tin.SearchShardWithGlobalStats.
func (c *shardConn) tryScoreTopKWithBP128(
	entry *ftsCacheEntry,
	rawQuery string,
	searchK int,
	wantK int,
	rowDocIDs []tin.DocID,
	textCells []query.Cell,
	gs *tin.GlobalStats,
	scores []float64,
) (order []int, allMatched bool, handled bool) {
	if entry == nil || entry.bp128 == nil || entry.ix == nil || entry.ix.Analyzer() != tin.AnalyzerDefault {
		return nil, false, false
	}
	if gs == nil || gs.DocCount == 0 || gs.AvgDocLen <= 0 {
		return nil, false, false
	}
	if !ftsTranslateTINQLToPGFTS(&c.fts.bp128Query, rawQuery, &c.fts.bp128Terms, gs) {
		return nil, false, false
	}
	if !entry.bp128.ShardStatsInto(&c.fts.bp128Query, &c.fts.bp128Stats) {
		return nil, false, false
	}
	nTerms := len(c.fts.bp128Stats.Terms)
	if cap(c.fts.bp128DFs) < nTerms {
		c.fts.bp128DFs = make([]uint64, nTerms)
	} else {
		c.fts.bp128DFs = c.fts.bp128DFs[:nTerms]
	}
	for i, term := range c.fts.bp128Stats.Terms {
		h := ftsBP128FNVOffset
		for _, b := range term {
			h = (h ^ uint64(b)) * ftsBP128FNVPrime
		}
		if df := gs.DF(h); df > 0 {
			c.fts.bp128DFs[i] = uint64(df)
		} else {
			c.fts.bp128DFs[i] = 0
		}
	}
	gp := pgfts.BP128GlobalParams{
		TotalDocs: gs.DocCount,
		AvgDocLen: gs.AvgDocLen,
		Terms:     c.fts.bp128Stats.Terms,
		TermDFs:   c.fts.bp128DFs,
	}
	hits, ok, err := entry.bp128.SearchBM25GlobalInto(&c.fts.bp128Query, searchK, &gp, c.fts.bp128Hits[:0], &c.fts.bp128Scratch)
	c.fts.bp128Hits = hits
	if err != nil || !ok {
		return nil, false, false
	}
	if len(hits) == 0 {
		return nil, true, true
	}

	// Score only the winning candidate rows present in resp.Rows with exact float64 BM25.
	order = c.fts.order[:0]
	if len(hits) <= 16 {
		for i, docID := range rowDocIDs {
			if docID == ftsNoDocID {
				continue
			}
			for _, hit := range hits {
				if tin.DocID(hit.DocID) == docID {
					if s, okText := textCells[i].Text(); okText {
						scores[i] = ftsScoreASCIIExactFloat64(s, c.fts.bp128Terms, gs.AvgDocLen)
						order = append(order, i)
					}
					break
				}
			}
		}
	} else {
		table, gen := c.fts.resetDocScores(len(hits))
		for _, hit := range hits {
			doc := tin.DocID(hit.DocID)
			slot := ftsDocScoreSlot(table, gen, doc)
			slot.doc, slot.gen = doc, gen
		}
		for i, docID := range rowDocIDs {
			if docID == ftsNoDocID || ftsDocScoreSlot(table, gen, docID).gen != gen {
				continue
			}
			if text, ok := textCells[i].Text(); ok {
				scores[i] = ftsScoreASCIIExactFloat64(text, c.fts.bp128Terms, gs.AvgDocLen)
				order = append(order, i)
			}
		}
	}

	if len(hits) < searchK {
		// Every matching document in the shard was visited and scored exactly.
		c.fts.order = order
		return nil, true, true
	}

	// Guard against float32 rounding around the searchK-th cutoff so no unvisited
	// document could tie or beat the exact float64 wantK-th result.
	cutoffGuard := float64(hits[searchK-1].Score)*(1.0+1e-5) + 1e-6
	strict := 0
	for _, rowIdx := range order {
		if scores[rowIdx] > cutoffGuard {
			order[strict] = rowIdx
			strict++
		}
	}
	order = order[:strict]
	c.fts.order = order
	if len(order) < wantK {
		clear(scores)
		return nil, false, false
	}
	sortFTSDescending(order, scores)
	return order[:wantK], false, true
}
