package query

import (
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// FileBP128Bundle binds a generation-pinned durable.BP128TableIndex to a table
// snapshot for wait-free live BM25 top-K dispatch in query.RunInto. Any
// generation, router, row-count, or field-path mismatch fails closed to the
// existing tin execution path.
type FileBP128Bundle struct {
	Generation uint64
	DocCount   uint64
	FieldPath  string
	Router     *storeio.ResidentPrimaryRouter
	Table      *durable.BP128TableIndex
	BMW        *pgfts.BP128BMWIndex
}

func (b *FileBP128Bundle) matchesSnapshot(s *durable.Snapshot, fieldPath string) bool {
	if b == nil || s == nil || b.Table == nil || b.Table.Index() == nil {
		return false
	}
	return b.Router != nil &&
		b.Router == s.PrimaryRouter() &&
		b.Generation == s.Generation() &&
		b.DocCount == s.Len() &&
		b.FieldPath == fieldPath
}

var fileBP128Pool = memlife.NewPool(nil, (*fileBP128Scratch).resetForPool)

const (
	fileBP128MaxHits  = 16 << 10
	fileBP128MaxTerms = 256
)

func (sc *fileBP128Scratch) resetForPool() bool {
	// Bound cursor arrays by the number of input terms. Hits borrow table keys.
	if cap(sc.tsq.Nodes) > 2*fileBP128MaxTerms || cap(sc.tsq.Arena) > 64<<10 ||
		cap(sc.terms) > fileBP128MaxTerms || cap(sc.hits) > fileBP128MaxHits {
		return false
	}
	sc.tsq.Reset()
	sc.terms = sc.terms[:0]
	sc.hits = memlife.ResetSlice(sc.hits[:cap(sc.hits)], fileBP128MaxHits)
	sc.bmwHits = memlife.ReuseCap(sc.bmwHits, fileBP128MaxHits)
	sc.docBuf = memlife.ReuseBytes(sc.docBuf, 1<<20)
	return true
}

type fileBP128Term struct {
	hash uint64
}

type fileBP128Scratch struct {
	tsq          pgfts.TSQuery
	tableScratch durable.BP128TableScratch
	bmwScratch   pgfts.BP128BMWScratch
	bmwHits      []pgfts.BM25Hit
	hits         []durable.BP128TableHit
	docBuf       []byte
	terms        []fileBP128Term
}

// AttachFileBP128 registers (or replaces) a snapshot-pinned BP128TableIndex
// for live zero-decode BM25 top-K dispatch in RunInto. Returns false if the
// snapshot has no primary router, the generation/row count disagrees, or the
// index config is not pgfts.ConfigSimple.
func AttachFileBP128(snapshot *durable.Snapshot, idx *durable.BP128TableIndex) bool {
	if snapshot == nil || idx == nil || idx.Index() == nil {
		return false
	}
	router := snapshot.PrimaryRouter()
	if router == nil {
		return false
	}
	if idx.Generation() != snapshot.Generation() || uint64(idx.NumDocs()) != snapshot.Len() {
		return false
	}
	if idx.Index().Config() != pgfts.ConfigSimple {
		return false
	}
	bundle := &FileBP128Bundle{
		Generation: idx.Generation(),
		DocCount:   snapshot.Len(),
		FieldPath:  idx.FieldPath(),
		Router:     router,
		Table:      idx,
		BMW:        pgfts.BuildBP128BMW(idx.Index()),
	}
	snapshot.UpdateAttachedBP128(func(cur any) any {
		var old []*FileBP128Bundle
		if s, ok := cur.([]*FileBP128Bundle); ok {
			old = s
		}
		next := make([]*FileBP128Bundle, 0, len(old)+1)
		for _, item := range old {
			if item.Router == router && item.FieldPath == bundle.FieldPath {
				continue
			}
			next = append(next, item)
		}
		next = append(next, bundle)
		return next
	})
	return true
}

// DetachFileBP128 removes any registered FileBP128Bundle on snapshot's Table instance.
func DetachFileBP128(snapshot *durable.Snapshot) {
	if snapshot == nil {
		return
	}
	snapshot.SetAttachedBP128(nil)
}

func lookupFileBP128(s *durable.Snapshot, fieldPath string) *FileBP128Bundle {
	if s == nil {
		return nil
	}
	raw := s.AttachedBP128()
	if raw == nil {
		return nil
	}
	list, ok := raw.([]*FileBP128Bundle)
	if !ok {
		return nil
	}
	for _, b := range list {
		if b.matchesSnapshot(s, fieldPath) {
			return b
		}
	}
	return nil
}

const (
	fileBP128FNVOffset uint64 = 14695981039346656037
	fileBP128FNVPrime  uint64 = 1099511628211
)

func fileBP128IsWordByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func fileBP128IsWS(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', '\v', '\f':
		return true
	}
	return false
}

func fileBP128IsReservedKeyword(w string) bool {
	switch w {
	case "OR", "AND", "NOT", "THEN", "NEAR", "WITHIN",
		"IN", "TO", "ENCLOSES", "ENCLOSED", "OVERLAPPING",
		"BEFORE", "AFTER", "OF", "LEAST", "FIRST", "LAST",
		"MIDDLE", "WORDS", "BY", "AT", "MATCHES":
		return true
	}
	return false
}

// translateFileTINQLToPGFTS converts a pure ASCII alphanumeric boolean TINQL
// query (single term, explicit/implicit AND, or OR with AND binding tighter
// than OR) into dst with zero warm allocations. Declines phrases, prefixes,
// negation, wildcards, boosts, parens, duplicate terms, and non-ASCII text.
func translateFileTINQLToPGFTS(dst *pgfts.TSQuery, raw string, termsOut *[]fileBP128Term) bool {
	dst.Reset()
	dst.Config = pgfts.ConfigSimple
	terms := (*termsOut)[:0]
	n := len(raw)
	i := 0
	skipWS := func() {
		for i < n && fileBP128IsWS(raw[i]) {
			i++
		}
	}
	nextWord := func() (string, bool) {
		skipWS()
		if i >= n {
			return "", false
		}
		start := i
		for i < n && !fileBP128IsWS(raw[i]) {
			if !fileBP128IsWordByte(raw[i]) {
				return "", false
			}
			i++
		}
		return raw[start:i], true
	}

	var curRoot int32 = pgfts.NoNode
	hasAny := false
	for {
		var andRoot int32 = pgfts.NoNode
		expectTerm := true
		for {
			save := i
			w, ok := nextWord()
			if !ok {
				if i < n || expectTerm {
					dst.Reset()
					*termsOut = terms[:0]
					return false
				}
				break
			}
			if w == "OR" {
				if expectTerm {
					dst.Reset()
					*termsOut = terms[:0]
					return false
				}
				i = save
				break
			}
			if w == "AND" {
				if expectTerm {
					dst.Reset()
					*termsOut = terms[:0]
					return false
				}
				expectTerm = true
				continue
			}
			if fileBP128IsReservedKeyword(w) {
				dst.Reset()
				*termsOut = terms[:0]
				return false
			}
			lexOff := uint32(len(dst.Arena))
			h := fileBP128FNVOffset
			for k := range len(w) {
				lb := foldASCII(w[k])
				dst.Arena = append(dst.Arena, lb)
				h = (h ^ uint64(lb)) * fileBP128FNVPrime
			}
			for k := range terms {
				if terms[k].hash == h {
					dst.Reset()
					*termsOut = terms[:0]
					return false
				}
			}
			terms = append(terms, fileBP128Term{hash: h})
			nodeIdx := int32(len(dst.Nodes))
			dst.Nodes = append(dst.Nodes, pgfts.QueryNode{
				Op:     pgfts.OpLexeme,
				Left:   pgfts.NoNode,
				Right:  pgfts.NoNode,
				LexOff: lexOff,
				LexLen: uint32(len(w)),
				RawOff: lexOff,
				RawLen: uint32(len(w)),
			})
			if andRoot == pgfts.NoNode {
				andRoot = nodeIdx
			} else {
				parent := int32(len(dst.Nodes))
				dst.Nodes = append(dst.Nodes, pgfts.QueryNode{
					Op:    pgfts.OpAnd,
					Left:  andRoot,
					Right: nodeIdx,
				})
				andRoot = parent
			}
			expectTerm = false
			hasAny = true
		}

		if curRoot == pgfts.NoNode {
			curRoot = andRoot
		} else {
			parent := int32(len(dst.Nodes))
			dst.Nodes = append(dst.Nodes, pgfts.QueryNode{
				Op:    pgfts.OpOr,
				Left:  curRoot,
				Right: andRoot,
			})
			curRoot = parent
		}

		w, ok := nextWord()
		if !ok {
			if i < n {
				dst.Reset()
				*termsOut = terms[:0]
				return false
			}
			break
		}
		if w != "OR" {
			dst.Reset()
			*termsOut = terms[:0]
			return false
		}
	}
	if !hasAny || curRoot == pgfts.NoNode {
		dst.Reset()
		*termsOut = terms[:0]
		return false
	}
	dst.Root = curRoot
	*termsOut = terms
	return true
}

func (b *FileBP128Bundle) searchTopKInto(
	q *pgfts.TSQuery,
	need int,
	sc *fileBP128Scratch,
) (hits []durable.BP128TableHit, usedBMW bool, ok bool, err error) {
	if b.BMW != nil {
		raw, bmwOK, bmwErr := b.BMW.SearchTSQueryBMWInto(q, need, sc.bmwHits[:0], &sc.bmwScratch)
		sc.bmwHits = raw
		if bmwErr == nil && bmwOK {
			if cap(sc.hits) < len(raw) {
				sc.hits = make([]durable.BP128TableHit, len(raw))
			} else {
				sc.hits = sc.hits[:len(raw)]
			}
			valid := true
			for i, h := range raw {
				k := b.Table.Key(h.DocID)
				if len(k) == 0 {
					valid = false
					break
				}
				sc.hits[i] = durable.BP128TableHit{
					DocID: h.DocID,
					Key:   k,
					Score: h.Score,
				}
			}
			if valid {
				return sc.hits, true, true, nil
			}
		}
	}
	hits, ok, err = b.Table.SearchBP128TopKInto(q, need, sc.hits[:0], &sc.tableScratch)
	sc.hits = hits
	return hits, false, ok, err
}

// tryRunFileFTSBP128 serves eligible pure single-table SQL WHERE col ==> ?
// ORDER BY SCORE() DESC LIMIT K [OFFSET O] queries directly from a
// snapshot-pinned durable.BP128TableIndex (preferring Block-Max WAND over
// BP128BMWIndex when eligible). Any ineligible query, missing/stale bundle, or
// unsupported shape returns handled=false so tryRunFileTinTopK runs unchanged.
func (p *plan) tryRunFileFTSBP128(
	e *Exec,
	snapshot *durable.Snapshot,
	n normalizedFileOptions,
	stats ExecStats,
) (handled bool, err error) {
	if snapshot.AttachedBP128() == nil {
		return false, nil
	}
	spec := p.tinTopK
	if !spec.set || spec.forJoin || spec.hasResidual || !spec.desc {
		return false, nil
	}
	match := p.where.findMatchNode(spec.slot)
	if match == nil || match.col < 0 || match.col >= len(p.valuePaths) {
		return false, nil
	}
	fieldPath := p.valuePaths[match.col].indexPath()
	bundle := lookupFileBP128(snapshot, fieldPath)
	if bundle == nil {
		return false, nil
	}
	w := &e.Workspace
	if err := w.cancel.err(); err != nil {
		return true, err
	}

	if spec.limit == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.Result.tinScores = e.Result.tinScores[:0]
		e.Result.tinScoresActive = true
		e.Result.tinSkipOffset = 0
		w.tinTopKPlan = p
		stats.Workers = 1
		stats.IndexBounded = true
		e.Stats = stats
		return true, nil
	}
	need := spec.offset + spec.limit
	if need < spec.offset {
		return false, nil
	}

	sc := fileBP128Pool.Get()
	// A top-k heap can grow to need even if only a few hits are returned.
	if need <= fileBP128MaxHits {
		defer fileBP128Pool.Put(sc)
	}

	if !translateFileTINQLToPGFTS(&sc.tsq, match.pattern, &sc.terms) {
		return false, nil
	}
	hits, _, ok, searchErr := bundle.searchTopKInto(&sc.tsq, need, sc)
	if searchErr != nil || !ok {
		return false, nil
	}
	if err := e.Result.prepare(p, 0); err != nil {
		return true, err
	}
	e.Result.tinScores = e.Result.tinScores[:0]
	e.Result.tinScoresActive = false
	e.Result.tinSkipOffset = 0

	if len(hits) == 0 || (spec.offset > 0 && len(hits) <= spec.offset) {
		e.Result.tinScoresActive = true
		w.tinTopKPlan = p
		stats.Workers = 1
		stats.IndexBounded = true
		e.Stats = stats
		return true, nil
	}

	start := 0
	if spec.offset > 0 {
		start = spec.offset
		boundary := hits[start].Score
		for start > 0 && hits[start-1].Score == boundary {
			start--
		}
	}
	window := hits[start:]

	t := e.tinFileScratch()
	t.work.heapWorkParent = &w.heapWorkBudget
	t.work.heapWorkTextReserved = 0
	t.work.cancel = e.Options.Cancel
	t.work.eval.setWork(&w.heapWorkBudget)
	t.work.eval.bindTo(nil)
	t.work.eval.bindMarks(nil)
	t.work.eval.bindMatches(w.matchQueries)
	t.work.eval.bindCorrelations(w.correlations)
	defer func() {
		t.work.heapWorkParent = nil
		t.work.eval.setWork(nil)
		t.work.eval.bindCorrelations(nil)
		t.work.cancel = nil
	}()

	maxBatchBytes := max(n.batchBytes, n.memoryBytes/2)
	if maxBatchBytes <= 0 {
		maxBatchBytes = 16 << 20
	}
	t.data = t.data[:0]
	t.ends = t.ends[:0]
	t.fetched = t.fetched[:0]
	t.batchBytes = 0
	t.maxBytes = maxBatchBytes

	for idx, hit := range window {
		if err := w.cancel.err(); err != nil {
			e.Result.abortResult()
			return true, err
		}
		var found bool
		sc.docBuf, found, err = snapshot.AppendDocument(sc.docBuf[:0], hit.Key)
		if err != nil {
			e.Result.abortResult()
			return true, err
		}
		if !found {
			// Snapshot disagreement: fail closed to tin.
			e.Result.abortResult()
			return false, nil
		}
		doc := sc.docBuf
		if t.maxBytes > 0 && t.batchBytes+int64(len(doc)) > t.maxBytes {
			e.Result.abortResult()
			return false, nil
		}
		t.data = append(t.data, doc...)
		t.ends = append(t.ends, len(t.data))
		t.batchBytes += int64(len(doc))
		t.fetched = append(t.fetched, fileTinRow{
			idx:     idx,
			arrival: idx,
			score:   float64(hit.Score),
		})
	}

	var payload int64
	if err := p.emitFileTinTopKBatch(&e.Result, t, spec, false, len(t.fetched), &payload); err != nil {
		e.Result.abortResult()
		return true, err
	}
	e.Result.tinScoresActive = true
	e.Result.tinSkipOffset = start
	w.tinTopKPlan = p
	e.Options.EngineStats.SetEngine(ExplainEngineBP128)
	stats.Workers = 1
	stats.IndexBounded = true
	stats.CandidateRows = uint64(len(t.fetched))
	stats.RowsScanned = uint64(len(t.fetched))
	stats.Batches = 1
	stats.PeakBatchRows = len(t.fetched)
	stats.PeakBatchBytes = t.batchBytes
	e.Stats = stats
	return true, nil
}
