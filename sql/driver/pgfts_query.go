package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"io"
	"slices"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

type pgftsQueryBuilderKind uint8

const (
	pgftsBuildRaw pgftsQueryBuilderKind = iota + 1
	pgftsBuildToTSQuery
	pgftsBuildPlain
	pgftsBuildPhrase
	pgftsBuildWebsearch
)

type pgftsQueryPlan struct {
	tableName       string
	colPath         string
	builder         pgftsQueryBuilderKind
	cfg             pgfts.Config
	constText       string
	paramOrdinal    int // -1 when constText is used
	countOnly       bool
	constQueryValid bool
	constQuery      pgfts.TSQuery
	constTINQL      []byte
	constExactBP128 bool
}

const (
	maxPooledFTSNodes = 1024
	maxPooledFTSBytes = 64 << 10
	maxPooledFTSHits  = 64 << 10
)

type pgftsBP128Worker struct {
	bpScratch  pgfts.BP128Scratch
	bmwScratch pgfts.BP128BMWScratch
	hits       []pgfts.BM25Hit
	query      pgfts.TSQuery
	// Private parser, cursor and heap storage scales with input size, even
	// when parsing fails or the result has few hits.
	oversized bool
}

var pgftsBP128Pool = memlife.NewPool[pgftsBP128Worker](nil, func(w *pgftsBP128Worker) bool {
	w.hits = memlife.ReuseCap(w.hits, maxPooledFTSHits)
	w.query.Reset()
	return !w.oversized && cap(w.query.Nodes) <= maxPooledFTSNodes && cap(w.query.Arena) <= maxPooledFTSBytes
})

type pgftsCountRows struct {
	cols   []string
	val    int64
	done   bool
	closed bool
}

var pgftsCountRowsPool = memlife.NewPool[pgftsCountRows](nil, func(r *pgftsCountRows) bool {
	*r = pgftsCountRows{closed: true, done: true}
	return true
})

func (r *pgftsCountRows) Columns() []string { return r.cols }

func (r *pgftsCountRows) Close() error {
	if r.closed {
		return nil
	}
	pgftsCountRowsPool.Put(r)
	return nil
}

func (r *pgftsCountRows) Next(dest []sqldriver.Value) error {
	if r.closed || r.done {
		return io.EOF
	}
	r.done = true
	if len(dest) > 0 {
		dest[0] = r.val
	}
	return nil
}

func buildPGFTSQueryInto(dst *pgfts.TSQuery, builder pgftsQueryBuilderKind, cfg pgfts.Config, qText string) bool {
	switch builder {
	case pgftsBuildRaw:
		if err := pgfts.ParseTSQueryInto(dst, qText); err != nil {
			return false
		}
	case pgftsBuildToTSQuery:
		if err := pgfts.ToTSQueryInto(dst, cfg, qText); err != nil {
			return false
		}
	case pgftsBuildPlain:
		pgfts.PlainToTSQueryInto(dst, cfg, qText)
	case pgftsBuildPhrase:
		pgfts.PhraseToTSQueryInto(dst, cfg, qText)
	case pgftsBuildWebsearch:
		pgfts.WebsearchToTSQueryInto(dst, cfg, qText)
	default:
		return false
	}
	// Clear pre-stem RawLen so CompileToTINQLInto emits the stemmed lexemes
	// that match the AnalyzerDefault lexeme-stream TIN index 1-to-1.
	for i := range dst.Nodes {
		dst.Nodes[i].RawLen = 0
	}
	return true
}

func isSimpleCountStarSelect(sel *sqlast.SelectStmt) bool {
	if sel == nil || sel.Where == nil || sel.Where.Kind != sqlast.ExprScalarTruth {
		return false
	}
	if len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.From[0].Query != nil ||
		len(sel.GroupBy) != 0 || sel.Having != nil || sel.Distinct || len(sel.Windows) != 0 ||
		len(sel.OrderBy) != 0 || sel.Limit != nil || sel.Offset != nil ||
		sel.Set != nil || sel.With != nil || sel.LockMode != 0 || sel.Correlation != nil {
		return false
	}
	if len(sel.Columns) != 1 {
		return false
	}
	col := sel.Columns[0]
	return col.Agg == sqlast.AggCount && !col.AggDistinct &&
		col.AggFilter == nil && col.Path == nil &&
		col.Window == nil && col.Scalar == nil
}

func compilePGFTSQueryPlan(sel *sqlast.SelectStmt) *pgftsQueryPlan {
	if sel == nil || sel.Where == nil || len(sel.From) != 1 {
		return nil
	}
	tableName := sel.From[0].Name
	var found *pgftsQueryPlan
	var walk func(e *sqlast.Expr)
	walk = func(e *sqlast.Expr) {
		if e == nil || found != nil {
			return
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				walk(kid)
			}
			return
		}
		if e.Kind != sqlast.ExprScalarTruth {
			return
		}
		sc := unwrapScalarCast(e.ScalarLeft)
		if sc == nil || sc.Kind != sqlast.ScalarBinary || sc.Op != sqlast.ScalarTSMatch {
			return
		}
		l, r := unwrapScalarCast(sc.Left), unwrapScalarCast(sc.Right)
		if l == nil || r == nil {
			return
		}
		var colPath string
		var qExpr *sqlast.ScalarExpr
		if l.Kind == sqlast.ScalarPath && l.Path != nil && l.Path.Source == 0 && len(l.Path.Segments) > 0 {
			colPath, qExpr = string(l.Path.AppendPointer(nil)), r
		} else if r.Kind == sqlast.ScalarPath && r.Path != nil && r.Path.Source == 0 && len(r.Path.Segments) > 0 {
			colPath, qExpr = string(r.Path.AppendPointer(nil)), l
		} else {
			return
		}
		if p := parseTSQueryExprPlan(tableName, colPath, qExpr); p != nil {
			found = p
		}
	}
	walk(sel.Where)
	if found != nil {
		found.countOnly = isSimpleCountStarSelect(sel)
		if found.paramOrdinal < 0 {
			if buildPGFTSQueryInto(&found.constQuery, found.builder, found.cfg, found.constText) {
				found.constQueryValid = true
				found.constExactBP128 = pgfts.SupportsExactBP128Query(&found.constQuery)
				if !found.constQuery.Empty() {
					found.constTINQL, _ = pgfts.CompileToTINQLInto(nil, &found.constQuery)
				}
			}
		}
	}
	return found
}

func (e *pgftsIndexEntry) ensureBP128(t *table) {
	e.mu.RLock()
	needRebuild := e.bp128 == nil || e.bp128Stale
	e.mu.RUnlock()
	if !needRebuild || t == nil || t.collection == nil {
		return
	}
	e.mu.Lock()
	if e.bp128 == nil || e.bp128Stale {
		_ = e.rebuildBP128Locked(t)
		if e.bp128 != nil && !e.bp128Stale && !e.bp128HasDead {
			e.releaseRedundantTINLocked()
		} else if e.idx != nil && e.idx.Docs() >= 256 {
			e.idx.Seal()
		}
	}
	e.mu.Unlock()
}

func (s *stmt) tryExecPGFTSCount(ctx context.Context, args []any) (sqldriver.Rows, bool, error) {
	if s.sidecar == nil || s.sidecar.pgftsPlan == nil || !s.sidecar.pgftsPlan.countOnly {
		return nil, false, nil
	}
	if s.conn.tx != nil || s.conn.pointRead != nil || s.tempOp || s.hasTempDep ||
		s.explain || s.mutation != nil || s.views != nil || s.conn.columns != nil ||
		s.query == nil || s.outputProcedure() != nil || s.portal != nil {
		return nil, false, nil
	}
	plan := s.sidecar.pgftsPlan
	if s.query.Table() != plan.tableName {
		return nil, false, nil
	}
	if s.conn.db == nil || s.conn.db.pgftsIdx == nil {
		return nil, false, nil
	}
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		clear(args)
		return nil, true, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		clear(args)
		return nil, true, err
	}
	if err := s.conn.usable(ctx); err != nil {
		clear(args)
		return nil, true, err
	}
	if s.conn.open {
		clear(args)
		return nil, true, errors.New("vibedb: close the current rows before querying again on this connection")
	}
	if err := s.checkRBAC(); err != nil {
		clear(args)
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		clear(args)
		return nil, true, err
	}

	c := s.conn
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		clear(args)
		return nil, true, err
	}
	t := c.db.tables.get(plan.tableName)
	entry := c.db.pgftsIdx.lookup(plan.tableName, plan.colPath)
	if t == nil || entry == nil || (t.meta != nil && !t.meta.tableCaps().Has(TableCapPopulated)) {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	if t.collection == nil {
		c.db.mu.RUnlock()
		clear(args)
		return s.newPGFTSCountRows(0), true, nil
	}

	var w *pgftsBP128Worker
	var q *pgfts.TSQuery
	if plan.constQueryValid {
		if !plan.constExactBP128 && !plan.constQuery.Empty() {
			c.db.mu.RUnlock()
			return nil, false, nil
		}
		q = &plan.constQuery
	} else if plan.paramOrdinal < 0 {
		// Invalid constant tsquery syntax: let normal path raise the exact error.
		c.db.mu.RUnlock()
		return nil, false, nil
	} else {
		qBytes, ok := bindStringArg(plan.constText, plan.paramOrdinal, args)
		if !ok {
			c.db.mu.RUnlock()
			return nil, false, nil
		}
		w = pgftsBP128Pool.Get()
		w.oversized = len(qBytes) > maxPooledFTSBytes
		if !buildPGFTSQueryInto(&w.query, plan.builder, plan.cfg, byteview.String(qBytes)) {
			pgftsBP128Pool.Put(w)
			c.db.mu.RUnlock()
			return nil, false, nil
		}
		q = &w.query
	}
	if q.Empty() {
		if w != nil {
			pgftsBP128Pool.Put(w)
		}
		c.db.mu.RUnlock()
		clear(args)
		return s.newPGFTSCountRows(0), true, nil
	}
	if !plan.constQueryValid && !pgfts.SupportsExactBP128Query(q) {
		if w != nil {
			pgftsBP128Pool.Put(w)
		}
		c.db.mu.RUnlock()
		return nil, false, nil
	}

	entry.ensureBP128(t)
	entry.mu.RLock()
	bp := entry.bp128
	delta := entry.bp128Delta
	if bp == nil || entry.bp128Stale {
		entry.mu.RUnlock()
		if w != nil {
			pgftsBP128Pool.Put(w)
		}
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	if bp.NumDocs() == 0 && delta.LiveDeltaDocs() == 0 {
		entry.mu.RUnlock()
		if w != nil {
			pgftsBP128Pool.Put(w)
		}
		c.db.mu.RUnlock()
		clear(args)
		return s.newPGFTSCountRows(0), true, nil
	}
	if w == nil {
		w = pgftsBP128Pool.Get()
	}
	count, handled, bpErr := entry.countBP128Locked(q, w)
	if bpErr != nil || !handled {
		entry.mu.RUnlock()
		pgftsBP128Pool.Put(w)
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	entry.mu.RUnlock()
	pgftsBP128Pool.Put(w)
	c.db.mu.RUnlock()
	clear(args)
	return s.newPGFTSCountRows(count), true, nil
}

func (s *stmt) newPGFTSCountRows(count int64) *pgftsCountRows {
	cols := s.query.Columns()
	if len(cols) != 1 {
		cols = pgftsDefaultCountCols
	}
	r := pgftsCountRowsPool.Get()
	r.cols = cols
	r.val = count
	r.done = false
	r.closed = false
	return r
}

var pgftsDefaultCountCols = []string{"count"}

func parseTSQueryExprPlan(tableName, colPath string, qExpr *sqlast.ScalarExpr) *pgftsQueryPlan {
	if qExpr == nil {
		return nil
	}
	if qExpr.Kind == sqlast.ScalarLiteral {
		switch qExpr.Value.Kind {
		case sqlast.OperandString:
			return &pgftsQueryPlan{
				tableName:    tableName,
				colPath:      colPath,
				builder:      pgftsBuildRaw,
				cfg:          pgfts.ConfigSimple,
				constText:    qExpr.Value.Text,
				paramOrdinal: -1,
			}
		case sqlast.OperandParam:
			return &pgftsQueryPlan{
				tableName:    tableName,
				colPath:      colPath,
				builder:      pgftsBuildRaw,
				cfg:          pgfts.ConfigSimple,
				paramOrdinal: qExpr.Value.Ordinal,
			}
		}
		return nil
	}
	if qExpr.Kind != sqlast.ScalarFunc {
		return nil
	}
	var bKind pgftsQueryBuilderKind
	var fold foldBuffer
	switch fold.lower(qExpr.Value.Text) {
	case "to_tsquery":
		bKind = pgftsBuildToTSQuery
	case "plainto_tsquery":
		bKind = pgftsBuildPlain
	case "phraseto_tsquery":
		bKind = pgftsBuildPhrase
	case "websearch_to_tsquery":
		bKind = pgftsBuildWebsearch
	default:
		return nil
	}
	cfg := pgfts.ConfigSimple
	var textExpr *sqlast.ScalarExpr
	switch len(qExpr.Whens) {
	case 1:
		textExpr = unwrapScalarCast(qExpr.Whens[0].Result)
	case 2:
		cfgExpr := unwrapScalarCast(qExpr.Whens[0].Result)
		if cfgExpr == nil || cfgExpr.Kind != sqlast.ScalarLiteral || cfgExpr.Value.Kind != sqlast.OperandString {
			return nil
		}
		parsedCfg, err := pgfts.ParseConfig(cfgExpr.Value.Text)
		if err != nil {
			return nil
		}
		cfg = parsedCfg
		textExpr = unwrapScalarCast(qExpr.Whens[1].Result)
	default:
		return nil
	}
	if textExpr == nil || textExpr.Kind != sqlast.ScalarLiteral {
		return nil
	}
	p := &pgftsQueryPlan{
		tableName:    tableName,
		colPath:      colPath,
		builder:      bKind,
		cfg:          cfg,
		paramOrdinal: -1,
	}
	switch textExpr.Value.Kind {
	case sqlast.OperandString:
		p.constText = textExpr.Value.Text
	case sqlast.OperandParam:
		p.paramOrdinal = textExpr.Value.Ordinal
	default:
		return nil
	}
	return p
}

func (e *pgftsIndexEntry) countBP128Locked(q *pgfts.TSQuery, w *pgftsBP128Worker) (int64, bool, error) {
	w.oversized = w.oversized || len(q.Nodes) > maxPooledFTSNodes
	if delta := e.bp128Delta; delta != nil && !delta.IsEmpty() {
		return pgfts.CountExactWithDeltaInto(e.bp128, delta, q, &w.bpScratch)
	}
	if e.bp128HasDead {
		return e.bp128.CountExactInto(q, &w.bpScratch, e.bp128IsDeadLocked)
	}
	return e.bp128.CountExactInto(q, &w.bpScratch, nil)
}

// countBP128Exact returns the exact live count of documents matching q using
// BP128Index and any active BP128DeltaOverlay without reviving tin.Index.
// Caller must hold db.mu.RLock() so entry remains consistent with table snapshots.
func (e *pgftsIndexEntry) countBP128Exact(t *table, q *pgfts.TSQuery) (int64, bool) {
	if e == nil || q == nil || q.Empty() || !pgfts.SupportsExactBP128Query(q) {
		return 0, false
	}
	e.ensureBP128(t)
	e.mu.RLock()
	bp := e.bp128
	delta := e.bp128Delta
	if bp == nil || e.bp128Stale {
		e.mu.RUnlock()
		return 0, false
	}
	if bp.NumDocs() == 0 && delta.LiveDeltaDocs() == 0 {
		e.mu.RUnlock()
		return 0, true
	}
	w := pgftsBP128Pool.Get()
	count, handled, bpErr := e.countBP128Locked(q, w)
	pgftsBP128Pool.Put(w)
	e.mu.RUnlock()
	if bpErr != nil || !handled {
		return 0, false
	}
	return count, true
}

// collectBP128MatchKeys appends the primary keys of all live documents matching
// q from BP128Index and any active BP128DeltaOverlay without reviving tin.Index.
// Caller must hold db.mu.RLock() so keys remain consistent with table snapshots.
func (e *pgftsIndexEntry) collectBP128MatchKeys(t *table, q *pgfts.TSQuery, dst []string) ([]string, bool) {
	if e == nil || q == nil || q.Empty() || !pgfts.SupportsExactBP128Query(q) {
		return dst[:0], false
	}
	e.ensureBP128(t)
	e.mu.RLock()
	bp := e.bp128
	delta := e.bp128Delta
	if bp == nil || e.bp128Stale {
		e.mu.RUnlock()
		return dst[:0], false
	}
	if bp.NumDocs() == 0 && delta.LiveDeltaDocs() == 0 {
		e.mu.RUnlock()
		return dst[:0], true
	}
	w := pgftsBP128Pool.Get()
	hits, handled, _, bpErr := e.searchTopKBM25Locked(q, bp.NumDocs()+delta.DeltaDocs(), w.hits[:0], w)
	w.hits = hits
	if bpErr != nil || !handled {
		pgftsBP128Pool.Put(w)
		e.mu.RUnlock()
		return dst[:0], false
	}
	out := dst[:0]
	baseDocs := uint32(bp.NumDocs())
	for i := range hits {
		bpID := hits[i].DocID
		if bpID < baseDocs && e.bp128IsDeadLocked(bpID) {
			continue
		}
		var docID uint64
		if len(e.bp128DocIDs) == 0 {
			docID = uint64(bpID) + 1
		} else if int(bpID) < len(e.bp128DocIDs) {
			docID = uint64(e.bp128DocIDs[bpID])
		} else {
			continue
		}
		k := docIDSlabKey(e.docIDToKey, e.docIDDead, docID)
		if len(k) == 0 {
			continue
		}
		out = append(out, string(k))
	}
	pgftsBP128Pool.Put(w)
	e.mu.RUnlock()
	return out, true
}

// searchTopKBM25Locked evaluates exact Okapi BM25 top-K scoring over q using
// Block-Max WAND (BP128BMWIndex, 0.008 B/posting bounds) whenever the base
// BP128Index has no live delta overlay or pending base tombstones, and merges
// live BP128DeltaOverlay inserts/updates/deletes cleanly with exact live BM25
// stats without ever reviving tin.Index.
//
// Caller must hold e.mu.RLock() (or e.mu.Lock()).
// Warm calls reusing dst and w execute with 0 B/op, 0 allocs/op.
func (e *pgftsIndexEntry) searchTopKBM25Locked(
	q *pgfts.TSQuery,
	k int,
	dst []pgfts.BM25Hit,
	w *pgftsBP128Worker,
) (hits []pgfts.BM25Hit, handled bool, usedBMW bool, err error) {
	bp := e.bp128
	if bp == nil || e.bp128Stale || k <= 0 {
		return dst[:0], false, false, nil
	}
	w.oversized = q != nil && len(q.Nodes) > maxPooledFTSNodes
	delta := e.bp128Delta
	hasDelta := delta != nil && !delta.IsEmpty()
	if !hasDelta && len(e.bp128Dead) == 0 && e.bp128BMW != nil {
		w.oversized = w.oversized || min(k, bp.NumDocs()) > maxPooledFTSHits
		hits, handled, err = e.bp128BMW.SearchTSQueryBMWInto(q, k, dst, &w.bmwScratch)
		if err != nil {
			return dst[:0], false, false, err
		}
		if handled {
			return hits, true, true, nil
		}
	}
	if hasDelta {
		hits, handled, err = pgfts.SearchBM25ExactWithDeltaInto(bp, delta, q, k, dst, &w.bpScratch)
		return hits, handled, false, err
	}
	hits, handled, err = bp.SearchBM25ExactInto(q, k, dst, &w.bpScratch)
	return hits, handled, false, err
}

func (c *conn) pgftsQuerySource(
	ctx context.Context,
	plan *pgftsQueryPlan,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, error) {
	if plan == nil || c.db == nil || c.db.pgftsIdx == nil || t == nil {
		return query.Source{}, false, nil
	}
	entry := c.db.pgftsIdx.lookup(plan.tableName, plan.colPath)
	if entry == nil {
		return query.Source{}, false, nil
	}
	sc := c.ensureSidecars()

	var q *pgfts.TSQuery
	var tinql []byte
	if plan.constQueryValid {
		q = &plan.constQuery
		tinql = plan.constTINQL
	} else {
		qBytes, ok := bindStringArg(plan.constText, plan.paramOrdinal, args)
		if !ok {
			return query.Source{}, false, nil
		}
		if !buildPGFTSQueryInto(&sc.pgftsQuery, plan.builder, plan.cfg, byteview.String(qBytes)) {
			return query.Source{}, false, nil
		}
		q = &sc.pgftsQuery
	}
	if q.Empty() {
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}

	entry.ensureBP128(t)
	exactBP := plan.constExactBP128
	if !plan.constQueryValid {
		exactBP = pgfts.SupportsExactBP128Query(q)
	}

	entry.mu.RLock()
	docIDs := sc.docIDs[:0]
	bpUsed := false
	if exactBP && entry.bp128 != nil && !entry.bp128Stale {
		bp := entry.bp128
		delta := entry.bp128Delta
		hasDelta := delta != nil && !delta.IsEmpty()
		if bp.NumDocs() == 0 && delta.LiveDeltaDocs() == 0 {
			entry.mu.RUnlock()
			return query.FromSnapshot(store.Snapshot{}), true, nil
		}
		w := pgftsBP128Pool.Get()
		var hits []pgfts.BM25Hit
		var handled bool
		var bpErr error
		hits, handled, _, bpErr = entry.searchTopKBM25Locked(q, bp.NumDocs()+delta.DeltaDocs(), w.hits[:0], w)
		w.hits = hits
		if bpErr == nil && handled {
			bpUsed = true
			for i := range hits {
				bpID := hits[i].DocID
				if !hasDelta && entry.bp128IsDeadLocked(bpID) {
					continue
				}
				var docID uint64
				if len(entry.bp128DocIDs) == 0 {
					docID = uint64(bpID) + 1
				} else if int(bpID) < len(entry.bp128DocIDs) {
					docID = uint64(entry.bp128DocIDs[bpID])
				} else {
					continue
				}
				docIDs = append(docIDs, docID)
			}
		}
		pgftsBP128Pool.Put(w)
		if bpUsed {
			if len(docIDs) == 0 {
				sc.docIDs = docIDs
				entry.mu.RUnlock()
				return query.FromSnapshot(store.Snapshot{}), true, nil
			}
			if len(docIDs) > 1 {
				slices.Sort(docIDs)
			}
		}
	}

	if !bpUsed {
		if !plan.constQueryValid {
			tinql, _ = pgfts.CompileToTINQLInto(sc.pgftsTINQL[:0], q)
			sc.pgftsTINQL = tinql
		}
		if len(tinql) == 0 || (len(tinql) == 1 && tinql[0] == '*') {
			// Unselective match-all fallback: let full scan run directly.
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		idx := entry.idx
		var tinIDs []tin.DocID
		if idx == nil {
			entry.mu.RUnlock()
			entry.mu.Lock()
			entry.ensureTINLoadedLocked(t)
			idx = entry.idx
			if idx == nil {
				entry.mu.Unlock()
				return query.Source{}, false, nil
			}
			parsedTIN, err := idx.ParseTINQL(byteview.String(tinql))
			if err != nil {
				entry.mu.Unlock()
				return query.Source{}, false, nil
			}
			tinIDs = idx.Match(parsedTIN, sc.tinDocIDs[:0])
			entry.mu.Unlock()
			entry.mu.RLock()
		} else {
			parsedTIN, err := idx.ParseTINQL(byteview.String(tinql))
			if err != nil {
				entry.mu.RUnlock()
				return query.Source{}, false, nil
			}
			tinIDs = idx.Match(parsedTIN, sc.tinDocIDs[:0])
		}
		sc.tinDocIDs = tinIDs
		if len(tinIDs) == 0 {
			entry.mu.RUnlock()
			return query.FromSnapshot(store.Snapshot{}), true, nil
		}
		for _, id := range tinIDs {
			docIDs = append(docIDs, uint64(id))
		}
	}
	sc.docIDs = docIDs

	if t.collection == nil && snap == nil {
		entry.mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}
	var ownSnap bool
	if snap == nil {
		if err := t.collection.SnapshotInto(&sc.snap); err != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, err
		}
		snap = &sc.snap
		ownSnap = true
	}
	if ownSnap {
		defer sc.snap.Close()
	}
	src, err := c.materializeDocIDSlabToSegment(ctx, t, snap, entry.docIDToKey, entry.docIDDead, docIDs)
	entry.mu.RUnlock()
	if err != nil {
		return query.Source{}, false, err
	}
	return src, true, nil
}
