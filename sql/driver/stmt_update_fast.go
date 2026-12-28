package driver

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	fastIntUpdateCacheCap = 32

	fastIntUpdateRequiredCaps = TableCapHasSchema |
		TableCapNotColumnar |
		TableCapNotMatView |
		TableCapNoCompositePK |
		TableCapNoTriggers |
		TableCapNoChecks |
		TableCapNoFK
)

type fastIntUpdateColEntry struct {
	table    string
	col      string
	pkPath   string
	colPath  string
	fieldKey []byte // canonical JSON key token: `"col":`
	bits     int    // width of the column's type
	meta     *tableMeta
	epoch    *catalogLayoutEpoch
	tbl      *table
}

type fastIntUpdateCacheState struct {
	mu      sync.RWMutex
	entries [fastIntUpdateCacheCap]fastIntUpdateColEntry
	next    int
}

var fastIntUpdateCache fastIntUpdateCacheState

func (c *fastIntUpdateCacheState) lookup(
	tableName, col string,
	meta *tableMeta,
	epoch *catalogLayoutEpoch,
	tbl *table,
) (fastIntUpdateColEntry, bool) {
	c.mu.RLock()
	for i := range c.entries {
		e := &c.entries[i]
		if e.table == tableName && e.meta == meta && e.epoch == epoch && e.tbl == tbl &&
			(e.col == col || strings.EqualFold(e.col, col)) {
			out := *e
			c.mu.RUnlock()
			return out, true
		}
	}
	c.mu.RUnlock()
	return fastIntUpdateColEntry{}, false
}

func (c *fastIntUpdateCacheState) store(entry fastIntUpdateColEntry) {
	c.mu.Lock()
	for i := range c.entries {
		e := &c.entries[i]
		if e.table == entry.table && (e.col == entry.col || strings.EqualFold(e.col, entry.col)) {
			*e = entry
			c.mu.Unlock()
			return
		}
	}
	c.entries[c.next] = entry
	c.next = (c.next + 1) % fastIntUpdateCacheCap
	c.mu.Unlock()
}

func (p *Prepared) validateFastIntUpdate(
	ctx context.Context,
	paramCount int,
) (*sqlast.UpdateStmt, *sqlast.UpdateAssignment, *conn, *database, bool) {
	if p == nil || p.backend != nil || p.session == nil || p.session.conn == nil ||
		p.closed || p.statement == nil {
		return nil, nil, nil, nil, false
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, nil, nil, nil, false
	}
	s := p.statement
	c := p.session.conn
	if p.session.state != SessionIdle || p.session.current != nil ||
		c.tx != nil || c.inExplicitTransaction() || c.clock.depth != 0 ||
		c.pointRead != nil || s.mutationCTE || s.mutation == nil ||
		s.explain || s.referencesGraph || s.tempOp || s.hasTempDep ||
		s.portal != nil || s.outputProcedure() != nil || s.views != nil ||
		c.exec.Options.Graph != nil || c.requireDirectWriteAllowed() != nil ||
		(c.db != nil && c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return nil, nil, nil, nil, false
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindUpdate || s.tree.Update == nil {
		return nil, nil, nil, nil, false
	}
	upd := s.tree.Update
	if upd.Returning != nil || len(upd.OrderBy) != 0 ||
		upd.Limit != nil || len(upd.Assignments) != 1 ||
		upd.Filter == nil || upd.Filter.Where == nil || len(upd.Filter.From) != 1 ||
		upd.Filter.From[0].Kind != sqlast.RelationTable ||
		paramCount < 1 || paramCount > 2 || c.db == nil ||
		upd.Assignments[0].Column == "" {
		return nil, nil, nil, nil, false
	}
	return upd, &upd.Assignments[0], c, c.db, true
}

type fastIntUpdatePlan struct {
	entry       fastIntUpdateColEntry
	op          durable.FieldDeltaOp
	rawOp       durable.FieldDeltaOp
	pkParamIdx  int
	valParamIdx int // -1 when operand is literal
	literal     int64
	paramCount  int
	eligible    bool
}

func (pl *fastIntUpdatePlan) operand(params [2]int64) int64 {
	if pl.valParamIdx >= 0 {
		return params[pl.valParamIdx]
	}
	return pl.literal
}

func resolveFastIntUpdatePlan(
	s *stmt,
	upd *sqlast.UpdateStmt,
	assign *sqlast.UpdateAssignment,
	tableName, targetCol string,
	db *database,
	tbl *table,
	epoch *catalogLayoutEpoch,
	paramCount int,
) *fastIntUpdatePlan {
	if db.rangeIdx != nil && db.rangeIdx.hasExcludes(tableName) {
		return nil
	}
	pl := s.fastUpd
	if pl != nil && pl.entry.meta == tbl.meta && pl.entry.epoch == epoch &&
		pl.entry.tbl == tbl && pl.paramCount == paramCount && pl.entry.table == tableName {
		if !pl.eligible {
			return nil
		}
		return pl
	}
	if pl == nil {
		pl = new(fastIntUpdatePlan)
		s.fastUpd = pl
	}
	*pl = fastIntUpdatePlan{
		entry: fastIntUpdateColEntry{
			table: tableName,
			meta:  tbl.meta,
			epoch: epoch,
			tbl:   tbl,
		},
		valParamIdx: -1,
		paramCount:  paramCount,
	}
	if db.hasReferencingForeignKeysLocked(tableName) {
		return nil
	}
	entry, cached := fastIntUpdateCache.lookup(tableName, targetCol, tbl.meta, epoch, tbl)
	if !cached {
		var ok bool
		entry, ok = validateFastIntUpdateCol(tableName, targetCol, tbl, epoch)
		if !ok {
			return nil
		}
		fastIntUpdateCache.store(entry)
	}
	rawOp, pkParamIdx, valParamIdx, literal, ok := compileFastIntUpdateOperands(upd, assign, entry, paramCount)
	if !ok {
		return nil
	}
	pl.entry = entry
	pl.rawOp = rawOp
	pl.op = rawOp.Within(entry.bits)
	pl.pkParamIdx = pkParamIdx
	pl.valParamIdx = valParamIdx
	pl.literal = literal
	pl.eligible = true
	return pl
}

// ExecDirectPGv3Int64 executes an eligible single-PK UPDATE of one unindexed
// top-level NOT NULL integer column (`SET col = col + $k`, `SET col = col + lit`,
// `SET col = col - lit`, `SET col = $v`, or `SET col = lit WHERE pk = $p`)
// directly from stack-parsed int64 parameters with zero heap allocations warm.
//
// Returns handled=false with zero side effects whenever any precondition is
// not met, letting pgwire fall back cleanly to the general extended-protocol path.
func (p *Prepared) ExecDirectPGv3Int64(
	ctx context.Context,
	params [2]int64,
	paramCount int,
) (affected int64, handled bool, err error) {
	upd, assign, c, db, ok := p.validateFastIntUpdate(ctx, paramCount)
	if !ok {
		return 0, false, nil
	}
	s := p.statement
	tableName := upd.Table
	targetCol := assign.Column
	for {
		db.mu.RLock()
		if db.closed || db.catalogNeedsSettleLocked() {
			db.mu.RUnlock()
			return 0, false, nil
		}
		tbl := db.tables.get(tableName)
		if tbl == nil || tbl.collection == nil || tbl.meta == nil || tbl.isColumnar() {
			db.mu.RUnlock()
			return 0, false, nil
		}
		epoch := db.layoutEpoch.Load()
		pl := resolveFastIntUpdatePlan(s, upd, assign, tableName, targetCol, db, tbl, epoch, paramCount)
		if pl == nil {
			db.mu.RUnlock()
			return 0, false, nil
		}
		operand := pl.operand(params)
		pkKey := orderedkey.AppendInt64Ascending(c.pointKeyRaw[:0], params[pl.pkParamIdx])
		c.pointKeyRaw = pkKey
		if len(pkKey) == 0 {
			db.mu.RUnlock()
			return 0, false, nil
		}
		var (
			h       bool
			updated bool
			derr    error
		)
		if tbl.directCombiner.shouldQueue(tbl) {
			req := directWriteReqPool.Get()
			req.kind = directWriteUpdate
			req.tableName = pl.entry.table
			req.epoch = epoch
			req.key = pkKey
			req.fieldKey = pl.entry.fieldKey
			req.op = pl.op
			req.operand = operand
			var retry bool
			h, updated, retry, derr = db.submitDirectWrite(tbl, req)
			if retry {
				continue
			}
		} else {
			// shouldQueue succeeded in tbl.claim.TryLock(); hold table directly.
			db.mu.list(tbl.collection)
			tbl.collection.HoldAcks()
			before := tbl.collection.LatestGeneration()
			h, updated, derr = tbl.collection.UpdateJSONIntFieldDirect(pkKey, pl.entry.fieldKey, pl.op, operand)
			drainNow := h && ((updated && derr == nil) || (derr != nil && collectionMutationPublished(tbl.collection, before, derr))) &&
				!tbl.conflicts.recordWriteNoActiveAtomic() && db.enqueuePendingConflict(tbl, pkKey, nil, 0)
			ack := tbl.releaseTable()
			db.mu.RUnlock()
			if drainNow {
				db.mu.Lock()
				db.drainPendingConflictsLocked()
				db.mu.Unlock()
			}
			if ackErr := ack.Wait(); derr == nil {
				derr = ackErr
			}
		}
		if derr != nil {
			return 0, true, derr
		}
		if !h {
			return 0, false, nil
		}
		if updated {
			return 1, true, nil
		}
		return 0, true, nil
	}
}

// ExecDirectPGv3Int64Batch executes K eligible single-PK integer-field UPDATEs
// of the same prepared statement in one durable field-delta wave (one overlay
// prepareBatch, one sorted compact binary field-delta WAL batch record, one
// DataSync, and one snapshotGate fence). The outcome of params[i] is stored in
// outAffected[i] and outErrs[i].
//
// Runs with 0 allocs/op warm for batches up to 16 ops. If all ops are
// ineligible before execution, returns false with zero side effects. An op
// that only the executor can answer, such as one that overflows, runs there
// after the others, which leave its row alone.
func (p *Prepared) ExecDirectPGv3Int64Batch(
	ctx context.Context,
	params [][2]int64,
	paramCount int,
	outAffected []int64,
	outErrs []error,
) (handled bool) {
	k := len(params)
	if k == 0 {
		return true
	}
	if len(outAffected) < k || len(outErrs) < k {
		return false
	}
	if k == 1 {
		outAffected[0], handled, outErrs[0] = p.ExecDirectPGv3Int64(ctx, params[0], paramCount)
		return handled
	}
	upd, assign, _, db, ok := p.validateFastIntUpdate(ctx, paramCount)
	if !ok {
		return false
	}
	tableName := upd.Table
	targetCol := assign.Column

	const inlineCap = 16
	var (
		scratch *fastIntUpdateBatchScratch
		ops     []durable.FieldDeltaBatchOp
	)
	if k <= inlineCap {
		scratch = fastIntUpdateBatchPool.Get()
		defer fastIntUpdateBatchPool.Put(scratch)
		ops = scratch.ops[:k]
	} else {
		ops = make([]durable.FieldDeltaBatchOp, k)
	}

	var extraKeySlab []byte
	db.mu.RLock()
	if db.closed || db.catalogNeedsSettleLocked() {
		db.mu.RUnlock()
		return false
	}
	tbl := db.tables.get(tableName)
	if tbl == nil || tbl.collection == nil || tbl.meta == nil || tbl.isColumnar() {
		db.mu.RUnlock()
		return false
	}
	epoch := db.layoutEpoch.Load()
	pl := resolveFastIntUpdatePlan(p.statement, upd, assign, tableName, targetCol, db, tbl, epoch, paramCount)
	if pl == nil {
		db.mu.RUnlock()
		return false
	}
	spare := 64 - pl.entry.bits
	for i := range k {
		operand := pl.operand(params[i])
		if pl.rawOp == durable.FieldDeltaSetInt64 && operand<<spare>>spare != operand {
			db.mu.RUnlock()
			return false
		}
		var pkKey []byte
		if i < inlineCap {
			pkKey = orderedkey.AppendInt64Ascending(scratch.keys[i][:0], params[i][pl.pkParamIdx])
		} else {
			if extraKeySlab == nil {
				extraKeySlab = make([]byte, (k-inlineCap)*32)
			}
			off := (i - inlineCap) * 32
			pkKey = orderedkey.AppendInt64Ascending(extraKeySlab[off:off:off+32], params[i][pl.pkParamIdx])
		}
		if len(pkKey) == 0 {
			db.mu.RUnlock()
			return false
		}
		ops[i] = durable.FieldDeltaBatchOp{
			Key:      pkKey,
			FieldKey: pl.entry.fieldKey,
			Op:       pl.op,
			Operand:  operand,
		}
	}
	db.claimTable(tbl)
	batchErr := tbl.collection.UpdateJSONIntFieldDirectBatch(ops)
	drainNow := false
	anyHandled := false
	for i := range k {
		if !ops[i].Handled {
			continue
		}
		anyHandled = true
		if ops[i].Updated && ops[i].Err == nil && !tbl.conflicts.recordWriteNoActiveAtomic() &&
			db.enqueuePendingConflict(tbl, ops[i].Key, nil, 0) {
			drainNow = true
		}
	}
	ack := tbl.releaseTable()
	db.mu.RUnlock()
	if drainNow {
		db.mu.Lock()
		db.drainPendingConflictsLocked()
		db.mu.Unlock()
	}
	if err := ack.Wait(); err != nil {
		for i := range k {
			outErrs[i] = errors.Join(batchErr, err)
		}
		return true
	}
	if !anyHandled && batchErr == nil {
		return false
	}
	for i := range k {
		outAffected[i], outErrs[i] = 0, ops[i].Err
		switch {
		case ops[i].Err != nil:
		case ops[i].Handled:
			if ops[i].Updated {
				outAffected[i] = 1
			}
		default:
			var valsBuf [2]any
			vals := valsBuf[:paramCount]
			for j := range vals {
				vals[j] = params[i][j]
			}
			var res Result
			res, outErrs[i] = p.Exec(ctx, vals)
			outAffected[i] = res.RowsAffected
		}
	}
	return true
}

type fastIntUpdateBatchScratch struct {
	ops  [16]durable.FieldDeltaBatchOp
	keys [16][32]byte
}

var fastIntUpdateBatchPool = memlife.NewPool[fastIntUpdateBatchScratch](nil, func(s *fastIntUpdateBatchScratch) bool {
	clear(s.ops[:])
	return true
})

func validateFastIntUpdateCol(
	tableName, col string,
	tbl *table,
	epoch *catalogLayoutEpoch,
) (fastIntUpdateColEntry, bool) {
	meta := tbl.meta
	if meta == nil || meta.Schema == nil || !meta.tableCaps().Has(fastIntUpdateRequiredCaps) {
		return fastIntUpdateColEntry{}, false
	}
	if len(meta.PrimaryKeys) > 1 {
		return fastIntUpdateColEntry{}, false
	}
	pkPath := meta.PrimaryKey
	if len(pkPath) < 2 || pkPath[0] != '/' {
		return fastIntUpdateColEntry{}, false
	}
	pkCol := pkPath[1:]
	if strings.IndexByte(pkCol, '/') >= 0 || strings.IndexByte(pkCol, '"') >= 0 ||
		strings.EqualFold(col, pkCol) ||
		strings.IndexByte(col, '/') >= 0 || strings.IndexByte(col, '"') >= 0 {
		return fastIntUpdateColEntry{}, false
	}

	var pkOK bool
	bits := 0
	canonicalCol := col
	var fold foldBuffer
	for fi := range meta.Schema.Fields {
		f := &meta.Schema.Fields[fi]
		if f.Path == pkPath {
			if fastIntBits(f.SQLType) == 0 {
				return fastIntUpdateColEntry{}, false
			}
			pkOK = true
			continue
		}
		if len(f.Path) >= 2 && f.Path[0] == '/' && strings.EqualFold(f.Path[1:], col) {
			if f.GeneratedExpr != "" || !f.Required {
				return fastIntUpdateColEntry{}, false
			}
			bits = fastIntBits(f.SQLType)
			canonicalCol = f.Path[1:]
			continue
		}
		if f.GeneratedExpr != "" && exprMentionsIdentFold(f.GeneratedExpr, fold.lower(canonicalCol)) {
			return fastIntUpdateColEntry{}, false
		}
	}
	if !pkOK || bits == 0 {
		return fastIntUpdateColEntry{}, false
	}

	colPath := "/" + canonicalCol
	for i := range meta.Indexes {
		idx := &meta.Indexes[i]
		for _, fp := range idx.Paths {
			if fp == colPath || strings.EqualFold(fp, colPath) {
				return fastIntUpdateColEntry{}, false
			}
		}
	}
	return fastIntUpdateColEntry{
		table:    tableName,
		col:      canonicalCol,
		pkPath:   pkPath,
		colPath:  colPath,
		fieldKey: []byte(`"` + canonicalCol + `":`),
		bits:     bits,
		meta:     meta,
		epoch:    epoch,
		tbl:      tbl,
	}, true
}

func compileFastIntUpdateOperands(
	upd *sqlast.UpdateStmt,
	assign *sqlast.UpdateAssignment,
	entry fastIntUpdateColEntry,
	paramCount int,
) (op durable.FieldDeltaOp, pkParamIdx int, valParamIdx int, literal int64, ok bool) {
	where := upd.Filter.Where
	if where.Kind != sqlast.ExprCompare || where.Op != sqlast.OpEq ||
		where.Subquery != nil || where.Path == nil || where.RightPath != nil {
		return 0, 0, -1, 0, false
	}
	var pbuf [128]byte
	if string(where.Path.AppendPointer(pbuf[:0])) != entry.pkPath {
		return 0, 0, -1, 0, false
	}
	if where.Value.Kind != sqlast.OperandParam || where.Value.Ordinal < 0 || where.Value.Ordinal >= paramCount {
		return 0, 0, -1, 0, false
	}
	pkParamIdx = where.Value.Ordinal

	switch assign.Value.Kind {
	case sqlast.OperandParam:
		if assign.Value.Ordinal < 0 || assign.Value.Ordinal >= paramCount {
			return 0, 0, -1, 0, false
		}
		if max(pkParamIdx, assign.Value.Ordinal)+1 != paramCount {
			return 0, 0, -1, 0, false
		}
		return durable.FieldDeltaSetInt64, pkParamIdx, assign.Value.Ordinal, 0, true
	case sqlast.OperandNumber:
		if pkParamIdx+1 != paramCount {
			return 0, 0, -1, 0, false
		}
		v, err := strconv.ParseInt(assign.Value.Text, 10, 64)
		if err != nil {
			return 0, 0, -1, 0, false
		}
		return durable.FieldDeltaSetInt64, pkParamIdx, -1, v, true
	case sqlast.OperandExpression:
		expr := assign.Expr
		if expr == nil || expr.Kind != sqlast.ScalarBinary ||
			(expr.Op != sqlast.ScalarAdd && expr.Op != sqlast.ScalarSubtract) {
			return 0, 0, -1, 0, false
		}
		if expr.Left == nil || expr.Left.Kind != sqlast.ScalarPath || expr.Left.Path == nil {
			return 0, 0, -1, 0, false
		}
		var lpbuf [128]byte
		if string(expr.Left.Path.AppendPointer(lpbuf[:0])) != entry.colPath {
			return 0, 0, -1, 0, false
		}
		if expr.Right == nil || expr.Right.Kind != sqlast.ScalarLiteral {
			return 0, 0, -1, 0, false
		}
		rhs := expr.Right.Value
		switch rhs.Kind {
		case sqlast.OperandNumber:
			if pkParamIdx+1 != paramCount {
				return 0, 0, -1, 0, false
			}
			delta, err := strconv.ParseInt(rhs.Text, 10, 64)
			if err != nil {
				return 0, 0, -1, 0, false
			}
			if expr.Op == sqlast.ScalarSubtract {
				if delta == math.MinInt64 {
					return 0, 0, -1, 0, false
				}
				delta = -delta
			}
			return durable.FieldDeltaAddInt64, pkParamIdx, -1, delta, true
		case sqlast.OperandParam:
			if expr.Op != sqlast.ScalarAdd || rhs.Ordinal < 0 || rhs.Ordinal >= paramCount {
				return 0, 0, -1, 0, false
			}
			if max(pkParamIdx, rhs.Ordinal)+1 != paramCount {
				return 0, 0, -1, 0, false
			}
			return durable.FieldDeltaAddInt64, pkParamIdx, rhs.Ordinal, 0, true
		default:
			return 0, 0, -1, 0, false
		}
	default:
		return 0, 0, -1, 0, false
	}
}

// fastIntBits is the width of an integer type, or 0 for any other type.
func fastIntBits(sqlType string) int {
	var fold foldBuffer
	switch fold.lower(strings.TrimSpace(sqlType)) {
	case "bigint", "int8":
		return 64
	case "int", "integer", "int4":
		return 32
	case "smallint", "int2":
		return 16
	}
	return 0
}

func exprMentionsIdentFold(expr, target string) bool {
	n := len(expr)
	for i := 0; i < n; {
		if !isSimpleIdentStart(expr[i]) {
			i++
			continue
		}
		start := i
		i++
		for i < n && isSimpleIdentPart(expr[i]) {
			i++
		}
		if strings.EqualFold(expr[start:i], target) {
			return true
		}
	}
	return false
}
