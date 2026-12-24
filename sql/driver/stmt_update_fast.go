package driver

import (
	"context"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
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
			strings.EqualFold(e.col, col) {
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
		if e.table == entry.table && strings.EqualFold(e.col, entry.col) {
			*e = entry
			c.mu.Unlock()
			return
		}
	}
	c.entries[c.next] = entry
	c.next = (c.next + 1) % fastIntUpdateCacheCap
	c.mu.Unlock()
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
	if p == nil || p.backend != nil || p.session == nil || p.session.conn == nil ||
		p.closed || p.statement == nil {
		return 0, false, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return 0, false, nil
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
		return 0, false, nil
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindUpdate || s.tree.Update == nil {
		return 0, false, nil
	}
	upd := s.tree.Update
	if upd.Returning != nil || len(upd.OrderBy) != 0 ||
		upd.Limit != nil || len(upd.Assignments) != 1 ||
		upd.Filter == nil || upd.Filter.Where == nil || len(upd.Filter.From) != 1 ||
		upd.Filter.From[0].Kind != sqlast.RelationTable ||
		paramCount < 1 || paramCount > 2 {
		return 0, false, nil
	}
	db := c.db
	if db == nil {
		return 0, false, nil
	}

	assign := &upd.Assignments[0]
	targetCol := assign.Column
	if targetCol == "" {
		return 0, false, nil
	}

	tableName := upd.Table
	var tbl *table
	var col *durable.Table
	var pkKey []byte
	var keyStr string
	var fieldKey []byte
	var op durable.FieldDeltaOp
	var operand int64
	for {
		db.mu.RLock()
		if db.closed || db.catalogNeedsSettleLocked() {
			db.mu.RUnlock()
			return 0, false, nil
		}
		tbl = db.tables[tableName]
		if tbl == nil || tbl.collection == nil || tbl.meta == nil || tbl.isColumnar() {
			db.mu.RUnlock()
			return 0, false, nil
		}
		if db.hasReferencingForeignKeysLocked(tableName) ||
			(db.rangeIdx != nil && db.rangeIdx.hasExcludes(tableName)) {
			db.mu.RUnlock()
			return 0, false, nil
		}
		epoch := db.layoutEpoch.Load()
		entry, cached := fastIntUpdateCache.lookup(tableName, targetCol, tbl.meta, epoch, tbl)
		if !cached {
			var ok bool
			entry, ok = validateFastIntUpdateCol(tableName, targetCol, tbl, epoch)
			if !ok {
				db.mu.RUnlock()
				return 0, false, nil
			}
			fastIntUpdateCache.store(entry)
		}
		var pkParamIdx int
		var ok bool
		op, pkParamIdx, operand, ok = matchFastIntUpdateOperands(upd, assign, entry, params, paramCount)
		if !ok {
			db.mu.RUnlock()
			return 0, false, nil
		}
		pkKey = orderedkey.AppendInt64Ascending(c.pointKeyRaw[:0], params[pkParamIdx])
		c.pointKeyRaw = pkKey
		if len(pkKey) == 0 {
			db.mu.RUnlock()
			return 0, false, nil
		}
		keyStr = byteview.String(pkKey)
		waitCh, acquired := tryAcquireInflightKey(tbl, keyStr)
		if !acquired {
			db.mu.RUnlock()
			if ctx != nil {
				select {
				case <-waitCh:
				case <-ctx.Done():
					return 0, false, ctx.Err()
				}
			} else {
				<-waitCh
			}
			continue
		}
		col = tbl.collection
		fieldKey = entry.fieldKey
		db.mu.RUnlock()
		break
	}
	h, updated, derr := col.UpdateJSONIntFieldDirect(pkKey, fieldKey, op, operand)
	drainNow := false
	if h && updated && derr == nil {
		db.mu.RLock()
		if !db.closed && db.tables[tableName] == tbl && !tbl.conflicts.recordWriteNoActiveAtomic() {
			drainNow = enqueuePendingConflict(db, tableName, tbl, string(pkKey), nil, 0)
		}
		db.mu.RUnlock()
	}
	if drainNow {
		db.mu.Lock()
		db.drainPendingConflictsLocked()
		db.mu.Unlock()
	}
	releaseInflightKey(tbl, keyStr)
	if !h || derr != nil {
		return 0, false, derr
	}
	if updated {
		return 1, true, nil
	}
	return 0, true, nil
}

// ExecDirectPGv3Int64Batch executes K eligible single-PK integer-field UPDATEs
// of the same prepared statement in one durable field-delta wave (one overlay
// prepareBatch, one sorted compact binary field-delta WAL batch record, one
// DataSync, and one snapshotGate fence), storing exact per-op affected row
// counts into outAffected[:len(params)].
//
// Runs with 0 allocs/op warm for batches up to 16 ops. If all ops are
// ineligible before execution, returns handled=false with zero side effects.
// If only a subset falls back (e.g. int64 overflow on one row), each remaining
// op is executed individually via p.Exec so callers observe exact per-op
// semantics and errors without double-applying committed siblings.
func (p *Prepared) ExecDirectPGv3Int64Batch(
	ctx context.Context,
	params [][2]int64,
	paramCount int,
	outAffected []int64,
) (handled bool, err error) {
	k := len(params)
	if k == 0 {
		return true, nil
	}
	if len(outAffected) < k {
		return false, nil
	}
	if k == 1 {
		aff, h, execErr := p.ExecDirectPGv3Int64(ctx, params[0], paramCount)
		outAffected[0] = aff
		return h, execErr
	}
	if p == nil || p.backend != nil || p.session == nil || p.session.conn == nil ||
		p.closed || p.statement == nil {
		return false, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return false, nil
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
		return false, nil
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindUpdate || s.tree.Update == nil {
		return false, nil
	}
	upd := s.tree.Update
	if upd.Returning != nil || len(upd.OrderBy) != 0 ||
		upd.Limit != nil || len(upd.Assignments) != 1 ||
		upd.Filter == nil || upd.Filter.Where == nil || len(upd.Filter.From) != 1 ||
		upd.Filter.From[0].Kind != sqlast.RelationTable ||
		paramCount < 1 || paramCount > 2 {
		return false, nil
	}
	db := c.db
	if db == nil {
		return false, nil
	}
	assign := &upd.Assignments[0]
	targetCol := assign.Column
	if targetCol == "" {
		return false, nil
	}
	tableName := upd.Table

	const inlineCap = 16
	var (
		scratch     *fastIntUpdateBatchScratch
		ops         []durable.FieldDeltaBatchOp
		keyStrs     []string
		lockKeys    []string
		tbl         *table
		col         *durable.Table
		acquiredCnt int
	)
	if k <= inlineCap {
		scratch = fastIntUpdateBatchPool.Get().(*fastIntUpdateBatchScratch)
		defer func() {
			clear(scratch.ops[:k])
			clear(scratch.keyStrs[:k])
			clear(scratch.lockKeys[:k])
			fastIntUpdateBatchPool.Put(scratch)
		}()
		ops = scratch.ops[:k]
		keyStrs = scratch.keyStrs[:k]
		lockKeys = scratch.lockKeys[:0]
	} else {
		ops = make([]durable.FieldDeltaBatchOp, k)
		keyStrs = make([]string, k)
		lockKeys = make([]string, 0, k)
	}

	var extraKeys [][]byte
	for {
		lockKeys = lockKeys[:0]
		acquiredCnt = 0
		db.mu.RLock()
		if db.closed || db.catalogNeedsSettleLocked() {
			db.mu.RUnlock()
			return false, nil
		}
		tbl = db.tables[tableName]
		if tbl == nil || tbl.collection == nil || tbl.meta == nil || tbl.isColumnar() {
			db.mu.RUnlock()
			return false, nil
		}
		if db.hasReferencingForeignKeysLocked(tableName) ||
			(db.rangeIdx != nil && db.rangeIdx.hasExcludes(tableName)) {
			db.mu.RUnlock()
			return false, nil
		}
		epoch := db.layoutEpoch.Load()
		entry, cached := fastIntUpdateCache.lookup(tableName, targetCol, tbl.meta, epoch, tbl)
		if !cached {
			var ok bool
			entry, ok = validateFastIntUpdateCol(tableName, targetCol, tbl, epoch)
			if !ok {
				db.mu.RUnlock()
				return false, nil
			}
			fastIntUpdateCache.store(entry)
		}
		for i := range k {
			op, pkParamIdx, operand, ok := matchFastIntUpdateOperands(upd, assign, entry, params[i], paramCount)
			if !ok {
				db.mu.RUnlock()
				return false, nil
			}
			var pkKey []byte
			if i < inlineCap {
				pkKey = orderedkey.AppendInt64Ascending(scratch.keys[i][:0], params[i][pkParamIdx])
			} else {
				if extraKeys == nil {
					extraKeys = make([][]byte, k-inlineCap)
				}
				pkKey = orderedkey.AppendInt64Ascending(extraKeys[i-inlineCap][:0], params[i][pkParamIdx])
				extraKeys[i-inlineCap] = pkKey
			}
			if len(pkKey) == 0 {
				db.mu.RUnlock()
				return false, nil
			}
			ks := byteview.String(pkKey)
			ops[i] = durable.FieldDeltaBatchOp{
				Key:      pkKey,
				FieldKey: entry.fieldKey,
				Op:       op,
				Operand:  operand,
			}
			keyStrs[i] = ks
			lockKeys = append(lockKeys, ks)
		}
		// Acquire unique keys in ascending order so concurrent batches cannot deadlock.
		slices.Sort(lockKeys)
		var waitCh <-chan struct{}
		for i := range lockKeys {
			if i > 0 && lockKeys[i] == lockKeys[i-1] {
				continue
			}
			w, ok := tryAcquireInflightKey(tbl, lockKeys[i])
			if !ok {
				waitCh = w
				break
			}
			lockKeys[acquiredCnt] = lockKeys[i]
			acquiredCnt++
		}
		if waitCh != nil {
			for j := acquiredCnt - 1; j >= 0; j-- {
				releaseInflightKey(tbl, lockKeys[j])
			}
			db.mu.RUnlock()
			if ctx != nil {
				select {
				case <-waitCh:
				case <-ctx.Done():
					return false, ctx.Err()
				}
			} else {
				<-waitCh
			}
			continue
		}
		col = tbl.collection
		db.mu.RUnlock()
		break
	}

	batchErr := col.UpdateJSONIntFieldDirectBatch(ops)
	drainNow := false
	anyHandled := false
	anyUnhandled := false
	db.mu.RLock()
	active := !db.closed && db.tables[tableName] == tbl
	for i := range k {
		if ops[i].Handled {
			anyHandled = true
			if ops[i].Updated && ops[i].Err == nil && active {
				if !tbl.conflicts.recordWriteNoActiveAtomic() {
					if enqueuePendingConflict(db, tableName, tbl, string(ops[i].Key), nil, 0) {
						drainNow = true
					}
				}
			}
		} else {
			anyUnhandled = true
		}
	}
	db.mu.RUnlock()
	if drainNow {
		db.mu.Lock()
		db.drainPendingConflictsLocked()
		db.mu.Unlock()
	}
	for j := acquiredCnt - 1; j >= 0; j-- {
		releaseInflightKey(tbl, lockKeys[j])
	}

	if !anyHandled {
		return false, batchErr
	}
	for i := range k {
		if ops[i].Err != nil {
			return false, ops[i].Err
		}
		if ops[i].Handled {
			if ops[i].Updated {
				outAffected[i] = 1
			} else {
				outAffected[i] = 0
			}
		}
	}
	if anyUnhandled {
		for i := range k {
			if ops[i].Handled {
				continue
			}
			var vals []any
			if paramCount == 1 {
				vals = []any{params[i][0]}
			} else {
				vals = []any{params[i][0], params[i][1]}
			}
			res, execErr := p.Exec(ctx, vals)
			if execErr != nil {
				return true, execErr
			}
			outAffected[i] = res.RowsAffected
		}
	}
	return true, nil
}

type fastIntUpdateBatchScratch struct {
	ops      [16]durable.FieldDeltaBatchOp
	keys     [16][32]byte
	keyStrs  [16]string
	lockKeys [16]string
}

var fastIntUpdateBatchPool = sync.Pool{
	New: func() any { return new(fastIntUpdateBatchScratch) },
}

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

	var pkOK, colOK bool
	canonicalCol := col
	colLower := strings.ToLower(col)
	for fi := range meta.Schema.Fields {
		f := &meta.Schema.Fields[fi]
		if f.Path == pkPath {
			if !isFastIntSQLType(f.SQLType) {
				return fastIntUpdateColEntry{}, false
			}
			pkOK = true
			continue
		}
		if len(f.Path) >= 2 && f.Path[0] == '/' && strings.EqualFold(f.Path[1:], col) {
			if f.GeneratedExpr != "" || !f.Required || !isFastIntSQLType(f.SQLType) {
				return fastIntUpdateColEntry{}, false
			}
			colOK = true
			canonicalCol = f.Path[1:]
			colLower = strings.ToLower(canonicalCol)
			continue
		}
		if f.GeneratedExpr != "" && exprMentionsIdentFold(f.GeneratedExpr, colLower) {
			return fastIntUpdateColEntry{}, false
		}
	}
	if !pkOK || !colOK {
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
		meta:     meta,
		epoch:    epoch,
		tbl:      tbl,
	}, true
}

func matchFastIntUpdateOperands(
	upd *sqlast.UpdateStmt,
	assign *sqlast.UpdateAssignment,
	entry fastIntUpdateColEntry,
	params [2]int64,
	paramCount int,
) (op durable.FieldDeltaOp, pkParamIdx int, operand int64, ok bool) {
	where := upd.Filter.Where
	if where.Kind != sqlast.ExprCompare || where.Op != sqlast.OpEq ||
		where.Subquery != nil || where.Path == nil || where.RightPath != nil {
		return 0, 0, 0, false
	}
	var pbuf [128]byte
	if string(where.Path.AppendPointer(pbuf[:0])) != entry.pkPath {
		return 0, 0, 0, false
	}
	if where.Value.Kind != sqlast.OperandParam || where.Value.Ordinal < 0 || where.Value.Ordinal >= paramCount {
		return 0, 0, 0, false
	}
	pkParamIdx = where.Value.Ordinal

	switch assign.Value.Kind {
	case sqlast.OperandParam:
		if assign.Value.Ordinal < 0 || assign.Value.Ordinal >= paramCount {
			return 0, 0, 0, false
		}
		if max(pkParamIdx, assign.Value.Ordinal)+1 != paramCount {
			return 0, 0, 0, false
		}
		return durable.FieldDeltaSetInt64, pkParamIdx, params[assign.Value.Ordinal], true
	case sqlast.OperandNumber:
		if pkParamIdx+1 != paramCount {
			return 0, 0, 0, false
		}
		v, err := strconv.ParseInt(assign.Value.Text, 10, 64)
		if err != nil {
			return 0, 0, 0, false
		}
		return durable.FieldDeltaSetInt64, pkParamIdx, v, true
	case sqlast.OperandExpression:
		expr := assign.Expr
		if expr == nil || expr.Kind != sqlast.ScalarBinary ||
			(expr.Op != sqlast.ScalarAdd && expr.Op != sqlast.ScalarSubtract) {
			return 0, 0, 0, false
		}
		if expr.Left == nil || expr.Left.Kind != sqlast.ScalarPath || expr.Left.Path == nil {
			return 0, 0, 0, false
		}
		var lpbuf [128]byte
		if string(expr.Left.Path.AppendPointer(lpbuf[:0])) != entry.colPath {
			return 0, 0, 0, false
		}
		if expr.Right == nil || expr.Right.Kind != sqlast.ScalarLiteral {
			return 0, 0, 0, false
		}
		rhs := expr.Right.Value
		switch rhs.Kind {
		case sqlast.OperandNumber:
			if pkParamIdx+1 != paramCount {
				return 0, 0, 0, false
			}
			delta, err := strconv.ParseInt(rhs.Text, 10, 64)
			if err != nil {
				return 0, 0, 0, false
			}
			if expr.Op == sqlast.ScalarSubtract {
				if delta == math.MinInt64 {
					return 0, 0, 0, false
				}
				delta = -delta
			}
			return durable.FieldDeltaAddInt64, pkParamIdx, delta, true
		case sqlast.OperandParam:
			if expr.Op != sqlast.ScalarAdd || rhs.Ordinal < 0 || rhs.Ordinal >= paramCount {
				return 0, 0, 0, false
			}
			if max(pkParamIdx, rhs.Ordinal)+1 != paramCount {
				return 0, 0, 0, false
			}
			return durable.FieldDeltaAddInt64, pkParamIdx, params[rhs.Ordinal], true
		default:
			return 0, 0, 0, false
		}
	default:
		return 0, 0, 0, false
	}
}

func isFastIntSQLType(sqlType string) bool {
	switch strings.ToLower(strings.TrimSpace(sqlType)) {
	case "int", "integer", "int4", "bigint", "int8", "smallint", "int2":
		return true
	default:
		return false
	}
}

func exprMentionsIdentFold(expr, targetLower string) bool {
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
		if strings.EqualFold(expr[start:i], targetLower) {
			return true
		}
	}
	return false
}
