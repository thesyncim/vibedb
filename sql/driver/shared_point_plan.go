package driver

import (
	"context"
	"encoding/binary"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
)

const pgDirectOIDUnknown = int32(705)

// connPointScratch holds per-connection, single-consumer scratch storage so
// concurrent sessions execute immutable *SharedPointPlan templates lock-free
// with 0 warm heap allocations.
type connPointScratch struct {
	batch  columnbatch.Batch
	vals   []durable.PointFieldValue
	projSc durable.PointFieldScratch
	text   []byte
	cols   []*directColumnarCol
}

func (cs *connPointScratch) ensureVals(n int) []durable.PointFieldValue {
	if cap(cs.vals) < n {
		cs.vals = make([]durable.PointFieldValue, n)
	}
	return cs.vals[:n]
}

func (cs *connPointScratch) ensureCols(n int) []*directColumnarCol {
	if cap(cs.cols) < n {
		cs.cols = make([]*directColumnarCol, n)
	}
	return cs.cols[:n]
}

// SharedPointPlan is a 100% immutable, concurrency-safe point-lookup template
// shared across all sessions and connections within one catalogLayoutEpoch.
// Mutable decode buffers live exclusively on each connection's connPointScratch.
type SharedPointPlan struct {
	epoch       *catalogLayoutEpoch
	table       *durable.Table
	slabTableID uint64
	cSchema     *query.ColumnarSchema

	columnar  bool
	isInt64PK bool
	int64Kind uint8 // directValue* for single int64 PK
	int64Lit  int64

	hasComp bool
	comp    compositePKPlan

	rowKeyPath string
	projCols   []string
	fetchCols  []int // sorted physical columns for columnar GetColumnarStatusInto
	projPos    []int // index in fetchCols for each projected output column
	pkPos      int   // index in fetchCols for int64 PK (-1 when absent or composite)

	params        int
	paramOrder    []int
	paramInputs   int
	rbacChecks    []rbacRequirement
	rbacSuperuser bool
	rbacAction    string
}

func (sp *SharedPointPlan) numInput() int {
	if sp.paramInputs > 0 {
		return sp.paramInputs
	}
	return sp.params
}

func (sp *SharedPointPlan) checkPositionalCount(got int) bool {
	return got == sp.params
}

func (sp *SharedPointPlan) buildColumnarMeta(cSchema *query.ColumnarSchema, whereKey string, projCols []string) bool {
	if cSchema == nil || len(cSchema.Columns) == 0 || len(projCols) == 0 {
		return false
	}
	whereIdx := -1
	if whereKey != "" {
		whereIdx = cSchema.IndexOf(whereKey)
		if whereIdx < 0 || whereIdx >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[whereIdx]) {
			return false
		}
	}
	fetch := make([]int, 0, len(projCols)+1)
	if whereIdx >= 0 {
		fetch = append(fetch, whereIdx)
	}
	projPhys := make([]int, len(projCols))
	for i, name := range projCols {
		idx := cSchema.IndexOf(name)
		if idx < 0 || idx >= len(cSchema.Types) || !isDirectColumnarTypeSupported(cSchema.Types[idx]) {
			return false
		}
		projPhys[i] = idx
		if !slices.Contains(fetch, idx) {
			fetch = append(fetch, idx)
		}
	}
	slices.Sort(fetch)
	projPos := make([]int, len(projPhys))
	for i, phys := range projPhys {
		projPos[i] = slices.Index(fetch, phys)
	}
	pkPos := -1
	if whereIdx >= 0 {
		pkPos = slices.Index(fetch, whereIdx)
	}
	sp.cSchema = cSchema
	sp.fetchCols = fetch
	sp.projPos = projPos
	sp.pkPos = pkPos
	return true
}

// PublishedCatalogEpoch returns the database's published layout epoch version
// only when the session has no temp-table state, no active transaction DDL, no
// custom WASM functions, and no memory-backed catalog. Returning 0 instructs
// callers (such as pgwire's server-wide wireMetaCache) to bypass shared caches.
func (s *Session) PublishedCatalogEpoch() uint64 {
	if s == nil || s.live() != nil || s.conn == nil {
		return 0
	}
	c := s.conn
	if c.db == nil || c.db.closedAtomic.Load() || c.memory != nil || c.tempEpoch() != 0 {
		return 0
	}
	if c.tx != nil && c.tx.ddl != nil {
		return 0
	}
	if c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0 {
		return 0
	}
	epoch := c.db.layoutEpoch.Load()
	if epoch == nil {
		return 0
	}
	if c.tx != nil && c.pinnedLayoutToken() != epoch.identity {
		return 0
	}
	return epoch.version
}

// SharedPointPlan returns an immutable, concurrency-safe point-lookup template
// when p is a reusable idle single-PK or composite-PK direct point SELECT.
// Returns nil when p is ineligible.
func (p *Prepared) SharedPointPlan() *SharedPointPlan {
	if p == nil || p.backend != nil || p.closed || p.statement == nil ||
		p.session == nil || p.session.conn == nil || !p.LayoutCurrent() {
		return nil
	}
	s := p.statement
	c := p.session.conn
	if !s.directIdleEligible || c.db == nil || c.db.closedAtomic.Load() ||
		c.memory != nil || c.tempEpoch() != 0 || s.computed != nil ||
		s.outputProcedure() != nil ||
		(c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return nil
	}
	epoch := c.db.layoutEpoch.Load()
	if epoch == nil || epoch.identity != p.layout {
		return nil
	}
	if sp := s.sharedPoint.Load(); sp != nil && sp.epoch == epoch {
		return sp
	}

	var sp *SharedPointPlan
	if d := s.directRead(); d != nil && d.bounds == nil && !d.countAll && d.table != nil && len(d.cols) > 0 {
		sp = &SharedPointPlan{
			epoch:         epoch,
			table:         d.table,
			columnar:      d.col != nil,
			isInt64PK:     true,
			int64Kind:     d.valueKind,
			rowKeyPath:    d.key,
			projCols:      slices.Clone(d.cols),
			params:        s.params,
			paramOrder:    slices.Clone(s.paramOrder),
			paramInputs:   s.paramInputs,
			rbacChecks:    slices.Clone(s.rbacChecks),
			rbacSuperuser: s.rbacSuperuser,
			rbacAction:    s.rbacAction,
		}
		if d.valueKind == directValueLiteral {
			if lit, ok := extractInt64OperandRaw(d.value, [2]int64{}, 0); ok {
				sp.int64Lit = lit
			} else {
				sp = nil
			}
		}
		if sp != nil {
			if sp.columnar {
				sp.slabTableID = d.col.tableID
				if !sp.buildColumnarMeta(d.col.cSchema, d.key, sp.projCols) {
					sp = nil
				}
			} else {
				sp.pkPos = -1
			}
		}
	}
	if sp == nil {
		if dp := s.bindDirectPointPlan(c.db); dp != nil && dp.table != nil && len(dp.projCols) > 0 {
			sp = &SharedPointPlan{
				epoch:         epoch,
				table:         dp.table,
				columnar:      dp.columnar,
				hasComp:       true,
				comp:          dp.comp,
				projCols:      slices.Clone(dp.projCols),
				params:        s.params,
				paramOrder:    slices.Clone(s.paramOrder),
				paramInputs:   s.paramInputs,
				rbacChecks:    slices.Clone(s.rbacChecks),
				rbacSuperuser: s.rbacSuperuser,
				rbacAction:    s.rbacAction,
				pkPos:         -1,
			}
			if dp.comp.arity == 1 && dp.comp.cols[0].kind == pkKindInt64 &&
				dp.comp.cols[0].paramIdx >= 0 && dp.comp.cols[0].paramIdx <= 1 {
				sp.isInt64PK = true
				if dp.comp.cols[0].paramIdx == 0 {
					sp.int64Kind = directValueParam0
				} else {
					sp.int64Kind = directValueParam1
				}
			}
			if sp.columnar {
				if tl, ok := epoch.tableLayout(s.query.Table()); ok && tl.incarnation != nil {
					sp.slabTableID = tl.incarnation.ensureSlabTableID()
					if !sp.buildColumnarMeta(tl.incarnation.columnarSchema, "", sp.projCols) {
						sp = nil
					}
				} else {
					sp = nil
				}
			}
		}
	}
	if sp != nil {
		s.sharedPoint.Store(sp)
	}
	return sp
}

func (s *Session) checkSharedPointPreflight(
	ctx context.Context,
	sp *SharedPointPlan,
	colOIDs []int32,
	formats []int16,
) (*conn, bool, error) {
	if s == nil || sp == nil || s.conn == nil || s.state != SessionIdle || s.current != nil {
		return nil, false, nil
	}
	c := s.conn
	db := c.db
	if db == nil || db.closedAtomic.Load() || c.memory != nil ||
		c.tx != nil || c.inExplicitTransaction() || c.clock.depth != 0 ||
		c.tempEpoch() != 0 || c.open || c.pointExecution() != nil ||
		c.exec.Options.Graph != nil ||
		(db.wasmFuncs != nil && db.wasmFuncs.Count() != 0) {
		return nil, false, nil
	}
	if db.layoutEpoch.Load() != sp.epoch {
		return nil, false, nil
	}
	if len(colOIDs) != len(sp.projCols) {
		return nil, false, nil
	}
	if _, ok := validatePGDirectWireShape(colOIDs, formats); !ok {
		return nil, false, nil
	}
	if c.usable(ctx) != nil {
		return nil, false, nil
	}
	if err := checkRBACRequirements(c, sp.rbacChecks, sp.rbacSuperuser, sp.rbacAction); err != nil {
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	return c, true, nil
}

func (sp *SharedPointPlan) tryColumnarSlabPoint(
	c *conn,
	dst []byte,
	target int64,
	colOIDs []int32,
	formats []int16,
) ([]byte, int64, bool) {
	if !sp.columnar || sp.pkPos < 0 || sp.slabTableID == 0 {
		return dst, 0, false
	}
	cs := c.db.colSlabs.Load()
	if cs == nil {
		return dst, 0, false
	}
	cols := c.pointScratch.ensureCols(len(sp.fetchCols))
	rows, ok := cs.peekAll(sp.slabTableID, sp.table.Generation(), sp.fetchCols, cols, true, sp.pkPos)
	if !ok {
		return dst, 0, false
	}
	pks := cols[sp.pkPos].ints[:rows]
	idx := searchInt64GE(pks, target)
	if idx >= rows || pks[idx] != target {
		return dst, 0, true
	}
	cc := directColumnarCache{
		rows:    rows,
		projPos: sp.projPos,
		cols:    cols,
	}
	out, encOK := cc.appendRow(dst, idx, colOIDs, formats)
	if !encOK {
		return dst, 0, false
	}
	return out, 1, true
}

func (sp *SharedPointPlan) execKey(
	c *conn,
	dst []byte,
	key []byte,
	colOIDs []int32,
	formats []int16,
) ([]byte, int64, bool) {
	if sp.columnar {
		status, err := sp.table.GetColumnarStatusInto(key, sp.fetchCols, &c.pointScratch.batch)
		if err != nil {
			return dst, 0, false
		}
		switch status {
		case durable.PointAbsent:
			return dst, 0, true
		case durable.PointHit:
			out, ok := appendColumnarBatchRowPGv3(dst, &c.pointScratch.batch, sp.projPos, colOIDs, formats)
			if !ok {
				return dst, 0, false
			}
			return out, 1, true
		default:
			return dst, 0, false
		}
	}
	vals := c.pointScratch.ensureVals(len(sp.projCols))
	_, status, err := sp.table.ProjectPointFieldsStatus(key, sp.rowKeyPath, sp.projCols, vals, &c.pointScratch.projSc)
	if err != nil {
		return dst, 0, false
	}
	switch status {
	case durable.PointAbsent:
		return dst, 0, true
	case durable.PointHit:
		return appendCompactPointRowPGv3WithBuf(dst, vals, colOIDs, formats, &c.pointScratch.text)
	default:
		return dst, 0, false
	}
}

// ExecSharedPointPGv3Int64 executes an immutable single-int64-PK SharedPointPlan
// concurrently with zero locks and zero warm heap allocations.
func (s *Session) ExecSharedPointPGv3Int64(
	ctx context.Context,
	sp *SharedPointPlan,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	params [2]int64,
	paramCount int,
) (written []byte, rows int64, handled bool, err error) {
	if sp == nil || !sp.isInt64PK || !sp.checkPositionalCount(paramCount) {
		return dst, 0, false, nil
	}
	c, ok, cerr := s.checkSharedPointPreflight(ctx, sp, colOIDs, formats)
	if cerr != nil {
		return dst, 0, true, cerr
	}
	if !ok {
		return dst, 0, false, nil
	}
	var target int64
	switch sp.int64Kind {
	case directValueParam0:
		if paramCount < 1 {
			return dst, 0, false, nil
		}
		target = params[0]
	case directValueParam1:
		if paramCount < 2 {
			return dst, 0, false, nil
		}
		target = params[1]
	case directValueLiteral:
		target = sp.int64Lit
	default:
		return dst, 0, false, nil
	}
	if sp.columnar {
		if out, n, hit := sp.tryColumnarSlabPoint(c, dst, target, colOIDs, formats); hit {
			return out, n, true, nil
		}
	}
	var keyBuf [16]byte
	key := orderedkey.AppendInt64Ascending(keyBuf[:0], target)
	out, n, handled := sp.execKey(c, dst, key, colOIDs, formats)
	return out, n, handled, nil
}

func parseSharedWireParamInt64(p *DirectWireParam) (int64, bool) {
	if p == nil || p.IsNull {
		return 0, false
	}
	if p.Format == 1 {
		switch p.OID {
		case pgDirectOIDInt2:
			if len(p.Raw) != 2 {
				return 0, false
			}
			return int64(int16(binary.BigEndian.Uint16(p.Raw))), true
		case pgDirectOIDInt4:
			if len(p.Raw) != 4 {
				return 0, false
			}
			return int64(int32(binary.BigEndian.Uint32(p.Raw))), true
		case pgDirectOIDInt8:
			if len(p.Raw) != 8 {
				return 0, false
			}
			return int64(binary.BigEndian.Uint64(p.Raw)), true
		default:
			return 0, false
		}
	}
	if p.Format != 0 {
		return 0, false
	}
	switch p.OID {
	case 0, pgDirectOIDUnknown, pgDirectOIDInt2, pgDirectOIDInt4, pgDirectOIDInt8:
	default:
		return 0, false
	}
	v, err := strconv.ParseInt(byteview.String(p.Raw), 10, 64)
	if err != nil {
		return 0, false
	}
	switch p.OID {
	case pgDirectOIDInt2:
		if v < math.MinInt16 || v > math.MaxInt16 {
			return 0, false
		}
	case pgDirectOIDInt4:
		if v < math.MinInt32 || v > math.MaxInt32 {
			return 0, false
		}
	}
	return v, true
}

// ExecSharedPointPGv3Params executes an immutable single- or composite-PK
// SharedPointPlan directly from zero-copy wire parameter spans with zero locks
// and zero warm heap allocations.
func (s *Session) ExecSharedPointPGv3Params(
	ctx context.Context,
	sp *SharedPointPlan,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	params *[DirectWireMaxParams]DirectWireParam,
	paramCount int,
) (written []byte, rows int64, handled bool, err error) {
	if sp == nil || params == nil || paramCount < 0 || paramCount > DirectWireMaxParams {
		return dst, 0, false, nil
	}
	if !sp.hasComp {
		if !sp.isInt64PK || !sp.checkPositionalCount(paramCount) {
			return dst, 0, false, nil
		}
		var iParams [2]int64
		if paramCount >= 1 {
			if params[0].IsNull {
				if paramCount >= 2 && !params[1].IsNull {
					if _, ok := parseSharedWireParamInt64(&params[1]); !ok {
						return dst, 0, false, nil
					}
				}
				if _, ok, cerr := s.checkSharedPointPreflight(ctx, sp, colOIDs, formats); cerr != nil {
					return dst, 0, true, cerr
				} else if !ok {
					return dst, 0, false, nil
				}
				return dst, 0, true, nil
			}
			v, ok := parseSharedWireParamInt64(&params[0])
			if !ok {
				return dst, 0, false, nil
			}
			iParams[0] = v
		}
		if paramCount >= 2 {
			v, ok := parseSharedWireParamInt64(&params[1])
			if !ok {
				return dst, 0, false, nil
			}
			iParams[1] = v
		}
		return s.ExecSharedPointPGv3Int64(ctx, sp, dst, colOIDs, formats, iParams, paramCount)
	}
	if !sp.checkPositionalCount(paramCount) {
		return dst, 0, false, nil
	}
	c, ok, cerr := s.checkSharedPointPreflight(ctx, sp, colOIDs, formats)
	if cerr != nil {
		return dst, 0, true, cerr
	}
	if !ok {
		return dst, 0, false, nil
	}
	var keyBuf [512]byte
	key, isNull, encOK := sp.comp.encodeFromWireParams(keyBuf[:0], params, paramCount)
	if !encOK {
		return dst, 0, false, nil
	}
	if isNull {
		return dst, 0, true, nil
	}
	out, n, handled := sp.execKey(c, dst, key, colOIDs, formats)
	return out, n, handled, nil
}
