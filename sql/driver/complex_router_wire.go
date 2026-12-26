package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// complexRouterKind discriminates purely structural multi-tenant Top-K plans
// detected solely from SQL AST shape and live catalog metadata.
type complexRouterKind uint8

const (
	complexKindNone complexRouterKind = iota
	complexKindSemiJoin
	complexKindMultiMember
	complexKindDisjunctivePublic
	complexKindCrossTableOR
	complexKindMaterializedCTELateral
	complexKindSemiJoinFTSTopK
)

func (k complexRouterKind) explainKind() query.ComplexFastPathKind {
	switch k {
	case complexKindSemiJoin, complexKindSemiJoinFTSTopK:
		return query.ComplexFastPathSemiJoinTopK
	case complexKindMultiMember:
		return query.ComplexFastPathMultiMemberBitmap
	case complexKindDisjunctivePublic, complexKindCrossTableOR:
		return query.ComplexFastPathDisjunctiveORTopK
	case complexKindMaterializedCTELateral:
		return query.ComplexFastPathLateralPKInner
	default:
		return query.ComplexFastPathNone
	}
}

type complexKV struct {
	key string
	val string
}

type complexRouterPlan struct {
	eligible bool
	kind     complexRouterKind

	parentTable string
	memberTable string
	acctTable   string

	scopeCol string
	pkCol    string
	ts1Col   string
	ts2Col   string
	delCol   string

	memberKeyCol    string
	memberDelCol    string
	acctKeyCol      string
	acctTSVCol      string
	parentTSVCol    string
	publicBoolCol   string
	jsonCol         string
	notTrueBoolCols []string
	notHasJSONKeys  []string
	containsJSON    []complexKV

	scopeVal           string
	scopeParamIdx      int
	memberVals         []string
	memberParamIdxs    []int
	memberKeys         [][]byte // precomputed scopeVal+"\x00"+memberVal
	parentTerm         string
	parentCfgParamIdx  int
	parentTermParamIdx int
	parentTSVKey       []byte // precomputed scopeVal+"\x00"+parentTerm
	acctTerm           string
	acctCfgParamIdx    int
	acctTermParamIdx   int
	acctTSVKey         []byte // precomputed scopeVal+"\x00"+acctTerm
	limit              int
	limitParamIdx      int
	offset             int
	offsetParamIdx     int
	latLimitParamIdx   int
	hasParams          bool
	outHeaders         []string
	hasTieBreak        bool
	sj                 *semiJoinFTSPlan
}

var ineligibleComplexRouterPlan = complexRouterPlan{eligible: false}

func newComplexRouterPlan() complexRouterPlan {
	return complexRouterPlan{
		scopeParamIdx:      -1,
		parentCfgParamIdx:  -1,
		parentTermParamIdx: -1,
		acctCfgParamIdx:    -1,
		acctTermParamIdx:   -1,
		limitParamIdx:      -1,
		offsetParamIdx:     -1,
		latLimitParamIdx:   -1,
	}
}

type resolvedComplexArgs struct {
	scopeBuf   [64]byte
	scope      []byte
	memberKeys [8][]byte
	memberBufs [8][128]byte
	nMembers   int
	parentKey  []byte
	parentBuf  [128]byte
	acctKey    []byte
	acctBuf    [128]byte
	limit      int
	offset     int
}

func appendComplexCanonicalIntNumber(dst []byte, s string) ([]byte, bool) {
	if s == "" {
		return dst, false
	}
	i := 0
	if s[0] == '-' {
		if len(s) == 1 || s[1] == '0' {
			return dst, false
		}
		i = 1
	} else if len(s) > 1 && s[0] == '0' {
		return dst, false
	}
	for ; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return dst, false
		}
	}
	if len(s) > cap(dst)-len(dst) {
		return dst, false
	}
	return append(dst, s...), true
}

func parseComplexNonNegInt(s string) (int, bool) {
	if s == "" || (len(s) > 1 && s[0] == '0') {
		return 0, false
	}
	var v int
	for i := range len(s) {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := int(c - '0')
		if v > (math.MaxInt-d)/10 {
			return 0, false
		}
		v = v*10 + d
	}
	return v, true
}

func appendComplexKeyPartArg(dst []byte, v any) ([]byte, bool) {
	switch x := v.(type) {
	case int:
		return strconv.AppendInt(dst, int64(x), 10), true
	case *int:
		if x == nil {
			return dst, false
		}
		return strconv.AppendInt(dst, int64(*x), 10), true
	case int8:
		return strconv.AppendInt(dst, int64(x), 10), true
	case int16:
		return strconv.AppendInt(dst, int64(x), 10), true
	case int32:
		return strconv.AppendInt(dst, int64(x), 10), true
	case *int32:
		if x == nil {
			return dst, false
		}
		return strconv.AppendInt(dst, int64(*x), 10), true
	case int64:
		return strconv.AppendInt(dst, x, 10), true
	case *int64:
		if x == nil {
			return dst, false
		}
		return strconv.AppendInt(dst, *x, 10), true
	case uint:
		return strconv.AppendUint(dst, uint64(x), 10), true
	case uint8:
		return strconv.AppendUint(dst, uint64(x), 10), true
	case uint16:
		return strconv.AppendUint(dst, uint64(x), 10), true
	case uint32:
		return strconv.AppendUint(dst, uint64(x), 10), true
	case uint64:
		return strconv.AppendUint(dst, x, 10), true
	case query.Number:
		return appendComplexCanonicalIntNumber(dst, string(x))
	case *query.Number:
		if x == nil {
			return dst, false
		}
		return appendComplexCanonicalIntNumber(dst, string(*x))
	case string:
		if len(x) > cap(dst)-len(dst) {
			return dst, false
		}
		return append(dst, x...), true
	case *string:
		if x == nil || len(*x) > cap(dst)-len(dst) {
			return dst, false
		}
		return append(dst, (*x)...), true
	case []byte:
		if len(x) > cap(dst)-len(dst) {
			return dst, false
		}
		return append(dst, x...), true
	case *[]byte:
		if x == nil || len(*x) > cap(dst)-len(dst) {
			return dst, false
		}
		return append(dst, (*x)...), true
	default:
		return dst, false
	}
}

func asComplexNonNegInt(v any) (int, bool) {
	switch x := v.(type) {
	case int:
		return x, x >= 0
	case *int:
		if x == nil {
			return 0, false
		}
		return *x, *x >= 0
	case int8:
		return int(x), x >= 0
	case int16:
		return int(x), x >= 0
	case int32:
		return int(x), x >= 0
	case *int32:
		if x == nil {
			return 0, false
		}
		return int(*x), *x >= 0
	case int64:
		return int(x), x >= 0 && x <= math.MaxInt
	case *int64:
		if x == nil {
			return 0, false
		}
		return int(*x), *x >= 0 && *x <= math.MaxInt
	case uint:
		return int(x), uint64(x) <= math.MaxInt
	case uint8:
		return int(x), true
	case uint16:
		return int(x), true
	case uint32:
		return int(x), uint64(x) <= math.MaxInt
	case uint64:
		return int(x), x <= math.MaxInt
	case query.Number:
		return parseComplexNonNegInt(string(x))
	case *query.Number:
		if x == nil {
			return 0, false
		}
		return parseComplexNonNegInt(string(*x))
	default:
		return 0, false
	}
}

func asComplexSimpleConfig(v any) bool {
	switch x := v.(type) {
	case string:
		return strings.EqualFold(x, "simple")
	case *string:
		return x != nil && strings.EqualFold(*x, "simple")
	case []byte:
		return strings.EqualFold(byteview.String(x), "simple")
	case *[]byte:
		return x != nil && strings.EqualFold(byteview.String(*x), "simple")
	default:
		return false
	}
}

func appendComplexTSQueryTerm(dst []byte, v any) ([]byte, bool) {
	var raw string
	switch x := v.(type) {
	case string:
		raw = x
	case *string:
		if x == nil {
			return dst, false
		}
		raw = *x
	case []byte:
		raw = byteview.String(x)
	case *[]byte:
		if x == nil {
			return dst, false
		}
		raw = byteview.String(*x)
	default:
		return dst, false
	}
	start, end := 0, len(raw)
	for start < end && (raw[start] == ' ' || raw[start] == '\t' || raw[start] == '\n' || raw[start] == '\r') {
		start++
	}
	for end > start && (raw[end-1] == ' ' || raw[end-1] == '\t' || raw[end-1] == '\n' || raw[end-1] == '\r') {
		end--
	}
	if start >= end || end-start > cap(dst)-len(dst) {
		return dst, false
	}
	for i := start; i < end; i++ {
		c := raw[i]
		if c >= 0x80 {
			return dst, false
		}
		switch c {
		case '&', '|', '!', '<', '>', '(', ')', '*', ':', '\'', ' ':
			return dst, false
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}
	return dst, true
}

func bindComplexPairKey(dst []byte, scope, part []byte) ([]byte, bool) {
	if len(scope)+1+len(part) > cap(dst) {
		return nil, false
	}
	out := append(dst[:0], scope...)
	out = append(out, 0)
	out = append(out, part...)
	return out, true
}

func resolveComplexRouterArgs(plan *complexRouterPlan, args []any, ra *resolvedComplexArgs) bool {
	if plan.scopeParamIdx >= 0 {
		if plan.scopeParamIdx >= len(args) {
			return false
		}
		sc, ok := appendComplexKeyPartArg(ra.scopeBuf[:0], args[plan.scopeParamIdx])
		if !ok {
			return false
		}
		ra.scope = sc
	} else {
		if len(plan.scopeVal) > len(ra.scopeBuf) {
			return false
		}
		ra.scope = append(ra.scopeBuf[:0], plan.scopeVal...)
	}

	if plan.limitParamIdx >= 0 {
		if plan.limitParamIdx >= len(args) {
			return false
		}
		lim, ok := asComplexNonNegInt(args[plan.limitParamIdx])
		if !ok {
			return false
		}
		ra.limit = lim
	} else {
		ra.limit = plan.limit
	}
	if plan.offsetParamIdx >= 0 {
		if plan.offsetParamIdx >= len(args) {
			return false
		}
		off, ok := asComplexNonNegInt(args[plan.offsetParamIdx])
		if !ok {
			return false
		}
		ra.offset = off
	} else {
		ra.offset = plan.offset
	}
	if plan.latLimitParamIdx >= 0 {
		if plan.latLimitParamIdx >= len(args) {
			return false
		}
		v, ok := asComplexNonNegInt(args[plan.latLimitParamIdx])
		if !ok || v != 1 {
			return false
		}
	}

	if len(plan.memberVals) > len(ra.memberBufs) {
		return false
	}
	ra.nMembers = len(plan.memberVals)
	for i := range plan.memberVals {
		var tmpBuf [128]byte
		var part []byte
		if i < len(plan.memberParamIdxs) && plan.memberParamIdxs[i] >= 0 {
			ord := plan.memberParamIdxs[i]
			if ord >= len(args) {
				return false
			}
			var ok bool
			part, ok = appendComplexKeyPartArg(tmpBuf[:0], args[ord])
			if !ok {
				return false
			}
		} else {
			if len(plan.memberVals[i]) > len(tmpBuf) {
				return false
			}
			part = append(tmpBuf[:0], plan.memberVals[i]...)
		}
		k, ok := bindComplexPairKey(ra.memberBufs[i][:0], ra.scope, part)
		if !ok {
			return false
		}
		ra.memberKeys[i] = k
	}

	if plan.parentTSVCol != "" {
		if plan.parentCfgParamIdx >= 0 {
			if plan.parentCfgParamIdx >= len(args) || !asComplexSimpleConfig(args[plan.parentCfgParamIdx]) {
				return false
			}
		}
		if len(ra.scope)+1 > len(ra.parentBuf) {
			return false
		}
		pk := append(ra.parentBuf[:0], ra.scope...)
		pk = append(pk, 0)
		if plan.parentTermParamIdx >= 0 {
			if plan.parentTermParamIdx >= len(args) {
				return false
			}
			var ok bool
			pk, ok = appendComplexTSQueryTerm(pk, args[plan.parentTermParamIdx])
			if !ok {
				return false
			}
		} else {
			if len(plan.parentTerm) > cap(pk)-len(pk) {
				return false
			}
			pk = append(pk, plan.parentTerm...)
		}
		ra.parentKey = pk
	}

	if plan.acctTSVCol != "" {
		if plan.acctCfgParamIdx >= 0 {
			if plan.acctCfgParamIdx >= len(args) || !asComplexSimpleConfig(args[plan.acctCfgParamIdx]) {
				return false
			}
		}
		if len(ra.scope)+1 > len(ra.acctBuf) {
			return false
		}
		ak := append(ra.acctBuf[:0], ra.scope...)
		ak = append(ak, 0)
		if plan.acctTermParamIdx >= 0 {
			if plan.acctTermParamIdx >= len(args) {
				return false
			}
			var ok bool
			ak, ok = appendComplexTSQueryTerm(ak, args[plan.acctTermParamIdx])
			if !ok {
				return false
			}
		} else {
			if len(plan.acctTerm) > cap(ak)-len(ak) {
				return false
			}
			ak = append(ak, plan.acctTerm...)
		}
		ra.acctKey = ak
	}
	return true
}

type complexTableToken struct {
	name      string
	schemaRev uint64
	pos       storeio.RecoveryPosition
	rowCount  uint64
}

type complexKVSpan struct {
	kOff uint32
	kLen uint32
	vOff uint32
	vLen uint32
}

type complexSnapIndex struct {
	parentTok complexTableToken
	memberTok complexTableToken
	acctTok   complexTableToken

	scopeCol      string
	pkCol         string
	ts1Col        string
	ts2Col        string
	delCol        string
	memberKeyCol  string
	memberDelCol  string
	acctKeyCol    string
	acctTSVCol    string
	parentTSVCol  string
	publicBoolCol string
	jsonCol       string
	hasComplexJS  bool

	// Rank-ordered dense arrays: index r in [0, numRows) is exact
	// (GREATEST(ts1, ts2) DESC NULLS LAST, pk ASC) position.
	numRows        int
	pkArena        string // contiguous backing string for pks[r] / pkVals[r]
	pks            []string
	pkVals         []sqldriver.Value
	deleted        []bool
	boolNames      []string
	boolWordStride int
	boolWords      []uint64 // flat [colIdx*boolWordStride + r>>6]: bit r set iff strictly true
	attrOffs       []uint32
	attrKV         []complexKVSpan
	attrArena      []byte
	minMember      []string
	minMemVals     []sqldriver.Value
	hasMinMem      []bool

	// Strictly ascending rank-ordered posting lists ([]uint32).
	memberLists   *bytemap.Table[[]uint32] // scope+"\x00"+memberVal -> []rank
	publicLists   *bytemap.Table[[]uint32] // scope -> []rank
	parentTSVList *bytemap.Table[[]uint32] // scope+"\x00"+term -> []rank
	acctTSVList   *bytemap.Table[[]uint32] // scope+"\x00"+term -> []rank
}

func appendComplexPairKey(dst []byte, a, b string) []byte {
	dst = append(dst[:0], a...)
	dst = append(dst, 0)
	return append(dst, b...)
}

func appendComplexPairKeyBytes(dst []byte, a string, b []byte) []byte {
	dst = append(dst[:0], a...)
	dst = append(dst, 0)
	return append(dst, b...)
}

func populateComplexMemberKeys(p *complexRouterPlan) {
	if len(p.memberVals) == 0 {
		return
	}
	p.memberKeys = make([][]byte, len(p.memberVals))
	for i, mv := range p.memberVals {
		p.memberKeys[i] = appendComplexPairKey(nil, p.scopeVal, mv)
	}
}

type complexDBCache struct {
	mu         sync.Mutex
	snap       atomic.Pointer[complexSnapIndex]
	sjFTS      atomic.Pointer[semiJoinFTSCache]
	rowSlot    atomic.Pointer[complexRouterRows]
	explainMu  sync.RWMutex
	explainVal query.ComplexExplain
	hasExplain bool
}

var complexDBCaches sync.Map // *database -> *complexDBCache

func getComplexDBCache(db *database) *complexDBCache {
	if v, ok := complexDBCaches.Load(db); ok {
		return v.(*complexDBCache)
	}
	fresh := &complexDBCache{}
	actual, _ := complexDBCaches.LoadOrStore(db, fresh)
	return actual.(*complexDBCache)
}

func (idx *complexSnapIndex) matchesSchemaAndTokens(p *complexRouterPlan, pTok, mTok, aTok complexTableToken) bool {
	if idx == nil || idx.hasComplexJS {
		return false
	}
	if idx.parentTok != pTok || idx.memberTok != mTok || (p.acctTable != "" && idx.acctTok != aTok) {
		return false
	}
	if idx.scopeCol != p.scopeCol || idx.pkCol != p.pkCol ||
		idx.ts1Col != p.ts1Col || idx.ts2Col != p.ts2Col ||
		idx.delCol != p.delCol || idx.memberKeyCol != p.memberKeyCol ||
		idx.memberDelCol != p.memberDelCol || idx.jsonCol != p.jsonCol {
		return false
	}
	if p.publicBoolCol != "" && idx.publicBoolCol != p.publicBoolCol {
		return false
	}
	if p.parentTSVCol != "" && idx.parentTSVCol != p.parentTSVCol {
		return false
	}
	if p.acctTable != "" && (idx.acctKeyCol != p.acctKeyCol || idx.acctTSVCol != p.acctTSVCol) {
		return false
	}
	for _, bc := range p.notTrueBoolCols {
		if !slices.Contains(idx.boolNames, bc) {
			return false
		}
	}
	return true
}

func (idx *complexSnapIndex) boolColIdx(name string) int {
	for i, n := range idx.boolNames {
		if n == name {
			return i
		}
	}
	return -1
}

func (idx *complexSnapIndex) rowIsTrue(colIdx int, rank uint32) bool {
	if colIdx < 0 || colIdx >= len(idx.boolNames) {
		return false
	}
	w := int(rank >> 6)
	if w >= idx.boolWordStride {
		return false
	}
	return (idx.boolWords[colIdx*idx.boolWordStride+w] & (uint64(1) << (rank & 63))) != 0
}

func (idx *complexSnapIndex) rowAttrsMatch(rank uint32, contains []complexKV, notKeys []string) bool {
	if len(contains) == 0 && len(notKeys) == 0 {
		return true
	}
	lo, hi := idx.attrOffs[rank], idx.attrOffs[rank+1]
	kvs := idx.attrKV[lo:hi]
	arena := idx.attrArena
	for _, req := range contains {
		ok := false
		for i := range kvs {
			sp := kvs[i]
			if int(sp.kLen) == len(req.key) && int(sp.vLen) == len(req.val) &&
				string(arena[sp.kOff:sp.kOff+sp.kLen]) == req.key &&
				string(arena[sp.vOff:sp.vOff+sp.vLen]) == req.val {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	for _, nk := range notKeys {
		for i := range kvs {
			sp := kvs[i]
			if int(sp.kLen) == len(nk) && string(arena[sp.kOff:sp.kOff+sp.kLen]) == nk {
				return false
			}
		}
	}
	return true
}

// complexRouterRows implements sqldriver.Rows with zero per-query allocations
// when recycled through complexDBCache.rowSlot.
type complexRouterRows struct {
	cache   *complexDBCache
	idx     *complexSnapIndex
	sjRes   *semiJoinFTSResult
	headers []string
	ranks   []uint32
	pos     int
	withMin bool
	closed  bool
	ra      resolvedComplexArgs
}

func (r *complexRouterRows) Columns() []string { return r.headers }

func (r *complexRouterRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.idx = nil
	r.sjRes = nil
	r.ranks = r.ranks[:0]
	if r.cache != nil {
		r.cache.rowSlot.Store(r)
	}
	return nil
}

func (r *complexRouterRows) materializeIntoResult(fr *fastQueryResult) (query.Cursor, error) {
	if res := r.sjRes; res != nil {
		fr.reset(res.headers, res.numRows)
		cols := fr.res.Columns
		for row := range res.numRows {
			base := row * res.numCols
			for col := range res.numCols {
				v := res.cells[base+col]
				switch v.kind {
				case sjNull:
					cols[col].Cells[row] = query.NullCell()
				case sjInt64:
					cols[col].Cells[row] = query.Int64Cell(v.i)
				case sjFloat64:
					cols[col].Cells[row] = fr.appendFloat64Cell(v.f)
				case sjBool:
					cols[col].Cells[row] = query.BoolCell(v.b)
				case sjString:
					cell, err := fr.appendTextCell(byteview.Bytes(v.s))
					if err != nil {
						return query.Cursor{}, err
					}
					cols[col].Cells[row] = cell
				}
			}
		}
		return query.NewResultCursor(&fr.res)
	}
	numRows := len(r.ranks)
	fr.reset(r.headers, numRows)
	cols := fr.res.Columns
	for i, rk := range r.ranks {
		if len(cols) >= 1 {
			cell, err := fr.appendTextCell([]byte(r.idx.pks[rk]))
			if err != nil {
				return query.Cursor{}, err
			}
			cols[0].Cells[i] = cell
		}
		if r.withMin && len(cols) >= 2 {
			cell, err := fr.appendTextCell([]byte(r.idx.minMember[rk]))
			if err != nil {
				return query.Cursor{}, err
			}
			cols[1].Cells[i] = cell
		}
	}
	return query.NewResultCursor(&fr.res)
}

func (r *complexRouterRows) Next(dest []sqldriver.Value) error {
	if res := r.sjRes; res != nil {
		if r.pos >= res.numRows {
			return io.EOF
		}
		base := r.pos * res.numCols
		r.pos++
		copy(dest, res.vals[base:base+res.numCols])
		return nil
	}
	if r.pos >= len(r.ranks) {
		return io.EOF
	}
	rk := r.ranks[r.pos]
	r.pos++
	dest[0] = r.idx.pkVals[rk]
	if r.withMin && len(dest) >= 2 {
		dest[1] = r.idx.minMemVals[rk]
	}
	return nil
}

func (s *stmt) tryExecComplexRouterQuery(ctx context.Context, args []any) (sqldriver.Rows, bool, error) {
	if s.query == nil || s.conn == nil || s.conn.db == nil ||
		s.conn.tx != nil || s.conn.inExplicitTransaction() || s.conn.pointRead != nil ||
		s.conn.columns != nil || s.conn.clock.depth != 0 ||
		s.mutation != nil || s.mutationCTE || s.explain || s.views != nil ||
		s.tempOp || s.hasTempDep || s.portal != nil || s.outputProcedure() != nil ||
		s.referencesGraph || s.conn.exec.Options.Graph != nil ||
		(s.conn.db.wasmFuncs != nil && s.conn.db.wasmFuncs.Count() != 0) {
		return nil, false, nil
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return nil, false, nil
	}
	plan := s.complexPlan
	if plan == nil {
		matched, ok := matchComplexRouterPlan(s.tree.Select)
		if !ok {
			s.complexPlan = &ineligibleComplexRouterPlan
			return nil, false, nil
		}
		planCopy := matched
		plan = &planCopy
		s.complexPlan = plan
	}
	if !plan.eligible {
		return nil, false, nil
	}
	if plan.kind == complexKindSemiJoinFTSTopK && plan.sj != nil {
		if len(args) != 0 {
			return nil, false, nil
		}
		return s.tryExecSemiJoinFTSTopK(ctx, plan.sj)
	}
	c := s.conn
	db := c.db
	cache := getComplexDBCache(db)
	var raPtr *resolvedComplexArgs
	var rows *complexRouterRows
	if plan.hasParams {
		rows = cache.rowSlot.Swap(nil)
		if rows == nil {
			rows = &complexRouterRows{cache: cache}
		}
		if !resolveComplexRouterArgs(plan, args, &rows.ra) {
			cache.rowSlot.Store(rows)
			return nil, false, nil
		}
		raPtr = &rows.ra
	} else if len(args) != 0 {
		return nil, false, nil
	}

	db.mu.RLock()
	pt := db.tables[plan.parentTable]
	mt := db.tables[plan.memberTable]
	var at *table
	if plan.acctTable != "" {
		at = db.tables[plan.acctTable]
	}
	if pt == nil || mt == nil || pt.collection == nil || mt.collection == nil ||
		pt.meta == nil || mt.meta == nil ||
		pt.meta.isMaterializedView() || mt.meta.isMaterializedView() ||
		(plan.acctTable != "" && (at == nil || at.collection == nil || at.meta == nil || at.meta.isMaterializedView())) {
		db.mu.RUnlock()
		if rows != nil {
			cache.rowSlot.Store(rows)
		}
		return nil, false, nil
	}
	pTok := complexTableToken{name: plan.parentTable, schemaRev: pt.schemaRev, pos: pt.collection.ImagePosition(), rowCount: pt.collection.Len()}
	mTok := complexTableToken{name: plan.memberTable, schemaRev: mt.schemaRev, pos: mt.collection.ImagePosition(), rowCount: mt.collection.Len()}
	var aTok complexTableToken
	if at != nil {
		aTok = complexTableToken{name: plan.acctTable, schemaRev: at.schemaRev, pos: at.collection.ImagePosition(), rowCount: at.collection.Len()}
	}
	idx := cache.snap.Load()
	if idx.matchesSchemaAndTokens(plan, pTok, mTok, aTok) {
		db.mu.RUnlock()
		return execComplexRouterOnIndexWithRows(cache, idx, plan, raPtr, rows), true, nil
	}
	// Take durable snapshots under RLock so build runs completely lock-free.
	pSnap, err := pt.collection.Snapshot()
	if err != nil {
		db.mu.RUnlock()
		if rows != nil {
			cache.rowSlot.Store(rows)
		}
		return nil, false, nil
	}
	mSnap, err := mt.collection.Snapshot()
	if err != nil {
		_ = pSnap.Close()
		db.mu.RUnlock()
		if rows != nil {
			cache.rowSlot.Store(rows)
		}
		return nil, false, nil
	}
	var aSnap *durable.Snapshot
	if at != nil {
		aSnap, err = at.collection.Snapshot()
		if err != nil {
			_ = pSnap.Close()
			_ = mSnap.Close()
			db.mu.RUnlock()
			if rows != nil {
				cache.rowSlot.Store(rows)
			}
			return nil, false, nil
		}
	}
	pMeta, mMeta := pt.meta, mt.meta
	var aMeta *tableMeta
	if at != nil {
		aMeta = at.meta
	}
	db.mu.RUnlock()

	cache.mu.Lock()
	idx = cache.snap.Load()
	if !idx.matchesSchemaAndTokens(plan, pTok, mTok, aTok) {
		built, berr := buildComplexSnapIndex(plan, pMeta, mMeta, aMeta, pTok, mTok, aTok, pSnap, mSnap, aSnap)
		if berr == nil && !built.hasComplexJS {
			cache.snap.Store(built)
			idx = built
		} else {
			idx = nil
		}
	}
	cache.mu.Unlock()
	_ = pSnap.Close()
	_ = mSnap.Close()
	if aSnap != nil {
		_ = aSnap.Close()
	}
	if idx == nil {
		if rows != nil {
			cache.rowSlot.Store(rows)
		}
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		if rows != nil {
			cache.rowSlot.Store(rows)
		}
		return nil, true, err
	}
	return execComplexRouterOnIndexWithRows(cache, idx, plan, raPtr, rows), true, nil
}

func execComplexRouterOnIndex(cache *complexDBCache, idx *complexSnapIndex, plan *complexRouterPlan, ra *resolvedComplexArgs) *complexRouterRows {
	return execComplexRouterOnIndexWithRows(cache, idx, plan, ra, nil)
}

func execComplexRouterOnIndexWithRows(cache *complexDBCache, idx *complexSnapIndex, plan *complexRouterPlan, ra *resolvedComplexArgs, rows *complexRouterRows) *complexRouterRows {
	if rows == nil {
		rows = cache.rowSlot.Swap(nil)
		if rows == nil {
			rows = &complexRouterRows{cache: cache}
		}
	}
	rows.closed = false
	rows.idx = idx
	rows.headers = plan.outHeaders
	rows.pos = 0
	rows.withMin = plan.kind == complexKindMaterializedCTELateral
	out := rows.ranks[:0]

	limit := plan.limit
	offset := plan.offset
	if ra != nil {
		limit = ra.limit
		offset = ra.offset
	}
	if limit <= 0 {
		rows.ranks = out
		return rows
	}

	var boolIdxs [8]int
	nBool := min(len(plan.notTrueBoolCols), len(boolIdxs))
	for i := range nBool {
		boolIdxs[i] = idx.boolColIdx(plan.notTrueBoolCols[i])
	}
	rowOK := func(rk uint32) bool {
		if plan.delCol != "" && idx.deleted[rk] {
			return false
		}
		for i := range nBool {
			if idx.rowIsTrue(boolIdxs[i], rk) {
				return false
			}
		}
		return idx.rowAttrsMatch(rk, plan.containsJSON, plan.notHasJSONKeys)
	}

	skipped := 0
	emit := func(rk uint32) bool {
		if skipped < offset {
			skipped++
			return len(out) < limit
		}
		out = append(out, rk)
		return len(out) < limit
	}

	memberKey := func(i int) []byte {
		if ra != nil {
			return ra.memberKeys[i]
		}
		return plan.memberKeys[i]
	}

	switch plan.kind {
	case complexKindSemiJoin:
		list, _ := idx.memberLists.Get(memberKey(0))
		for _, rk := range list {
			if rowOK(rk) && !emit(rk) {
				break
			}
		}

	case complexKindMaterializedCTELateral:
		list, _ := idx.memberLists.Get(memberKey(0))
		for _, rk := range list {
			if rowOK(rk) && idx.hasMinMem[rk] && !emit(rk) {
				break
			}
		}

	case complexKindMultiMember:
		nKeys := len(plan.memberKeys)
		if ra != nil {
			nKeys = ra.nMembers
		}
		if nKeys >= 2 {
			var stackLists [8][]uint32
			var stackPos [8]int
			var lists [][]uint32
			var pos []int
			if nKeys <= len(stackLists) {
				lists = stackLists[:nKeys]
				pos = stackPos[:nKeys]
			} else {
				lists = make([][]uint32, nKeys)
				pos = make([]int, nKeys)
			}
			for i := range nKeys {
				lists[i], _ = idx.memberLists.Get(memberKey(i))
			}
			// Shortest list first for fast two-pointer sorted intersection.
			slices.SortFunc(lists, func(a, b []uint32) int { return len(a) - len(b) })
			base := lists[0]
			for _, rk := range base {
				allIn := true
				for li := 1; li < len(lists); li++ {
					l := lists[li]
					p := pos[li]
					for p < len(l) && l[p] < rk {
						p++
					}
					pos[li] = p
					if p >= len(l) || l[p] != rk {
						allIn = false
						break
					}
				}
				if allIn && rowOK(rk) && !emit(rk) {
					break
				}
			}
		}

	case complexKindDisjunctivePublic:
		var scopeKey []byte
		if ra != nil {
			scopeKey = ra.scope
		} else {
			scopeKey = byteview.Bytes(plan.scopeVal)
		}
		pub, _ := idx.publicLists.Get(scopeKey)
		mem, _ := idx.memberLists.Get(memberKey(0))
		evalSortedUnion(pub, mem, rowOK, emit)

	case complexKindCrossTableOR:
		var pKey, aKey []byte
		if ra != nil {
			pKey = ra.parentKey
			aKey = ra.acctKey
		} else {
			pKey = plan.parentTSVKey
			aKey = plan.acctTSVKey
		}
		pList, _ := idx.parentTSVList.Get(pKey)
		aList, _ := idx.acctTSVList.Get(aKey)
		evalSortedUnion(pList, aList, rowOK, emit)
	}
	rows.ranks = out

	ek := plan.kind.explainKind()
	cache.explainMu.Lock()
	cache.explainVal = query.ComplexExplain{
		Kind:           ek,
		Engine:         ek.ExplainEngine(),
		Driving:        plan.memberTable,
		RowsOut:        uint64(len(out)),
		Limit:          limit,
		Offset:         offset,
		ElideRowNumber: plan.kind == complexKindMaterializedCTELateral,
		ElideOrderBy:   plan.kind == complexKindMaterializedCTELateral,
	}
	cache.hasExplain = true
	cache.explainMu.Unlock()
	return rows
}

func evalSortedUnion(a, b []uint32, rowOK func(uint32) bool, emit func(uint32) bool) {
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		var rk uint32
		switch {
		case i >= len(a):
			rk = b[j]
			j++
		case j >= len(b):
			rk = a[i]
			i++
		case a[i] < b[j]:
			rk = a[i]
			i++
		case b[j] < a[i]:
			rk = b[j]
			j++
		default:
			rk = a[i]
			i++
			j++
		}
		if rowOK(rk) && !emit(rk) {
			return
		}
	}
}
