package query

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	joinAlgoIndexNestedLoop = "index-nested-loop"

	// inljMaterializationAvoidThresholdBytes triggers INLJ whenever an inner
	// physical table's estimated materialized footprint approaches or exceeds
	// half of the default 64 MiB join materialization limit.
	inljMaterializationAvoidThresholdBytes = int64(16 << 20)
)

// JoinKeyValue is a compact, stack-allocatable scalar key passed across the
// IndexedJoinSource / JoinKeyProber SPI without boxing or heap allocations.
type JoinKeyValue struct {
	Kind   ValueType
	Bool   bool
	IsInt  bool
	Int64  int64
	Number []byte
	String string
	Raw    []byte
}

// JoinIndexInfo describes one ready probeable access path (Primary Key or
// Exact Secondary Index) available on a physical table in a pinned snapshot.
type JoinIndexInfo struct {
	Name        string
	Primary     bool
	Unique      bool
	Columns     [store.MaxIndexColumns]string
	ColumnCount uint8
	Prefixable  bool
}

// JoinProbeResult is a caller-owned reusable batch buffer filled by
// JoinKeyProber lookups. Keeping matched canonical JSON documents packed in
// one Data slice plus Ends offsets keeps repeated probes allocation-free.
type JoinProbeResult struct {
	Data []byte
	Ends []int
}

// Reset clears r while retaining backing capacities.
func (r *JoinProbeResult) Reset() {
	r.Data = r.Data[:0]
	r.Ends = r.Ends[:0]
}

// AppendDocument appends one canonical JSON document into r.
func (r *JoinProbeResult) AppendDocument(doc []byte) {
	r.Data = append(r.Data, doc...)
	r.Ends = append(r.Ends, len(r.Data))
}

// Count returns the number of documents stored in r.
func (r *JoinProbeResult) Count() int { return len(r.Ends) }

// Document returns the i-th canonical JSON document stored in r.
func (r *JoinProbeResult) Document(i int) []byte {
	start := 0
	if i > 0 {
		start = r.Ends[i-1]
	}
	return r.Data[start:r.Ends[i]]
}

// JoinKeyProber probes one pinned table snapshot by Primary Key or Exact
// Secondary Index without full-table scanning or 64 MiB hash materialization.
// Every probe MUST read the exact same MVCC snapshot cut as the enclosing
// statement or transaction.
type JoinKeyProber interface {
	TableName() string
	RowCount() uint64
	EstimatedBytes() int64
	AppendJoinIndexes(dst []JoinIndexInfo) []JoinIndexInfo
	ProbePrimaryInto(keys []JoinKeyValue, dst *JoinProbeResult) (bool, error)
	ProbeIndexInto(indexName string, keys []JoinKeyValue, dst *JoinProbeResult) error
}

// ExactPrimaryKeyProber may be implemented by JoinKeyProber implementations
// whose ProbePrimaryInto performs a bijective exact ordered-key lookup that
// cannot return false-positive documents.
type ExactPrimaryKeyProber interface {
	ExactPrimaryKeyMatch() bool
}

// MaxProjectedJoinFields caps direct stripe-projected column decoding per
// inner INLJ probe stage.
const MaxProjectedJoinFields = 16

// JoinProjectedValue holds one scalar value decoded directly from a compact
// primary leaf without rendering the full JSON document. Text borrows from the
// prober's reusable scratch buffer until the next probe call.
type JoinProjectedValue struct {
	Kind    ValueType
	Missing bool
	Bool    bool
	Int64   int64
	Text    []byte
}

// BatchJoinKeyProber may be implemented by JoinKeyProber implementations that
// keep the current leaf PageLease and CompactPrimaryStripeView pinned across
// consecutive primary-key probes landing on the same leaf and can decode only
// requested top-level fields directly from the stripe.
type BatchJoinKeyProber interface {
	BeginPrimaryBatch()
	EndPrimaryBatch()
	ProbePrimaryBatchInto(keys []JoinKeyValue, dst *JoinProbeResult) (bool, error)
	ProbePrimaryProjectedBatch(
		keys []JoinKeyValue,
		projKeys []string,
		dst []JoinProjectedValue,
	) (found, projected bool, err error)
	// ProbePrimaryProjectedMany is ProbePrimaryProjectedBatch for the rows of
	// keys, one key after the other. Row i goes to dst[i*len(projKeys):] and
	// found[i]. Text in dst is valid until the next call.
	ProbePrimaryProjectedMany(
		keys []JoinKeyValue,
		projKeys []string,
		dst []JoinProjectedValue,
		found []bool,
	) (projected bool, err error)
}

// IndexMaskBatchReceiver consumes projected columnar batches or per-leaf raw
// fallbacks streamed from ProjectedIndexKeyProber without per-call closures.
type IndexMaskBatchReceiver interface {
	OnIndexProjectedBatch(sc *storeio.MaskProjectScratch) error
	OnIndexProjectedRaw(doc []byte) error
}

// ProjectedIndexKeyProber may be implemented by JoinKeyProber implementations
// that extract only requested top-level columns from secondary-index candidate
// masks via VisitMasksProjectedBounds without rendering full JSON documents.
type ProjectedIndexKeyProber interface {
	ProbeIndexProjectedInto(
		indexName string,
		keys []JoinKeyValue,
		projKeys []string,
		sc *storeio.MaskProjectScratch,
		recv IndexMaskBatchReceiver,
	) error
}

// IndexedJoinSource resolves per-table JoinKeyProbers bound to the current
// statement or transaction's pinned multi-table snapshot cut.
type IndexedJoinSource interface {
	JoinProber(tableName string) (JoinKeyProber, bool)
}

// JoinTableSourceProvider optionally resolves a per-table Source for physical
// join operands (for example, a transaction's coherent pinned snapshot plus
// pending-write overlay cut), avoiding eager full-database materialization.
type JoinTableSourceProvider interface {
	TableSource(tableName string) (Source, error)
}

// JoinTableIndexMeta is immutable per-table index and size metadata provided
// once at prepare time via Statement.ConfigureJoinIndexes so EXPLAIN and the
// join planner can select INLJ before execution.
type JoinTableIndexMeta struct {
	Indexes        []JoinIndexInfo
	RowCount       uint64
	EstimatedBytes int64
}

type inljKeySourceKind uint8

const (
	inljKeyFromJoin inljKeySourceKind = iota
	inljKeyFromOperand
)

type inljKeySource struct {
	kind    inljKeySourceKind
	joinIdx int
	operand sqlast.Operand
}

type inljIndexMatch struct {
	index        JoinIndexInfo
	arity        int
	fullMatch    bool
	joinKeyCount int
	sources      [store.MaxIndexColumns]inljKeySource
}

type inljLocalEq struct {
	path    string
	operand sqlast.Operand
	expr    *sqlast.Expr
}

type inljOperandFilter struct {
	nullable bool
	eqs      []inljLocalEq
	exprs    []*sqlast.Expr
	projKeys []string
}

type inljStagePlan struct {
	planned      bool
	rightFlipped bool // true when stage 0 RIGHT JOIN probes operand 0 using operand 1
	match        inljIndexMatch
	leftOnEqs    []inljLocalEq  // precomputed inner-only equalities from LEFT JOIN ON
	extraWhere   []*sqlast.Expr // safe post-probe WHERE conjuncts evaluable at this stage
	projKeys     []string       // sorted top-level fields needed downstream (empty = full doc)
}

type relationJoinINLJState struct {
	operandFilters []inljOperandFilter
	stagePlans     []inljStagePlan
	whereConjuncts []*sqlast.Expr
	configured     bool

	// Reusable per-execution scratch (zero-alloc when warm).
	probe           JoinProbeResult
	localProbe      JoinProbeResult
	localProbeKeys  [store.MaxIndexColumns]JoinKeyValue
	localKeyText    [store.MaxIndexColumns][64]byte
	stageConstKeys  [store.MaxIndexColumns]JoinKeyValue
	stageConstText  [store.MaxIndexColumns][64]byte
	stageProbeKeys  [store.MaxIndexColumns]JoinKeyValue
	evalScratch     relationSpool
	evalScratchCol  [1]spoolCell
	evalScratchExt  [1]scalar
	evalScratchCols [1]spoolColumn
	evalView        relationSpool
	evalViewCols    []spoolColumn
	rightScratch    relationSpool
	indexesBuf      []JoinIndexInfo
	operandFiltered []bool
	stageFiltered   []bool
	snapAdapter     snapshotJoinIndexAdapter
	extraPrepared   bool
	projVals        [MaxProjectedJoinFields]JoinProjectedValue
	projDocBuf      []byte
	maskScratch     storeio.MaskProjectScratch
	maskRecv        inljMaskBatchState
	leftPK          *inljFused3WayLeftPKState
	inner2PK        *inljFused2WayInnerPKState
}

type inljFastLocalKind uint8

const (
	inljFastLocalIsNull inljFastLocalKind = iota + 1
	inljFastLocalEqInt
	inljFastLocalEqStr
	inljFastLocalEqBool
)

type inljFastLocalPred struct {
	kind   inljFastLocalKind
	key    string
	colIdx int
	ival   int64
	sval   string
	bval   bool
}

type inljMaskBatchState struct {
	j             *statementRelationJoin
	op            *relationJoinOperand
	frame         *statementFrame
	cancel        *CancelFlag
	stage0        *relationJoinStage
	index         int
	localExprs    []*sqlast.Expr
	args          []any
	projKeys      []string
	fastPreds     [8]inljFastLocalPred
	fastPredCount int
	charge        int64
	emitted       int
	rowCellB      int64
	allFast       bool
}

func (m *inljMaskBatchState) OnIndexProjectedBatch(sc *storeio.MaskProjectScratch) error {
	j := m.j
	st := j.inlj
	op := m.op
	nRows := sc.RowCount()
	projKeys := m.projKeys
	nCols := len(projKeys)
	fastPreds := m.fastPreds[:m.fastPredCount]
	for ri := 0; ri < nRows; ri++ {
		if m.cancel != nil {
			if err := cancellationCheckpoint(m.cancel, ri); err != nil {
				return err
			}
		}
		keep := true
		for _, fp := range fastPreds {
			v := sc.Col(fp.colIdx, ri)
			switch fp.kind {
			case inljFastLocalIsNull:
				if v.Kind != storeio.CompactPointMissing && v.Kind != storeio.CompactPointNull {
					keep = false
				}
			case inljFastLocalEqInt:
				if v.Kind != storeio.CompactPointInt64 || v.IntVal != fp.ival {
					keep = false
				}
			case inljFastLocalEqStr:
				if v.Kind != storeio.CompactPointString || string(v.Text) != fp.sval {
					keep = false
				}
			case inljFastLocalEqBool:
				if v.Kind != storeio.CompactPointBool || v.BoolVal != fp.bval {
					keep = false
				}
			}
			if !keep {
				break
			}
		}
		if !keep {
			continue
		}
		doc := appendMaskProjectedJSON(st.projDocBuf[:0], projKeys, nCols, sc, ri)
		st.projDocBuf = doc
		if err := reserveSpoolBytes(m.frame, "joined indexed operand spool", &m.charge, m.rowCellB); err != nil {
			return err
		}
		slabID, off, owned, err := op.spool.appendOwnedBytesGrowSpan(doc, m.cancel, m.frame, "joined indexed operand spool", &m.charge)
		if err != nil {
			return err
		}
		op.spool.columns[0].cells = append(op.spool.columns[0].cells, op.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned))))
		m.emitted++
	}
	return nil
}

func (m *inljMaskBatchState) OnIndexProjectedRaw(doc []byte) error {
	j := m.j
	st := j.inlj
	op := m.op
	if len(m.localExprs) > 0 {
		keep := true
		needSlow := !m.allFast
		if m.allFast {
			for _, fp := range m.fastPreds[:m.fastPredCount] {
				rawVal, found, ok := findFlatObjectKeyLastWins(doc, fp.key)
				if !ok {
					needSlow = true
					break
				}
				switch fp.kind {
				case inljFastLocalIsNull:
					if found && (len(rawVal) != 4 || string(rawVal) != "null") {
						keep = false
					}
				case inljFastLocalEqInt:
					if !found {
						keep = false
					} else if iv, iok := parseFastJSONInt64(rawVal); iok {
						if iv != fp.ival {
							keep = false
						}
					} else {
						needSlow = true
					}
				case inljFastLocalEqStr:
					if !found || len(rawVal) < 2 || rawVal[0] != '"' || rawVal[len(rawVal)-1] != '"' {
						if !found {
							keep = false
						} else {
							needSlow = true
						}
					} else {
						inner := rawVal[1 : len(rawVal)-1]
						escaped := false
						for b := range inner {
							if inner[b] == '\\' {
								escaped = true
								break
							}
						}
						if escaped {
							needSlow = true
						} else if string(inner) != fp.sval {
							keep = false
						}
					}
				case inljFastLocalEqBool:
					if !found {
						keep = false
					} else if fp.bval {
						if len(rawVal) != 4 || string(rawVal) != "true" {
							keep = false
						}
					} else if len(rawVal) != 5 || string(rawVal) != "false" {
						keep = false
					}
				}
				if !keep || needSlow {
					break
				}
			}
		}
		if needSlow {
			keep = true
			st.evalScratchExt[0] = scalar{kind: kindContainer, raw: doc}
			for _, expr := range m.localExprs {
				tv, err := j.evalJoinExpr(m.stage0, expr, &st.evalView, &st.evalScratch, 0, 0, m.args)
				if err != nil {
					return err
				}
				if tv != triTrue {
					keep = false
					break
				}
			}
		}
		if !keep {
			return nil
		}
	}
	if err := reserveSpoolBytes(m.frame, "joined indexed operand spool", &m.charge, m.rowCellB); err != nil {
		return err
	}
	slabID, off, owned, err := op.spool.appendOwnedBytesGrowSpan(doc, m.cancel, m.frame, "joined indexed operand spool", &m.charge)
	if err != nil {
		return err
	}
	op.spool.columns[0].cells = append(op.spool.columns[0].cells, op.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned))))
	m.emitted++
	return nil
}

func appendMaskProjectedJSON(
	dst []byte,
	keys []string,
	nCols int,
	sc *storeio.MaskProjectScratch,
	ri int,
) []byte {
	dst = append(dst, '{')
	wrote := false
	for ci := 0; ci < nCols; ci++ {
		v := sc.Col(ci, ri)
		if v.Kind == storeio.CompactPointMissing {
			continue
		}
		if wrote {
			dst = append(dst, ',')
		}
		wrote = true
		dst = append(dst, '"')
		dst = append(dst, keys[ci]...)
		dst = append(dst, '"', ':')
		switch v.Kind {
		case storeio.CompactPointNull:
			dst = append(dst, "null"...)
		case storeio.CompactPointBool:
			if v.BoolVal {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case storeio.CompactPointInt64:
			dst = strconv.AppendInt(dst, v.IntVal, 10)
		case storeio.CompactPointString:
			dst = append(dst, '"')
			dst = append(dst, v.Text...)
			dst = append(dst, '"')
		case storeio.CompactPointRaw:
			dst = append(dst, v.Raw...)
		default:
			dst = append(dst, "null"...)
		}
	}
	return append(dst, '}')
}

func (st *relationJoinINLJState) resetTransient() {
	if st == nil {
		return
	}
	st.probe.Data = resetOrDropSlice(st.probe.Data, 1)
	st.probe.Ends = resetOrDropSlice(st.probe.Ends, intBytesSize)
	st.localProbe.Data = resetOrDropSlice(st.localProbe.Data, 1)
	st.localProbe.Ends = resetOrDropSlice(st.localProbe.Ends, intBytesSize)
	st.localProbeKeys = [store.MaxIndexColumns]JoinKeyValue{}
	st.stageConstKeys = [store.MaxIndexColumns]JoinKeyValue{}
	st.stageProbeKeys = [store.MaxIndexColumns]JoinKeyValue{}
	st.evalScratchCol[0] = spoolCell{}
	st.evalScratchExt[0] = scalar{}
	st.evalScratchCols[0] = spoolColumn{}
	st.evalScratch.columns = nil
	st.evalScratch.rows = 0
	clear(st.evalViewCols)
	st.evalView.columns = nil
	st.evalView.rows = 0
	st.rightScratch.reset()
	st.indexesBuf = st.indexesBuf[:0]
	st.projDocBuf = resetOrDropSlice(st.projDocBuf, 1)
	st.maskRecv = inljMaskBatchState{}
	st.snapAdapter.unbind()
}

func (st *relationJoinINLJState) release() {
	if st == nil {
		return
	}
	st.probe = JoinProbeResult{}
	st.localProbe = JoinProbeResult{}
	st.localProbeKeys = [store.MaxIndexColumns]JoinKeyValue{}
	st.stageConstKeys = [store.MaxIndexColumns]JoinKeyValue{}
	st.stageProbeKeys = [store.MaxIndexColumns]JoinKeyValue{}
	st.evalScratchCol[0] = spoolCell{}
	st.evalScratchExt[0] = scalar{}
	st.evalScratchCols[0] = spoolColumn{}
	st.evalScratch = relationSpool{}
	st.evalView = relationSpool{}
	st.evalViewCols = nil
	st.rightScratch.release()
	st.indexesBuf = nil
	st.projDocBuf = nil
	st.maskScratch.Scrub()
	st.maskRecv = inljMaskBatchState{}
	st.whereConjuncts = nil
	st.snapAdapter.release()
}

const intBytesSize = int64(^uint(0)>>63)*4 + 4

func (j *statementRelationJoin) ensureINLJ() *relationJoinINLJState {
	if j.inlj == nil {
		j.inlj = &relationJoinINLJState{
			operandFilters:  make([]inljOperandFilter, len(j.operands)),
			stagePlans:      make([]inljStagePlan, len(j.stages)),
			operandFiltered: make([]bool, len(j.operands)),
			stageFiltered:   make([]bool, len(j.stages)),
		}
	}
	return j.inlj
}

// ConfigureJoinIndexes supplies immutable per-table index metadata (Primary
// Keys and Ready Exact Secondary Indexes) to a prepared Statement so the
// planner can select Index Nested-Loop Join (INLJ) on both generalized N-way
// joins and eligible 2-way physical INNER/LEFT joins, and report
// "index-nested-loop" accurately in EXPLAIN.
func (s *Statement) ConfigureJoinIndexes(
	resolve func(table string) (JoinTableIndexMeta, bool),
) error {
	if s == nil || resolve == nil {
		return nil
	}
	if s.nested != nil {
		if s.nested.window != nil && s.nested.window.input != nil {
			if err := s.nested.window.input.ConfigureJoinIndexes(resolve); err != nil {
				return err
			}
		}
		if s.nested.set != nil {
			for i := range s.nested.set.leaves {
				if s.nested.set.leaves[i].stmt != nil {
					if err := s.nested.set.leaves[i].stmt.ConfigureJoinIndexes(resolve); err != nil {
						return err
					}
				}
			}
		}
		if s.nested.derived != nil && s.nested.derived.stmt != nil {
			if err := s.nested.derived.stmt.ConfigureJoinIndexes(resolve); err != nil {
				return err
			}
		}
		if s.nested.ctes != nil && s.nested.ownsCTEs {
			for i := range s.nested.ctes.defs {
				if s.nested.ctes.defs[i].stmt != nil {
					if err := s.nested.ctes.defs[i].stmt.ConfigureJoinIndexes(resolve); err != nil {
						return err
					}
				}
			}
		}
		for i := range s.nested.subqueries {
			if s.nested.subqueries[i].stmt != nil {
				if err := s.nested.subqueries[i].stmt.ConfigureJoinIndexes(resolve); err != nil {
					return err
				}
			}
		}
		if j := s.nested.relationJoin; j != nil {
			for i := range j.operands {
				if j.operands[i].stmt != nil {
					if err := j.operands[i].stmt.ConfigureJoinIndexes(resolve); err != nil {
						return err
					}
				}
			}
			j.configureINLJ(s, resolve)
			return nil
		}
	}
	return s.tryPromoteTwoWayINLJ(resolve)
}

// proveJoinDomains checks whether every path-to-path comparison in s's JOIN ON
// clauses and WHERE/HAVING predicates compares statically proven matching SQL
// column domains. When true, local predicate pushdown and streaming INLJ can
// prune rows safely without risking missed PostgreSQL 42883 diagnostics.
func (s *Statement) proveJoinDomains(
	resolve func(collection, pointer string) SQLPathDomain,
) {
	if s == nil || s.tree == nil || resolve == nil {
		return
	}
	if s.nested != nil {
		if s.nested.window != nil && s.nested.window.input != nil {
			s.nested.window.input.proveJoinDomains(resolve)
		}
		if s.nested.derived != nil && s.nested.derived.stmt != nil {
			s.nested.derived.stmt.proveJoinDomains(resolve)
		}
		if s.nested.set != nil {
			for i := range s.nested.set.leaves {
				if s.nested.set.leaves[i].stmt != nil {
					s.nested.set.leaves[i].stmt.proveJoinDomains(resolve)
				}
			}
		}
		if s.nested.ctes != nil && s.nested.ownsCTEs {
			for i := range s.nested.ctes.defs {
				if s.nested.ctes.defs[i].stmt != nil {
					s.nested.ctes.defs[i].stmt.proveJoinDomains(resolve)
				}
			}
		}
		for i := range s.nested.subqueries {
			if s.nested.subqueries[i].stmt != nil {
				s.nested.subqueries[i].stmt.proveJoinDomains(resolve)
			}
		}
		if j := s.nested.relationJoin; j != nil {
			for i := range j.operands {
				if j.operands[i].stmt != nil {
					j.operands[i].stmt.proveJoinDomains(resolve)
				}
			}
		}
	}
	if len(s.tree.From) <= 1 {
		return
	}
	proven := allJoinPathComparisonsProven(s.tree, resolve)
	s.provenJoinDomains = proven
	if j := s.relationJoin(); j != nil {
		j.provenDomains = proven
	}
}

func allJoinPathComparisonsProven(
	tree *sqlast.SelectStmt,
	resolve func(collection, pointer string) SQLPathDomain,
) bool {
	if tree == nil {
		return false
	}
	checkPathPair := func(left, right *sqlast.PathExpr) bool {
		if left == nil || right == nil || left.MergedUsing != 0 || right.MergedUsing != 0 {
			return false
		}
		if left.Source < 0 || left.Source >= len(tree.From) ||
			right.Source < 0 || right.Source >= len(tree.From) {
			return false
		}
		lRef := &tree.From[left.Source]
		rRef := &tree.From[right.Source]
		if lRef.Kind != sqlast.RelationTable || rRef.Kind != sqlast.RelationTable {
			return false
		}
		var lBuf, rBuf [128]byte
		lDom := resolve(lRef.Name, byteview.String(left.AppendPointer(lBuf[:0])))
		rDom := resolve(rRef.Name, byteview.String(right.AppendPointer(rBuf[:0])))
		return lDom != SQLPathDomainUnknown && lDom == rDom
	}
	var walkExpr func(e *sqlast.Expr) bool
	walkExpr = func(e *sqlast.Expr) bool {
		if e == nil {
			return true
		}
		if e.Kind == sqlast.ExprCompare && e.RightPath != nil {
			if !checkPathPair(e.Path, e.RightPath) {
				return false
			}
		}
		if e.ScalarLeft != nil || e.ScalarRight != nil {
			if cmp := sqlast.NullSafePathComparison(e.ScalarLeft); cmp != nil && !walkExpr(cmp) {
				return false
			}
			if cmp := sqlast.NullSafePathComparison(e.ScalarRight); cmp != nil && !walkExpr(cmp) {
				return false
			}
		}
		for _, kid := range e.Kids {
			if !walkExpr(kid) {
				return false
			}
		}
		return true
	}
	for i := 1; i < len(tree.From); i++ {
		ref := &tree.From[i]
		if ref.On == nil {
			continue
		}
		for k := range ref.On.Keys {
			if !checkPathPair(ref.On.Keys[k].Left, ref.On.Keys[k].Right) {
				return false
			}
		}
		if !walkExpr(ref.On.Expr) {
			return false
		}
	}
	if !walkExpr(tree.Where) || !walkExpr(tree.Having) {
		return false
	}
	return true
}

// tryPromoteTwoWayINLJ promotes a 2-way physical projected INNER or LEFT JOIN
// onto the generalized relationJoin pipeline when a Primary Key or Exact
// Secondary Index enables streaming Index Nested-Loop Join without 64 MiB heap
// materialization. Semi-joins (where the joined side is never read) and
// unindexed joins stay on their existing legacy path unchanged.
func (s *Statement) tryPromoteTwoWayINLJ(
	resolve func(table string) (JoinTableIndexMeta, bool),
) error {
	if s.tree == nil || len(s.tree.From) != 2 || s.relationJoin() != nil ||
		s.hasDecorrelatedExists() || s.window() != nil || s.setSQL() != nil ||
		s.distinctOn != nil || s.extAgg != nil {
		return nil
	}
	if selectExprHasMatch(s.tree.Where) {
		// Preserve dedicated TIN-driven 2-table join (runFileTinJoined) so
		// ==> and SCORE() bind cleanly to the driving table's TinBuild.
		return nil
	}
	if !s.provenJoinDomains {
		return nil
	}
	leftRef := &s.tree.From[0]
	rightRef := &s.tree.From[1]
	if leftRef.Kind != sqlast.RelationTable || rightRef.Kind != sqlast.RelationTable ||
		(rightRef.Join != sqlast.JoinInner && rightRef.Join != sqlast.JoinLeft) ||
		rightRef.On == nil || rightRef.On.Residual || rightRef.On.Using || len(rightRef.On.Keys) != 1 {
		return nil
	}
	key := &rightRef.On.Keys[0]
	if key.Left == nil || key.Right == nil || key.Left.Source != 0 || key.Right.Source != 1 {
		return nil
	}
	if isJoinKeyPath(key.Left) || isJoinKeyPath(key.Right) {
		return nil
	}
	// Preserve legacy semi-join fast path when the joined table (From[1]) is
	// not read anywhere outside the ON equality (unless it is a LEFT JOIN).
	// Check the AST directly rather than compiled planJoin.fanOut, because
	// optimizeLegacyTwoWayJoin may have swapped From[0] and From[1].
	if rightRef.Join != sqlast.JoinLeft && !selectUsesSourceOutsideOn(s.tree, 1) {
		return nil
	}

	leftMeta, hasLeft := resolve(leftRef.Name)
	rightMeta, hasRight := resolve(rightRef.Name)
	if !hasLeft && !hasRight {
		return nil
	}

	leftNullable := false
	rightNullable := rightRef.Join == sqlast.JoinLeft
	var localEqs [2][]inljLocalEq
	extractSelectLocalEqualities(s.tree.Where, 2, []bool{leftNullable, rightNullable}, localEqs[:])

	var lKeyBuf, rKeyBuf [128]byte
	leftKeyPtr := byteview.String(key.Left.AppendPointer(lKeyBuf[:0]))
	rightKeyPtr := byteview.String(key.Right.AppendPointer(rKeyBuf[:0]))

	hasLimit := s.tree.Limit != nil && len(s.tree.OrderBy) == 0 && len(s.tree.GroupBy) == 0 && !s.tree.Distinct && !selectHasAggregate(s.tree)

	type dirEval struct {
		valid    bool
		flipped  bool
		cost     float64
		match    inljIndexMatch
		outerEst float64
	}
	evalDir := func(flipped bool, outerMeta, innerMeta JoinTableIndexMeta, outerEqs, innerEqs []inljLocalEq, innerKeyPtr string) dirEval {
		if len(innerMeta.Indexes) == 0 {
			return dirEval{}
		}
		match, ok := matchSingleKeyIndex(innerMeta.Indexes, innerKeyPtr, innerEqs)
		if !ok {
			return dirEval{}
		}
		outerEst := estimateOperandRowsWithIndexes(outerMeta, outerEqs)
		if !shouldPlanINLJ(outerEst, innerMeta.RowCount, innerMeta.EstimatedBytes, match, hasLimit) {
			return dirEval{}
		}
		// Prefer indexed outer + indexed inner; penalize unindexed outer scan.
		outerCost := outerEst
		if !hasLocalIndexMatch(outerMeta.Indexes, outerEqs) {
			outerCost = float64(max(outerMeta.RowCount, 1))
		}
		probeFactor := 2.0
		if !match.index.Primary {
			probeFactor = 4.0
			if !match.fullMatch {
				probeFactor = 8.0
			}
		}
		return dirEval{
			valid:    true,
			flipped:  flipped,
			cost:     outerCost + outerEst*probeFactor,
			match:    match,
			outerEst: outerEst,
		}
	}

	d0 := evalDir(false, leftMeta, rightMeta, localEqs[0], localEqs[1], rightKeyPtr)
	var d1 dirEval
	if rightRef.Join == sqlast.JoinInner {
		d1 = evalDir(true, rightMeta, leftMeta, localEqs[1], localEqs[0], leftKeyPtr)
	}
	chosen := d0
	if d1.valid && (!chosen.valid || d1.cost < chosen.cost) {
		chosen = d1
	}
	if !chosen.valid {
		return nil
	}

	// Promote Statement in place to statementRelationJoin with INLJ!
	prevSwap := s.swapLegacyJoin
	s.swapLegacyJoin = false
	if err := s.prepareRelationJoin(s.paramBase, nil, nil); err != nil {
		s.swapLegacyJoin = prevSwap
		return nil
	}
	j := s.relationJoin()
	j.provenDomains = s.provenJoinDomains

	if chosen.flipped {
		// Build a 1-stage flipped execPlan: From[1] drives, From[0] is probed
		// via INLJ, and output columns scatter directly to authored offsets [0, 1].
		origStage := &j.stages[0]
		origKey := origStage.keys[0]
		refCopy := *j.operands[0].ref
		refCopy.Join = sqlast.JoinInner
		refCopy.On = &sqlast.JoinCond{
			Keys: []sqlast.JoinKeyCond{{
				Left:  s.tree.From[1].On.Keys[0].Right,
				Right: s.tree.From[1].On.Keys[0].Left,
			}},
		}
		lPath := origKey.right
		lPath.column = 0
		rPath := origKey.left
		rPath.column = 0
		j.execPlan = &relationJoinExecPlan{
			prefixLen:    2,
			firstOperand: 1,
			rightOperand: []int{0},
			buildRight:   []bool{false},
			stages: []relationJoinStage{{
				ref:             &refCopy,
				index:           0,
				leftColumns:     j.operands[1].columns,
				rightOffset:     j.operands[1].columns,
				outputColumns:   j.operands[0].columns + j.operands[1].columns,
				keys:            []relationJoinKey{{left: lPath, right: rPath}},
				keyPositions:    []int{origStage.keyPositions[0]},
				keyReversed:     []bool{!origStage.keyReversed[0]},
				algorithm:       joinAlgoIndexNestedLoop,
				leftOutOffsets:  []int{j.sources[1].offset},
				rightOutOffsets: []int{j.sources[0].offset},
			}},
		}
	}

	s.refreshLegacyJoinSpecs()
	if err := s.describe(); err != nil {
		// Roll back cleanly on any unexpected schema issue.
		s.nested.relationJoin.release()
		s.nested.relationJoin = nil
		s.swapLegacyJoin = prevSwap
		s.refreshLegacyJoinSpecs()
		_ = s.describe()
		s.prepareMode = true
		_ = s.lower(s.args)
		s.prepareMode = false
		return err
	}
	s.prepareMode = true
	lowerErr := s.lower(s.args)
	s.prepareMode = false
	if lowerErr != nil {
		s.nested.relationJoin.release()
		s.nested.relationJoin = nil
		s.swapLegacyJoin = prevSwap
		s.refreshLegacyJoinSpecs()
		_ = s.describe()
		s.prepareMode = true
		_ = s.lower(s.args)
		s.prepareMode = false
		return lowerErr
	}
	j.configureINLJ(s, resolve)
	return nil
}

func (j *statementRelationJoin) configureINLJ(
	owner *Statement,
	resolve func(table string) (JoinTableIndexMeta, bool),
) {
	if j == nil || owner == nil || owner.tree == nil {
		return
	}
	st := j.ensureINLJ()
	st.configured = true
	j.prepareOperandFilters(owner)

	// If operand 0 has a Primary Key or Unique index equality filter in WHERE
	// AND every stage in a reordered leading INNER JOIN prefix can be answered
	// by INLJ in authored order, preserve operand 0 as the driving side so a
	// 1-row PK lookup never gets reordered behind a larger unfiltered table.
	if j.execPlan != nil && len(j.execPlan.stages) > 0 && j.execPlan.firstOperand != 0 &&
		j.operands[0].physical && !st.operandFilters[0].nullable {
		if m0, ok := resolve(j.operands[0].ref.Name); ok &&
			hasUniqueLocalIndexMatch(m0.Indexes, st.operandFilters[0].eqs) {
			allInnerIndexed := true
			for i := 0; i < j.execPlan.prefixLen-1; i++ {
				op := &j.operands[i+1]
				if !op.physical {
					allInnerIndexed = false
					break
				}
				mi, hasMi := resolve(op.ref.Name)
				if !hasMi {
					allInnerIndexed = false
					break
				}
				var innerEqs []inljLocalEq
				if j.stages[i].ref.Join == sqlast.JoinInner && !st.operandFilters[i+1].nullable {
					innerEqs = st.operandFilters[i+1].eqs
				}
				if _, matched := matchStageJoinIndex(&j.stages[i], mi.Indexes, innerEqs); !matched {
					allInnerIndexed = false
					break
				}
			}
			if allInnerIndexed {
				j.execPlan = nil
			}
		}
	}

	j.tryReorderPrefixForINLJ(owner, resolve)

	firstIdx := 0
	if j.execPlan != nil && len(j.execPlan.stages) > 0 {
		firstIdx = j.execPlan.firstOperand
	}
	var outerEst float64 = 100
	if j.provenDomains {
		if m, ok := resolve(j.operands[firstIdx].ref.Name); ok {
			outerEst = estimateOperandRowsWithIndexes(m, st.operandFilters[firstIdx].eqs)
			if hasLocalIndexMatch(m.Indexes, st.operandFilters[firstIdx].eqs) {
				if pks, ok := appendOperandProjectedKeys(st.operandFilters[firstIdx].projKeys[:0], owner, j, -1, firstIdx); ok && len(pks) <= MaxProjectedJoinFields {
					st.operandFilters[firstIdx].projKeys = pks
				}
			}
		}
	}
	hasLimit := owner.tree.Limit != nil && len(owner.tree.OrderBy) == 0 &&
		len(owner.tree.GroupBy) == 0 && !owner.tree.Distinct && !selectHasAggregate(owner.tree)

	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	for i := range j.stages {
		st.stagePlans[i] = inljStagePlan{}
		stage := &j.stages[i]
		opIdx := i + 1
		if reordered && i < len(j.execPlan.stages) {
			stage = &j.execPlan.stages[i]
			opIdx = j.execPlan.rightOperand[i]
		}
		op := &j.operands[opIdx]
		if op.lateral != nil || op.fn != nil {
			continue
		}

		// Special case: stage 0 RIGHT JOIN with indexed physical left operand.
		if i == 0 && !reordered && stage.ref.Join == sqlast.JoinRight && j.operands[0].physical && op.physical {
			if leftMeta, ok := resolve(j.operands[0].ref.Name); ok && len(leftMeta.Indexes) > 0 {
				var rightEst float64 = 100
				if rightMeta, okR := resolve(op.ref.Name); okR {
					rightEst = estimateOperandRowsWithIndexes(rightMeta, st.operandFilters[1].eqs)
				}
				if match, matched := matchRightStageLeftIndex(stage, leftMeta.Indexes); matched &&
					shouldPlanINLJ(rightEst, leftMeta.RowCount, leftMeta.EstimatedBytes, match, hasLimit) {
					st.stagePlans[i] = inljStagePlan{
						planned:      true,
						rightFlipped: true,
						match:        match,
					}
					stage.algorithm = joinAlgoIndexNestedLoop
					outerEst = max(1, rightEst)
					continue
				}
			}
		}

		if !op.physical || (stage.ref.Join != sqlast.JoinInner && stage.ref.Join != sqlast.JoinLeft) {
			continue
		}
		innerMeta, hasInner := resolve(op.ref.Name)
		if !hasInner || len(innerMeta.Indexes) == 0 {
			continue
		}
		var innerEqs []inljLocalEq
		if stage.ref.Join == sqlast.JoinInner && !st.operandFilters[opIdx].nullable {
			innerEqs = st.operandFilters[opIdx].eqs
		} else if stage.ref.Join == sqlast.JoinLeft && stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual {
			innerEqs = appendSourceEqualities(st.stagePlans[i].leftOnEqs[:0], stage.ref.On.Expr, stage.index)
			st.stagePlans[i].leftOnEqs = innerEqs
		}
		match, matched := matchStageJoinIndex(stage, innerMeta.Indexes, innerEqs)
		if !matched {
			continue
		}
		if shouldPlanINLJ(outerEst, innerMeta.RowCount, innerMeta.EstimatedBytes, match, hasLimit) {
			st.stagePlans[i].planned = true
			st.stagePlans[i].match = match
			stage.algorithm = joinAlgoIndexNestedLoop
			if match.index.Primary && match.fullMatch && j.provenDomains {
				if pks, ok := appendOperandProjectedKeys(st.stagePlans[i].projKeys[:0], owner, j, i, opIdx); ok && len(pks) <= MaxProjectedJoinFields {
					st.stagePlans[i].projKeys = pks
				}
			}
		} else if match.index.Primary && match.fullMatch && j.provenDomains && outerEst <= float64(innerMeta.RowCount) {
			if pks, ok := appendOperandProjectedKeys(st.stagePlans[i].projKeys[:0], owner, j, i, opIdx); ok && len(pks) > 0 && len(pks) <= 4 {
				st.stagePlans[i].projKeys = pks
			}
		}
		if match.index.Primary || match.index.Unique {
			// 1:0..1 lookup preserves or reduces cardinality.
		} else {
			outerEst = max(1, outerEst*2)
		}
	}

	j.attachStageExtraWhere(owner)
}

func (j *statementRelationJoin) prepareOperandFilters(owner *Statement) {
	if j == nil || owner == nil || owner.tree == nil {
		return
	}
	st := j.ensureINLJ()
	n := len(j.operands)
	if len(st.operandFilters) != n {
		st.operandFilters = make([]inljOperandFilter, n)
	}
	for i := range st.operandFilters {
		st.operandFilters[i] = inljOperandFilter{}
	}
	// Compute nullability across the authored FROM sequence.
	for i := 1; i < len(owner.tree.From); i++ {
		switch owner.tree.From[i].Join {
		case sqlast.JoinLeft:
			st.operandFilters[i].nullable = true
		case sqlast.JoinRight:
			for m := 0; m < i; m++ {
				st.operandFilters[m].nullable = true
			}
		case sqlast.JoinFull:
			for m := 0; m <= i; m++ {
				st.operandFilters[m].nullable = true
			}
		}
	}
	st.whereConjuncts = st.whereConjuncts[:0]
	if owner.tree.Where == nil {
		st.extraPrepared = true
		return
	}
	collectWhereConjuncts(owner.tree.Where, &st.whereConjuncts)
	for _, c := range st.whereConjuncts {
		if c == nil || !exprSupportedByJoinEval(c) {
			continue
		}
		src, mixed := exprSource(c)
		if mixed || src < 0 || src >= n {
			continue
		}
		if st.operandFilters[src].nullable || !j.operands[src].physical {
			continue
		}
		if c.Path != nil && c.Path.MergedUsing != 0 {
			continue
		}
		st.operandFilters[src].exprs = append(st.operandFilters[src].exprs, c)
		if c.Kind == sqlast.ExprCompare && c.Op == sqlast.OpEq && !c.Negated &&
			c.Path != nil && c.RightPath == nil && c.Subquery == nil &&
			c.ScalarLeft == nil && c.ScalarRight == nil && c.Agg == sqlast.AggNone {
			var buf [128]byte
			ptr := string(c.Path.AppendPointer(buf[:0]))
			if ptr != "" {
				st.operandFilters[src].eqs = append(st.operandFilters[src].eqs, inljLocalEq{
					path:    ptr,
					operand: c.Value,
					expr:    c,
				})
			}
		}
	}
	if j.provenDomains {
		j.propagateTransitiveOperandEqualities()
	}
}

// propagateTransitiveOperandEqualities propagates constant/parameter WHERE
// equality filters across non-nullable INNER JOIN equijoin equivalence classes
// (e.g. e.tenant_id = 1 AND m.tenant_id = e.tenant_id => m.tenant_id = 1) so
// composite secondary indexes on reordered driving operands can prefix-seek.
// Derived equalities are added only to operandFilters[src].eqs (never exprs)
// so authored WHERE coverage tracking remains exact.
func (j *statementRelationJoin) propagateTransitiveOperandEqualities() {
	st := j.inlj
	if st == nil || len(j.stages) == 0 {
		return
	}
	type colRef struct {
		src int
		ptr string
	}
	var cols []colRef
	var parent []int
	findCol := func(src int, ptr string) int {
		for i := range cols {
			if cols[i].src == src && cols[i].ptr == ptr {
				return i
			}
		}
		idx := len(cols)
		cols = append(cols, colRef{src: src, ptr: ptr})
		parent = append(parent, idx)
		return idx
	}
	find := func(x int) int {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}
	union := func(a, b int) {
		ra, rb := find(a), find(b)
		if ra != rb {
			parent[rb] = ra
		}
	}
	n := len(j.operands)
	// Seed equivalence classes from non-nullable INNER JOIN equijoin keys.
	for i := range j.stages {
		stage := &j.stages[i]
		if stage.ref.Join != sqlast.JoinInner {
			continue
		}
		if stage.ref.On != nil && stage.ref.On.Residual {
			continue
		}
		for k := range stage.keys {
			kl, kr := stage.keys[k].left, stage.keys[k].right
			if kl.root || kr.root || kl.spec == "" || kr.spec == "" {
				continue
			}
			ls, rs := kl.source, kr.source
			if ls < 0 || ls >= n || rs < 0 || rs >= n || ls == rs {
				continue
			}
			if st.operandFilters[ls].nullable || st.operandFilters[rs].nullable ||
				!j.operands[ls].physical || !j.operands[rs].physical {
				continue
			}
			union(findCol(ls, kl.spec), findCol(rs, kr.spec))
		}
	}
	// Include top-level non-negated WHERE col = col equalities between
	// non-nullable physical operands.
	var bufL, bufR [128]byte
	for _, c := range st.whereConjuncts {
		if c == nil || c.Kind != sqlast.ExprCompare || c.Op != sqlast.OpEq || c.Negated ||
			c.Path == nil || c.RightPath == nil || c.Subquery != nil ||
			c.ScalarLeft != nil || c.ScalarRight != nil || c.Agg != sqlast.AggNone ||
			c.Path.MergedUsing != 0 || c.RightPath.MergedUsing != 0 {
			continue
		}
		ls, rs := c.Path.Source, c.RightPath.Source
		if ls < 0 || ls >= n || rs < 0 || rs >= n || ls == rs {
			continue
		}
		if st.operandFilters[ls].nullable || st.operandFilters[rs].nullable ||
			!j.operands[ls].physical || !j.operands[rs].physical {
			continue
		}
		lp := string(c.Path.AppendPointer(bufL[:0]))
		rp := string(c.RightPath.AppendPointer(bufR[:0]))
		if lp != "" && rp != "" {
			union(findCol(ls, lp), findCol(rs, rp))
		}
	}
	if len(cols) == 0 {
		return
	}
	// Record one constant equality per equivalence class root.
	rootEq := make([]inljLocalEq, len(cols))
	hasRootEq := make([]bool, len(cols))
	for src := 0; src < n; src++ {
		if st.operandFilters[src].nullable || !j.operands[src].physical {
			continue
		}
		for _, eq := range st.operandFilters[src].eqs {
			for ci := range cols {
				if cols[ci].src == src && cols[ci].ptr == eq.path {
					r := find(ci)
					if !hasRootEq[r] {
						rootEq[r] = eq
						hasRootEq[r] = true
					}
					break
				}
			}
		}
	}
	// Propagate into every non-nullable physical member lacking that path eq.
	for ci, col := range cols {
		r := find(ci)
		if !hasRootEq[r] {
			continue
		}
		eqs := st.operandFilters[col.src].eqs
		exists := false
		for _, existing := range eqs {
			if existing.path == col.ptr {
				exists = true
				break
			}
		}
		if exists {
			continue
		}
		prop := rootEq[r]
		prop.path = col.ptr
		st.operandFilters[col.src].eqs = append(eqs, prop)
	}
}

// tryReorderPrefixForINLJ evaluates each physical non-nullable operand in a
// leading contiguous INNER JOIN prefix as a potential INLJ driving table.
// Hash-join ordering places the larger table on the left and the smaller on the
// build side; INLJ flips that: driving from a smaller locally-indexed operand
// and probing larger PK/unique-indexed inner operands eliminates full scans
// and reduces total index probes.
func (j *statementRelationJoin) tryReorderPrefixForINLJ(
	owner *Statement,
	resolve func(table string) (JoinTableIndexMeta, bool),
) {
	if j == nil || owner == nil || owner.tree == nil || !j.provenDomains || len(j.operands) < 2 {
		return
	}
	st := j.inlj
	if st == nil {
		return
	}
	// Determine maximal leading contiguous pure inner equijoin prefix.
	prefixLen := 1
prefixLoop:
	for i := 1; i < len(j.operands); i++ {
		ref := j.operands[i].ref
		if ref == nil || ref.Lateral != nil || j.operands[i].lateral != nil || j.operands[i].fn != nil {
			break
		}
		if ref.Join != sqlast.JoinInner || ref.On == nil || ref.On.Using || ref.On.Residual || len(ref.On.Keys) == 0 {
			break
		}
		for k := range ref.On.Keys {
			key := &ref.On.Keys[k]
			if key.Left == nil || key.Right == nil ||
				key.Left.Source < 0 || key.Left.Source > i ||
				key.Right.Source < 0 || key.Right.Source > i ||
				key.Left.Source == key.Right.Source {
				break prefixLoop
			}
		}
		prefixLen = i + 1
	}
	if prefixLen < 2 {
		return
	}

	// Verify all operands in the prefix are physical, non-nullable, and have index metadata.
	metas := make([]JoinTableIndexMeta, prefixLen)
	for i := 0; i < prefixLen; i++ {
		if !j.operands[i].physical || st.operandFilters[i].nullable {
			return
		}
		m, ok := resolve(j.operands[i].ref.Name)
		if !ok {
			return
		}
		metas[i] = m
	}

	// Collect all authored equijoin keys inside [0..prefixLen-1] in local column coordinates.
	type keyInfo struct {
		leftSrc  int
		rightSrc int
		left     relationJoinPath
		right    relationJoinPath
		leftAST  *sqlast.PathExpr
		rightAST *sqlast.PathExpr
		pos      int
		reversed bool
	}
	var allKeys []keyInfo
	for sIdx := 0; sIdx < prefixLen-1; sIdx++ {
		origStage := &j.stages[sIdx]
		cond := origStage.ref.On
		for k := range origStage.keys {
			key := origStage.keys[k]
			lSrc, rSrc := key.left.source, key.right.source
			if lSrc < 0 || lSrc >= prefixLen || rSrc < 0 || rSrc >= prefixLen || lSrc == rSrc {
				return
			}
			lLocal := key.left
			lLocal.column -= j.sources[lSrc].offset
			rLocal := key.right
			if lLocal.column < 0 || rLocal.column < 0 {
				return
			}
			allKeys = append(allKeys, keyInfo{
				leftSrc:  lSrc,
				rightSrc: rSrc,
				left:     lLocal,
				right:    rLocal,
				leftAST:  cond.Keys[k].Left,
				rightAST: cond.Keys[k].Right,
				pos:      origStage.keyPositions[k],
				reversed: origStage.keyReversed[k],
			})
		}
	}
	if len(allKeys) == 0 {
		return
	}

	probeUnitCost := func(m inljIndexMatch) float64 {
		switch {
		case m.index.Primary && m.fullMatch:
			return 1.0
		case m.index.Unique && m.fullMatch:
			return 1.5
		case m.fullMatch:
			return 3.0
		default:
			return 5.0
		}
	}

	// Evaluate a fixed operand order [0..prefixLen-1].
	evalOrder := func(order []int) (cost float64, allINLJ bool) {
		first := order[0]
		outerEst := estimateOperandRowsWithIndexes(metas[first], st.operandFilters[first].eqs)
		if hasLocalIndexMatch(metas[first].Indexes, st.operandFilters[first].eqs) {
			cost = outerEst
		} else {
			cost = float64(max(metas[first].RowCount, 1))
		}
		curRows := outerEst
		allINLJ = true
		inJoined := make([]bool, prefixLen)
		inJoined[first] = true
		for step := 1; step < prefixLen; step++ {
			next := order[step]
			var synth relationJoinStage
			for _, ki := range allKeys {
				if inJoined[ki.leftSrc] && ki.rightSrc == next {
					synth.keys = append(synth.keys, relationJoinKey{left: ki.left, right: ki.right})
				} else if inJoined[ki.rightSrc] && ki.leftSrc == next {
					synth.keys = append(synth.keys, relationJoinKey{left: ki.right, right: ki.left})
				}
			}
			if len(synth.keys) == 0 {
				return math.Inf(1), false
			}
			match, matched := matchStageJoinIndex(&synth, metas[next].Indexes, st.operandFilters[next].eqs)
			if !matched {
				allINLJ = false
				cost += float64(max(metas[next].RowCount, 1))*1.5 + curRows
				curRows = max(1, curRows*2)
			} else {
				cost += curRows * probeUnitCost(match)
				if !match.index.Primary && !match.index.Unique {
					curRows = max(1, curRows*2)
				}
			}
			inJoined[next] = true
		}
		return cost, allINLJ
	}

	// Baseline order (current j.execPlan if already covering prefixLen, else authored).
	curOrder := make([]int, prefixLen)
	for i := 0; i < prefixLen; i++ {
		curOrder[i] = i
	}
	if j.execPlan != nil && len(j.execPlan.stages) == prefixLen-1 && j.execPlan.prefixLen == prefixLen {
		curOrder[0] = j.execPlan.firstOperand
		copy(curOrder[1:], j.execPlan.rightOperand)
	}
	curCost, _ := evalOrder(curOrder)

	// Find the cheapest connected all-INLJ order across candidate driving operands.
	bestCost := curCost
	var bestOrder []int
	candOrder := make([]int, prefixLen)
	used := make([]bool, prefixLen)
	for d := 0; d < prefixLen; d++ {
		if !hasLocalIndexMatch(metas[d].Indexes, st.operandFilters[d].eqs) {
			continue
		}
		clear(used)
		candOrder[0] = d
		used[d] = true
		okOrder := true
		for step := 1; step < prefixLen; step++ {
			pick := -1
			pickScore := math.Inf(1)
			for cand := 0; cand < prefixLen; cand++ {
				if used[cand] {
					continue
				}
				var synth relationJoinStage
				for _, ki := range allKeys {
					if used[ki.leftSrc] && ki.rightSrc == cand {
						synth.keys = append(synth.keys, relationJoinKey{left: ki.left, right: ki.right})
					} else if used[ki.rightSrc] && ki.leftSrc == cand {
						synth.keys = append(synth.keys, relationJoinKey{left: ki.right, right: ki.left})
					}
				}
				if len(synth.keys) == 0 {
					continue
				}
				match, matched := matchStageJoinIndex(&synth, metas[cand].Indexes, st.operandFilters[cand].eqs)
				if !matched {
					continue
				}
				sc := probeUnitCost(match)
				if sc < pickScore {
					pickScore = sc
					pick = cand
				}
			}
			if pick < 0 {
				okOrder = false
				break
			}
			candOrder[step] = pick
			used[pick] = true
		}
		if !okOrder {
			continue
		}
		cost, allINLJ := evalOrder(candOrder)
		if allINLJ && cost < bestCost*0.85 {
			bestCost = cost
			bestOrder = append(bestOrder[:0], candOrder...)
		}
	}
	if len(bestOrder) != prefixLen {
		return
	}

	// If the chosen order is the authored order, clear any reordered execPlan.
	isAuthored := true
	for i := 0; i < prefixLen; i++ {
		if bestOrder[i] != i {
			isAuthored = false
			break
		}
	}
	if isAuthored {
		j.execPlan = nil
		return
	}

	// Build reordered execution plan for [0..prefixLen-1], scattering columns
	// back to authored j.sources[src].offset on step prefixLen-2.
	execPlan := &relationJoinExecPlan{
		prefixLen:    prefixLen,
		firstOperand: bestOrder[0],
		stages:       make([]relationJoinStage, prefixLen-1),
		rightOperand: make([]int, prefixLen-1),
		buildRight:   make([]bool, prefixLen-1),
	}
	inJoined := make([]bool, prefixLen)
	curOffset := make([]int, prefixLen)
	inJoined[bestOrder[0]] = true
	curOffset[bestOrder[0]] = 0
	leftCols := j.operands[bestOrder[0]].columns

	totalOutCols := j.stages[prefixLen-2].outputColumns
	leftOwnerSrc := make([]int, 0, totalOutCols)
	leftOwnerLocal := make([]int, 0, totalOutCols)
	for c := 0; c < j.operands[bestOrder[0]].columns; c++ {
		leftOwnerSrc = append(leftOwnerSrc, bestOrder[0])
		leftOwnerLocal = append(leftOwnerLocal, c)
	}
	for step := 0; step < prefixLen-1; step++ {
		rightSrc := bestOrder[step+1]
		rightCols := j.operands[rightSrc].columns
		execPlan.rightOperand[step] = rightSrc

		refCopy := *j.operands[rightSrc].ref
		refCopy.Join = sqlast.JoinInner
		refCopy.On = &sqlast.JoinCond{}

		var stageKeys []relationJoinKey
		var stagePositions []int
		var stageReversed []bool
		for _, ki := range allKeys {
			if inJoined[ki.leftSrc] && ki.rightSrc == rightSrc {
				lp := ki.left
				lp.column += curOffset[ki.leftSrc]
				stageKeys = append(stageKeys, relationJoinKey{left: lp, right: ki.right})
				stagePositions = append(stagePositions, ki.pos)
				stageReversed = append(stageReversed, ki.reversed)
				refCopy.On.Keys = append(refCopy.On.Keys, sqlast.JoinKeyCond{
					Left:  ki.leftAST,
					Right: ki.rightAST,
				})
			} else if inJoined[ki.rightSrc] && ki.leftSrc == rightSrc {
				lp := ki.right
				lp.column += curOffset[ki.rightSrc]
				stageKeys = append(stageKeys, relationJoinKey{left: lp, right: ki.left})
				stagePositions = append(stagePositions, ki.pos)
				stageReversed = append(stageReversed, !ki.reversed)
				refCopy.On.Keys = append(refCopy.On.Keys, sqlast.JoinKeyCond{
					Left:  ki.rightAST,
					Right: ki.leftAST,
				})
			}
		}
		outCols := leftCols + rightCols
		stage := relationJoinStage{
			ref:           &refCopy,
			index:         rightSrc,
			leftColumns:   leftCols,
			rightOffset:   leftCols,
			outputColumns: outCols,
			keys:          stageKeys,
			keyPositions:  stagePositions,
			keyReversed:   stageReversed,
			algorithm:     joinAlgoIndexNestedLoop,
		}
		if step == prefixLen-2 {
			stage.leftOutOffsets = make([]int, leftCols)
			for c := 0; c < leftCols; c++ {
				src := leftOwnerSrc[c]
				stage.leftOutOffsets[c] = j.sources[src].offset + leftOwnerLocal[c]
			}
			stage.rightOutOffsets = make([]int, rightCols)
			for c := 0; c < rightCols; c++ {
				stage.rightOutOffsets[c] = j.sources[rightSrc].offset + c
			}
		}
		execPlan.stages[step] = stage
		inJoined[rightSrc] = true
		curOffset[rightSrc] = leftCols
		for c := 0; c < rightCols; c++ {
			leftOwnerSrc = append(leftOwnerSrc, rightSrc)
			leftOwnerLocal = append(leftOwnerLocal, c)
		}
		leftCols = outCols
	}
	j.execPlan = execPlan
}

// attachStageExtraWhere prepares safe top-level WHERE conjuncts so streaming
// INLJ can reject non-matching probed rows BEFORE copying large document bodies
// into op.spool.
func (j *statementRelationJoin) attachStageExtraWhere(owner *Statement) {
	if j == nil || owner == nil || owner.tree == nil || owner.tree.Where == nil {
		return
	}
	st := j.ensureINLJ()
	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	for i := range st.stagePlans {
		st.stagePlans[i].extraWhere = st.stagePlans[i].extraWhere[:0]
	}
	conjuncts := st.whereConjuncts

	for i := range j.stages {
		stage := &j.stages[i]
		opIdx := i + 1
		if reordered && i < len(j.execPlan.stages) {
			stage = &j.execPlan.stages[i]
			opIdx = j.execPlan.rightOperand[i]
		}
		if stage.ref.Join == sqlast.JoinLeft && stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual &&
			len(st.stagePlans[i].leftOnEqs) == 0 {
			st.stagePlans[i].leftOnEqs = appendSourceEqualities(st.stagePlans[i].leftOnEqs[:0], stage.ref.On.Expr, stage.index)
		}
		if stage.ref.Join != sqlast.JoinInner || st.operandFilters[opIdx].nullable {
			continue
		}
		// Attach single-table local conjuncts for opIdx.
		for _, expr := range st.operandFilters[opIdx].exprs {
			if err := j.prepareExpr(expr, stage); err == nil {
				st.stagePlans[i].extraWhere = append(st.stagePlans[i].extraWhere, expr)
			}
		}
		// When authored order is preserved, also attach cross-table WHERE
		// conjuncts whose highest referenced source is exactly opIdx and where
		// no referenced source is nullable.
		if !reordered {
			for _, c := range conjuncts {
				if c == nil || !exprSupportedByJoinEval(c) {
					continue
				}
				minSrc, maxSrc, ok := exprSourceRange(c)
				if !ok || minSrc == maxSrc || maxSrc != opIdx || minSrc < 0 {
					continue
				}
				anyNullable := false
				for s := minSrc; s <= maxSrc; s++ {
					if s >= len(st.operandFilters) || st.operandFilters[s].nullable {
						anyNullable = true
						break
					}
				}
				if anyNullable {
					continue
				}
				if err := j.prepareExpr(c, stage); err == nil {
					st.stagePlans[i].extraWhere = append(st.stagePlans[i].extraWhere, c)
				}
			}
		}
	}
	// Single-source filters on scans and probes share the stage 0 evaluator.
	if len(j.stages) > 0 {
		for opIdx := range st.operandFilters {
			for _, expr := range st.operandFilters[opIdx].exprs {
				_ = j.prepareExpr(expr, &j.stages[0])
			}
		}
	}
	st.extraPrepared = true
}

// collectOperandProjectedKeys gathers the sorted, deduplicated top-level field
// names of operand opIdx referenced anywhere outside stageIdx's exact primary
// key equality match (SELECT, WHERE, HAVING, GROUP BY, ORDER BY, and all other
// join stages). It returns ok=false when a whole-row reference, nested path,
// USING merge, window, or subquery requires full JSON materialization.
func appendOperandProjectedKeys(
	dst []string,
	owner *Statement,
	j *statementRelationJoin,
	stageIdx int,
	opIdx int,
) ([]string, bool) {
	if owner == nil || owner.tree == nil || j == nil {
		return dst, false
	}
	tree := owner.tree
	if tree.Set != nil || owner.window() != nil || owner.distinctOn != nil || owner.extAgg != nil {
		return dst, false
	}
	keys := dst[:0]
	addKey := func(p *sqlast.PathExpr) bool {
		if p == nil {
			return true
		}
		if p.MergedUsing != 0 {
			return false
		}
		if p.Source != opIdx {
			return true
		}
		if len(p.Segments) != 1 || p.Segments[0].IsIndex || p.Segments[0].Key == "" {
			return false
		}
		name := p.Segments[0].Key
		for _, k := range keys {
			if k == name {
				return true
			}
		}
		keys = append(keys, name)
		return len(keys) <= MaxProjectedJoinFields
	}
	var walkScalar func(sc *sqlast.ScalarExpr) bool
	var walkExpr func(e *sqlast.Expr) bool
	walkScalar = func(sc *sqlast.ScalarExpr) bool {
		if sc == nil {
			return true
		}
		if sc.Subquery() != nil {
			return false
		}
		if !addKey(sc.Path) || !walkScalar(sc.Left) || !walkScalar(sc.Right) || !walkScalar(sc.Else) {
			return false
		}
		for i := range sc.Whens {
			if !walkScalar(sc.Whens[i].Match) || !walkScalar(sc.Whens[i].Result) || !walkExpr(sc.Whens[i].Predicate) {
				return false
			}
		}
		return true
	}
	walkExpr = func(e *sqlast.Expr) bool {
		if e == nil {
			return true
		}
		if e.Subquery != nil {
			return false
		}
		if !addKey(e.Path) || !addKey(e.RightPath) || !walkScalar(e.ScalarLeft) || !walkScalar(e.ScalarRight) {
			return false
		}
		for _, k := range e.Kids {
			if !walkExpr(k) {
				return false
			}
		}
		return true
	}
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Window != nil || col.AggFilter != nil || len(col.AggOrder) > 0 {
			return nil, false
		}
		if !addKey(col.Path) || !walkScalar(col.Scalar) {
			return nil, false
		}
	}
	if !walkExpr(tree.Where) || !walkExpr(tree.Having) {
		return nil, false
	}
	for _, g := range tree.GroupBy {
		if !addKey(g) {
			return nil, false
		}
	}
	for i := range tree.OrderBy {
		if !addKey(tree.OrderBy[i].Path) || !walkScalar(tree.OrderBy[i].Scalar) {
			return nil, false
		}
	}
	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	for s := range j.stages {
		st := &j.stages[s]
		if reordered && s < len(j.execPlan.stages) {
			st = &j.execPlan.stages[s]
		}
		if len(st.using) > 0 {
			return nil, false
		}
		if s == stageIdx {
			// Skip only stageIdx's exact PK equality keys; residual ON expressions still need their fields.
			if st.ref.On != nil && st.ref.On.Residual && !walkExpr(st.ref.On.Expr) {
				return nil, false
			}
			continue
		}
		if st.ref.On != nil {
			for k := range st.ref.On.Keys {
				if !addKey(st.ref.On.Keys[k].Left) || !addKey(st.ref.On.Keys[k].Right) {
					return nil, false
				}
			}
			if !walkExpr(st.ref.On.Expr) {
				return nil, false
			}
		}
	}
	slices.Sort(keys)
	return keys, true
}

// appendProjectedJSON encodes decoded top-level scalar fields into a compact
// canonical JSON object in dst without heap allocations. Missing fields are
// omitted so IS MISSING, IS NULL, and COALESCE semantics stay exact.
func appendProjectedJSON(dst []byte, keys []string, vals []JoinProjectedValue) []byte {
	dst = append(dst, '{')
	wrote := false
	for i, key := range keys {
		v := vals[i]
		if v.Missing {
			continue
		}
		if wrote {
			dst = append(dst, ',')
		}
		wrote = true
		dst = append(dst, '"')
		dst = append(dst, key...)
		dst = append(dst, '"', ':')
		switch v.Kind {
		case TypeNull:
			dst = append(dst, "null"...)
		case TypeBool:
			if v.Bool {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case TypeNumber:
			dst = strconv.AppendInt(dst, v.Int64, 10)
		case TypeString:
			dst = append(dst, '"')
			dst = append(dst, v.Text...)
			dst = append(dst, '"')
		default:
			dst = append(dst, "null"...)
		}
	}
	return append(dst, '}')
}

func selectUsesSourceOutsideOn(tree *sqlast.SelectStmt, src int) bool {
	if tree == nil {
		return false
	}
	pathUses := func(p *sqlast.PathExpr) bool {
		return p != nil && p.Source == src
	}
	var scalarUses func(sc *sqlast.ScalarExpr) bool
	var exprUses func(e *sqlast.Expr) bool
	scalarUses = func(sc *sqlast.ScalarExpr) bool {
		if sc == nil {
			return false
		}
		if pathUses(sc.Path) || scalarUses(sc.Left) || scalarUses(sc.Right) || scalarUses(sc.Else) {
			return true
		}
		for i := range sc.Whens {
			if scalarUses(sc.Whens[i].Match) || scalarUses(sc.Whens[i].Result) || exprUses(sc.Whens[i].Predicate) {
				return true
			}
		}
		return false
	}
	exprUses = func(e *sqlast.Expr) bool {
		if e == nil {
			return false
		}
		if pathUses(e.Path) || pathUses(e.RightPath) || scalarUses(e.ScalarLeft) || scalarUses(e.ScalarRight) {
			return true
		}
		for _, k := range e.Kids {
			if exprUses(k) {
				return true
			}
		}
		return false
	}
	for i := range tree.Columns {
		if pathUses(tree.Columns[i].Path) || scalarUses(tree.Columns[i].Scalar) {
			return true
		}
	}
	if exprUses(tree.Where) || exprUses(tree.Having) {
		return true
	}
	for _, g := range tree.GroupBy {
		if pathUses(g) {
			return true
		}
	}
	for i := range tree.OrderBy {
		if pathUses(tree.OrderBy[i].Path) || scalarUses(tree.OrderBy[i].Scalar) {
			return true
		}
	}
	return false
}

func exprSupportedByJoinEval(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil || e.Agg != sqlast.AggNone {
		return false
	}
	if e.Path != nil && e.Path.MergedUsing != 0 {
		return false
	}
	if e.RightPath != nil && e.RightPath.MergedUsing != 0 {
		return false
	}
	switch e.Kind {
	case sqlast.ExprConstant:
		return e.Value.Kind == sqlast.OperandBool
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		if len(e.Kids) == 0 {
			return false
		}
		for _, k := range e.Kids {
			if !exprSupportedByJoinEval(k) {
				return false
			}
		}
		return true
	case sqlast.ExprCompare, sqlast.ExprIsNull, sqlast.ExprIsMissing,
		sqlast.ExprBetween, sqlast.ExprIn, sqlast.ExprLike,
		sqlast.ExprRegex, sqlast.ExprContains, sqlast.ExprJSONExists:
		return e.Path != nil
	default:
		return false
	}
}

func exprSourceRange(e *sqlast.Expr) (minSrc, maxSrc int, ok bool) {
	minSrc = math.MaxInt
	maxSrc = -1
	ok = true
	var walk func(node *sqlast.Expr)
	walk = func(node *sqlast.Expr) {
		if node == nil || !ok {
			return
		}
		if node.Path != nil {
			if node.Path.MergedUsing != 0 {
				ok = false
				return
			}
			if node.Path.Source < minSrc {
				minSrc = node.Path.Source
			}
			if node.Path.Source > maxSrc {
				maxSrc = node.Path.Source
			}
		}
		if node.RightPath != nil {
			if node.RightPath.MergedUsing != 0 {
				ok = false
				return
			}
			if node.RightPath.Source < minSrc {
				minSrc = node.RightPath.Source
			}
			if node.RightPath.Source > maxSrc {
				maxSrc = node.RightPath.Source
			}
		}
		for _, k := range node.Kids {
			walk(k)
		}
	}
	walk(e)
	if !ok || maxSrc < 0 {
		return 0, 0, false
	}
	return minSrc, maxSrc, true
}

func extractSelectLocalEqualities(
	where *sqlast.Expr,
	numSources int,
	nullable []bool,
	out [][]inljLocalEq,
) {
	if where == nil {
		return
	}
	var conjuncts []*sqlast.Expr
	collectWhereConjuncts(where, &conjuncts)
	for _, c := range conjuncts {
		if c == nil || c.Kind != sqlast.ExprCompare || c.Op != sqlast.OpEq || c.Negated ||
			c.Path == nil || c.RightPath != nil || c.Subquery != nil ||
			c.ScalarLeft != nil || c.ScalarRight != nil || c.Agg != sqlast.AggNone ||
			c.Path.MergedUsing != 0 {
			continue
		}
		src := c.Path.Source
		if src < 0 || src >= numSources || (src < len(nullable) && nullable[src]) {
			continue
		}
		var buf [128]byte
		ptr := string(c.Path.AppendPointer(buf[:0]))
		if ptr != "" {
			out[src] = append(out[src], inljLocalEq{
				path:    ptr,
				operand: c.Value,
				expr:    c,
			})
		}
	}
}

func appendSourceEqualities(dst []inljLocalEq, expr *sqlast.Expr, source int) []inljLocalEq {
	if expr == nil {
		return dst[:0]
	}
	var conjuncts []*sqlast.Expr
	collectWhereConjuncts(expr, &conjuncts)
	out := dst[:0]
	for _, c := range conjuncts {
		if c == nil || c.Kind != sqlast.ExprCompare || c.Op != sqlast.OpEq || c.Negated ||
			c.Path == nil || c.RightPath != nil || c.Subquery != nil ||
			c.ScalarLeft != nil || c.ScalarRight != nil || c.Agg != sqlast.AggNone ||
			c.Path.MergedUsing != 0 || c.Path.Source != source {
			continue
		}
		var buf [128]byte
		ptr := string(c.Path.AppendPointer(buf[:0]))
		if ptr != "" {
			out = append(out, inljLocalEq{path: ptr, operand: c.Value, expr: c})
		}
	}
	return out
}

func matchSingleKeyIndex(
	indexes []JoinIndexInfo,
	keyPtr string,
	localEqs []inljLocalEq,
) (inljIndexMatch, bool) {
	var best inljIndexMatch
	bestRank := 999
	for i := range indexes {
		idx := &indexes[i]
		if idx.ColumnCount == 0 {
			continue
		}
		var cand inljIndexMatch
		cand.index = *idx
		bound := 0
		for col := 0; col < int(idx.ColumnCount); col++ {
			colPtr := idx.Columns[col]
			if colPtr == keyPtr {
				cand.sources[col] = inljKeySource{kind: inljKeyFromJoin, joinIdx: 0}
				cand.joinKeyCount++
				bound++
				continue
			}
			foundLocal := false
			for _, eq := range localEqs {
				if eq.path == colPtr {
					cand.sources[col] = inljKeySource{kind: inljKeyFromOperand, operand: eq.operand}
					foundLocal = true
					break
				}
			}
			if foundLocal {
				bound++
				continue
			}
			break
		}
		if bound == 0 || cand.joinKeyCount == 0 {
			continue
		}
		full := bound == int(idx.ColumnCount)
		if !full && (idx.Primary || !idx.Prefixable) {
			continue
		}
		cand.arity = bound
		cand.fullMatch = full
		rank := scoreIndexMatch(cand)
		if rank < bestRank {
			best = cand
			bestRank = rank
		}
	}
	return best, bestRank < 999
}

func matchStageJoinIndex(
	stage *relationJoinStage,
	indexes []JoinIndexInfo,
	localEqs []inljLocalEq,
) (inljIndexMatch, bool) {
	if stage == nil || len(stage.keys) == 0 || len(indexes) == 0 {
		return inljIndexMatch{}, false
	}
	var best inljIndexMatch
	bestRank := 999
	for i := range indexes {
		idx := &indexes[i]
		if idx.ColumnCount == 0 {
			continue
		}
		var cand inljIndexMatch
		cand.index = *idx
		bound := 0
		for col := 0; col < int(idx.ColumnCount); col++ {
			colPtr := idx.Columns[col]
			matchedJoin := -1
			for k := range stage.keys {
				if !stage.keys[k].right.root && stage.keys[k].right.spec == colPtr {
					matchedJoin = k
					break
				}
			}
			if matchedJoin >= 0 {
				cand.sources[col] = inljKeySource{kind: inljKeyFromJoin, joinIdx: matchedJoin}
				cand.joinKeyCount++
				bound++
				continue
			}
			foundLocal := false
			for _, eq := range localEqs {
				if eq.path == colPtr {
					cand.sources[col] = inljKeySource{kind: inljKeyFromOperand, operand: eq.operand}
					foundLocal = true
					break
				}
			}
			if foundLocal {
				bound++
				continue
			}
			break
		}
		if bound == 0 || cand.joinKeyCount == 0 {
			continue
		}
		full := bound == int(idx.ColumnCount)
		if !full && (idx.Primary || !idx.Prefixable) {
			continue
		}
		cand.arity = bound
		cand.fullMatch = full
		rank := scoreIndexMatch(cand)
		if rank < bestRank {
			best = cand
			bestRank = rank
		}
	}
	return best, bestRank < 999
}

func matchRightStageLeftIndex(
	stage *relationJoinStage,
	indexes []JoinIndexInfo,
) (inljIndexMatch, bool) {
	if stage == nil || len(stage.keys) == 0 || len(indexes) == 0 {
		return inljIndexMatch{}, false
	}
	var best inljIndexMatch
	bestRank := 999
	for i := range indexes {
		idx := &indexes[i]
		if idx.ColumnCount == 0 {
			continue
		}
		var cand inljIndexMatch
		cand.index = *idx
		bound := 0
		for col := 0; col < int(idx.ColumnCount); col++ {
			colPtr := idx.Columns[col]
			matchedJoin := -1
			for k := range stage.keys {
				if !stage.keys[k].left.root && stage.keys[k].left.spec == colPtr {
					matchedJoin = k
					break
				}
			}
			if matchedJoin >= 0 {
				cand.sources[col] = inljKeySource{kind: inljKeyFromJoin, joinIdx: matchedJoin}
				cand.joinKeyCount++
				bound++
				continue
			}
			break
		}
		if bound == 0 || cand.joinKeyCount == 0 {
			continue
		}
		full := bound == int(idx.ColumnCount)
		if !full && (idx.Primary || !idx.Prefixable) {
			continue
		}
		cand.arity = bound
		cand.fullMatch = full
		rank := scoreIndexMatch(cand)
		if rank < bestRank {
			best = cand
			bestRank = rank
		}
	}
	return best, bestRank < 999
}

func matchLocalFilterIndex(
	indexes []JoinIndexInfo,
	localEqs []inljLocalEq,
) (inljIndexMatch, bool) {
	if len(indexes) == 0 || len(localEqs) == 0 {
		return inljIndexMatch{}, false
	}
	var best inljIndexMatch
	bestRank := 999
	for i := range indexes {
		idx := &indexes[i]
		if idx.ColumnCount == 0 {
			continue
		}
		var cand inljIndexMatch
		cand.index = *idx
		bound := 0
		for col := 0; col < int(idx.ColumnCount); col++ {
			colPtr := idx.Columns[col]
			found := false
			for _, eq := range localEqs {
				if eq.path == colPtr {
					cand.sources[col] = inljKeySource{kind: inljKeyFromOperand, operand: eq.operand}
					found = true
					break
				}
			}
			if !found {
				break
			}
			bound++
		}
		if bound == 0 {
			continue
		}
		full := bound == int(idx.ColumnCount)
		if !full && (idx.Primary || !idx.Prefixable) {
			continue
		}
		cand.arity = bound
		cand.fullMatch = full
		rank := scoreIndexMatch(cand)
		if rank < bestRank {
			best = cand
			bestRank = rank
		}
	}
	return best, bestRank < 999
}

func scoreIndexMatch(m inljIndexMatch) int {
	switch {
	case m.index.Primary && m.fullMatch:
		return 10 - m.arity
	case m.index.Unique && m.fullMatch:
		return 20 - m.arity
	case m.fullMatch:
		return 40 - m.arity*4 - m.joinKeyCount
	default:
		return 80 - m.arity*4 - m.joinKeyCount
	}
}

func hasLocalIndexMatch(indexes []JoinIndexInfo, localEqs []inljLocalEq) bool {
	_, ok := matchLocalFilterIndex(indexes, localEqs)
	return ok
}

func hasUniqueLocalIndexMatch(indexes []JoinIndexInfo, localEqs []inljLocalEq) bool {
	m, ok := matchLocalFilterIndex(indexes, localEqs)
	return ok && m.fullMatch && (m.index.Primary || m.index.Unique)
}

func estimateOperandRowsWithIndexes(meta JoinTableIndexMeta, localEqs []inljLocalEq) float64 {
	rows := float64(meta.RowCount)
	if rows <= 0 {
		rows = 1
	}
	if m, ok := matchLocalFilterIndex(meta.Indexes, localEqs); ok {
		if m.fullMatch && (m.index.Primary || m.index.Unique) {
			return 1
		}
		if m.fullMatch {
			return max(1, min(rows, max(2, rows*0.02)))
		}
		// Partial prefix selectivity improves sharply with each bound column:
		// a single leading column (often a tenant key) is far broader than a
		// multi-column prefix such as (tenant_id, account_id).
		switch {
		case m.arity <= 1:
			return max(1, min(rows, max(4, rows*0.50)))
		case m.arity == 2:
			return max(1, min(rows, max(4, rows*0.02)))
		default:
			return max(1, min(rows, max(4, rows*0.005)))
		}
	}
	if len(localEqs) > 0 {
		return max(1, rows*0.1)
	}
	return rows
}

func shouldPlanINLJ(
	outerEst float64,
	innerRows uint64,
	innerEstBytes int64,
	match inljIndexMatch,
	hasLimit bool,
) bool {
	if innerEstBytes >= inljMaterializationAvoidThresholdBytes {
		return true
	}
	if innerRows == 0 {
		return false
	}
	innerF := float64(innerRows)
	if match.index.Primary && match.fullMatch {
		if outerEst <= 64 && innerF >= outerEst {
			return true
		}
		if outerEst*8 < innerF {
			return true
		}
		return hasLimit && innerF >= outerEst
	}
	if match.fullMatch {
		if match.index.Unique && outerEst <= 64 && innerF >= outerEst {
			return true
		}
		if outerEst <= 64 && innerF > outerEst*2 {
			return true
		}
		if outerEst*16 < innerF {
			return true
		}
		return hasLimit && innerF > outerEst*4
	}
	// Prefix match on ordered exact index.
	if outerEst <= 32 && innerF > outerEst*8 {
		return true
	}
	if outerEst*32 < innerF {
		return true
	}
	return hasLimit && innerF > outerEst*16
}

func shouldExecuteINLJ(
	outerRows int,
	innerRows uint64,
	innerEstBytes int64,
	match inljIndexMatch,
	earlyStopLimit int,
	intermediateLimit int64,
) bool {
	if outerRows == 0 {
		return true
	}
	if innerRows == 0 {
		return true
	}
	// Always choose INLJ when materializing the inner table would threaten the
	// intermediate/join memory bound.
	memBound := intermediateLimit
	if memBound <= 0 || memBound > inljMaterializationAvoidThresholdBytes*2 {
		memBound = inljMaterializationAvoidThresholdBytes * 2
	}
	if innerEstBytes >= memBound/2 {
		return true
	}
	if earlyStopLimit >= 0 && uint64(earlyStopLimit)*4 < innerRows {
		return true
	}
	outerU := uint64(outerRows)
	if match.index.Primary && match.fullMatch {
		if outerRows <= 64 && innerRows >= outerU {
			return true
		}
		return outerU*4 < innerRows
	}
	if match.fullMatch {
		if match.index.Unique && outerRows <= 64 && innerRows >= outerU {
			return true
		}
		if outerRows <= 64 && innerRows > outerU*2 {
			return true
		}
		return outerU*16 < innerRows
	}
	// Prefix match on ordered exact index.
	if outerRows <= 32 && innerRows > outerU*8 {
		return true
	}
	return outerU*32 < innerRows
}

// resolveJoinIndexSource returns the active IndexedJoinSource for this
// execution: ExecOptions.JoinIndexSource when supplied by the driver/caller,
// or the built-in zero-alloc snapshot adapter over src otherwise.
func (j *statementRelationJoin) resolveJoinIndexSource(
	parent *Exec,
	src Source,
) IndexedJoinSource {
	if src.kind == sourceTableBatches {
		return nil // the tables' rows are the batches alone
	}
	if parent != nil && parent.Options.JoinIndexSource != nil {
		return parent.Options.JoinIndexSource
	}
	if src.kind == sourceDatabase || src.kind == sourceFileDatabase {
		st := j.ensureINLJ()
		st.snapAdapter.bind(src)
		return &st.snapAdapter
	}
	return nil
}

// runWithINLJ executes the statementRelationJoin pipeline with lazy operand
// materialization, local WHERE index pushdown on the driving table, and
// streaming Index Nested-Loop Join (INLJ) on indexed inner stages.
func (j *statementRelationJoin) runWithINLJ(
	owner *Statement,
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
) (Source, error) {
	for i := range j.lastPairs {
		j.lastPairs[i] = 0
		j.lastHash[i] = false
		j.lastBuildRows[i] = 0
		j.lastBuildRight[i] = true
		j.lastAlgorithm[i] = ""
		j.lastProbes[i] = 0
	}

	idxSource := j.resolveJoinIndexSource(parent, src)
	canUseINLJ := j.provenDomains || (parent != nil && parent.Options.JoinIndexSource != nil)
	if canUseINLJ {
		st := j.ensureINLJ()
		clear(st.operandFiltered)
		clear(st.stageFiltered)
		if !st.extraPrepared {
			if !st.configured {
				j.prepareOperandFilters(owner)
			}
			j.attachStageExtraWhere(owner)
		}
	}

	if canUseINLJ && idxSource != nil {
		if fusedSrc, handled, fErr := j.tryRunFused3WayLeftPK(owner, parent, idxSource, args, frame); fErr != nil {
			j.releaseExecution(frame)
			return Source{}, fErr
		} else if handled {
			return fusedSrc, nil
		}
	}

	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	firstIdx := 0
	if reordered {
		firstIdx = j.execPlan.firstOperand
	}

	// Special case: Stage 0 RIGHT OUTER JOIN where operand 0 is indexed and
	// operand 1 is the driving outer side.
	startStage := 0
	var left *relationSpool
	leftSlot := -1

	if canUseINLJ && idxSource != nil && !reordered && len(j.stages) > 0 &&
		j.stages[0].ref.Join == sqlast.JoinRight &&
		j.operands[0].physical && j.operands[1].lateral == nil && j.operands[1].fn == nil {
		if err := j.materializeOperandSmart(owner, parent, src, idxSource, args, frame, 1, canUseINLJ); err != nil {
			j.releaseExecution(frame)
			return Source{}, err
		}
		used, charge, pairs, probes, err := j.tryRunRightStage0INLJ(
			owner, parent, idxSource, &j.stages[0], &j.operands[0], j.operands[1].bound,
			&j.spools[0], args, frame,
		)
		if err != nil {
			j.releaseExecution(frame)
			return Source{}, err
		}
		if used {
			j.activeBytes[0] = charge
			j.lastPairs[0] = uint64(pairs)
			j.lastHash[0] = false
			j.lastBuildRows[0] = 0
			j.lastBuildRight[0] = false
			j.lastAlgorithm[0] = joinAlgoIndexNestedLoop
			j.lastProbes[0] = probes
			left = &j.spools[0]
			leftSlot = 0
			startStage = 1
		}
	}

	if startStage == 0 {
		if err := j.materializeOperandSmart(owner, parent, src, idxSource, args, frame, firstIdx, canUseINLJ); err != nil {
			j.releaseExecution(frame)
			return Source{}, err
		}
		left = j.operands[firstIdx].bound
	}

	j.keepPairs = false
	for i := startStage; i < len(j.stages); i++ {
		target := i & 1
		if j.activeBytes[target] != 0 {
			frame.intermediate.release(j.activeBytes[target])
			j.activeBytes[target] = 0
		}
		j.spools[target].reset()

		stage := &j.stages[i]
		opIdx := i + 1
		if reordered && i < len(j.execPlan.stages) {
			stage = &j.execPlan.stages[i]
			opIdx = j.execPlan.rightOperand[i]
		}
		op := &j.operands[opIdx]

		var (
			charge     int64
			pairs      int
			buildRows  int
			buildRight bool
			hashed     bool
			probes     uint64
			algo       string
			err        error
		)
		if op.lateral != nil {
			charge, pairs, err = op.lateral.runStage(
				j, stage, op, owner, parent, src, args,
				left, &j.spools[target], frame,
			)
			buildRows = op.boundRows()
			buildRight = true
			algo = stage.algorithm
		} else if op.fn != nil {
			charge, pairs, err = op.fn.runStage(
				j, stage, owner, parent, args, left, &j.spools[target], frame,
			)
			buildRows = op.fn.elems.rows
			buildRight = true
			algo = stage.algorithm
		} else {
			usedINLJ := false
			if canUseINLJ && idxSource != nil && op.physical {
				usedINLJ, charge, pairs, probes, err = j.tryRunStageINLJ(
					owner, parent, idxSource, i, stage, op, opIdx,
					left, &j.spools[target], args, frame,
				)
				if err != nil {
					j.releaseExecution(frame)
					return Source{}, err
				}
			}
			if usedINLJ {
				algo = joinAlgoIndexNestedLoop
				hashed = false
				buildRows = 0
				buildRight = false
			} else {
				if op.bound == nil {
					if err = j.materializeOperandSmart(owner, parent, src, idxSource, args, frame, opIdx, canUseINLJ); err != nil {
						j.releaseExecution(frame)
						return Source{}, err
					}
				}
				// The statement reads the last stage in place, and its
				// inputs stay until the execution is released.
				j.keepPairs = op.batched && i == len(j.stages)-1
				charge, pairs, buildRows, buildRight, hashed, err = j.runStage(
					stage, left, op.bound,
					&j.spools[target], parent.Options, args, frame,
				)
				algo = stage.algorithm
				if algo == joinAlgoIndexNestedLoop {
					if hashed {
						algo = "composite-hash"
					} else {
						algo = "bounded-nested-loop"
					}
				}
			}
		}
		if err != nil {
			j.releaseExecution(frame)
			return Source{}, err
		}
		j.activeBytes[target] = charge
		j.lastPairs[i] = uint64(pairs)
		j.lastHash[i] = hashed
		j.lastBuildRows[i] = uint64(buildRows)
		j.lastBuildRight[i] = buildRight
		j.lastAlgorithm[i] = algo
		j.lastProbes[i] = probes

		if leftSlot >= 0 && leftSlot != target && !j.keepPairs {
			if err := j.spools[target].detachOwner(&j.spools[leftSlot], parent.Options.Cancel, frame, &j.activeBytes[target]); err != nil {
				j.releaseExecution(frame)
				return Source{}, err
			}
			frame.intermediate.release(j.activeBytes[leftSlot])
			j.activeBytes[leftSlot] = 0
			j.spools[leftSlot].reset()
		}
		left = &j.spools[target]
		leftSlot = target
	}

	j.final = left
	j.publishStats(left)
	return fromRelationSpool(left), nil
}

// materializeOperandSmart materializes one join operand, pushing safe local
// single-table WHERE equality predicates directly into Primary Key or Exact
// Secondary Index probes when available (0 allocs, zero full scan!).
func (j *statementRelationJoin) materializeOperandSmart(
	owner *Statement,
	parent *Exec,
	src Source,
	idxSource IndexedJoinSource,
	args []any,
	frame *statementFrame,
	index int,
	canPushLocal bool,
) error {
	op := &j.operands[index]
	if op.captureKey {
		return op.materializeMutationTarget(src, parent.Options.Cancel, frame)
	}
	if op.physical && canPushLocal && idxSource != nil && j.inlj != nil &&
		index < len(j.inlj.operandFilters) {
		f := &j.inlj.operandFilters[index]
		if !f.nullable && len(f.eqs) > 0 {
			if prober, ok := idxSource.JoinProber(op.ref.Name); ok && prober != nil {
				st := j.inlj
				st.indexesBuf = prober.AppendJoinIndexes(st.indexesBuf[:0])
				if match, matched := matchLocalFilterIndex(st.indexesBuf, f.eqs); matched {
					return j.materializeOperandViaIndex(
						parent, prober, match, f.exprs, args, frame, index,
					)
				}
			}
		}
	}
	if err := j.materializeOperandWithProvider(owner, parent, src, idxSource, args, frame, index); err != nil {
		return err
	}
	if !op.physical || !j.provenDomains || owner.tree.Correlation != nil || owner.correlation != nil ||
		j.inlj == nil || index >= len(j.inlj.operandFilters) || len(j.stages) == 0 {
		return nil
	}
	f := &j.inlj.operandFilters[index]
	if f.nullable || len(f.exprs) == 0 || op.bound != &op.spool || len(op.spool.columns) == 0 {
		return nil
	}
	return j.filterScannedOperand(index, f.exprs, args, parent.Options.Cancel)
}

// filterScannedOperand applies single-source WHERE conjuncts before joining.
// Its private spool holds a document, or a batch's columns, per row. Compact them
// in place, keeping the original slab charge until the operand is released.
// The completed join still evaluates the original WHERE expression.
func (j *statementRelationJoin) filterScannedOperand(index int, exprs []*sqlast.Expr, args []any, cancel *CancelFlag) error {
	st := j.inlj
	input := &j.operands[index].spool
	j.bindOperandView(index, input)
	n := 0
next:
	for i := range input.rows {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return err
		}
		for _, expr := range exprs {
			value, err := j.evalJoinExpr(&j.stages[0], expr, &st.evalView, input, i, i, args)
			if err != nil {
				return err
			}
			if value != triTrue {
				continue next
			}
		}
		for _, column := range input.columns {
			column.cells[n] = column.cells[i]
		}
		n++
	}
	for c := range input.columns {
		input.columns[c].cells = input.columns[c].cells[:n]
	}
	input.rows = n
	st.operandFiltered[index] = true
	return nil
}

func (j *statementRelationJoin) materializeOperandWithProvider(
	owner *Statement,
	parent *Exec,
	src Source,
	idxSource IndexedJoinSource,
	args []any,
	frame *statementFrame,
	index int,
) error {
	op := &j.operands[index]
	if op.physical && idxSource != nil {
		if provider, ok := idxSource.(JoinTableSourceProvider); ok {
			op.bound = nil
			op.spool.reset()
			op.active = 0
			if err := cancellationError(parent.Options.Cancel); err != nil {
				return err
			}
			nestedSource, err := provider.TableSource(op.ref.Name)
			if err != nil {
				return err
			}
			op.exec.Options = parent.Options
			op.exec.Options.JoinIndexSource = nil
			op.exec.Options.ResultRows = -1
			op.exec.Options.ResultBytes = frame.intermediate.remaining()
			if op.exec.Options.ResultBytes == 0 {
				return &IntermediateBudgetError{
					Resource: "joined physical relation result",
					Bytes:    saturatedBytes(frame.intermediate.used, 1),
					Limit:    frame.intermediate.limit,
				}
			}
			if err := op.query.RunInto(&op.exec, nestedSource); err != nil {
				var resultErr *ResultBudgetError
				if errorsAsResultBudget(err, &resultErr, op.exec.Options.ResultBytes) {
					return &IntermediateBudgetError{
						Resource: "joined physical relation result",
						Bytes:    saturatedBytes(frame.intermediate.used, resultErr.Bytes),
						Limit:    frame.intermediate.limit,
					}
				}
				return err
			}
			cursor := op.cursor.cursor(&op.exec.Result)
			resultBytes := op.exec.Result.resultBytesUsed
			if err := frame.intermediate.reserve("joined operand result", resultBytes); err != nil {
				return err
			}
			charge, err := op.spool.materialize(
				cursor, op.columns, frame, parent.Options.Cancel,
				"joined operand spool",
			)
			frame.intermediate.release(resultBytes)
			clearExecBorrowedViews(&op.exec)
			if err != nil {
				return err
			}
			op.active = charge
			op.bound = &op.spool
			return nil
		}
	}
	return j.materializeOperand(owner, parent, src, args, frame, index)
}

func (j *statementRelationJoin) materializeOperandViaIndex(
	parent *Exec,
	prober JoinKeyProber,
	match inljIndexMatch,
	localExprs []*sqlast.Expr,
	args []any,
	frame *statementFrame,
	index int,
) error {
	op := &j.operands[index]
	op.bound = nil
	op.spool.reset()
	op.active = 0
	cancel := parent.Options.Cancel
	if err := cancellationError(cancel); err != nil {
		return err
	}

	st := j.inlj
	for c := 0; c < match.arity; c++ {
		val, known, err := j.joinOperand(match.sources[c].operand, args)
		if err != nil {
			return err
		}
		if !known || val.kind == kindNull {
			// Equality against NULL is always UNKNOWN -> 0 matching rows!
			if err := op.spool.begin(0, 1, 0); err != nil {
				return err
			}
			op.bound = &op.spool
			if index < len(st.operandFiltered) {
				st.operandFiltered[index] = true
			}
			return nil
		}
		// Copy numeric text if it borrows j.literalText (which the next
		// joinOperand call resets).
		if val.kind == kindNumber && !val.isInt && len(val.num) > 0 {
			if len(val.num) <= len(st.localKeyText[c]) {
				n := copy(st.localKeyText[c][:], val.num)
				val.num = st.localKeyText[c][:n]
			} else {
				cp := make([]byte, len(val.num))
				copy(cp, val.num)
				val.num = cp
			}
		}
		st.localProbeKeys[c] = scalarToJoinKeyValue(val)
	}

	// Compile fast local predicates once before probing (zero allocs).
	stage0 := &j.stages[0]
	var fastBuf [8]inljFastLocalPred
	var fastPreds []inljFastLocalPred
	allFast := len(localExprs) > 0 && len(localExprs) <= len(fastBuf)
	if allFast {
		fastPreds = fastBuf[:len(localExprs)]
		for idx, expr := range localExprs {
			if expr == nil || expr.Negated || expr.Path == nil || expr.Path.MergedUsing != 0 ||
				len(expr.Path.Segments) != 1 || expr.Path.Segments[0].IsIndex ||
				expr.RightPath != nil || expr.Subquery != nil ||
				expr.ScalarLeft != nil || expr.ScalarRight != nil || expr.Agg != sqlast.AggNone {
				allFast = false
				break
			}
			key := expr.Path.Segments[0].Key
			switch {
			case expr.Kind == sqlast.ExprIsNull:
				fastPreds[idx] = inljFastLocalPred{kind: inljFastLocalIsNull, key: key}
			case expr.Kind == sqlast.ExprCompare && expr.Op == sqlast.OpEq:
				val, known, vErr := j.joinOperand(expr.Value, args)
				if vErr != nil || !known {
					allFast = false
					break
				}
				switch {
				case val.kind == kindNumber && val.isInt:
					fastPreds[idx] = inljFastLocalPred{kind: inljFastLocalEqInt, key: key, ival: val.ival}
				case val.kind == kindString:
					fastPreds[idx] = inljFastLocalPred{kind: inljFastLocalEqStr, key: key, sval: val.sval}
				case val.kind == kindBool:
					fastPreds[idx] = inljFastLocalPred{kind: inljFastLocalEqBool, key: key, bval: val.bval}
				default:
					allFast = false
				}
			default:
				allFast = false
			}
			if !allFast {
				break
			}
		}
	}

	// Fast streaming path: project only referenced columns straight from
	// CompactPrimaryStripeView masks via VisitMasksProjectedBounds, avoiding
	// full JSON document rendering and st.localProbe double-copying.
	if !match.index.Primary && index < len(st.operandFilters) && allFast {
		projKeys := st.operandFilters[index].projKeys
		if len(projKeys) > 0 && len(projKeys) <= MaxProjectedJoinFields {
			if projProber, hasProj := prober.(ProjectedIndexKeyProber); hasProj {
				allMapped := true
				for idx := range fastPreds {
					colIdx := -1
					for ci, pk := range projKeys {
						if pk == fastPreds[idx].key {
							colIdx = ci
							break
						}
					}
					if colIdx < 0 {
						allMapped = false
						break
					}
					fastPreds[idx].colIdx = colIdx
				}
				if allMapped {
					if err := op.spool.beginGrow(0, 1); err != nil {
						return err
					}
					if len(localExprs) > 0 {
						st.evalScratchCol[0] = spoolCell{flags: uint8(kindContainer) | spoolFlagExternal, rawOff: 0, slabID: spoolSlabNone, ival: -1}
						st.evalScratchCols[0] = spoolColumn{cells: st.evalScratchCol[:]}
						st.evalScratch.columns = st.evalScratchCols[:]
						st.evalScratch.extScalars = st.evalScratchExt[:]
						st.evalScratch.rows = 1
						j.bindOperandView(index, &st.evalScratch)
					}
					st.maskRecv = inljMaskBatchState{
						j:             j,
						op:            op,
						frame:         frame,
						cancel:        cancel,
						stage0:        stage0,
						index:         index,
						localExprs:    localExprs,
						args:          args,
						projKeys:      projKeys,
						fastPredCount: len(fastPreds),
						rowCellB:      int64(unsafe.Sizeof(spoolCell{})),
						allFast:       true,
					}
					copy(st.maskRecv.fastPreds[:], fastPreds)
					if err := projProber.ProbeIndexProjectedInto(
						match.index.Name, st.localProbeKeys[:match.arity], projKeys, &st.maskScratch, &st.maskRecv,
					); err != nil {
						charge := st.maskRecv.charge
						st.maskRecv = inljMaskBatchState{}
						op.spool.reset()
						frame.intermediate.release(charge)
						return err
					}
					charge := st.maskRecv.charge
					emitted := st.maskRecv.emitted
					st.maskRecv = inljMaskBatchState{}
					op.spool.rows = emitted
					op.spool.plannedData = op.spool.dataLen
					op.active = charge
					op.bound = &op.spool
					if index < len(st.operandFiltered) {
						st.operandFiltered[index] = true
					}
					return nil
				}
			}
		}
	}

	st.localProbe.Reset()
	if match.index.Primary {
		if _, err := prober.ProbePrimaryInto(st.localProbeKeys[:match.arity], &st.localProbe); err != nil {
			return err
		}
	} else {
		if err := prober.ProbeIndexInto(match.index.Name, st.localProbeKeys[:match.arity], &st.localProbe); err != nil {
			return err
		}
	}

	count := st.localProbe.Count()
	var charge int64
	if err := op.spool.beginGrow(0, 1); err != nil {
		return err
	}
	rowCellBytes := int64(unsafe.Sizeof(spoolCell{}))

	if len(localExprs) > 0 {
		st.evalScratchCol[0] = spoolCell{flags: uint8(kindContainer) | spoolFlagExternal, rawOff: 0, slabID: spoolSlabNone, ival: -1}
		st.evalScratchCols[0] = spoolColumn{cells: st.evalScratchCol[:]}
		st.evalScratch.columns = st.evalScratchCols[:]
		st.evalScratch.extScalars = st.evalScratchExt[:]
		st.evalScratch.rows = 1
		j.bindOperandView(index, &st.evalScratch)
	}

	emitted := 0
	for i := 0; i < count; i++ {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			op.spool.reset()
			frame.intermediate.release(charge)
			return err
		}
		doc := st.localProbe.Document(i)
		if len(localExprs) > 0 {
			keep := true
			needSlow := !allFast
			if allFast {
				for _, fp := range fastPreds {
					rawVal, found, ok := findFlatObjectKeyLastWins(doc, fp.key)
					if !ok {
						needSlow = true
						break
					}
					switch fp.kind {
					case inljFastLocalIsNull:
						if found && (len(rawVal) != 4 || string(rawVal) != "null") {
							keep = false
						}
					case inljFastLocalEqInt:
						if !found {
							keep = false
						} else if iv, iok := parseFastJSONInt64(rawVal); iok {
							if iv != fp.ival {
								keep = false
							}
						} else {
							needSlow = true
						}
					case inljFastLocalEqStr:
						if !found || len(rawVal) < 2 || rawVal[0] != '"' || rawVal[len(rawVal)-1] != '"' {
							if !found {
								keep = false
							} else {
								needSlow = true
							}
						} else {
							inner := rawVal[1 : len(rawVal)-1]
							escaped := false
							for b := range inner {
								if inner[b] == '\\' {
									escaped = true
									break
								}
							}
							if escaped {
								needSlow = true
							} else if string(inner) != fp.sval {
								keep = false
							}
						}
					case inljFastLocalEqBool:
						if !found {
							keep = false
						} else if fp.bval {
							if len(rawVal) != 4 || string(rawVal) != "true" {
								keep = false
							}
						} else if len(rawVal) != 5 || string(rawVal) != "false" {
							keep = false
						}
					}
					if !keep || needSlow {
						break
					}
				}
			}
			if needSlow {
				keep = true
				st.evalScratchExt[0] = scalar{kind: kindContainer, raw: doc}
				for _, expr := range localExprs {
					tv, err := j.evalJoinExpr(stage0, expr, &st.evalView, &st.evalScratch, 0, 0, args)
					if err != nil {
						op.spool.reset()
						frame.intermediate.release(charge)
						return err
					}
					if tv != triTrue {
						keep = false
						break
					}
				}
			}
			if !keep {
				continue
			}
		}
		if err := reserveSpoolBytes(frame, "joined indexed operand spool", &charge, rowCellBytes); err != nil {
			op.spool.reset()
			frame.intermediate.release(charge)
			return err
		}
		slabID, off, owned, err := op.spool.appendOwnedBytesGrowSpan(doc, cancel, frame, "joined indexed operand spool", &charge)
		if err != nil {
			op.spool.reset()
			frame.intermediate.release(charge)
			return err
		}
		op.spool.columns[0].cells = append(op.spool.columns[0].cells, op.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned))))
		emitted++
	}
	op.spool.rows = emitted
	op.spool.plannedData = op.spool.dataLen
	op.active = charge
	op.bound = &op.spool
	if index < len(st.operandFiltered) {
		st.operandFiltered[index] = true
	}
	return nil
}

// bindOperandView lets the same evaluator filter a full scan or an indexed
// probe. Stage 0 reads its right operand from column zero and all others
// at their original offsets. Bind once per operand, outside the row loop.
func (j *statementRelationJoin) bindOperandView(index int, input *relationSpool) {
	st := j.inlj
	offset := j.sources[index].offset
	end := offset + len(input.columns)
	if cap(st.evalViewCols) < end {
		st.evalViewCols = make([]spoolColumn, max(len(j.operands), end))
	} else {
		clear(st.evalViewCols)
	}
	st.evalViewCols = st.evalViewCols[:end]
	for c, col := range input.columns {
		st.evalViewCols[offset+c] = spoolColumn{cells: col.cells, owner: input.colOwner(c)}
	}
	st.evalView.columns, st.evalView.rows = st.evalViewCols, input.rows
}

func (j *statementRelationJoin) tryRunStageINLJ(
	owner *Statement,
	parent *Exec,
	idxSource IndexedJoinSource,
	stageIdx int,
	stage *relationJoinStage,
	op *relationJoinOperand,
	opIdx int,
	left *relationSpool,
	out *relationSpool,
	args []any,
	frame *statementFrame,
) (used bool, charge int64, pairs int, probes uint64, err error) {
	if stage.ref.Join != sqlast.JoinInner && stage.ref.Join != sqlast.JoinLeft {
		return false, 0, 0, 0, nil
	}
	if len(stage.keys) == 0 {
		return false, 0, 0, 0, nil
	}
	prober, ok := idxSource.JoinProber(op.ref.Name)
	if !ok || prober == nil {
		return false, 0, 0, 0, nil
	}

	st := j.ensureINLJ()
	st.indexesBuf = prober.AppendJoinIndexes(st.indexesBuf[:0])
	if len(st.indexesBuf) == 0 {
		return false, 0, 0, 0, nil
	}

	var innerEqs []inljLocalEq
	if stage.ref.Join == sqlast.JoinInner && opIdx < len(st.operandFilters) && !st.operandFilters[opIdx].nullable {
		innerEqs = st.operandFilters[opIdx].eqs
	} else if stage.ref.Join == sqlast.JoinLeft && stageIdx < len(st.stagePlans) {
		innerEqs = st.stagePlans[stageIdx].leftOnEqs
	}

	match, matched := matchStageJoinIndex(stage, st.indexesBuf, innerEqs)
	if !matched {
		return false, 0, 0, 0, nil
	}

	if stageIdx < len(st.stageFiltered) {
		st.stageFiltered[stageIdx] = true
	}
	earlyStopLimit := j.stageEarlyStopLimit(owner, stageIdx, args)
	interLimit := int64(-1)
	if frame != nil {
		interLimit = frame.intermediate.limit
	}
	if !shouldExecuteINLJ(left.rows, prober.RowCount(), prober.EstimatedBytes(), match, earlyStopLimit, interLimit) {
		// When a projected sorted-leaf batch PK prober is active with narrow
		// projection, PK probing beats scanning + hashing an equal-or-larger inner table.
		allowBatchPK := false
		if match.index.Primary && match.fullMatch && stageIdx < len(st.stagePlans) {
			pks := st.stagePlans[stageIdx].projKeys
			if len(pks) > 0 && len(pks) <= 4 && uint64(left.rows) <= prober.RowCount() {
				if _, ok := prober.(BatchJoinKeyProber); ok {
					allowBatchPK = true
				}
			}
		}
		if !allowBatchPK {
			if stageIdx < len(st.stageFiltered) {
				st.stageFiltered[stageIdx] = false
			}
			return false, 0, 0, 0, nil
		}
	}

	var extraWhere []*sqlast.Expr
	var projKeys []string
	if stageIdx < len(st.stagePlans) {
		extraWhere = st.stagePlans[stageIdx].extraWhere
		projKeys = st.stagePlans[stageIdx].projKeys
	}
	charge, pairs, probes, err = j.runStageINLJ(
		stage, op, prober, match, extraWhere, projKeys, earlyStopLimit,
		left, out, parent.Options, args, frame,
	)
	return true, charge, pairs, probes, err
}

func (j *statementRelationJoin) stageEarlyStopLimit(
	owner *Statement,
	stageIdx int,
	args []any,
) int {
	if owner == nil || owner.tree == nil || stageIdx != len(j.stages)-1 {
		return -1
	}
	if owner.tree.Limit == nil || len(owner.tree.OrderBy) != 0 ||
		len(owner.tree.GroupBy) != 0 || owner.tree.Distinct ||
		owner.tree.Having != nil || selectHasAggregate(owner.tree) ||
		owner.window() != nil || owner.distinctOn != nil || owner.extAgg != nil {
		return -1
	}
	// Verify every top-level WHERE conjunct has already been enforced by our
	// operand/stage filters so stopping early never returns too few rows after
	// post-join WHERE filtering.
	if owner.tree.Where != nil && !j.allWhereConjunctsCovered(owner.tree.Where) {
		return -1
	}
	limitVal, err := rowCount(owner.tree.Limit, args, "LIMIT")
	if err != nil {
		return -1
	}
	offsetVal := 0
	if owner.tree.Offset != nil {
		offsetVal, err = rowCount(owner.tree.Offset, args, "OFFSET")
		if err != nil {
			return -1
		}
	}
	bound := offsetVal + limitVal
	if bound < offsetVal {
		return -1
	}
	return bound
}

func (j *statementRelationJoin) allWhereConjunctsCovered(where *sqlast.Expr) bool {
	if j.inlj == nil {
		return false
	}
	conjuncts := j.inlj.whereConjuncts
	if len(conjuncts) == 0 && where != nil {
		return false
	}
	for _, c := range conjuncts {
		if c == nil {
			continue
		}
		covered := false
		for i := range j.inlj.operandFilters {
			if i >= len(j.inlj.operandFiltered) || !j.inlj.operandFiltered[i] {
				continue
			}
			for _, e := range j.inlj.operandFilters[i].exprs {
				if e == c {
					covered = true
					break
				}
			}
			if covered {
				break
			}
		}
		if !covered {
			for i := range j.inlj.stagePlans {
				if i >= len(j.inlj.stageFiltered) || !j.inlj.stageFiltered[i] {
					continue
				}
				for _, e := range j.inlj.stagePlans[i].extraWhere {
					if e == c {
						covered = true
						break
					}
				}
				if covered {
					break
				}
			}
		}
		if !covered {
			return false
		}
	}
	return true
}

func (j *statementRelationJoin) runStageINLJ(
	stage *relationJoinStage,
	op *relationJoinOperand,
	prober JoinKeyProber,
	match inljIndexMatch,
	extraWhere []*sqlast.Expr,
	projKeys []string,
	earlyStopLimit int,
	left *relationSpool,
	out *relationSpool,
	options ExecOptions,
	args []any,
	frame *statementFrame,
) (charge int64, pairs int, probes uint64, err error) {
	cancel := options.Cancel
	if err := cancellationError(cancel); err != nil {
		return 0, 0, 0, err
	}
	pairLimit, err := normalizeJoinPairBytes(options)
	if err != nil {
		return 0, 0, 0, err
	}

	// Prepare op.spool to own probed right-hand JSON documents for the lifetime
	// of this statementRelationJoin execution (surviving j.spools[0/1] swaps!).
	op.spool.reset()
	op.active = 0
	op.bound = nil

	if err := out.beginGrow(0, stage.outputColumns); err != nil {
		return 0, 0, 0, err
	}
	if left.rows == 0 || earlyStopLimit == 0 {
		out.rows = 0
		out.plannedData = 0
		return 0, 0, 0, nil
	}

	// Pre-resolve any constant/parameter columns in the matched index once into st!
	st := j.inlj
	constNull := false
	for c := 0; c < match.arity; c++ {
		if match.sources[c].kind != inljKeyFromOperand {
			continue
		}
		val, known, err := j.joinOperand(match.sources[c].operand, args)
		if err != nil {
			return 0, 0, 0, err
		}
		if !known || val.kind == kindNull {
			constNull = true
			break
		}
		if val.kind == kindNumber && !val.isInt && len(val.num) > 0 {
			if len(val.num) <= len(st.stageConstText[c]) {
				n := copy(st.stageConstText[c][:], val.num)
				val.num = st.stageConstText[c][:n]
			} else {
				cp := make([]byte, len(val.num))
				copy(cp, val.num)
				val.num = cp
			}
		}
		st.stageConstKeys[c] = scalarToJoinKeyValue(val)
	}

	rowCellBytes := saturatedProduct(int64(stage.outputColumns), int64(unsafe.Sizeof(spoolCell{})))
	isLeft := stage.ref.Join == sqlast.JoinLeft
	hasResidual := stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual
	hasUsing := len(stage.using) != 0

	// Prepare reusable 1-row rightScratch spool for residual ON, extraWhere, USING.
	if err := st.rightScratch.beginGrow(1, 1); err != nil {
		return 0, 0, 0, err
	}
	st.rightScratch.rows = 1

	// If a pushed-down constant predicate was NULL, no inner row can match!
	if constNull {
		if isLeft {
			for lrow := 0; lrow < left.rows; lrow++ {
				if err := cancellationCheckpoint(cancel, lrow); err != nil {
					out.reset()
					frame.intermediate.release(charge)
					return 0, 0, 0, err
				}
				nextPairs, emitErr := j.emitStageINLJPair(
					stage, op, left, out, lrow, nil, false, hasUsing,
					pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
				)
				if emitErr != nil {
					out.reset()
					frame.intermediate.release(charge)
					return 0, 0, 0, emitErr
				}
				pairs = nextPairs
				if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
					break
				}
			}
		}
		out.rows = pairs
		out.plannedData = out.dataLen
		return charge, pairs, 0, nil
	}

	var leftKeyStack [4]scalar
	var leftKeys []scalar
	if len(stage.keys) <= len(leftKeyStack) {
		leftKeys = leftKeyStack[:len(stage.keys)]
	} else {
		j.probeKeys = resize(j.probeKeys, len(stage.keys))
		leftKeys = j.probeKeys
	}

	skipExactPKVerify := false
	if j.provenDomains && match.index.Primary && match.fullMatch {
		if ep, ok := prober.(ExactPrimaryKeyProber); ok && ep.ExactPrimaryKeyMatch() {
			allCovered := true
			for k := range stage.keys {
				if stage.keys[k].right.root {
					allCovered = false
					break
				}
				covered := false
				for c := 0; c < match.arity; c++ {
					if match.sources[c].kind == inljKeyFromJoin && match.sources[c].joinIdx == k {
						covered = true
						break
					}
				}
				if !covered {
					allCovered = false
					break
				}
			}
			skipExactPKVerify = allCovered
		}
	}

	var batchProber BatchJoinKeyProber
	if match.index.Primary && match.fullMatch {
		if bp, ok := prober.(BatchJoinKeyProber); ok {
			batchProber = bp
			batchProber.BeginPrimaryBatch()
			defer batchProber.EndPrimaryBatch()
		}
	}
	useProjBatch := batchProber != nil && skipExactPKVerify && len(projKeys) > 0 && len(projKeys) <= MaxProjectedJoinFields

	// Stack-compile extraWhere predicates against projKeys so projected PK
	// hits check filters directly on typed JoinProjectedValue scalars without
	// calling evalJoinExpr or findFlatObjectKeyLastWins.
	var stageExtraBuf [8]inljFastLocalPred
	var stageExtraFast []inljFastLocalPred
	extraAllFast := useProjBatch && len(extraWhere) > 0 && len(extraWhere) <= len(stageExtraBuf)
	if extraAllFast {
		stageExtraFast = stageExtraBuf[:len(extraWhere)]
		for idx, expr := range extraWhere {
			if expr == nil || expr.Negated || expr.Path == nil || expr.Path.MergedUsing != 0 ||
				len(expr.Path.Segments) != 1 || expr.Path.Segments[0].IsIndex ||
				expr.RightPath != nil || expr.Subquery != nil ||
				expr.ScalarLeft != nil || expr.ScalarRight != nil || expr.Agg != sqlast.AggNone {
				extraAllFast = false
				break
			}
			key := expr.Path.Segments[0].Key
			colIdx := -1
			for ci, pk := range projKeys {
				if pk == key {
					colIdx = ci
					break
				}
			}
			if colIdx < 0 {
				extraAllFast = false
				break
			}
			switch {
			case expr.Kind == sqlast.ExprIsNull:
				stageExtraFast[idx] = inljFastLocalPred{kind: inljFastLocalIsNull, colIdx: colIdx}
			case expr.Kind == sqlast.ExprCompare && expr.Op == sqlast.OpEq:
				val, known, vErr := j.joinOperand(expr.Value, args)
				if vErr != nil || !known {
					extraAllFast = false
					break
				}
				switch {
				case val.kind == kindNumber && val.isInt:
					stageExtraFast[idx] = inljFastLocalPred{kind: inljFastLocalEqInt, colIdx: colIdx, ival: val.ival}
				case val.kind == kindString:
					stageExtraFast[idx] = inljFastLocalPred{kind: inljFastLocalEqStr, colIdx: colIdx, sval: val.sval}
				case val.kind == kindBool:
					stageExtraFast[idx] = inljFastLocalPred{kind: inljFastLocalEqBool, colIdx: colIdx, bval: val.bval}
				default:
					extraAllFast = false
				}
			default:
				extraAllFast = false
			}
			if !extraAllFast {
				break
			}
		}
	}

	for lrow := 0; lrow < left.rows; lrow++ {
		if cancel != nil {
			if err := cancellationCheckpoint(cancel, lrow); err != nil {
				out.reset()
				frame.intermediate.release(charge)
				return 0, 0, probes, err
			}
		}

		// Extract all join keys for this outer row into stack buffer (0 allocs!).
		j.probeText = j.probeText[:0]
		allKnown := true
		for k := range stage.keys {
			val, keyErr := relationJoinPathScalar(left, lrow, stage.keys[k].left, &j.probeText)
			if keyErr != nil {
				out.reset()
				frame.intermediate.release(charge)
				return 0, 0, probes, keyErr
			}
			leftKeys[k] = val
			if val.kind == kindNull {
				allKnown = false
			}
		}

		if !allKnown {
			if isLeft {
				nextPairs, emitErr := j.emitStageINLJPair(
					stage, op, left, out, lrow, nil, false, hasUsing,
					pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
				)
				if emitErr != nil {
					out.reset()
					frame.intermediate.release(charge)
					return 0, 0, probes, emitErr
				}
				pairs = nextPairs
				if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
					break
				}
			}
			continue
		}

		// Build index probe key tuple into st.stageProbeKeys (0 allocs!).
		probeable := true
		exactScalarKeys := skipExactPKVerify
		for c := 0; c < match.arity; c++ {
			src := match.sources[c]
			var kv JoinKeyValue
			if src.kind == inljKeyFromJoin {
				kv = scalarToJoinKeyValue(leftKeys[src.joinIdx])
				if kv.Kind == TypeNull || kv.Kind == TypeJSON || kv.Kind == TypeAny {
					probeable = false
					break
				}
			} else {
				kv = st.stageConstKeys[c]
			}
			if exactScalarKeys && kv.Kind != TypeBool && kv.Kind != TypeString && (kv.Kind != TypeNumber || !kv.IsInt) {
				exactScalarKeys = false
			}
			st.stageProbeKeys[c] = kv
		}

		matched := false
		extraAlreadyChecked := false
		if probeable {
			st.probe.Reset()
			probes++
			if match.index.Primary {
				if useProjBatch && exactScalarKeys {
					found, projected, pErr := batchProber.ProbePrimaryProjectedBatch(
						st.stageProbeKeys[:match.arity], projKeys, st.projVals[:len(projKeys)],
					)
					if pErr != nil {
						err = pErr
					} else if projected {
						if found {
							keep := true
							if extraAllFast {
								for _, fp := range stageExtraFast {
									v := st.projVals[fp.colIdx]
									switch fp.kind {
									case inljFastLocalIsNull:
										if !v.Missing && v.Kind != TypeNull {
											keep = false
										}
									case inljFastLocalEqInt:
										if v.Missing || v.Kind != TypeNumber || v.Int64 != fp.ival {
											keep = false
										}
									case inljFastLocalEqStr:
										if v.Missing || v.Kind != TypeString || string(v.Text) != fp.sval {
											keep = false
										}
									case inljFastLocalEqBool:
										if v.Missing || v.Kind != TypeBool || v.Bool != fp.bval {
											keep = false
										}
									}
									if !keep {
										break
									}
								}
								extraAlreadyChecked = true
							}
							if keep {
								st.projDocBuf = appendProjectedJSON(st.projDocBuf[:0], projKeys, st.projVals[:len(projKeys)])
								st.probe.AppendDocument(st.projDocBuf)
							}
						}
					} else {
						_, err = batchProber.ProbePrimaryBatchInto(st.stageProbeKeys[:match.arity], &st.probe)
					}
				} else if batchProber != nil {
					_, err = batchProber.ProbePrimaryBatchInto(st.stageProbeKeys[:match.arity], &st.probe)
				} else {
					_, err = prober.ProbePrimaryInto(st.stageProbeKeys[:match.arity], &st.probe)
				}
			} else {
				err = prober.ProbeIndexInto(match.index.Name, st.stageProbeKeys[:match.arity], &st.probe)
			}
			if err != nil {
				out.reset()
				frame.intermediate.release(charge)
				return 0, 0, probes, err
			}

			candCount := st.probe.Count()
			for d := 0; d < candCount; d++ {
				doc := st.probe.Document(d)

				// Exact verification of ALL join keys (skipped only for proven-domain
				// bijective exact ordered PK lookups on bool/string/int64 keys).
				keysOK := true
				if !exactScalarKeys {
					for k := range stage.keys {
						j.rightText = j.rightText[:0]
						rv, rErr := extractPhysicalDocScalar(doc, stage.keys[k].right, &j.rightText)
						if rErr != nil {
							out.reset()
							frame.intermediate.release(charge)
							return 0, 0, probes, rErr
						}
						eqOK, cmpErr := joinScalarsEqual(
							stage.keyPositions[k], stage.keyReversed[k],
							leftKeys[k], rv,
						)
						if cmpErr != nil {
							out.reset()
							frame.intermediate.release(charge)
							return 0, 0, probes, cmpErr
						}
						if !eqOK {
							keysOK = false
							break
						}
					}
				}
				if !keysOK {
					continue
				}

				needExtraEval := len(extraWhere) > 0 && !extraAlreadyChecked
				if hasResidual || needExtraEval {
					st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
					st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(scalar{kind: kindContainer, raw: doc})
				}
				if hasResidual {
					tv, rErr := j.evalJoinExpr(stage, stage.ref.On.Expr, left, &st.rightScratch, lrow, 0, args)
					if rErr != nil {
						out.reset()
						frame.intermediate.release(charge)
						return 0, 0, probes, rErr
					}
					if tv != triTrue {
						continue
					}
				}
				if needExtraEval {
					whereOK := true
					for _, we := range extraWhere {
						tv, wErr := j.evalJoinExpr(stage, we, left, &st.rightScratch, lrow, 0, args)
						if wErr != nil {
							out.reset()
							frame.intermediate.release(charge)
							return 0, 0, probes, wErr
						}
						if tv != triTrue {
							whereOK = false
							break
						}
					}
					if !whereOK {
						continue
					}
				}

				matched = true
				nextPairs, emitErr := j.emitStageINLJPair(
					stage, op, left, out, lrow, doc, true, hasUsing,
					pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
				)
				if emitErr != nil {
					out.reset()
					frame.intermediate.release(charge)
					return 0, 0, probes, emitErr
				}
				pairs = nextPairs
				if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
					break
				}
			}
		}

		if !matched && isLeft {
			nextPairs, emitErr := j.emitStageINLJPair(
				stage, op, left, out, lrow, nil, false, hasUsing,
				pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
			)
			if emitErr != nil {
				out.reset()
				frame.intermediate.release(charge)
				return 0, 0, probes, emitErr
			}
			pairs = nextPairs
		}
		if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
			break
		}
	}

	out.rows = pairs
	out.plannedData = out.dataLen
	return charge, pairs, probes, cancellationError(cancel)
}

func (j *statementRelationJoin) emitStageINLJPair(
	stage *relationJoinStage,
	op *relationJoinOperand,
	left *relationSpool,
	out *relationSpool,
	lrow int,
	rightDoc []byte,
	hasRight bool,
	hasUsing bool,
	pairs int,
	pairLimit int64,
	rowCellBytes int64,
	charge *int64,
	cancel *CancelFlag,
	frame *statementFrame,
) (int, error) {
	next, pairErr := relationJoinNextPair(0, pairs, pairLimit)
	if pairErr != nil {
		return pairs, pairErr
	}
	if err := reserveSpoolBytes(frame, "index nested-loop join relation", charge, rowCellBytes); err != nil {
		return pairs, err
	}
	var rightCell spoolCell
	var rightScalar scalar
	if hasRight {
		slabID, off, owned, copyErr := op.spool.appendOwnedBytesGrowSpan(
			rightDoc, cancel, frame, "index nested-loop join document", &op.active,
		)
		if copyErr != nil {
			return pairs, copyErr
		}
		rightCell = op.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned)))
		rightScalar = scalar{kind: kindContainer, raw: owned}
	} else {
		rightCell = spoolNullBytesCell()
		rightScalar = scalar{kind: kindNull, raw: nullBytes}
	}

	if len(stage.leftOutOffsets) != 0 {
		for col, dst := range stage.leftOutOffsets {
			out.columns[dst].owner = left.colOwner(col)
			out.columns[dst].cells = append(out.columns[dst].cells, left.columns[col].cells[lrow])
		}
		dst := stage.rightOutOffsets[0]
		out.columns[dst].owner = &op.spool
		out.columns[dst].cells = append(out.columns[dst].cells, rightCell)
	} else {
		for col := 0; col < stage.leftColumns; col++ {
			out.columns[col].owner = left.colOwner(col)
			out.columns[col].cells = append(out.columns[col].cells, left.columns[col].cells[lrow])
		}
		out.columns[stage.rightOffset].owner = &op.spool
		out.columns[stage.rightOffset].cells = append(out.columns[stage.rightOffset].cells, rightCell)
		if hasUsing {
			st := j.inlj
			if hasRight {
				st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
				st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(rightScalar)
			}
			rrowIdx := -1
			if hasRight {
				rrowIdx = 0
			}
			for u := range stage.using {
				val, uErr := j.usingValue(stage, left, &st.rightScratch, u, lrow, rrowIdx)
				if uErr != nil {
					return pairs, uErr
				}
				if relationJoinOwnsDecodedText(val) {
					ownedText, tErr := op.spool.appendOwnedBytesGrow(
						byteview.Bytes(val.sval), cancel, frame,
						"index nested-loop join USING text", &op.active,
					)
					if tErr != nil {
						return pairs, tErr
					}
					val.sval = byteview.String(ownedText)
				}
				ord := stage.using[u].ordinal
				out.columns[ord].cells = append(out.columns[ord].cells, out.cellFromOwnedScalar(val))
			}
		}
	}
	return next, nil
}

// tryRunRightStage0INLJ handles a leading RIGHT OUTER JOIN by iterating the
// preserved right operand and probing the indexed physical left operand.
func (j *statementRelationJoin) tryRunRightStage0INLJ(
	owner *Statement,
	parent *Exec,
	idxSource IndexedJoinSource,
	stage *relationJoinStage,
	leftOp *relationJoinOperand,
	right *relationSpool,
	out *relationSpool,
	args []any,
	frame *statementFrame,
) (used bool, charge int64, pairs int, probes uint64, err error) {
	if len(stage.keys) == 0 || right == nil {
		return false, 0, 0, 0, nil
	}
	prober, ok := idxSource.JoinProber(leftOp.ref.Name)
	if !ok || prober == nil {
		return false, 0, 0, 0, nil
	}
	st := j.ensureINLJ()
	st.indexesBuf = prober.AppendJoinIndexes(st.indexesBuf[:0])
	match, matched := matchRightStageLeftIndex(stage, st.indexesBuf)
	if !matched {
		return false, 0, 0, 0, nil
	}
	earlyStopLimit := j.stageEarlyStopLimit(owner, 0, args)
	interLimit := int64(-1)
	if frame != nil {
		interLimit = frame.intermediate.limit
	}
	if !shouldExecuteINLJ(right.rows, prober.RowCount(), prober.EstimatedBytes(), match, earlyStopLimit, interLimit) {
		return false, 0, 0, 0, nil
	}

	cancel := parent.Options.Cancel
	if err := cancellationError(cancel); err != nil {
		return true, 0, 0, 0, err
	}
	pairLimit, err := normalizeJoinPairBytes(parent.Options)
	if err != nil {
		return true, 0, 0, 0, err
	}
	leftOp.spool.reset()
	leftOp.active = 0
	leftOp.bound = nil
	if err := out.beginGrow(0, stage.outputColumns); err != nil {
		return true, 0, 0, 0, err
	}
	if right.rows == 0 || earlyStopLimit == 0 {
		out.rows = 0
		out.plannedData = 0
		return true, 0, 0, 0, nil
	}

	rowCellBytes := saturatedProduct(int64(stage.outputColumns), int64(unsafe.Sizeof(spoolCell{})))
	hasResidual := stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual
	hasUsing := len(stage.using) != 0

	if err := st.rightScratch.beginGrow(1, 1); err != nil {
		return true, 0, 0, 0, err
	}
	st.rightScratch.rows = 1

	var rightKeyStack [4]scalar
	var rightKeys []scalar
	if len(stage.keys) <= len(rightKeyStack) {
		rightKeys = rightKeyStack[:len(stage.keys)]
	} else {
		j.probeKeys = resize(j.probeKeys, len(stage.keys))
		rightKeys = j.probeKeys
	}

	for rrow := 0; rrow < right.rows; rrow++ {
		if cancel != nil {
			if err := cancellationCheckpoint(cancel, rrow); err != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, err
			}
		}
		j.probeText = j.probeText[:0]
		allKnown := true
		for k := range stage.keys {
			val, keyErr := relationJoinPathScalar(right, rrow, stage.keys[k].right, &j.probeText)
			if keyErr != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, keyErr
			}
			rightKeys[k] = val
			if val.kind == kindNull {
				allKnown = false
			}
		}
		if !allKnown {
			nextPairs, emitErr := j.emitRightStage0INLJPair(
				stage, leftOp, right, out, nil, false, rrow, hasUsing,
				pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
			)
			if emitErr != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, emitErr
			}
			pairs = nextPairs
			if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
				break
			}
			continue
		}

		probeable := true
		for c := 0; c < match.arity; c++ {
			kv := scalarToJoinKeyValue(rightKeys[match.sources[c].joinIdx])
			if kv.Kind == TypeNull || kv.Kind == TypeJSON || kv.Kind == TypeAny {
				probeable = false
				break
			}
			st.stageProbeKeys[c] = kv
		}

		found := false
		if probeable {
			st.probe.Reset()
			probes++
			if match.index.Primary {
				_, err = prober.ProbePrimaryInto(st.stageProbeKeys[:match.arity], &st.probe)
			} else {
				err = prober.ProbeIndexInto(match.index.Name, st.stageProbeKeys[:match.arity], &st.probe)
			}
			if err != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, err
			}
			for d := 0; d < st.probe.Count(); d++ {
				doc := st.probe.Document(d)
				keysOK := true
				for k := range stage.keys {
					j.leftText = j.leftText[:0]
					lv, lErr := extractPhysicalDocScalar(doc, stage.keys[k].left, &j.leftText)
					if lErr != nil {
						out.reset()
						frame.intermediate.release(charge)
						return true, 0, 0, probes, lErr
					}
					eqOK, cmpErr := joinScalarsEqual(
						stage.keyPositions[k], stage.keyReversed[k],
						lv, rightKeys[k],
					)
					if cmpErr != nil {
						out.reset()
						frame.intermediate.release(charge)
						return true, 0, 0, probes, cmpErr
					}
					if !eqOK {
						keysOK = false
						break
					}
				}
				if !keysOK {
					continue
				}
				if hasResidual {
					st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
					st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(scalar{kind: kindContainer, raw: doc})
					tv, rErr := j.evalJoinExpr(stage, stage.ref.On.Expr, &st.rightScratch, right, 0, rrow, args)
					if rErr != nil {
						out.reset()
						frame.intermediate.release(charge)
						return true, 0, 0, probes, rErr
					}
					if tv != triTrue {
						continue
					}
				}
				found = true
				nextPairs, emitErr := j.emitRightStage0INLJPair(
					stage, leftOp, right, out, doc, true, rrow, hasUsing,
					pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
				)
				if emitErr != nil {
					out.reset()
					frame.intermediate.release(charge)
					return true, 0, 0, probes, emitErr
				}
				pairs = nextPairs
				if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
					break
				}
			}
		}
		if !found {
			nextPairs, emitErr := j.emitRightStage0INLJPair(
				stage, leftOp, right, out, nil, false, rrow, hasUsing,
				pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
			)
			if emitErr != nil {
				out.reset()
				frame.intermediate.release(charge)
				return true, 0, 0, probes, emitErr
			}
			pairs = nextPairs
		}
		if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
			break
		}
	}
	out.rows = pairs
	out.plannedData = out.dataLen
	return true, charge, pairs, probes, cancellationError(cancel)
}

func (j *statementRelationJoin) emitRightStage0INLJPair(
	stage *relationJoinStage,
	leftOp *relationJoinOperand,
	right *relationSpool,
	out *relationSpool,
	leftDoc []byte,
	hasLeft bool,
	rrow int,
	hasUsing bool,
	pairs int,
	pairLimit int64,
	rowCellBytes int64,
	charge *int64,
	cancel *CancelFlag,
	frame *statementFrame,
) (int, error) {
	next, pairErr := relationJoinNextPair(0, pairs, pairLimit)
	if pairErr != nil {
		return pairs, pairErr
	}
	if err := reserveSpoolBytes(frame, "index nested-loop right join relation", charge, rowCellBytes); err != nil {
		return pairs, err
	}
	var leftCell spoolCell
	var leftScalar scalar
	if hasLeft {
		slabID, off, owned, copyErr := leftOp.spool.appendOwnedBytesGrowSpan(
			leftDoc, cancel, frame, "index nested-loop right join document", &leftOp.active,
		)
		if copyErr != nil {
			return pairs, copyErr
		}
		leftCell = leftOp.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned)))
		leftScalar = scalar{kind: kindContainer, raw: owned}
	} else {
		leftCell = spoolNullBytesCell()
		leftScalar = scalar{kind: kindNull, raw: nullBytes}
	}
	out.columns[0].owner = &leftOp.spool
	out.columns[0].cells = append(out.columns[0].cells, leftCell)
	for col := 0; col < len(right.columns); col++ {
		out.columns[stage.rightOffset+col].owner = right.colOwner(col)
		out.columns[stage.rightOffset+col].cells = append(out.columns[stage.rightOffset+col].cells, right.columns[col].cells[rrow])
	}
	if hasUsing {
		st := j.inlj
		if hasLeft {
			st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
			st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(leftScalar)
		}
		lrowIdx := -1
		if hasLeft {
			lrowIdx = 0
		}
		for u := range stage.using {
			val, uErr := j.usingValue(stage, &st.rightScratch, right, u, lrowIdx, rrow)
			if uErr != nil {
				return pairs, uErr
			}
			if relationJoinOwnsDecodedText(val) {
				ownedText, tErr := leftOp.spool.appendOwnedBytesGrow(
					byteview.Bytes(val.sval), cancel, frame,
					"index nested-loop right join USING text", &leftOp.active,
				)
				if tErr != nil {
					return pairs, tErr
				}
				val.sval = byteview.String(ownedText)
			}
			ord := stage.using[u].ordinal
			out.columns[ord].cells = append(out.columns[ord].cells, out.cellFromOwnedScalar(val))
		}
	}
	return next, nil
}

func extractPhysicalDocScalar(
	doc []byte,
	path relationJoinPath,
	text *[]byte,
) (scalar, error) {
	if len(doc) == 0 {
		return scalar{kind: kindNull}, nil
	}
	if path.root {
		return scalar{kind: kindContainer, raw: doc}, nil
	}
	resolved, ok, err := path.suffix.GetRawTrusted(doc)
	if err != nil {
		return scalar{}, err
	}
	if !ok {
		return scalar{kind: kindNull}, nil
	}
	return classifyRawInto(resolved, text), nil
}

func joinScalarsEqual(
	pos int,
	reversed bool,
	left, right scalar,
) (bool, error) {
	if left.kind == kindNull || right.kind == kindNull {
		return false, nil
	}
	if left.kind == right.kind {
		switch left.kind {
		case kindNumber:
			if left.isInt && right.isInt {
				return left.ival == right.ival, nil
			}
		case kindString:
			return left.sval == right.sval, nil
		case kindBool:
			return left.bval == right.bval, nil
		}
	}
	if reversed {
		left, right = right, left
	}
	tv, err := compareSQLPathScalars(pos, left, Eq, right)
	if err != nil {
		return false, err
	}
	return tv == triTrue, nil
}

func scalarToJoinKeyValue(s scalar) JoinKeyValue {
	switch s.kind {
	case kindBool:
		return JoinKeyValue{Kind: TypeBool, Bool: s.bval, Raw: s.raw}
	case kindNumber:
		return JoinKeyValue{Kind: TypeNumber, IsInt: s.isInt, Int64: s.ival, Number: s.num, Raw: s.raw}
	case kindString:
		return JoinKeyValue{Kind: TypeString, String: s.sval, Raw: s.raw}
	case kindContainer:
		return JoinKeyValue{Kind: TypeJSON, Raw: s.raw}
	default:
		return JoinKeyValue{Kind: TypeNull}
	}
}

// --- Built-in zero-alloc snapshot adapter for direct query callers ----------

var rootJSONPointer = func() vibejson.CompiledPointer {
	p, err := vibejson.CompilePointer("")
	if err != nil {
		panic(err)
	}
	return p
}()

type snapshotJoinIndexAdapter struct {
	src     Source
	probers []*snapshotJoinProber
	count   int
}

func (a *snapshotJoinIndexAdapter) bind(src Source) {
	a.src = src
	for i := 0; i < a.count; i++ {
		a.probers[i].unbind()
	}
	a.count = 0
}

func (a *snapshotJoinIndexAdapter) unbind() {
	a.src = Source{}
	for i := 0; i < a.count; i++ {
		a.probers[i].unbind()
	}
	a.count = 0
}

func (a *snapshotJoinIndexAdapter) release() {
	for i := range a.probers {
		a.probers[i].release()
	}
	a.probers = nil
	a.count = 0
	a.src = Source{}
}

func (a *snapshotJoinIndexAdapter) JoinProber(tableName string) (JoinKeyProber, bool) {
	for i := 0; i < a.count; i++ {
		if a.probers[i].name == tableName {
			return a.probers[i], true
		}
	}
	switch a.src.kind {
	case sourceDatabase:
		snap, ok := a.src.catalog.Table(tableName)
		if !ok {
			return nil, false
		}
		p := a.allocProber()
		p.bindHeap(tableName, snap)
		return p, true
	case sourceFileDatabase:
		snap, ok := a.src.files.Table(tableName)
		if !ok {
			return nil, false
		}
		p := a.allocProber()
		p.bindFile(tableName, snap)
		return p, true
	default:
		return nil, false
	}
}

func (a *snapshotJoinIndexAdapter) allocProber() *snapshotJoinProber {
	if a.count < len(a.probers) {
		p := a.probers[a.count]
		a.count++
		return p
	}
	p := new(snapshotJoinProber)
	p.visitDocFn = p.visitDoc
	a.probers = append(a.probers, p)
	a.count++
	return p
}

type snapshotJoinProber struct {
	name         string
	isFile       bool
	heap         store.Snapshot
	file         *durable.Snapshot
	indexSession durable.IndexSession
	indexes      []store.IndexInfo
	masks        []store.Mask
	rows         []store.Location
	raws         []vibejson.RawValue
	needleText   []byte
	entries      [store.MaxIndexColumns]vibejson.IndexEntry
	needles      [store.MaxIndexColumns]vibejson.Index
	scanScratch  []byte
	vrtJSONBuf   []byte
	curDst       *JoinProbeResult
	visitDocFn   func(key, value []byte) error
}

func (p *snapshotJoinProber) visitDoc(_, value []byte) error {
	if vrtSchema := p.file.TypedTupleSchema(); vrtSchema != nil && durable.IsTypedTuple(value) {
		var err error
		p.vrtJSONBuf, err = durable.AppendVRT1AsCanonicalJSON(p.vrtJSONBuf[:0], vrtSchema, value)
		if err != nil {
			return err
		}
		value = p.vrtJSONBuf
	}
	p.curDst.AppendDocument(value)
	return nil
}

func (p *snapshotJoinProber) bindHeap(name string, snap store.Snapshot) {
	p.name = name
	p.isFile = false
	p.heap = snap
	p.file = nil
	p.indexSession.Reset(nil)
	p.indexes = snap.AppendIndexes(p.indexes[:0])
}

func (p *snapshotJoinProber) bindFile(name string, snap *durable.Snapshot) {
	p.name = name
	p.isFile = true
	p.heap = store.Snapshot{}
	p.file = snap
	p.indexSession.Reset(snap)
	if snap != nil {
		p.indexes = snap.AppendIndexes(p.indexes[:0])
	} else {
		p.indexes = p.indexes[:0]
	}
}

func (p *snapshotJoinProber) unbind() {
	p.name = ""
	p.heap = store.Snapshot{}
	p.file = nil
	p.indexSession.Reset(nil)
	p.curDst = nil
	p.indexes = p.indexes[:0]
}

func (p *snapshotJoinProber) release() {
	p.unbind()
	p.indexSession.Release()
	p.indexes = nil
	p.masks = nil
	p.rows = nil
	p.raws = nil
	p.needleText = nil
	p.scanScratch = nil
}

func (p *snapshotJoinProber) TableName() string { return p.name }

func (p *snapshotJoinProber) RowCount() uint64 {
	if p.isFile {
		if p.file == nil {
			return 0
		}
		return p.file.Len()
	}
	return uint64(p.heap.Len())
}

func (p *snapshotJoinProber) EstimatedBytes() int64 {
	// Conservative per-row estimate for raw query snapshots.
	return int64(p.RowCount()) * 256
}

func (p *snapshotJoinProber) AppendJoinIndexes(dst []JoinIndexInfo) []JoinIndexInfo {
	for i := range p.indexes {
		info := &p.indexes[i]
		if info.Kind != store.IndexExact || info.State != store.IndexReady || info.ColumnCount == 0 {
			continue
		}
		dst = append(dst, JoinIndexInfo{
			Name:        info.Name,
			Primary:     false,
			Unique:      info.Unique,
			Columns:     info.Columns,
			ColumnCount: info.ColumnCount,
			Prefixable:  p.isFile,
		})
	}
	return dst
}

func (p *snapshotJoinProber) ProbePrimaryInto(_ []JoinKeyValue, _ *JoinProbeResult) (bool, error) {
	return false, nil
}

func (p *snapshotJoinProber) buildNeedles(keys []JoinKeyValue) (int, bool) {
	if len(keys) == 0 || len(keys) > store.MaxIndexColumns {
		return 0, false
	}
	p.needleText = p.needleText[:0]
	var starts, ends [store.MaxIndexColumns]int
	for i, k := range keys {
		starts[i] = len(p.needleText)
		switch k.Kind {
		case TypeBool:
			if k.Bool {
				p.needleText = append(p.needleText, "true"...)
			} else {
				p.needleText = append(p.needleText, "false"...)
			}
		case TypeNumber:
			if k.IsInt {
				p.needleText = strconv.AppendInt(p.needleText, k.Int64, 10)
			} else if len(k.Number) > 0 {
				p.needleText = append(p.needleText, k.Number...)
			} else {
				return 0, false
			}
		case TypeString:
			p.needleText = appendJSONString(p.needleText, k.String)
		default:
			return 0, false
		}
		ends[i] = len(p.needleText)
	}
	for i := range keys {
		src := p.needleText[starts[i]:ends[i]:ends[i]]
		idx, err := vibejson.BuildIndex(src, p.entries[i:i+1:i+1])
		if err != nil {
			return 0, false
		}
		p.needles[i] = idx
	}
	return len(keys), true
}

func (p *snapshotJoinProber) ProbeIndexInto(
	indexName string,
	keys []JoinKeyValue,
	dst *JoinProbeResult,
) error {
	n, ok := p.buildNeedles(keys)
	if !ok {
		return nil
	}
	if !p.isFile {
		var err error
		p.rows, err = p.heap.AppendIndexRows(p.rows[:0], indexName, p.needles[:n]...)
		if err != nil {
			return err
		}
		if len(p.rows) == 0 {
			return nil
		}
		p.raws, err = p.heap.AppendPointerRows(p.raws[:0], p.rows, rootJSONPointer)
		if err != nil {
			return err
		}
		for i := range p.raws {
			dst.AppendDocument(p.raws[i].Bytes())
		}
		return nil
	}
	if p.file == nil {
		return nil
	}
	colCount := 0
	for i := range p.indexes {
		if p.indexes[i].Name == indexName {
			colCount = int(p.indexes[i].ColumnCount)
			break
		}
	}
	if colCount == 0 {
		return fmt.Errorf("query: join index %q not found on %q", indexName, p.name)
	}
	var err error
	if n == colCount {
		p.masks, err = p.indexSession.AppendIndexCandidateMasks(p.masks[:0], indexName, p.needles[:n]...)
		if err != nil {
			return err
		}
	} else {
		var bounded bool
		p.masks, bounded, err = p.indexSession.AppendIndexPrefixCandidateMasks(p.masks[:0], indexName, p.needles[:n]...)
		if err != nil {
			return err
		}
		if !bounded {
			p.curDst = dst
			p.scanScratch, err = p.file.RangeRawBuffer(p.scanScratch[:0], p.visitDocFn)
			p.curDst = nil
			return err
		}
	}
	if len(p.masks) == 0 {
		return nil
	}
	p.curDst = dst
	p.scanScratch, err = p.file.RangeMasksRawBuffer(p.masks, p.scanScratch[:0], p.visitDocFn)
	p.curDst = nil
	return err
}
