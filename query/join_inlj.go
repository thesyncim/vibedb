package query

import (
	"reflect"

	"github.com/thesyncim/vibedb-ext/planner"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
)

var joinSpoolCellBytes = int64(reflect.TypeFor[spoolCell]().Size())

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
	Stats          planner.JoinTableStats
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
	fusedPK         *inljFusedPKState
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

func (j *statementRelationJoin) resetINLJFilters(owner *Statement) *relationJoinINLJState {
	st := j.ensureINLJ()
	clear(st.operandFiltered)
	clear(st.stageFiltered)
	if !st.extraPrepared {
		if !st.configured {
			j.prepareOperandFilters(owner)
		}
		j.attachStageExtraWhere(owner)
	}
	return st
}

func (j *statementRelationJoin) stageAndOperand(i int) (*relationJoinStage, int) {
	if j.execPlan != nil && i < len(j.execPlan.stages) {
		return &j.execPlan.stages[i], j.execPlan.rightOperand[i]
	}
	return &j.stages[i], i + 1
}

func copyDecimalKeyText(val scalar, dst *[64]byte, allowAlloc bool) (scalar, bool) {
	if val.kind != kindNumber || val.isInt || len(val.num) == 0 {
		return val, true
	}
	if len(val.num) <= len(dst) {
		n := copy(dst[:], val.num)
		val.num = dst[:n]
		return val, true
	}
	if !allowAlloc {
		return val, false
	}
	cp := make([]byte, len(val.num))
	copy(cp, val.num)
	val.num = cp
	return val, true
}
