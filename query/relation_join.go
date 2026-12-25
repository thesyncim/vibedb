package query

import (
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"
	"weak"

	"github.com/thesyncim/vibedb/internal/filterterm"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// statementRelationJoin is the prepared, relation-valued join pipeline used
// whenever SQL has more than one FROM item. The ordinary no-join statement
// keeps this pointer nil and reaches none of this state or dispatch.
type statementRelationJoin struct {
	multiPages []MultiOuterPage
	pagePairs  int
	owner      *Statement
	operands   []relationJoinOperand
	sources    []relationJoinSource
	stages     []relationJoinStage
	merged     []relationJoinMerged
	paths      []relationJoinPreparedPath

	ordinalSpec []string
	specData    []byte

	spools      [2]relationSpool
	activeBytes [2]int64
	final       *relationSpool

	buckets        []int32
	next           []int32
	hashes         []uint64
	buildI64       []int64
	swissCtrl      []byte
	swissSlots     []int32
	swissGroupMask uint64
	buildIntOnly   bool
	pinnedBuild    *PinnedDimTable
	matched        []uint32
	keepPairs      bool // the stage leaves its result as pairs, see joinedPairs
	pairLeft       []int32
	pairRight      []int32
	keyKinds       []uint8
	probeKeys      []scalar
	probeText      []byte
	epoch          uint32
	seed           maphash.Seed
	intSeed        uint64
	seeded         bool

	leftText    []byte
	rightText   []byte
	literalText []byte
	eval        evalScratch

	lastPairs      []uint64
	lastHash       []bool
	lastBuildRows  []uint64
	lastBuildRight []bool
	lastAlgorithm  []string
	lastProbes     []uint64

	// execPlan is an optional cost-based reordered execution plan for a leading
	// contiguous prefix of pure inner equijoins. Nil preserves authored order.
	execPlan *relationJoinExecPlan

	// inlj holds optional Index Nested-Loop Join plan state and reusable probe
	// scratch. Nil until ConfigureJoinIndexes or INLJ execution activates it.
	inlj          *relationJoinINLJState
	provenDomains bool
}

type relationJoinExecPlan struct {
	prefixLen    int
	firstOperand int
	stages       []relationJoinStage
	rightOperand []int
	buildRight   []bool
}

const (
	relationJoinExecPoolMaxBytes    = 8 << 20
	relationJoinScratchPoolMaxBytes = 4 << 20
)

var (
	relationJoinExecBufPool        sync.Pool
	relationJoinExecBufWrapperPool sync.Pool
	relationJoinScratchPool        sync.Pool
	relationJoinScratchWrapperPool sync.Pool
)

// relationJoinExecBufs holds reusable high-water slice storage detached from a
// child operand's Exec without copying Exec's atomic/noCopy fields.
type relationJoinExecBufs struct {
	columns []ResultColumn
	values  [][]scalar
	raws    [][]vibejson.RawValue
	numRaws []vibejson.RawValue
}

// relationJoinScratch holds pointer-free transient slices recycled across
// short-lived statementRelationJoin instances.
type relationJoinScratch struct {
	buckets     []int32
	next        []int32
	hashes      []uint64
	buildI64    []int64
	swissCtrl   []byte
	swissSlots  []int32
	pairLeft    []int32
	pairRight   []int32
	probeText   []byte
	leftText    []byte
	rightText   []byte
	literalText []byte
}

func acquireJoinExecInto(dst *Exec) {
	if dst == nil || cap(dst.Result.Columns) != 0 || cap(dst.Workspace.ctx.values) != 0 ||
		cap(dst.Workspace.raws) != 0 || cap(dst.Workspace.numRaws) != 0 {
		return
	}
	b, ok := relationJoinExecBufPool.Get().(*relationJoinExecBufs)
	if !ok || b == nil {
		return
	}
	dst.Result.Columns = b.columns
	dst.Workspace.ctx.values = b.values
	dst.Workspace.raws = b.raws
	dst.Workspace.numRaws = b.numRaws
	*b = relationJoinExecBufs{}
	relationJoinExecBufWrapperPool.Put(b)
}

func joinExecWithinPoolCap(e *Exec) bool {
	var total int64
	for i := range e.Result.Columns {
		total += int64(cap(e.Result.Columns[i].Cells)) * int64(unsafe.Sizeof(Cell{}))
		if total > relationJoinExecPoolMaxBytes {
			return false
		}
	}
	for i := range e.Workspace.ctx.values {
		total += int64(cap(e.Workspace.ctx.values[i])) * scalarStructBytes
		if total > relationJoinExecPoolMaxBytes {
			return false
		}
	}
	for i := range e.Workspace.raws {
		total += int64(cap(e.Workspace.raws[i])) * int64(unsafe.Sizeof(vibejson.RawValue{}))
		if total > relationJoinExecPoolMaxBytes {
			return false
		}
	}
	total += int64(cap(e.Workspace.numRaws)) * int64(unsafe.Sizeof(vibejson.RawValue{}))
	return total <= relationJoinExecPoolMaxBytes
}

func releaseJoinExecFrom(src *Exec) {
	if src == nil {
		return
	}
	clearExecBorrowedViews(src)
	var b relationJoinExecBufs
	if joinExecWithinPoolCap(src) {
		cols := src.Result.Columns
		for i := range cols {
			cells := cols[i].Cells
			if len(cells) != 0 {
				clear(cells)
			}
			cols[i] = ResultColumn{Cells: cells[:0]}
		}
		b.columns = cols[:0]
		b.values = src.Workspace.ctx.values
		b.raws = src.Workspace.raws
		b.numRaws = src.Workspace.numRaws
		src.Result.Columns = nil
		src.Workspace.ctx.values = nil
		src.Workspace.raws = nil
		src.Workspace.numRaws = nil
	}
	src.Release()
	if cap(b.columns) == 0 && cap(b.values) == 0 && cap(b.raws) == 0 && cap(b.numRaws) == 0 {
		return
	}
	w, _ := relationJoinExecBufWrapperPool.Get().(*relationJoinExecBufs)
	if w == nil {
		w = new(relationJoinExecBufs)
	}
	*w = b
	relationJoinExecBufPool.Put(w)
}

func (j *statementRelationJoin) acquireScratch() {
	if cap(j.buckets) != 0 || cap(j.next) != 0 || cap(j.pairLeft) != 0 || cap(j.pairRight) != 0 {
		return
	}
	sc, _ := relationJoinScratchPool.Get().(*relationJoinScratch)
	if sc == nil {
		return
	}
	j.buckets = sc.buckets
	j.next = sc.next
	j.hashes = sc.hashes
	j.buildI64 = sc.buildI64
	j.swissCtrl = sc.swissCtrl
	j.swissSlots = sc.swissSlots
	j.pairLeft = sc.pairLeft
	j.pairRight = sc.pairRight
	j.probeText = sc.probeText
	j.leftText = sc.leftText
	j.rightText = sc.rightText
	j.literalText = sc.literalText
	*sc = relationJoinScratch{}
	relationJoinScratchWrapperPool.Put(sc)
}

func (j *statementRelationJoin) releaseScratch() {
	total := int64(cap(j.buckets))*int32Bytes +
		int64(cap(j.next))*int32Bytes +
		int64(cap(j.hashes))*uint64Bytes +
		int64(cap(j.buildI64))*int64Bytes +
		int64(cap(j.swissCtrl)) +
		int64(cap(j.swissSlots))*int32Bytes +
		int64(cap(j.pairLeft))*int32Bytes +
		int64(cap(j.pairRight))*int32Bytes +
		int64(cap(j.probeText)) +
		int64(cap(j.leftText)) +
		int64(cap(j.rightText)) +
		int64(cap(j.literalText))
	if total == 0 || total > relationJoinScratchPoolMaxBytes {
		return
	}
	sc, _ := relationJoinScratchWrapperPool.Get().(*relationJoinScratch)
	if sc == nil {
		sc = new(relationJoinScratch)
	}
	sc.buckets = j.buckets[:0]
	sc.next = j.next[:0]
	sc.hashes = j.hashes[:0]
	sc.buildI64 = j.buildI64[:0]
	sc.swissCtrl = j.swissCtrl[:0]
	sc.swissSlots = j.swissSlots[:0]
	sc.pairLeft = j.pairLeft[:0]
	sc.pairRight = j.pairRight[:0]
	sc.probeText = j.probeText[:0]
	sc.leftText = j.leftText[:0]
	sc.rightText = j.rightText[:0]
	sc.literalText = j.literalText[:0]
	relationJoinScratchPool.Put(sc)
}

type relationJoinOperand struct {
	ref        *sqlast.TableRef
	physical   bool
	batched    bool // the table arrives as columns
	captureKey bool
	names      []string
	offset     int
	columns    int

	query    *Query
	cursor   Statement
	stmt     *Statement
	lateral  *statementLateral
	fn       *statementTableFunction
	cte      *statementCTEReference
	exec     Exec
	spool    relationSpool
	active   int64
	bound    *relationSpool
	dimChunk *store.Chunk
	dimGen   uint64
	dimLen   int
	dimValid bool
}

type relationJoinSource struct {
	physical    bool
	names       []string
	schema      []OutputColumn
	offset      int
	columns     int
	ordinalSpec []string
}

type relationJoinMerged struct {
	join    int
	name    string
	ordinal int
}

type relationJoinPreparedPath struct {
	ast  *sqlast.PathExpr
	path relationJoinPath
}

type relationJoinPath struct {
	source      int
	column      int
	root        bool
	singleKeyOK bool
	spec        string
	suffix      vibejson.CompiledPointer
}

type relationJoinKey struct {
	left  relationJoinPath
	right relationJoinPath
}

type relationJoinUsing struct {
	name    string
	ordinal int
	left    relationJoinPath
	right   relationJoinPath
}

type relationJoinContains struct {
	expr   *sqlast.Expr
	needle vibejson.Index
}

type relationJoinRegex struct {
	expr *sqlast.Expr
	re   *regexp.Regexp
}

type relationJoinComparison struct {
	left, right *sqlast.PathExpr
	op          Op
	pos         int
	keyCovered  bool
}

type relationJoinStage struct {
	ref           *sqlast.TableRef
	index         int
	leftColumns   int
	rightOffset   int
	outputColumns int
	keys          []relationJoinKey
	// keyPositions and keyReversed are cold SQL-diagnostic provenance. Keeping
	// them parallel to keys preserves the compact relationJoinKey used by every
	// hash/probe row while retaining the authored operator and operand order.
	keyPositions    []int
	keyReversed     []bool
	using           []relationJoinUsing
	contains        []relationJoinContains
	regexes         []relationJoinRegex
	comparisons     []relationJoinComparison
	onScalars       *joinOnScalarProgram
	algorithm       string
	leftOutOffsets  []int
	rightOutOffsets []int
}

func (s *Statement) relationJoin() *statementRelationJoin {
	if s == nil || s.nested == nil {
		return nil
	}
	return s.nested.relationJoin
}

// requiresGeneralizedRelationJoin selects the relation pipeline only when the
// existing storage-aware join cannot represent the SQL shape faithfully. The
// legacy subset remains untouched: physical INNER/LEFT single-key joins
// against source zero, with at most one fan-out and only predicates its
// pre-join narrowing rules can preserve. This check runs once at prepare and
// is never reached by statements without a JOIN.
func requiresGeneralizedRelationJoin(tree *sqlast.SelectStmt) bool {
	if tree == nil || len(tree.From) <= 1 {
		return false
	}
	if tree.From[0].Kind != sqlast.RelationTable {
		return true
	}
	for i := 1; i < len(tree.From); i++ {
		ref := &tree.From[i]
		if ref.Kind != sqlast.RelationTable ||
			(ref.Join != sqlast.JoinInner && ref.Join != sqlast.JoinLeft) ||
			ref.On == nil || ref.On.Residual || len(ref.On.Keys) != 1 {
			return true
		}
		key := &ref.On.Keys[0]
		if key.Left == nil || key.Right == nil ||
			key.Left.Source != 0 || key.Right.Source != i {
			return true
		}
		// SQL has no spelling for the programmatic JoinKey pseudo-column:
		// quoted "$key" is an ordinary JSON field. Every SQL clause can
		// therefore fan out, so a chain requires the generalized pair space.
		if i > 1 {
			return true
		}
	}
	// Only a full-text driven join runs in the storage-aware executor without
	// copying both tables.
	if !selectSupportsDirectFileTinJoin(tree, shouldSwapLegacyTinJoin(tree)) {
		return true
	}
	if tree.Where == nil {
		return false
	}
	terms := []*sqlast.Expr{tree.Where}
	if tree.Where.Kind == sqlast.ExprAnd {
		terms = tree.Where.Kids
	}
	for _, term := range terms {
		source, mixed := exprSource(term)
		if mixed {
			return true
		}
		if source > 0 && tree.From[source].Join == sqlast.JoinLeft {
			return true
		}
	}
	return false
}

func (s *Statement) prepareRelationJoin(
	argBase int,
	correlation *lateralPrepareFrame,
	tableColumns map[string][]string,
) error {
	if len(s.tree.From) <= 1 {
		return nil
	}
	j := &statementRelationJoin{owner: s}
	s.ensureNested().relationJoin = j
	j.operands = make([]relationJoinOperand, len(s.tree.From))
	j.sources = make([]relationJoinSource, len(s.tree.From))
	j.stages = make([]relationJoinStage, len(s.tree.From)-1)
	j.lastPairs = make([]uint64, len(j.stages))
	j.lastHash = make([]bool, len(j.stages))
	j.lastBuildRows = make([]uint64, len(j.stages))
	j.lastBuildRight = make([]bool, len(j.stages))
	j.lastAlgorithm = make([]string, len(j.stages))
	j.lastProbes = make([]uint64, len(j.stages))

	columns := 0
	for i := range s.tree.From {
		ref := &s.tree.From[i]
		op := &j.operands[i]
		var schema []OutputColumn
		op.ref = ref
		op.offset = columns
		switch ref.Kind {
		case sqlast.RelationTable:
			op.physical = true
			if op.names, op.batched = tableColumns[ref.Name]; op.batched {
				op.columns = len(op.names)
				break
			}
			op.names = []string{"*"}
			op.columns = 1
			op.query = Select(Path(""))
			op.cursor.outputs = 1
		case sqlast.RelationDerived:
			if ref.Query == nil {
				return fmt.Errorf("query: joined derived relation %q has no query", ref.Alias)
			}
			var child *Statement
			var err error
			if ref.Lateral != nil && !ref.Lateral.Decorrelated {
				op.lateral, child, err = prepareStatementLateral(
					s, j, ref, i, argBase, correlation,
				)
			} else {
				child, err = prepareTreeInContext(
					s.text, ref.Query, 0, s.cteCatalog(),
					argBase+ref.Query.ParamBase,
					s.parameterTypeHints,
					s.childPrepareMode(s.preserveDocumentUnknown, false),
				)
			}
			if err != nil {
				return err
			}
			op.stmt = child
			if op.lateral != nil {
				op.names = append(op.names, op.lateral.names...)
				schema = op.lateral.schema
			} else {
				op.names = append(op.names, child.Columns()...)
				schema = child.AppendSchema(schema)
			}
			op.columns = len(op.names)
		case sqlast.RelationCTE:
			catalog := s.cteCatalog()
			if catalog == nil {
				return fmt.Errorf("query: CTE reference %q has no lexical definition", ref.Name)
			}
			def := catalog.find(ref.Query)
			if def == nil {
				return fmt.Errorf("query: CTE reference %q is not prepared", ref.Name)
			}
			def.references++
			op.cte = &statementCTEReference{def: def, owner: s}
			if def.firstReference == nil {
				def.firstReference = op.cte
			}
			op.names = def.names
			schema = def.schema
			op.columns = len(op.names)
		case sqlast.RelationFunction:
			// Columns are named before the arguments are compiled so an
			// argument may resolve earlier sources through this binding table.
			fn, err := prepareTableFunction(s, j, ref)
			if err != nil {
				return err
			}
			op.fn = fn
			op.names = fn.names
			schema = fn.schema
			op.columns = len(op.names)
		default:
			return fmt.Errorf("query: unknown relation kind %d", ref.Kind)
		}
		columns += op.columns
		source := &j.sources[i]
		source.physical = op.physical && !op.batched
		source.names = op.names
		source.schema = schema
		source.offset = op.offset
		source.columns = op.columns
		source.ordinalSpec = j.appendOrdinalSpecs(op.offset, op.columns)

		if i == 0 {
			continue
		}
		cond := ref.On
		if cond != nil && cond.Using {
			for _, name := range cond.UsingColumns {
				j.merged = append(j.merged, relationJoinMerged{
					join: i, name: name, ordinal: columns,
				})
				columns++
			}
		}
		j.stages[i-1] = relationJoinStage{
			ref: ref, index: i, leftColumns: op.offset,
			rightOffset: op.offset, outputColumns: columns,
		}
	}

	for i := range j.stages {
		stage := &j.stages[i]
		cond := stage.ref.On
		if stage.ref.Join == sqlast.JoinCross {
			stage.algorithm = "nested-loop-cross"
			if j.operands[stage.index].lateral != nil || j.operands[stage.index].fn != nil {
				stage.algorithm = "bounded-lateral-apply"
			}
			continue
		}
		if cond == nil {
			return fmt.Errorf("query: joined relation %q has no condition", stage.ref.Alias)
		}
		stage.keys = make([]relationJoinKey, len(cond.Keys))
		stage.keyPositions = make([]int, len(cond.Keys))
		stage.keyReversed = make([]bool, len(cond.Keys))
		for k := range cond.Keys {
			left, err := j.preparePath(cond.Keys[k].Left)
			if err != nil {
				return s.positionRelationJoinError(err, cond.Keys[k].Left)
			}
			right, err := j.preparePath(cond.Keys[k].Right)
			if err != nil {
				return s.positionRelationJoinError(err, cond.Keys[k].Right)
			}
			right.column -= stage.rightOffset
			stage.keys[k] = relationJoinKey{left: left, right: right}
			stage.keyPositions[k], stage.keyReversed[k] =
				relationJoinKeyOperatorOrigin(cond, &cond.Keys[k])
		}
		stage.algorithm = "bounded-nested-loop"
		if len(stage.keys) != 0 {
			stage.algorithm = "composite-hash"
		}
		if j.operands[stage.index].lateral != nil || j.operands[stage.index].fn != nil {
			stage.algorithm = "bounded-lateral-apply"
		}
		if cond.Using {
			stage.using = make([]relationJoinUsing, len(cond.Keys))
			for k := range cond.Keys {
				merged := j.findMerged(stage.index, cond.UsingColumns[k])
				stage.using[k] = relationJoinUsing{
					name: cond.UsingColumns[k], ordinal: merged,
					left: stage.keys[k].left, right: stage.keys[k].right,
				}
			}
		}
		if cond.Expr != nil {
			if err := j.prepareExpr(cond.Expr, stage); err != nil {
				return err
			}
			if len(stage.keys) != 0 && len(stage.comparisons) != 0 && !cond.Using {
				for at := range stage.comparisons {
					c := &stage.comparisons[at]
					if c.op != Eq {
						continue
					}
					for k := range cond.Keys {
						if c.pos != stage.keyPositions[k] {
							continue
						}
						if (!stage.keyReversed[k] && c.left == cond.Keys[k].Left && c.right == cond.Keys[k].Right) ||
							(stage.keyReversed[k] && c.left == cond.Keys[k].Right && c.right == cond.Keys[k].Left) {
							c.keyCovered = true
							break
						}
					}
				}
			}
		}
	}
	return s.validateRelationReferences()
}

func relationJoinKeyOperatorOrigin(
	condition *sqlast.JoinCond,
	key *sqlast.JoinKeyCond,
) (int, bool) {
	if condition == nil || key == nil {
		return -1, false
	}
	// PostgreSQL's synthesized USING equality has no authored operator token:
	// undefined-operator diagnostics carry SQLSTATE/message but no position,
	// even for a direct statement. Never substitute a column-name/key offset.
	if condition.Using || condition.Expr == nil {
		return -1, false
	}
	terms := []*sqlast.Expr{condition.Expr}
	if condition.Expr != nil && condition.Expr.Kind == sqlast.ExprAnd {
		terms = condition.Expr.Kids
	}
	for _, term := range terms {
		if term == nil || term.Kind != sqlast.ExprCompare ||
			term.Op != sqlast.OpEq || term.RightPath == nil {
			continue
		}
		if term.Path == key.Left && term.RightPath == key.Right {
			return term.Value.Pos, false
		}
		if term.Path == key.Right && term.RightPath == key.Left {
			return term.Value.Pos, true
		}
	}
	return -1, false
}

func (s *Statement) positionRelationJoinError(err error, path *sqlast.PathExpr) error {
	if column, ok := err.(*RelationColumnError); ok && path != nil {
		column.Pos = path.Pos
		if column.Matches == 0 {
			column.Pos = relationColumnPosition(s.text, path.Pos)
		}
	}
	return err
}

func (j *statementRelationJoin) appendOrdinalSpecs(offset, count int) []string {
	start := len(j.ordinalSpec)
	for ordinal := offset; ordinal < offset+count; ordinal++ {
		mark := len(j.specData)
		j.specData = append(j.specData, '/')
		j.specData = strconv.AppendInt(j.specData, int64(ordinal), 10)
		j.ordinalSpec = append(j.ordinalSpec, byteview.String(
			j.specData[mark:len(j.specData):len(j.specData)],
		))
	}
	return j.ordinalSpec[start:len(j.ordinalSpec)]
}

func (j *statementRelationJoin) findMerged(join int, name string) int {
	for i := range j.merged {
		if j.merged[i].join == join && j.merged[i].name == name {
			return j.merged[i].ordinal
		}
	}
	return -1
}

func (j *statementRelationJoin) sourceBinding(source int) relationBinding {
	if j == nil || source < 0 || source >= len(j.sources) {
		return relationBinding{}
	}
	b := &j.sources[source]
	return relationBinding{
		names: b.names, schema: b.schema, ordinalSpec: b.ordinalSpec,
		offset: b.offset,
	}
}

func (j *statementRelationJoin) resolve(source int, name, relation string) (int, error) {
	if source < 0 || source >= len(j.sources) {
		return -1, &RelationColumnError{Relation: relation, Column: name}
	}
	b := &j.sources[source]
	if b.physical {
		return b.offset, nil
	}
	found, matches := -1, 0
	for i := range b.names {
		if b.names[i] == name {
			found = b.offset + i
			matches++
		}
	}
	if matches == 0 {
		// Unaliased columns from a nested multi-table JOIN carry a range prefix
		// (e.g. "c2.court"). Resolve unqualified outer references ("lat.court")
		// when exactly one projected column ends with "."+name.
		for i := range b.names {
			bn := b.names[i]
			if len(bn) > len(name)+1 && bn[len(bn)-len(name)-1] == '.' && bn[len(bn)-len(name):] == name {
				found = b.offset + i
				matches++
			}
		}
	}
	if matches != 1 {
		return -1, &RelationColumnError{
			Relation: relation, Column: name, Matches: matches,
		}
	}
	return found, nil
}

var (
	relationJoinDimCache     = NewPinnedDimJoinCache(DefaultPinnedDimCacheMaxEntries)
	relationJoinDimIDReg     dimTableIDRegistry
	relationJoinDimKeySpecMu sync.RWMutex
	relationJoinDimKeySpecs  = make(map[dimSpecStamp]string)
)

const dimTableIDMaxEntries = 256

type dimSpecStamp struct {
	tableID uint64
	keyMask uint64
}

type dimTableIDEntry struct {
	ptr     uintptr
	weakPtr weak.Pointer[store.Chunk]
	tableID uint64
}

type dimTableIDDir struct {
	entries []dimTableIDEntry
}

type dimTableIDRegistry struct {
	dir    atomic.Pointer[dimTableIDDir]
	mu     sync.Mutex
	nextID uint64
}

func (r *dimTableIDRegistry) lookup(chunk *store.Chunk) uint64 {
	if chunk == nil {
		return 0
	}
	ptr := uintptr(unsafe.Pointer(chunk))
	d := r.dir.Load()
	if d != nil {
		for i := range d.entries {
			e := &d.entries[i]
			if e.ptr == ptr && e.weakPtr.Value() == chunk {
				return e.tableID
			}
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d = r.dir.Load()
	var kept []dimTableIDEntry
	if d != nil {
		for i := range d.entries {
			e := d.entries[i]
			if v := e.weakPtr.Value(); v != nil {
				if v == chunk {
					return e.tableID
				}
				kept = append(kept, e)
			}
		}
	}
	if len(kept) >= dimTableIDMaxEntries {
		kept = kept[len(kept)-dimTableIDMaxEntries+1:]
	}
	r.nextID++
	id := r.nextID
	kept = append(kept, dimTableIDEntry{
		ptr:     ptr,
		weakPtr: weak.Make(chunk),
		tableID: id,
	})
	r.dir.Store(&dimTableIDDir{entries: kept})
	return id
}

func hashDimKeySpec(spec string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(spec); i++ {
		h ^= uint64(spec[i])
		h *= prime64
	}
	return h
}

func registerDimKeySpec(tableID, keyMask uint64, spec string) bool {
	stamp := dimSpecStamp{tableID: tableID, keyMask: keyMask}
	relationJoinDimKeySpecMu.RLock()
	if existing, ok := relationJoinDimKeySpecs[stamp]; ok {
		relationJoinDimKeySpecMu.RUnlock()
		return existing == spec
	}
	relationJoinDimKeySpecMu.RUnlock()
	relationJoinDimKeySpecMu.Lock()
	defer relationJoinDimKeySpecMu.Unlock()
	if existing, ok := relationJoinDimKeySpecs[stamp]; ok {
		return existing == spec
	}
	if len(relationJoinDimKeySpecs) >= DefaultPinnedDimCacheMaxEntries*4 {
		clear(relationJoinDimKeySpecs)
	}
	relationJoinDimKeySpecs[stamp] = spec
	return true
}

func (j *statementRelationJoin) findDimBuildOperand(buildSpool *relationSpool) *relationJoinOperand {
	if buildSpool == nil {
		return nil
	}
	for i := range j.operands {
		op := &j.operands[i]
		if op.dimValid && &op.spool == buildSpool {
			return op
		}
	}
	return nil
}

func (j *statementRelationJoin) preparePath(path *sqlast.PathExpr) (relationJoinPath, error) {
	if path == nil {
		return relationJoinPath{}, fmt.Errorf("query: nil generalized join path")
	}
	for i := range j.paths {
		if j.paths[i].ast == path {
			return j.paths[i].path, nil
		}
	}
	prepared := relationJoinPath{source: path.Source}
	segments := path.Segments
	if path.MergedUsing != 0 {
		if len(segments) == 0 {
			return prepared, fmt.Errorf("query: merged USING path has no name")
		}
		prepared.column = j.findMerged(int(path.MergedUsing), segments[0].Key)
		if prepared.column < 0 {
			return prepared, fmt.Errorf(
				"query: merged USING column %q is not prepared", segments[0].Key,
			)
		}
		segments = segments[1:]
	} else {
		if path.Source < 0 || path.Source >= len(j.sources) {
			return prepared, fmt.Errorf("query: relation source %d is out of range", path.Source)
		}
		binding := &j.sources[path.Source]
		if binding.physical {
			prepared.column = binding.offset
		} else {
			if len(segments) == 0 {
				return prepared, fmt.Errorf("query: relation wildcard is not a scalar join key")
			}
			ordinal, err := j.resolve(path.Source, segments[0].Key, "")
			if err != nil {
				if column, ok := err.(*RelationColumnError); ok {
					column.Relation = "relation"
				}
				return prepared, err
			}
			prepared.column = ordinal
			segments = segments[1:]
		}
	}
	prepared.root = len(segments) == 0
	if !prepared.root {
		if len(segments) == 1 && !segments[0].IsIndex && flatJSONKeyEligible(segments[0].Key) {
			prepared.singleKeyOK = true
		}
		var buf [64]byte
		data := appendRelationJoinPointer(buf[:0], segments)
		prepared.spec = string(data)
		compiled, err := vibejson.CompilePointer(prepared.spec)
		if err != nil {
			return prepared, err
		}
		prepared.suffix = compiled
	}
	j.paths = append(j.paths, relationJoinPreparedPath{ast: path, path: prepared})
	return prepared, nil
}

func appendRelationJoinPointer(dst []byte, segments []sqlast.Segment) []byte {
	for _, segment := range segments {
		dst = append(dst, '/')
		if segment.IsIndex {
			dst = strconv.AppendInt(dst, int64(segment.Index), 10)
			continue
		}
		for i := 0; i < len(segment.Key); i++ {
			switch segment.Key[i] {
			case '~':
				dst = append(dst, '~', '0')
			case '/':
				dst = append(dst, '~', '1')
			default:
				dst = append(dst, segment.Key[i])
			}
		}
	}
	return dst
}

func (j *statementRelationJoin) prepareExpr(expr *sqlast.Expr, stage *relationJoinStage) error {
	if expr == nil {
		return nil
	}
	if handled, err := j.prepareJoinOnScalarExpr(expr, stage); handled {
		return err
	}
	if expr.Path != nil {
		if _, err := j.preparePath(expr.Path); err != nil {
			return err
		}
	}
	if expr.RightPath != nil {
		if _, err := j.preparePath(expr.RightPath); err != nil {
			return err
		}
	}
	if expr.Kind == sqlast.ExprContains && expr.Value.Kind == sqlast.OperandJSON {
		needle, err := vibejson.ContainsIndex(byteview.Bytes(expr.Value.Text))
		if err != nil {
			return fmt.Errorf("query: invalid ON containment operand: %w", err)
		}
		stage.contains = append(stage.contains, relationJoinContains{
			expr: expr, needle: needle,
		})
	}
	if expr.Kind == sqlast.ExprCompare && expr.RightPath != nil {
		stage.comparisons = append(stage.comparisons, relationJoinComparison{
			left: expr.Path, right: expr.RightPath,
			op: Op(expr.Op), pos: expr.Value.Pos,
		})
	}
	if expr.Kind == sqlast.ExprLike && expr.Value.Kind == sqlast.OperandString {
		if err := validateLikePattern(expr.Value.Text); err != nil {
			return fmt.Errorf("query: invalid LIKE pattern: %w", err)
		}
	}
	if expr.Kind == sqlast.ExprRegex && expr.Value.Kind == sqlast.OperandString {
		flags := ""
		if expr.Insensitive {
			flags = "i"
		}
		if re, err := cachedPGRegexp(expr.Value.Text, flags); err == nil {
			stage.regexes = append(stage.regexes, relationJoinRegex{
				expr: expr, re: re,
			})
		}
	}
	for _, kid := range expr.Kids {
		if err := j.prepareExpr(kid, stage); err != nil {
			return err
		}
	}
	return nil
}

func (j *statementRelationJoin) preparedPath(path *sqlast.PathExpr) relationJoinPath {
	for i := range j.paths {
		if j.paths[i].ast == path {
			return j.paths[i].path
		}
	}
	return relationJoinPath{column: -1}
}

func (j *statementRelationJoin) containsNeedle(
	stage *relationJoinStage,
	expr *sqlast.Expr,
) *vibejson.Index {
	for i := range stage.contains {
		if stage.contains[i].expr == expr {
			return &stage.contains[i].needle
		}
	}
	return nil
}

func (j *statementRelationJoin) preparedRegex(
	stage *relationJoinStage,
	expr *sqlast.Expr,
) *regexp.Regexp {
	for i := range stage.regexes {
		if stage.regexes[i].expr == expr {
			return stage.regexes[i].re
		}
	}
	return nil
}

func (j *statementRelationJoin) run(
	owner *Statement,
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
) (Source, error) {
	return j.runWithINLJ(owner, parent, src, args, frame)
}

func (j *statementRelationJoin) materializeOperand(
	owner *Statement,
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	index int,
) error {
	op := &j.operands[index]
	op.bound = nil
	op.dimChunk = nil
	op.dimGen = 0
	op.dimLen = 0
	op.dimValid = false
	op.spool.reset()
	op.active = 0
	if err := cancellationError(parent.Options.Cancel); err != nil {
		return err
	}
	if op.batched {
		return op.loadBatches(src, frame, parent.Options.Cancel)
	}
	if op.fn != nil {
		if err := op.fn.fill(owner, nil, args, frame, parent.Options.Cancel, "FROM function relation"); err != nil {
			return err
		}
		op.bound = &op.fn.elems
		return nil
	}
	if op.cte != nil {
		ref := op.cte
		if ref.mode() == cteSharedMaterialized {
			if err := ref.def.ensureMaterialized(parent, src, owner, frame); err != nil {
				return err
			}
			op.bound = &ref.def.spool
			return nil
		}
		charge, err := ref.def.materializeInto(
			parent, src, owner, frame, &op.spool,
			"joined CTE reference-local spool",
		)
		if err != nil {
			return err
		}
		op.active = charge
		ref.activeBytes = charge
		op.bound = &op.spool
		return nil
	}

	acquireJoinExecInto(&op.exec)
	var cursor Cursor
	if op.physical {
		nestedSource, err := src.subquerySource(owner.Table(), op.ref.Name)
		if err != nil {
			return err
		}
		if nestedSource.kind == sourceDatabase {
			// Only immutable published tables (Generation >= 1) may stamp
			// relationJoinDimCache. Transient store.ScanBatch snapshots always
			// carry Generation == 0 and reuse mutable *store.Chunk pointers.
			if snap, ok := nestedSource.catalog.Table(op.ref.Name); ok && snap.Len() > 0 && snap.Generation() != 0 {
				var chunk0 *store.Chunk
				snap.EachChunk(func(_ uint32, c *store.Chunk) bool {
					chunk0 = c
					return false
				})
				if chunk0 != nil {
					op.dimChunk = chunk0
					op.dimGen = snap.Generation()
					op.dimLen = snap.Len()
					op.dimValid = true
				}
			}
		}
		op.exec.Options = parent.Options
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
		cursor = op.cursor.cursor(&op.exec.Result)
	} else {
		n := op.stmt.NumParams()
		base := op.ref.Query.ParamBase
		if base < 0 || base+n > len(args) {
			return fmt.Errorf("query: invalid joined derived placeholder range")
		}
		nestedSource, err := src.subquerySource(owner.Table(), op.stmt.Table())
		if err != nil {
			return err
		}
		op.exec.Options = parent.Options
		cursor, err = op.stmt.runIntoFrame(
			&op.exec, nestedSource, args[base:base+n], frame,
			"joined derived query result",
		)
		if err != nil {
			return err
		}
	}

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
	if op.stmt != nil {
		op.stmt.releaseRelations(frame)
	}
	if err != nil {
		return err
	}
	op.active = charge
	op.bound = &op.spool
	return nil
}

func errorsAsResultBudget(
	err error,
	target **ResultBudgetError,
	limit int64,
) bool {
	if !errors.As(err, target) {
		return false
	}
	return (*target).ByteLimit == limit
}

const relationJoinEmpty = int32(-1)

var relationJoinEmpty16 = [16]int32{
	relationJoinEmpty, relationJoinEmpty, relationJoinEmpty, relationJoinEmpty,
	relationJoinEmpty, relationJoinEmpty, relationJoinEmpty, relationJoinEmpty,
	relationJoinEmpty, relationJoinEmpty, relationJoinEmpty, relationJoinEmpty,
	relationJoinEmpty, relationJoinEmpty, relationJoinEmpty, relationJoinEmpty,
}

var relationJoinSwissEmpty16 = [16]byte{
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
}

func fillRelationJoinSwissEmpty(ctrl []byte) {
	i := 0
	for ; i+16 <= len(ctrl); i += 16 {
		copy(ctrl[i:i+16], relationJoinSwissEmpty16[:])
	}
	for ; i < len(ctrl); i++ {
		ctrl[i] = swissCtrlEmpty
	}
}

func (j *statementRelationJoin) ensureBuckets(bucketCount int) {
	if cap(j.buckets) < bucketCount {
		j.buckets = make([]int32, bucketCount)
	} else {
		j.buckets = j.buckets[:bucketCount]
	}
	fillRelationJoinBucketsEmpty(j.buckets)
}

func fillRelationJoinBucketsEmpty(buckets []int32) {
	i := 0
	for ; i+16 <= len(buckets); i += 16 {
		copy(buckets[i:i+16], relationJoinEmpty16[:])
	}
	for ; i < len(buckets); i++ {
		buckets[i] = relationJoinEmpty
	}
}

func (j *statementRelationJoin) runStage(
	stage *relationJoinStage,
	left *relationSpool,
	right *relationSpool,
	out *relationSpool,
	options ExecOptions,
	args []any,
	frame *statementFrame,
) (charge int64, pairs int, buildRows int, buildRight bool, hashed bool, err error) {
	if left == nil || right == nil {
		return 0, 0, 0, true, false, fmt.Errorf("query: generalized join has an unbound operand")
	}
	if j.pagePairs > 0 && max(1, left.rows) > j.pagePairs/max(1, right.rows) {
		return 0, 0, 0, true, false, errSplitJoinPage
	}
	pairLimit, err := normalizeJoinPairBytes(options)
	if err != nil {
		return 0, 0, 0, true, false, err
	}
	if stage.onScalars != nil {
		// A computed ON condition does exact-decimal arithmetic per pair
		// under the statement's aggregate byte bound.
		if stage.onScalars.aggLimit, err = normalizeAggregateBytes(options); err != nil {
			return 0, 0, 0, true, false, err
		}
	}
	buildRows = right.rows
	buildRight = true
	if stage.ref.Join == sqlast.JoinRight {
		buildRows = left.rows
		buildRight = false
	} else if stage.ref.Join == sqlast.JoinInner && len(stage.keys) != 0 && left.rows < right.rows {
		// For inner equijoins, always build the hash table on the smaller
		// materialized side while preserving exact (lrow, rrow) output layout.
		buildRows = left.rows
		buildRight = false
	}
	if left.rows > math.MaxInt32 || right.rows > math.MaxInt32 {
		return 0, 0, 0, buildRight, false, fmt.Errorf("query: generalized join operand row count overflows int32")
	}
	baseBytes, err := j.prepareStageWorkspace(
		stage, left, right, buildRows, buildRight, pairLimit, frame, options.Cancel,
	)
	if err != nil {
		return 0, 0, 0, buildRight, false, err
	}
	hashed = len(stage.keys) != 0
	var payload int64
	pairs, err = j.walkStage(
		stage, left, right, buildRight, args, options.Cancel,
		pairLimit, baseBytes, frame, &payload,
	)
	if err != nil {
		return 0, 0, buildRows, buildRight, hashed, err
	}
	charge = relationSpoolRetainedBytes(pairs, j.copiedColumns(stage), payload)
	if charge == math.MaxInt64 {
		return 0, 0, buildRows, buildRight, hashed, &IntermediateBudgetError{
			Resource: "generalized join relation",
			Bytes:    math.MaxInt64,
			Limit:    frame.intermediate.limit,
		}
	}
	if err := frame.intermediate.reserve("generalized join relation", charge); err != nil {
		return 0, 0, buildRows, buildRight, hashed, err
	}
	if err := cancellationError(options.Cancel); err != nil {
		frame.intermediate.release(charge)
		return 0, 0, buildRows, buildRight, hashed, err
	}
	if j.keepPairs {
		err = out.beginPairs(
			j, stage, left, right, pairs, payload, relationJoinPairBytes(baseBytes, pairs), pairLimit,
		)
	} else {
		err = out.begin(pairs, stage.outputColumns, payload)
	}
	if err != nil {
		frame.intermediate.release(charge)
		return 0, 0, buildRows, buildRight, hashed, err
	}
	if j.keepPairs && j.copiedColumns(stage) == 0 {
		return charge, pairs, buildRows, buildRight, hashed, nil
	}
	for row := 0; row < pairs; row++ {
		if err := cancellationCheckpoint(options.Cancel, row); err != nil {
			out.reset()
			frame.intermediate.release(charge)
			return 0, 0, buildRows, buildRight, hashed, err
		}
		if err := j.writePair(
			stage, left, right, out, row,
			int(j.pairLeft[row]), int(j.pairRight[row]),
		); err != nil {
			out.reset()
			frame.intermediate.release(charge)
			return 0, 0, buildRows, buildRight, hashed, err
		}
	}
	return charge, pairs, buildRows, buildRight, hashed, nil
}

func (j *statementRelationJoin) prepareStageWorkspace(
	stage *relationJoinStage,
	left, right *relationSpool,
	buildRows int,
	buildRight bool,
	limit int64,
	frame *statementFrame,
	cancel *CancelFlag,
) (int64, error) {
	if err := j.validateStageComparisonDomains(
		stage, left, right, cancel,
	); err != nil {
		return 0, err
	}
	j.acquireScratch()
	j.buildIntOnly = false
	j.pinnedBuild = nil
	matchedBytes := int64(0)
	if stage.ref.Join == sqlast.JoinFull {
		matchedBytes = saturatedProduct(int64(right.rows), int64(unsafe.Sizeof(uint32(0))))
	}
	base := matchedBytes
	if len(stage.keys) != 0 {
		j.keyKinds = resize(j.keyKinds, len(stage.keys))
		clear(j.keyKinds)
		bucketCount, err := joinBuildBuckets(buildRows)
		if err != nil {
			return 0, err
		}
		dirBytes := saturatedProduct(int64(bucketCount), int64(unsafe.Sizeof(int32(0))))
		if len(stage.keys) == 1 {
			swissSlots := swissGroupCountForCapHint(buildRows) * swissGroupWidth
			swissBytes := saturatedProduct(int64(swissSlots), int64(unsafe.Sizeof(int32(0))+1))
			if swissBytes > dirBytes {
				dirBytes = swissBytes
			}
		}
		base = saturatedBytes(base,
			saturatedProduct(int64(buildRows), int64(unsafe.Sizeof(uint64(0))+unsafe.Sizeof(int32(0)))))
		base = saturatedBytes(base, dirBytes)
		if limit >= 0 && base > limit {
			return 0, &JoinPairBudgetError{Bytes: base, Limit: limit}
		}
		if frame != nil {
			if err := frame.intermediate.node.charge(saturatedBytes(frame.intermediate.used, base)); err != nil {
				return 0, err
			}
		}
		if !j.seeded {
			j.seed = maphash.MakeSeed()
			j.intSeed = maphash.Comparable(j.seed, uint64(0x9e3779b97f4a7c15))
			j.seeded = true
		}
		j.next = resize(j.next, buildRows)
		mask := uint64(bucketCount - 1)

		// Single-key exact-int64 fast build: stores compact 8B/row int64 keys
		// directly in j.buildI64 and indexes distinct keys with a 16-way SIMD
		// SwissTable (duplicate rows chain via j.next in ascending row order).
		// Seamlessly bails out to the general bucket builder if any non-int64
		// value appears.
		builtFastInt := false
		if len(stage.keys) == 1 {
			buildPath := stage.keys[0].right
			buildSpool := right
			if !buildRight {
				buildPath = stage.keys[0].left
				buildSpool = left
			}
			var dimCacheKey PinnedDimCacheKey
			var dimCacheable bool
			if buildOp := j.findDimBuildOperand(buildSpool); buildOp != nil && buildOp.dimGen != 0 && buildOp.dimLen == buildRows && buildPath.spec != "" {
				tableID := relationJoinDimIDReg.lookup(buildOp.dimChunk)
				if tableID != 0 {
					keyMask := hashDimKeySpec(buildPath.spec)
					if registerDimKeySpec(tableID, keyMask, buildPath.spec) {
						dimCacheKey = PinnedDimCacheKey{
							TableID:    tableID,
							VisibleGen: buildOp.dimGen,
							KeyColMask: keyMask,
						}
						dimCacheable = true
						if cached := relationJoinDimCache.Lookup(dimCacheKey); cached != nil && cached.AllInt64() && cached.Len() <= buildRows {
							j.pinnedBuild = cached
							j.buildIntOnly = true
							if cached.Len() > 0 {
								j.keyKinds[0] |= uint8(1) << kindNumber
							}
							if stage.ref.Join == sqlast.JoinFull {
								if cap(j.matched) < right.rows {
									j.matched = make([]uint32, right.rows)
								} else {
									j.matched = j.matched[:right.rows]
								}
								j.epoch++
								if j.epoch == 0 {
									clear(j.matched)
									j.epoch = 1
								}
							}
							return base, cancellationError(cancel)
						}
					}
				}
			}
			j.buildI64 = resize(j.buildI64, buildRows)
			allInt := true
			bailAt := 0
			var rootCol []spoolCell
			var rootOwner *relationSpool
			useRoot := buildPath.root && buildSpool != nil && buildPath.column >= 0 && buildPath.column < len(buildSpool.columns)
			if useRoot {
				rootCol = buildSpool.columns[buildPath.column].cells
				rootOwner = buildSpool.colOwner(buildPath.column)
			}
			for row := 0; row < buildRows; row++ {
				if cancel != nil {
					if err := cancellationCheckpoint(cancel, row); err != nil {
						return 0, err
					}
				}
				if !useRoot && buildPath.singleKeyOK {
					k, isNull, fastOK, fb, err := relationJoinPathInt64Fast(buildSpool, row, buildPath, &j.rightText)
					if err != nil {
						return 0, err
					}
					if fastOK {
						j.keyKinds[0] |= uint8(1) << kindNumber
						j.buildI64[row] = k
						j.next[row] = 0
						continue
					}
					if isNull {
						j.next[row] = relationJoinEmpty
						continue
					}
					allInt = false
					bailAt = row
					_ = fb
					break
				}
				var val scalar
				if useRoot {
					c := rootCol[row]
					if c.flags&spoolFlagExternal == 0 {
						k := c.kind()
						if k == kindNull {
							j.next[row] = relationJoinEmpty
							continue
						}
						if k == kindNumber && c.isInt() {
							j.keyKinds[0] |= uint8(1) << kindNumber
							j.buildI64[row] = c.ival
							j.next[row] = 0
							continue
						}
					}
					val = rootOwner.scalarOf(c)
				} else {
					j.rightText = j.rightText[:0]
					var err error
					val, err = relationJoinPathScalar(buildSpool, row, buildPath, &j.rightText)
					if err != nil {
						return 0, err
					}
				}
				if val.kind == kindNull {
					j.next[row] = relationJoinEmpty
					continue
				}
				if val.kind == kindNumber && val.isInt {
					j.keyKinds[0] |= uint8(1) << kindNumber
					j.buildI64[row] = val.ival
					j.next[row] = 0
					continue
				}
				allInt = false
				bailAt = row
				break
			}
			if allInt {
				if dimCacheable {
					nonNullKeys := make([]int64, 0, buildRows)
					nonNullRows := make([]uint64, 0, buildRows)
					for row := 0; row < buildRows; row++ {
						if j.next[row] == relationJoinEmpty {
							continue
						}
						nonNullKeys = append(nonNullKeys, j.buildI64[row])
						nonNullRows = append(nonNullRows, uint64(row))
					}
					if cached, _, cacheErr := relationJoinDimCache.GetOrBuildInt64(dimCacheKey, nonNullKeys, nonNullRows); cacheErr == nil && cached != nil {
						j.pinnedBuild = cached
						j.buildIntOnly = true
						builtFastInt = true
					}
				}
			}
			if allInt && !builtFastInt {
				groups := swissGroupCountForCapHint(buildRows)
				slotCount := groups * swissGroupWidth
				j.swissGroupMask = uint64(groups - 1)
				if cap(j.swissCtrl) < slotCount {
					j.swissCtrl = make([]byte, slotCount)
				} else {
					j.swissCtrl = j.swissCtrl[:slotCount]
				}
				if cap(j.swissSlots) < slotCount {
					j.swissSlots = make([]int32, slotCount)
				} else {
					j.swissSlots = j.swissSlots[:slotCount]
				}
				fillRelationJoinSwissEmpty(j.swissCtrl)
				ctrl := j.swissCtrl
				slots := j.swissSlots
				buildI64 := j.buildI64
				nextChain := j.next
				intSeed := j.intSeed
				groupMask := j.swissGroupMask
				for row := buildRows - 1; row >= 0; row-- {
					if nextChain[row] == relationJoinEmpty {
						continue
					}
					key := buildI64[row]
					h := swissHashInt64(key, intSeed)
					h2 := byte(h & 0x7f)
					for g := (h >> 7) & groupMask; ; g = (g + 1) & groupMask {
						base := g * swissGroupWidth
						grp := (*[16]byte)(ctrl[base:])
						for match := swissMatchH2(grp, h2); match != 0; match &= match - 1 {
							slot := base + uint64(bits.TrailingZeros16(match))
							head := slots[slot]
							if buildI64[head] == key {
								nextChain[row] = head
								slots[slot] = int32(row)
								goto swissInserted
							}
						}
						if empty := swissMatchEmpty(grp); empty != 0 {
							slot := base + uint64(bits.TrailingZeros16(empty))
							ctrl[slot] = h2
							nextChain[row] = relationJoinEmpty
							slots[slot] = int32(row)
							goto swissInserted
						}
					}
				swissInserted:
				}
				j.buildIntOnly = true
				builtFastInt = true
			} else {
				// Backfill hashes for [0, bailAt) and continue general build from bailAt.
				j.ensureBuckets(bucketCount)
				j.hashes = resize(j.hashes, buildRows)
				for prev := 0; prev < bailAt; prev++ {
					if j.next[prev] == relationJoinEmpty {
						j.hashes[prev] = 0
						continue
					}
					part := hashExactJoinInt64(j.seed, j.buildI64[prev])
					h := uint64(0x9e3779b97f4a7c15) ^ bits.RotateLeft64(part, 11)
					j.hashes[prev] = h * 0x9ddfea08eb382d69
				}
				for row := bailAt; row < buildRows; row++ {
					if err := cancellationCheckpoint(cancel, row); err != nil {
						return 0, err
					}
					hash, known, err := j.hashStageRow(
						stage, left, right, row, buildRight, true,
					)
					if err != nil {
						return 0, err
					}
					if !known {
						j.next[row] = relationJoinEmpty
						j.hashes[row] = 0
						continue
					}
					j.hashes[row] = hash
					j.next[row] = 0
				}
				for row := buildRows - 1; row >= 0; row-- {
					if j.next[row] == relationJoinEmpty {
						continue
					}
					slot := j.hashes[row] & mask
					j.next[row] = j.buckets[slot]
					j.buckets[slot] = int32(row)
				}
				builtFastInt = true
			}
		}

		if !builtFastInt {
			j.ensureBuckets(bucketCount)
			j.hashes = resize(j.hashes, buildRows)
			for row := 0; row < buildRows; row++ {
				if err := cancellationCheckpoint(cancel, row); err != nil {
					return 0, err
				}
				hash, known, err := j.hashStageRow(
					stage, left, right, row, buildRight, true,
				)
				if err != nil {
					return 0, err
				}
				if !known {
					j.next[row] = relationJoinEmpty
					j.hashes[row] = 0
					continue
				}
				j.hashes[row] = hash
				j.next[row] = 0
			}
			for row := buildRows - 1; row >= 0; row-- {
				if j.next[row] == relationJoinEmpty {
					continue
				}
				slot := j.hashes[row] & mask
				j.next[row] = j.buckets[slot]
				j.buckets[slot] = int32(row)
			}
		}
	} else {
		if limit >= 0 && base > limit {
			return 0, &JoinPairBudgetError{Bytes: base, Limit: limit}
		}
		if frame != nil && base > 0 {
			if err := frame.intermediate.node.charge(saturatedBytes(frame.intermediate.used, base)); err != nil {
				return 0, err
			}
		}
	}
	if stage.ref.Join == sqlast.JoinFull {
		if cap(j.matched) < right.rows {
			j.matched = make([]uint32, right.rows)
		} else {
			j.matched = j.matched[:right.rows]
		}
		j.epoch++
		if j.epoch == 0 {
			clear(j.matched)
			j.epoch = 1
		}
	}
	return base, cancellationError(cancel)
}

// validateStageComparisonDomains resolves every authored path-to-path ON
// operator before pair evaluation. Boolean short-circuiting and an empty hash
// bucket may decide that no pair needs the residual value, but PostgreSQL has
// already resolved its operator by then. Runtime-typed relations approximate
// that static step from every live domain on each operand, without retaining
// source text or allocating per execution.
//
// Comparisons already covered by hash equijoin keys (keyCovered) are validated
// in a single pass during hashStageRow build+probe instead of rescanning both
// spools upfront. If a later non-key comparison fails here, any skipped earlier
// key-covered comparisons are checked before returning so authored first-error
// precedence stays identical.
func (j *statementRelationJoin) validateStageComparisonDomains(
	stage *relationJoinStage,
	left, right *relationSpool,
	cancel *CancelFlag,
) error {
	skipKeyCovered := len(stage.keys) != 0
	for at := range stage.comparisons {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return err
		}
		comparison := &stage.comparisons[at]
		if skipKeyCovered && comparison.keyCovered {
			continue
		}
		if err := j.validateSingleStageComparison(
			stage, comparison, left, right, cancel,
		); err != nil {
			if skipKeyCovered {
				for prev := 0; prev < at; prev++ {
					earlier := &stage.comparisons[prev]
					if !earlier.keyCovered {
						continue
					}
					if earlierErr := j.validateSingleStageComparison(
						stage, earlier, left, right, cancel,
					); earlierErr != nil {
						return earlierErr
					}
				}
			}
			return err
		}
	}
	return cancellationError(cancel)
}

func (j *statementRelationJoin) validateSingleStageComparison(
	stage *relationJoinStage,
	comparison *relationJoinComparison,
	left, right *relationSpool,
	cancel *CancelFlag,
) error {
	leftKinds, leftCount, err := j.stagePathKinds(
		stage, comparison.left, left, right, -1, cancel,
	)
	if err != nil {
		return err
	}
	rightKinds, rightCount, err := j.stagePathKinds(
		stage, comparison.right, left, right, -1, cancel,
	)
	if err != nil {
		return err
	}
	for l := 0; l < leftCount; l++ {
		lk := leftKinds[l]
		for r := 0; r < rightCount; r++ {
			rk := rightKinds[r]
			if lk == rk && lk != kindContainer {
				continue
			}
			if _, err := compareSQLPathScalars(
				comparison.pos,
				scalar{kind: lk}, comparison.op,
				scalar{kind: rk},
			); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateLateralStageComparisonDomains is the APPLY counterpart of
// validateStageComparisonDomains. Each materialized right relation belongs to
// exactly one left row, so combining domains across different APPLY
// invocations could invent comparisons PostgreSQL never evaluates. Authored
// comparison order remains outermost, matching analysis-time operator
// resolution; rows only supply the runtime domains for that comparison.
func (j *statementRelationJoin) validateLateralStageComparisonDomains(
	stage *relationJoinStage,
	left *relationSpool,
	rights []relationSpool,
	cancel *CancelFlag,
) error {
	for at := range stage.comparisons {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return err
		}
		comparison := &stage.comparisons[at]
		for lrow := 0; lrow < left.rows; lrow++ {
			if err := cancellationCheckpoint(cancel, lrow); err != nil {
				return err
			}
			if lrow >= len(rights) {
				return fmt.Errorf("query: LATERAL right relation is missing")
			}
			right := &rights[lrow]
			leftKinds, leftCount, err := j.stagePathKinds(
				stage, comparison.left, left, right, lrow, cancel,
			)
			if err != nil {
				return err
			}
			rightKinds, rightCount, err := j.stagePathKinds(
				stage, comparison.right, left, right, lrow, cancel,
			)
			if err != nil {
				return err
			}
			for l := 0; l < leftCount; l++ {
				for r := 0; r < rightCount; r++ {
					if _, err := compareSQLPathScalars(
						comparison.pos,
						scalar{kind: leftKinds[l]}, comparison.op,
						scalar{kind: rightKinds[r]},
					); err != nil {
						return err
					}
				}
			}
		}
	}
	return cancellationError(cancel)
}

func (j *statementRelationJoin) stagePathKinds(
	stage *relationJoinStage,
	path *sqlast.PathExpr,
	left, right *relationSpool,
	leftRow int,
	cancel *CancelFlag,
) ([4]scalarKind, int, error) {
	var kinds [4]scalarKind
	prepared := j.preparedPath(path)
	if prepared.column < 0 {
		return kinds, 0, fmt.Errorf("query: ON path is not prepared")
	}
	spool := left
	if path.MergedUsing == 0 && prepared.source == stage.index {
		prepared.column -= j.sources[stage.index].offset
		spool = right
	}
	lo, hi := 0, spool.rows
	if spool == left && leftRow >= 0 {
		if leftRow >= spool.rows {
			return kinds, 0, fmt.Errorf("query: LATERAL left row is out of range")
		}
		lo, hi = leftRow, leftRow+1
	}
	count := 0
	var seenMask uint8
	if prepared.root && prepared.column < len(spool.columns) {
		col := spool.columns[prepared.column].cells
		owner := spool.colOwner(prepared.column)
		for row := lo; row < hi; row++ {
			if err := cancellationCheckpoint(cancel, row-lo); err != nil {
				return kinds, count, err
			}
			c := col[row]
			kind := c.kind()
			if c.flags&spoolFlagExternal != 0 {
				kind = owner.extScalars[c.rawOff].kind
			}
			if kind == kindNull {
				continue
			}
			bit := uint8(1) << kind
			if seenMask&bit == 0 {
				seenMask |= bit
				kinds[count] = kind
				count++
			}
		}
		return kinds, count, cancellationError(cancel)
	}
	for row := lo; row < hi; row++ {
		if err := cancellationCheckpoint(cancel, row-lo); err != nil {
			return kinds, count, err
		}
		j.leftText = j.leftText[:0]
		value, err := relationJoinPathScalar(
			spool, row, prepared, &j.leftText,
		)
		if err != nil {
			return kinds, count, err
		}
		if value.kind == kindNull {
			continue
		}
		bit := uint8(1) << value.kind
		if seenMask&bit == 0 {
			seenMask |= bit
			kinds[count] = value.kind
			count++
		}
	}
	return kinds, count, cancellationError(cancel)
}

func (j *statementRelationJoin) hashStageRow(
	stage *relationJoinStage,
	left, right *relationSpool,
	row int,
	fromRight bool,
	build bool,
) (uint64, bool, error) {
	hash := uint64(0x9e3779b97f4a7c15)
	known := true
	for i := range stage.keys {
		path := stage.keys[i].right
		spool := right
		if !fromRight {
			path = stage.keys[i].left
			spool = left
		}
		j.rightText = j.rightText[:0]
		value, err := relationJoinPathScalar(spool, row, path, &j.rightText)
		if err != nil {
			return 0, false, err
		}
		if value.kind == kindNull {
			known = false
			continue
		}
		if build {
			j.keyKinds[i] |= uint8(1) << value.kind
		} else if err := validateRelationJoinKeyDomains(
			stage.keyPositions[i], stage.keyReversed[i],
			j.keyKinds[i], value, fromRight,
		); err != nil {
			return 0, false, err
		}
		part := hashJoinValue(j.seed, value)
		hash ^= bits.RotateLeft64(part+uint64(i)*0x517cc1b727220a95, (i*17+11)&63)
		hash *= 0x9ddfea08eb382d69
	}
	return hash, known, nil
}

func validateRelationJoinKeyDomains(
	operatorPos int,
	reversed bool,
	buildKinds uint8,
	probe scalar,
	probeRight bool,
) error {
	if buildKinds == 0 || (probe.kind != kindContainer && buildKinds == uint8(1)<<probe.kind) {
		return nil
	}
	for kind := kindBool; kind <= kindContainer; kind++ {
		if buildKinds&(uint8(1)<<kind) == 0 {
			continue
		}
		built := scalar{kind: kind}
		left, right := probe, built
		if probeRight {
			left, right = built, probe
		}
		if reversed {
			left, right = right, left
		}
		if _, err := compareSQLPathScalars(
			operatorPos, left, Eq, right,
		); err != nil {
			return err
		}
	}
	return nil
}

func flatJSONKeyEligible(key string) bool {
	for i := 0; i < len(key); i++ {
		b := key[i]
		if b < 0x20 || b == '"' || b == '\\' || b == '/' || b == '~' {
			return false
		}
	}
	return true
}

func skipFlatJSONWS(raw []byte, i int) int {
	for i < len(raw) {
		b := raw[i]
		if b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			break
		}
		i++
	}
	return i
}

// findFlatObjectKeyLastWins scans a trusted top-level JSON object for key
// without allocating or constructing a vibejson trustedSeeker. It enforces
// exact last-wins duplicate-key semantics and returns ok=false on nested
// containers, escaped keys, or unexpected syntax so callers fall back to
// CompiledPointer.GetRawTrusted.
func findFlatObjectKeyLastWins(raw []byte, key string) (resolved []byte, found bool, ok bool) {
	n := len(raw)
	i := 0
	if i < n && raw[i] <= ' ' {
		i = skipFlatJSONWS(raw, i)
	}
	if i >= n || raw[i] != '{' {
		return nil, false, false
	}
	i++
	if i < n && raw[i] <= ' ' {
		i = skipFlatJSONWS(raw, i)
	}
	if i < n && raw[i] == '}' {
		return nil, false, true
	}
	keyLen := len(key)
	var keyFirst byte
	if keyLen > 0 {
		keyFirst = key[0]
	}
	for {
		if i >= n || raw[i] != '"' {
			return nil, false, false
		}
		kStart := i + 1
		i = kStart
		for i < n {
			b := raw[i]
			if b == '"' {
				break
			}
			if b == '\\' {
				return nil, false, false
			}
			i++
		}
		if i >= n {
			return nil, false, false
		}
		match := i-kStart == keyLen && (keyLen == 0 || (raw[kStart] == keyFirst && string(raw[kStart:i]) == key))
		i++
		if i < n && raw[i] <= ' ' {
			i = skipFlatJSONWS(raw, i)
		}
		if i >= n || raw[i] != ':' {
			return nil, false, false
		}
		i++
		if i < n && raw[i] <= ' ' {
			i = skipFlatJSONWS(raw, i)
		}
		if i >= n {
			return nil, false, false
		}
		vStart := i
		switch raw[i] {
		case '{', '[':
			return nil, false, false
		case '"':
			i++
			for i < n {
				b := raw[i]
				if b == '"' {
					break
				}
				if b == '\\' {
					i += 2
					continue
				}
				i++
			}
			if i >= n {
				return nil, false, false
			}
			i++
		default:
			for i < n {
				b := raw[i]
				if b == ',' || b == '}' {
					break
				}
				if b <= ' ' {
					if b == ' ' || b == '\t' || b == '\r' || b == '\n' {
						break
					}
				} else if b == '{' || b == '[' || b == ']' || b == '"' {
					return nil, false, false
				}
				i++
			}
		}
		if match {
			resolved = raw[vStart:i]
			found = true
		}
		if i < n && raw[i] <= ' ' {
			i = skipFlatJSONWS(raw, i)
		}
		if i >= n {
			return nil, false, false
		}
		if raw[i] == ',' {
			i++
			if i < n && raw[i] <= ' ' {
				i = skipFlatJSONWS(raw, i)
			}
			continue
		}
		if raw[i] == '}' {
			return resolved, found, true
		}
		return nil, false, false
	}
}

func parseFastJSONInt64(raw []byte) (int64, bool) {
	n := len(raw)
	if n == 0 || n > 19 {
		return 0, false
	}
	i := 0
	neg := false
	if raw[0] == '-' {
		neg = true
		i = 1
		if i >= n || raw[i] == '0' {
			return 0, false
		}
	} else if n > 1 && raw[0] == '0' {
		return 0, false
	}
	if n-i > 18 {
		return 0, false
	}
	var v int64
	for ; i < n; i++ {
		d := raw[i] - '0'
		if d > 9 {
			return 0, false
		}
		v = v*10 + int64(d)
	}
	if neg {
		return -v, true
	}
	return v, true
}

func relationJoinPathInt64Fast(
	spool *relationSpool,
	row int,
	path relationJoinPath,
	text *[]byte,
) (key int64, isNull bool, ok bool, fallback scalar, err error) {
	if spool == nil || path.column < 0 || path.column >= len(spool.columns) ||
		row < 0 || row >= spool.rows {
		return 0, true, false, scalar{kind: kindNull}, nil
	}
	root := spool.scalarAt(path.column, row)
	raw := root.raw
	if len(raw) == 0 {
		return 0, true, false, scalar{kind: kindNull}, nil
	}
	resolved, found, flatOK := findFlatObjectKeyLastWins(raw, path.spec[1:])
	if flatOK {
		if !found {
			return 0, true, false, scalar{kind: kindNull}, nil
		}
		if iv, intOK := parseFastJSONInt64(resolved); intOK {
			return iv, false, true, scalar{}, nil
		}
		if len(resolved) == 4 && string(resolved) == "null" {
			return 0, true, false, scalar{kind: kindNull}, nil
		}
		*text = (*text)[:0]
		s := classifyRawInto(vibejson.RawValue{Src: resolved}, text)
		if s.kind == kindNull {
			return 0, true, false, s, nil
		}
		if s.kind == kindNumber && s.isInt {
			return s.ival, false, true, scalar{}, nil
		}
		return 0, false, false, s, nil
	}
	*text = (*text)[:0]
	rawResolved, found, err := path.suffix.GetRawTrusted(raw)
	if err != nil {
		return 0, false, false, scalar{}, err
	}
	if !found {
		return 0, true, false, scalar{kind: kindNull}, nil
	}
	s := classifyRawInto(rawResolved, text)
	if s.kind == kindNull {
		return 0, true, false, s, nil
	}
	if s.kind == kindNumber && s.isInt {
		return s.ival, false, true, scalar{}, nil
	}
	return 0, false, false, s, nil
}

func relationJoinPathScalar(
	spool *relationSpool,
	row int,
	path relationJoinPath,
	text *[]byte,
) (scalar, error) {
	if spool == nil || path.column < 0 || path.column >= len(spool.columns) ||
		row < 0 || row >= spool.rows {
		return scalar{kind: kindNull}, nil
	}
	root := spool.scalarAt(path.column, row)
	if path.root {
		return root, nil
	}
	raw := root.raw
	if len(raw) == 0 {
		return scalar{kind: kindNull}, nil
	}
	if path.singleKeyOK {
		if resolved, found, ok := findFlatObjectKeyLastWins(raw, path.spec[1:]); ok {
			if !found {
				return scalar{kind: kindNull}, nil
			}
			return classifyRawInto(vibejson.RawValue{Src: resolved}, text), nil
		}
	}
	resolved, ok, err := path.suffix.GetRawTrusted(raw)
	if err != nil {
		return scalar{}, err
	}
	if !ok {
		return scalar{kind: kindNull}, nil
	}
	return classifyRawInto(resolved, text), nil
}

func scalarExactInt64(v scalar) (int64, bool) {
	if v.kind != kindNumber {
		return 0, false
	}
	if v.isInt {
		return v.ival, true
	}
	if len(v.num) == 0 {
		return 0, false
	}
	if iv, ok := parseExactInt64JSON(v.num); ok {
		return iv, true
	}
	d := filterterm.ParseDecimal(v.num)
	return decimalToExactInt64(&d)
}

func (j *statementRelationJoin) probeHashInto(
	stage *relationJoinStage,
	left, right *relationSpool,
	row int,
	probeRight bool,
	probeOut []scalar,
) (uint64, bool, error) {
	j.probeText = j.probeText[:0]
	hash := uint64(0x9e3779b97f4a7c15)
	known := true
	for i := range stage.keys {
		path := stage.keys[i].right
		spool := right
		if !probeRight {
			path = stage.keys[i].left
			spool = left
		}
		var value scalar
		if path.root && spool != nil && path.column >= 0 && path.column < len(spool.columns) && row >= 0 && row < spool.rows {
			value = spool.scalarAt(path.column, row)
		} else {
			var err error
			value, err = relationJoinPathScalar(spool, row, path, &j.probeText)
			if err != nil {
				return 0, false, err
			}
		}
		probeOut[i] = value
		if value.kind == kindNull {
			known = false
			continue
		}
		if err := validateRelationJoinKeyDomains(
			stage.keyPositions[i], stage.keyReversed[i],
			j.keyKinds[i], value, probeRight,
		); err != nil {
			return 0, false, err
		}
		part := hashJoinValue(j.seed, value)
		hash ^= bits.RotateLeft64(part+uint64(i)*0x517cc1b727220a95, (i*17+11)&63)
		hash *= 0x9ddfea08eb382d69
	}
	return hash, known, nil
}

func (j *statementRelationJoin) keysMatchCachedProbe(
	stage *relationJoinStage,
	buildSpool *relationSpool,
	buildRow int,
	probeRight bool,
	probeKeys []scalar,
) (bool, error) {
	for i := range stage.keys {
		var buildPath relationJoinPath
		if probeRight {
			buildPath = stage.keys[i].left
		} else {
			buildPath = stage.keys[i].right
		}
		var bv scalar
		if buildPath.root && buildSpool != nil && buildPath.column >= 0 && buildPath.column < len(buildSpool.columns) && buildRow >= 0 && buildRow < buildSpool.rows {
			bv = buildSpool.scalarAt(buildPath.column, buildRow)
		} else {
			j.rightText = j.rightText[:0]
			var err error
			bv, err = relationJoinPathScalar(buildSpool, buildRow, buildPath, &j.rightText)
			if err != nil {
				return false, err
			}
		}
		pv := probeKeys[i]
		// Fast exact equality for matching primitive kinds (domains already
		// validated during probeHashInto; kindContainer still falls through).
		if bv.kind == pv.kind {
			switch bv.kind {
			case kindNumber:
				if bv.isInt && pv.isInt {
					if bv.ival != pv.ival {
						return false, nil
					}
					continue
				}
			case kindString:
				if bv.sval != pv.sval {
					return false, nil
				}
				continue
			case kindBool:
				if bv.bval != pv.bval {
					return false, nil
				}
				continue
			}
		}
		var leftValue, rightValue scalar
		if probeRight {
			leftValue, rightValue = bv, pv
		} else {
			leftValue, rightValue = pv, bv
		}
		if stage.keyReversed[i] {
			leftValue, rightValue = rightValue, leftValue
		}
		value, err := compareSQLPathScalars(
			stage.keyPositions[i], leftValue, Eq, rightValue,
		)
		if err != nil {
			return false, err
		}
		if value != triTrue {
			return false, nil
		}
	}
	return true, nil
}

func (j *statementRelationJoin) walkStage(
	stage *relationJoinStage,
	left, right *relationSpool,
	buildRight bool,
	args []any,
	cancel *CancelFlag,
	pairLimit int64,
	baseBytes int64,
	frame *statementFrame,
	payload *int64,
) (int, error) {
	intermediateLimit := int64(-1)
	intermediateUsed := int64(0)
	if frame != nil {
		intermediateLimit = frame.intermediate.limit
		intermediateUsed = frame.intermediate.used
	}
	j.pairLeft = j.pairLeft[:0]
	j.pairRight = j.pairRight[:0]
	pairs := 0
	hasUsing := len(stage.using) != 0 && payload != nil
	copied := j.copiedColumns(stage)
	hasResidual := stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual
	var page *MultiOuterPage
	if j.multiPages != nil && (stage.ref.Join == sqlast.JoinLeft || stage.ref.Join == sqlast.JoinRight || stage.ref.Join == sqlast.JoinFull) {
		page = &j.multiPages[stage.index]
		if page.rows == nil && (left.rows > len(page.matched)*64 || right.rows > 64) {
			return 0, fmt.Errorf("query: multiway join page overflow")
		}
	}
	emit := func(lrow, rrow int) error {
		if page != nil && !page.accept(lrow, rrow) {
			return nil
		}
		next, err := relationJoinNextPair(baseBytes, pairs, pairLimit)
		if err != nil {
			return err
		}
		nextPayload := int64(0)
		if payload != nil {
			nextPayload = *payload
		}
		if hasUsing {
			for i := range stage.using {
				value, err := j.usingValue(stage, left, right, i, lrow, rrow)
				if err != nil {
					return err
				}
				if relationJoinOwnsDecodedText(value) {
					nextPayload = saturatedBytes(nextPayload, int64(len(value.sval)))
				}
			}
		}
		if intermediateLimit >= 0 {
			charge := relationSpoolRetainedBytes(next, copied, nextPayload)
			required := saturatedBytes(intermediateUsed, charge)
			if charge == math.MaxInt64 || required > intermediateLimit {
				return &IntermediateBudgetError{
					Resource: "generalized join relation",
					Bytes:    required,
					Limit:    intermediateLimit,
				}
			}
		}
		if frame != nil && frame.intermediate.node.res != nil {
			pairCharge := relationJoinPairBytes(baseBytes, next)
			if err := frame.intermediate.node.charge(saturatedBytes(intermediateUsed, pairCharge)); err != nil {
				return err
			}
		}
		j.pairLeft = append(j.pairLeft, int32(lrow))
		j.pairRight = append(j.pairRight, int32(rrow))
		if payload != nil {
			*payload = nextPayload
		}
		pairs = next
		return nil
	}

	evalResidual := func(lrow, rrow int) (bool, error) {
		if !hasResidual {
			return true, nil
		}
		value, err := j.evalJoinExpr(stage, stage.ref.On.Expr, left, right, lrow, rrow, args)
		return value == triTrue, err
	}

	var probeStack [4]scalar
	var probeBuf []scalar
	if len(stage.keys) > 0 && !j.buildIntOnly {
		if len(stage.keys) <= len(probeStack) {
			probeBuf = probeStack[:len(stage.keys)]
		} else {
			j.probeKeys = resize(j.probeKeys, len(stage.keys))
			probeBuf = j.probeKeys
		}
	}

	probeRightSide := stage.ref.Join == sqlast.JoinRight || (stage.ref.Join == sqlast.JoinInner && !buildRight && len(stage.keys) != 0)
	if probeRightSide {
		if len(stage.keys) == 0 {
			for rrow := 0; rrow < right.rows; rrow++ {
				if err := cancellationCheckpoint(cancel, rrow); err != nil {
					return pairs, err
				}
				found := false
				for lrow := 0; lrow < left.rows; lrow++ {
					ok, err := evalResidual(lrow, rrow)
					if err != nil {
						return pairs, err
					}
					if !ok {
						continue
					}
					found = true
					if err := emit(lrow, rrow); err != nil {
						return pairs, err
					}
				}
				if !found && stage.ref.Join == sqlast.JoinRight {
					if err := emit(-1, rrow); err != nil {
						return pairs, err
					}
				}
			}
			return pairs, cancellationError(cancel)
		}

		mask := uint64(len(j.buckets) - 1)
		if j.buildIntOnly {
			probePath := stage.keys[0].right
			var probeCol []spoolCell
			var probeOwner *relationSpool
			useRoot := probePath.root && probePath.column >= 0 && probePath.column < len(right.columns)
			if useRoot {
				probeCol = right.columns[probePath.column].cells
				probeOwner = right.colOwner(probePath.column)
			}
			nextChain := j.next
			pb := j.pinnedBuild
			for rrow := 0; rrow < right.rows; rrow++ {
				if cancel != nil {
					if err := cancellationCheckpoint(cancel, rrow); err != nil {
						return pairs, err
					}
				}
				var probeKey int64
				keyOK := false
				isNull := false
				var val scalar
				if useRoot {
					c := probeCol[rrow]
					if c.flags&spoolFlagExternal == 0 {
						switch c.kind() {
						case kindNull:
							isNull = true
						case kindNumber:
							if c.isInt() {
								probeKey = c.ival
								keyOK = true
							} else {
								val = probeOwner.scalarOf(c)
							}
						default:
							val = probeOwner.scalarOf(c)
						}
					} else {
						val = probeOwner.scalarOf(c)
					}
				} else if probePath.singleKeyOK {
					var err error
					probeKey, isNull, keyOK, val, err = relationJoinPathInt64Fast(right, rrow, probePath, &j.rightText)
					if err != nil {
						return pairs, err
					}
				} else {
					j.rightText = j.rightText[:0]
					var err error
					val, err = relationJoinPathScalar(right, rrow, probePath, &j.rightText)
					if err != nil {
						return pairs, err
					}
					if val.kind == kindNull {
						isNull = true
					} else if val.kind == kindNumber && val.isInt {
						probeKey = val.ival
						keyOK = true
					}
				}
				found := false
				if !isNull {
					if !keyOK {
						if err := validateRelationJoinKeyDomains(
							stage.keyPositions[0], stage.keyReversed[0],
							j.keyKinds[0], val, true,
						); err != nil {
							return pairs, err
						}
						probeKey, keyOK = scalarExactInt64(val)
					}
					if keyOK && pb != nil {
						h := hashExactJoinInt64(pb.seed, probeKey)
						if !pb.bloomOn || joinBloomTestBlock(&pb.bloom.blocks[uint32(h>>32)&pb.bloom.mask], uint32(h)) {
							for idx := pb.buckets[uint32(h)&pb.mask]; idx != joinBuildEmpty; idx = pb.next[idx] {
								if pb.intKeys[idx] != probeKey {
									continue
								}
								lrow := int(pb.rows[idx])
								if hasResidual {
									ok, err := evalResidual(lrow, rrow)
									if err != nil {
										return pairs, err
									}
									if !ok {
										continue
									}
								}
								found = true
								if err := emit(lrow, rrow); err != nil {
									return pairs, err
								}
							}
						}
					} else if keyOK {
						h := swissHashInt64(probeKey, j.intSeed)
						h2 := byte(h & 0x7f)
						head := int32(relationJoinEmpty)
						for g := (h >> 7) & j.swissGroupMask; ; g = (g + 1) & j.swissGroupMask {
							base := g * swissGroupWidth
							grp := (*[16]byte)(j.swissCtrl[base:])
							for match := swissMatchH2(grp, h2); match != 0; match &= match - 1 {
								cand := j.swissSlots[base+uint64(bits.TrailingZeros16(match))]
								if j.buildI64[cand] == probeKey {
									head = cand
									goto foundRightSwiss
								}
							}
							if swissMatchEmpty(grp) != 0 {
								break
							}
						}
					foundRightSwiss:
						for at := head; at != relationJoinEmpty; at = nextChain[at] {
							if hasResidual {
								ok, err := evalResidual(int(at), rrow)
								if err != nil {
									return pairs, err
								}
								if !ok {
									continue
								}
							}
							found = true
							if err := emit(int(at), rrow); err != nil {
								return pairs, err
							}
						}
					}
				}
				if !found && stage.ref.Join == sqlast.JoinRight {
					if err := emit(-1, rrow); err != nil {
						return pairs, err
					}
				}
			}
			return pairs, cancellationError(cancel)
		}

		for rrow := 0; rrow < right.rows; rrow++ {
			if err := cancellationCheckpoint(cancel, rrow); err != nil {
				return pairs, err
			}
			found := false
			hash, known, err := j.probeHashInto(stage, left, right, rrow, true, probeBuf)
			if err != nil {
				return pairs, err
			}
			if known {
				for at := j.buckets[hash&mask]; at != relationJoinEmpty; at = j.next[at] {
					if j.hashes[at] != hash {
						continue
					}
					matched, err := j.keysMatchCachedProbe(stage, left, int(at), true, probeBuf)
					if err != nil {
						return pairs, err
					}
					if !matched {
						continue
					}
					if hasResidual {
						ok, err := evalResidual(int(at), rrow)
						if err != nil {
							return pairs, err
						}
						if !ok {
							continue
						}
					}
					found = true
					if err := emit(int(at), rrow); err != nil {
						return pairs, err
					}
				}
			}
			if !found && stage.ref.Join == sqlast.JoinRight {
				if err := emit(-1, rrow); err != nil {
					return pairs, err
				}
			}
		}
		return pairs, cancellationError(cancel)
	}

	// Probe left against right build side (INNER, LEFT, FULL, CROSS).
	if len(stage.keys) == 0 {
		for lrow := 0; lrow < left.rows; lrow++ {
			if err := cancellationCheckpoint(cancel, lrow); err != nil {
				return pairs, err
			}
			found := false
			for rrow := 0; rrow < right.rows; rrow++ {
				ok, err := evalResidual(lrow, rrow)
				if err != nil {
					return pairs, err
				}
				if !ok {
					continue
				}
				found = true
				if stage.ref.Join == sqlast.JoinFull {
					j.matched[rrow] = j.epoch
				}
				if err := emit(lrow, rrow); err != nil {
					return pairs, err
				}
			}
			if !found && (stage.ref.Join == sqlast.JoinLeft || stage.ref.Join == sqlast.JoinFull) {
				if err := emit(lrow, -1); err != nil {
					return pairs, err
				}
			}
		}
	} else if j.buildIntOnly {
		probePath := stage.keys[0].left
		var probeCol []spoolCell
		var probeOwner *relationSpool
		useRoot := probePath.root && probePath.column >= 0 && probePath.column < len(left.columns)
		if useRoot {
			probeCol = left.columns[probePath.column].cells
			probeOwner = left.colOwner(probePath.column)
		}
		nextChain := j.next
		pb := j.pinnedBuild
		isFull := stage.ref.Join == sqlast.JoinFull
		emitUnmatchedLeft := stage.ref.Join == sqlast.JoinLeft || isFull
		for lrow := 0; lrow < left.rows; lrow++ {
			if cancel != nil {
				if err := cancellationCheckpoint(cancel, lrow); err != nil {
					return pairs, err
				}
			}
			var probeKey int64
			keyOK := false
			isNull := false
			var val scalar
			if useRoot {
				c := probeCol[lrow]
				if c.flags&spoolFlagExternal == 0 {
					switch c.kind() {
					case kindNull:
						isNull = true
					case kindNumber:
						if c.isInt() {
							probeKey = c.ival
							keyOK = true
						} else {
							val = probeOwner.scalarOf(c)
						}
					default:
						val = probeOwner.scalarOf(c)
					}
				} else {
					val = probeOwner.scalarOf(c)
				}
			} else if probePath.singleKeyOK {
				var err error
				probeKey, isNull, keyOK, val, err = relationJoinPathInt64Fast(left, lrow, probePath, &j.leftText)
				if err != nil {
					return pairs, err
				}
			} else {
				j.leftText = j.leftText[:0]
				var err error
				val, err = relationJoinPathScalar(left, lrow, probePath, &j.leftText)
				if err != nil {
					return pairs, err
				}
				if val.kind == kindNull {
					isNull = true
				} else if val.kind == kindNumber && val.isInt {
					probeKey = val.ival
					keyOK = true
				}
			}
			found := false
			if !isNull {
				if !keyOK {
					if err := validateRelationJoinKeyDomains(
						stage.keyPositions[0], stage.keyReversed[0],
						j.keyKinds[0], val, false,
					); err != nil {
						return pairs, err
					}
					probeKey, keyOK = scalarExactInt64(val)
				}
				if keyOK && pb != nil {
					h := hashExactJoinInt64(pb.seed, probeKey)
					if !pb.bloomOn || joinBloomTestBlock(&pb.bloom.blocks[uint32(h>>32)&pb.bloom.mask], uint32(h)) {
						for idx := pb.buckets[uint32(h)&pb.mask]; idx != joinBuildEmpty; idx = pb.next[idx] {
							if pb.intKeys[idx] != probeKey {
								continue
							}
							rrow := int(pb.rows[idx])
							if hasResidual {
								ok, err := evalResidual(lrow, rrow)
								if err != nil {
									return pairs, err
								}
								if !ok {
									continue
								}
							}
							found = true
							if isFull {
								j.matched[rrow] = j.epoch
							}
							if err := emit(lrow, rrow); err != nil {
								return pairs, err
							}
						}
					}
				} else if keyOK {
					h := swissHashInt64(probeKey, j.intSeed)
					h2 := byte(h & 0x7f)
					head := int32(relationJoinEmpty)
					for g := (h >> 7) & j.swissGroupMask; ; g = (g + 1) & j.swissGroupMask {
						base := g * swissGroupWidth
						grp := (*[16]byte)(j.swissCtrl[base:])
						for match := swissMatchH2(grp, h2); match != 0; match &= match - 1 {
							cand := j.swissSlots[base+uint64(bits.TrailingZeros16(match))]
							if j.buildI64[cand] == probeKey {
								head = cand
								goto foundLeftSwiss
							}
						}
						if swissMatchEmpty(grp) != 0 {
							break
						}
					}
				foundLeftSwiss:
					for at := head; at != relationJoinEmpty; at = nextChain[at] {
						if hasResidual {
							ok, err := evalResidual(lrow, int(at))
							if err != nil {
								return pairs, err
							}
							if !ok {
								continue
							}
						}
						found = true
						if isFull {
							j.matched[at] = j.epoch
						}
						if err := emit(lrow, int(at)); err != nil {
							return pairs, err
						}
					}
				}
			}
			if !found && emitUnmatchedLeft {
				if err := emit(lrow, -1); err != nil {
					return pairs, err
				}
			}
		}
	} else {
		mask := uint64(len(j.buckets) - 1)
		isFull := stage.ref.Join == sqlast.JoinFull
		emitUnmatchedLeft := stage.ref.Join == sqlast.JoinLeft || isFull
		for lrow := 0; lrow < left.rows; lrow++ {
			if err := cancellationCheckpoint(cancel, lrow); err != nil {
				return pairs, err
			}
			found := false
			hash, known, err := j.probeHashInto(stage, left, right, lrow, false, probeBuf)
			if err != nil {
				return pairs, err
			}
			if known {
				for at := j.buckets[hash&mask]; at != relationJoinEmpty; at = j.next[at] {
					if j.hashes[at] != hash {
						continue
					}
					matched, err := j.keysMatchCachedProbe(stage, right, int(at), false, probeBuf)
					if err != nil {
						return pairs, err
					}
					if !matched {
						continue
					}
					if hasResidual {
						ok, err := evalResidual(lrow, int(at))
						if err != nil {
							return pairs, err
						}
						if !ok {
							continue
						}
					}
					found = true
					if isFull {
						j.matched[at] = j.epoch
					}
					if err := emit(lrow, int(at)); err != nil {
						return pairs, err
					}
				}
			}
			if !found && emitUnmatchedLeft {
				if err := emit(lrow, -1); err != nil {
					return pairs, err
				}
			}
		}
	}

	if stage.ref.Join == sqlast.JoinFull {
		for rrow := 0; rrow < right.rows; rrow++ {
			if err := cancellationCheckpoint(cancel, rrow); err != nil {
				return pairs, err
			}
			if j.matched[rrow] == j.epoch {
				continue
			}
			if err := emit(-1, rrow); err != nil {
				return pairs, err
			}
		}
	}
	return pairs, cancellationError(cancel)
}

func relationJoinPairBytes(base int64, pairs int) int64 {
	perPair := int64(unsafe.Sizeof(int(0))) * 2
	return saturatedBytes(base, saturatedProduct(int64(pairs), perPair))
}

func relationJoinNextPair(base int64, pairs int, limit int64) (int, error) {
	if pairs == math.MaxInt {
		return pairs, &JoinPairBudgetError{
			Pairs: math.MaxInt, Bytes: math.MaxInt64, Limit: limit,
		}
	}
	next := pairs + 1
	bytes := relationJoinPairBytes(base, next)
	if limit >= 0 && bytes > limit {
		return pairs, &JoinPairBudgetError{
			Pairs: next, Bytes: bytes, Limit: limit,
		}
	}
	return next, nil
}

func (j *statementRelationJoin) writePair(
	stage *relationJoinStage,
	left, right, out *relationSpool,
	row, lrow, rrow int,
) error {
	if j.keepPairs {
		return j.writeUsing(stage, left, right, out, row, lrow, rrow)
	}
	if len(stage.leftOutOffsets) != 0 {
		for column, dst := range stage.leftOutOffsets {
			out.columns[dst].owner = left.colOwner(column)
			if lrow < 0 {
				out.columns[dst].cells[row] = spoolNullBytesCell()
			} else {
				out.columns[dst].cells[row] = left.columns[column].cells[lrow]
			}
		}
		for column, dst := range stage.rightOutOffsets {
			out.columns[dst].owner = right.colOwner(column)
			if rrow < 0 {
				out.columns[dst].cells[row] = spoolNullBytesCell()
			} else {
				out.columns[dst].cells[row] = right.columns[column].cells[rrow]
			}
		}
		return nil
	}
	for column := 0; column < stage.leftColumns; column++ {
		out.columns[column].owner = left.colOwner(column)
		if lrow < 0 {
			out.columns[column].cells[row] = spoolNullBytesCell()
		} else {
			out.columns[column].cells[row] = left.columns[column].cells[lrow]
		}
	}
	for column := 0; column < len(right.columns); column++ {
		out.columns[stage.rightOffset+column].owner = right.colOwner(column)
		if rrow < 0 {
			out.columns[stage.rightOffset+column].cells[row] = spoolNullBytesCell()
		} else {
			out.columns[stage.rightOffset+column].cells[row] = right.columns[column].cells[rrow]
		}
	}
	return j.writeUsing(stage, left, right, out, row, lrow, rrow)
}

// writeUsing writes the merged USING columns of one pair.
func (j *statementRelationJoin) writeUsing(
	stage *relationJoinStage,
	left, right, out *relationSpool,
	row, lrow, rrow int,
) error {
	for i := range stage.using {
		value, err := j.usingValue(stage, left, right, i, lrow, rrow)
		if err != nil {
			return err
		}
		if relationJoinOwnsDecodedText(value) {
			owned, err := out.appendOwnedBytes(byteview.Bytes(value.sval), nil)
			if err != nil {
				return err
			}
			value.sval = byteview.String(owned)
		}
		out.columns[stage.using[i].ordinal].cells[row] = out.cellFromOwnedScalar(value)
	}
	return nil
}

func (j *statementRelationJoin) usingValue(
	stage *relationJoinStage,
	left, right *relationSpool,
	using, lrow, rrow int,
) (scalar, error) {
	var lv, rv scalar
	var err error
	if lrow >= 0 {
		j.leftText = j.leftText[:0]
		lv, err = relationJoinPathScalar(
			left, lrow, stage.using[using].left, &j.leftText,
		)
		if err != nil {
			return scalar{}, err
		}
	}
	if rrow >= 0 {
		j.rightText = j.rightText[:0]
		rv, err = relationJoinPathScalar(
			right, rrow, stage.using[using].right, &j.rightText,
		)
		if err != nil {
			return scalar{}, err
		}
	}
	if lv.kind != kindNull {
		return lv, nil
	}
	if rv.kind != kindNull {
		return rv, nil
	}
	// A USING output is a declared SQL column. COALESCE(NULL, NULL) is
	// explicit NULL even when either document omitted its key.
	return scalar{kind: kindNull, raw: nullBytes}, nil
}

func relationJoinOwnsDecodedText(value scalar) bool {
	if value.kind != kindString {
		return false
	}
	for _, b := range value.raw {
		if b == '\\' {
			return true
		}
	}
	return false
}

func (j *statementRelationJoin) evalJoinExpr(
	stage *relationJoinStage,
	expr *sqlast.Expr,
	left, right *relationSpool,
	lrow, rrow int,
	args []any,
) (tri, error) {
	switch expr.Kind {
	case sqlast.ExprConstant:
		if expr.Value.Kind != sqlast.OperandBool {
			return triFalse, fmt.Errorf("query: ON constant must be boolean")
		}
		return boolTri(expr.Value.Bool), nil
	case sqlast.ExprAnd:
		out := triTrue
		for _, kid := range expr.Kids {
			value, err := j.evalJoinExpr(stage, kid, left, right, lrow, rrow, args)
			if err != nil {
				return triFalse, err
			}
			if value == triFalse {
				return triFalse, nil
			}
			if value == triUnknown {
				out = triUnknown
			}
		}
		return out, nil
	case sqlast.ExprOr:
		out := triFalse
		for _, kid := range expr.Kids {
			value, err := j.evalJoinExpr(stage, kid, left, right, lrow, rrow, args)
			if err != nil {
				return triFalse, err
			}
			if value == triTrue {
				return triTrue, nil
			}
			if value == triUnknown {
				out = triUnknown
			}
		}
		return out, nil
	case sqlast.ExprNot:
		value, err := j.evalJoinExpr(stage, expr.Kids[0], left, right, lrow, rrow, args)
		return notTri(value), err
	}
	if handled, val, err := j.evalJoinOnScalarExpr(stage, expr, left, right, lrow, rrow, args); handled {
		return val, err
	}

	cell, err := j.joinExprPath(stage, expr.Path, left, right, lrow, rrow, &j.leftText)
	if err != nil {
		return triFalse, err
	}
	var value tri
	switch expr.Kind {
	case sqlast.ExprCompare:
		if expr.RightPath != nil {
			rightCell, err := j.joinExprPath(
				stage, expr.RightPath, left, right, lrow, rrow, &j.rightText,
			)
			if err != nil {
				return triFalse, err
			}
			value, err = compareSQLPathScalars(
				expr.Value.Pos, cell, Op(expr.Op), rightCell,
			)
			if err != nil {
				return triFalse, err
			}
		} else {
			lit, known, err := j.joinOperand(expr.Value, args)
			if err != nil {
				return triFalse, err
			}
			value = compareTri(cell, havingLit{value: lit, known: known}, Op(expr.Op))
		}
	case sqlast.ExprIsNull:
		value = boolTri(cell.kind == kindNull)
	case sqlast.ExprIsMissing:
		value = boolTri(cell.kind == kindNull && len(cell.raw) == 0)
	case sqlast.ExprBetween:
		lo, known, err := j.joinOperand(expr.List[0], args)
		if err != nil {
			return triFalse, err
		}
		lower := compareTri(cell, havingLit{value: lo, known: known}, Ge)
		hi, known, err := j.joinOperand(expr.List[1], args)
		if err != nil {
			return triFalse, err
		}
		upper := compareTri(cell, havingLit{value: hi, known: known}, Le)
		value = andTri(lower, upper)
	case sqlast.ExprIn:
		if cell.kind == kindNull {
			value = triUnknown
			break
		}
		value = triFalse
		for _, operand := range expr.List {
			lit, known, err := j.joinOperand(operand, args)
			if err != nil {
				return triFalse, err
			}
			if !known {
				if value == triFalse {
					value = triUnknown
				}
				continue
			}
			if compareScalar(cell, lit) == 0 {
				value = triTrue
				break
			}
		}
	case sqlast.ExprLike:
		lit, known, err := j.joinOperand(expr.Value, args)
		if err != nil {
			return triFalse, err
		}
		if !known || cell.kind == kindNull {
			value = triUnknown
			break
		}
		if lit.kind != kindString {
			return triFalse, fmt.Errorf("query: ON LIKE pattern must be a string")
		}
		if err := validateLikePattern(lit.sval); err != nil {
			return triFalse, fmt.Errorf("query: invalid LIKE pattern: %w", err)
		}
		value = boolTri(cell.kind == kindString && likeMatch(lit.sval, cell.sval, expr.Insensitive))
	case sqlast.ExprRegex:
		if expr.Value.Kind == sqlast.OperandString {
			if re := j.preparedRegex(stage, expr); re != nil {
				if cell.kind == kindNull {
					value = triUnknown
					break
				}
				value = boolTri(cell.kind == kindString && re.MatchString(cell.sval))
				break
			}
		}
		lit, known, err := j.joinOperand(expr.Value, args)
		if err != nil {
			return triFalse, err
		}
		if !known || cell.kind == kindNull {
			value = triUnknown
			break
		}
		if lit.kind != kindString {
			return triFalse, fmt.Errorf("query: ON regex pattern must be a string")
		}
		flags := ""
		if expr.Insensitive {
			flags = "i"
		}
		re, err := cachedPGRegexp(lit.sval, flags)
		if err != nil {
			return triFalse, fmt.Errorf("query: invalid regex pattern: %w", err)
		}
		value = boolTri(cell.kind == kindString && re.MatchString(cell.sval))
	case sqlast.ExprContains:
		if cell.kind == kindNull {
			value = triUnknown
			break
		}
		var needle vibejson.Index
		if expr.Value.Kind != sqlast.OperandJSON {
			lit, known, err := j.joinOperand(expr.Value, args)
			if err != nil {
				return triFalse, err
			}
			if !known {
				value = triUnknown
				break
			}
			if lit.kind != kindString {
				return triFalse, fmt.Errorf("query: ON containment operand must be a JSON string")
			}
			needle, err = vibejson.ContainsIndex(byteview.Bytes(lit.sval))
			if err != nil {
				return triFalse, fmt.Errorf("query: invalid ON containment operand: %w", err)
			}
		} else {
			prepared := j.containsNeedle(stage, expr)
			if prepared == nil {
				return triFalse, fmt.Errorf("query: ON containment needle is not prepared")
			}
			needle = *prepared
		}
		haystack, err := j.eval.containsTape(cell.raw)
		if err != nil {
			return triFalse, err
		}
		value = boolTri(haystack.Root().Contains(needle.Root()))
	case sqlast.ExprJSONExists:
		if cell.kind == kindNull {
			value = triUnknown
			break
		}
		raw := cell.raw
		if cell.kind == kindString {
			raw = byteview.Bytes(cell.sval)
		}
		var keysBuf [4]scalar
		var keys []scalar
		unknown := false
		if len(expr.List) > 0 {
			keys = keysBuf[:0]
			for _, op := range expr.List {
				lit, known, err := j.joinOperand(op, args)
				if err != nil {
					return triFalse, err
				}
				if !known {
					unknown = true
					break
				}
				if lit.kind != kindString {
					return triFalse, fmt.Errorf("query: JSONB key existence requires string keys")
				}
				keys = append(keys, lit)
			}
		} else {
			lit, known, err := j.joinOperand(expr.Value, args)
			if err != nil {
				return triFalse, err
			}
			if !known {
				unknown = true
			} else if lit.kind != kindString {
				return triFalse, fmt.Errorf("query: JSONB key existence requires string keys")
			} else {
				keysBuf[0] = lit
				keys = keysBuf[:1]
			}
		}
		if unknown {
			value = triUnknown
			break
		}
		if len(raw) == 0 {
			value = triFalse
			break
		}
		haystack, err := j.eval.containsTape(raw)
		if err != nil {
			value = triFalse
			break
		}
		value = boolTri(evalJSONKeyExists(haystack.Root(), keys, expr.Insensitive))
	default:
		return triFalse, fmt.Errorf("query: unsupported ON expression kind %d", expr.Kind)
	}
	if expr.Negated {
		value = notTri(value)
	}
	return value, nil
}

func (j *statementRelationJoin) joinExprPath(
	stage *relationJoinStage,
	path *sqlast.PathExpr,
	left, right *relationSpool,
	lrow, rrow int,
	text *[]byte,
) (scalar, error) {
	*text = (*text)[:0]
	prepared := j.preparedPath(path)
	if prepared.column < 0 {
		return scalar{}, fmt.Errorf("query: ON path is not prepared")
	}
	if path.MergedUsing == 0 && prepared.source == stage.index {
		prepared.column -= j.sources[stage.index].offset
		return relationJoinPathScalar(right, rrow, prepared, text)
	}
	return relationJoinPathScalar(left, lrow, prepared, text)
}

func (j *statementRelationJoin) joinOperand(
	operand sqlast.Operand,
	args []any,
) (scalar, bool, error) {
	j.literalText = j.literalText[:0]
	switch operand.Kind {
	case sqlast.OperandNull:
		return scalar{}, false, nil
	case sqlast.OperandString:
		return scalar{kind: kindString, sval: operand.Text}, true, nil
	case sqlast.OperandNumber:
		return joinNumberScalar(byteview.Bytes(operand.Text)), true, nil
	case sqlast.OperandBool:
		return scalar{kind: kindBool, bval: operand.Bool}, true, nil
	case sqlast.OperandParam:
		if operand.Ordinal < 0 || operand.Ordinal >= len(args) {
			return scalar{}, false, fmt.Errorf("query: ON placeholder ordinal is out of range")
		}
		return j.joinArgument(args[operand.Ordinal])
	default:
		return scalar{}, false, fmt.Errorf("query: invalid ON operand")
	}
}

func joinNumberScalar(number []byte) scalar {
	value := scalar{kind: kindNumber, num: number, raw: number}
	if integer, ok := int64Spelling(byteview.String(number)); ok {
		value.isInt, value.ival = true, integer
	}
	return value
}

func (j *statementRelationJoin) joinArgument(arg any) (scalar, bool, error) {
	appendInt := func(value int64) scalar {
		j.literalText = strconv.AppendInt(j.literalText[:0], value, 10)
		out := joinNumberScalar(j.literalText)
		out.isInt, out.ival = true, value
		return out
	}
	appendUint := func(value uint64) scalar {
		j.literalText = strconv.AppendUint(j.literalText[:0], value, 10)
		return joinNumberScalar(j.literalText)
	}
	appendFloat := func(value float64, bits int) (scalar, bool, error) {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return scalar{}, false, fmt.Errorf("query: non-finite ON numeric literal %v", value)
		}
		j.literalText = strconv.AppendFloat(j.literalText[:0], value, 'g', -1, bits)
		return joinNumberScalar(j.literalText), true, nil
	}
	switch value := arg.(type) {
	case nil:
		return scalar{}, false, nil
	case bool:
		return scalar{kind: kindBool, bval: value}, true, nil
	case *bool:
		if value == nil {
			return scalar{}, false, nil
		}
		return scalar{kind: kindBool, bval: *value}, true, nil
	case string:
		return scalar{kind: kindString, sval: value}, true, nil
	case *string:
		if value == nil {
			return scalar{}, false, nil
		}
		return scalar{kind: kindString, sval: *value}, true, nil
	case []byte:
		return scalar{kind: kindString, sval: byteview.String(value)}, true, nil
	case vibejson.RawValue:
		number, ok := value.NumberBytes()
		if !ok {
			return scalar{}, false, fmt.Errorf("query: raw ON literal is not a JSON number")
		}
		return joinNumberScalar(number), true, nil
	case Number:
		if err := value.validate(); err != nil {
			return scalar{}, false, fmt.Errorf("query: ON literal: %w", err)
		}
		return joinNumberScalar(byteview.Bytes(string(value))), true, nil
	case *Number:
		if value == nil {
			return scalar{}, false, nil
		}
		if err := value.validate(); err != nil {
			return scalar{}, false, fmt.Errorf("query: ON literal: %w", err)
		}
		return joinNumberScalar(byteview.Bytes(string(*value))), true, nil
	case int:
		return appendInt(int64(value)), true, nil
	case int8:
		return appendInt(int64(value)), true, nil
	case int16:
		return appendInt(int64(value)), true, nil
	case int32:
		return appendInt(int64(value)), true, nil
	case int64:
		return appendInt(value), true, nil
	case *int64:
		if value == nil {
			return scalar{}, false, nil
		}
		return appendInt(*value), true, nil
	case uint:
		return appendUint(uint64(value)), true, nil
	case uint8:
		return appendInt(int64(value)), true, nil
	case uint16:
		return appendInt(int64(value)), true, nil
	case uint32:
		return appendInt(int64(value)), true, nil
	case uint64:
		return appendUint(value), true, nil
	case float32:
		return appendFloat(float64(value), 32)
	case float64:
		return appendFloat(value, 64)
	case *float64:
		if value == nil {
			return scalar{}, false, nil
		}
		return appendFloat(*value, 64)
	default:
		return scalar{}, false, fmt.Errorf(
			"query: cannot bind %T as an ON literal", arg,
		)
	}
}

func (j *statementRelationJoin) resetTransientBuffers() {
	j.buckets = resetOrDropSlice(j.buckets, int32Bytes)
	j.next = resetOrDropSlice(j.next, int32Bytes)
	j.hashes = resetOrDropSlice(j.hashes, uint64Bytes)
	j.buildI64 = resetOrDropSlice(j.buildI64, int64Bytes)
	j.swissCtrl = resetOrDropSlice(j.swissCtrl, 1)
	j.swissSlots = resetOrDropSlice(j.swissSlots, int32Bytes)
	j.swissGroupMask = 0
	j.acquireScratch()
	j.buildIntOnly = false
	j.pinnedBuild = nil
	if int64(cap(j.matched))*uint32Bytes > maxRetainedOperatorSlabBytes {
		j.matched = nil
		j.epoch = 0
	}
	j.pairLeft = resetOrDropSlice(j.pairLeft, int32Bytes)
	j.pairRight = resetOrDropSlice(j.pairRight, int32Bytes)
	j.probeKeys = clearOrDropSlice(j.probeKeys, scalarStructBytes)
	j.probeText = resetOrDropSlice(j.probeText, 1)
	j.leftText = resetOrDropSlice(j.leftText, 1)
	j.rightText = resetOrDropSlice(j.rightText, 1)
	j.literalText = resetOrDropSlice(j.literalText, 1)
	j.inlj.resetTransient()
	for i := range j.stages {
		j.stages[i].onScalars.resetBind()
	}
}

func (j *statementRelationJoin) releaseExecution(frame *statementFrame) {
	if j == nil {
		return
	}
	for i := range j.operands {
		op := &j.operands[i]
		clearExecBorrowedViews(&op.exec)
		if op.stmt != nil {
			op.stmt.releaseRelations(frame)
		}
		if op.cte != nil && op.cte.mode() != cteSharedMaterialized {
			op.cte.spool.reset()
			op.cte.activeBytes = 0
		}
		if op.lateral != nil {
			op.lateral.releaseExecution(frame)
		}
		op.fn.release(frame)
		op.spool.reset()
		frame.intermediate.release(op.active)
		op.active = 0
		op.bound = nil
		op.dimChunk = nil
		op.dimGen = 0
		op.dimLen = 0
		op.dimValid = false
	}
	for i := range j.spools {
		j.spools[i].reset()
		frame.intermediate.release(j.activeBytes[i])
		j.activeBytes[i] = 0
	}
	j.resetTransientBuffers()
	j.final = nil
}

func (j *statementRelationJoin) discardExecution() {
	if j == nil {
		return
	}
	for i := range j.operands {
		op := &j.operands[i]
		clearExecBorrowedViews(&op.exec)
		if op.stmt != nil {
			op.stmt.discardRelations()
		}
		if op.cte != nil {
			op.cte.spool.reset()
			op.cte.activeBytes = 0
		}
		if op.lateral != nil {
			op.lateral.discardExecution()
		}
		op.fn.discard()
		op.spool.reset()
		op.active = 0
		op.bound = nil
		op.dimChunk = nil
		op.dimGen = 0
		op.dimLen = 0
		op.dimValid = false
	}
	for i := range j.spools {
		j.spools[i].reset()
		j.activeBytes[i] = 0
	}
	j.resetTransientBuffers()
	j.final = nil
}

func (j *statementRelationJoin) release() {
	if j == nil {
		return
	}
	for i := range j.operands {
		op := &j.operands[i]
		if op.stmt != nil {
			op.stmt.Release()
		}
		releaseJoinExecFrom(&op.exec)
		op.spool.release()
		if op.lateral != nil {
			op.lateral.release()
		}
	}
	for i := range j.spools {
		j.spools[i].release()
	}
	j.releaseScratch()
	j.inlj.release()
	for i := range j.stages {
		j.stages[i].onScalars.release()
	}
	*j = statementRelationJoin{}
}

func (j *statementRelationJoin) publishStats(spool *relationSpool) {
	if j == nil || spool == nil {
		return
	}
	for i, pairs := range j.lastPairs {
		spool.joinStats.pairs += pairs
		if i < len(j.lastAlgorithm) && j.lastAlgorithm[i] == joinAlgoIndexNestedLoop {
			spool.joinStats.lookups++
			spool.joinStats.probes += j.lastProbes[i]
		} else if j.lastHash[i] {
			spool.joinStats.builds++
			spool.joinStats.buildRows += j.lastBuildRows[i]
		}
	}
}

func (s *Statement) explainRelationJoins(analyze bool) []explainJoin {
	j := s.relationJoin()
	if j == nil {
		return nil
	}
	result := make([]explainJoin, 0, len(j.stages))
	for i := range j.stages {
		stage := &j.stages[i]
		if j.execPlan != nil && i < len(j.execPlan.stages) {
			stage = &j.execPlan.stages[i]
		}
		ref := stage.ref
		collection := ref.Name
		if collection == "" {
			collection = ref.Alias
		}
		algo := stage.algorithm
		if analyze && i < len(j.lastAlgorithm) && j.lastAlgorithm[i] != "" {
			algo = j.lastAlgorithm[i]
		}
		item := explainJoin{
			Table:      collection,
			Type:       relationJoinTypeName(ref.Join),
			AccessPath: "relation-spool",
			Algorithm:  stage.algorithm,
			KeyCount:   len(stage.keys),
			Cross:      ref.Join == sqlast.JoinCross,
		}
		if j.operands[stage.index].lateral != nil {
			item.AccessPath = "lateral-apply"
		} else if j.operands[stage.index].fn != nil {
			item.AccessPath = "function-apply"
			// A SELECT-list unnest(...) item has an internal, unspellable
			// alias; show the function name.
			item.Table = strings.TrimPrefix(collection, "\x00")
		} else if algo == joinAlgoIndexNestedLoop || stage.algorithm == joinAlgoIndexNestedLoop {
			item.AccessPath = joinAlgoIndexNestedLoop
			item.Algorithm = joinAlgoIndexNestedLoop
		}
		if algo == "composite-hash" || (!analyze && stage.algorithm == "composite-hash") {
			buildRight := ref.Join != sqlast.JoinRight
			if analyze {
				buildRight = j.lastBuildRight[i]
			} else if j.execPlan != nil && i < len(j.execPlan.buildRight) {
				buildRight = j.execPlan.buildRight[i]
			}
			if buildRight {
				item.BuildSide = "right"
			} else {
				item.BuildSide = "left"
			}
		}
		if ref.On != nil {
			item.Residual = ref.On.Residual
			item.Using = append(item.Using, ref.On.UsingColumns...)
			for k := range ref.On.Keys {
				item.Keys = append(item.Keys, explainJoinKey{
					Left:  s.explainRelationJoinPath(ref.On.Keys[k].Left),
					Right: s.explainRelationJoinPath(ref.On.Keys[k].Right),
				})
			}
		}
		if analyze {
			item.ActualAlgorithm = algo
			item.Pairs = &j.lastPairs[i]
		}
		result = append(result, item)
	}
	return result
}

func (s *Statement) explainRelationJoinPath(path *sqlast.PathExpr) string {
	if path == nil {
		return ""
	}
	spec := path.Spec()
	if path.MergedUsing != 0 {
		return "USING(" + spec + ")"
	}
	if path.Source >= 0 && path.Source < len(s.tree.From) {
		alias := s.tree.From[path.Source].Alias
		if spec == "" {
			return alias + ".*"
		}
		return alias + "." + spec
	}
	return spec
}

func relationJoinTypeName(kind sqlast.JoinKind) string {
	switch kind {
	case sqlast.JoinLeft:
		return "left"
	case sqlast.JoinRight:
		return "right"
	case sqlast.JoinFull:
		return "full"
	case sqlast.JoinCross:
		return "cross"
	default:
		return "inner"
	}
}

func (o *relationJoinOperand) boundRows() int {
	if o == nil || o.bound == nil {
		return 0
	}
	return o.bound.rows
}

func (j *statementRelationJoin) drivingTable() string {
	if j == nil {
		return ""
	}
	for i := range j.operands {
		op := &j.operands[i]
		switch {
		case op.physical:
			return op.ref.Name
		case op.stmt != nil && op.stmt.Table() != "":
			return op.stmt.Table()
		case op.cte != nil && op.cte.def != nil && op.cte.def.stmt != nil &&
			op.cte.def.stmt.Table() != "":
			return op.cte.def.stmt.Table()
		}
	}
	return ""
}
