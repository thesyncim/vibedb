package query

import (
	"fmt"
	"hash/maphash"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"weak"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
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
	pinnedMatches  []uint64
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
	relationJoinExecBufPool = newRelationBufferPool((*relationJoinExecBufs).resetForPool)
	relationJoinScratchPool = newRelationBufferPool((*relationJoinScratch).resetForPool)
	// The wrapper pools receive only zero values after the arrays are detached.
	relationJoinExecBufWrapperPool = memlife.NewPool[relationJoinExecBufs](nil, nil)
	relationJoinScratchWrapperPool = memlife.NewPool[relationJoinScratch](nil, nil)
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

func (dst *Exec) acquireJoinBuffers() {
	if dst == nil || cap(dst.Result.Columns) != 0 || cap(dst.Workspace.ctx.values) != 0 ||
		cap(dst.Workspace.raws) != 0 || cap(dst.Workspace.numRaws) != 0 {
		return
	}
	b := relationJoinExecBufPool.Get()
	if b == nil {
		return
	}
	dst.Result.Columns = b.columns
	dst.Workspace.ctx.values = b.values
	dst.Workspace.raws = b.raws
	dst.Workspace.numRaws = b.numRaws
	*b = relationJoinExecBufs{}
	relationJoinExecBufWrapperPool.Put(b)
}

func (b *relationJoinExecBufs) resetForPool() bool {
	total := readReuseAdd(readReuseStatementSliceBytes(b.columns), readReuseStatementSliceBytes(b.numRaws))
	total = readReuseAdd(total, readReuseColumnBytes(b.values))
	total = readReuseAdd(total, readReuseColumnBytes(b.raws))
	cols := b.columns[:cap(b.columns)]
	for i := range cols {
		total = readReuseAdd(total, readReuseStatementSliceBytes(cols[i].Cells))
	}
	if total <= 0 || total > relationJoinExecPoolMaxBytes {
		return false
	}
	for i := range cols {
		cols[i] = ResultColumn{Cells: scrubReadReuseSlice(cols[i].Cells)}
	}
	b.columns = cols[:0]
	b.values = scrubReadReuseColumns(b.values)
	b.raws = scrubReadReuseColumns(b.raws)
	b.numRaws = scrubReadReuseSlice(b.numRaws)
	return true
}

func (src *Exec) releaseJoinBuffers() {
	if src == nil {
		return
	}
	src.clearBorrowedViews()
	var b *relationJoinExecBufs
	if cap(src.Result.Columns) != 0 || cap(src.Workspace.ctx.values) != 0 ||
		cap(src.Workspace.raws) != 0 || cap(src.Workspace.numRaws) != 0 {
		b = relationJoinExecBufWrapperPool.Get()
		b.columns, src.Result.Columns = src.Result.Columns, nil
		b.values, src.Workspace.ctx.values = src.Workspace.ctx.values, nil
		b.raws, src.Workspace.raws = src.Workspace.raws, nil
		b.numRaws, src.Workspace.numRaws = src.Workspace.numRaws, nil
	}
	src.Release()
	if b != nil {
		relationJoinExecBufPool.Put(b)
	}
}

func (j *statementRelationJoin) acquireScratch() {
	if cap(j.buckets) != 0 || cap(j.next) != 0 || cap(j.pairLeft) != 0 || cap(j.pairRight) != 0 {
		return
	}
	sc := relationJoinScratchPool.Get()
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

func (sc *relationJoinScratch) resetForPool() bool {
	total := int64(cap(sc.buckets))*int32Bytes +
		int64(cap(sc.next))*int32Bytes +
		int64(cap(sc.hashes))*uint64Bytes +
		int64(cap(sc.buildI64))*int64Bytes +
		int64(cap(sc.swissCtrl)) +
		int64(cap(sc.swissSlots))*int32Bytes +
		int64(cap(sc.pairLeft))*int32Bytes +
		int64(cap(sc.pairRight))*int32Bytes +
		int64(cap(sc.probeText)) +
		int64(cap(sc.leftText)) +
		int64(cap(sc.rightText)) +
		int64(cap(sc.literalText))
	if total > relationJoinScratchPoolMaxBytes {
		return false
	}
	sc.swissCtrl = memlife.ReuseBytes(sc.swissCtrl, relationJoinScratchPoolMaxBytes)
	sc.probeText = memlife.ReuseBytes(sc.probeText, relationJoinScratchPoolMaxBytes)
	sc.leftText = memlife.ReuseBytes(sc.leftText, relationJoinScratchPoolMaxBytes)
	sc.rightText = memlife.ReuseBytes(sc.rightText, relationJoinScratchPoolMaxBytes)
	sc.literalText = memlife.ReuseBytes(sc.literalText, relationJoinScratchPoolMaxBytes)
	return true
}

func (j *statementRelationJoin) releaseScratch() {
	sc := relationJoinScratchWrapperPool.Get()
	sc.buckets, j.buckets = j.buckets[:0], nil
	sc.next, j.next = j.next[:0], nil
	sc.hashes, j.hashes = j.hashes[:0], nil
	sc.buildI64, j.buildI64 = j.buildI64[:0], nil
	sc.swissCtrl, j.swissCtrl = j.swissCtrl[:0], nil
	sc.swissSlots, j.swissSlots = j.swissSlots[:0], nil
	sc.pairLeft, j.pairLeft = j.pairLeft[:0], nil
	sc.pairRight, j.pairRight = j.pairRight[:0], nil
	sc.probeText, j.probeText = j.probeText[:0], nil
	sc.leftText, j.leftText = j.leftText[:0], nil
	sc.rightText, j.rightText = j.rightText[:0], nil
	sc.literalText, j.literalText = j.literalText[:0], nil
	relationJoinScratchPool.Put(sc)
}

type relationJoinOperand struct {
	ref        *sqlast.TableRef
	physical   bool
	batched    bool // the table arrives as columns
	captureKey bool
	dimValid   bool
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
	sem         semanticOrder
}

type relationJoinStage struct {
	ref           *sqlast.TableRef
	index         int
	leftColumns   int
	rightOffset   int
	outputColumns int
	keys          []relationJoinKey
	keySem        []semanticOrder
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

func (s *Statement) prepareRelationJoin(argBase int, correlation *lateralPrepareFrame) error {
	if len(s.tree.From) <= 1 {
		return nil
	}
	numStages := len(s.tree.From) - 1
	j := &statementRelationJoin{owner: s}
	s.ensureNested().relationJoin = j
	j.operands = make([]relationJoinOperand, len(s.tree.From))
	j.sources = make([]relationJoinSource, len(s.tree.From))
	j.stages = make([]relationJoinStage, numStages)
	uintStats := make([]uint64, numStages*3)
	j.lastPairs = uintStats[:numStages:numStages]
	j.lastBuildRows = uintStats[numStages : numStages*2 : numStages*2]
	j.lastProbes = uintStats[numStages*2 : numStages*3 : numStages*3]
	boolStats := make([]bool, numStages*2)
	j.lastHash = boolStats[:numStages:numStages]
	j.lastBuildRight = boolStats[numStages : numStages*2 : numStages*2]
	j.lastAlgorithm = make([]string, numStages)

	columns := 0
	for i := range s.tree.From {
		var err error
		columns, err = s.prepareRelationJoinOperand(j, i, columns, argBase, correlation)
		if err != nil {
			return err
		}
	}
	for i := range j.stages {
		if err := s.prepareRelationJoinStage(j, &j.stages[i]); err != nil {
			return err
		}
	}
	return s.validateRelationReferences()
}

func (s *Statement) prepareRelationJoinOperand(
	j *statementRelationJoin,
	i, columns, argBase int,
	correlation *lateralPrepareFrame,
) (int, error) {
	ref := &s.tree.From[i]
	op := &j.operands[i]
	var schema []OutputColumn
	op.ref = ref
	op.offset = columns
	switch ref.Kind {
	case sqlast.RelationTable:
		op.physical = true
		if op.names, op.batched = s.tableColumns.lookup(ref.Name); op.batched {
			op.columns = len(op.names)
			break
		}
		op.names = []string{"*"}
		op.columns = 1
		op.query = Select(Path(""))
		op.cursor.outputs = 1
	case sqlast.RelationDerived:
		if ref.Query == nil {
			return 0, fmt.Errorf("query: joined derived relation %q has no query", ref.Alias)
		}
		var child *Statement
		var err error
		if ref.Lateral != nil && !ref.Lateral.Decorrelated {
			op.lateral, child, err = s.prepareLateral(j, ref, i, argBase, correlation)
		} else {
			child, err = prepareTreeInContext(
				s.text, ref.Query, 0, s.cteCatalog(),
				argBase+ref.Query.ParamBase,
				s.parameterTypeHints,
				s.childPrepareMode(s.preserveDocumentUnknown, false),
			)
		}
		if err != nil {
			return 0, err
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
			return 0, fmt.Errorf("query: CTE reference %q has no lexical definition", ref.Name)
		}
		def := catalog.find(ref.Query)
		if def == nil {
			return 0, fmt.Errorf("query: CTE reference %q is not prepared", ref.Name)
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
		fn, err := s.prepareTableFunction(j, ref)
		if err != nil {
			return 0, err
		}
		op.fn = fn
		op.names = fn.names
		schema = fn.schema
		op.columns = len(op.names)
	default:
		return 0, fmt.Errorf("query: unknown relation kind %d", ref.Kind)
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
		return columns, nil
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
	return columns, nil
}

func (s *Statement) prepareRelationJoinStage(j *statementRelationJoin, stage *relationJoinStage) error {
	cond := stage.ref.On
	if stage.ref.Join == sqlast.JoinCross {
		stage.algorithm = "nested-loop-cross"
		if j.operands[stage.index].lateral != nil || j.operands[stage.index].fn != nil {
			stage.algorithm = "bounded-lateral-apply"
		}
		return nil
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
		if sem := mergeSemanticOrder(semanticOrderOf(cond.Keys[k].Left.Type), semanticOrderOf(cond.Keys[k].Right.Type)); sem != semanticDefault {
			if len(stage.keySem) == 0 {
				stage.keySem = make([]semanticOrder, len(cond.Keys))
			}
			stage.keySem[k] = sem
		}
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
		markCoveredJoinComparisons(stage, cond)
	}
	return nil
}

func markCoveredJoinComparisons(stage *relationJoinStage, cond *sqlast.JoinCond) {
	if len(stage.keys) == 0 || len(stage.comparisons) == 0 || cond.Using {
		return
	}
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
	if condition.Expr.Kind == sqlast.ExprAnd {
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
		if column.Relation == "relation" && s.tree != nil &&
			path.Source >= 0 && path.Source < len(s.tree.From) {
			ref := &s.tree.From[path.Source]
			if ref.Alias != "" {
				column.Relation = ref.Alias
			} else if ref.Name != "" {
				column.Relation = ref.Name
			}
		}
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
	end := len(j.ordinalSpec)
	return j.ordinalSpec[start:end:end]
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
	d := r.dir.Load()
	if d != nil {
		for i := range d.entries {
			e := &d.entries[i]
			if e.weakPtr.Value() == chunk {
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
		drop := len(kept) - dimTableIDMaxEntries + 1
		copy(kept, kept[drop:])
		kept = kept[:len(kept)-drop]
		clear(kept[len(kept):cap(kept)])
	}
	r.nextID++
	id := r.nextID
	kept = append(kept, dimTableIDEntry{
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
