package query

import (
	"errors"
	"fmt"
	"math"
	"unsafe"
)

const (
	// DefaultSetTreeRows bounds rows materialized across every leaf and binary
	// node in one execution.
	DefaultSetTreeRows int64 = noRowLimit
	// DefaultSetTreeBytes bounds the peak statement-wide relation, binary
	// workspace, and tree-control footprint.
	DefaultSetTreeBytes = NoByteLimit
	// DefaultSetTreeDepth bounds the validated expression-tree depth.
	DefaultSetTreeDepth = 256
	// DefaultSetTreeNodes bounds leaves plus binary set nodes.
	DefaultSetTreeNodes = 4_096
)

var (
	// ErrSetTreeConfig classifies invalid physical limits.
	ErrSetTreeConfig = errors.New("query: invalid set-expression configuration")
	// ErrSetTreePlan classifies malformed, cyclic, shared, or disconnected trees.
	ErrSetTreePlan = errors.New("query: invalid set-expression tree")
	// ErrSetTreeProgram reports a missing leaf provider.
	ErrSetTreeProgram = errors.New("query: set-expression program is nil")
	// ErrSetTreeSource classifies a missing or unstable leaf relation.
	ErrSetTreeSource = errors.New("query: invalid set-expression leaf relation")
	// ErrSetTreeInUse reports concurrent or re-entrant use of one executor.
	ErrSetTreeInUse = errors.New("query: set-expression executor is already running")
	// ErrSetTreeArity classifies incompatible ordinal widths.
	ErrSetTreeArity = errors.New("query: set-expression arity mismatch")
	// ErrSetTreeRows classifies exhaustion of the cumulative materialized-row limit.
	ErrSetTreeRows = errors.New("query: set-expression total row limit exceeded")
	// ErrSetTreeBytes classifies exhaustion of the peak physical byte limit.
	ErrSetTreeBytes = errors.New("query: set-expression byte limit exceeded")
	// ErrSetTreeDepth classifies a tree deeper than its configured bound.
	ErrSetTreeDepth = errors.New("query: set-expression depth limit exceeded")
	// ErrSetTreeNodes classifies a tree larger than its configured node bound.
	ErrSetTreeNodes = errors.New("query: set-expression node limit exceeded")
	// ErrSetTreeSize classifies integer or address-space overflow.
	ErrSetTreeSize = errors.New("query: set-expression size overflow")
)

// SetTreeOperation is one SQL binary set-operation mode.
type SetTreeOperation uint8

const (
	SetTreeUnionAll SetTreeOperation = iota
	SetTreeUnionDistinct
	SetTreeIntersectAll
	SetTreeIntersectDistinct
	SetTreeExceptAll
	SetTreeExceptDistinct
)

func (op SetTreeOperation) valid() bool { return op <= SetTreeExceptDistinct }

func (op SetTreeOperation) binary() (setOperation, error) {
	switch op {
	case SetTreeUnionAll:
		return setUnionAll, nil
	case SetTreeUnionDistinct:
		return setUnionDistinct, nil
	case SetTreeIntersectAll:
		return setIntersectAll, nil
	case SetTreeIntersectDistinct:
		return setIntersectDistinct, nil
	case SetTreeExceptAll:
		return setExceptAll, nil
	case SetTreeExceptDistinct:
		return setExceptDistinct, nil
	default:
		return 0, fmt.Errorf(
			"query: set-expression operation %d cannot be lowered: %w",
			op, ErrSetTreePlan,
		)
	}
}

func (op SetTreeOperation) precedence() uint8 {
	if op == SetTreeIntersectAll || op == SetTreeIntersectDistinct {
		return 2
	}
	return 1
}

// SetTreeNodeKind distinguishes relation leaves from binary operators.
type SetTreeNodeKind uint8

const (
	SetTreeLeafNode SetTreeNodeKind = iota
	SetTreeBinaryNode
)

// SetTreeNode is one topologically ordered physical expression node. A leaf
// names a lowering-owned source and declares its ordinal width. A binary node
// refers to two earlier nodes and propagates their common width.
type SetTreeNode struct {
	Kind      SetTreeNodeKind
	Source    int
	Columns   int
	Left      int
	Right     int
	Operation SetTreeOperation
}

// NewSetTreeLeaf constructs one leaf node.
func NewSetTreeLeaf(source, columns int) SetTreeNode {
	return SetTreeNode{Kind: SetTreeLeafNode, Source: source, Columns: columns}
}

// NewSetTreeBinary constructs one binary node over earlier topological nodes.
func NewSetTreeBinary(operation SetTreeOperation, left, right int) SetTreeNode {
	return SetTreeNode{
		Kind: SetTreeBinaryNode, Operation: operation, Left: left, Right: right,
	}
}

// SetTreePlan is a lowering-supplied parenthesized tree in topological order.
// Every child must precede its parent, Root must be the final node, and every
// earlier node must have exactly one parent. Strict depth-first postorder is
// accepted but is not required: independent subtrees may be interleaved before
// their parents. The single-parent rule prevents DAG aliasing and makes
// immediate intermediate release safe.
type SetTreePlan struct {
	Nodes []SetTreeNode
	Root  int
}

// SetTreeSource is a synchronous, stable, read-only leaf relation. The source
// may be reused as soon as its Leaf callback returns because Run immediately
// materializes an owned ordinal spool.
type SetTreeSource interface {
	Rows() int
	Columns() int
	Cell(row, column int) Cell
}

// SetTreeProgram resolves lowering-owned leaf identifiers. The cancellation
// flag is the same cooperative signal used by the tree and binary kernels.
type SetTreeProgram interface {
	Leaf(source int, cancel *CancelFlag) (SetTreeSource, error)
}

// setTreeFrameProgram is the prepared-statement boundary. Unlike SetTreeProgram,
// it materializes each leaf directly into the executor's destination spool so
// a child SQL Result is copied once, released immediately, and charged to the
// caller's existing statement frame. consumeSetTreeResult runs while the root
// spool is still live; runInFrame releases it before returning.
type setTreeFrameProgram interface {
	materializeSetTreeLeaf(
		source, columns int,
		dst *relationSpool,
		frame *statementFrame,
		cancel *CancelFlag,
	) (rows int, charge int64, err error)
	consumeSetTreeResult(result SetTreeResult, cancel *CancelFlag) error
}

// SetTreeOptions are total physical limits for one execution. Zero selects a
// finite default and minus one disables one limit. Values below minus one are
// invalid, and at least one limit must remain finite.
type SetTreeOptions struct {
	MaxRows  int64
	MaxBytes int64
	MaxDepth int
	MaxNodes int
	Cancel   *CancelFlag
}

type setTreeOptions struct {
	maxRows  int64
	maxBytes int64
	maxDepth int
	maxNodes int
	cancel   *CancelFlag
}

func normalizeSetTreeOptions(options SetTreeOptions) (setTreeOptions, error) {
	rows := options.MaxRows
	if rows == 0 {
		rows = DefaultSetTreeRows
	} else if rows < -1 {
		return setTreeOptions{}, fmt.Errorf(
			"query: set-expression MaxRows must be -1, zero, or positive, got %d: %w",
			rows, ErrSetTreeConfig,
		)
	}
	bytes := options.MaxBytes
	if bytes == 0 {
		bytes = DefaultSetTreeBytes
	} else if bytes < -1 {
		return setTreeOptions{}, fmt.Errorf(
			"query: set-expression MaxBytes must be -1, zero, or positive, got %d: %w",
			bytes, ErrSetTreeConfig,
		)
	}
	depth := options.MaxDepth
	if depth == 0 {
		depth = DefaultSetTreeDepth
	} else if depth < -1 {
		return setTreeOptions{}, fmt.Errorf(
			"query: set-expression MaxDepth must be -1, zero, or positive, got %d: %w",
			depth, ErrSetTreeConfig,
		)
	}
	nodes := options.MaxNodes
	if nodes == 0 {
		nodes = DefaultSetTreeNodes
	} else if nodes < -1 {
		return setTreeOptions{}, fmt.Errorf(
			"query: set-expression MaxNodes must be -1, zero, or positive, got %d: %w",
			nodes, ErrSetTreeConfig,
		)
	}
	if rows < 0 && bytes < 0 && depth < 0 && nodes < 0 {
		return setTreeOptions{}, fmt.Errorf(
			"query: set-expression execution must retain a finite limit: %w",
			ErrSetTreeConfig,
		)
	}
	return setTreeOptions{
		maxRows: rows, maxBytes: bytes, maxDepth: depth, maxNodes: nodes,
		cancel: options.Cancel,
	}, nil
}

// SetTreeArityError identifies the node whose positional widths disagree.
type SetTreeArityError struct {
	Node  int
	Left  int
	Right int
}

func (e *SetTreeArityError) Error() string {
	return fmt.Sprintf(
		"query: set-expression node %d has ordinal widths %d and %d: %v",
		e.Node, e.Left, e.Right, ErrSetTreeArity,
	)
}

func (e *SetTreeArityError) Unwrap() error { return ErrSetTreeArity }

// SetTreeRowBudgetError reports cumulative rows through the rejecting node.
type SetTreeRowBudgetError struct {
	Node  int
	Rows  int64
	Limit int64
}

func (e *SetTreeRowBudgetError) Error() string {
	return fmt.Sprintf(
		"query: set-expression needs %d total rows through node %d, exceeding %d: %v",
		e.Rows, e.Node, e.Limit, ErrSetTreeRows,
	)
}

func (e *SetTreeRowBudgetError) Unwrap() error { return ErrSetTreeRows }

// SetTreeByteBudgetError reports the peak resource reservation that failed.
type SetTreeByteBudgetError struct {
	Resource string
	Bytes    int64
	Limit    int64
	cause    error
}

func (e *SetTreeByteBudgetError) Error() string {
	return fmt.Sprintf(
		"query: set-expression %s needs %d bytes, exceeding %d: %v",
		e.Resource, e.Bytes, e.Limit, ErrSetTreeBytes,
	)
}

func (e *SetTreeByteBudgetError) Unwrap() []error {
	return []error{ErrSetTreeBytes, e.cause}
}

// SetTreeDepthError reports the first node exceeding the configured depth.
type SetTreeDepthError struct {
	Node  int
	Depth int
	Limit int
}

func (e *SetTreeDepthError) Error() string {
	return fmt.Sprintf(
		"query: set-expression node %d reaches depth %d, exceeding %d: %v",
		e.Node, e.Depth, e.Limit, ErrSetTreeDepth,
	)
}

func (e *SetTreeDepthError) Unwrap() error { return ErrSetTreeDepth }

// SetTreeNodeBudgetError reports the complete supplied node count.
type SetTreeNodeBudgetError struct {
	Nodes int
	Limit int
}

func (e *SetTreeNodeBudgetError) Error() string {
	return fmt.Sprintf(
		"query: set-expression has %d nodes, exceeding %d: %v",
		e.Nodes, e.Limit, ErrSetTreeNodes,
	)
}

func (e *SetTreeNodeBudgetError) Unwrap() error { return ErrSetTreeNodes }

func setTreeControlRetainedBytes(nodes, slots int) int64 {
	if nodes < 0 || slots < 0 {
		return math.MaxInt64
	}
	perNode := int64(3*unsafe.Sizeof(int(0)) + unsafe.Sizeof(uint8(0)))
	perSlot := int64(unsafe.Sizeof(setTreeSlot{}) + unsafe.Sizeof(int(0)))
	return saturatedBytes(
		saturatedProduct(int64(nodes), perNode),
		saturatedProduct(int64(slots), perSlot),
	)
}

func (e *SetTreeExecutor) observeBytes(bytes int64) {
	if bytes > e.peakBytes {
		e.peakBytes = bytes
	}
}

// PeakBytes returns the exact maximum logical bytes simultaneously admitted by
// the most recent successful Run. It includes tree-control vectors, live
// leaf/root spools, and the existing binary kernel's admitted output and
// workspace. Failed runs clear the value with every other unpublished result.
func (e *SetTreeExecutor) PeakBytes() int64 {
	if e == nil {
		return 0
	}
	return e.peakBytes
}

// Release drops all retained tree, leaf, and binary-node high-water storage.
// It must not race Run.
func (e *SetTreeExecutor) Release() {
	if e == nil {
		return
	}
	e.resetRun(&e.frame)
	for slot := range e.slots {
		e.slots[slot].release()
	}
	e.slots = nil
	e.free = nil
	e.nodeSlots = nil
	e.arities = nil
	e.depths = nil
	e.parents = nil
	e.options = setTreeOptions{}
	e.frame = statementFrame{}
	e.peakBytes = 0
}

// SetTreeResult is the root ordinal relation. It borrows executor-owned storage
// until the next Run or Release.
type SetTreeResult struct{ relation *relationSpool }

// Rows returns root cardinality.
func (r SetTreeResult) Rows() int {
	if r.relation == nil {
		return 0
	}
	return r.relation.rows
}

// Columns returns root ordinal width.
func (r SetTreeResult) Columns() int {
	if r.relation == nil {
		return 0
	}
	return len(r.relation.columns)
}

// Cell returns a root cell or SQL NULL for an invalid ordinal.
func (r SetTreeResult) Cell(row, column int) Cell {
	if r.relation == nil || row < 0 || row >= r.relation.rows ||
		column < 0 || column >= len(r.relation.columns) {
		return nullCell()
	}
	return cellFromScalar(r.relation.scalarAt(column, row))
}

// Missing reports whether an output NULL retains the missing-path marker.
func (r SetTreeResult) Missing(row, column int) bool {
	if r.relation == nil || row < 0 || row >= r.relation.rows ||
		column < 0 || column >= len(r.relation.columns) {
		return false
	}
	return r.relation.isMissingAt(column, row)
}

var _ SetTreeSource = SetTreeResult{}
