package query

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/thesyncim/vibedb-ext/qcell"
	"github.com/thesyncim/vibedb-ext/setkernel"
)

const (
	DefaultSetTreeRows  = setkernel.DefaultSetTreeRows
	DefaultSetTreeBytes = setkernel.DefaultSetTreeBytes
	DefaultSetTreeDepth = setkernel.DefaultSetTreeDepth
	DefaultSetTreeNodes = setkernel.DefaultSetTreeNodes
)

var (
	ErrSetTreeConfig  = setkernel.ErrSetTreeConfig
	ErrSetTreePlan    = setkernel.ErrSetTreePlan
	ErrSetTreeProgram = setkernel.ErrSetTreeProgram
	ErrSetTreeSource  = setkernel.ErrSetTreeSource
	ErrSetTreeInUse   = setkernel.ErrSetTreeInUse
	ErrSetTreeArity   = setkernel.ErrSetTreeArity
	ErrSetTreeRows    = setkernel.ErrSetTreeRows
	ErrSetTreeBytes   = setkernel.ErrSetTreeBytes
	ErrSetTreeDepth   = setkernel.ErrSetTreeDepth
	ErrSetTreeNodes   = setkernel.ErrSetTreeNodes
	ErrSetTreeSize    = setkernel.ErrSetTreeSize
)

type SetTreeOperation = setkernel.SetTreeOperation

const (
	SetTreeUnionAll          = setkernel.SetTreeUnionAll
	SetTreeUnionDistinct     = setkernel.SetTreeUnionDistinct
	SetTreeIntersectAll      = setkernel.SetTreeIntersectAll
	SetTreeIntersectDistinct = setkernel.SetTreeIntersectDistinct
	SetTreeExceptAll         = setkernel.SetTreeExceptAll
	SetTreeExceptDistinct    = setkernel.SetTreeExceptDistinct
)

type SetTreeNodeKind = setkernel.SetTreeNodeKind

const (
	SetTreeLeafNode   = setkernel.SetTreeLeafNode
	SetTreeBinaryNode = setkernel.SetTreeBinaryNode
)

type (
	SetTreeNode            = setkernel.SetTreeNode
	SetTreePlan            = setkernel.SetTreePlan
	SetTreeArityError      = setkernel.SetTreeArityError
	SetTreeRowBudgetError  = setkernel.SetTreeRowBudgetError
	SetTreeByteBudgetError = setkernel.SetTreeByteBudgetError
	SetTreeDepthError      = setkernel.SetTreeDepthError
	SetTreeNodeBudgetError = setkernel.SetTreeNodeBudgetError
)

func NewSetTreeLeaf(source, columns int) SetTreeNode {
	return setkernel.NewSetTreeLeaf(source, columns)
}

func NewSetTreeBinary(operation SetTreeOperation, left, right int) SetTreeNode {
	return setkernel.NewSetTreeBinary(operation, left, right)
}

// SetTreeSource is a synchronous, stable, read-only leaf relation.
type SetTreeSource interface {
	Rows() int
	Columns() int
	Cell(row, column int) Cell
}

// SetTreeProgram resolves lowering-owned leaf identifiers.
type SetTreeProgram interface {
	Leaf(source int, cancel *CancelFlag) (SetTreeSource, error)
}

type setTreeFrameProgram interface {
	materializeSetTreeLeaf(
		source, columns int,
		dst *relationSpool,
		frame *statementFrame,
		cancel *CancelFlag,
	) (rows int, charge int64, err error)
	consumeSetTreeResult(result SetTreeResult, cancel *CancelFlag) error
}

// SetTreeOptions configures physical limits for one execution.
type SetTreeOptions struct {
	MaxRows  int64
	MaxBytes int64
	MaxDepth int
	MaxNodes int
	Cancel   *CancelFlag
}

// SetTreeResult is the root ordinal relation borrowing executor-owned storage.
type SetTreeResult struct {
	inner    setkernel.SetTreeResult
	relation *relationSpool
}

func (r SetTreeResult) Rows() int              { return r.inner.Rows() }
func (r SetTreeResult) Columns() int           { return r.inner.Columns() }
func (r SetTreeResult) Cell(row, col int) Cell { return fromQCell(r.inner.Cell(row, col)) }
func (r SetTreeResult) Missing(row, col int) bool {
	return r.inner.Missing(row, col)
}

var _ SetTreeSource = SetTreeResult{}

type setTreeSourceAdapter struct {
	src SetTreeSource
}

func (a *setTreeSourceAdapter) Rows() int    { return a.src.Rows() }
func (a *setTreeSourceAdapter) Columns() int { return a.src.Columns() }
func (a *setTreeSourceAdapter) Cell(row, column int) qcell.Cell {
	return toQCell(a.src.Cell(row, column))
}

type setTreeProgramAdapter struct {
	prog    SetTreeProgram
	qCancel *CancelFlag
	src     setTreeSourceAdapter
}

func (a *setTreeProgramAdapter) Leaf(source int, _ *qcell.CancelFlag) (setkernel.SetTreeSource, error) {
	if a.prog == nil {
		return nil, ErrSetTreeProgram
	}
	src, err := a.prog.Leaf(source, a.qCancel)
	if err != nil {
		return nil, err
	}
	if src == nil {
		return nil, nil
	}
	a.src.src = src
	return &a.src, nil
}

type setTreeSpoolSource struct {
	spool *relationSpool
}

func (s *setTreeSpoolSource) Rows() int    { return s.spool.rowCount() }
func (s *setTreeSpoolSource) Columns() int { return s.spool.columnCount() }
func (s *setTreeSpoolSource) Cell(row, column int) qcell.Cell {
	return toQCell(s.spool.cellAtOrNull(row, column))
}

type setTreeFrameAdapter struct {
	plan    SetTreePlan
	prog    setTreeFrameProgram
	frame   *statementFrame
	qCancel *CancelFlag
	spool   relationSpool
	charge  int64
	src     setTreeSpoolSource
	cols    map[int]int
}

func (a *setTreeFrameAdapter) Leaf(source int, _ *qcell.CancelFlag) (setkernel.SetTreeSource, error) {
	a.releaseCurrent()
	columns := a.cols[source]
	_, charge, err := a.prog.materializeSetTreeLeaf(source, columns, &a.spool, a.frame, a.qCancel)
	if err != nil {
		a.spool.reset()
		return nil, err
	}
	a.charge = charge
	a.src.spool = &a.spool
	return &a.src, nil
}

func (a *setTreeFrameAdapter) releaseCurrent() {
	if a.charge != 0 {
		a.frame.intermediate.release(a.charge)
		a.charge = 0
	}
	a.spool.reset()
}

// SetTreeExecutor evaluates SQL set-expression trees using
// github.com/thesyncim/vibedb-ext/setkernel.
type SetTreeExecutor struct {
	inner        setkernel.SetTreeExecutor
	active       atomic.Bool
	qCancel      qcell.CancelFlag
	progAdapter  setTreeProgramAdapter
	frameAdapter setTreeFrameAdapter
	resultSpool  relationSpool
	framePeak    int64
}

type setFrameByteBudgetError struct {
	inner error
	bytes int64
	limit int64
}

func (e *setFrameByteBudgetError) Error() string {
	return fmt.Sprintf("query: set-expression needs %d bytes, exceeding the statement intermediate limit of %d: %v", e.bytes, e.limit, e.inner)
}

func (e *setFrameByteBudgetError) Unwrap() []error {
	return []error{ErrIntermediateBudget, e.inner}
}

func mapSetTreeErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, qcell.ErrCanceled) {
		return ErrCanceled
	}
	return err
}

func (e *SetTreeExecutor) Run(
	plan SetTreePlan,
	program SetTreeProgram,
	options SetTreeOptions,
) (SetTreeResult, error) {
	if e == nil {
		return SetTreeResult{}, ErrSetTreeConfig
	}
	if !e.active.CompareAndSwap(false, true) {
		return SetTreeResult{}, ErrSetTreeInUse
	}
	defer e.active.Store(false)
	if err := options.Cancel.err(); err != nil {
		return SetTreeResult{}, err
	}
	var qc *qcell.CancelFlag
	if options.Cancel != nil {
		e.qCancel = qcell.CancelFlag{}
		if options.Cancel.Canceled() {
			e.qCancel.Cancel()
		}
		qc = &e.qCancel
	}
	var prog setkernel.SetTreeProgram
	if program != nil {
		e.progAdapter.prog = program
		e.progAdapter.qCancel = options.Cancel
		prog = &e.progAdapter
	}
	e.framePeak = 0
	res, err := e.inner.Run(plan, prog, setkernel.SetTreeOptions{
		MaxRows:  options.MaxRows,
		MaxBytes: options.MaxBytes,
		MaxDepth: options.MaxDepth,
		MaxNodes: options.MaxNodes,
		Cancel:   qc,
	})
	e.progAdapter.prog = nil
	e.progAdapter.qCancel = nil
	e.progAdapter.src.src = nil
	if err != nil {
		return SetTreeResult{}, mapSetTreeErr(err)
	}
	return SetTreeResult{inner: res}, nil
}

func (e *SetTreeExecutor) runInFrame(
	plan SetTreePlan,
	program setTreeFrameProgram,
	options SetTreeOptions,
	frame *statementFrame,
) error {
	if e == nil {
		return ErrSetTreeConfig
	}
	if !e.active.CompareAndSwap(false, true) {
		return ErrSetTreeInUse
	}
	defer e.active.Store(false)
	if err := options.Cancel.err(); err != nil {
		return err
	}
	if frame == nil {
		return ErrSetTreeConfig
	}
	var qc *qcell.CancelFlag
	if options.Cancel != nil {
		e.qCancel = qcell.CancelFlag{}
		if options.Cancel.Canceled() {
			e.qCancel.Cancel()
		}
		qc = &e.qCancel
	}
	fa := &e.frameAdapter
	fa.plan = plan
	fa.prog = program
	fa.frame = frame
	fa.qCancel = options.Cancel
	if fa.cols == nil {
		fa.cols = make(map[int]int, len(plan.Nodes))
	} else {
		clear(fa.cols)
	}
	for _, n := range plan.Nodes {
		if n.Kind == SetTreeLeafNode {
			fa.cols[n.Source] = n.Columns
		}
	}
	priorUsed := frame.intermediate.used
	maxBytes := options.MaxBytes
	if rem := frame.intermediate.remaining(); rem >= 0 {
		if maxBytes < 0 || rem < maxBytes {
			maxBytes = rem
		}
	}
	e.framePeak = 0
	res, err := e.inner.Run(plan, fa, setkernel.SetTreeOptions{
		MaxRows:  options.MaxRows,
		MaxBytes: maxBytes,
		MaxDepth: options.MaxDepth,
		MaxNodes: options.MaxNodes,
		Cancel:   qc,
	})
	fa.releaseCurrent()
	fa.prog = nil
	fa.frame = nil
	fa.qCancel = nil
	fa.src.spool = nil
	if err != nil {
		err = mapSetTreeErr(err)
		var bErr *SetTreeByteBudgetError
		if errors.As(err, &bErr) && frame.intermediate.limit >= 0 {
			return &setFrameByteBudgetError{
				inner: err,
				bytes: saturatedBytes(priorUsed, bErr.Bytes),
				limit: frame.intermediate.limit,
			}
		}
		return err
	}
	rows := res.Rows()
	cols := res.Columns()
	var payload int64
	for c := range cols {
		for r := range rows {
			if err := options.Cancel.checkpoint(r); err != nil {
				return err
			}
			payload += int64(resultCellPayloadBytes(fromQCell(res.Cell(r, c))))
		}
	}
	charge := relationSpoolRetainedBytes(rows, cols, payload)
	e.framePeak = saturatedBytes(priorUsed, max(e.inner.PeakBytes(), charge))
	if charge > 0 {
		if err := frame.intermediate.reserve("set-expression result", charge); err != nil {
			return err
		}
		defer frame.intermediate.release(charge)
	}
	if err := e.resultSpool.begin(rows, cols, payload); err != nil {
		e.resultSpool.reset()
		return err
	}
	defer e.resultSpool.reset()
	for c := range cols {
		for r := range rows {
			sc, ownErr := e.resultSpool.ownCell(fromQCell(res.Cell(r, c)), options.Cancel)
			if ownErr != nil {
				return ownErr
			}
			e.resultSpool.columns[c].cells[r] = sc
		}
	}
	return program.consumeSetTreeResult(SetTreeResult{inner: res, relation: &e.resultSpool}, options.Cancel)
}

func (e *SetTreeExecutor) PeakBytes() int64 {
	if e == nil {
		return 0
	}
	if e.framePeak != 0 {
		return e.framePeak
	}
	return e.inner.PeakBytes()
}

func (e *SetTreeExecutor) Release() {
	if e == nil {
		return
	}
	e.inner.Release()
	e.frameAdapter.spool.release()
	e.frameAdapter.cols = nil
	e.resultSpool.release()
	e.framePeak = 0
	e.progAdapter = setTreeProgramAdapter{}
	e.frameAdapter = setTreeFrameAdapter{}
}

func validateSetTreePlan(plan SetTreePlan) error {
	n := len(plan.Nodes)
	if n == 0 || plan.Root != n-1 {
		return fmt.Errorf("query: invalid set-expression root %d for %d nodes: %w", plan.Root, n, ErrSetTreePlan)
	}
	arities := make([]int, n)
	parents := make([]int, n)
	for i, node := range plan.Nodes {
		switch node.Kind {
		case SetTreeLeafNode:
			if node.Source < 0 || node.Columns <= 0 {
				return fmt.Errorf("query: invalid set-expression leaf %d: %w", i, ErrSetTreePlan)
			}
			arities[i] = node.Columns
		case SetTreeBinaryNode:
			if node.Operation > SetTreeExceptDistinct {
				return fmt.Errorf("query: set-expression operation %d cannot be lowered: %w", node.Operation, ErrSetTreePlan)
			}
			if node.Left < 0 || node.Left >= i || node.Right < 0 || node.Right >= i || node.Left == node.Right {
				return fmt.Errorf("query: invalid set-expression child edge at node %d: %w", i, ErrSetTreePlan)
			}
			parents[node.Left]++
			parents[node.Right]++
			if parents[node.Left] > 1 || parents[node.Right] > 1 {
				return fmt.Errorf("query: shared set-expression node at %d: %w", i, ErrSetTreePlan)
			}
			if arities[node.Left] != arities[node.Right] {
				return &SetTreeArityError{Node: i, Left: arities[node.Left], Right: arities[node.Right]}
			}
			arities[i] = arities[node.Left]
		default:
			return fmt.Errorf("query: unknown set-expression node kind %d at %d: %w", node.Kind, i, ErrSetTreePlan)
		}
	}
	for i := 0; i < n-1; i++ {
		if parents[i] != 1 {
			return fmt.Errorf("query: disconnected set-expression node %d: %w", i, ErrSetTreePlan)
		}
	}
	return nil
}

func setTreeOperationValid(op SetTreeOperation) bool { return op <= SetTreeExceptDistinct }

func setTreeOperationPrecedence(op SetTreeOperation) uint8 {
	if op == SetTreeIntersectAll || op == SetTreeIntersectDistinct {
		return 2
	}
	return 1
}
