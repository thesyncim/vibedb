package query

import (
	"errors"
	"fmt"
	"math"
	"sync/atomic"
)

type setTreeSlotKind uint8

const (
	setTreeSlotLeaf setTreeSlotKind = iota
	setTreeSlotBinary
)

type setTreeSlot struct {
	leaf   relationSpool
	binary setExecutor
	charge int64
	kind   setTreeSlotKind
	active bool
}

func (s *setTreeSlot) relation() *relationSpool {
	if s == nil {
		return nil
	}
	if s.kind == setTreeSlotBinary {
		return s.binary.relation()
	}
	return &s.leaf
}

func (s *setTreeSlot) resetLogical() {
	if s == nil {
		return
	}
	if s.kind == setTreeSlotBinary {
		s.binary.result.reset()
		s.binary.workspace.reset()
	} else {
		s.leaf.reset()
	}
	s.charge = 0
	s.active = false
}

func (s *setTreeSlot) release() {
	if s == nil {
		return
	}
	s.leaf.release()
	s.binary.release()
	*s = setTreeSlot{}
}

// SetTreeExecutor evaluates validated topologically ordered plans with a
// liveness-reused slot pool. Its zero value is ready. One executor is
// single-owner; independent executors share no mutable statement state and may
// run concurrently.
type SetTreeExecutor struct {
	running atomic.Bool

	options setTreeOptions
	frame   statementFrame
	slots   []setTreeSlot
	free    []int

	nodeSlots []int
	arities   []int
	depths    []int
	parents   []uint8

	totalRows    int64
	controlBytes int64
	peakBytes    int64
	rootSlot     int
}

// Run evaluates plan and returns an owned stable-order result. The result is
// valid until the next Run or Release on e.
func (e *SetTreeExecutor) Run(
	plan SetTreePlan,
	program SetTreeProgram,
	options SetTreeOptions,
) (result SetTreeResult, err error) {
	if e == nil {
		return SetTreeResult{}, fmt.Errorf("query: nil set-expression executor: %w", ErrSetTreeConfig)
	}
	if !e.running.CompareAndSwap(false, true) {
		return SetTreeResult{}, ErrSetTreeInUse
	}
	defer e.running.Store(false)

	e.resetRun(&e.frame)
	if program == nil {
		return SetTreeResult{}, ErrSetTreeProgram
	}
	e.options, err = normalizeSetTreeOptions(options)
	if err != nil {
		return SetTreeResult{}, err
	}
	if err = e.frame.begin(ExecOptions{IntermediateBytes: e.options.maxBytes}); err != nil {
		return SetTreeResult{}, err
	}
	return e.runPlan(plan, program, nil, &e.frame)
}

// runInFrame executes and consumes one tree inside an existing statement-wide
// intermediate account. The program's consumer must detach the root because
// every tree-owned spool is released before this method returns.
func (e *SetTreeExecutor) runInFrame(
	plan SetTreePlan,
	program setTreeFrameProgram,
	options SetTreeOptions,
	frame *statementFrame,
) (err error) {
	if e == nil {
		return fmt.Errorf("query: nil set-expression executor: %w", ErrSetTreeConfig)
	}
	if frame == nil {
		return fmt.Errorf("query: nil set-expression statement frame: %w", ErrSetTreeConfig)
	}
	if program == nil {
		return ErrSetTreeProgram
	}
	if !e.running.CompareAndSwap(false, true) {
		return ErrSetTreeInUse
	}
	defer e.running.Store(false)

	// runInFrame always consumes and releases its own result. Any retained
	// standalone Run result therefore belongs to the executor-owned frame.
	e.resetRun(&e.frame)
	e.options, err = normalizeSetTreeOptions(options)
	if err != nil {
		return err
	}
	result, err := e.runPlan(plan, nil, program, frame)
	if err != nil {
		return err
	}
	defer e.resetRun(frame)
	return program.consumeSetTreeResult(result, e.options.cancel)
}

func (e *SetTreeExecutor) runPlan(
	plan SetTreePlan,
	program SetTreeProgram,
	frameProgram setTreeFrameProgram,
	frame *statementFrame,
) (result SetTreeResult, err error) {
	maxSlots, err := e.preflightPlan(plan)
	if err != nil {
		return SetTreeResult{}, err
	}
	e.controlBytes = setTreeControlRetainedBytes(len(plan.Nodes), maxSlots)
	if e.controlBytes == math.MaxInt64 {
		return SetTreeResult{}, ErrSetTreeSize
	}
	if err = frame.intermediate.reserve(
		"set-expression control", e.controlBytes,
	); err != nil {
		e.controlBytes = 0
		return SetTreeResult{}, e.translateError(err)
	}
	e.observeBytes(frame.intermediate.used)
	defer func() {
		if err != nil {
			err = e.translateError(err)
			e.abortRun(frame)
			result = SetTreeResult{}
		}
	}()
	if err = e.preparePlanStorage(len(plan.Nodes), maxSlots); err != nil {
		return SetTreeResult{}, err
	}
	if err = e.validatePlan(plan); err != nil {
		return SetTreeResult{}, err
	}

	for nodeIndex, node := range plan.Nodes {
		if err = e.options.cancel.err(); err != nil {
			return SetTreeResult{}, err
		}
		if node.Kind == SetTreeLeafNode {
			if frameProgram != nil {
				err = e.executeFrameLeaf(nodeIndex, node, frameProgram, frame)
			} else {
				err = e.executeLeaf(nodeIndex, node, program, frame)
			}
			if err != nil {
				return SetTreeResult{}, err
			}
			continue
		}
		if err = e.executeBinary(nodeIndex, node, frame); err != nil {
			return SetTreeResult{}, err
		}
	}
	if err = e.options.cancel.err(); err != nil {
		return SetTreeResult{}, err
	}
	e.rootSlot = e.nodeSlots[plan.Root]
	root := e.slots[e.rootSlot].relation()
	frame.intermediate.release(e.controlBytes)
	e.controlBytes = 0
	return SetTreeResult{relation: root}, nil
}

func (e *SetTreeExecutor) preflightPlan(plan SetTreePlan) (int, error) {
	nodes := len(plan.Nodes)
	if nodes == 0 || plan.Root != nodes-1 {
		return 0, fmt.Errorf(
			"query: set-expression root %d does not name final node %d: %w",
			plan.Root, nodes-1, ErrSetTreePlan,
		)
	}
	if e.options.maxNodes >= 0 && nodes > e.options.maxNodes {
		return 0, &SetTreeNodeBudgetError{Nodes: nodes, Limit: e.options.maxNodes}
	}
	stack, maxSlots := 0, 0
	for index, node := range plan.Nodes {
		switch node.Kind {
		case SetTreeLeafNode:
			stack++
			maxSlots = max(maxSlots, stack)
		case SetTreeBinaryNode:
			if !node.Operation.valid() || node.Left < 0 || node.Right < 0 ||
				node.Left >= index || node.Right >= index || node.Left == node.Right || stack < 2 {
				return 0, fmt.Errorf(
					"query: malformed binary set-expression node %d: %w", index, ErrSetTreePlan,
				)
			}
			// The output slot is acquired before two child slots are released.
			maxSlots = max(maxSlots, stack+1)
			stack--
		default:
			return 0, fmt.Errorf(
				"query: set-expression node %d has kind %d: %w",
				index, node.Kind, ErrSetTreePlan,
			)
		}
	}
	if stack != 1 {
		return 0, fmt.Errorf(
			"query: set-expression topological plan leaves %d live values: %w",
			stack, ErrSetTreePlan,
		)
	}
	return maxSlots, nil
}

func (e *SetTreeExecutor) preparePlanStorage(nodes, slots int) error {
	var err error
	e.nodeSlots, err = reserveSetTreeSlice(e.nodeSlots, nodes)
	if err != nil {
		return err
	}
	e.arities, err = reserveSetTreeSlice(e.arities, nodes)
	if err != nil {
		return err
	}
	e.depths, err = reserveSetTreeSlice(e.depths, nodes)
	if err != nil {
		return err
	}
	e.parents, err = reserveSetTreeSlice(e.parents, nodes)
	if err != nil {
		return err
	}
	clear(e.parents)
	if len(e.slots) < slots {
		e.slots, err = reserveSetTreeSlots(e.slots, slots)
		if err != nil {
			return err
		}
	}
	e.free, err = reserveSetTreeSlice(e.free[:0], slots)
	if err != nil {
		return err
	}
	e.free = e.free[:0]
	for slot := slots - 1; slot >= 0; slot-- {
		e.slots[slot].resetLogical()
		e.free = append(e.free, slot)
	}
	return nil
}

func reserveSetTreeSlots(slots []setTreeSlot, need int) ([]setTreeSlot, error) {
	if need < 0 {
		return slots, ErrSetTreeSize
	}
	var err error
	slots, err = reserveRecursiveSlice(slots, need)
	if err != nil {
		return slots, ErrSetTreeSize
	}
	if len(slots) < need {
		slots = slots[:need]
	}
	return slots, nil
}

func reserveSetTreeSlice[T any](slice []T, need int) ([]T, error) {
	if need < 0 {
		return slice, ErrSetTreeSize
	}
	var err error
	slice, err = reserveRecursiveSlice(slice[:0], need)
	if err != nil {
		return slice, ErrSetTreeSize
	}
	return slice[:need], nil
}

func (e *SetTreeExecutor) validatePlan(plan SetTreePlan) error {
	for index, node := range plan.Nodes {
		switch node.Kind {
		case SetTreeLeafNode:
			if node.Source < 0 || node.Columns < 0 {
				return fmt.Errorf(
					"query: set-expression leaf %d has source/columns %d/%d: %w",
					index, node.Source, node.Columns, ErrSetTreePlan,
				)
			}
			e.arities[index] = node.Columns
			e.depths[index] = 1
		case SetTreeBinaryNode:
			if e.parents[node.Left] == math.MaxUint8 || e.parents[node.Right] == math.MaxUint8 {
				return ErrSetTreeSize
			}
			e.parents[node.Left]++
			e.parents[node.Right]++
			leftColumns, rightColumns := e.arities[node.Left], e.arities[node.Right]
			if leftColumns != rightColumns {
				return &SetTreeArityError{
					Node: index, Left: leftColumns, Right: rightColumns,
				}
			}
			e.arities[index] = leftColumns
			e.depths[index] = max(e.depths[node.Left], e.depths[node.Right]) + 1
		default:
			return ErrSetTreePlan
		}
		if e.options.maxDepth >= 0 && e.depths[index] > e.options.maxDepth {
			return &SetTreeDepthError{
				Node: index, Depth: e.depths[index], Limit: e.options.maxDepth,
			}
		}
	}
	for node := range plan.Nodes {
		want := uint8(1)
		if node == plan.Root {
			want = 0
		}
		if e.parents[node] != want {
			return fmt.Errorf(
				"query: set-expression node %d has %d parents, want %d: %w",
				node, e.parents[node], want, ErrSetTreePlan,
			)
		}
	}
	return nil
}

func (e *SetTreeExecutor) executeLeaf(
	nodeIndex int,
	node SetTreeNode,
	program SetTreeProgram,
	frame *statementFrame,
) error {
	source, err := program.Leaf(node.Source, e.options.cancel)
	if err != nil {
		return err
	}
	if source == nil {
		return fmt.Errorf(
			"query: set-expression leaf %d source %d is nil: %w",
			nodeIndex, node.Source, ErrSetTreeSource,
		)
	}
	rows, columns := source.Rows(), source.Columns()
	if rows < 0 || columns < 0 {
		return fmt.Errorf(
			"query: set-expression leaf %d has shape %dx%d: %w",
			nodeIndex, rows, columns, ErrSetTreeSource,
		)
	}
	if columns != node.Columns {
		return &SetTreeArityError{Node: nodeIndex, Left: node.Columns, Right: columns}
	}
	if err := e.admitRows(nodeIndex, rows); err != nil {
		return err
	}
	slot, err := e.acquireSlot()
	if err != nil {
		return err
	}
	charge, err := e.slots[slot].leaf.materializeSetTreeLeaf(source, rows, columns, frame,
		e.options.cancel, "set-expression leaf",
	)
	if err != nil {
		return err
	}
	e.slots[slot].kind = setTreeSlotLeaf
	e.slots[slot].charge = charge
	e.slots[slot].active = true
	e.nodeSlots[nodeIndex] = slot
	e.totalRows += int64(rows)
	e.observeBytes(frame.intermediate.used)
	return nil
}

func (e *SetTreeExecutor) executeFrameLeaf(
	nodeIndex int,
	node SetTreeNode,
	program setTreeFrameProgram,
	frame *statementFrame,
) error {
	slot, err := e.acquireSlot()
	if err != nil {
		return err
	}
	rows, charge, err := program.materializeSetTreeLeaf(
		node.Source, node.Columns, &e.slots[slot].leaf, frame, e.options.cancel,
	)
	if err != nil {
		if charge > 0 {
			frame.intermediate.release(charge)
		}
		e.slots[slot].leaf.reset()
		return err
	}
	wantCharge := relationSpoolRetainedBytes(
		rows, len(e.slots[slot].leaf.columns),
		int64(e.slots[slot].leaf.dataBytes()),
	)
	consistent := false
	if rows >= 0 && e.slots[slot].leaf.rows == rows &&
		len(e.slots[slot].leaf.columns) == node.Columns &&
		e.slots[slot].leaf.dataBytes() == e.slots[slot].leaf.plannedData {
		consistent = true
		for column := range e.slots[slot].leaf.columns {
			if len(e.slots[slot].leaf.columns[column].cells) != rows {
				consistent = false
				break
			}
		}
	}
	if !consistent || charge != wantCharge {
		frame.intermediate.release(charge)
		e.slots[slot].leaf.reset()
		return fmt.Errorf(
			"query: set-expression prepared leaf %d returned an inconsistent spool: %w",
			node.Source, ErrSetTreeSource,
		)
	}
	if err := e.admitRows(nodeIndex, rows); err != nil {
		frame.intermediate.release(charge)
		e.slots[slot].leaf.reset()
		return err
	}
	e.slots[slot].kind = setTreeSlotLeaf
	e.slots[slot].charge = charge
	e.slots[slot].active = true
	e.nodeSlots[nodeIndex] = slot
	e.totalRows += int64(rows)
	e.observeBytes(frame.intermediate.used)
	return nil
}

func (e *SetTreeExecutor) executeBinary(
	nodeIndex int,
	node SetTreeNode,
	frame *statementFrame,
) error {
	leftSlot, rightSlot := e.nodeSlots[node.Left], e.nodeSlots[node.Right]
	if leftSlot == rightSlot || leftSlot < 0 || rightSlot < 0 ||
		leftSlot >= len(e.slots) || rightSlot >= len(e.slots) ||
		!e.slots[leftSlot].active || !e.slots[rightSlot].active {
		return ErrSetTreePlan
	}
	outputSlot, err := e.acquireSlot()
	if err != nil {
		return err
	}
	left := e.slots[leftSlot].relation()
	right := e.slots[rightSlot].relation()
	operation, err := node.Operation.binary()
	if err != nil {
		return err
	}
	usedBefore := frame.intermediate.used
	charge, err := e.slots[outputSlot].binary.execute(
		operation, left, right, frame, e.options.cancel,
	)
	if err != nil {
		return err
	}
	e.observeBytes(saturatedBytes(
		usedBefore, e.slots[outputSlot].binary.lastTotalCharge,
	))
	e.slots[outputSlot].kind = setTreeSlotBinary
	e.slots[outputSlot].charge = charge
	e.slots[outputSlot].active = true
	rows := e.slots[outputSlot].binary.result.rows
	if err := e.admitRows(nodeIndex, rows); err != nil {
		return err
	}
	e.totalRows += int64(rows)
	e.nodeSlots[nodeIndex] = outputSlot
	e.releaseSlot(leftSlot, frame)
	e.releaseSlot(rightSlot, frame)
	return nil
}

func (e *SetTreeExecutor) admitRows(node, rows int) error {
	if rows < 0 || e.totalRows > math.MaxInt64-int64(rows) {
		return ErrSetTreeSize
	}
	required := e.totalRows + int64(rows)
	if e.options.maxRows >= 0 && required > e.options.maxRows {
		return &SetTreeRowBudgetError{
			Node: node, Rows: required, Limit: e.options.maxRows,
		}
	}
	return nil
}

func (dst *relationSpool) materializeSetTreeLeaf(
	source SetTreeSource,
	rows, columns int,
	frame *statementFrame,
	cancel *CancelFlag,
	resource string,
) (charge int64, err error) {
	dst.reset()
	payload := int64(0)
	for row := 0; row < rows; row++ {
		if err := cancel.checkpoint(row); err != nil {
			return 0, err
		}
		for column := 0; column < columns; column++ {
			cell := source.Cell(row, column)
			if cell.kind < TypeNull || cell.kind > TypeJSON {
				return 0, fmt.Errorf(
					"query: set-expression leaf cell %d/%d has type %d: %w",
					row, column, cell.kind, ErrSetTreeSource,
				)
			}
			bytes, err := relationCellOwnedBytesCancelable(cell, cancel)
			if err != nil {
				return 0, err
			}
			payload = saturatedBytes(payload, int64(bytes))
			if payload == math.MaxInt64 {
				return 0, ErrSetTreeSize
			}
		}
	}
	charge = relationSpoolRetainedBytes(rows, columns, payload)
	if charge == math.MaxInt64 {
		return 0, ErrSetTreeSize
	}
	if err := frame.intermediate.reserve(resource, charge); err != nil {
		return 0, err
	}
	reserved := true
	defer func() {
		if err != nil {
			dst.reset()
		}
		if reserved {
			frame.intermediate.release(charge)
		}
	}()
	if err = dst.begin(rows, columns, payload); err != nil {
		return 0, err
	}
	for row := 0; row < rows; row++ {
		if err = cancel.checkpoint(row); err != nil {
			return 0, err
		}
		for column := 0; column < columns; column++ {
			owned, ownErr := dst.ownCell(source.Cell(row, column), cancel)
			if ownErr != nil {
				return 0, ownErr
			}
			dst.columns[column].cells[row] = owned
		}
	}
	if dst.dataBytes() != dst.plannedData {
		return 0, fmt.Errorf(
			"query: set-expression leaf changed during materialization: %w",
			ErrSetTreeSource,
		)
	}
	if err = cancel.err(); err != nil {
		return 0, err
	}
	reserved = false
	return charge, nil
}

func (e *SetTreeExecutor) acquireSlot() (int, error) {
	if len(e.free) == 0 {
		return 0, ErrSetTreeSize
	}
	last := len(e.free) - 1
	slot := e.free[last]
	e.free = e.free[:last]
	e.slots[slot].resetLogical()
	return slot, nil
}

func (e *SetTreeExecutor) releaseSlot(slot int, frame *statementFrame) {
	if slot < 0 || slot >= len(e.slots) || !e.slots[slot].active {
		return
	}
	frame.intermediate.release(e.slots[slot].charge)
	e.slots[slot].resetLogical()
	e.free = append(e.free, slot)
}

func (e *SetTreeExecutor) resetRun(frame *statementFrame) {
	for slot := range e.slots {
		if e.slots[slot].active {
			frame.intermediate.release(e.slots[slot].charge)
		}
		e.slots[slot].resetLogical()
	}
	if e.controlBytes != 0 {
		frame.intermediate.release(e.controlBytes)
	}
	e.free = e.free[:0]
	e.totalRows = 0
	e.controlBytes = 0
	e.peakBytes = 0
	e.rootSlot = -1
}

func (e *SetTreeExecutor) abortRun(frame *statementFrame) {
	for slot := range e.slots {
		if e.slots[slot].active {
			frame.intermediate.release(e.slots[slot].charge)
		}
		e.slots[slot].resetLogical()
	}
	if e.controlBytes != 0 {
		frame.intermediate.release(e.controlBytes)
	}
	e.controlBytes = 0
	e.totalRows = 0
	e.peakBytes = 0
	e.rootSlot = -1
}

func (e *SetTreeExecutor) translateError(err error) error {
	if err == nil {
		return nil
	}
	var budget *IntermediateBudgetError
	if errors.As(err, &budget) {
		return &SetTreeByteBudgetError{
			Resource: budget.Resource,
			Bytes:    budget.Bytes,
			Limit:    budget.Limit,
			cause:    err,
		}
	}
	if errors.Is(err, errSetSize) || errors.Is(err, errRelationSpoolSizing) {
		return errors.Join(ErrSetTreeSize, err)
	}
	return err
}
