package query

import (
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"unsafe"
)

// setOperation is the physical SQL set-operation mode. It is deliberately
// independent of the SQL AST: lowering only has to select one mode and pass two
// ordinal relation spools into setExecutor.execute.
type setOperation uint8

const (
	setUnionAll setOperation = iota
	setUnionDistinct
	setIntersectAll
	setIntersectDistinct
	setExceptAll
	setExceptDistinct
)

var (
	errSetArity = errors.New("query: set-operation arity mismatch")
	errSetInput = errors.New("query: malformed set-operation relation")
	errSetMode  = errors.New("query: invalid set-operation mode")
	errSetSize  = errors.New("query: set-operation size overflow")
	errSetAlias = errors.New("query: set-operation output aliases an input")
)

// setArityError reports the exact ordinal widths that failed compatibility.
// Names are intentionally absent: SQL set compatibility is positional.
type setArityError struct {
	Left  int
	Right int
}

func (e *setArityError) Error() string {
	return fmt.Sprintf(
		"query: set-operation inputs have %d and %d columns: %v",
		e.Left, e.Right, errSetArity,
	)
}

func (e *setArityError) Unwrap() error { return errSetArity }

func (op setOperation) valid() bool {
	return op <= setExceptDistinct
}

func (op setOperation) resource() string {
	switch op {
	case setUnionAll:
		return "UNION ALL result"
	case setUnionDistinct:
		return "UNION result"
	case setIntersectAll:
		return "INTERSECT ALL result"
	case setIntersectDistinct:
		return "INTERSECT result"
	case setExceptAll:
		return "EXCEPT ALL result"
	case setExceptDistinct:
		return "EXCEPT result"
	default:
		return "set-operation result"
	}
}

type setRowSide uint8

const (
	setRowLeft setRowSide = iota
	setRowRight
)

// setRowRef identifies one input row without retaining an interface or an
// allocation-bearing closure in the publication loop.
type setRowRef struct {
	row  int
	side setRowSide
}

// setHashEntry is one exact row-equivalence class. count is the right-side
// multiplicity for INTERSECT/EXCEPT; used records consumed multiplicity or the
// one DISTINCT emission. source+row identify the exact representative used to
// resolve hash collisions component by component.
type setHashEntry struct {
	hash   uint64
	row    int
	count  int
	used   int
	source setRowSide
}

// setWorkspace owns all transient set planning storage. Its zero value is
// ready. reset retains high-water capacities for prepared execution; release
// deterministically drops them. ctrl + slots implement a 16-way SIMD H2
// SwissTable at 87.5% max load (14/16 slots/group, 16-byte mirror tail,
// 100% pointer-free noscan).
type setWorkspace struct {
	seed      maphash.Seed
	seedReady bool
	groupMask uint64
	ctrl      []byte   // len = len(slots) + 16 mirror tail
	slots     []uint32 // entry index + 1
	entries   []setHashEntry
	selected  []setRowRef
}

func (w *setWorkspace) reset() {
	if w == nil {
		return
	}
	w.entries = w.entries[:0]
	w.selected = w.selected[:0]
}

func (w *setWorkspace) release() {
	if w == nil {
		return
	}
	*w = setWorkspace{}
}

// setExecutor is the reusable physical operator later AST lowering embeds per
// set node. It has single-owner execution state and is not safe for concurrent
// calls. result is fully owned and remains valid until the next execute or
// release. execute returns the result's retained intermediate charge; the
// caller releases that charge from the shared statement frame after the
// consumer is finished, matching relationSpool.materialize.
type setExecutor struct {
	workspace setWorkspace
	result    relationSpool
	// lastTotalCharge is the peak reservation measured by the most recent
	// successful execute. Every new execute and release clears it first.
	lastTotalCharge int64
}

func (e *setExecutor) relation() *relationSpool {
	if e == nil {
		return nil
	}
	return &e.result
}

func (e *setExecutor) release() {
	if e == nil {
		return
	}
	e.workspace.release()
	e.result.release()
	e.lastTotalCharge = 0
}

// execute applies op over left and right. Every input and output column is
// addressed by ordinal. A read-only sizing pass admits the worst-case output
// and exact workspace before any backing slice grows. Planning then determines
// the exact stable output, publication owns every selected scalar, and only the
// actual output charge remains reserved on success. Any error after input
// admission leaves result logically empty and releases the complete
// reservation. errSetAlias is rejected before admission and preserves result
// because the result is itself the aliased input.
func (e *setExecutor) execute(
	op setOperation,
	left, right *relationSpool,
	frame *statementFrame,
	cancel *CancelFlag,
) (charge int64, err error) {
	if e == nil {
		return 0, fmt.Errorf("%w: nil executor or statement frame", errSetInput)
	}
	e.lastTotalCharge = 0
	if frame == nil {
		return 0, fmt.Errorf("%w: nil executor or statement frame", errSetInput)
	}
	if left == &e.result || right == &e.result {
		return 0, errSetAlias
	}
	e.result.reset()
	e.workspace.reset()
	if !op.valid() {
		return 0, errSetMode
	}
	columns, err := validateSetInputs(left, right)
	if err != nil {
		return 0, err
	}
	if err := cancellationError(cancel); err != nil {
		return 0, err
	}

	shape, err := measureSetExecution(op, left, right, columns)
	if err != nil {
		return 0, err
	}
	if err := frame.intermediate.reserve(op.resource(), shape.totalCharge); err != nil {
		return 0, err
	}
	reserved := true
	defer func() {
		if err != nil {
			e.result.reset()
			e.workspace.reset()
		}
		if reserved {
			frame.intermediate.release(shape.totalCharge)
		}
	}()

	if err = e.workspace.prepare(shape); err != nil {
		return 0, err
	}
	if err = e.workspace.plan(op, left, right, columns, cancel); err != nil {
		return 0, err
	}
	payload, payloadErr := measureSetOutputPayload(
		e.workspace.selected, left, right, columns, cancel,
	)
	if payloadErr != nil {
		return 0, payloadErr
	}
	charge = relationSpoolRetainedBytes(
		len(e.workspace.selected), columns, payload,
	)
	if charge == math.MaxInt64 || charge > shape.outputCharge {
		return 0, fmt.Errorf(
			"%w: measured output charge %d exceeds admitted %d",
			errSetSize, charge, shape.outputCharge,
		)
	}
	if err = e.result.begin(
		len(e.workspace.selected), columns, payload,
	); err != nil {
		return 0, err
	}
	if err = publishSetOutput(
		&e.result, e.workspace.selected, left, right, columns, cancel,
	); err != nil {
		return 0, err
	}
	if e.result.dataBytes() != e.result.plannedData {
		return 0, e.result.sizingError(0)
	}
	if err = cancellationError(cancel); err != nil {
		return 0, err
	}

	// Workspace and unused worst-case output allowance cease to be logically
	// live after publication. Their capacities remain warmed in the executor.
	frame.intermediate.release(shape.totalCharge - charge)
	reserved = false
	e.workspace.reset()
	e.lastTotalCharge = shape.totalCharge
	return charge, nil
}

func validateSetInputs(left, right *relationSpool) (int, error) {
	if left == nil || right == nil {
		return 0, fmt.Errorf("%w: nil input", errSetInput)
	}
	if left.rows < 0 || right.rows < 0 || left.plannedData < 0 ||
		right.plannedData < 0 || left.dataBytes() != left.plannedData ||
		right.dataBytes() != right.plannedData {
		return 0, errSetInput
	}
	if len(left.columns) != len(right.columns) {
		return 0, &setArityError{
			Left: len(left.columns), Right: len(right.columns),
		}
	}
	for column := range left.columns {
		if len(left.columns[column].cells) != left.rows ||
			len(right.columns[column].cells) != right.rows {
			return 0, fmt.Errorf(
				"%w: column %d has lengths %d/%d for row counts %d/%d",
				errSetInput, column,
				len(left.columns[column].cells), len(right.columns[column].cells),
				left.rows, right.rows,
			)
		}
	}
	return len(left.columns), nil
}

type setExecutionShape struct {
	maxOutput    int
	maxEntries   int
	slotCapacity int
	outputCharge int64
	workCharge   int64
	totalCharge  int64
}

func measureSetExecution(
	op setOperation,
	left, right *relationSpool,
	columns int,
) (setExecutionShape, error) {
	leftRows, rightRows := left.rows, right.rows
	rowsSum, ok := checkedSetAdd(leftRows, rightRows)
	if !ok {
		return setExecutionShape{}, errSetSize
	}
	shape := setExecutionShape{}
	switch op {
	case setUnionAll:
		shape.maxOutput = rowsSum
	case setUnionDistinct:
		shape.maxOutput, shape.maxEntries = rowsSum, rowsSum
	case setIntersectAll, setIntersectDistinct, setExceptAll:
		shape.maxOutput, shape.maxEntries = leftRows, rightRows
	case setExceptDistinct:
		shape.maxOutput, shape.maxEntries = leftRows, rowsSum
	default:
		return setExecutionShape{}, errSetMode
	}
	var err error
	shape.slotCapacity, err = setTableCapacity(shape.maxEntries)
	if err != nil {
		return setExecutionShape{}, err
	}
	payload := int64(left.dataBytes())
	if op == setUnionAll || op == setUnionDistinct {
		payload = saturatedBytes(payload, int64(right.dataBytes()))
	}
	if payload > int64(math.MaxInt) {
		return setExecutionShape{}, errSetSize
	}
	shape.outputCharge = relationSpoolRetainedBytes(
		shape.maxOutput, columns, payload,
	)
	shape.workCharge = setWorkspaceRetainedBytes(
		shape.slotCapacity, shape.maxEntries, shape.maxOutput,
	)
	shape.totalCharge = saturatedBytes(shape.outputCharge, shape.workCharge)
	if payload == math.MaxInt64 || shape.outputCharge == math.MaxInt64 ||
		shape.workCharge == math.MaxInt64 || shape.totalCharge == math.MaxInt64 {
		return setExecutionShape{}, errSetSize
	}
	return shape, nil
}

func checkedSetAdd(left, right int) (int, bool) {
	if left < 0 || right < 0 || left > math.MaxInt-right {
		return 0, false
	}
	return left + right, true
}

func setTableCapacity(entries int) (int, error) {
	if entries < 0 {
		return 0, errSetSize
	}
	if entries == 0 {
		return 0, nil
	}
	// slots store entry index + 1 in uint32.
	if uint64(entries) >= uint64(math.MaxUint32) {
		return 0, errSetSize
	}
	// 16-way SwissTable at 87.5% max load (14/16 slots per group).
	needSlots := (uint64(entries)*swissMaxLoadDen + swissMaxLoadNum - 1) / swissMaxLoadNum
	groups := uint64(1)
	for groups*swissGroupWidth < needSlots {
		if groups > uint64(math.MaxInt)/(2*swissGroupWidth) {
			return 0, errSetSize
		}
		groups <<= 1
	}
	return int(groups * swissGroupWidth), nil
}

func setWorkspaceRetainedBytes(slots, entries, selected int) int64 {
	if slots < 0 || entries < 0 || selected < 0 {
		return math.MaxInt64
	}
	ctrlBytes := int64(0)
	if slots > 0 {
		ctrlBytes = saturatedBytes(int64(slots), swissGroupWidth)
	}
	return saturatedBytes(
		ctrlBytes,
		saturatedBytes(
			saturatedProduct(int64(slots), int64(unsafe.Sizeof(uint32(0)))),
			saturatedBytes(
				saturatedProduct(
					int64(entries), int64(unsafe.Sizeof(setHashEntry{})),
				),
				saturatedProduct(
					int64(selected), int64(unsafe.Sizeof(setRowRef{})),
				),
			),
		),
	)
}

func (w *setWorkspace) prepare(shape setExecutionShape) error {
	if !w.seedReady && shape.maxEntries != 0 {
		w.seed = maphash.MakeSeed()
		w.seedReady = true
	}
	if shape.slotCapacity == 0 {
		w.ctrl = w.ctrl[:0]
		w.slots = w.slots[:0]
		w.groupMask = 0
	} else {
		ctrlLen := shape.slotCapacity + swissGroupWidth
		if cap(w.ctrl) < ctrlLen {
			w.ctrl = make([]byte, ctrlLen)
		} else {
			w.ctrl = w.ctrl[:ctrlLen]
		}
		for i := 0; i < len(w.ctrl); i += swissGroupWidth {
			copy(w.ctrl[i:i+swissGroupWidth], swissEmptyCtrlGroup[:])
		}
		if cap(w.slots) < shape.slotCapacity {
			w.slots = make([]uint32, shape.slotCapacity)
		} else {
			w.slots = w.slots[:shape.slotCapacity]
		}
		w.groupMask = uint64(shape.slotCapacity/swissGroupWidth - 1)
	}
	if cap(w.entries) < shape.maxEntries {
		w.entries = make([]setHashEntry, 0, shape.maxEntries)
	} else {
		w.entries = w.entries[:0]
	}
	if cap(w.selected) < shape.maxOutput {
		w.selected = make([]setRowRef, 0, shape.maxOutput)
	} else {
		w.selected = w.selected[:0]
	}
	return nil
}

func (w *setWorkspace) plan(
	op setOperation,
	left, right *relationSpool,
	columns int,
	cancel *CancelFlag,
) error {
	if op == setUnionAll {
		for row := 0; row < left.rows; row++ {
			if err := cancellationCheckpoint(cancel, row); err != nil {
				return err
			}
			w.selected = append(w.selected, setRowRef{row: row, side: setRowLeft})
		}
		for row := 0; row < right.rows; row++ {
			if err := cancellationCheckpoint(cancel, row); err != nil {
				return err
			}
			w.selected = append(w.selected, setRowRef{row: row, side: setRowRight})
		}
		return cancellationError(cancel)
	}
	if op == setUnionDistinct {
		if err := w.appendUnionDistinct(left, right, columns, cancel); err != nil {
			return err
		}
		return cancellationError(cancel)
	}
	if len(w.slots) == 0 {
		if op == setExceptAll {
			for row := 0; row < left.rows; row++ {
				if err := cancellationCheckpoint(cancel, row); err != nil {
					return err
				}
				w.selected = append(
					w.selected, setRowRef{row: row, side: setRowLeft},
				)
			}
		}
		return cancellationError(cancel)
	}

	if err := w.countRightRows(left, right, columns, cancel); err != nil {
		return err
	}
	for row := 0; row < left.rows; row++ {
		if err := cancellationCheckpoint(cancel, row); err != nil {
			return err
		}
		hash, hashErr := hashSetRow(w.seed, left, row, columns, cancel)
		if hashErr != nil {
			return hashErr
		}
		if op == setExceptDistinct {
			entry, found, findErr := w.findOrInsert(
				hash, setRowLeft, left, row, left, right, columns, cancel,
			)
			if findErr != nil {
				return findErr
			}
			if found && (entry.count != 0 || entry.used != 0) {
				continue
			}
			entry.used = 1
			w.selected = append(w.selected, setRowRef{row: row, side: setRowLeft})
			continue
		}
		entry, found, findErr := w.find(
			hash, left, row, left, right, columns, cancel,
		)
		if findErr != nil {
			return findErr
		}
		switch op {
		case setIntersectAll:
			if found && entry.used < entry.count {
				entry.used++
				w.selected = append(w.selected, setRowRef{row: row, side: setRowLeft})
			}
		case setIntersectDistinct:
			if found && entry.count != 0 && entry.used == 0 {
				entry.used = 1
				w.selected = append(w.selected, setRowRef{row: row, side: setRowLeft})
			}
		case setExceptAll:
			if found && entry.used < entry.count {
				entry.used++
				continue
			}
			w.selected = append(w.selected, setRowRef{row: row, side: setRowLeft})
		default:
			return errSetMode
		}
	}
	return cancellationError(cancel)
}

func (w *setWorkspace) findOrInsert(
	hash uint64,
	source setRowSide,
	relation *relationSpool,
	row int,
	left, right *relationSpool,
	columns int,
	cancel *CancelFlag,
) (*setHashEntry, bool, error) {
	if len(w.slots) == 0 || uint64(len(w.entries)) >= uint64(math.MaxUint32) {
		return nil, false, errSetSize
	}
	h2 := byte(hash & 0x7f)
	g := (hash >> 7) & w.groupMask
	numGroups := int(w.groupMask + 1)
	step := uint64(1)
	for probes := 0; probes < numGroups; probes++ {
		if err := cancellationCheckpoint(cancel, probes); err != nil {
			return nil, false, err
		}
		base := int(g * swissGroupWidth)
		grp := (*[16]byte)(w.ctrl[base:])
		for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
			cand := base + bits.TrailingZeros16(matches)
			entry := &w.entries[w.slots[cand]-1]
			if entry.hash == hash {
				candidate := left
				if entry.source == setRowRight {
					candidate = right
				}
				equal, err := setRowsEqual(
					candidate, entry.row, relation, row, columns, cancel,
				)
				if err != nil {
					return nil, false, err
				}
				if equal {
					return entry, true, nil
				}
			}
		}
		if empty := swissMatchEmpty(grp); empty != 0 {
			idx := base + bits.TrailingZeros16(empty)
			index := len(w.entries)
			w.entries = append(w.entries, setHashEntry{
				hash: hash, row: row, source: source,
			})
			w.ctrl[idx] = h2
			if idx < swissGroupWidth {
				w.ctrl[len(w.slots)+idx] = h2
			}
			w.slots[idx] = uint32(index + 1)
			return &w.entries[index], false, nil
		}
		g = (g + step) & w.groupMask
		step++
	}
	return nil, false, errSetSize
}

func (w *setWorkspace) appendUnionDistinct(
	left, right *relationSpool,
	columns int,
	cancel *CancelFlag,
) error {
	for _, source := range [...]setRowSide{setRowLeft, setRowRight} {
		relation := left
		if source == setRowRight {
			relation = right
		}
		for row := 0; row < relation.rows; row++ {
			if err := cancellationCheckpoint(cancel, row); err != nil {
				return err
			}
			hash, err := hashSetRow(w.seed, relation, row, columns, cancel)
			if err != nil {
				return err
			}
			if _, found, err := w.findOrInsert(
				hash, source, relation, row, left, right, columns, cancel,
			); err != nil {
				return err
			} else if found {
				continue
			}
			w.selected = append(w.selected, setRowRef{row: row, side: source})
		}
	}
	return nil
}

func (w *setWorkspace) countRightRows(
	left, right *relationSpool,
	columns int,
	cancel *CancelFlag,
) error {
	for row := 0; row < right.rows; row++ {
		if err := cancellationCheckpoint(cancel, row); err != nil {
			return err
		}
		hash, err := hashSetRow(w.seed, right, row, columns, cancel)
		if err != nil {
			return err
		}
		entry, _, err := w.findOrInsert(
			hash, setRowRight, right, row, left, right, columns, cancel,
		)
		if err != nil {
			return err
		}
		if entry.count == math.MaxInt {
			return errSetSize
		}
		entry.count++
	}
	return cancellationError(cancel)
}

func (w *setWorkspace) find(
	hash uint64,
	relation *relationSpool,
	row int,
	left, right *relationSpool,
	columns int,
	cancel *CancelFlag,
) (*setHashEntry, bool, error) {
	if len(w.slots) == 0 {
		return nil, false, cancellationError(cancel)
	}
	h2 := byte(hash & 0x7f)
	g := (hash >> 7) & w.groupMask
	numGroups := int(w.groupMask + 1)
	step := uint64(1)
	for probes := 0; probes < numGroups; probes++ {
		if err := cancellationCheckpoint(cancel, probes); err != nil {
			return nil, false, err
		}
		base := int(g * swissGroupWidth)
		grp := (*[16]byte)(w.ctrl[base:])
		for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
			cand := base + bits.TrailingZeros16(matches)
			entry := &w.entries[w.slots[cand]-1]
			if entry.hash == hash {
				candidate := left
				if entry.source == setRowRight {
					candidate = right
				}
				equal, err := setRowsEqual(
					candidate, entry.row, relation, row, columns, cancel,
				)
				if err != nil {
					return nil, false, err
				}
				if equal {
					return entry, true, nil
				}
			}
		}
		if swissMatchEmpty(grp) != 0 {
			return nil, false, nil
		}
		g = (g + step) & w.groupMask
		step++
	}
	return nil, false, errSetSize
}

var swissEmptyCtrlGroup = [swissGroupWidth]byte{
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
}

func setRowsEqual(
	left *relationSpool,
	leftRow int,
	right *relationSpool,
	rightRow int,
	columns int,
	cancel *CancelFlag,
) (bool, error) {
	for column := 0; column < columns; column++ {
		if err := cancellationCheckpoint(cancel, column); err != nil {
			return false, err
		}
		// compareSpoolCells' NULL equality is SQL IS NOT DISTINCT FROM semantics:
		// explicit null and the engine's missing marker share one duplicate class.
		if compareSpoolCells(
			left.colOwner(column), left.columns[column].cells[leftRow],
			right.colOwner(column), right.columns[column].cells[rightRow],
		) != 0 {
			return false, nil
		}
	}
	return true, cancellationError(cancel)
}

func hashSetRow(
	seed maphash.Seed,
	relation *relationSpool,
	row, columns int,
	cancel *CancelFlag,
) (uint64, error) {
	hash := uint64(0x243f6a8885a308d3) ^ uint64(columns)
	for column := 0; column < columns; column++ {
		if err := cancellationCheckpoint(cancel, column); err != nil {
			return 0, err
		}
		c := relation.columns[column].cells[row]
		var kind scalarKind
		var valueHash uint64
		if c.flags&spoolFlagExternal == 0 {
			kind = c.kind()
			switch kind {
			case kindNull:
				valueHash = 0x9e3779b97f4a7c15
			case kindBool:
				if c.bval() {
					valueHash = 0x9e3779b97f4a7c15
				} else {
					valueHash = 0xbf58476d1ce4e5b9
				}
			case kindNumber:
				if c.isInt() {
					valueHash = hashExactJoinInt64(seed, c.ival)
				} else {
					valueHash = hashExactJoinNumber(seed, relation.colOwner(column).sliceAt(c.slabID, c.rawOff, c.rawLen))
				}
			case kindString:
				owner := relation.colOwner(column)
				if c.flags&spoolFlagSameSval != 0 && c.rawLen >= 2 {
					raw := owner.sliceAt(c.slabID, c.rawOff, c.rawLen)
					valueHash = maphash.Bytes(seed, raw[1:len(raw)-1])
				} else if c.ival >= 0 {
					sp := owner.extStrings[c.ival]
					valueHash = maphash.Bytes(seed, owner.sliceAt(sp.slabID, sp.off, sp.length))
				} else {
					valueHash = maphash.Bytes(seed, nil)
				}
			default:
				valueHash = maphash.Bytes(seed, relation.colOwner(column).sliceAt(c.slabID, c.rawOff, c.rawLen))
			}
		} else {
			value := relation.colOwner(column).extScalars[c.rawOff]
			kind = value.kind
			valueHash = uint64(0x9e3779b97f4a7c15)
			if kind != kindNull {
				valueHash = hashJoinValue(seed, value)
			}
		}
		valueHash ^= uint64(kind) * 0xbf58476d1ce4e5b9
		hash ^= valueHash + 0x9e3779b97f4a7c15 + uint64(column)
		hash = bits.RotateLeft64(hash, 27)*0x94d049bb133111eb +
			0x52dce729
	}
	hash ^= hash >> 30
	hash *= 0xbf58476d1ce4e5b9
	hash ^= hash >> 27
	hash *= 0x94d049bb133111eb
	return hash ^ (hash >> 31), cancellationError(cancel)
}

func measureSetOutputPayload(
	selected []setRowRef,
	left, right *relationSpool,
	columns int,
	cancel *CancelFlag,
) (int64, error) {
	payload := int64(0)
	for at, ref := range selected {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return 0, err
		}
		relation := left
		if ref.side == setRowRight {
			relation = right
		}
		for column := 0; column < columns; column++ {
			bytes, err := relation.colOwner(column).ownedBytesOf(relation.columns[column].cells[ref.row], cancel)
			if err != nil {
				return 0, err
			}
			payload = saturatedBytes(payload, int64(bytes))
			if payload == math.MaxInt64 {
				return 0, errSetSize
			}
		}
	}
	return payload, cancellationError(cancel)
}

func publishSetOutput(
	dst *relationSpool,
	selected []setRowRef,
	left, right *relationSpool,
	columns int,
	cancel *CancelFlag,
) error {
	for outputRow, ref := range selected {
		if err := cancellationCheckpoint(cancel, outputRow); err != nil {
			return err
		}
		relation := left
		if ref.side == setRowRight {
			relation = right
		}
		for column := 0; column < columns; column++ {
			if err := cancellationCheckpoint(cancel, column); err != nil {
				return err
			}
			owned, err := dst.copySpoolCell(relation, column, ref.row, cancel)
			if err != nil {
				return err
			}
			dst.columns[column].cells[outputRow] = owned
		}
	}
	return cancellationError(cancel)
}
