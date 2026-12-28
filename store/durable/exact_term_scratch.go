package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
)

// ExactTermScratch holds reusable memoization arenas for shared-prefix DAG
// canonical term encoding (0 B/op, 0 allocs/op warm).
type ExactTermScratch struct {
	compBuf            []byte
	compOff            [MaxExactTrieCols]int32
	compLen            [MaxExactTrieCols]int32
	compValidMask      uint64
	compBadMask        uint64
	compErrMask        uint64
	dagBuf             []byte
	dagOff             []int32
	dagLen             []int32
	dagState           []uint8 // used only when len(dagNodes) > 64
	dagValidMask       uint64  // used when len(dagNodes) <= 64
	dagOverMask        uint64  // used when len(dagNodes) <= 64
	termOut            [storeio.IndexTermMaxKeyBytes]byte
	dagStack           [store.MaxIndexColumns]int32
	extractSc          ExactExtractScratch
	oldExtractSc       ExactExtractScratch
	newExtractSc       ExactExtractScratch
	oldTermSc          *ExactTermScratch
	newTermSc          *ExactTermScratch
	pendingTyped       []ExactTypedColumn
	pendingTypedActive bool
}

func (ts *ExactTermScratch) resetForPlan(p *ExactIndexPlan, presentMask uint64) {
	ts.compBuf = ts.compBuf[:0]
	ts.compValidMask = 0
	ts.compErrMask = 0
	ts.compBadMask = ^presentMask
	nDAG := len(p.dagNodes)
	if cap(ts.dagOff) < nDAG {
		ts.dagOff = make([]int32, nDAG)
		ts.dagLen = make([]int32, nDAG)
	} else {
		ts.dagOff = ts.dagOff[:nDAG]
		ts.dagLen = ts.dagLen[:nDAG]
	}
	if nDAG <= 64 {
		ts.dagValidMask = 1
		ts.dagOverMask = 0
	} else {
		if cap(ts.dagState) < nDAG {
			ts.dagState = make([]uint8, nDAG)
		} else {
			ts.dagState = ts.dagState[:nDAG]
		}
		clear(ts.dagState)
		ts.dagState[0] = 1
	}
	// Root DAG node 0 holds the single version byte.
	if cap(ts.dagBuf) < 1 {
		ts.dagBuf = make([]byte, 1, 64)
	} else {
		ts.dagBuf = ts.dagBuf[:1]
	}
	ts.dagBuf[0] = exactTermVersion
	ts.dagOff[0] = 0
	ts.dagLen[0] = 1
}

func (ts *ExactTermScratch) dagGetState(id int32, small bool) uint8 {
	if small {
		bit := uint64(1) << uint(id)
		if ts.dagValidMask&bit != 0 {
			return 1
		}
		if ts.dagOverMask&bit != 0 {
			return 2
		}
		return 0
	}
	return ts.dagState[id]
}

func (ts *ExactTermScratch) dagSetValid(id int32, small bool) {
	if small {
		ts.dagValidMask |= uint64(1) << uint(id)
	} else {
		ts.dagState[id] = 1
	}
}

func (ts *ExactTermScratch) dagSetOver(id int32, small bool) {
	if small {
		ts.dagOverMask |= uint64(1) << uint(id)
	} else {
		ts.dagState[id] = 2
	}
}

func (ts *ExactTermScratch) encodeComponent(col int, val vibejson.RawValue) bool {
	bit := uint64(1) << uint(col)
	if ts.compValidMask&bit != 0 {
		return true
	}
	if (ts.compBadMask|ts.compErrMask)&bit != 0 {
		return false
	}
	comp, ok := primaryExactComponent(val)
	if !ok {
		ts.compBadMask |= bit
		return false
	}
	start := len(ts.compBuf)
	var encOK bool
	switch comp.Kind {
	case storeio.IndexTermNull:
		ts.compBuf, encOK = orderedkey.AppendNull(ts.compBuf, orderedkey.Ascending)
	case storeio.IndexTermBool:
		switch {
		case bytes.Equal(comp.JSON, []byte("false")):
			ts.compBuf, encOK = orderedkey.AppendBool(ts.compBuf, false, orderedkey.Ascending)
		case bytes.Equal(comp.JSON, []byte("true")):
			ts.compBuf, encOK = orderedkey.AppendBool(ts.compBuf, true, orderedkey.Ascending)
		}
	case storeio.IndexTermNumber:
		ts.compBuf, encOK = orderedkey.AppendNumber(ts.compBuf, comp.JSON, orderedkey.Ascending)
	case storeio.IndexTermString:
		ts.compBuf, encOK = orderedkey.AppendJSONString(ts.compBuf, comp.JSON, orderedkey.Ascending)
	}
	if !encOK || len(ts.compBuf)-start >= storeio.IndexTermMaxKeyBytes {
		ts.compBuf = ts.compBuf[:start]
		ts.compErrMask |= bit
		return false
	}
	ts.compOff[col] = int32(start)
	ts.compLen[col] = int32(len(ts.compBuf) - start)
	ts.compValidMask |= bit
	return true
}

func (p *ExactIndexPlan) materializeDAGTerm(dagID int32, ts *ExactTermScratch) ([]byte, bool, error) {
	node := &p.dagNodes[dagID]
	// Fast path for unshared terminal DAG nodes: write directly into termOut
	// without allocating, appending, or reading back through dagBuf.
	if !node.shared {
		if node.parent == 0 {
			cOff := ts.compOff[node.col]
			cLen := ts.compLen[node.col]
			newLen := 1 + int(cLen)
			if newLen >= storeio.IndexTermMaxKeyBytes {
				return nil, false, fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
			}
			ts.termOut[0] = exactTermVersion
			copy(ts.termOut[1:], ts.compBuf[cOff:cOff+cLen])
			ts.termOut[newLen] = exactTermTerminator
			return ts.termOut[:newLen+1], true, nil
		}
		if err := p.ensureDAGNode(node.parent, ts); err != nil {
			return nil, false, err
		}
		pOff := ts.dagOff[node.parent]
		pLen := ts.dagLen[node.parent]
		cOff := ts.compOff[node.col]
		cLen := ts.compLen[node.col]
		newLen := int(pLen) + int(cLen)
		if newLen >= storeio.IndexTermMaxKeyBytes {
			return nil, false, fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
		}
		copy(ts.termOut[:pLen], ts.dagBuf[pOff:pOff+pLen])
		copy(ts.termOut[pLen:], ts.compBuf[cOff:cOff+cLen])
		ts.termOut[newLen] = exactTermTerminator
		return ts.termOut[:newLen+1], true, nil
	}
	if err := p.ensureDAGNode(dagID, ts); err != nil {
		return nil, false, err
	}
	off := ts.dagOff[dagID]
	ln := ts.dagLen[dagID]
	copy(ts.termOut[:ln], ts.dagBuf[off:off+ln])
	ts.termOut[ln] = exactTermTerminator
	return ts.termOut[:ln+1], true, nil
}

func (p *ExactIndexPlan) ensureDAGNode(dagID int32, ts *ExactTermScratch) error {
	small := len(p.dagNodes) <= 64
	switch ts.dagGetState(dagID, small) {
	case 1:
		return nil
	case 2:
		return fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
	}
	// Push uncomputed ancestors onto fixed stack (depth <= MaxIndexColumns).
	top := 0
	cur := dagID
	for ts.dagGetState(cur, small) == 0 {
		ts.dagStack[top] = cur
		top++
		cur = p.dagNodes[cur].parent
	}
	if ts.dagGetState(cur, small) == 2 {
		ts.dagSetOver(dagID, small)
		return fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
	}
	for i := top - 1; i >= 0; i-- {
		id := ts.dagStack[i]
		n := p.dagNodes[id]
		pOff := ts.dagOff[n.parent]
		pLen := ts.dagLen[n.parent]
		cOff := ts.compOff[n.col]
		cLen := ts.compLen[n.col]
		newLen := int(pLen) + int(cLen)
		// Match storeio.AppendIndexTermKey: body length must be < IndexTermMaxKeyBytes
		// so appending the 1-byte terminator stays <= IndexTermMaxKeyBytes.
		if newLen >= storeio.IndexTermMaxKeyBytes {
			ts.dagSetOver(id, small)
			return fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
		}
		outStart := len(ts.dagBuf)
		if cap(ts.dagBuf)-outStart < newLen {
			grown := make([]byte, outStart+max(newLen, cap(ts.dagBuf)))
			copy(grown, ts.dagBuf)
			ts.dagBuf = grown[:outStart]
		}
		ts.dagBuf = ts.dagBuf[:outStart+newLen]
		copy(ts.dagBuf[outStart:], ts.dagBuf[pOff:pOff+pLen])
		copy(ts.dagBuf[outStart+int(pLen):], ts.compBuf[cOff:cOff+cLen])
		ts.dagOff[id] = int32(outStart)
		ts.dagLen[id] = int32(newLen)
		ts.dagSetValid(id, small)
	}
	return nil
}

// EncodeIndexTermInto encodes the canonical exact-index term for indexID from
// an already-extracted ExactExtractScratch using component memoization and the
// shared-prefix DAG. Produces byte-for-byte identical output to
// appendPrimaryExactDocumentTerm. Allocates 0 B/op, 0 allocs/op warm.
func (p *ExactIndexPlan) EncodeIndexTermInto(
	indexID int,
	ex *ExactExtractScratch,
	ts *ExactTermScratch,
) ([]byte, bool, error) {
	pi := &p.indexes[indexID]
	n := 0
	for ci := 0; ci < int(pi.arity); ci++ {
		col := int(pi.cols[ci])
		if !ts.encodeComponent(col, ex.vals[col]) {
			if ts.compErrMask&(uint64(1)<<uint(col)) != 0 {
				return nil, false, fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
			}
			break
		}
		n = ci + 1
	}
	if n == 0 {
		return nil, false, nil
	}
	return p.materializeDAGTerm(pi.dagPath[n-1], ts)
}

// prepareTypedComponentsInto populates ts's component memoization arena directly
// from pre-extracted flat SQL columns (zero JSON parsing, 0 B/op warm).
// Returns ok=false if p has nested paths or any indexed column carries an
// unsupported type, NaN/Inf, or invalid UTF-8. Duplicate column names follow
// last-wins semantics matching vibejson.
func (p *ExactIndexPlan) prepareTypedComponentsInto(
	cols []ExactTypedColumn,
	ts *ExactTermScratch,
) (presentMask uint64, ok bool) {
	if p == nil || ts == nil || !p.flatOnly {
		return 0, false
	}
	var lastIdx [MaxExactTrieCols]int32
	var seenMask uint64
	for i := range cols {
		colID, found := p.TopLevelColID(cols[i].Name)
		if !found {
			continue
		}
		bit := uint64(1) << uint(colID)
		seenMask |= bit
		lastIdx[colID] = int32(i)
	}
	ts.resetForPlan(p, seenMask)
	var numBuf [32]byte
	for mask := seenMask; mask != 0; {
		colID := bits.TrailingZeros64(mask)
		mask &= mask - 1
		c := &cols[lastIdx[colID]]
		start := len(ts.compBuf)
		var encOK bool
		switch c.Kind {
		case ExactTypedNull:
			ts.compBuf, encOK = orderedkey.AppendNull(ts.compBuf, orderedkey.Ascending)
		case ExactTypedBool:
			ts.compBuf, encOK = orderedkey.AppendBool(ts.compBuf, c.Bool, orderedkey.Ascending)
		case ExactTypedInt64:
			ts.compBuf = orderedkey.AppendInt64Ascending(ts.compBuf, c.I64)
			encOK = true
		case ExactTypedFloat64:
			if math.IsNaN(c.F64) || math.IsInf(c.F64, 0) {
				ts.compBuf = ts.compBuf[:start]
				return 0, false
			}
			numBytes, fmtOK := vibejsonsimd.AppendFloat64(numBuf[:0], c.F64)
			if !fmtOK {
				ts.compBuf = ts.compBuf[:start]
				return 0, false
			}
			ts.compBuf, encOK = orderedkey.AppendNumber(ts.compBuf, numBytes, orderedkey.Ascending)
		case ExactTypedText:
			ts.compBuf, encOK = orderedkey.AppendStringString(ts.compBuf, c.Text, orderedkey.Ascending)
		case ExactTypedBytes:
			ts.compBuf, encOK = orderedkey.AppendString(ts.compBuf, c.Bytes, orderedkey.Ascending)
		default:
			ts.compBuf = ts.compBuf[:start]
			return 0, false
		}
		if !encOK {
			ts.compBuf = ts.compBuf[:start]
			return 0, false
		}
		compLen := len(ts.compBuf) - start
		bit := uint64(1) << uint(colID)
		if compLen >= storeio.IndexTermMaxKeyBytes {
			ts.compBuf = ts.compBuf[:start]
			ts.compErrMask |= bit
			continue
		}
		ts.compOff[colID] = int32(start)
		ts.compLen[colID] = int32(compLen)
		ts.compValidMask |= bit
	}
	return seenMask, true
}

// encodePreloadedIndexTermInto materializes indexID's canonical term from a
// component arena already filled by prepareTypedComponentsInto.
func (p *ExactIndexPlan) encodePreloadedIndexTermInto(
	indexID int,
	ts *ExactTermScratch,
) ([]byte, bool, error) {
	pi := &p.indexes[indexID]
	n := 0
	for ci := 0; ci < int(pi.arity); ci++ {
		col := int(pi.cols[ci])
		bit := uint64(1) << uint(col)
		if ts.compValidMask&bit != 0 {
			n = ci + 1
			continue
		}
		if ts.compErrMask&bit != 0 {
			return nil, false, fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
		}
		break
	}
	if n == 0 {
		return nil, false, nil
	}
	return p.materializeDAGTerm(pi.dagPath[n-1], ts)
}

// EncodeFromTypedColumnsInto encodes canonical exact-index terms for all
// indexes directly from pre-extracted flat SQL column values through the
// shared-prefix DAG — zero JSON parsing and 0 B/op, 0 allocs/op warm.
//
// Returns ok=false (fail closed) if p is nil, contains any nested JSONB path
// (!p.IsFlatOnly()), or encounters an unsupported column kind, NaN/Inf, or
// invalid UTF-8. Borrowed term slices passed to emit are only valid until the
// next index iteration.
func (p *ExactIndexPlan) EncodeFromTypedColumnsInto(
	cols []ExactTypedColumn,
	sc *ExactTermScratch,
	emit func(indexID int, term []byte) error,
) (ok bool, err error) {
	if p == nil || sc == nil || !p.flatOnly {
		return false, nil
	}
	if _, ok = p.prepareTypedComponentsInto(cols, sc); !ok {
		return false, nil
	}
	for indexID := range p.indexes {
		term, present, encErr := p.encodePreloadedIndexTermInto(indexID, sc)
		if encErr != nil {
			return true, encErr
		}
		if present && emit != nil {
			if emitErr := emit(indexID, term); emitErr != nil {
				return true, emitErr
			}
		}
	}
	return true, nil
}

// PlanMutationInto extracts oldRaw and newRaw in at most one trie pass each,
// skips untouched indexes with a single (changedMask & idx.colMask) == 0 check,
// and emits canonical (indexID, term, add) deltas using shared-prefix DAG
// memoization. When sc.pendingTypedActive is set for a flat-only plan, new-row
// JSON extraction is bypassed entirely in favor of sc.pendingTyped.
// Returns the number of indexes evaluated. Allocates 0 B/op warm.
func (p *ExactIndexPlan) PlanMutationInto(
	oldRaw, newRaw []byte,
	found, deleting bool,
	sc *ExactTermScratch,
	emit func(indexID int, term []byte, add bool) error,
) (evaluated int, err error) {
	if sc.oldTermSc == nil {
		sc.oldTermSc = &ExactTermScratch{}
	}
	if sc.newTermSc == nil {
		sc.newTermSc = &ExactTermScratch{}
	}
	var oldMask, newMask uint64
	if found {
		oldMask, err = p.ExtractFieldsInto(oldRaw, &sc.oldExtractSc)
		if err != nil {
			return 0, err
		}
	}
	newTyped := false
	if !deleting {
		if sc.pendingTypedActive && p.flatOnly {
			if _, ok := p.prepareTypedComponentsInto(sc.pendingTyped, sc.newTermSc); ok {
				newTyped = true
			}
		}
		if !newTyped {
			newMask, err = p.ExtractFieldsInto(newRaw, &sc.newExtractSc)
			if err != nil {
				return 0, err
			}
		}
	}

	var changedMask uint64
	if found && !deleting && !newTyped {
		changedMask = p.ComputeChangedMask(&sc.oldExtractSc, &sc.newExtractSc)
		if changedMask == 0 {
			return 0, nil
		}
	} else {
		changedMask = ^uint64(0)
	}

	if found {
		sc.oldTermSc.resetForPlan(p, oldMask)
	}
	if !deleting && !newTyped {
		sc.newTermSc.resetForPlan(p, newMask)
	}

	for indexID := range p.indexes {
		if (changedMask & p.indexes[indexID].colMask) == 0 {
			continue
		}
		evaluated++
		var oldTerm, newTerm []byte
		var oldPresent, newPresent bool
		if found {
			oldTerm, oldPresent, err = p.EncodeIndexTermInto(indexID, &sc.oldExtractSc, sc.oldTermSc)
			if err != nil {
				return evaluated, err
			}
		}
		if !deleting {
			if newTyped {
				newTerm, newPresent, err = p.encodePreloadedIndexTermInto(indexID, sc.newTermSc)
			} else {
				newTerm, newPresent, err = p.EncodeIndexTermInto(indexID, &sc.newExtractSc, sc.newTermSc)
			}
			if err != nil {
				return evaluated, err
			}
		}
		if oldPresent && newPresent && bytes.Equal(oldTerm, newTerm) {
			continue
		}
		if oldPresent {
			if err := emit(indexID, oldTerm, false); err != nil {
				return evaluated, err
			}
		}
		if newPresent {
			if err := emit(indexID, newTerm, true); err != nil {
				return evaluated, err
			}
		}
	}
	return evaluated, nil
}

// PutWithTypedColumns inserts or replaces key with canonical JSON document src
// while feeding pre-extracted typed SQL columns directly into ExactIndexPlan's
// shared-prefix DAG encoder, bypassing JSON re-parsing on eligible flat-only
// indexed tables. Falls back cleanly to Put on columnar, unindexed, queued,
// nested-JSONB, >64-column, or leaf-split paths.
func (c *Table) PutWithTypedColumns(
	key, src []byte,
	cols []ExactTypedColumn,
) (created bool, err error) {
	if c == nil {
		return false, ErrClosed
	}
	if len(cols) == 0 || !c.primaryExactReady.Load() || c.isColumnar() ||
		(len(src) > 0 && c.shouldQueuePrimaryMutation(key, src)) {
		return c.Put(key, src)
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return false, err
	}
	return c.putPrimaryInRAM(key, src, cols)
}

// putPrimaryInRAM stores one row, using the batch lane when the row needs
// overlay space or a leaf split, so that one full leaf doesn't write every
// pending leaf to the file. cols may be empty.
func (c *Table) putPrimaryInRAM(key, src []byte, cols []ExactTypedColumn) (created bool, err error) {
	created, err = c.putPrimaryTyped(key, src, cols, false)
	if err == nil || err != errPrimaryPutPressure && !errors.Is(err, ErrPrimaryLeafSplitRequired) {
		return created, err
	}
	c.writer.Lock()
	created, handled, batchErr := c.putPrimaryViaBatchLocked(key, src)
	c.writer.Unlock()
	if handled {
		return created, batchErr
	}
	return c.putPrimaryWithSplit(key, src)
}

// putPrimaryViaBatchLocked runs one Put through the batch lane, which keeps
// folds and leaf splits in RAM. handled is false when nothing was published
// and the ordinary lane must still decide the outcome, as it does on tables
// without an index, whose leaves the batch lane splits in the file.
func (c *Table) putPrimaryViaBatchLocked(key, src []byte) (created, handled bool, err error) {
	if c.closed || c.PersistenceError() != nil || !c.splitsLeavesInMemory() {
		return false, false, nil
	}
	present, err := c.primaryKeyPresentLocked(key)
	if err != nil {
		return false, true, err
	}
	batch := c.filePrivateWriteBatch()
	defer c.releasePrivateFileWriteBatch(batch)
	if err := batch.appendRecovery(key, src, false); err != nil {
		return false, true, err
	}
	published, _, err := c.applyPrimaryBatch(batch)
	if err != nil && !published && c.PersistenceError() == nil {
		return false, false, nil
	}
	return !present, true, err
}

// DeriveLeafTermsInto extracts and encodes canonical exact-index terms for all
// rows in a leaf batch using one trie pass and shared-prefix DAG memoization
// per row. Allocates 0 B/op, 0 allocs/op warm.
func (p *ExactIndexPlan) DeriveLeafTermsInto(
	docs [][]byte,
	sc *ExactTermScratch,
	emit func(rowIdx, indexID int, term []byte) error,
) error {
	for rowIdx, raw := range docs {
		mask, err := p.ExtractFieldsInto(raw, &sc.extractSc)
		if err != nil {
			return err
		}
		sc.resetForPlan(p, mask)
		for indexID := range p.indexes {
			term, present, err := p.EncodeIndexTermInto(indexID, &sc.extractSc, sc)
			if err != nil {
				return err
			}
			if present {
				if err := emit(rowIdx, indexID, term); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
