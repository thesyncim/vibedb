package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

type fkPlannedEdit struct {
	oldDoc  []byte // original document before this statement (may be nil for INSERT)
	newDoc  []byte // replacement document (nil when remove == true)
	remove  bool
	existed bool // whether key existed before this statement
	stored  bool // the transaction already holds newDoc
}

type fkMatchedRow struct {
	keyOff uint32
	keyLen uint32
	doc    []byte
}

// fkMutationPlan stages a primary mutation and all recursively cascaded
// referential actions (CASCADE / SET NULL / SET DEFAULT) across one or more
// tables in memory, validates all constraints, and then commits atomically
// (via single-table Update, multi-table durable.UpdateTables, or tx staging).
type fkMutationPlan struct {
	// Only the single-parent autocommit path can publish in place. All
	// snapshots, trigger OLD consumers and multi-row stages retain COW.
	privatePoint bool
	triggerOwner *stmt
	memoryConn   *conn
	actions      *cascadeActions
	memory       *tempCatalog
	db           *database
	tx           *tx // nil in autocommit
	env          ExprEnv
	// At commit, read live snapshots overlaid with just the dirty tables.
	// Both commit paths visit these tables in ascending name order.
	commitTables []*txTable
	commitInline [8]*txTable
	tables       []fkTablePlan
	tableIdx     *bytemap.Table[uint32] // lazily created when len(tables) > fkTableIndexThreshold
	scratch      fkPlanScratch
	insertTape   []vibejson.IndexEntry
}

func (t *tx) materializeAndAttachTable(ctx context.Context, name string, layout transactionTableLayout) (*txTable, error) {
	if err := t.materializeTable(ctx, name, layout, true); err != nil {
		return nil, err
	}
	st := t.tables.get(name)
	if st != nil {
		if st.conflicts != nil {
			st.conflictRevision = st.conflicts.begin()
			st.statementRevision = st.conflictRevision
		}
		t.attachTableToSavepoints(st)
	}
	return st, nil
}

func (p *fkMutationPlan) getTable(name string) (*table, error) {
	if p.tx != nil {
		if st, ok := p.tx.tables.find(name); ok && st != nil {
			return st.incarnation, nil
		}
		layout, ok := p.tx.tableLayoutAtBegin(name)
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
		if p.tx.isolation == IsolationReadCommitted {
			// Read-only FK lookup (e.g. checkParents under db.mu.RLock):
			// never mutate p.tx.tables or call conflicts.begin() without db.mu.Lock().
			if cur := p.db.tables.get(name); cur != nil && cur == layout.incarnation {
				return cur, nil
			}
			return nil, fmt.Errorf("%w: table %q was dropped or replaced during a READ COMMITTED transaction", ErrTransactionConflict, name)
		}
		st, err := p.tx.materializeAndAttachTable(context.Background(), name, layout)
		if err != nil {
			return nil, err
		}
		if st != nil {
			return st.incarnation, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	t, ok := p.db.tables.find(name)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	return t, nil
}

func (p *fkMutationPlan) bindCommitTables(dirty []commitDirtyTable) {
	// Copy only the state pointers. Retaining dirty itself here would force
	// the caller's small commit buffer onto the heap.
	p.commitTables = p.commitInline[:0]
	if len(dirty) > len(p.commitInline) {
		p.commitTables = make([]*txTable, 0, len(dirty))
	}
	for i := range dirty {
		p.commitTables = append(p.commitTables, dirty[i].state)
	}
}

func (p *fkMutationPlan) txPending(tableName string) *txWriteSet {
	if p.tx != nil {
		if st := p.tx.tables.get(tableName); st != nil {
			return &st.writes
		}
		return nil
	}
	if len(p.commitTables) <= len(p.commitInline) {
		for _, st := range p.commitTables {
			if st.name == tableName {
				return &st.writes
			}
		}
		return nil
	}
	i, ok := slices.BinarySearchFunc(p.commitTables, tableName, func(st *txTable, name string) int {
		return strings.Compare(st.name, name)
	})
	if !ok {
		return nil
	}
	return &p.commitTables[i].writes
}

func (p *fkMutationPlan) effectiveTableMeta(name string, fallback *tableMeta) *tableMeta {
	for _, st := range p.commitTables {
		if st != nil && st.name == name && st.incarnation != nil && st.incarnation.meta != nil {
			return st.incarnation.meta
		}
	}
	return fallback
}

func (p *fkMutationPlan) txPendingCount(tableName string) int {
	if pending := p.txPending(tableName); pending != nil {
		return pending.count()
	}
	return 0
}

// effectiveDoc returns the current visible document for (tableName, key)
// observing plan edits -> tx pending overlay -> committed snapshot.
func (p *fkMutationPlan) effectiveDoc(tableName, key string) ([]byte, bool, error) {
	if tp := p.tablePlan(tableName); tp != nil {
		if idx := tp.findEditString(key); idx >= 0 {
			ed := &tp.edits[idx]
			if ed.remove {
				return nil, false, nil
			}
			return ed.newDoc, true, nil
		}
	}
	if pending := p.txPending(tableName); pending != nil {
		if m, ok := pending.get(key); ok {
			if m.Remove {
				return nil, false, nil
			}
			return m.Document(), true, nil
		}
	}
	if p.memory != nil {
		doc := p.memory.tables.get(tableName).rows.get(key)
		return doc, doc != nil, nil
	}
	snap, err := p.getSnapshot(tableName)
	if err != nil || snap == nil {
		return nil, false, err
	}
	tbl, err := p.getTable(tableName)
	if err != nil {
		return nil, false, err
	}
	raw, found, err := tbl.snapshotAppendRaw(snap, nil, byteview.Bytes(key))
	if err != nil || !found {
		return nil, false, err
	}
	return raw, true, nil
}

func (p *fkMutationPlan) recordEdit(tableName, key string, oldDoc, newDoc []byte, remove, existed bool) {
	tp := p.ensureTablePlan(tableName)
	tp.upsertEdit(byteview.Bytes(key), oldDoc, newDoc, remove, existed, false)
}

func (p *fkMutationPlan) recordEditBytes(tableName string, key, oldDoc, newDoc []byte, remove, existed bool) {
	tp := p.ensureTablePlan(tableName)
	tp.upsertEdit(key, oldDoc, newDoc, remove, existed, false)
}

func (p *fkMutationPlan) recordStoredEdit(tableName, key string, oldDoc, newDoc []byte, remove, existed bool) {
	tp := p.ensureTablePlan(tableName)
	tp.upsertEdit(byteview.Bytes(key), oldDoc, newDoc, remove, existed, true)
}

func (p *fkMutationPlan) isKeyShadowed(tableName, key string) bool {
	if tp := p.tablePlan(tableName); tp != nil {
		if tp.findEditString(key) >= 0 {
			return true
		}
	}
	if pending := p.txPending(tableName); pending != nil {
		if pending.has(key) {
			return true
		}
	}
	return false
}

func fkDocMatchesTuple(
	doc []byte,
	ptrs []vibejson.CompiledPointer,
	perm []int,
	targetTuple []byte,
	rawBuf [][]byte,
	tupleBuf []byte,
) (bool, error) {
	vals, hasNull, err := extractFKRawValues(doc, ptrs, rawBuf)
	if err != nil || hasNull {
		return false, err
	}
	tk, ok := appendOrderedTupleFromRaw(tupleBuf, vals, perm)
	return ok && bytes.Equal(tk, targetTuple), nil
}

func (p *fkMutationPlan) trackFKSerializableRead(tableName, pkKey string, coarse bool) {
	if p.tx == nil || p.tx.isolation != IsolationSerializable {
		return
	}
	st := p.tx.tables.get(tableName)
	if st == nil {
		return
	}
	if coarse {
		st.serialReadCoarse = true
		return
	}
	p.tx.trackSerializablePointRead(st, pkKey)
}

// parentTupleExists checks if parentName currently has a live row whose
// refCols equal rawVals, observing plan edits + tx overlay + snapshot.
func (p *fkMutationPlan) parentTupleExists(parentName string, refCols []string, rawVals [][]byte) (bool, error) {
	parentTable, err := p.getTable(parentName)
	if err != nil {
		return false, err
	}
	parentMeta := p.effectiveTableMeta(parentName, parentTable.meta)
	isPK, indexName, perm, ok := parentMeta.matchUniqueBacking(refCols)
	if !ok {
		return false, fmt.Errorf("%w: referenced table %q has no matching unique constraint", ErrForeignKeyViolation, parentName)
	}
	var keyStack [128]byte
	if isPK {
		keyBytes, ok := appendOrderedTupleFromRaw(keyStack[:0], rawVals, perm)
		if !ok {
			return false, nil
		}
		keyStr := byteview.String(keyBytes)
		p.trackFKSerializableRead(parentName, keyStr, false)
		if tp := p.tablePlan(parentName); tp != nil {
			if idx := tp.findEdit(keyBytes); idx >= 0 {
				return !tp.edits[idx].remove, nil
			}
		}
		if pending := p.txPending(parentName); pending != nil {
			if m, found := pending.get(keyStr); found {
				return !m.Remove, nil
			}
		}
		if p.memory != nil {
			return p.memory.tables.get(parentName).rows.contains(keyStr), nil
		}
		snap, err := p.getSnapshot(parentName)
		if err != nil || snap == nil {
			return false, err
		}
		return parentTable.snapshotContainsKey(snap, keyBytes)
	}

	// UNIQUE index backing.
	p.trackFKSerializableRead(parentName, "", true)
	targetTuple, ok := appendOrderedTupleFromRaw(keyStack[:0], rawVals, perm)
	if !ok {
		return false, nil
	}
	refPtrs, err := p.pointers(refCols)
	if err != nil {
		return false, err
	}
	var docValsBuf [store.MaxIndexColumns][]byte
	var tupleBuf [128]byte

	// 1. Check plan edits first.
	parentPlan := p.tablePlan(parentName)
	if parentPlan != nil && len(parentPlan.edits) > 0 {
		for i := range parentPlan.edits {
			ed := &parentPlan.edits[i]
			if ed.remove {
				continue
			}
			matched, err := fkDocMatchesTuple(ed.newDoc, refPtrs, perm, targetTuple, docValsBuf[:0], tupleBuf[:0])
			if err != nil {
				return false, err
			}
			if matched {
				return true, nil
			}
		}
	}
	// 2. Check tx pending overlay (excluding keys overridden by plan edits).
	if pending := p.txPending(parentName); pending != nil && pending.count() > 0 {
		for wi := range pending.count() {
			k, m := pending.at(wi)
			if m.Remove {
				continue
			}
			if parentPlan != nil && parentPlan.findEditString(k) >= 0 {
				continue
			}
			matched, err := fkDocMatchesTuple(m.Document(), refPtrs, perm, targetTuple, docValsBuf[:0], tupleBuf[:0])
			if err != nil {
				return false, err
			}
			if matched {
				return true, nil
			}
		}
	}
	if p.memory != nil {
		parent := p.memory.tables.get(parentName)
		for k, doc := range parent.rows.all {
			if p.isKeyShadowed(parentName, k) {
				continue
			}
			if found, err := fkDocMatchesTuple(doc, refPtrs, perm, targetTuple, docValsBuf[:0], tupleBuf[:0]); err != nil || found {
				return found, err
			}
		}
		return false, nil
	}
	// 3. Probe parent snapshot unique index, skipping shadowed keys.
	snap, err := p.getSnapshot(parentName)
	if err != nil || snap == nil {
		return false, err
	}
	if parentTable.isColumnar() {
		var skipKey func([]byte) bool
		if p.tableEditsLen(parentName) > 0 || p.txPendingCount(parentName) > 0 {
			skipKey = func(key []byte) bool {
				return p.isKeyShadowed(parentName, byteview.String(key))
			}
		}
		found, handled, cErr := columnarTupleExistsInSnapshot(context.Background(), parentTable, snap, refCols, perm, rawVals, skipKey)
		if handled {
			return found, cErr
		}
		scanErr := parentTable.rangeSnapshotRaw(snap, parentTable.collection.MaxKeyBytes(), func(key, doc []byte) error {
			if p.isKeyShadowed(parentName, byteview.String(key)) {
				return nil
			}
			matched, mErr := fkDocMatchesTuple(doc, refPtrs, perm, targetTuple, docValsBuf[:0], tupleBuf[:0])
			if mErr != nil {
				return mErr
			}
			if matched {
				found = true
				return errFKMatch
			}
			return nil
		})
		if scanErr != nil && !errors.Is(scanErr, errFKMatch) {
			return false, scanErr
		}
		return found, nil
	}
	var workspace durable.IndexWorkspace
	defer workspace.Release()
	masks, err := appendFKIndexMasks(snap, &workspace, nil, indexName, rawVals, perm)
	if err != nil {
		return false, err
	}
	if len(masks) == 0 {
		return false, nil
	}
	hasOverlay := p.tableEditsLen(parentName) > 0 || p.txPendingCount(parentName) > 0
	if !hasOverlay {
		for _, m := range masks {
			if m.Bits != 0 {
				return true, nil
			}
		}
		return false, nil
	}
	foundUnshadowed := false
	scanErr := snap.RangeMasksRaw(masks, func(key, _ []byte) error {
		if !p.isKeyShadowed(parentName, byteview.String(key)) {
			foundUnshadowed = true
			return errFKMatch
		}
		return nil
	})
	if scanErr != nil && !errors.Is(scanErr, errFKMatch) {
		return false, scanErr
	}
	return foundUnshadowed, nil
}

var errFKMatch = errors.New("foreign key match")

// Only rewriting actions need owned child images. Choose the policy for the
// current operation, even when ON DELETE and ON UPDATE differ.
func (p *fkMutationPlan) childrenForAction(ctx context.Context, ref referencingFK, vals [][]byte, action string) ([]fkMatchedRow, bool, error) {
	existsOnly := action == fkActionNoAction || action == fkActionRestrict
	rows, err := p.scanReferencingChildren(ctx, ref.childTable, ref.fk, vals, existsOnly)
	if err == errFKMatch {
		return nil, true, nil
	}
	return rows, len(rows) > 0, err
}

// scanReferencingChildren searches live rows in childName whose fk.Columns
// match parentRawVals (using PK or exact index on child if available, else scan),
// observing plan edits + tx overlay + committed snapshot.
func (p *fkMutationPlan) scanReferencingChildren(
	ctx context.Context,
	childName string,
	fk foreignKeyMeta,
	parentRawVals [][]byte,
	existsOnly bool,
) ([]fkMatchedRow, error) {
	childTable, err := p.getTable(childName)
	if err != nil {
		return nil, err
	}
	childPtrs, err := p.pointers(fk.Columns)
	if err != nil {
		return nil, err
	}
	var targetTupleBuf [128]byte
	targetTuple, ok := appendOrderedTupleFromRaw(targetTupleBuf[:0], parentRawVals, nil)
	if !ok {
		return nil, nil
	}

	isPK, indexName, perm, hasIdx := childTable.meta.findChildLookupIndex(fk.Columns)
	if hasIdx && isPK {
		var pkBuf [128]byte
		pkBytes, ok := appendOrderedTupleFromRaw(pkBuf[:0], parentRawVals, perm)
		if !ok {
			return nil, nil
		}
		pkStr := byteview.String(pkBytes)
		p.trackFKSerializableRead(childName, pkStr, false)
		doc, present, err := p.effectiveDoc(childName, pkStr)
		if err != nil || !present {
			return nil, err
		}
		if existsOnly {
			return nil, errFKMatch
		}
		start := len(p.scratch.children)
		p.scratch.children = p.appendMatchRow(p.scratch.children, pkBytes, bytes.Clone(doc))
		return p.scratch.children[start:len(p.scratch.children):len(p.scratch.children)], nil
	}
	p.trackFKSerializableRead(childName, "", true)

	var matched []fkMatchedRow
	var rawBuf [store.MaxIndexColumns][]byte
	var tupleBuf [128]byte

	if p.memory != nil {
		matched, err = p.memoryChildren(ctx, childName, fk, targetTuple, existsOnly)
		if err != nil {
			return nil, err
		}
	}
	// 1. Check committed snapshot (via exact index if available, else full scan).
	snap, err := p.getSnapshot(childName)
	if err != nil {
		return nil, err
	}
	var vrt *durable.TypedTupleSchema
	if childTable.collection != nil {
		vrt = childTable.collection.TypedTupleSchema()
	}
	var vrtBuf []byte
	visitRow := func(key, doc []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if p.isKeyShadowed(childName, byteview.String(key)) {
			return nil
		}
		if vrt != nil && durable.IsTypedTuple(doc) {
			var derr error
			vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(vrtBuf[:0], vrt, doc)
			if derr != nil {
				return derr
			}
			doc = vrtBuf
		}
		if !hasIdx {
			ok, err := fkDocMatchesTuple(doc, childPtrs, nil, targetTuple, rawBuf[:0], tupleBuf[:0])
			if !ok || err != nil {
				return err
			}
		}
		if existsOnly {
			return errFKMatch
		}
		matched = p.appendMatchRow(matched, key, bytes.Clone(doc))
		return nil
	}
	if snap != nil {
		if childTable.isColumnar() {
			err := p.scanColumnarFKChildren(ctx, childName, childTable, snap, fk, parentRawVals, childPtrs, targetTuple, existsOnly, &matched)
			if err != nil {
				return nil, err
			}
		} else if hasIdx {
			var workspace durable.IndexWorkspace
			defer workspace.Release()
			masks, err := appendFKIndexMasks(snap, &workspace, nil, indexName, parentRawVals, perm)
			if err != nil {
				return nil, err
			}
			if len(masks) > 0 {
				if err := snap.RangeMasksRaw(masks, visitRow); err != nil {
					return nil, err
				}
			}
		} else if err := childTable.rangeSnapshotRaw(snap, 0, visitRow); err != nil {
			return nil, err
		}
	}

	// 2. Check tx pending overlay (skipping keys overridden by plan edits).
	childPlan := p.tablePlan(childName)
	if pending := p.txPending(childName); pending != nil && pending.count() > 0 {
		for wi := range pending.count() {
			k, m := pending.at(wi)
			if m.Remove {
				continue
			}
			if childPlan != nil && childPlan.findEditString(k) >= 0 {
				continue
			}
			ok, err := fkDocMatchesTuple(m.Document(), childPtrs, nil, targetTuple, rawBuf[:0], tupleBuf[:0])
			if err != nil {
				return nil, err
			}
			if ok {
				if existsOnly {
					return nil, errFKMatch
				}
				matched = p.appendMatchRow(matched, byteview.Bytes(k), bytes.Clone(m.Document()))
			}
		}
	}

	// 3. Check plan edits (e.g. rows inserted/updated earlier in this cascade or statement).
	if childPlan != nil && len(childPlan.edits) > 0 {
		for i := range childPlan.edits {
			ed := &childPlan.edits[i]
			if ed.remove {
				continue
			}
			ok, err := fkDocMatchesTuple(ed.newDoc, childPtrs, nil, targetTuple, rawBuf[:0], tupleBuf[:0])
			if err != nil {
				return nil, err
			}
			if ok {
				if existsOnly {
					return nil, errFKMatch
				}
				matched = p.appendMatchRow(matched, childPlan.Key(i), bytes.Clone(ed.newDoc))
			}
		}
	}

	return matched, nil
}

// validateAllFinalOutgoingFKs checks every non-removed document in the plan
// against its table's outgoing foreign keys (observing the full final plan state).
func (p *fkMutationPlan) validateAllFinalOutgoingFKs(ctx context.Context) error {
	var rawBuf [store.MaxIndexColumns][]byte
	for ti := range p.tables {
		if len(p.tables[ti].edits) == 0 {
			continue
		}
		tableName := p.tables[ti].name
		t, err := p.getTable(tableName)
		if err != nil {
			return err
		}
		if t.meta == nil || len(t.meta.ForeignKeys) == 0 {
			continue
		}
		for _, fk := range t.meta.ForeignKeys {
			childPtrs, err := p.pointers(fk.Columns)
			if err != nil {
				return err
			}
			for ei := range p.tables[ti].edits {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
				ed := &p.tables[ti].edits[ei]
				if ed.remove {
					continue
				}
				rawVals, hasNull, err := extractFKRawValues(ed.newDoc, childPtrs, rawBuf[:0])
				if err != nil {
					return err
				}
				if hasNull {
					continue
				}
				exists, err := p.parentTupleExists(fk.RefTable, fk.RefColumns, rawVals)
				if err != nil {
					return err
				}
				if !exists {
					return fkViolationError(tableName, fk.Name, fk.RefTable)
				}
			}
		}
	}
	return nil
}

// validateAllFinalUniqueConstraints checks unique indexes on every dirty table
// in the plan (necessary when cascades update child rows).
func (p *fkMutationPlan) validateAllFinalUniqueConstraints(ctx context.Context) error {
	var stagedBuf [8]stagedTxMutation
	var postBuf [8]seedDocument
	var affBuf [8]string
	for ti := range p.tables {
		if len(p.tables[ti].edits) == 0 {
			continue
		}
		tableName := p.tables[ti].name
		t, err := p.getTable(tableName)
		if err != nil {
			return err
		}
		if !t.hasUniqueIndexes() {
			continue
		}
		tp := &p.tables[ti]
		if p.tx != nil {
			st := p.tx.tables.get(tableName)
			staged := stagedBuf[:0]
			if len(tp.edits) > len(stagedBuf) {
				staged = make([]stagedTxMutation, 0, len(tp.edits))
			}
			for ei := range tp.edits {
				ed := &tp.edits[ei]
				staged = append(staged, stagedTxMutation{
					key: tp.KeyString(ei), document: ed.newDoc, remove: ed.remove,
				})
			}
			if err := validateTransactionUniqueStatement(ctx, st, staged); err != nil {
				return err
			}
		} else {
			snap, err := p.getSnapshot(tableName)
			if err != nil {
				return err
			}
			tp = &p.tables[ti]
			postimages := postBuf[:0]
			affected := affBuf[:0]
			if len(tp.edits) > len(affBuf) {
				affected = make([]string, 0, len(tp.edits))
				postimages = make([]seedDocument, 0, len(tp.edits))
			}
			for ei := range tp.edits {
				ed := &tp.edits[ei]
				k := tp.KeyString(ei)
				affected = append(affected, k)
				if !ed.remove {
					postimages = append(postimages, seedDocument{key: k, document: ed.newDoc})
				}
			}
			if len(postimages) > 0 {
				if err := validateUniqueIndexesWithSnapshot(ctx, t, t.collection.MaxKeyBytes(), t.meta.Indexes, snap, postimages, affected); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// applyToTx validates all constraints and stages every dirty table's edits into
// p.tx.tables atomically (nothing is staged if any check fails).
func (p *fkMutationPlan) applyToTx(ctx context.Context) error {
	if p.tx == nil || !p.hasDirtyTables() {
		return nil
	}
	// Ensure every dirty target table is materialized in p.tx.tables under
	// db.mu.Lock() before validation or staging (callers hold db.mu.RLock()).
	needsMat := false
	for ti := range p.tables {
		if len(p.tables[ti].edits) > 0 && p.tx.tables.get(p.tables[ti].name) == nil {
			needsMat = true
			break
		}
	}
	if needsMat {
		p.db.mu.RUnlock()
		p.db.mu.Lock()
		p.db.drainPendingConflictsLocked()
		var matErr error
		for ti := range p.tables {
			if len(p.tables[ti].edits) == 0 {
				continue
			}
			name := p.tables[ti].name
			if p.tx.tables.get(name) != nil {
				continue
			}
			layout, ok := p.tx.tableLayoutAtBegin(name)
			if !ok {
				matErr = fmt.Errorf("%w: %q", ErrTableNotFound, name)
				break
			}
			if _, err := p.tx.materializeAndAttachTable(ctx, name, layout); err != nil {
				matErr = err
				break
			}
		}
		p.db.mu.Unlock()
		p.db.mu.RLock()
		if matErr != nil {
			return matErr
		}
	}
	if err := p.validateAllFinalOutgoingFKs(ctx); err != nil {
		return err
	}
	if err := p.validateAllFinalUniqueConstraints(ctx); err != nil {
		return err
	}
	// Resolve all staged mutations across all dirty tables before mutating any txTable.
	type resolvedTableBatch struct {
		state      *txTable
		start, end int
	}
	var batchBuf [4]resolvedTableBatch
	batches := batchBuf[:0]
	var stagedBuf [8]stagedTxMutation
	stagedAll := stagedBuf[:0]
	for ti := range p.tables {
		if len(p.tables[ti].edits) == 0 {
			continue
		}
		name := p.tables[ti].name
		if _, err := p.getTable(name); err != nil {
			return err
		}
		st := p.tx.tables.get(name)
		tp := &p.tables[ti]
		start := len(stagedAll)
		for ei := range tp.edits {
			if ed := &tp.edits[ei]; !ed.stored {
				stagedAll = append(stagedAll, stagedTxMutation{
					key: tp.KeyString(ei), document: ed.newDoc, remove: ed.remove,
				})
			}
		}
		end := len(stagedAll)
		if err := p.tx.resolveStagedMutationsContext(ctx, st, stagedAll[start:end]); err != nil {
			return err
		}
		batches = append(batches, resolvedTableBatch{state: st, start: start, end: end})
	}
	for i := range batches {
		b := &batches[i]
		if err := p.tx.applyResolvedMutations(b.state, stagedAll[b.start:b.end]); err != nil {
			return err
		}
	}
	return nil
}
