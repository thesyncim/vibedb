package driver

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	fkTableIndexThreshold = 4
	fkEditIndexThreshold  = 8
)

type fkKeySpan struct {
	off uint32
	len uint32
}

// fkTablePlan holds a table's autocommit snapshot and staged edits in flat
// value slices backed by a contiguous key byte arena. It implements
// txnclock.BinaryKeys directly so conflict recording never materializes []string.
type fkTablePlan struct {
	name     string
	snapshot *durable.Snapshot
	hasSnap  bool
	editIdx  *bytemap.Table[uint32]
	edits    []fkPlannedEdit
	keyArena []byte
	keySpans []fkKeySpan
}

// Len returns the number of staged edits for this table.
func (tp *fkTablePlan) Len() int { return len(tp.edits) }

// Key returns the raw key bytes for edit i (valid until the plan mutates or closes).
func (tp *fkTablePlan) Key(i int) []byte {
	sp := tp.keySpans[i]
	end := sp.off + sp.len
	return tp.keyArena[sp.off:end:end]
}

// KeyString returns a borrowed string view of edit i's key bytes.
func (tp *fkTablePlan) KeyString(i int) string {
	return byteview.String(tp.Key(i))
}

func (tp *fkTablePlan) findEdit(key []byte) int {
	if tp.editIdx != nil && tp.editIdx.Len() > 0 {
		if idx, ok := tp.editIdx.Get(key); ok {
			return int(idx)
		}
		return -1
	}
	for i, sp := range tp.keySpans {
		if int(sp.len) == len(key) && bytes.Equal(tp.keyArena[sp.off:sp.off+sp.len], key) {
			return i
		}
	}
	return -1
}

func (tp *fkTablePlan) findEditString(key string) int {
	if tp.editIdx != nil && tp.editIdx.Len() > 0 {
		if idx, ok := tp.editIdx.GetString(key); ok {
			return int(idx)
		}
		return -1
	}
	for i, sp := range tp.keySpans {
		if int(sp.len) == len(key) && string(tp.keyArena[sp.off:sp.off+sp.len]) == key {
			return i
		}
	}
	return -1
}

func (tp *fkTablePlan) resetBuffers() {
	tp.name = ""
	tp.hasSnap = false
	if tp.editIdx != nil {
		if tp.editIdx.SlotCount() > 256 {
			tp.editIdx = nil
		} else {
			tp.editIdx.Reset()
		}
	}
	tp.edits = memlife.ResetSlice(tp.edits, 128)
	tp.keySpans = memlife.ReuseCap(tp.keySpans, 128)
	tp.keyArena = memlife.ReuseBytes(tp.keyArena, 4096)
}

func (tp *fkTablePlan) upsertEdit(key []byte, oldDoc, newDoc []byte, remove, existed, stored bool) {
	if idx := tp.findEdit(key); idx >= 0 {
		ed := &tp.edits[idx]
		ed.newDoc = newDoc
		ed.remove = remove
		ed.stored = stored
		return
	}
	newIdx := len(tp.edits)
	if newIdx == fkEditIndexThreshold {
		if tp.editIdx == nil {
			tp.editIdx = bytemap.NewTable[uint32](fkEditIndexThreshold * 2)
		}
		tp.editIdx.Reserve(newIdx + 1)
		for i := range newIdx {
			tp.editIdx.Put(tp.Key(i), uint32(i))
		}
	}
	off := uint32(len(tp.keyArena))
	tp.keyArena = append(tp.keyArena, key...)
	tp.keySpans = append(tp.keySpans, fkKeySpan{off: off, len: uint32(len(key))})
	tp.edits = append(tp.edits, fkPlannedEdit{
		oldDoc:  oldDoc,
		newDoc:  newDoc,
		remove:  remove,
		existed: existed,
		stored:  stored,
	})
	if tp.editIdx != nil && tp.editIdx.Len() > 0 {
		tp.editIdx.Put(key, uint32(newIdx))
	}
}

// A pool entry belongs to a single statement, including all its cascade
// levels. Nested statements acquire independent plans. Retain only small
// containers and compiled path vectors, never documents or live schemas.
var fkPlans = memlife.NewPool[fkMutationPlan](func() *fkMutationPlan {
	p := &fkMutationPlan{}
	p.tables = p.scratch.tablesInline[:0]
	return p
}, (*fkMutationPlan).resetForPool)

type fkPathScratch struct {
	paths []string
	ptrs  []vibejson.CompiledPointer
}

type fkPlanScratch struct {
	tablesInline [4]fkTablePlan
	snapshots    [4]*durable.Snapshot
	single       [4][]byte

	actions      cascadeActions
	children     []fkMatchedRow
	matchKeys    []byte
	docs         [4]struct{ old, patch, rewrite []byte }
	ndocs        int
	paths        [8]fkPathScratch
	next         uint8
	schema       *database
	wrappers     []*table
	seen         fkTupleSet
	columnarKeys durable.ColumnarKeys
	fkColSpec    columnarFKSpec
}

func (env ExprEnv) newFKMutationPlan(db *database, transaction *tx) *fkMutationPlan {
	p := fkPlans.Get()
	p.db, p.tx, p.env = db, transaction, env
	return p
}

func (p *fkMutationPlan) tablePlan(name string) *fkTablePlan {
	if p.tableIdx != nil && p.tableIdx.Len() > 0 {
		if idx, ok := p.tableIdx.GetString(name); ok {
			return &p.tables[idx]
		}
		return nil
	}
	for i := range p.tables {
		if p.tables[i].name == name {
			return &p.tables[i]
		}
	}
	return nil
}

func (p *fkMutationPlan) ensureTablePlan(name string) *fkTablePlan {
	if tp := p.tablePlan(name); tp != nil {
		return tp
	}
	idx := len(p.tables)
	if idx == fkTableIndexThreshold {
		if p.tableIdx == nil {
			p.tableIdx = bytemap.NewTable[uint32](fkTableIndexThreshold * 2)
		}
		for i := range idx {
			p.tableIdx.PutString(p.tables[i].name, uint32(i))
		}
	}
	if idx < cap(p.tables) {
		p.tables = p.tables[:idx+1]
		p.tables[idx].name = name
	} else {
		p.tables = append(p.tables, fkTablePlan{name: name})
	}
	if p.tableIdx != nil && p.tableIdx.Len() > 0 {
		p.tableIdx.PutString(name, uint32(idx))
	}
	return &p.tables[idx]
}

func (p *fkMutationPlan) tableEditsLen(name string) int {
	if tp := p.tablePlan(name); tp != nil {
		return len(tp.edits)
	}
	return 0
}

func (p *fkMutationPlan) hasDirtyTables() bool {
	for i := range p.tables {
		if len(p.tables[i].edits) > 0 {
			return true
		}
	}
	return false
}

func (p *fkMutationPlan) matchKeyBytes(row fkMatchedRow) []byte {
	end := row.keyOff + row.keyLen
	return p.scratch.matchKeys[row.keyOff:end:end]
}

func (p *fkMutationPlan) appendMatchRow(dst []fkMatchedRow, key, doc []byte) []fkMatchedRow {
	off := uint32(len(p.scratch.matchKeys))
	p.scratch.matchKeys = append(p.scratch.matchKeys, key...)
	return append(dst, fkMatchedRow{
		keyOff: off,
		keyLen: uint32(len(key)),
		doc:    doc,
	})
}

// Only autocommit snapshots enter the plan table list. A transaction lends
// its own pinned view and remains responsible for closing it.
func (p *fkMutationPlan) closeSnapshots() {
	for i := range p.tables {
		tp := &p.tables[i]
		if s := tp.snapshot; s != nil {
			_ = s.Close()
			// A closed snapshot retains scan buffers. Keep the handle only,
			// so one wide row cannot grow the shared plan pool permanently.
			*s = durable.Snapshot{}
			if i < len(p.scratch.snapshots) {
				p.scratch.snapshots[i] = s
			}
			tp.snapshot = nil
		}
		tp.hasSnap = false
	}
}

func (p *fkMutationPlan) getSnapshot(name string) (*durable.Snapshot, error) {
	if p.tx != nil {
		if st := p.tx.tables.get(name); st != nil {
			if st.truncated {
				return nil, nil
			}
			return st.snapshot, nil
		}
		if p.tx.isolation == IsolationReadCommitted {
			// Lease a plan-local snapshot closed by p.close() without mutating
			// p.tx.tables or calling conflicts.begin() under db.mu.RLock().
			layout, ok := p.tx.tableLayoutAtBegin(name)
			if !ok {
				return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
			}
			if cur := p.db.tables.get(name); cur == nil || cur != layout.incarnation {
				return nil, fmt.Errorf("%w: table %q was dropped or replaced during a READ COMMITTED transaction", ErrTransactionConflict, name)
			}
		} else {
			if _, err := p.getTable(name); err != nil {
				return nil, err
			}
			st := p.tx.tables.get(name)
			if st == nil || st.truncated {
				return nil, nil
			}
			return st.snapshot, nil
		}
	}
	if p.memory != nil {
		return nil, nil
	}
	tp := p.ensureTablePlan(name)
	if tp.hasSnap {
		return tp.snapshot, nil
	}
	t, ok := p.db.tables.find(name)
	if !ok || t.collection == nil {
		tp.snapshot = nil
		tp.hasSnap = true
		return nil, nil
	}
	idx := len(p.tables) - 1
	for i := range p.tables {
		if &p.tables[i] == tp {
			idx = i
			break
		}
	}
	var s *durable.Snapshot
	if idx < len(p.scratch.snapshots) {
		slot := &p.scratch.snapshots[idx]
		if *slot == nil {
			*slot = new(durable.Snapshot)
		}
		s = *slot
	} else {
		s = new(durable.Snapshot)
	}
	if err := t.collection.SnapshotLatestInto(s); err != nil {
		return nil, err
	}
	tp.snapshot = s
	tp.hasSnap = true
	return s, nil
}

func (p *fkMutationPlan) close() {
	p.closeSnapshots()
	fkPlans.Put(p)
}

func (p *fkMutationPlan) resetForPool() bool {
	p.privatePoint = false
	s := &p.scratch
	s.columnarKeys.Reset()
	if len(p.tables) > 16 || len(s.wrappers) > 16 || cap(s.children) > 128 || cap(s.matchKeys) > 4096 || cap(s.actions.rows) > 128 || cap(s.actions.statements) > 16 || cap(s.wrappers) > 32 {
		return false
	}
	for i := range p.tables {
		p.tables[i].resetBuffers()
	}
	if cap(p.tables) > len(s.tablesInline) {
		clear(s.tablesInline[:])
	}
	if cap(p.tables) > 16 {
		p.tables = s.tablesInline[:0]
	} else {
		p.tables = p.tables[:0]
	}
	if p.tableIdx != nil {
		p.tableIdx.Reset()
	}
	clear(s.single[:])
	s.children = memlife.ResetSlice(s.children[:cap(s.children)], 128)
	s.matchKeys = memlife.ReuseBytes(s.matchKeys, 4096)
	s.actions.rows = memlife.ResetSlice(s.actions.rows[:cap(s.actions.rows)], 128)
	s.actions.statements = memlife.ResetSlice(s.actions.statements[:cap(s.actions.statements)], 16)
	s.seen = fkTupleSet{}
	for i := range s.docs[:s.ndocs] {
		d := &s.docs[i]
		d.old = memlife.ReuseBytes(d.old, 4096)
		d.patch = memlife.ReuseBytes(d.patch, 4096)
		d.rewrite = memlife.ReuseBytes(d.rewrite, 4096)
	}
	s.ndocs = 0
	if p.memory != nil {
		s.schema.tables.reset()
		for _, t := range s.wrappers {
			*t = table{}
		}
	}
	if cap(p.insertTape) > 512 {
		p.insertTape = nil
	}
	clear(p.insertTape[:cap(p.insertTape)])
	p.triggerOwner, p.memoryConn, p.memory, p.actions = nil, nil, nil, nil
	clear(p.commitInline[:])
	p.commitTables = nil
	p.db, p.tx, p.env = nil, nil, ExprEnv{}
	return true
}

func (p *fkMutationPlan) bindMemorySchema(tc *tempCatalog) {
	s := &p.scratch
	if s.schema == nil {
		s.schema = &database{tables: newNameTable[*table](tc.tables.len())}
	}
	p.db = s.schema
	for name, t := range tc.tables.all {
		i := p.db.tables.len()
		if i == len(s.wrappers) {
			s.wrappers = append(s.wrappers, new(table))
		}
		w := s.wrappers[i]
		w.meta, w.schema, w.primary, w.primaries = t.meta, t.schema, t.primary, t.primaries
		p.db.tables.set(name, w)
	}
}

func (p *fkMutationPlan) childLimits(t *table) (durable.Options, error) {
	if p.memory != nil {
		return tempMutationLimits(), nil
	}
	return t.mutationLimits()
}

func (p *fkMutationPlan) pointers(paths []string) ([]vibejson.CompiledPointer, error) {
	s := &p.scratch
	for i := range s.paths {
		if slices.Equal(s.paths[i].paths, paths) {
			return s.paths[i].ptrs, nil
		}
	}
	size := 0
	for _, path := range paths {
		size += len(path)
	}
	if size > 512 || len(paths) > 8 {
		return compileFKPointers(paths)
	}
	owned := make([]string, len(paths))
	for i, path := range paths {
		owned[i] = strings.Clone(path)
	}
	ptrs, err := compileFKPointers(owned)
	if err == nil {
		s.paths[int(s.next)%len(s.paths)] = fkPathScratch{owned, ptrs}
		s.next++
	}
	return ptrs, err
}

type fkTupleSet struct {
	arena    [512]byte
	used     int
	spans    [16]struct{ off, n uint16 }
	count    int
	overflow *bytemap.Set
}

func (s *fkTupleSet) reset() {
	s.used = 0
	s.count = 0
	if s.overflow != nil {
		s.overflow.Reset()
	}
}

func (s *fkTupleSet) has(key []byte) bool {
	for i := range s.count {
		sp := s.spans[i]
		if int(sp.n) == len(key) && string(s.arena[sp.off:sp.off+sp.n]) == byteview.String(key) {
			return true
		}
	}
	if s.overflow != nil {
		return s.overflow.Has(key)
	}
	return false
}

func (s *fkTupleSet) add(key []byte) bool {
	if s.has(key) {
		return false
	}
	if s.count < len(s.spans) && len(key) <= len(s.arena)-s.used {
		off := s.used
		copy(s.arena[off:], key)
		s.spans[s.count] = struct{ off, n uint16 }{uint16(off), uint16(len(key))}
		s.used += len(key)
		s.count++
		return true
	}
	if s.overflow == nil {
		s.overflow = bytemap.NewSet(16)
	}
	s.overflow.Add(key)
	return true
}

// Only changed tuples can introduce a duplicate. Compare them with each
// other and the untouched rows, skipping all old keys to allow swaps.
func (p *fkMutationPlan) validateUniqueOverlay(t *tempTable) error {
	tp := p.tablePlan(t.name)
	if tp == nil || len(tp.edits) == 0 {
		return nil
	}
	seen := &p.scratch.seen
	defer func() {
		if seen.overflow != nil && seen.overflow.Len() > 4096 {
			seen.overflow = nil
		}
		seen.reset()
	}()
	for _, idx := range t.meta.Indexes {
		if !idx.Unique {
			continue
		}
		ptrs, err := p.pointers(idx.Paths)
		if err != nil {
			return err
		}
		index := compiledUniqueIndex{name: idx.Name, paths: ptrs}
		if seen.overflow != nil && seen.overflow.Len() > 4096 {
			seen.overflow = nil
		}
		seen.reset()
		var single []byte
		var first [128]byte
		var buf [128]byte
		scratch := buf[:0]
		for i := range tp.edits {
			ed := &tp.edits[i]
			if ed.remove {
				continue
			}
			var participates bool
			scratch, participates, err = appendUniqueTupleKey(scratch[:0], ed.newDoc, index)
			if err != nil {
				return err
			}
			if !participates {
				continue
			}
			if single == nil {
				single = append(first[:0], scratch...)
				continue
			}
			if slices.Equal(single, scratch) || !seen.add(scratch) {
				return fmt.Errorf("%w: index %q on table %q", ErrUniqueConstraint, idx.Name, t.name)
			}
		}
		if single == nil {
			continue
		}
		for key, doc := range t.rows.all {
			if tp.findEditString(key) >= 0 {
				continue
			}
			var participates bool
			scratch, participates, err = appendUniqueTupleKey(scratch[:0], doc, index)
			if err != nil {
				return err
			}
			if !participates {
				continue
			}
			if slices.Equal(single, scratch) || seen.has(scratch) {
				return fmt.Errorf("%w: index %q on table %q", ErrUniqueConstraint, idx.Name, t.name)
			}
		}
	}
	return nil
}
