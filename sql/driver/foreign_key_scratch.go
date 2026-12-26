package driver

import (
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// A pool entry belongs to a single statement, including all its cascade
// levels. Nested statements acquire independent plans. Retain only small
// containers and compiled path vectors, never documents or live schemas.
var fkPlans = sync.Pool{New: func() any {
	return &fkMutationPlan{
		snapshots: make(map[string]*durable.Snapshot),
		edits:     make(map[string]map[string]*fkPlannedEdit),
		editOrder: make(map[string][]string),
	}
}}

type fkTableScratch struct {
	edits map[string]*fkPlannedEdit
	order []string
}
type fkPathScratch struct {
	paths []string
	ptrs  []vibejson.CompiledPointer
}
type fkPlanScratch struct {
	snapshots [4]*durable.Snapshot
	single    [4][]byte

	actions  cascadeActions
	children []fkMatchedRow
	docs     [4]struct{ old, patch, rewrite []byte }
	ndocs    int
	tables   [4]fkTableScratch
	edits    [8]fkPlannedEdit
	used     int
	paths    [8]fkPathScratch
	next     uint8
	schema   *database
	wrappers []*table
	seen     sota6SeenTuples
}

func newFKMutationPlan(db *database, transaction *tx, env ExprEnv) *fkMutationPlan {
	p := fkPlans.Get().(*fkMutationPlan)
	p.db, p.tx, p.env = db, transaction, env
	return p
}

// Only autocommit snapshots enter the plan map. A transaction lends
// its own pinned view and remains responsible for closing it.
func (p *fkMutationPlan) closeSnapshots() {
	for _, s := range p.snapshots {
		if s != nil {
			_ = s.Close()
			// A closed snapshot retains scan buffers. Keep the handle only,
			// so one wide row cannot grow the shared plan pool permanently.
			*s = durable.Snapshot{}
		}
	}
	clear(p.snapshots)
}

func (p *fkMutationPlan) getSnapshot(name string) (*durable.Snapshot, error) {
	if p.tx != nil {
		if _, err := p.getTable(name); err != nil {
			return nil, err
		}
		st := p.tx.tables[name]
		if st == nil || st.truncated {
			return nil, nil
		}
		return st.snapshot, nil
	}
	if p.memory != nil {
		return nil, nil
	}
	if s, ok := p.snapshots[name]; ok {
		return s, nil
	}
	t, ok := p.db.tables[name]
	if !ok || t.collection == nil {
		p.snapshots[name] = nil
		return nil, nil
	}
	var s *durable.Snapshot
	if i := len(p.snapshots); i < len(p.scratch.snapshots) {
		slot := &p.scratch.snapshots[i]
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
	p.snapshots[name] = s
	return s, nil
}

func (p *fkMutationPlan) initEdits(name string) map[string]*fkPlannedEdit {
	var edits map[string]*fkPlannedEdit
	if i := len(p.dirtyTables); i < len(p.scratch.tables) {
		t := &p.scratch.tables[i]
		edits = t.edits
		p.editOrder[name] = t.order
	}
	if edits == nil {
		edits = make(map[string]*fkPlannedEdit)
	}
	p.edits[name] = edits
	return edits
}

func (p *fkMutationPlan) nextEdit() *fkPlannedEdit {
	s := &p.scratch
	if s.used >= len(s.edits) {
		return new(fkPlannedEdit)
	}
	s.used++
	return &s.edits[s.used-1]
}

func (p *fkMutationPlan) close() {
	p.closeSnapshots()
	p.privatePoint = false
	s := &p.scratch
	if len(p.dirtyTables) > 16 || len(s.wrappers) > 16 || cap(s.children) > 128 || cap(s.actions.rows) > 128 || cap(s.actions.statements) > 16 {
		return
	}
	for i, name := range p.dirtyTables {
		if i >= len(s.tables) {
			break
		}
		edits, order := p.edits[name], p.editOrder[name]
		if cap(order) > 128 {
			s.tables[i] = fkTableScratch{}
			continue
		}
		clear(edits)
		clear(order)
		s.tables[i] = fkTableScratch{edits, order[:0]}
	}
	clear(s.single[:])
	clear(s.children)
	s.children = s.children[:0]
	clear(s.actions.rows)
	clear(s.actions.statements)
	s.actions.rows = s.actions.rows[:0]
	s.actions.statements = s.actions.statements[:0]
	for i := range s.docs[:s.ndocs] {
		d := &s.docs[i]
		if cap(d.old) > 4096 {
			d.old = nil
		}
		if cap(d.patch) > 4096 {
			d.patch = nil
		}
		if cap(d.rewrite) > 4096 {
			d.rewrite = nil
		}
	}
	s.ndocs = 0
	clear(p.edits)
	clear(p.editOrder)
	clear(p.dirtyTables)
	p.dirtyTables = p.dirtyTables[:0]
	clear(s.edits[:s.used])
	s.used = 0
	if p.memory != nil {
		clear(s.schema.tables)
		for _, t := range s.wrappers {
			*t = table{}
		}
	}
	if cap(p.insertTape) > 512 {
		p.insertTape = nil
	}
	clear(p.insertTape[:cap(p.insertTape)])
	p.triggerOwner, p.memoryConn, p.memory, p.actions = nil, nil, nil, nil
	for i := range p.commitWritesN {
		p.commitWritesInline[i] = sota6CommitWrite{}
	}
	p.commitWritesN = 0
	p.db, p.tx, p.env, p.commitWrites = nil, nil, ExprEnv{}, nil
	fkPlans.Put(p)
}

func (p *fkMutationPlan) bindMemorySchema(tc *tempCatalog) {
	s := &p.scratch
	if s.schema == nil {
		s.schema = &database{tables: make(map[string]*table, len(tc.tables))}
	}
	p.db = s.schema
	for name, t := range tc.tables {
		i := len(p.db.tables)
		if i == len(s.wrappers) {
			s.wrappers = append(s.wrappers, new(table))
		}
		w := s.wrappers[i]
		w.meta, w.schema, w.primary, w.primaries = t.meta, t.schema, t.primary, t.primaries
		p.db.tables[name] = w
	}
}

func (p *fkMutationPlan) childLimits(t *table) (durable.Options, error) {
	if p.memory != nil {
		return tempMutationLimits(), nil
	}
	return tableMutationLimits(t)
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

type sota6SeenTuples struct {
	arena    [512]byte
	used     int
	spans    [16]struct{ off, n uint16 }
	count    int
	overflow *bytemap.Set
}

func (s *sota6SeenTuples) reset() {
	s.used = 0
	s.count = 0
	if s.overflow != nil {
		s.overflow.Reset()
	}
}

func (s *sota6SeenTuples) has(key []byte) bool {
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

func (s *sota6SeenTuples) add(key []byte) bool {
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
	edits := p.edits[t.name]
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
		for _, ed := range edits {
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
			if edits[key] != nil {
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
