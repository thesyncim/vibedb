package driver

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// Each FK owns a reverse lookup in declaration order. A slot links one
// non-null child key into its parent's list. Moving an edge never copies a
// high-degree list. Slot zero is the end marker. Retired slots are reused.
type memoryFK struct {
	paths          []vibejson.CompiledPointer
	primary        bool
	heads          *bytemap.Table[int]
	children       bytemap.Table[uint32]
	pages          []*[linksPerPage]memoryLink
	used, free     int
	scratch, spare []byte
}

// Grow by fixed pages. A high-degree insert never copies existing links.
const linksPerPage = 64

func (f *memoryFK) slot(i int) *memoryLink {
	return &f.pages[(i-1)/linksPerPage][(i-1)%linksPerPage]
}

type memoryLink struct {
	parent     []byte
	child      string
	prev, next int
}

func (f *memoryFK) reset() {
	f.heads = bytemap.NewTable[int](0)
	f.children.Reset()
	f.pages = nil
	f.used = 0
	f.free = 0
	f.scratch, f.spare = nil, nil
}

func cloneMemoryFKs(src []memoryFK) []memoryFK {
	out := slices.Clone(src)
	for i := range out {
		f := &out[i]
		f.heads = bytemap.NewTable[int](src[i].heads.Len())
		f.children = bytemap.Table[uint32]{}
		if n := src[i].children.Len(); n > 0 {
			f.children.Reserve(n)
			src[i].children.Iterate(func(key []byte, val uint32) bool {
				f.children.Put(key, val)
				return true
			})
		}
		f.pages = slices.Clone(f.pages)
		for j, page := range f.pages {
			f.pages[j] = new([linksPerPage]memoryLink)
			*f.pages[j] = *page
		}
		// Parent bytes are recycled when the last sibling moves. Give each
		// savepoint independent keys, shared only within its own sibling lists.
		src[i].heads.Iterate(func(key []byte, h int) bool {
			parent := bytes.Clone(key)
			f.heads.Put(key, h)
			for at := h; at != 0; at = f.slot(at).next {
				f.slot(at).parent = parent
			}
			return true
		})
		f.scratch, f.spare = nil, nil
	}
	return out
}

func (f *memoryFK) unlink(child string) {
	v, ok := f.children.GetString(child)
	if !ok || v == 0 {
		return
	}
	i := int(v)
	s := *f.slot(i)
	if s.prev != 0 {
		f.slot(s.prev).next = s.next
	} else if s.next == 0 {
		f.heads.Delete(s.parent)
		// No map key, sibling, or snapshot still refers to these bytes.
		if cap(s.parent) <= maxRetainedFlatInsertBuf {
			f.spare = s.parent[:0]
		}
	} else {
		f.heads.Put(s.parent, s.next)
	}
	if s.next != 0 {
		f.slot(s.next).prev = s.prev
	}
	f.children.DeleteString(child)
	*f.slot(i) = memoryLink{next: f.free}
	f.free = i
}

func (f *memoryFK) link(child string, parent []byte) {
	if v, ok := f.children.GetString(child); ok && v != 0 {
		if bytes.Equal(f.slot(int(v)).parent, parent) {
			return
		}
		f.unlink(child)
	}
	if len(parent) == 0 {
		return
	}
	h, _ := f.heads.Get(parent)
	if h == 0 {
		parent = append(f.spare, parent...)
		f.spare = nil
	} else {
		parent = f.slot(h).parent
	}
	i := f.free
	if i == 0 {
		if f.used%linksPerPage == 0 {
			f.pages = append(f.pages, new([linksPerPage]memoryLink))
		}
		f.used++
		i = f.used
	} else {
		f.free = f.slot(i).next
	}
	*f.slot(i) = memoryLink{child: child, parent: parent, next: h}
	if h != 0 {
		f.slot(h).prev = i
	}
	f.heads.Put(parent, i)
	f.children.PutString(child, uint32(i))
}

func (f *memoryFK) encode(doc []byte) error {
	var raw [store.MaxIndexColumns][]byte
	if cap(f.scratch) > maxRetainedFlatInsertBuf {
		f.scratch = nil
	}
	f.scratch = f.scratch[:0]
	values, null, err := extractFKRawValues(doc, f.paths, raw[:0])
	if err != nil || null {
		return err
	}
	var ok bool
	f.scratch, ok = appendOrderedTupleFromRaw(f.scratch, values, nil)
	if !ok {
		return ErrForeignKeyViolation
	}
	return nil
}

// The shared FK planner needs only table descriptors. Do not construct it
// for a plain statement or a single insert referencing primary keys.
func (tc *tempCatalog) fkSchema() *database {
	d := &database{tables: newNameTable[*table](tc.tables.len())}
	for name, t := range tc.tables.all {
		d.tables.set(name, t.asTableWrapper())
	}
	return d
}

func (tc *tempCatalog) initMemoryFK(name string, selfMeta *tableMeta, selfTable *tempTable, fk foreignKeyMeta) (memoryFK, *tempTable, error) {
	parentMeta := selfMeta
	parent := selfTable
	if fk.RefTable != name {
		parent = tc.tables.get(fk.RefTable)
		if parent.materialization != nil || parent.onCommit == sqlast.OnCommitDrop || parent.onCommit == sqlast.OnCommitDeleteRows {
			return memoryFK{}, nil, fmt.Errorf("%w: unstable parent %q", ErrInvalidForeignKey, fk.RefTable)
		}
		parentMeta = parent.meta
	}
	var f memoryFK
	f.primary = slices.Equal(fk.RefColumns, parentMeta.primaryKeyPointers())
	var err error
	if f.paths, err = compileFKPointers(fk.Columns); err != nil {
		return memoryFK{}, nil, err
	}
	f.reset()
	return f, parent, nil
}

func (tc *tempCatalog) prepareFKs(name string, meta *tableMeta, ct *sqlast.CreateTableStmt) ([]memoryFK, error) {
	defs := collectCreateTableForeignKeys(ct)
	if len(defs) == 0 {
		return nil, nil
	}
	fks, err := tc.fkSchema().buildForeignKeysMetaLocked(name, meta, defs)
	if err != nil {
		return nil, err
	}
	indexes := make([]memoryFK, len(fks))
	for i, fk := range fks {
		indexes[i], _, err = tc.initMemoryFK(name, meta, nil, fk)
		if err != nil {
			return nil, err
		}
	}
	meta.ForeignKeys = fks
	return indexes, nil
}

func (t *tempTable) directFKs() bool {
	for i := range t.fks {
		if !t.fks[i].primary || t.meta.ForeignKeys[i].RefTable == t.name {
			return false
		}
	}
	return true
}

func (tc *tempCatalog) checkDirectFKs(t *tempTable, doc []byte) error {
	for i := range t.fks {
		f := &t.fks[i]
		if err := f.encode(doc); err != nil {
			f.scratch = nil
			return err
		}
		ref := t.meta.ForeignKeys[i]
		if len(f.scratch) > 0 && !tc.tables.get(ref.RefTable).rows.contains(byteview.String(f.scratch)) {
			f.scratch = nil
			return fkViolationError(t.name, ref.Name, ref.RefTable)
		}
	}
	return nil
}

func (t *tempTable) unlinkFKs(key string) {
	for i := range t.fks {
		t.fks[i].unlink(key)
	}
}

func (t *tempTable) publishFKs(key string) {
	for i := range t.fks {
		f := &t.fks[i]
		f.link(key, f.scratch)
		if cap(f.scratch) > maxRetainedFlatInsertBuf {
			f.scratch = nil
		}
	}
}

func (t *tempTable) encodeAndPublishFKs(key string, doc []byte) {
	for i := range t.fks {
		// Callers validated these exact bytes against outgoing FKs.
		_ = t.fks[i].encode(doc)
	}
	t.publishFKs(key)
}

func (c *conn) memoryFKPlan() *fkMutationPlan {
	p := c.exprEnv().newFKMutationPlan(nil, nil)
	p.bindMemorySchema(c.temps)
	p.memoryConn = c
	p.memory = c.temps
	return p
}

// Validate every final tuple before publishing any cascade. Plans include
// statement-local changes, so forward self references and multi-row deletes
// are checked against the final statement state.
func (p *fkMutationPlan) commitMemory(ctx context.Context) error {
	if p.actions != nil {
		return p.applyTriggeredMemory(ctx)
	}
	return p.applyMemoryRows(ctx)
}
func (p *fkMutationPlan) applyMemoryRows(ctx context.Context) error {
	if err := p.validateMemoryRows(ctx); err != nil {
		return err
	}
	p.publishMemoryRows()
	return nil
}
func (p *fkMutationPlan) validateMemoryRows(ctx context.Context) error {
	if err := p.validateAllFinalOutgoingFKs(ctx); err != nil {
		return err
	}
	for i := range p.tables {
		if len(p.tables[i].edits) == 0 {
			continue
		}
		name := p.tables[i].name
		t := p.memory.tables.get(name)
		if !p.db.tables.get(name).hasUniqueIndexes() {
			continue
		}
		if err := p.validateUniqueOverlay(t); err != nil {
			return err
		}
	}
	return contextCheckpoint(ctx)
}
func (p *fkMutationPlan) publishMemoryRows() {
	// The fallback for dependent effects starts a transaction between
	// planning and publication. Recheck here before touching page bytes.
	private := p.privatePoint && !p.memory.inTx
	for ti := range p.tables {
		tp := &p.tables[ti]
		if len(tp.edits) == 0 {
			continue
		}
		t := p.memory.tables.get(tp.name)
		for ei := range tp.edits {
			key := tp.KeyString(ei)
			ed := &tp.edits[ei]
			if ed.remove {
				t.unlinkFKs(key)
				t.rows.remove(key)
				continue
			}
			owned, _ := t.rows.putRow(key, ed.newDoc, private)
			t.encodeAndPublishFKs(owned, ed.newDoc)
		}
	}
}

func (p *fkMutationPlan) memoryChildren(ctx context.Context, name string, fk foreignKeyMeta, tuple []byte, existsOnly bool) ([]fkMatchedRow, error) {
	t := p.memory.tables.get(name)
	for i := range t.fks {
		if t.meta.ForeignKeys[i].Name != fk.Name {
			continue
		}
		f := &t.fks[i]
		start := len(p.scratch.children)
		for slot, _ := f.heads.Get(tuple); slot != 0; slot = f.slot(slot).next {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			key := f.slot(slot).child
			if !p.isKeyShadowed(name, key) {
				if existsOnly {
					return nil, errFKMatch
				}
				p.scratch.children = p.appendMatchRow(p.scratch.children, byteview.Bytes(key), t.rows.get(key))
			}
		}
		matched := p.scratch.children[start:len(p.scratch.children):len(p.scratch.children)]
		if len(matched) > 1 {
			slices.SortFunc(matched, func(a, b fkMatchedRow) int {
				return bytes.Compare(p.matchKeyBytes(a), p.matchKeyBytes(b))
			})
		}
		return matched, nil
	}
	return nil, ErrInvalidForeignKey
}

func (p *fkMutationPlan) stageMemoryRows(ctx context.Context, t *tempTable, updates []fkRowUpdate) error {
	if len(updates) > 0 && t.incoming > 0 {
		if err := p.propagateUpdateBatch(ctx, t.name, updates, 0); err != nil {
			return err
		}
	}
	return p.commitMemory(ctx)
}

// addForeignKey installs def on next, a private clone of table bare, after
// checking every existing row against the parent. The parent's reverse
// count changes only once the constraint is valid. next replaces the live
// table when the ALTER publishes, and a transaction snapshot holds its own
// clones, so ROLLBACK removes the constraint.
func (c *conn) addMemoryForeignKey(ctx context.Context, next *tempTable, bare string, def sqlast.ForeignKeyDef) error {
	tc := c.temps
	fk, err := tc.fkSchema().buildForeignKeyMetaLocked(bare, next.meta, def, next.meta.ForeignKeys)
	if err != nil {
		return err
	}
	f, parent, err := tc.initMemoryFK(bare, next.meta, next, fk)
	if err != nil {
		return err
	}
	// Parent lookups read the live tables. A self reference sees the same
	// rows: an added column cannot be the referenced unique key.
	plan := c.memoryFKPlan()
	defer plan.close()
	var raw [store.MaxIndexColumns][]byte
	rows := 0
	for key, doc := range next.rows.all {
		if rows&1023 == 0 {
			if err = contextCheckpoint(ctx); err != nil {
				break
			}
		}
		rows++
		values, null, valueErr := extractFKRawValues(doc, f.paths, raw[:0])
		if valueErr != nil {
			err = valueErr
			break
		}
		if null {
			continue
		}
		exists, existsErr := plan.parentTupleExists(fk.RefTable, fk.RefColumns, values)
		if existsErr != nil {
			err = existsErr
			break
		}
		if !exists {
			err = fkViolationError(bare, fk.Name, fk.RefTable)
			break
		}
		if err = f.encode(doc); err != nil {
			break
		}
		f.link(key, f.scratch)
	}
	if err != nil {
		return err
	}
	f.scratch = nil
	next.meta.ForeignKeys = append(next.meta.ForeignKeys, fk)
	next.fks = append(next.fks, f)
	parent.incoming++
	return nil
}

// dropMemoryForeignKey removes the named foreign key from next and reports
// whether it existed.
func (tc *tempCatalog) dropMemoryForeignKey(next *tempTable, name string) bool {
	i := slices.IndexFunc(next.meta.ForeignKeys, func(fk foreignKeyMeta) bool { return fk.Name == name })
	if i < 0 {
		return false
	}
	ref := next.meta.ForeignKeys[i].RefTable
	next.meta.ForeignKeys = slices.Delete(next.meta.ForeignKeys, i, i+1)
	if len(next.fks) > i {
		next.fks = slices.Delete(next.fks, i, i+1)
	}
	if ref == next.name {
		next.incoming--
	} else if parent := tc.tables.get(ref); parent != nil {
		parent.incoming--
	}
	return true
}
