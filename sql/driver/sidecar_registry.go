package driver

import (
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibekit/bytemap"
)

const sidecarIndexThreshold = 4

type sidecarEntryRec[E any] struct {
	key   string
	table string
	flags uint8
	entry *E
}

type sidecarTableSpan struct {
	table string
	start uint32
	len   uint32
	split uint32 // entries [start:start+split] have flags&1 != 0; [start+split:start+len] have flags&1 == 0
	flags uint8
}

// sidecarEntrySlice is a zero-alloc read-only view over one table's sidecar
// entries inside a sidecarRegistrySnap, backed by a pointer-free []uint32
// index slice into snap.all.
type sidecarEntrySlice[E any] struct {
	all []sidecarEntryRec[E]
	ids []uint32
}

func (v sidecarEntrySlice[E]) len() int    { return len(v.ids) }
func (v sidecarEntrySlice[E]) at(i int) *E { return v.all[v.ids[i]].entry }

// sidecarRegistrySnap is an immutable RCU snapshot backed by flat slices and
// lazy pointer-free bytemap tables (created only past sidecarIndexThreshold).
type sidecarRegistrySnap[E any] struct {
	nameIdx  *bytemap.Table[uint32]
	tableIdx *bytemap.Table[uint32]
	all      []sidecarEntryRec[E]
	tables   []sidecarTableSpan
	byTable  []uint32
}

func (s *sidecarRegistrySnap[E]) findName(key string) *E {
	if s == nil {
		return nil
	}
	if s.nameIdx != nil {
		if idx, ok := s.nameIdx.GetString(key); ok {
			return s.all[idx].entry
		}
		return nil
	}
	for i := range s.all {
		if s.all[i].key == key {
			return s.all[i].entry
		}
	}
	return nil
}

func (s *sidecarRegistrySnap[E]) findTable(table string) *sidecarTableSpan {
	if s == nil {
		return nil
	}
	if s.tableIdx != nil {
		if idx, ok := s.tableIdx.GetString(table); ok {
			return &s.tables[idx]
		}
		return nil
	}
	for i := range s.tables {
		if s.tables[i].table == table {
			return &s.tables[i]
		}
	}
	return nil
}

func (s *sidecarRegistrySnap[E]) tableEntries(table string) sidecarEntrySlice[E] {
	sp := s.findTable(table)
	if sp == nil {
		return sidecarEntrySlice[E]{}
	}
	return sidecarEntrySlice[E]{all: s.all, ids: s.byTable[sp.start : sp.start+sp.len : sp.start+sp.len]}
}

func (s *sidecarRegistrySnap[E]) flaggedTableEntries(table string) sidecarEntrySlice[E] {
	sp := s.findTable(table)
	if sp == nil || sp.split == 0 {
		return sidecarEntrySlice[E]{}
	}
	return sidecarEntrySlice[E]{all: s.all, ids: s.byTable[sp.start : sp.start+sp.split : sp.start+sp.split]}
}

func (s *sidecarRegistrySnap[E]) unflaggedTableEntries(table string) sidecarEntrySlice[E] {
	sp := s.findTable(table)
	if sp == nil || sp.split == sp.len {
		return sidecarEntrySlice[E]{}
	}
	return sidecarEntrySlice[E]{all: s.all, ids: s.byTable[sp.start+sp.split : sp.start+sp.len : sp.start+sp.len]}
}

// sidecarRegistry stores sidecar index entries in one flat slice with an atomic
// RCU snapshot. Callers hold mu for writes and unlocked reads use snap.Load().
type sidecarRegistry[E any] struct {
	mu      sync.RWMutex
	snap    atomic.Pointer[sidecarRegistrySnap[E]]
	entries []sidecarEntryRec[E]
}

func (r *sidecarRegistry[E]) publishLocked() {
	if len(r.entries) == 0 {
		r.snap.Store(nil)
		return
	}
	all := make([]sidecarEntryRec[E], len(r.entries))
	copy(all, r.entries)

	var nameIdx *bytemap.Table[uint32]
	if len(all) > sidecarIndexThreshold {
		nameIdx = bytemap.NewTable[uint32](len(all))
		for i := range all {
			nameIdx.PutString(all[i].key, uint32(i))
		}
	}

	// Group entries by table with flagged (flags&1 != 0) entries first per span
	// so callers slice flagged/unflagged subsets with zero extra maps or allocs.
	var tables []sidecarTableSpan
	var tablePos bytemap.Table[uint32]
	if len(all) > sidecarIndexThreshold {
		tablePos.Reserve(len(all))
	}
	findSpan := func(table string) int {
		if tablePos.Len() > 0 {
			if idx, ok := tablePos.GetString(table); ok {
				return int(idx)
			}
			return -1
		}
		for i := range tables {
			if tables[i].table == table {
				return i
			}
		}
		return -1
	}
	for i := range all {
		rec := &all[i]
		ti := findSpan(rec.table)
		if ti < 0 {
			ti = len(tables)
			tables = append(tables, sidecarTableSpan{table: rec.table})
			if len(all) > sidecarIndexThreshold {
				tablePos.PutString(rec.table, uint32(ti))
			}
		}
		sp := &tables[ti]
		sp.len++
		sp.flags |= rec.flags
		if rec.flags&1 != 0 {
			sp.split++
		}
	}
	byTable := make([]uint32, len(all))
	var cursor uint32
	for i := range tables {
		tables[i].start = cursor
		cursor += tables[i].len
	}
	cursors := make([]uint32, len(tables)*2)
	for i, sp := range tables {
		cursors[i*2], cursors[i*2+1] = sp.start, sp.start+sp.split
	}
	for i := range all {
		ti := findSpan(all[i].table) * 2
		if all[i].flags&1 == 0 {
			ti++
		}
		byTable[cursors[ti]] = uint32(i)
		cursors[ti]++
	}

	var tableIdx *bytemap.Table[uint32]
	if len(tables) > sidecarIndexThreshold {
		tableIdx = bytemap.NewTable[uint32](len(tables))
		for i := range tables {
			tableIdx.PutString(tables[i].table, uint32(i))
		}
	}
	r.snap.Store(&sidecarRegistrySnap[E]{
		nameIdx:  nameIdx,
		tableIdx: tableIdx,
		all:      all,
		tables:   tables,
		byTable:  byTable,
	})
}

func (r *sidecarRegistry[E]) findLocked(key string) (*E, bool) {
	if snap := r.snap.Load(); snap != nil {
		e := snap.findName(key)
		return e, e != nil
	}
	for i := range r.entries {
		if r.entries[i].key == key {
			return r.entries[i].entry, true
		}
	}
	return nil, false
}

func (r *sidecarRegistry[E]) addLocked(key, table string, flags uint8, e *E) {
	for i := range r.entries {
		if r.entries[i].key == key {
			r.entries[i] = sidecarEntryRec[E]{key: key, table: table, flags: flags, entry: e}
			r.publishLocked()
			return
		}
	}
	r.entries = append(r.entries, sidecarEntryRec[E]{key: key, table: table, flags: flags, entry: e})
	r.publishLocked()
}

func (r *sidecarRegistry[E]) removeLocked(key string) *E {
	for i := range r.entries {
		if r.entries[i].key == key {
			e := r.entries[i].entry
			last := len(r.entries) - 1
			r.entries[i] = r.entries[last]
			r.entries[last] = sidecarEntryRec[E]{}
			r.entries = r.entries[:last]
			r.publishLocked()
			return e
		}
	}
	return nil
}

func (r *sidecarRegistry[E]) hasIndexName(name string) bool {
	return r != nil && r.snap.Load().findName(name) != nil
}

func (r *sidecarRegistry[E]) hasTableEntries(tableName string) bool {
	return r != nil && r.snap.Load().findTable(tableName) != nil
}

func (r *sidecarRegistry[E]) tableEntries(tableName string) sidecarEntrySlice[E] {
	if r == nil {
		return sidecarEntrySlice[E]{}
	}
	return r.snap.Load().tableEntries(tableName)
}

func (r *sidecarRegistry[E]) addEntry(key, table string, flags uint8, e *E) {
	r.mu.Lock()
	r.addLocked(key, table, flags, e)
	r.mu.Unlock()
}

func (r *sidecarRegistry[E]) removeEntry(key string) *E {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.removeLocked(key)
}

func (r *sidecarRegistry[E]) snapshotEntries() []*E {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.entries) == 0 {
		return nil
	}
	out := make([]*E, len(r.entries))
	for i := range r.entries {
		out[i] = r.entries[i].entry
	}
	return out
}

func snapshotSidecarMetas[E, M any](r *sidecarRegistry[E], read func(*E) M, cmp func(M, M) int) []M {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.entries) == 0 {
		return nil
	}
	out := make([]M, len(r.entries))
	for i := range r.entries {
		out[i] = read(r.entries[i].entry)
	}
	slices.SortFunc(out, cmp)
	return out
}

func sidecarTableGen(t *table) uint64 {
	if t != nil && t.collection != nil {
		return t.collection.Generation()
	}
	return 0
}

func sidecarVisitTableEntries[E any](r *sidecarRegistry[E], tableName string, fn func(*E)) {
	if r == nil || !r.hasTableEntries(tableName) {
		return
	}
	entries := r.tableEntries(tableName)
	for i := range entries.len() {
		fn(entries.at(i))
	}
}

func tryDropSidecarIndex[E any](d *database, r *sidecarRegistry[E], name string, persist func() error, readd func(*E), paths func(*E) []string) (bool, error) {
	if r == nil {
		return false, nil
	}
	removed := r.removeEntry(name)
	if removed == nil {
		return false, nil
	}
	if err := persist(); err != nil {
		readd(removed)
		return true, err
	}
	for _, p := range paths(removed) {
		_ = os.Remove(p)
	}
	d.advanceLayoutEpochLocked()
	return true, nil
}

func flushSidecarIndexes[E any](d *database, r *sidecarRegistry[E], tableOf func(*E) string, flush func(*E, uint64) error) error {
	if r == nil {
		return nil
	}
	var firstErr error
	for _, e := range r.snapshotEntries() {
		if err := flush(e, sidecarTableGen(d.tables.get(tableOf(e)))); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func sidecarApplyTxWrites(state *txTable, del func(string), upsert func(string, []byte)) {
	for wi := range state.writes.count() {
		k, mut := state.writes.at(wi)
		if !mut.Existed && mut.Remove {
			continue
		}
		if mut.Remove || len(mut.Document()) == 0 {
			del(k)
		} else {
			upsert(k, mut.Document())
		}
	}
}

func sidecarApplyFKEdits(tp *fkTablePlan, del func(string), upsert func(string, []byte)) {
	for i := range tp.edits {
		ed := &tp.edits[i]
		if !ed.existed && ed.remove {
			continue
		}
		k := tp.KeyString(i)
		if ed.remove || len(ed.newDoc) == 0 {
			del(k)
		} else {
			upsert(k, ed.newDoc)
		}
	}
}

func sidecarDropTableEntries[E any](r *sidecarRegistry[E], tableName string, keyOf func(*E) string, removeFiles func(*E), persist func() error) {
	if r == nil || !r.hasTableEntries(tableName) {
		return
	}
	entries := r.tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		r.removeEntry(keyOf(e))
		removeFiles(e)
	}
	_ = persist()
}

func (r *sidecarRegistry[E]) renameTable(oldName, newName string, update func(*E) string) bool {
	if r == nil || oldName == "" || newName == "" || oldName == newName {
		return false
	}
	r.mu.Lock()
	changed := false
	for i := range r.entries {
		if r.entries[i].table == oldName {
			r.entries[i].table = newName
			if update != nil {
				if newKey := update(r.entries[i].entry); newKey != "" {
					r.entries[i].key = newKey
				}
			}
			changed = true
		}
	}
	if changed {
		r.publishLocked()
	}
	r.mu.Unlock()
	return changed
}

func sidecarRenameTableEntries[E any](r *sidecarRegistry[E], oldName, newName string, update func(*E) string, persist func() error) {
	if r.renameTable(oldName, newName, update) {
		_ = persist()
	}
}

func sidecarDropColumnEntries[E any](r *sidecarRegistry[E], tableName string, match func(*E) bool, keyOf func(*E) string, removeFiles func(*E), persist func() error) {
	if r == nil || !r.hasTableEntries(tableName) {
		return
	}
	entries := r.tableEntries(tableName)
	var toDrop []*E
	for i := range entries.len() {
		e := entries.at(i)
		if match(e) {
			toDrop = append(toDrop, e)
		}
	}
	if len(toDrop) == 0 {
		return
	}
	for _, e := range toDrop {
		r.removeEntry(keyOf(e))
		removeFiles(e)
	}
	_ = persist()
}

func sidecarFindByColumn[E any](r *sidecarRegistry[E], tableName string, match func(*E) bool) *E {
	if r == nil {
		return nil
	}
	entries := r.snap.Load().tableEntries(tableName)
	for i := range entries.len() {
		e := entries.at(i)
		if match(e) {
			return e
		}
	}
	return nil
}

// sidecarMaybeFlush persists an entry when dirtyOps crosses the flush threshold.
func sidecarMaybeFlush(d *database, dirty *bool, dirtyOps *int, t *table, persist func(uint64) error) {
	if !*dirty || *dirtyOps < sidecarFlushDirtyThreshold {
		return
	}
	_ = persist(sidecarTableGen(t))
}

type sidecarOps[E any] struct {
	lock          func(*E)
	unlock        func(*E)
	del           func(*E, string)
	upsert        func(*E, string, []byte)
	rebuild       func(*E, *table) error
	markTruncated func(*E)
	after         func(*E, *table)
}

func (o sidecarOps[E]) onPutSeeds(r *sidecarRegistry[E], tableName string, t *table, seeds []seedDocument) {
	if r == nil || len(seeds) == 0 {
		return
	}
	sidecarVisitTableEntries(r, tableName, func(e *E) {
		o.lock(e)
		for i := range seeds {
			o.upsert(e, seeds[i].key, seeds[i].document)
		}
		if o.after != nil {
			o.after(e, t)
		}
		o.unlock(e)
	})
}

func (o sidecarOps[E]) onDeleteKeys(r *sidecarRegistry[E], tableName string, t *table, keys []string) {
	if r == nil || len(keys) == 0 {
		return
	}
	sidecarVisitTableEntries(r, tableName, func(e *E) {
		o.lock(e)
		for _, k := range keys {
			o.del(e, k)
		}
		if o.after != nil {
			o.after(e, t)
		}
		o.unlock(e)
	})
}

func (o sidecarOps[E]) onTxTableCommit(r *sidecarRegistry[E], tableName string, t *table, state *txTable) {
	if r == nil || state == nil {
		return
	}
	sidecarVisitTableEntries(r, tableName, func(e *E) {
		if state.truncated && o.rebuild != nil {
			_ = o.rebuild(e, t)
			o.lock(e)
			if o.markTruncated != nil {
				o.markTruncated(e)
			}
			if o.after != nil {
				o.after(e, t)
			}
			o.unlock(e)
			return
		}
		o.lock(e)
		sidecarApplyTxWrites(state, func(k string) { o.del(e, k) }, func(k string, doc []byte) { o.upsert(e, k, doc) })
		if o.after != nil {
			o.after(e, t)
		}
		o.unlock(e)
	})
}

func (o sidecarOps[E]) onFKEdits(r *sidecarRegistry[E], tableName string, t *table, tp *fkTablePlan) {
	if r == nil || tp == nil || len(tp.edits) == 0 {
		return
	}
	sidecarVisitTableEntries(r, tableName, func(e *E) {
		o.lock(e)
		sidecarApplyFKEdits(tp, func(k string) { o.del(e, k) }, func(k string, doc []byte) { o.upsert(e, k, doc) })
		if o.after != nil {
			o.after(e, t)
		}
		o.unlock(e)
	})
}

func sidecarOnTruncateTable[E any](r *sidecarRegistry[E], tableName string, t *table, reset func(*E, uint64)) {
	if r == nil {
		return
	}
	tableGen := sidecarTableGen(t)
	sidecarVisitTableEntries(r, tableName, func(e *E) {
		reset(e, tableGen)
	})
}
