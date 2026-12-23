package store

import (
	"errors"
	"fmt"
	"hash/maphash"
	"math/bits"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/storekey"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Multi-table write (Memory / heap profile).
//
// A single [Table.Put] or [Table.Delete] publishes through one atomic
// state pointer under that table's writer lock. Applying the same idea to
// several tables one after another does not compose into one database
// transaction: a [Database.Snapshot] that interleaves the stores can observe a
// partial member set. UpdateTables closes that window by staging every
// participant's entry set first, then holding every participant writer in the
// catalog's global name order while flipping all published-state pointers
// inside the hold — the write dual of [Database.Snapshot]'s lock protocol.
//
// There is no durability dimension. Bounded admission mirrors the durable
// engine's zero-value batch defaults (per-participant document and byte
// ceilings, and a hard table-count cap).

var (
	// ErrBatchTooLarge reports a per-table staged set that exceeds the
	// heap transaction admission bound. Nothing was published.
	ErrBatchTooLarge = errors.New("vibedb: table write batch exceeds configured bound")
	// ErrBatchClosed reports use of a WriteBatch after the UpdateTables
	// that owns it returned.
	ErrBatchClosed = errors.New("vibedb: table write batch is no longer active")
	// ErrTxnTooLarge reports a multi-table apply that exceeds a
	// cross-target bound (table count). Nothing was staged.
	ErrTxnTooLarge = errors.New("vibedb: database transaction exceeds a bounded limit")
	// ErrTxnTable reports a nil target, an unnamed table, a
	// duplicate name, or a DatabaseBatch.Table name outside the
	// target set.
	ErrTxnTable = errors.New("vibedb: invalid database transaction participant")
)

const (
	// defaultHeapMaxBatchDocuments mirrors durable's zero-value
	// MaxBatchDocuments (store.MaxChunkDocuments).
	defaultHeapMaxBatchDocuments = MaxChunkDocuments
	// defaultHeapMaxKeyBytes mirrors the durable / facade zero-value key bound
	// used only to size the default batch-byte budget.
	defaultHeapMaxKeyBytes = 256
	// defaultHeapBatchValueBytes mirrors durable's defaultBatchValueBytes.
	defaultHeapBatchValueBytes = 16 << 20
	// defaultHeapMaxBatchBytes mirrors durable's zero-value MaxBatchBytes:
	// one maximum-size key per batch document plus the default value budget.
	defaultHeapMaxBatchBytes = defaultHeapMaxBatchDocuments*defaultHeapMaxKeyBytes +
		defaultHeapBatchValueBytes
	// defaultHeapMaxTxnTables mirrors durable.TxnLimits' default
	// MaxTables.
	defaultHeapMaxTxnTables = 16
	// defaultHeapBatchPositionSlots sizes the initial flat noscan open-addressed
	// key-position table once a batch holds two distinct keys. Power-of-two sizing
	// keeps probing branch-light and avoids map/string allocations per key.
	defaultHeapBatchPositionSlots = 16
	// Upper bounds for detached WriteBatch staging buffers returned to the pool
	// so unusually large transactions never pin oversized slices across commits.
	writeBatchPoolMaxEntries  = 64
	writeBatchPoolMaxPosTable = 128
	writeBatchPoolMaxKeys     = 16 << 10
	writeBatchPoolMaxValues   = 64 << 10
)

type writeBatchBuf struct {
	entries  []writeBatchEntry
	posTable []int32 // invariant: all zeros while in the pool
	keys     []byte
	values   []byte
}

var writeBatchBufPool = sync.Pool{
	New: func() any {
		return &writeBatchBuf{}
	},
}

// WriteBatch accumulates the mutations one target contributes to an
// UpdateTables apply. Keys are deduplicated as they arrive; keys and
// documents are copied into the batch so the caller may reuse its buffers as
// soon as a method returns. Document syntax and schema are validated when the
// batch is applied under the writer lock, matching [Table.Put].
type WriteBatch struct {
	collection   *Table
	buf          *writeBatchBuf
	entries      []writeBatchEntry
	posTable     []int32 // 1-based index into entries; 0 means empty
	keys         []byte
	values       []byte
	posSeed      maphash.Seed
	maxDocuments int
	maxBytes     int
	active       bool
	pooled       bool
	posActive    bool
}

type writeBatchEntry struct {
	keyOffset, keyLength     int
	valueOffset, valueLength int
	remove                   bool
}

func (b *WriteBatch) keyView(entry writeBatchEntry) string {
	return byteview.String(b.keys[entry.keyOffset : entry.keyOffset+entry.keyLength])
}

func (b *WriteBatch) keyBytes(entry writeBatchEntry) []byte {
	return b.keys[entry.keyOffset : entry.keyOffset+entry.keyLength]
}

func (b *WriteBatch) value(entry writeBatchEntry) []byte {
	return b.values[entry.valueOffset : entry.valueOffset+entry.valueLength]
}

func (b *WriteBatch) reset() {
	b.entries = b.entries[:0]
	b.keys = b.keys[:0]
	b.values = b.values[:0]
	if b.posActive {
		clear(b.posTable)
		b.posActive = false
	}
}

func (b *WriteBatch) attachPoolBuf() {
	if b.buf != nil || !b.pooled {
		return
	}
	buf := writeBatchBufPool.Get().(*writeBatchBuf)
	b.buf = buf
	b.entries = buf.entries[:0]
	b.keys = buf.keys[:0]
	b.values = buf.values[:0]
	b.posTable = buf.posTable
	b.posActive = false
}

func (b *WriteBatch) close() {
	b.active = false
	if b.buf != nil {
		buf := b.buf
		b.buf = nil
		if cap(b.entries) <= writeBatchPoolMaxEntries {
			buf.entries = b.entries[:0]
		} else {
			buf.entries = nil
		}
		if cap(b.keys) <= writeBatchPoolMaxKeys {
			buf.keys = b.keys[:0]
		} else {
			buf.keys = nil
		}
		if cap(b.values) <= writeBatchPoolMaxValues {
			buf.values = b.values[:0]
		} else {
			buf.values = nil
		}
		if cap(b.posTable) <= writeBatchPoolMaxPosTable {
			if b.posActive {
				clear(b.posTable)
			}
			buf.posTable = b.posTable
		} else {
			buf.posTable = nil
		}
		writeBatchBufPool.Put(buf)
	}
	b.entries = nil
	b.keys = nil
	b.values = nil
	b.posTable = nil
	b.posActive = false
}

// Len reports how many distinct keys the batch will mutate.
func (b *WriteBatch) Len() int {
	if b == nil {
		return 0
	}
	return len(b.entries)
}

// Put records key with src. It reports ErrBatchTooLarge or ErrBatchClosed
// immediately; malformed JSON and schema violations are reported when the
// owning UpdateTables applies the batch.
func (b *WriteBatch) Put(key string, src []byte) error {
	if b == nil || !b.active {
		return ErrBatchClosed
	}
	return b.record(key, src, false)
}

// Delete records the removal of key. Removing a key the table does not
// hold is not an error and publishes nothing for it.
func (b *WriteBatch) Delete(key string) error {
	if b == nil || !b.active {
		return ErrBatchClosed
	}
	return b.record(key, nil, true)
}

// positionOf resolves a staged key to its entry. The position table exists
// only once a batch holds two distinct keys; at most one entry compares
// directly (a no-alloc byte compare), so single-key commits — the common
// transaction — never buy index storage while repeat-key replacement keeps
// exact deduplication semantics with zero string or pointer allocations.
func (b *WriteBatch) positionOf(key string) (int, bool) {
	if len(b.entries) == 0 {
		return 0, false
	}
	if len(b.entries) == 1 {
		if b.keyView(b.entries[0]) == key {
			return 0, true
		}
		return 0, false
	}
	mask := uint64(len(b.posTable) - 1)
	slot := maphash.String(b.posSeed, key) & mask
	for {
		idx := b.posTable[slot]
		if idx == 0 {
			return 0, false
		}
		at := int(idx - 1)
		if b.keyView(b.entries[at]) == key {
			return at, true
		}
		slot = (slot + 1) & mask
	}
}

func (b *WriteBatch) posInsert(key string, index int) {
	mask := uint64(len(b.posTable) - 1)
	slot := maphash.String(b.posSeed, key) & mask
	for b.posTable[slot] != 0 {
		slot = (slot + 1) & mask
	}
	b.posTable[slot] = int32(index + 1)
}

func (b *WriteBatch) growPosTable(size int) {
	if cap(b.posTable) >= size {
		b.posTable = b.posTable[:size]
		clear(b.posTable)
	} else {
		b.posTable = make([]int32, size)
	}
	b.posActive = true
	for i := range b.entries {
		b.posInsert(b.keyView(b.entries[i]), i)
	}
}

func (b *WriteBatch) record(key string, src []byte, remove bool) error {
	if len(b.entries) == 0 && b.pooled && b.buf == nil {
		b.attachPoolBuf()
	}
	if at, exists := b.positionOf(key); exists {
		old := b.entries[at]
		usedBytes := int64(len(b.keys)) + int64(len(b.values)) - int64(old.valueLength)
		if int64(len(src)) > int64(b.maxBytes)-usedBytes {
			return ErrBatchTooLarge
		}
		b.replaceValue(at, src)
		b.entries[at].remove = remove
		return nil
	}
	if len(b.entries) >= b.maxDocuments {
		return ErrBatchTooLarge
	}
	usedBytes := int64(len(b.keys)) + int64(len(b.values))
	if int64(len(key)) > int64(b.maxBytes)-usedBytes ||
		int64(len(src)) > int64(b.maxBytes)-usedBytes-int64(len(key)) {
		return ErrBatchTooLarge
	}
	entry := writeBatchEntry{
		keyOffset: len(b.keys), keyLength: len(key),
		valueOffset: len(b.values), valueLength: len(src), remove: remove,
	}
	b.keys = append(b.keys, key...)
	b.values = append(b.values, src...)
	b.entries = append(b.entries, entry)
	if len(b.entries) > 1 {
		if len(b.entries) == 2 {
			b.posSeed = maphash.MakeSeed()
			if len(b.posTable) < defaultHeapBatchPositionSlots {
				if cap(b.posTable) >= defaultHeapBatchPositionSlots {
					b.posTable = b.posTable[:defaultHeapBatchPositionSlots]
				} else {
					b.posTable = make([]int32, defaultHeapBatchPositionSlots)
				}
			}
			b.posActive = true
			b.posInsert(b.keyView(b.entries[0]), 0)
			b.posInsert(b.keyView(b.entries[1]), 1)
		} else if len(b.entries)*2 > len(b.posTable) {
			b.growPosTable(len(b.posTable) * 2)
		} else {
			b.posInsert(b.keyView(entry), len(b.entries)-1)
		}
	}
	return nil
}

func (b *WriteBatch) replaceValue(at int, src []byte) {
	entry := &b.entries[at]
	start := entry.valueOffset
	oldEnd := start + entry.valueLength
	delta := len(src) - entry.valueLength
	if delta > 0 {
		oldLength := len(b.values)
		b.values = slices.Grow(b.values, delta)
		b.values = b.values[:oldLength+delta]
		copy(b.values[oldEnd+delta:], b.values[oldEnd:oldLength])
	} else if delta < 0 {
		copy(b.values[start+len(src):], b.values[oldEnd:])
		clear(b.values[len(b.values)+delta:])
		b.values = b.values[:len(b.values)+delta]
	}
	copy(b.values[start:start+len(src)], src)
	for i := range b.entries {
		if i != at && b.entries[i].valueOffset >= oldEnd {
			b.entries[i].valueOffset += delta
		}
	}
	entry.valueLength = len(src)
}

// DatabaseBatch is the per-apply staging handle passed to UpdateTables.
// Table returns the WriteBatch for a target name.
type DatabaseBatch struct {
	// batches is ordered by table.name (capped at
	// defaultHeapMaxTxnTables = 16), so lookups need no map allocation.
	batches []WriteBatch
}

// Table returns the target WriteBatch for name.
func (b *DatabaseBatch) Table(name string) (*WriteBatch, error) {
	if b == nil {
		return nil, ErrTxnTable
	}
	if len(b.batches) <= 4 {
		for i := range b.batches {
			if b.batches[i].collection != nil && b.batches[i].collection.name == name {
				return &b.batches[i], nil
			}
		}
		return nil, fmt.Errorf("%w: %q", ErrTxnTable, name)
	}
	lo, hi := 0, len(b.batches)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if b.batches[mid].collection.name < name {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(b.batches) && b.batches[lo].collection.name == name {
		return &b.batches[lo], nil
	}
	return nil, fmt.Errorf("%w: %q", ErrTxnTable, name)
}

// UpdateTables stages per-table entry sets via fn, then holds every
// target writer in catalog name order and flips all published-state
// pointers inside that hold. A concurrent [Database.Snapshot] cut therefore
// observes each transaction all-or-nothing across the target set.
// Single-table [Table.Snapshot] readers may observe an individual
// table before or after its flip — the same promise [Table.Put]
// always made.
//
// targets must be non-nil, catalog-named tables with distinct names.
// An empty target list runs fn against an empty batch set and publishes
// nothing. fn nil is refused. Exceeding the per-target batch bound or the
// target-count cap refuses before any writer is taken.
func UpdateTables(targets []*Table, fn func(*DatabaseBatch) error) error {
	if fn == nil {
		return errors.New("vibedb: UpdateTables requires a function")
	}
	var orderedBuf [defaultHeapMaxTxnTables]*Table
	ordered, err := orderTxnTableRefs(orderedBuf[:0], targets)
	if err != nil {
		return err
	}
	if len(ordered) > defaultHeapMaxTxnTables {
		return fmt.Errorf(
			"%w: more than %d tables",
			ErrTxnTooLarge, defaultHeapMaxTxnTables,
		)
	}

	var batches []WriteBatch
	if len(ordered) != 0 {
		batches = make([]WriteBatch, len(ordered))
		for i, collection := range ordered {
			batches[i] = WriteBatch{
				collection:   collection,
				active:       true,
				pooled:       true,
				maxDocuments: defaultHeapMaxBatchDocuments,
				maxBytes:     defaultHeapMaxBatchBytes,
			}
		}
	}
	batch := DatabaseBatch{batches: batches}
	defer closeHeapWriteBatches(batches)

	if err := fn(&batch); err != nil {
		return err
	}

	dirty := false
	for i := range batches {
		if batches[i].Len() > 0 {
			dirty = true
			break
		}
	}
	if !dirty {
		return nil
	}

	for i := range batches {
		batches[i].collection.mu.Lock()
	}
	defer func() {
		for i := len(batches) - 1; i >= 0; i-- {
			batches[i].collection.mu.Unlock()
		}
	}()

	var plannedBuf [defaultHeapMaxTxnTables]heapTxnPublish
	planned := plannedBuf[:0]
	for i := range batches {
		wb := &batches[i]
		if wb.Len() == 0 {
			continue
		}
		pub, err := wb.collection.planWriteBatchLocked(wb)
		if err != nil {
			return err
		}
		if pub.next == nil {
			continue
		}
		planned = append(planned, pub)
	}
	// Publication is infallible once every participant has a planned next
	// state: side effects and pointer flips run under the held writers.
	for i := range planned {
		planned[i].collection.publishWriteBatchLocked(&planned[i])
	}
	return nil
}

// Update is the catalog-owned convenience form of UpdateTables. It copies
// the currently cataloged table set under the catalog read lock, releases
// that lock before calling fn, and uses the captured set as the targets in
// the same staging and publication protocol.
func (d *Database) Update(fn func(*DatabaseBatch) error) error {
	if d == nil {
		return ErrTxnTable
	}
	if fn == nil {
		return errors.New("vibedb: Database.Update requires a function")
	}
	var targetsBuf [defaultHeapMaxTxnTables]*Table
	dir := d.dir.Load()
	if dir == nil || len(dir.ordered) == 0 {
		var batch DatabaseBatch
		return fn(&batch)
	}
	var targets []*Table
	if len(dir.ordered) <= len(targetsBuf) {
		targets = targetsBuf[:0]
	} else {
		targets = make([]*Table, 0, len(dir.ordered))
	}
	for _, entry := range dir.ordered {
		targets = append(targets, entry.table)
	}
	return UpdateTables(targets, fn)
}

func orderTxnTableRefs(dst []*Table, targets []*Table) ([]*Table, error) {
	if len(targets) == 0 {
		return nil, nil
	}
	// A lone target is already ordered, distinct, and needs no
	// copied slice, sort, or dedup set: the per-commit scaffolding below
	// exists for the multi-table case only.
	if len(targets) == 1 {
		only := targets[0]
		if only == nil {
			return nil, fmt.Errorf("%w: nil table", ErrTxnTable)
		}
		if only.name == "" {
			return nil, fmt.Errorf("%w: unnamed table", ErrTxnTable)
		}
		return append(dst[:0], only), nil
	}
	ordered := append(dst[:0], targets...)
	if len(ordered) == 2 {
		a, b := ordered[0], ordered[1]
		if a == nil || b == nil {
			return nil, fmt.Errorf("%w: nil table", ErrTxnTable)
		}
		if a.name == "" || b.name == "" {
			return nil, fmt.Errorf("%w: unnamed table", ErrTxnTable)
		}
		if a.name == b.name {
			return nil, fmt.Errorf("%w: duplicate name %q", ErrTxnTable, a.name)
		}
		if a.name > b.name {
			ordered[0], ordered[1] = b, a
		}
		return ordered, nil
	}
	slices.SortFunc(ordered, func(a, b *Table) int {
		if a == nil && b == nil {
			return 0
		}
		if a == nil {
			return -1
		}
		if b == nil {
			return 1
		}
		return strings.Compare(a.name, b.name)
	})
	for i, collection := range ordered {
		if collection == nil {
			return nil, fmt.Errorf("%w: nil table", ErrTxnTable)
		}
		if collection.name == "" {
			return nil, fmt.Errorf("%w: unnamed table", ErrTxnTable)
		}
		if i > 0 && ordered[i-1].name == collection.name {
			return nil, fmt.Errorf("%w: duplicate name %q", ErrTxnTable, collection.name)
		}
	}
	return ordered, nil
}

func closeHeapWriteBatches(batches []WriteBatch) {
	for i := range batches {
		batches[i].close()
	}
}

type heapChunkEdit struct {
	id      uint32
	old     *Chunk
	next    *Chunk
	changed uint64
}

type heapTxnPublish struct {
	collection  *Table
	next        *State
	inlineEdits [2]heapChunkEdit
	extraEdits  []heapChunkEdit
	free        storeIDSet
	inlineCount uint8
}

func (p *heapTxnPublish) addEdit(edit heapChunkEdit) {
	if int(p.inlineCount) < len(p.inlineEdits) {
		p.inlineEdits[p.inlineCount] = edit
		p.inlineCount++
		return
	}
	p.extraEdits = append(p.extraEdits, edit)
}

type heapChunkStage struct {
	id          uint32
	old         *Chunk
	live        uint64
	changed     uint64
	replace     uint64
	slotEntry   [MaxChunkDocuments]int32
	newChunk    bool
	keysChanged bool
}

type heapKeyOp struct {
	hash   uint64
	loc    Location
	entry  int32
	remove bool
}

func (c *Table) planWriteBatchLocked(batch *WriteBatch) (heapTxnPublish, error) {
	state, err := c.initLocked()
	if err != nil {
		return heapTxnPublish{}, err
	}
	working := *state
	free := cowStoreIDSet{src: &c.free}
	nextChunkID := working.Chunks.Count
	limitMask := ^uint64(0)
	if working.StateOptions.ChunkDocuments < 64 {
		limitMask = uint64(1)<<uint(working.StateOptions.ChunkDocuments) - 1
	}

	var stageIDsBuf [8]uint32
	stageIDs := stageIDsBuf[:0]
	var stagesBuf [4]heapChunkStage
	stages := stagesBuf[:0]
	var keyOpsBuf [16]heapKeyOp
	keyOps := keyOpsBuf[:0]

	findStage := func(id uint32) int {
		for i, sid := range stageIDs {
			if sid == id {
				return i
			}
		}
		return -1
	}
	getOrAddStage := func(id uint32, old *Chunk, newChunk bool) *heapChunkStage {
		if idx := findStage(id); idx >= 0 {
			return &stages[idx]
		}
		var live uint64
		if old != nil {
			live = old.Live
		}
		stageIDs = append(stageIDs, id)
		stages = append(stages, heapChunkStage{
			id:       id,
			old:      old,
			live:     live,
			newChunk: newChunk,
		})
		return &stages[len(stages)-1]
	}

	// WriteBatch deduplicates keys as they arrive, so every entry in
	// batch.entries addresses a distinct key. Resolving against the initial
	// immutable state is therefore exact, and all slot mutations targeting the
	// same chunk coalesce into a single rebuild below.
	for entryIdx := range batch.entries {
		entry := batch.entries[entryIdx]
		key := batch.keyView(entry)
		hash := maphash.String(state.seed, key)
		old, loc, found := storeStateKeyLookupChunk(state, hash, key)
		if entry.remove {
			if !found {
				continue
			}
			stage := getOrAddStage(loc.Chunk, old, false)
			bit := uint64(1) << loc.Slot
			stage.live &^= bit
			stage.replace &^= bit
			stage.changed |= bit
			stage.keysChanged = true
			free.add(loc.Chunk)
			keyOps = append(keyOps, heapKeyOp{
				hash:   hash,
				entry:  int32(entryIdx),
				remove: true,
			})
			working.Count--
			continue
		}
		if found {
			stage := getOrAddStage(loc.Chunk, old, false)
			bit := uint64(1) << loc.Slot
			stage.changed |= bit
			stage.replace |= bit
			stage.slotEntry[loc.Slot] = int32(entryIdx)
			continue
		}

		var (
			chunkID uint32
			slot    int
			stage   *heapChunkStage
		)
		if ids := free.ids(); len(ids) == 0 {
			if nextChunkID == ^uint32(0) {
				return heapTxnPublish{}, ErrTooLarge
			}
			chunkID = nextChunkID
			nextChunkID++
			stage = getOrAddStage(chunkID, nil, true)
			slot = 0
		} else {
			chunkID = ids[len(ids)-1]
			if idx := findStage(chunkID); idx >= 0 {
				stage = &stages[idx]
			} else {
				stage = getOrAddStage(chunkID, state.Chunks.Get(chunkID), false)
			}
			freeMask := ^stage.live & limitMask
			if freeMask == 0 {
				panic("vibedb: full table chunk in free set")
			}
			slot = bits.TrailingZeros64(freeMask)
		}
		bit := uint64(1) << uint(slot)
		stage.live |= bit
		stage.changed |= bit
		stage.replace |= bit
		stage.keysChanged = true
		stage.slotEntry[slot] = int32(entryIdx)
		if bits.OnesCount64(stage.live) == working.StateOptions.ChunkDocuments {
			free.remove(chunkID)
		} else {
			free.add(chunkID)
		}
		keyOps = append(keyOps, heapKeyOp{
			hash:  hash,
			loc:   Location{Chunk: chunkID, Slot: uint8(slot)},
			entry: int32(entryIdx),
		})
		working.Count++
	}

	if len(stages) == 0 {
		// Every entry was a delete-miss; publish nothing for this participant.
		return heapTxnPublish{}, nil
	}

	pub := heapTxnPublish{
		collection: c,
	}
	schema := c.options.Schema
	postings := c.options.Postings
	for i := range stages {
		stage := &stages[i]
		nextChunk, err := buildStoreChunkMulti(
			working.StateOptions,
			schema,
			postings,
			stage.old,
			stage.live,
			stage.replace,
			!stage.keysChanged,
			batch,
			&stage.slotEntry,
			&c.putScratch,
		)
		if err != nil {
			return heapTxnPublish{}, err
		}
		if stage.newChunk {
			working.Chunks, _ = working.Chunks.append(nextChunk)
		} else {
			working.Chunks = working.Chunks.set(stage.id, nextChunk)
		}
		if stage.old == nil && nextChunk != nil {
			working.ChunkCount++
		} else if stage.old != nil && nextChunk == nil {
			working.ChunkCount--
		}
		pub.addEdit(heapChunkEdit{
			id:      stage.id,
			old:     stage.old,
			next:    nextChunk,
			changed: stage.changed,
		})
	}

	// All documents validated and chunks built; now materialize key-directory
	// mutations and take key ownership only for committed inserts.
	for _, op := range keyOps {
		entry := batch.entries[op.entry]
		if op.remove {
			working.keys = storekey.Delete(working.keys, op.hash, batch.keyView(entry))
		} else {
			working.keys = storekey.Insert(
				working.keys, op.hash, strings.Clone(batch.keyView(entry)), op.loc,
			)
		}
	}

	working.Generation = state.Generation + 1
	pub.next = &working
	pub.free = free.result()
	return pub, nil
}

func (c *Table) publishWriteBatchLocked(pub *heapTxnPublish) {
	if pub.next == nil {
		return
	}
	c.free = pub.free
	catalogChanged, secondaryChanged := false, false
	for i := 0; i < int(pub.inlineCount); i++ {
		edit := pub.inlineEdits[i]
		c.noteChunkPostingsLocked(edit.id, edit.old, edit.next)
		cat, sec := c.noteIndexesForChunkLocked(edit.id, edit.old, edit.next, edit.changed)
		catalogChanged = catalogChanged || cat
		secondaryChanged = secondaryChanged || sec
	}
	for _, edit := range pub.extraEdits {
		c.noteChunkPostingsLocked(edit.id, edit.old, edit.next)
		cat, sec := c.noteIndexesForChunkLocked(edit.id, edit.old, edit.next, edit.changed)
		catalogChanged = catalogChanged || cat
		secondaryChanged = secondaryChanged || sec
	}
	if catalogChanged {
		pub.next.Indexes = c.indexInfosLocked()
	}
	if secondaryChanged {
		pub.next.secondary = c.indexSnapshotsLocked()
	}
	c.state.Store(pub.next)
}

func cloneStoreIDSet(s storeIDSet) storeIDSet {
	if len(s.ids) == 0 {
		return storeIDSet{}
	}
	out := storeIDSet{
		ids: append([]uint32(nil), s.ids...),
		pos: make(map[uint32]int, len(s.pos)),
	}
	for id, at := range s.pos {
		out.pos[id] = at
	}
	return out
}

// cowStoreIDSet defers cloning the free-chunk-ID set until the first update.
// Overwrite-only batches never add or remove chunk IDs, so they publish with
// zero ID bookkeeping garbage; insert/delete batches pay exactly one clone,
// as before. Reads before the first update serve the shared source, which is
// stable because planning holds the table writer lock throughout.
type cowStoreIDSet struct {
	src   *storeIDSet
	set   storeIDSet
	owned bool
}

func (w *cowStoreIDSet) ids() []uint32 {
	if w.owned {
		return w.set.ids
	}
	return w.src.ids
}

func (w *cowStoreIDSet) edit() *storeIDSet {
	if !w.owned {
		w.set = cloneStoreIDSet(*w.src)
		w.owned = true
	}
	return &w.set
}

func (w *cowStoreIDSet) add(id uint32) {
	w.edit().add(id)
}

func (w *cowStoreIDSet) remove(id uint32) {
	w.edit().remove(id)
}

// result returns the set to publish: the owned clone after any update, or
// the untouched source (shared, never mutated) when the batch left free
// space allocation alone.
func (w *cowStoreIDSet) result() storeIDSet {
	if w.owned {
		return w.set
	}
	return *w.src
}
