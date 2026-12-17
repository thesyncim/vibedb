package durable

import (
	"errors"
	"unsafe"
)

// ErrBatchTooLarge reports a batch whose mutations do not fit the reservation
// Options.MaxBatchDocuments sized. Nothing was published; the caller may retry
// with fewer mutations.
var ErrBatchTooLarge = errors.New("vibedb: table write batch exceeds configured bound")

// ErrBatchClosed reports use of a WriteBatch after the Update that owns it
// returned, or use of a shallow copy that is not the callback's exact handle.
var ErrBatchClosed = errors.New("vibedb: table write batch is no longer active")

// writeBatchWorkspace contains the pooled, private staging storage for a
// WriteBatch handle.
type writeBatchWorkspace struct {
	collection *Table
	entries    []writeBatchEntry
	position   map[string]int
	keys       []byte
	values     []byte
	owner      *WriteBatch
	private    *WriteBatch
	canonical  bool
	recovery   bool
}

// WriteBatch is the callback-scoped handle for the mutations one Update applies
// as one logical atomic publication. Its private workspace may be reused by the
// Table, but this public handle is never reused. Most batches need one
// generation. When the final rows cannot fit the current leaf topology, Update
// may first publish a content-equivalent topology generation and publish the
// logical batch in the following generation.
//
// Keys are deduplicated as they arrive: mutating the same key twice keeps only
// the second mutation, so the published generation contains exactly one row
// state per key. Keys and values are copied into the batch, so the caller
// may reuse its buffers as soon as a method returns.
//
// Deduplication also makes last-write-wins semantics explicit before routing:
// deleting a key and then putting it back in one batch publishes the final
// document without staging an intermediate primary mutation. Physical row
// coordinates are not part of the table contract.
//
// JSON syntax is validated when Update applies a JSON table's batch, not
// when Put records it. Opaque tables do no syntax validation. The private
// workspace records this exact handle as owner, so a shallow copy cannot mutate
// the active callback's batch.
type WriteBatch struct {
	*writeBatchWorkspace
}

type writeBatchEntry struct {
	keyOffset, keyLength     int
	valueOffset, valueLength int
	remove                   bool
}

func (b *WriteBatch) key(entry writeBatchEntry) []byte {
	return b.keys[entry.keyOffset : entry.keyOffset+entry.keyLength]
}

func (b *WriteBatch) value(entry writeBatchEntry) []byte {
	return b.values[entry.valueOffset : entry.valueOffset+entry.valueLength]
}

func (workspace *writeBatchWorkspace) reset() {
	workspace.entries = workspace.entries[:0]
	workspace.keys = workspace.keys[:0]
	workspace.values = workspace.values[:0]
	clear(workspace.position)
	workspace.canonical = false
	workspace.recovery = false
}

func (b *WriteBatch) owned() bool {
	return b != nil && b.writeBatchWorkspace != nil &&
		b.writeBatchWorkspace.owner == b
}

func newWriteBatchHandle(workspace *writeBatchWorkspace) *WriteBatch {
	if workspace == nil {
		return nil
	}
	batch := &WriteBatch{writeBatchWorkspace: workspace}
	workspace.owner = batch
	return batch
}

// newPrivateWriteBatchHandle returns the workspace's reusable private handle.
// Only package-owned callbacks that cannot escape to callers may borrow it.
func newPrivateWriteBatchHandle(workspace *writeBatchWorkspace) *WriteBatch {
	if workspace == nil {
		return nil
	}
	if workspace.private == nil {
		workspace.private = &WriteBatch{}
	}
	batch := workspace.private
	batch.writeBatchWorkspace = workspace
	workspace.owner = batch
	return batch
}

func newOwnedWriteBatch(collection *Table, maxDocuments int) *WriteBatch {
	workspace := &writeBatchWorkspace{collection: collection}
	workspace.ensurePositionCapacity(maxDocuments)
	return newWriteBatchHandle(workspace)
}

// Len reports how many distinct keys the batch will mutate.
func (b *WriteBatch) Len() int {
	if !b.owned() {
		return 0
	}
	return len(b.entries)
}

// Put records key with src. It reports ErrKeyTooLarge, ErrDocumentTooLarge, or
// ErrBatchTooLarge immediately; malformed JSON is reported by Update for JSON
// tables. Opaque tables retain src byte-for-byte.
//
// key is borrowed for the duration of the call and not retained after it
// returns: the batch copies it into its own arena. The caller may reuse or
// mutate the backing array as soon as Put returns.
func (b *WriteBatch) Put(key []byte, src []byte) error {
	if !b.owned() {
		return ErrBatchClosed
	}
	if len(key) > b.collection.options.MaxKeyBytes {
		return ErrKeyTooLarge
	}
	if len(src) > b.collection.options.MaxDocumentBytes {
		return ErrDocumentTooLarge
	}
	return b.record(key, src, false)
}

// Delete records the removal of key. Removing a key the table does not
// hold is not an error and publishes nothing for it. key is borrowed for the
// call only; the batch copies it into its own arena.
func (b *WriteBatch) Delete(key []byte) error {
	if !b.owned() {
		return ErrBatchClosed
	}
	if len(key) > b.collection.options.MaxKeyBytes {
		return ErrKeyTooLarge
	}
	return b.record(key, nil, true)
}

func (b *WriteBatch) record(key []byte, src []byte, remove bool) error {
	if !b.owned() {
		return ErrBatchClosed
	}
	if b.position == nil {
		b.ensurePositionCapacity(b.collection.options.MaxBatchDocuments)
	}
	if at, exists := b.position[string(key)]; exists {
		old := b.entries[at]
		nextBytes := len(b.keys) + len(b.values) - old.valueLength
		if len(src) > b.collection.options.MaxBatchBytes-nextBytes {
			return ErrBatchTooLarge
		}
		b.canonical = false
		b.replaceValue(at, src)
		b.entries[at].remove = remove
		return nil
	}
	if len(b.entries) >= b.collection.options.MaxBatchDocuments {
		return ErrBatchTooLarge
	}
	nextBytes := len(b.keys) + len(key) + len(b.values)
	if len(src) > b.collection.options.MaxBatchBytes-nextBytes {
		return ErrBatchTooLarge
	}
	b.canonical = false
	entry := writeBatchEntry{
		keyOffset: len(b.keys), keyLength: len(key),
		valueOffset: len(b.values), valueLength: len(src), remove: remove,
	}
	b.keys = append(b.keys, key...)
	b.values = append(b.values, src...)
	b.entries = append(b.entries, entry)
	ownedKey := b.key(entry)
	// The map key borrows the batch-owned immutable key arena. reset clears the
	// map before the arena can be reused, so no key outlives or observes a later
	// batch. This avoids the allocating []byte-to-string copy on insertion while
	// retaining Go's optimized map lookup for caller-owned keys.
	b.position[unsafe.String(unsafe.SliceData(ownedKey), len(ownedKey))] = len(b.entries) - 1
	return nil
}

// appendRecovery records one already-validated atomic journal entry without
// consulting the caller-facing MaxBatchDocuments/MaxBatchBytes admission
// policy. Those limits are process options and may be smaller on reopen than
// when the acknowledged record was written; recovery must honor the durable
// record. The ordinary apply path still validates persisted key/document/schema
// semantics before publication.
func (b *WriteBatch) appendRecovery(key, src []byte, remove bool) error {
	if !b.owned() {
		return ErrBatchClosed
	}
	if b.position == nil {
		b.ensurePositionCapacity(b.collection.options.MaxBatchDocuments)
	}
	if _, exists := b.position[string(key)]; exists {
		return errors.New("vibedb: duplicate key in recovery batch")
	}
	entry := writeBatchEntry{
		keyOffset: len(b.keys), keyLength: len(key),
		valueOffset: len(b.values), valueLength: len(src), remove: remove,
	}
	b.keys = append(b.keys, key...)
	b.values = append(b.values, src...)
	b.entries = append(b.entries, entry)
	ownedKey := b.key(entry)
	b.position[unsafe.String(unsafe.SliceData(ownedKey), len(ownedKey))] = len(b.entries) - 1
	b.canonical = false
	b.recovery = true
	return nil
}

func (workspace *writeBatchWorkspace) ensurePositionCapacity(maxDocuments int) {
	if workspace.position == nil {
		workspace.position = make(map[string]int, maxDocuments)
	} else {
		clear(workspace.position)
	}
}

// replaceValue compacts a superseded value in place and repairs later offsets.
// Callback history therefore cannot grow the arena beyond MaxBatchBytes even
// when one key alternates between Put and Delete indefinitely.
func (b *WriteBatch) replaceValue(at int, src []byte) {
	entry := &b.entries[at]
	start := entry.valueOffset
	oldEnd := start + entry.valueLength
	delta := len(src) - entry.valueLength
	if delta > 0 {
		oldLength := len(b.values)
		b.values = append(b.values, make([]byte, delta)...)
		copy(b.values[oldEnd+delta:], b.values[oldEnd:oldLength])
	} else if delta < 0 {
		copy(b.values[start+len(src):], b.values[oldEnd:])
		clear(b.values[len(b.values)+delta:])
		b.values = b.values[:len(b.values)+delta]
	}
	copy(b.values[start:start+len(src)], src)
	if delta == 0 {
		return
	}
	for i := range b.entries {
		if i != at && b.entries[i].valueOffset >= oldEnd {
			b.entries[i].valueOffset += delta
		}
	}
	entry.valueLength = len(src)
}

// Update applies every mutation fn records as one logical failure-atomic
// publication.
//
// The logical batch either publishes whole or publishes nothing: an error
// returned by fn or by apply-time validation exposes no subset of its primary
// rows or exact-index postings. Put/Delete admission errors reject only that
// mutation without changing the staged entries, so fn may handle one and
// continue. If the final rows cannot fit the current leaf topology, Update may
// first publish one content-equivalent topology generation. A later logical or
// durability error can therefore leave the rows and postings unchanged while
// Generation may advance. A prepare-time rejection is ordinary and never
// poisons; only a durability fence failure does.
//
// The logical commit is one rewritten leaf frame per touched leaf, one batch
// journal record synced once, and every logical leaf change published in one
// generation (see updatePrimaryBatch); the batch is carried only by the
// buffered-visible and sync-journal lanes.
func (c *Table) Update(fn func(*WriteBatch) error) (err error) {
	if c == nil {
		return ErrClosed
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return err
	}
	if fn == nil {
		return errors.New("vibedb: table Update requires a function")
	}
	// Every table is an ordered primary graph, so a batch is always applied
	// as one routed transaction over the graph (see updatePrimaryBatch).
	return c.updatePrimaryBatch(fn)
}

// PutBatch copies a slice of rows into one atomic write. The extractor
// never receives the private batch handle and must not reenter the table.
func PutBatch[T any](c *Table, rows []T, extract func(T) ([]byte, []byte)) error {
	if extract == nil {
		return errors.New("vibedb: PutBatch requires a row extractor")
	}
	return c.updatePrimaryBatchPrivate(func(b *WriteBatch) error {
		for _, row := range rows {
			if err := b.Put(extract(row)); err != nil {
				return err
			}
		}
		return nil
	})
}

// fileWriteBatch borrows the reusable private workspace, resets it for a fresh
// Update, and returns a new small public owner wrapper. The dedup map and byte
// arenas remain pooled on the Table.
func (c *Table) fileWriteBatch() *WriteBatch {
	if c.batch == nil {
		c.batch = &writeBatchWorkspace{collection: c}
		c.batch.ensurePositionCapacity(c.options.MaxBatchDocuments)
	}
	workspace := c.batch
	workspace.reset()
	return newWriteBatchHandle(workspace)
}

// filePrivateWriteBatch borrows one stable internal handle. This is reserved
// for package-owned callbacks such as recovery; no caller can retain it.
func (c *Table) filePrivateWriteBatch() *WriteBatch {
	if c.batch == nil {
		c.batch = &writeBatchWorkspace{collection: c}
		c.batch.ensurePositionCapacity(c.options.MaxBatchDocuments)
	}
	workspace := c.batch
	workspace.reset()
	return newPrivateWriteBatchHandle(workspace)
}

func (c *Table) releaseFileWriteBatch(batch *WriteBatch) {
	if batch == nil || batch.writeBatchWorkspace == nil {
		return
	}
	workspace := batch.writeBatchWorkspace
	if workspace.owner == batch {
		workspace.owner = nil
		workspace.reset()
	}
	batch.writeBatchWorkspace = nil
}

func (c *Table) releasePrivateFileWriteBatch(batch *WriteBatch) {
	if batch == nil || batch.writeBatchWorkspace == nil {
		return
	}
	workspace := batch.writeBatchWorkspace
	if workspace.owner == batch {
		workspace.owner = nil
		workspace.reset()
	}
}
