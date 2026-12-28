package durable

import (
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

type writeBatchIndex struct {
	members []NamedTable
	batches []*WriteBatch
	nameIdx *bytemap.Table[uint32]
}

func (ix writeBatchIndex) get(name string) *WriteBatch {
	if len(ix.members) != len(ix.batches) {
		return nil
	}
	if len(ix.members) <= localBatchMembers || ix.nameIdx == nil {
		for i := range ix.members {
			if ix.members[i].Name == name {
				return ix.batches[i]
			}
		}
		return nil
	}
	idx, ok := ix.nameIdx.GetString(name)
	if !ok || int(idx) >= len(ix.batches) {
		return nil
	}
	return ix.batches[idx]
}

// DatabaseBatch is the per-commit staging handle passed to UpdateTables /
// Database.Update. Table returns the WriteBatch for a member name;
// TableHandle avoids a name lookup when the caller already owns the
// authenticated, pre-opened durable handle.
type DatabaseBatch struct {
	nameIdx *bytemap.Table[uint32]
	members []NamedTable
	batches []*WriteBatch
	owner   *DatabaseBatch
}

func (b *DatabaseBatch) batchIndex() writeBatchIndex {
	return writeBatchIndex{
		members: b.members,
		batches: b.batches,
		nameIdx: b.nameIdx,
	}
}

func (b *DatabaseBatch) owned() bool {
	return b != nil && b.owner == b
}

// Table returns the member WriteBatch for name.
func (b *DatabaseBatch) Table(name string) (*WriteBatch, error) {
	if !b.owned() {
		return nil, ErrTxnTable
	}
	batch := b.batchIndex().get(name)
	if batch == nil {
		return nil, fmt.Errorf("%w: %q", ErrTxnTable, name)
	}
	return batch, nil
}

// TableHandle returns the member WriteBatch for an exact pre-opened
// handle. It performs no string construction or conversion. The target
// count is transaction-bounded, so a compact linear probe avoids allocating a
// second map on every commit.
func (b *DatabaseBatch) TableHandle(collection *Table) (*WriteBatch, error) {
	if !b.owned() || collection == nil || len(b.members) != len(b.batches) {
		return nil, ErrTxnTable
	}
	for i := range b.members {
		if b.members[i].Table == collection && b.batches[i] != nil {
			return b.batches[i], nil
		}
	}
	return nil, ErrTxnTable
}

var txnBatchWorkspacePool = memlife.NewPool[checkpointGroupBatchWorkspace](nil, (*checkpointGroupBatchWorkspace).reusable)

// Keep one small reusable workspace independent of GC. Larger batches
// and concurrent callers still share the reclaimable pool. Never wait for
// another commit to finish just to put scratch away.
func (l *TxnLog) returnBatch(ws *checkpointGroupBatchWorkspace) {
	clear(ws.members)
	clear(ws.dirty[:cap(ws.dirty)])
	if ws.fitsBatch(localBatchMembers, 8192, 128) && l.commitMu.TryLock() {
		if l.idleBatch == nil && l.root != nil {
			l.idleBatch = ws
			l.commitMu.Unlock()
			return
		}
		l.commitMu.Unlock()
	}
	txnBatchWorkspacePool.Put(ws)
}

// release has invalidated every handle and detached the caller's tables.
// Keep workspaces for up to 64 members with bounded staging per member.
func (ws *checkpointGroupBatchWorkspace) reusable() bool {
	return ws.fitsBatch(64, 64<<10, 1024)
}

const localBatchMembers = 8

func (ws *checkpointGroupBatchWorkspace) fitsBatch(maxMembers, maxBytes, maxEntries int) bool {
	if cap(ws.members) > maxMembers || cap(ws.writeBackings) > maxMembers || ws.nameIdx.SlotCount() > 4*maxMembers {
		return false
	}
	backings := ws.writeBackings[:cap(ws.writeBackings)]
	for i := range backings {
		w := &backings[i]
		if cap(w.keys)+cap(w.values) > maxBytes || cap(w.entries) > maxEntries || cap(w.position) > 2*maxEntries {
			return false
		}
	}
	return true
}

// UpdateTables stages per-table mutations via fn, then commits the
// dirty member set. A single dirty member routes through Table.Update.
// K ≥ 2 runs the conditional-prepare / decision-sync / multi-gate publish
// protocol under log's commit mutex.
//
// limits is fail-closed at its zero value for K ≥ 2: UpdateTables never
// substitutes package defaults.
func UpdateTables(
	log *TxnLog,
	members []NamedTable,
	limits TxnLimits,
	fn func(*DatabaseBatch) error,
) error {
	if fn == nil {
		return errors.New("vibedb: UpdateTables requires a function")
	}
	return log.updateTables(members, limits, fn, nil)
}

// ApplyTableWrites pulls consecutive writes for each member in input order.
// Return ok=false to finish a member. Key and value are borrowed until the
// next call. The same atomicity and limits as UpdateTables apply.
func ApplyTableWrites(log *TxnLog, members []NamedTable, limits TxnLimits, next func(name string) (key, value []byte, remove, ok bool)) error {
	if next == nil {
		return errors.New("vibedb: ApplyTableWrites requires an iterator")
	}
	return log.updateTables(members, limits, nil, next)
}

func (l *TxnLog) updateTables(members []NamedTable, limits TxnLimits, fn func(*DatabaseBatch) error, next func(string) ([]byte, []byte, bool, bool)) error {
	if l == nil {
		return fmt.Errorf("%w: nil transaction log", ErrTxnTable)
	}
	l.commitMu.Lock()
	groupOwned := l.checkpointGroup != nil || l.checkpointGroupRetired
	var ws *checkpointGroupBatchWorkspace
	if !groupOwned && len(members) <= localBatchMembers {
		ws, l.idleBatch = l.idleBatch, nil
	}
	l.commitMu.Unlock()
	if groupOwned {
		return ErrCheckpointGroupOwned
	}
	// prepare validates member identities and hints before the callback.
	// Keep a private copy so callback mutations cannot change membership.
	if ws == nil {
		ws = txnBatchWorkspacePool.Get()
	}
	ws.members = append(ws.members[:0], members...)
	ordered := ws.members
	batch, err := ws.prepareBatch(ordered, next != nil)
	if err != nil {
		l.returnBatch(ws)
		return err
	}
	defer func() {
		ws.release()
		l.returnBatch(ws)
	}()

	if next != nil {
		for i, m := range ordered {
			if err := ws.batches[i].collectWrites(func() ([]byte, []byte, bool, bool) {
				return next(m.Name)
			}); err != nil {
				return err
			}
		}
	} else if err := fn(batch); err != nil {
		return err
	}

	dirty := ws.dirty[:0]
	var totalDocs int
	var totalBytes int64
	singleIdx := -1
	for i, member := range ordered {
		wb := ws.batches[i]
		if wb.Len() == 0 {
			continue
		}
		if singleIdx < 0 {
			singleIdx = i
		}
		dirty = append(dirty, member)
		totalDocs += wb.Len()
		totalBytes += int64(len(wb.keys) + len(wb.values))
	}
	ws.dirty = dirty
	if len(dirty) == 0 {
		return nil
	}
	if len(dirty) == 1 {
		return dirty[0].Table.applyPreparedPrimaryBatch(ws.batches[singleIdx])
	}

	if err := checkTxnLimits(limits, len(dirty), totalDocs, totalBytes); err != nil {
		return err
	}
	return l.commitMulti(ws, ordered, limits)
}

func checkTxnLimits(limits TxnLimits, collections, documents int, bytes int64) error {
	if limits.MaxTables == 0 || limits.MaxDocuments == 0 || limits.MaxBytes == 0 {
		return ErrTxnLimitsRequired
	}
	maxTables := limits.MaxTables
	if maxTables > storeio.TxnMarkerMaxTables {
		maxTables = storeio.TxnMarkerMaxTables
	}
	if collections > maxTables {
		return fmt.Errorf(
			"%w: MaxTables %d > %d",
			ErrTxnTooLarge, collections, maxTables,
		)
	}
	if documents > limits.MaxDocuments {
		return fmt.Errorf(
			"%w: MaxDocuments %d > %d",
			ErrTxnTooLarge, documents, limits.MaxDocuments,
		)
	}
	if bytes > limits.MaxBytes {
		return fmt.Errorf(
			"%w: MaxBytes %d > %d",
			ErrTxnTooLarge, bytes, limits.MaxBytes,
		)
	}
	if collections > storeio.TxnMarkerMaxTables {
		return fmt.Errorf(
			"%w: decision participant capacity %d",
			ErrTxnTooLarge, storeio.TxnMarkerMaxTables,
		)
	}
	return nil
}

func validateNamedTable(member NamedTable) error {
	if member.Name == "" {
		return ErrTableName
	}
	if member.Table == nil {
		return fmt.Errorf("%w: nil table %q", ErrTxnTable, member.Name)
	}
	if member.BatchDocumentsHint < 0 ||
		member.BatchDocumentsHint > member.Table.options.MaxBatchDocuments {
		return fmt.Errorf(
			"%w: table %q batch hint %d exceeds [0,%d]",
			ErrTxnTable, member.Name, member.BatchDocumentsHint,
			member.Table.options.MaxBatchDocuments,
		)
	}
	return nil
}

func validateTxnMembers(members []NamedTable) ([]NamedTable, error) {
	if len(members) == 0 {
		return nil, nil
	}
	ordered := append([]NamedTable(nil), members...)
	// Writer seizure uses the process-global snapshot order over handles;
	// member slice order only names the DatabaseBatch map.
	if len(ordered) <= 16 {
		for i := range ordered {
			member := ordered[i]
			if err := validateNamedTable(member); err != nil {
				return nil, err
			}
			for j := range i {
				if ordered[j].Name == member.Name {
					return nil, fmt.Errorf(
						"%w: duplicate name %q", ErrTxnTable, member.Name,
					)
				}
				if ordered[j].Table == member.Table {
					return nil, fmt.Errorf(
						"vibedb: one durable table cannot be cataloged as both %q and %q",
						ordered[j].Name, member.Name,
					)
				}
			}
		}
		return ordered, nil
	}
	var seenName bytemap.Set
	seenName.Reserve(len(ordered))
	seenHandle := make(map[*Table]string, len(ordered))
	for i := range ordered {
		member := ordered[i]
		if err := validateNamedTable(member); err != nil {
			return nil, err
		}
		if !seenName.AddString(member.Name) {
			return nil, fmt.Errorf(
				"%w: duplicate name %q", ErrTxnTable, member.Name,
			)
		}
		if previous, exists := seenHandle[member.Table]; exists {
			return nil, fmt.Errorf(
				"vibedb: one durable table cannot be cataloged as both %q and %q",
				previous, member.Name,
			)
		}
		seenHandle[member.Table] = member.Name
	}
	return ordered, nil
}

func closeDurableWriteBatches(batches []*WriteBatch) {
	for _, batch := range batches {
		batch.close()
	}
}

func (b *WriteBatch) close() {
	if b == nil {
		return
	}
	workspace := b.writeBatchWorkspace
	if workspace != nil && workspace.owner == b {
		workspace.owner = nil
		workspace.reset()
	}
	b.writeBatchWorkspace = nil
}

func (b *DatabaseBatch) close() {
	if b == nil {
		return
	}
	b.owner = nil
	b.nameIdx = nil
	b.members = nil
	b.batches = nil
}

// Update is the catalog-owned convenience form of UpdateTables. It holds
// the catalog read lock for the member set, lazily mints and attaches a TxnLog,
// normalizes zero TxnLimits dimensions to the pinned package defaults, and
// registers every cataloged table for catalog-scope poison.
func (d *Database) Update(fn func(*DatabaseBatch) error) error {
	if d == nil {
		return ErrDatabaseClosed
	}
	if fn == nil {
		return errors.New("vibedb: Database.Update requires a function")
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.state != databaseOpen {
		return ErrDatabaseClosed
	}
	log, err := d.ensureTxnLog()
	if err != nil {
		return err
	}
	var local [8]NamedTable
	members := slices.Grow(local[:0], len(d.order))
	for _, idx := range d.order {
		entry := &d.entries[idx]
		if err := log.registerTableUnlessCheckpointGroup(entry.collection); err != nil {
			return err
		}
		members = append(members, NamedTable{
			Name: entry.name, Table: entry.collection,
		})
	}
	return UpdateTables(log, members, defaultTxnLimits(), fn)
}
