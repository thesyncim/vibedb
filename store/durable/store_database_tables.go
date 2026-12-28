package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tablename"
)

// CreateTable creates and catalogs an empty table named name, backed
// by its own file in the database directory.
//
// options are frozen into the new file exactly as [Create] freezes them. They
// are taken per table rather than from the Database because two
// tables in one database may legitimately want different index catalogs —
// which is the common case for a join, whose inner side is usually the indexed
// one.
func (d *Database) CreateTable(name string, options Options) (*Table, error) {
	if d == nil {
		return nil, ErrDatabaseClosed
	}
	if !validTableName(name) {
		return nil, ErrTableName
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state != databaseOpen {
		return nil, ErrDatabaseClosed
	}
	if log := d.lookupTxnLog(); log != nil && log.checkpointGroupMutationFenced() {
		return nil, ErrCheckpointGroupOwned
	}
	if _, exists := d.collectionIdx.GetString(name); exists {
		return nil, ErrTableExists
	}
	filename, _ := tablename.Encode(name)
	path := filepath.Join(d.dir, filename)
	// O_EXCL is what makes the catalog check above authoritative rather than
	// advisory: a file left behind by a previous process is refused here rather
	// than silently adopted and then rejected by Create's empty-file rule under
	// a much less obvious message.
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, d.fileMode)
	if err != nil {
		if os.IsExist(err) {
			return nil, ErrTableExists
		}
		return nil, err
	}
	collection, err := createTable(file, options)
	if err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return nil, err
	}
	if err := syncDir(d.dir); err != nil {
		_ = collection.closeResources()
		_ = file.Close()
		_ = os.Remove(path)
		if collection.journalEnabled() {
			_ = os.Remove(RecoveryJournalPath(path))
		}
		return nil, err
	}
	if log := d.lookupTxnLog(); log != nil {
		if err := log.registerTableUnlessCheckpointGroup(collection); err != nil {
			_ = collection.closeResources()
			_ = file.Close()
			_ = os.Remove(path)
			return nil, err
		}
	}
	collection.setTinSidecarPath(tinSidecarPath(path))
	entryVal := databaseEntry{
		name: strings.Clone(name), filename: filename,
		collection: collection, file: file,
	}
	var idx uint32
	if n := len(d.freeEntries); n > 0 {
		idx = d.freeEntries[n-1]
		d.freeEntries = d.freeEntries[:n-1]
		d.entries[idx] = entryVal
	} else {
		idx = uint32(len(d.entries))
		d.entries = append(d.entries, entryVal)
	}
	d.collectionIdx.PutString(entryVal.name, idx)
	d.reorder()
	return collection, nil
}

// Table resolves name and reports whether it is currently cataloged.
func (d *Database) Table(name string) (*Table, bool) {
	if d == nil {
		return nil, false
	}
	snap := d.catalogSnap.Load()
	if snap == nil || snap.state != databaseOpen {
		return nil, false
	}
	order := snap.order
	if len(order) <= 8 {
		for _, entry := range order {
			if entry.name == name {
				return entry.collection, true
			}
		}
		return nil, false
	}
	lo, hi := 0, len(order)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		entry := order[mid]
		if entry.name < name {
			lo = mid + 1
		} else if entry.name > name {
			hi = mid
		} else {
			return entry.collection, true
		}
	}
	return nil, false
}

// DropTable closes name and removes its primary+journal pair. The primary
// is removed and its parent directory synchronized before the orphan journal
// is removed and synchronized; a crash can therefore leave an ignorable orphan
// journal, never a live primary missing recovery state. Dropping a name that is
// not cataloged is not an error.
//
// When the table still holds conditional journal records or an
// undischarged decision names its StoreID, DropTable first folds the
// journal past those records and appends a target-retired record to
// txn.vtm, then performs today's ordered primary→journal deletion. A crash
// around that barrier leaves a consistent reopen image either way.
//
// A cleanup failure leaves a hidden pending-delete entry that reserves name;
// call DropTable(name) again after repairing the filesystem. Table,
// Names, All, Len, and Snapshot exclude pending deletes, while
// CreateTable returns ErrTableExists until cleanup completes.
//
// This differs from [store.Database.DropTable], which leaves existing
// handles and snapshots valid, and the difference is not an oversight. A heap
// table dropped from a catalog is still a live Go object the garbage
// collector reclaims once nothing references it; a durable one holds an
// exclusive writer lock, an open descriptor, a page cache, and prefetch
// goroutines, none of which any amount of unreachability releases. Something
// has to close it, and the Database is the only party that knows when the last
// catalog reference goes away.
//
// Open snapshots of the dropped table must therefore be closed first, the
// same requirement [Table.Close] already states.
func (d *Database) DropTable(name string) error {
	if d == nil {
		return ErrDatabaseClosed
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state != databaseOpen {
		return ErrDatabaseClosed
	}
	if log := d.lookupTxnLog(); log != nil && log.checkpointGroupMutationFenced() {
		return ErrCheckpointGroupOwned
	}
	idx, ok := d.collectionIdx.GetString(name)
	if !ok {
		return nil
	}
	entry := &d.entries[idx]
	if !entry.isDeleting() {
		if err := d.retireTableBeforeDrop(entry); err != nil {
			return err
		}
		if entry.state == entryClosed {
			entry.state = entryDeletingClosed
		} else {
			entry.state = entryDeleting
		}
		d.reorder()
	}
	closeErr := entry.close()
	if !entry.isCloseDone() {
		return closeErr
	}
	primary := filepath.Join(d.dir, entry.filename)
	if entry.state != entryPrimaryRemoved {
		if err := os.Remove(primary); err != nil && !errors.Is(err, os.ErrNotExist) {
			return errors.Join(closeErr, err)
		}
		// Persist logical absence before touching the recovery journal. Reversing
		// this order creates a crash window with a live primary whose named journal
		// is missing, which Open must fail closed.
		if err := syncRecoveryJournalParent(primary); err != nil {
			return errors.Join(closeErr,
				fmt.Errorf("vibedb: persist dropped table: %w", err))
		}
		entry.state = entryPrimaryRemoved
	}
	journal := RecoveryJournalPath(primary)
	if err := os.Remove(journal); err != nil && !errors.Is(err, os.ErrNotExist) {
		return errors.Join(closeErr, err)
	}
	_ = os.Remove(tinSidecarPath(primary))
	_ = os.Remove(tinSidecarPath(primary) + tinSidecarTempSuffix)
	removeTinCompactLeftovers(tinSidecarPath(primary))
	if err := syncRecoveryJournalParent(journal); err != nil {
		return errors.Join(closeErr,
			fmt.Errorf("vibedb: persist dropped table journal: %w", err))
	}
	if log := d.lookupTxnLog(); log != nil {
		log.unregisterTable(entry.collection)
	}
	d.collectionIdx.DeleteString(name)
	*entry = databaseEntry{}
	d.freeEntries = append(d.freeEntries, idx)
	d.reorder()
	return closeErr
}

// Names appends the cataloged table names to dst in name order.
func (d *Database) Names(dst []string) []string {
	if d == nil {
		return dst
	}
	snap := d.catalogSnap.Load()
	if snap == nil || snap.state != databaseOpen {
		return dst
	}
	for _, entry := range snap.order {
		dst = append(dst, entry.name)
	}
	return dst
}

// All iterates the cataloged tables in name order over an immutable catalog
// snapshot without holding the catalog lock.
func (d *Database) All(fn func(name string, collection *Table) bool) {
	if d == nil {
		return
	}
	snap := d.catalogSnap.Load()
	if snap == nil || snap.state != databaseOpen {
		return
	}
	for _, entry := range snap.order {
		if !fn(entry.name, entry.collection) {
			return
		}
	}
}

// Len returns the number of cataloged tables.
func (d *Database) Len() int {
	if d == nil {
		return 0
	}
	snap := d.catalogSnap.Load()
	if snap == nil || snap.state != databaseOpen {
		return 0
	}
	return len(snap.order)
}

// Dir returns the database directory.
func (d *Database) Dir() string {
	if d == nil {
		return ""
	}
	return d.dir
}

// Close closes every cataloged table and every file the Database opened,
// and marks the Database unusable. Active snapshots must be closed first.
//
// It joins completed entries' cached terminal errors. A transient child-close
// error is joined into that attempt's result while ownership is retained; call
// Close again after releasing the blocking reader or repairing the writer
// unlock. Once every entry completes, repeated calls return the exact cached
// terminal result.
func (d *Database) Close() error {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state == databaseClosed {
		return d.closeErr
	}
	if log := d.lookupTxnLog(); log != nil && log.checkpointGroupOwned() {
		return ErrCheckpointGroupOwned
	}
	if d.state == databaseOpen {
		d.state = databaseClosing
		// Admission and catalog visibility end at the first attempt, but entry
		// ownership does not. Unfinished entries remain in tables so a
		// later Close can resume their low-level teardown state machine.
		d.order = nil
		d.snapshotOrder = nil
		d.publishSnapshotLocked()
		// Detach and close the decision log on the first attempt so a closed
		// Database cannot leak the txn.vtm fd or leave a stale registry entry
		// for a reopened Database in the same process.
		if log := d.detachTxnLog(); log != nil {
			d.rememberCloseError(log.Close())
		}
	}
	var retryable error
	for i := range d.entries {
		entry := &d.entries[i]
		if entry.collection == nil && entry.file == nil {
			continue
		}
		err := entry.close()
		if !entry.isCloseDone() {
			retryable = errors.Join(retryable, err)
			continue
		}
		d.rememberCloseError(err)
	}
	if retryable != nil {
		return errors.Join(d.closeErr, retryable)
	}
	_ = d.collectionIdx.Close()
	d.entries = nil
	d.freeEntries = nil
	d.state = databaseClosed
	d.publishSnapshotLocked()
	return d.closeErr
}

// CloseCompleted reports whether Close has released every table engine,
// owner descriptor, and writer lock. The first Close attempt rejects new
// catalog operations immediately; this remains false while any child teardown
// is retryable.
func (d *Database) CloseCompleted() bool {
	if d == nil {
		return true
	}
	snap := d.catalogSnap.Load()
	return snap != nil && snap.state == databaseClosed
}

func (d *Database) rememberCloseError(err error) {
	if err == nil || errors.Is(d.closeErr, err) {
		return
	}
	if d.closeErr == nil {
		d.closeErr = err
		return
	}
	d.closeErr = errors.Join(d.closeErr, err)
}

func (e *databaseEntry) close() error {
	if e.isCloseDone() {
		return e.closeErr
	}
	collectionErr := e.collection.Close()
	if !e.collection.CloseCompleted() {
		return collectionErr
	}
	// os.File.Close consumes the descriptor even when it reports an error. Once
	// the engine has completed teardown there is no useful or safe retry of this
	// descriptor close, so cache the joined terminal result and let catalog Drop
	// continue removing the paired namespace.
	e.closeErr = errors.Join(collectionErr, e.file.Close())
	if e.state == entryDeleting {
		e.state = entryDeletingClosed
	} else {
		e.state = entryClosed
	}
	return e.closeErr
}

// removeOrphanRecoveryJournals completes the only crash residue permitted by
// primary-first Drop: a canonical journal whose encoded primary is absent. It
// never scans table contents and never touches arbitrary *.rjournal
// files. All removals share one parent-directory durability fence.
func validateOrphanRecoveryJournals(
	root *os.Root, items []os.DirEntry, decisions *storeio.TxnDecisions,
) error {
	var present bytemap.Set
	present.Reserve(len(items))
	for _, item := range items {
		present.AddString(item.Name())
	}
	for _, item := range items {
		base := item.Name()
		if _, canonical := tablename.DecodeJournal(base); !canonical {
			continue
		}
		primary := strings.TrimSuffix(base, tablename.JournalSuffix)
		if present.HasString(primary) {
			continue
		}
		file, err := root.OpenFile(base, os.O_RDONLY, 0)
		if err != nil {
			return err
		}
		inspection, err := storeio.InspectRecoveryJournal(file)
		if err != nil {
			return errors.Join(err, file.Close())
		}
		holds := false
		replayErr := inspection.Replay(
			inspection.BaseGeneration(),
			func(rec storeio.RecoveryRecord) error {
				if rec.Kind == storeio.RecoveryRecordKindConditionalBatch {
					holds = true
				}
				return nil
			},
		)
		header := inspection.Header()
		closeErr := inspection.Close()
		if replayErr != nil || closeErr != nil {
			return errors.Join(replayErr, closeErr)
		}
		if holds && (decisions == nil || !decisions.Retired(header.StoreID)) {
			return fmt.Errorf(
				"%w: orphan journal %q for store %x retains a conditional prepare without participant retirement",
				ErrTransactionTableMissing, base, header.StoreID,
			)
		}
	}
	return nil
}

func removeOrphanRecoveryJournals(dir string, items []os.DirEntry) error {
	var present bytemap.Set
	present.Reserve(len(items))
	for _, item := range items {
		present.AddString(item.Name())
	}
	var removedPath string
	for _, item := range items {
		base := item.Name()
		if _, canonical := tablename.DecodeJournal(base); !canonical {
			continue
		}
		primary := strings.TrimSuffix(base, tablename.JournalSuffix)
		if present.HasString(primary) {
			continue
		}
		path := filepath.Join(dir, base)
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("vibedb: remove orphan recovery journal %q: %w", base, err)
		}
		removedPath = path
	}
	if removedPath != "" {
		if err := syncRecoveryJournalParent(removedPath); err != nil {
			return fmt.Errorf("vibedb: persist orphan recovery-journal cleanup: %w", err)
		}
	}
	return nil
}

// reorder rebuilds the name-ordered catalog view and global snapshot-gate
// order. The caller holds the write lock.
func (d *Database) reorder() {
	d.order = d.order[:0]
	d.snapshotOrder = d.snapshotOrder[:0]
	for i := range d.entries {
		entry := &d.entries[i]
		if entry.collection == nil || entry.isDeleting() {
			continue
		}
		d.order = append(d.order, uint32(i))
		d.snapshotOrder = append(d.snapshotOrder, entry.collection)
	}
	slices.SortFunc(d.order, func(a, b uint32) int {
		return strings.Compare(d.entries[a].name, d.entries[b].name)
	})
	sortTableSnapshotOrder(d.snapshotOrder)
	d.publishSnapshotLocked()
}

// validTableName reports whether name has one portable reversible
// filename encoding. Logical names never become path elements directly.
func validTableName(name string) bool {
	return tablename.Valid(name)
}
