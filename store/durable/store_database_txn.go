package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// Multi-table durable write.
//
// UpdateTables is the caller-owned write dual of SnapshotTables:
// stage every dirty participant, prepare a kind-4 conditional record in each
// journal, append and sync one decision record (the sole atomic commit point),
// then publish under every snapshotGate held at once. Database.Update wraps the
// same protocol over the catalog.
//
// A write set that dirties exactly one table takes today's
// Table.Update path unchanged — no conditional record, no decision, one
// sync, byte-identical journal output.

const txnMarkerFilename = "txn.vtm"

var (
	// ErrDatabaseTransactionUnsupportedLane reports that a target's
	// durability lane cannot join a multi-table commit. Supported lanes
	// are sync-journal and buffered-journal; buffered-volatile, async-COW, and
	// chain-fence are refused with nothing staged.
	ErrDatabaseTransactionUnsupportedLane = errors.New(
		"vibedb: a database transaction requires a journal-backed lane (sync-journal or buffered-journal)",
	)
	// ErrTxnTooLarge reports that a multi-table commit exceeds a
	// cross-target bound (tables, documents, bytes, or decision
	// record capacity). Nothing was staged.
	ErrTxnTooLarge = errors.New(
		"vibedb: database transaction exceeds a bounded limit",
	)
	// ErrTxnLimitsRequired reports that UpdateTables received a zero
	// TxnLimits dimension for a K ≥ 2 commit. The primitive never substitutes
	// defaults; Database.Update owns that normalization.
	ErrTxnLimitsRequired = errors.New(
		"vibedb: database transaction requires explicit non-zero TxnLimits",
	)
	// ErrTxnTable reports a nil target, an unnamed table, a
	// duplicate name, or a DatabaseBatch.Table name outside the member set.
	ErrTxnTable = errors.New(
		"vibedb: invalid database transaction participant",
	)
	// ErrTxnLogPoisoned reports that a prior decision-sync failure poisoned the
	// catalog-scoped transaction log. Close and reopen the database to resolve
	// the unknown outcome before retrying.
	ErrTxnLogPoisoned = errors.New(
		"vibedb: database transaction log is poisoned after an unknown commit outcome",
	)
)

// TxnLogOptions configures transaction-log construction and recovery. A zero Capacity selects the decision-log
// package default at mint time. SealedCapacity requires a non-zero exact
// Capacity. Its allocation is strict unless PortableCapacity is enabled.
type TxnLogOptions struct {
	Capacity       uint64
	SealedCapacity bool
	// PortableCapacity permits fixed-size sidecars without a private physical reservation.
	PortableCapacity bool
}

// ValidateTxnLogOptions validates the transaction-marker geometry without
// opening a directory or creating txn.vtm. Unsealed zero capacity retains the
// storeio default; a sealed profile must name one exact supported geometry.
func ValidateTxnLogOptions(options TxnLogOptions) error {
	if options.PortableCapacity && !options.SealedCapacity {
		return fmt.Errorf("%w: portable capacity requires sealed geometry", ErrSealedJournalCapacity)
	}
	if options.SealedCapacity &&
		(options.Capacity == 0 ||
			options.Capacity > storeio.TxnMarkerMaxCapacityBytes ||
			options.Capacity%storeio.TxnMarkerMinSectorSize != 0) {
		return fmt.Errorf(
			"%w: sealed transaction log requires an exact sector-aligned capacity",
			ErrSealedJournalCapacity,
		)
	}
	return nil
}

// TxnLog owns one database directory's txn.vtm decision log: lazy mint under
// the L2 creation fence, decision append/sync, epoch recycle under pressure,
// undischarged-decision accounting, and catalog-scope poison after a decision
// sync failure.
type TxnLog struct {
	dir  string
	path string
	root *os.Root
	// rootInfo is the physical directory identity captured from root. It lets
	// lazy mint reject mismatched targets before creating txn.vtm.
	rootInfo os.FileInfo
	opts     TxnLogOptions

	commitMu  sync.Mutex
	idleBatch *checkpointGroupBatchWorkspace // one detached small batch, protected by commitMu
	barriers  *memberBarriers
	marker    *storeio.TxnMarker
	// nextTxnID is monotonic within the current epoch, seeded from the open
	// scan's MaxTxnID (or 1 for a fresh mint).
	nextTxnID uint64
	// undischarged counts decisions whose target journals may still hold
	// matching kind-4 records. Recycle is legal only when this is zero and no
	// registered journal holds a current-epoch conditional.
	undischarged int
	poison       error
	// checkpointGroup exclusively owns decision append/recycle while attached.
	// It is protected by commitMu. Ordinary UpdateTables must never borrow
	// the marker during that interval.
	checkpointGroup        *CheckpointGroup
	checkpointGroupRetired bool

	regMu       sync.Mutex
	registered  map[*Table]struct{}
	collections []*Table
}

func (l *TxnLog) checkpointGroupOwned() bool {
	if l == nil {
		return false
	}
	l.commitMu.Lock()
	owned := l.checkpointGroup != nil
	l.commitMu.Unlock()
	return owned
}

func (l *TxnLog) checkpointGroupMutationFenced() bool {
	if l == nil {
		return false
	}
	l.commitMu.Lock()
	fenced := l.checkpointGroup != nil || l.checkpointGroupRetired
	l.commitMu.Unlock()
	return fenced
}

// NewTxnLog constructs an unminted decision-log owner for a fresh catalog.
// Any pre-existing txn.vtm is refused: only OpenTablesWithTransactions
// may reopen a marker because decision-log recycle requires the complete live
// target catalog. The mint fence runs at the head of the first K ≥ 2
// commit.
func NewTxnLog(dir string, options TxnLogOptions) (*TxnLog, error) {
	log, err := newTxnLogDirectory(dir, options)
	if err != nil {
		return nil, err
	}
	if err := rejectCheckpointGroupCertificate(log.root); err != nil {
		_ = log.Close()
		return nil, err
	}
	if _, err := log.root.Lstat(txnMarkerFilename); err == nil {
		_ = log.Close()
		return nil, ErrTransactionLogRecoveryRequired
	} else if !os.IsNotExist(err) {
		_ = log.Close()
		return nil, err
	}
	holds, err := directoryHoldsAnyConditional(log.root)
	if err != nil {
		_ = log.Close()
		return nil, err
	}
	if holds {
		_ = log.Close()
		return nil, fmt.Errorf(
			"%w: fresh transaction log directory retains conditional records",
			ErrTransactionLogMissing,
		)
	}
	return log, nil
}

func newTxnLogDirectory(
	dir string, options TxnLogOptions,
) (*TxnLog, error) {
	if dir == "" {
		return nil, fmt.Errorf("vibedb: transaction log requires a directory")
	}
	if err := ValidateTxnLogOptions(options); err != nil {
		return nil, err
	}
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	dir, err = filepath.EvalSymlinks(filepath.Clean(absolute))
	if err != nil {
		return nil, err
	}
	dir = filepath.Clean(dir)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	rootInfo, err := root.Stat(".")
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	path := filepath.Join(dir, txnMarkerFilename)
	log := &TxnLog{
		dir:        dir,
		path:       path,
		root:       root,
		rootInfo:   rootInfo,
		opts:       options,
		nextTxnID:  1,
		registered: make(map[*Table]struct{}),
	}
	return log, nil
}

// Options returns the retained transaction-marker profile. The returned value
// is a snapshot; changing it does not reconfigure the log.
func (l *TxnLog) Options() TxnLogOptions {
	if l == nil {
		return TxnLogOptions{}
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	return l.opts
}

// ReconfigureUnminted replaces the retained transaction-marker profile before
// txn.vtm exists. It never opens or adopts an existing marker and performs no
// durable writes. Every registered table must still be the exact regular
// entry in this log's pinned physical directory, and the directory must contain
// no conditional recovery record that could depend on an earlier marker.
func (l *TxnLog) ReconfigureUnminted(options TxnLogOptions) error {
	if l == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
	}

	if err := ValidateTxnLogOptions(options); err != nil {
		return err
	}
	if l.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.rootInfo == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	if err := l.verifyRootDirectoryLocked(); err != nil {
		return err
	}
	if l.marker != nil {
		return ErrTransactionLogRecoveryRequired
	}
	if _, err := l.root.Lstat(txnMarkerFilename); err == nil {
		return ErrTransactionLogRecoveryRequired
	} else if !os.IsNotExist(err) {
		return err
	}
	holds, err := directoryHoldsAnyConditional(l.root)
	if err != nil {
		return err
	}
	if holds {
		return ErrTransactionLogMissing
	}
	l.opts = options
	return nil
}

// EnsureMinted eagerly creates txn.vtm with the retained profile. The complete
// registered catalog is re-proved against the pinned directory before create,
// and the created or already-open marker is then re-proved against every
// registered table. A marker that races into existence is refused by the
// same fail-closed O_EXCL fence used by commit.
func (l *TxnLog) EnsureMinted() error {
	if l == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
	}

	if l.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.rootInfo == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	if err := l.verifyRootDirectoryLocked(); err != nil {
		return err
	}
	if err := l.ensureMintedLocked(); err != nil {
		return err
	}
	return l.verifyMarkerDirectoryLocked()
}

// QualifyMinted proves that the retained txn.vtm descriptor, pinned directory,
// and complete registered catalog still name the exact live files opened by
// this log. Unlike EnsureMinted it is strictly read-only: an absent marker is
// an error, and an active CheckpointGroup is authenticated through its fixed
// certificate and membership instead of being treated as permission to borrow
// the group's mutation lane.
func (l *TxnLog) QualifyMinted() error {
	if l == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	l.commitMu.Lock()
	if l.checkpointGroupRetired {
		l.commitMu.Unlock()
		return ErrCheckpointGroupOwned
	}
	group := l.checkpointGroup
	if group != nil {
		// Preserve the group lock order. Close owns g.mu before commitMu and
		// closes the certificate descriptor after releasing commitMu, so a
		// qualifier must dispatch without retaining commitMu and let the group
		// reacquire both locks in that same order.
		l.commitMu.Unlock()
		return group.qualifyLog(l)
	}
	defer l.commitMu.Unlock()
	if l.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.rootInfo == nil || l.marker == nil {
		return fmt.Errorf("vibedb: transaction log marker is not open")
	}
	if err := l.verifyRootDirectoryLocked(); err != nil {
		return err
	}
	if err := l.verifyMarkerDirectoryLocked(); err != nil {
		return err
	}
	return nil
}

func syncTxnLogDirectory(root *os.Root) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	if root == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	directory, err := root.Open(".")
	if err != nil {
		return err
	}
	syncErr := pageio.DataSync(directory)
	closeErr := directory.Close()
	return errors.Join(syncErr, closeErr)
}

// Close closes the underlying decision-log file when present.
func (l *TxnLog) Close() error {
	if l == nil {
		return nil
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	// A failed group can still own the files. Stop idle workers even if
	// ownership prevents closing them. A live group can dispatch again.
	if l.barriers != nil {
		close(l.barriers.queue)
		l.barriers = nil
	}
	if l.checkpointGroup != nil {
		return ErrCheckpointGroupOwned
	}
	l.idleBatch = nil
	var markerErr, rootErr error
	if l.marker != nil {
		markerErr = l.marker.Close()
	}
	l.marker = nil
	if l.root != nil {
		rootErr = l.root.Close()
		l.root = nil
	}
	return errors.Join(markerErr, rootErr)
}

// ValidateTables proves that every named table is an exact live
// regular-file entry in the physical directory owned by this transaction log.
// It performs no registration, marker minting, staging, or publication.
//
// Integration layers use this before they admit work whose apply path may
// require a multi-table decision. The commit path repeats the same proof:
// this construction-time check prevents a static wiring error from being
// discovered only after a committed command reaches apply; it is not a lease
// over future namespace changes.
func (l *TxnLog) ValidateTables(members []NamedTable) error {
	ordered, err := validateTxnMembers(members)
	if err != nil {
		return err
	}
	if len(ordered) == 0 {
		return nil
	}
	if l == nil {
		return fmt.Errorf("%w: nil transaction log", ErrTxnTable)
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	walBacked := l.checkpointGroup != nil && l.checkpointGroup.walBacked
	adopt := l.checkpointGroup != nil && l.checkpointGroup.opts.WALBackedAdoptExisting
	return l.validateTablesForModeLocked(ordered, walBacked, adopt)
}

func (l *TxnLog) validateTablesForMode(members []NamedTable, walBacked, adoptExisting bool) error {
	ordered, err := validateTxnMembers(members)
	if err != nil {
		return err
	}
	if len(ordered) == 0 {
		return nil
	}
	if l == nil {
		return fmt.Errorf("%w: nil transaction log", ErrTxnTable)
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	return l.validateTablesForModeLocked(ordered, walBacked, adoptExisting)
}

// validateTablesLocked performs ValidateTables' live-handle and
// directory proof while commitMu is held. Commit admission uses it before
// adding caller-supplied handles to the persistent catalog registry, so a
// definite invalid-member refusal cannot brick all later commits.
func (l *TxnLog) validateTablesLocked(ordered []NamedTable) error {
	walBacked := l.checkpointGroup != nil && l.checkpointGroup.walBacked
	adopt := l.checkpointGroup != nil && l.checkpointGroup.opts.WALBackedAdoptExisting
	return l.validateTablesForModeLocked(ordered, walBacked, adopt)
}

func (l *TxnLog) validateTablesForModeLocked(ordered []NamedTable, walBacked, adoptExisting bool) error {
	if l.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.rootInfo == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	if l.marker != nil {
		current, currentErr := l.marker.EntryCurrent()
		if currentErr != nil {
			return fmt.Errorf("vibedb: prove transaction log entry: %w", currentErr)
		}
		if !current {
			return fmt.Errorf(
				"%w: transaction log entry changed while open",
				storeio.ErrTxnMarkerCorrupt,
			)
		}
	}
	var stackOrder [8]NamedTable
	var members []NamedTable
	if len(ordered) <= len(stackOrder) {
		members = stackOrder[:len(ordered)]
	} else {
		members = make([]NamedTable, len(ordered))
	}
	copy(members, ordered)
	sortNamedTableSnapshotOrder(members)
	for i := range members {
		members[i].Table.writer.Lock()
	}
	defer func() {
		for i := len(members) - 1; i >= 0; i-- {
			members[i].Table.writer.Unlock()
		}
	}()
	for i := range members {
		collection := members[i].Table
		name := members[i].Name
		if collection.closed {
			return fmt.Errorf("%w: closed table %q", ErrTxnTable, name)
		}
		if failure := collection.PersistenceError(); failure != nil {
			return fmt.Errorf("vibedb: table %q persistence: %w", name, failure)
		}
		if walBacked {
			if adoptExisting {
				if !walBackedAdoptableMember(collection) {
					return fmt.Errorf("%w: %s", ErrDatabaseTransactionUnsupportedLane, name)
				}
			} else if !walBackedCheckpointLaneSupported(collection) {
				return fmt.Errorf("%w: %s", ErrDatabaseTransactionUnsupportedLane, name)
			}
		} else if !databaseTxnLaneSupported(collection) {
			return fmt.Errorf("%w: %s", ErrDatabaseTransactionUnsupportedLane, name)
		}
		if collection.file == nil {
			return fmt.Errorf("%w: closed table %q", ErrTxnTable, name)
		}
		var matches bool
		var matchErr error
		if l.marker != nil {
			matches, matchErr = l.marker.MatchesFileDirectory(collection.file)
		} else {
			matches, matchErr = storeio.FileMatchesDirectory(l.rootInfo, collection.file)
		}
		if matchErr != nil {
			return fmt.Errorf(
				"vibedb: prove table %q transaction directory: %w",
				name, matchErr,
			)
		}
		if !matches {
			return fmt.Errorf("%w: %s", ErrTransactionLogDirectoryMismatch, name)
		}
	}
	return nil
}

// registerTable records c as catalog-scoped under this log so a later
// decision-sync failure poisons it alongside commit targets.
func (l *TxnLog) registerTable(c *Table) {
	if l == nil || c == nil {
		return
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	l.registerTableLocked(c)
}

func (l *TxnLog) registerTableUnlessCheckpointGroup(c *Table) error {
	if l == nil || c == nil {
		return nil
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
	}
	l.registerTableLocked(c)
	return nil
}

// AdoptTable attaches a freshly published table to an already-open
// catalog transaction log. It is intentionally not a recovery API: the
// table must have an empty paired journal. The proof and registration run
// under the log commit fence, so the handle cannot be admitted concurrently
// with a decision append.
func (l *TxnLog) AdoptTable(c *Table) error {
	if l == nil || c == nil {
		return fmt.Errorf("%w: nil table", ErrTxnTable)
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
	}
	if l.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, l.poison)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed || c.file == nil || !databaseTxnLaneSupported(c) {
		return fmt.Errorf("%w: table is not transaction-capable", ErrTxnTable)
	}
	if !c.journalEnabled() || c.journal.Cursor() != 0 {
		return fmt.Errorf(
			"%w: adopted table journal is not empty", ErrTxnTable,
		)
	}
	matches, err := storeio.FileMatchesDirectory(l.rootInfo, c.file)
	if err != nil {
		return fmt.Errorf(
			"vibedb: prove adopted table transaction directory: %w", err,
		)
	}
	if !matches {
		return ErrTransactionLogDirectoryMismatch
	}
	l.registerTableLocked(c)
	return nil
}

func (l *TxnLog) registerTableLocked(c *Table) {
	if c == nil {
		return
	}
	l.regMu.Lock()
	defer l.regMu.Unlock()
	if _, ok := l.registered[c]; ok {
		return
	}
	l.registered[c] = struct{}{}
	l.collections = append(l.collections, c)
}

// DetachTable removes one live table from this log's catalog scope.
// If the current marker contains decisions, detach first folds every registered
// target past its current-epoch conditionals and recycles the marker to an
// empty epoch. It then checkpoints the target's remaining ordinary journal
// window so the exact handle can be passed back to [TxnLog.AdoptTable] if
// the caller's catalog mutation definitely did not publish.
//
// The complete discharge and unregister run under commitMu. On error the
// table remains registered; callers must not close or unlink it. The
// caller must keep the table out of concurrent UpdateTables member
// sets until the catalog mutation publishes or AdoptTable rolls it back,
// because a commit automatically registers every supplied member.
func (l *TxnLog) DetachTable(c *Table) error {
	if l == nil || c == nil {
		return fmt.Errorf("%w: nil table", ErrTxnTable)
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
	}

	l.regMu.Lock()
	_, registered := l.registered[c]
	l.regMu.Unlock()
	if !registered {
		return nil
	}
	if l.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.rootInfo == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	// A failed decision append can leave durable conditional prepares while the
	// marker cursor remains zero. Cursor position therefore cannot prove there
	// is nothing to resolve; rescan and discharge every registered journal
	// whenever a marker exists before detaching catalog ownership.
	if l.marker != nil {
		if err := l.foldLaggardsAndRecycleLocked(); err != nil {
			return err
		}
	}

	// A marker recycle consumes every conditional window, but the target may
	// still hold a later ordinary atomic/delta window. Empty that window too so
	// rollback can use AdoptTable's deliberately strict empty-journal seam.
	c.writer.Lock()
	var checkpointErr error
	if c.closed || c.file == nil || !databaseTxnLaneSupported(c) {
		checkpointErr = fmt.Errorf(
			"%w: table is not transaction-capable", ErrTxnTable,
		)
	} else if c.journalEnabled() && c.journal.Cursor() != 0 {
		checkpointErr = c.checkpointPastConditionalsLocked(nil, 0)
	}
	c.writer.Unlock()
	if checkpointErr != nil {
		return checkpointErr
	}

	l.unregisterTableLocked(c)
	return nil
}

func (l *TxnLog) unregisterTable(c *Table) {
	if l == nil || c == nil {
		return
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	l.unregisterTableLocked(c)
}

func (l *TxnLog) unregisterTableLocked(c *Table) {
	l.regMu.Lock()
	defer l.regMu.Unlock()
	if _, ok := l.registered[c]; !ok {
		return
	}
	delete(l.registered, c)
	for i := range l.collections {
		if l.collections[i] != c {
			continue
		}
		copy(l.collections[i:], l.collections[i+1:])
		l.collections[len(l.collections)-1] = nil
		l.collections = l.collections[:len(l.collections)-1]
		break
	}
}

// A marker append, sync or recycle can fail after reaching disk. Fence
// every registered writer until reopen, including tables outside this commit.
// Snapshot the registry before taking any table's visibility locks.
func (l *TxnLog) poisonMarkerLocked(cause error) error {
	l.poison = journalCommitOutcomeUnknown(cause)
	for _, c := range l.registeredTables() {
		_ = joinCatalogCommitOutcomeUnknown(c, cause)
	}
	return l.poison
}

func (l *TxnLog) registeredTables() []*Table {
	l.regMu.Lock()
	defer l.regMu.Unlock()
	out := make([]*Table, len(l.collections))
	copy(out, l.collections)
	return out
}

// DatabaseBatch is the per-commit staging handle passed to UpdateTables /
// Database.Update. Table returns the WriteBatch for a member name;
// TableHandle avoids a name lookup when the caller already owns the
// authenticated, pre-opened durable handle.
type writeBatchIndex struct {
	members []NamedTable
	batches []*WriteBatch
	nameIdx *bytemap.Table[uint32]
}

func (ix writeBatchIndex) get(name string) *WriteBatch {
	if len(ix.members) != len(ix.batches) {
		return nil
	}
	if len(ix.members) <= 8 || ix.nameIdx == nil {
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

var txnBatchWorkspacePool = sync.Pool{
	New: func() any {
		return &checkpointGroupBatchWorkspace{}
	},
}

// Keep one small reusable workspace independent of GC. Larger batches
// and concurrent callers still share the reclaimable pool. Never wait for
// another commit to finish just to put scratch away.
func (l *TxnLog) returnBatch(ws *checkpointGroupBatchWorkspace) {
	clear(ws.members)
	if ws.smallBatch() && l.commitMu.TryLock() {
		if l.idleBatch == nil && l.root != nil {
			l.idleBatch = ws
			l.commitMu.Unlock()
			return
		}
		l.commitMu.Unlock()
	}
	txnBatchWorkspacePool.Put(ws)
}

const localBatchMembers = 8

func (ws *checkpointGroupBatchWorkspace) smallBatch() bool {
	if cap(ws.members) > localBatchMembers || cap(ws.writeBackings) > localBatchMembers {
		return false
	}
	backings := ws.writeBackings[:cap(ws.writeBackings)]
	for i := range backings {
		w := &backings[i]
		if cap(w.keys)+cap(w.values) > 8192 || cap(w.entries) > 128 || cap(w.position) > 256 {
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
	return updateTables(log, members, limits, fn, nil)
}

// ApplyTableWrites pulls consecutive writes for each member in input order.
// Return ok=false to finish a member. Key and value are borrowed until the
// next call. The same atomicity and limits as UpdateTables apply.
func ApplyTableWrites(log *TxnLog, members []NamedTable, limits TxnLimits, next func(name string) (key, value []byte, remove, ok bool)) error {
	if next == nil {
		return errors.New("vibedb: ApplyTableWrites requires an iterator")
	}
	return updateTables(log, members, limits, nil, next)
}

func updateTables(log *TxnLog, members []NamedTable, limits TxnLimits, fn func(*DatabaseBatch) error, next func(string) ([]byte, []byte, bool, bool)) error {
	if log == nil {
		return fmt.Errorf("%w: nil transaction log", ErrTxnTable)
	}
	log.commitMu.Lock()
	groupOwned := log.checkpointGroup != nil || log.checkpointGroupRetired
	var ws *checkpointGroupBatchWorkspace
	if !groupOwned && len(members) <= localBatchMembers {
		ws, log.idleBatch = log.idleBatch, nil
	}
	log.commitMu.Unlock()
	if groupOwned {
		return ErrCheckpointGroupOwned
	}
	// prepare validates member identities and hints before the callback.
	// Keep a private copy so callback mutations cannot change membership.
	if ws == nil {
		ws = txnBatchWorkspacePool.Get().(*checkpointGroupBatchWorkspace)
	}
	ws.members = append(ws.members[:0], members...)
	ordered := ws.members
	batch, err := ws.prepareBatch(ordered, next != nil)
	if err != nil {
		log.returnBatch(ws)
		return err
	}
	defer func() {
		ws.release()
		log.returnBatch(ws)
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
		return applyWriteBatchViaUpdate(
			dirty[0].Table, ws.batches[singleIdx],
		)
	}

	if err := checkTxnLimits(limits, len(dirty), totalDocs, totalBytes); err != nil {
		return err
	}
	return log.commitMulti(ws, ordered, limits)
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
			if member.Name == "" {
				return nil, ErrTableName
			}
			if member.Table == nil {
				return nil, fmt.Errorf(
					"%w: nil table %q", ErrTxnTable, member.Name,
				)
			}
			if member.BatchDocumentsHint < 0 ||
				member.BatchDocumentsHint > member.Table.options.MaxBatchDocuments {
				return nil, fmt.Errorf(
					"%w: table %q batch hint %d exceeds [0,%d]",
					ErrTxnTable, member.Name, member.BatchDocumentsHint,
					member.Table.options.MaxBatchDocuments,
				)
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
		if member.Name == "" {
			return nil, ErrTableName
		}
		if !seenName.AddString(member.Name) {
			return nil, fmt.Errorf(
				"%w: duplicate name %q", ErrTxnTable, member.Name,
			)
		}
		if member.Table == nil {
			return nil, fmt.Errorf(
				"%w: nil table %q", ErrTxnTable, member.Name,
			)
		}
		if member.BatchDocumentsHint < 0 ||
			member.BatchDocumentsHint > member.Table.options.MaxBatchDocuments {
			return nil, fmt.Errorf(
				"%w: table %q batch hint %d exceeds [0,%d]",
				ErrTxnTable, member.Name, member.BatchDocumentsHint,
				member.Table.options.MaxBatchDocuments,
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
		closeDurableWriteBatch(batch)
	}
}

func closeDurableWriteBatch(batch *WriteBatch) {
	if batch == nil {
		return
	}
	workspace := batch.writeBatchWorkspace
	if workspace != nil && workspace.owner == batch {
		workspace.owner = nil
		workspace.reset()
	}
	batch.writeBatchWorkspace = nil
}

func closeDatabaseBatch(batch *DatabaseBatch) {
	if batch == nil {
		return
	}
	batch.owner = nil
	batch.nameIdx = nil
	batch.members = nil
	batch.batches = nil
}

func applyWriteBatchViaUpdate(c *Table, src *WriteBatch) error {
	if c == nil {
		return ErrClosed
	}
	if src == nil || len(src.entries) == 0 {
		return nil
	}
	return c.applyPreparedPrimaryBatch(src)
}

func databaseTxnLaneSupported(c *Table) bool {
	return c.syncJournalLane() || c.bufferedJournalAckLane()
}

// Test hooks. Production leaves them nil.
var (
	databaseTxnAfterMintHook              func(l *TxnLog)
	databaseTxnAfterStageHook             func(index int, name string) error
	databaseTxnBeforeMarkerRecycleHook    func(l *TxnLog)
	databaseTxnBeforeRetirementAppendHook func(l *TxnLog)
)

func (l *TxnLog) commitMulti(ws *checkpointGroupBatchWorkspace, members []NamedTable, limits TxnLimits) (err error) {
	dirty := ws.dirty
	batches := writeBatchIndex{members: members, batches: ws.batches}
	if len(members) > 8 {
		batches.nameIdx = &ws.nameIdx
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
	}
	if err := l.validateTablesLocked(members); err != nil {
		return err
	}
	for _, member := range members {
		l.registerTableLocked(member.Table)
	}

	if l.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, l.poison)
	}
	// L2 mint fence: complete before any writer is seized for staging, and
	// before any prepare may reference the minted MarkerID.
	if l.marker == nil {
		if err := l.verifyRootDirectoryLocked(); err != nil {
			return err
		}
		if err := l.ensureMintedLocked(); err != nil {
			return err
		}
	}
	if err := l.verifyMarkerDirectoryLocked(); err != nil {
		return err
	}
	if err := l.ensureDecisionRoomLocked(len(dirty)); err != nil {
		return err
	}

	ws.order = append(ws.order[:0], dirty...)
	order := ws.order
	defer clear(order)
	sortNamedTableSnapshotOrder(order)
	for i := range order {
		c := order[i].Table
		c.writer.Lock()
	}
	locked := len(order)
	defer func() {
		for i := locked - 1; i >= 0; i-- {
			order[i].Table.writer.Unlock()
		}
	}()

	for i := range order {
		c := order[i].Table
		if failure := c.PersistenceError(); failure != nil {
			return failure
		}
		if c.closed {
			return ErrClosed
		}
		if !databaseTxnLaneSupported(c) {
			return fmt.Errorf(
				"%w: %s", ErrDatabaseTransactionUnsupportedLane, order[i].Name,
			)
		}
	}
	if l.nextTxnID == ^uint64(0) {
		return fmt.Errorf("%w: transaction id space exhausted", ErrTxnTooLarge)
	}
	if err := canonicalizePrimaryTransactionBatches(dirty, batches, limits); err != nil {
		return err
	}

	ws.staged = slices.Grow(ws.staged[:0], len(order))[:len(order)]
	staged := ws.staged
	defer clear(staged)
	stagedLive := 0
	defer func() {
		if err == nil {
			return
		}
		for i := stagedLive - 1; i >= 0; i-- {
			order[i].Table.unwindStagedPrimaryBatch(&staged[i])
		}
	}()

	for i := range order {
		c := order[i].Table
		wb := batches.get(order[i].Name)
		st, stageErr := c.stageTxnParticipantLocked(wb)
		if stageErr != nil {
			return stageErr
		}
		if !st.live {
			// Absent-only deletes: treat as not participating. Should not
			// reach commitMulti with a dirty Len()>0 that stages empty, but
			// refuse closed rather than preparing a hollow record.
			return fmt.Errorf(
				"%w: staged empty batch for %q", ErrTxnTable, order[i].Name,
			)
		}
		staged[i] = st
		stagedLive = i + 1
		if databaseTxnAfterStageHook != nil {
			if hookErr := databaseTxnAfterStageHook(i, order[i].Name); hookErr != nil {
				return hookErr
			}
		}
	}

	header := l.marker.Header()
	txnID := l.nextTxnID
	l.nextTxnID++
	ws.targets = slices.Grow(ws.targets[:0], len(order))[:len(order)]
	targets := ws.targets
	for i := range order {
		c := order[i].Table
		if prepErr := c.preparePrimaryBatchConditionalLocked(
			&staged[i], header.MarkerID, header.Epoch, txnID, false,
		); prepErr != nil {
			return prepErr
		}
		targets[i] = storeio.TxnTableRef{
			StoreID:            c.storeID,
			JournalID:          c.journalID,
			PreparedGeneration: staged[i].generation,
		}
	}
	// All participants are on the same proven filesystem, but each recovery
	// journal still needs its own durability acknowledgement before the decision
	// can become durable. Issue those independent drains together: on devices
	// where a full-cache drain is expensive this lets the kernel/device coalesce
	// the barriers, while retaining an acknowledgement from every file. The
	// decision append remains strictly after every successful return, so a crash
	// in this window can expose only uncommitted prepared records.
	if err := l.runBarriersLocked(memberOperation{prepare: order}); err != nil {
		return err
	}

	if _, appendErr := l.marker.AppendDecision(txnID, targets); appendErr != nil {
		if errors.Is(appendErr, storeio.ErrTxnMarkerFull) {
			return fmt.Errorf("%w: decision log full", ErrTxnTooLarge)
		}
		// A positional write can report a short/error result after the raw
		// checksummed decision body reached the page cache. Padding is not part of
		// the authenticated record, so reopen may still observe a committed
		// decision. Treat every unexpected append failure as catalog-wide unknown
		// outcome; only the fully preflighted capacity refusal is definite.
		return l.poisonMarkerLocked(appendErr)
	}
	if syncErr := l.marker.Sync(); syncErr != nil {
		return l.poisonMarkerLocked(syncErr)
	}
	l.undischarged++

	// Publish is infallible by construction: every fallible prepare completed
	// and the decision is durable. Acquire every gate in snapshot order, flip,
	// then release gates and writers LIFO.
	for i := range order {
		c := order[i].Table
		c.snapshotGate.Lock()
	}
	for i := range order {
		c := order[i].Table
		c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
		c.publishPrimaryBatchGateHeld(staged[i])
		staged[i].live = false
	}
	for i := len(order) - 1; i >= 0; i-- {
		order[i].Table.snapshotGate.Unlock()
	}
	stagedLive = 0
	return nil
}

func (l *TxnLog) verifyRootDirectoryLocked() error {
	if l == nil || l.root == nil || l.rootInfo == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	l.regMu.Lock()
	defer l.regMu.Unlock()
	for _, collection := range l.collections {
		if collection == nil || collection.file == nil {
			return fmt.Errorf("%w: nil registered table", ErrTxnTable)
		}
		matches, err := storeio.FileMatchesDirectory(l.rootInfo, collection.file)
		if err != nil {
			return fmt.Errorf(
				"vibedb: prove table transaction directory: %w", err,
			)
		}
		if !matches {
			return ErrTransactionLogDirectoryMismatch
		}
	}
	return nil
}

func (l *TxnLog) verifyMarkerDirectoryLocked() error {
	if l == nil || l.marker == nil {
		return fmt.Errorf("vibedb: transaction log marker is not open")
	}
	current, err := l.marker.EntryCurrent()
	if err != nil {
		return fmt.Errorf("vibedb: prove transaction log entry: %w", err)
	}
	if !current {
		return fmt.Errorf(
			"%w: transaction log entry changed while open",
			storeio.ErrTxnMarkerCorrupt,
		)
	}
	l.regMu.Lock()
	defer l.regMu.Unlock()
	for _, collection := range l.collections {
		if collection == nil || collection.file == nil {
			return fmt.Errorf("%w: nil registered table", ErrTxnTable)
		}
		matches, err := l.marker.MatchesFileDirectory(collection.file)
		if err != nil {
			return fmt.Errorf(
				"vibedb: prove table transaction directory: %w", err,
			)
		}
		if !matches {
			return ErrTransactionLogDirectoryMismatch
		}
	}
	return nil
}

func (l *TxnLog) ensureMintedLocked() error {
	if l.marker != nil {
		return nil
	}
	marker, err := storeio.CreateTxnMarkerAt(
		l.root, txnMarkerFilename,
		storeio.TxnMarkerOptions{
			Capacity: l.opts.Capacity, SealedCapacity: l.opts.SealedCapacity, PortableCapacity: l.opts.PortableCapacity,
		},
	)
	if err != nil {
		if os.IsExist(err) {
			// Absence at NewTxnLog is not an ownership lease. A racing creator or
			// an earlier unknown mint outcome may own this entry and may later name
			// participants unknown to this handle. Never adopt it here.
			refusal := fmt.Errorf(
				"%w: transaction marker appeared before mint",
				ErrTransactionLogRecoveryRequired,
			)
			l.poison = refusal
			return refusal
		}
		return err
	}
	l.marker = marker
	l.nextTxnID = 1
	l.undischarged = 0
	if databaseTxnAfterMintHook != nil {
		databaseTxnAfterMintHook(l)
	}
	return nil
}

func (l *TxnLog) ensureDecisionRoomLocked(targetCount int) error {
	padded, ok := txnDecisionRecordBytes(targetCount)
	if !ok {
		return fmt.Errorf(
			"%w: decision participant capacity", ErrTxnTooLarge,
		)
	}
	if l.marker == nil {
		return fmt.Errorf("vibedb: decision log mint missing before capacity check")
	}
	if l.marker.NextSequence() == 0 {
		return fmt.Errorf(
			"%w: decision-log sequence space exhausted", ErrTxnTooLarge,
		)
	}
	if l.marker.Cursor()+uint64(padded) <= l.marker.Header().Capacity {
		return nil
	}
	if err := l.foldLaggardsAndRecycleLocked(); err != nil {
		return err
	}
	if l.marker.Cursor()+uint64(padded) <= l.marker.Header().Capacity {
		return nil
	}
	return fmt.Errorf(
		"%w: decision record does not fit an empty log", ErrTxnTooLarge,
	)
}

func txnDecisionRecordBytes(targetCount int) (int, bool) {
	return storeio.TxnDecisionRecordPaddedSize(targetCount)
}

func (l *TxnLog) foldLaggardsAndRecycleLocked() error {
	header := l.marker.Header()
	decisions, err := rescanTxnLogMarker(l)
	if err != nil {
		return err
	}
	for _, c := range l.registeredTables() {
		c.writer.Lock()
		holds, holdsErr := c.journalHoldsConditional(header.MarkerID, header.Epoch)
		var foldErr error
		if holdsErr == nil && holds {
			foldErr = c.checkpointPastConditionalsLocked(
				targetBindingResolver(decisions, c.storeID, c.journalID),
				decisions.Epoch(),
			)
		}
		c.writer.Unlock()
		if holdsErr != nil || foldErr != nil {
			return errors.Join(holdsErr, foldErr)
		}
	}
	for _, c := range l.registeredTables() {
		c.writer.Lock()
		holds, holdsErr := c.journalHoldsConditional(header.MarkerID, header.Epoch)
		c.writer.Unlock()
		if holdsErr != nil {
			return holdsErr
		}
		if holds {
			return fmt.Errorf(
				"vibedb: decision log recycle blocked by conditional records",
			)
		}
	}
	// The registered catalog is complete for transaction recovery, but retired
	// or crash-orphaned sidecars can intentionally remain until their namespace
	// cleanup fence succeeds. Never recycle away the only decisions that can
	// resolve such a conditional. Cleanup may remove the sidecar and a later
	// reopen/recycle will re-evaluate this same directory-wide predicate.
	directoryHolds, err := directoryHoldsAnyConditional(l.root)
	if err != nil {
		return err
	}
	if directoryHolds {
		return fmt.Errorf(
			"vibedb: decision log recycle blocked by an unregistered conditional journal",
		)
	}
	if databaseTxnBeforeMarkerRecycleHook != nil {
		databaseTxnBeforeMarkerRecycleHook(l)
	}
	if recycleErr := l.marker.Recycle(header.Epoch + 1); recycleErr != nil {
		// A recycle header write or sync may already have published the next
		// epoch even though the in-memory marker deliberately retains the old
		// header. No later decision may be appended through that stale view.
		// Treat every recycle failure as an unknown catalog-wide outcome and
		// require a complete reopen/reconciliation before further work.
		return l.poisonMarkerLocked(recycleErr)
	}
	l.undischarged = 0
	return nil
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
	log, err := ensureDatabaseTxnLog(d)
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

// Database↔TxnLog registry. Sharded across 64 cache-line-padded RCU buckets
// with flat immutable entry slices so lookupDatabaseTxnLog is wait-free (1
// atomic load, 0 locks, 0 Go map scans, 0 allocs) and concurrent open/close
// operations across databases never serialize on a single global mutex.
const databaseTxnRegistryShardCount = 64

type databaseTxnEntry struct {
	db  *Database
	log *TxnLog
}

type databaseTxnShard struct {
	mu   sync.Mutex
	snap atomic.Pointer[[]databaseTxnEntry]
	_    [112]byte
}

var databaseTxnRegistryShards [databaseTxnRegistryShardCount]databaseTxnShard

func databaseTxnShardFor(d *Database) *databaseTxnShard {
	h := d.registryID * 0x9e3779b97f4a7c15
	h ^= h >> 32
	return &databaseTxnRegistryShards[h&(databaseTxnRegistryShardCount-1)]
}

func attachDatabaseTxnLog(d *Database, l *TxnLog) {
	if d == nil || l == nil {
		return
	}
	s := databaseTxnShardFor(d)
	s.mu.Lock()
	defer s.mu.Unlock()
	var old []databaseTxnEntry
	if p := s.snap.Load(); p != nil {
		old = *p
	}
	for i := range old {
		if old[i].db == d {
			next := slices.Clone(old)
			next[i].log = l
			s.snap.Store(&next)
			return
		}
	}
	next := make([]databaseTxnEntry, len(old)+1)
	copy(next, old)
	next[len(old)] = databaseTxnEntry{db: d, log: l}
	s.snap.Store(&next)
}

func lookupDatabaseTxnLog(d *Database) *TxnLog {
	if d == nil {
		return nil
	}
	p := databaseTxnShardFor(d).snap.Load()
	if p == nil {
		return nil
	}
	for _, entry := range *p {
		if entry.db == d {
			return entry.log
		}
	}
	return nil
}

func detachDatabaseTxnLog(d *Database) *TxnLog {
	if d == nil {
		return nil
	}
	s := databaseTxnShardFor(d)
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.snap.Load()
	if p == nil {
		return nil
	}
	old := *p
	for i := range old {
		if old[i].db == d {
			l := old[i].log
			if len(old) == 1 {
				s.snap.Store(nil)
				return l
			}
			next := make([]databaseTxnEntry, len(old)-1)
			copy(next, old[:i])
			copy(next[i:], old[i+1:])
			s.snap.Store(&next)
			return l
		}
	}
	return nil
}

func ensureDatabaseTxnLog(d *Database) (*TxnLog, error) {
	if d == nil {
		return nil, ErrDatabaseClosed
	}
	if l := lookupDatabaseTxnLog(d); l != nil {
		return l, nil
	}
	s := databaseTxnShardFor(d)
	s.mu.Lock()
	defer s.mu.Unlock()
	var old []databaseTxnEntry
	if p := s.snap.Load(); p != nil {
		old = *p
	}
	for _, entry := range old {
		if entry.db == d && entry.log != nil {
			return entry.log, nil
		}
	}
	l, err := NewTxnLog(d.dir, TxnLogOptions{})
	if err != nil {
		return nil, err
	}
	next := make([]databaseTxnEntry, len(old)+1)
	copy(next, old)
	next[len(old)] = databaseTxnEntry{db: d, log: l}
	s.snap.Store(&next)
	return l, nil
}
