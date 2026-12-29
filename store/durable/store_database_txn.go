package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibekit/pageio"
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

func (l *TxnLog) verifyUnownedRootLocked() error {
	if l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
	}
	if l.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.rootInfo == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	return l.verifyRootDirectoryLocked()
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
	if err := l.verifyUnownedRootLocked(); err != nil {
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
				if !collection.canAdoptForWAL() {
					return fmt.Errorf("%w: %s", ErrDatabaseTransactionUnsupportedLane, name)
				}
			} else if !collection.supportsWALBackedCheckpoint() {
				return fmt.Errorf("%w: %s", ErrDatabaseTransactionUnsupportedLane, name)
			}
		} else if !collection.supportsDatabaseTxn() {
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
	if c.closed || c.file == nil || !c.supportsDatabaseTxn() {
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
	if c.closed || c.file == nil || !c.supportsDatabaseTxn() {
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
		_ = c.joinCatalogCommitOutcomeUnknown(cause)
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

func (c *Table) supportsDatabaseTxn() bool {
	return c.syncJournalLane() || c.bufferedJournalAckLane()
}

// Test hooks. Production leaves them nil.
var (
	databaseTxnAfterMintHook              func(l *TxnLog)
	databaseTxnAfterStageHook             func(index int, name string) error
	databaseTxnBeforeMarkerRecycleHook    func(l *TxnLog)
	databaseTxnBeforeRetirementAppendHook func(l *TxnLog)
)
