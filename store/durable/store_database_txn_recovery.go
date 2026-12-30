package durable

import (
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/bytemap"
)

var (
	// ErrTransactionTableMissing reports that a durable decision names a
	// target whose table file or journal is missing or mismatched,
	// and no target-retired record covers that StoreID.
	ErrTransactionTableMissing = errors.New(
		"vibedb: a committed database transaction names a missing table",
	)
	// ErrTransactionLogMissing reports that table journals hold uncovered
	// conditional transaction records but the database's decision log is
	// absent or unusable. By the mint fence this state is unreachable by
	// crash; presumed abort would silently roll back acknowledged commits.
	ErrTransactionLogMissing = errors.New(
		"vibedb: table journals hold conditional transaction records but the database's decision log is missing",
	)
	// ErrTransactionLogRecoveryRequired reports that txn.vtm already exists and
	// may name targets outside the caller's current set. Existing decision
	// logs may be opened only by a complete-catalog recovery operation.
	ErrTransactionLogRecoveryRequired = errors.New(
		"vibedb: existing transaction decision log requires complete catalog recovery",
	)
	// ErrTransactionLogDirectoryMismatch reports a decision log paired with a
	// table file from another directory. Transaction identities are scoped
	// to one catalog directory and must never be reused across databases.
	ErrTransactionLogDirectoryMismatch = errors.New(
		"vibedb: transaction decision log and table belong to different directories",
	)
)

// databaseTxnRecovery is the loaded decision-log state OpenDatabase and the
// complete-catalog caller-owned recovery path share before replay begins.
type databaseTxnRecovery struct {
	dir       string
	log       *TxnLog
	decisions *storeio.TxnDecisions
	// absent is true when txn.vtm is not present (or was removed as mint
	// residue). Tables open with the L1/L3 absent-log resolver.
	absent bool
}

// TransactionTableOpen is one caller-owned table descriptor and its
// exact durable open profile. OpenTablesWithTransactions never closes
// File, on success or error.
type TransactionTableOpen struct {
	File    *os.File
	Options Options
	// RetainJournal is an optional startup hint for a local publisher.
	// It cannot bypass replay, affect transaction decisions or pin capacity.
	RetainJournal func(id [16]byte, base, sequence uint64) bool
}

// checkpointGroupGenericCatalogAfterPrecheckHook is a package-test seam for
// the directory-certificate check to marker-open interval. Production leaves
// it nil.
var checkpointGroupGenericCatalogAfterPrecheckHook func()

// OpenTablesWithTransactions is the sole current recovery entry point for
// a caller-owned catalog. It proves every descriptor belongs to dir, opens and
// scan-validates the complete set without replay, validates every decision and
// exact prepare binding across that set, then replays and reconciles as one
// private phase. It returns tables in request order only after all phases
// succeed. On error it resource-closes every constructed engine and the
// transaction log without flushing or recycling an unreplayed journal; the
// caller retains every File descriptor.
func OpenTablesWithTransactions(
	dir string,
	txnOptions TxnLogOptions,
	requests []TransactionTableOpen,
) ([]*Table, *TxnLog, error) {
	if len(requests) > MaxSnapshotTables {
		return nil, nil, fmt.Errorf("%w: transaction catalog has %d tables, maximum %d", ErrTxnTooLarge, len(requests), MaxSnapshotTables)
	}
	log, err := newTxnLogDirectory(dir, txnOptions)
	if err != nil {
		return nil, nil, err
	}
	if err := validateTransactionTableRequests(log.rootInfo, requests); err != nil {
		return nil, nil, errors.Join(err, log.Close())
	}
	// Format 0 replaces txn.vtm as the commit authority. Reject before loading
	// marker recovery: that load may otherwise reconcile or recycle records
	// whose certified suffix must instead be presumed aborted.
	if err := rejectCheckpointGroupCertificate(log.root); err != nil {
		return nil, nil, errors.Join(err, log.Close())
	}
	if checkpointGroupGenericCatalogAfterPrecheckHook != nil {
		checkpointGroupGenericCatalogAfterPrecheckHook()
	}
	// Close the precheck-to-recovery interval with one non-recursive read lease.
	// It remains held through marker reconciliation and all participant opens,
	// so generic recovery cannot mutate txn.vtm or a member journal after a
	// certificate has been published. Member opens are told the outer lease is
	// held but retain their post-LockWriter identity/certificate recheck.
	releaseNamespace, err := acquireCheckpointGroupGenericCatalogNamespace(log.root)
	if err != nil {
		return nil, nil, errors.Join(err, log.Close())
	}
	defer releaseNamespace()
	// Request identity is now frozen against the pinned directory. Only after
	// that non-mutating proof may marker recovery remove/fence a mint residue.
	recovery, err := log.loadDatabaseTxnRecovery(requests)
	if err != nil {
		return nil, nil, err
	}
	abort := func(collections []*Table, cause error) ([]*Table, *TxnLog, error) {
		var cleanupErr error
		for i := len(collections) - 1; i >= 0; i-- {
			if collections[i] != nil {
				cleanupErr = errors.Join(cleanupErr, collections[i].closeResources())
			}
		}
		if recovery.log != nil {
			cleanupErr = errors.Join(cleanupErr, recovery.log.Close())
			recovery.log = nil
		}
		return nil, nil, errors.Join(cause, cleanupErr)
	}

	collections := make([]*Table, len(requests))
	seenStores := bytemap.NewTable[int](len(requests))
	for i := range requests {
		collection, openErr := recovery.openTable(requests[i])
		if openErr != nil {
			return abort(collections[:i], openErr)
		}
		collections[i] = collection
		if previous, duplicate := seenStores.Get(collection.storeID[:]); duplicate {
			return abort(collections[:i+1], fmt.Errorf(
				"%w: requests %d and %d have duplicate StoreID %x",
				ErrTxnTable, previous, i, collection.storeID,
			))
		}
		seenStores.Put(collection.storeID[:], i)
	}
	if err := recovery.preflightAndReplay(collections, requests); err != nil {
		return abort(collections, err)
	}
	if err := recovery.reconcileAfterOpens(collections); err != nil {
		return abort(collections, err)
	}
	log = recovery.log
	recovery.log = nil
	return collections, log, nil
}

// preflightAndReplay separates catalog recovery into a
// read-only validation phase and a mutating replay phase. No member journal is
// applied or recycled until every table and every marker target has
// been validated against the complete opened catalog.
func (recovery *databaseTxnRecovery) preflightAndReplay(
	collections []*Table, requests []TransactionTableOpen,
) error {
	if recovery == nil {
		return nil
	}
	if recovery.decisions != nil {
		if err := validateTxnDecisionWatermarks(
			recovery.decisions, collections,
		); err != nil {
			return err
		}
		if _, err := validateTxnDecisionTables(
			recovery.decisions, collections,
		); err != nil {
			return err
		}
	}
	for _, c := range collections {
		if c == nil || !c.journalEnabled() {
			continue
		}
		resolve, epoch := recovery.resolverFor(c)
		if err := c.preflightRecoveryJournalResolved(resolve, epoch); err != nil {
			return err
		}
	}
	// A live prepare can outlast this process. Fence its validated
	// decision once per catalog before retaining any participant window.
	markerSynced := false
	for i, c := range collections {
		if c == nil || !c.journalEnabled() {
			continue
		}
		rootGeneration := c.committer.DurableGeneration()
		resolve, epoch := recovery.resolverFor(c)
		keep := false
		if i < len(requests) && requests[i].RetainJournal != nil && c.journal.Cursor() != 0 && rootGeneration <= c.journal.LiveEndGeneration() {
			h := c.journal.Header()
			keep = requests[i].RetainJournal(h.JournalID, h.BaseGeneration, h.BaseSequence)
			if !keep {
				if prior, ok := c.journal.PreviousImageWindow(); ok {
					keep = requests[i].RetainJournal(prior.JournalID, prior.BaseGeneration, prior.BaseSequence)
				}
			}
			if !keep && h.ImageProof != [32]byte{} {
				if base, seq, ok := c.splitArchiveBase(h); ok {
					keep = requests[i].RetainJournal(h.JournalID, base, seq)
				}
			}
		}
		if _, hasPrepare := c.journal.LastConditional(); keep && hasPrepare && !markerSynced {
			if recovery.log == nil || recovery.log.marker == nil {
				return ErrTransactionLogMissing
			}
			if err := recovery.log.marker.Sync(); err != nil {
				return err
			}
			markerSynced = true
		}
		if err := c.replayRecoveryJournalResolvedKeepLocked(
			rootGeneration, resolve, epoch, keep,
		); err != nil {
			return err
		}
	}
	for _, c := range collections {
		if err := c.releaseStagingRegionAtOpen(indexDDLOwner{}); err != nil {
			return err
		}
	}
	return nil
}

func loadDatabaseTxnRecovery(
	dir string, options TxnLogOptions,
) (*databaseTxnRecovery, error) {
	log, err := newTxnLogDirectory(dir, options)
	if err != nil {
		return nil, err
	}
	return log.loadDatabaseTxnRecovery(nil)
}

func (recovery *databaseTxnRecovery) openTable(req TransactionTableOpen) (*Table, error) {
	cfg := collectionOpenConfig{
		deferJournalReplay:           true,
		checkpointGroupNamespaceHeld: true,
	}
	if recovery.absent {
		cfg.absentLog = true
	} else {
		cfg.decisions = recovery.decisions
	}
	return openTable(req.File, req.Options, cfg)
}

func (recovery *databaseTxnRecovery) resolverFor(c *Table) (recoveryJournalDecisionResolver, uint64) {
	if recovery.absent {
		last, _ := c.journal.LastConditional()
		return absentLogResolver(), last.MarkerEpoch
	}
	return targetBindingResolver(recovery.decisions, c.storeID, c.journalID), recovery.decisions.Epoch()
}

func (l *TxnLog) anyConditionalHeld(requests []TransactionTableOpen) (bool, error) {
	holds, holdErr := directoryHoldsAnyConditional(l.root)
	if holdErr == nil && !holds {
		holds, holdErr = requestsHoldAnyConditional(requests)
	}
	return holds, holdErr
}

func (l *TxnLog) openMarkerAtRoot() (*storeio.TxnMarker, *storeio.TxnDecisions, error) {
	return storeio.OpenTxnMarkerAt(
		l.root, txnMarkerFilename,
		storeio.TxnMarkerOptions{
			Capacity: l.opts.Capacity, SealedCapacity: l.opts.SealedCapacity, PortableCapacity: l.opts.PortableCapacity,
		},
	)
}

func (l *TxnLog) loadDatabaseTxnRecovery(requests []TransactionTableOpen) (*databaseTxnRecovery, error) {
	recovery := &databaseTxnRecovery{dir: l.dir, log: l}
	fail := func(err error) (*databaseTxnRecovery, error) { _ = l.Close(); return nil, err }
	checkAbsent := func(wrap error) (*databaseTxnRecovery, error) {
		holds, holdErr := l.anyConditionalHeld(requests)
		if holdErr != nil {
			return fail(holdErr)
		}
		if holds {
			if wrap != nil {
				return fail(fmt.Errorf("%w: %w", ErrTransactionLogMissing, wrap))
			}
			return fail(ErrTransactionLogMissing)
		}
		return nil, nil
	}
	info, statErr := l.root.Lstat(txnMarkerFilename)
	if statErr != nil {
		if !os.IsNotExist(statErr) {
			return fail(statErr)
		}
		if _, err := checkAbsent(nil); err != nil {
			return nil, err
		}
		recovery.absent = true
		return recovery, nil
	}
	if !info.Mode().IsRegular() {
		return fail(fmt.Errorf("%w: %q is not a regular non-symlink file", ErrUnsupportedDatabaseLayout, txnMarkerFilename))
	}
	marker, decisions, err := l.openMarkerAtRoot()
	if err != nil {
		if !errors.Is(err, storeio.ErrTxnMarkerNoValidHeader) {
			return fail(err)
		}
		if _, err := checkAbsent(storeio.ErrTxnMarkerNoValidHeader); err != nil {
			return nil, err
		}
		// L2 creation residue: no journal references the file; remove and
		// reopen as absent so the next commit can create a fresh marker.
		current, identityErr := l.root.Lstat(txnMarkerFilename)
		if identityErr != nil {
			return fail(identityErr)
		}
		if !current.Mode().IsRegular() || !os.SameFile(info, current) {
			return fail(fmt.Errorf("%w: transaction marker changed during mint residue recovery", storeio.ErrTxnMarkerCorrupt))
		}
		if rmErr := l.root.Remove(txnMarkerFilename); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fail(rmErr)
		}
		if syncErr := syncTxnLogDirectory(l.root); syncErr != nil {
			return fail(syncErr)
		}
		recovery.absent = true
		return recovery, nil
	}
	l.marker = marker
	if decisions.MaxTxnID() == ^uint64(0) {
		_ = marker.Close()
		l.marker = nil
		return fail(fmt.Errorf("%w: transaction id space exhausted", ErrTxnTooLarge))
	}
	l.nextTxnID = decisions.MaxTxnID() + 1
	if decisions.MaxTxnID() != 0 {
		l.undischarged = 1
	}
	recovery.decisions = decisions
	return recovery, nil
}

// reconcileAfterOpens validates target presence, clears
// discharge accounting, and applies L4 log-removal when legal. tables is
// every successfully opened catalog member.
func (recovery *databaseTxnRecovery) reconcileAfterOpens(collections []*Table) error {
	if recovery == nil {
		return nil
	}
	for _, c := range collections {
		if recovery.log != nil {
			recovery.log.registerTable(c)
		}
	}
	if recovery.absent || recovery.decisions == nil {
		return nil
	}
	proof, err := validateTxnDecisionTables(recovery.decisions, collections)
	if err != nil {
		return err
	}
	discharged, holds := proof.discharged, proof.holds
	directoryHolds := false
	if discharged && !holds && recovery.log != nil {
		directoryHolds, err = directoryHoldsAnyConditional(recovery.log.root)
		if err != nil {
			return err
		}
	}
	if discharged && !holds && !directoryHolds {
		if recovery.log != nil && recovery.log.opts.SealedCapacity {
			// A sealed marker is part of the caller-qualified physical profile.
			// Keep the already-proved file instead of unlinking and immediately
			// reminting it on every exact open. Its discharged records are harmless;
			// ordinary capacity pressure recycles them under the complete catalog.
			recovery.log.commitMu.Lock()
			recovery.log.undischarged = 0
			recovery.log.commitMu.Unlock()
			return nil
		}
		// L4: remove residue. Re-evaluate from the live opens; a crash around
		// the unlink re-enters open and observes the same predicate.
		if recovery.log != nil {
			recovery.log.commitMu.Lock()
			if recovery.log.marker != nil {
				removeErr := recovery.log.marker.Remove()
				recovery.log.marker = nil
				if removeErr != nil {
					recovery.log.commitMu.Unlock()
					return fmt.Errorf(
						"vibedb: remove discharged transaction log: %w",
						removeErr,
					)
				}
			}
			recovery.log.undischarged = 0
			recovery.log.commitMu.Unlock()
		}
		recovery.absent = true
		recovery.decisions = nil
		return nil
	}
	if discharged && recovery.log != nil {
		recovery.log.commitMu.Lock()
		recovery.log.undischarged = 0
		recovery.log.commitMu.Unlock()
	}
	return nil
}

// retireTableBeforeDrop folds past live conditionals and appends a
// target-retired record when the drop barrier requires it. The caller
// holds the catalog write lock; the table is still open.
func (d *Database) retireTableBeforeDrop(entry *databaseEntry) error {
	log := d.lookupTxnLog()
	if log == nil {
		return nil
	}
	log.commitMu.Lock()
	defer log.commitMu.Unlock()
	if err := log.checkNotCheckpointGroupOwnedLocked(); err != nil {
		return err
	}
	if log.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, log.poison)
	}
	if log.marker == nil {
		return nil
	}
	header := log.marker.Header()
	decisions, err := log.rescanMarker()
	if err != nil {
		return err
	}
	c := entry.collection
	c.writer.Lock()
	holds, holdsErr := c.journalHoldsConditional(header.MarkerID, header.Epoch)
	var foldErr error
	if holdsErr == nil && holds {
		foldErr = c.checkpointPastConditionalsLocked(
			targetBindingResolver(decisions, c.storeID, c.journalID),
			decisions.Epoch(),
		)
	}
	storeID := c.storeID
	c.writer.Unlock()
	if holdsErr != nil || foldErr != nil {
		return errors.Join(holdsErr, foldErr)
	}
	named := txnDecisionsNameStore(decisions, storeID)
	if !holds && !named && log.undischarged == 0 {
		return nil
	}
	if !log.marker.FitsRetirement() {
		// Capacity/sequence exhaustion is known before any append bytes are
		// written. Discharge the complete registered catalog and recycle under
		// the ordinary pressure protocol, then re-evaluate from the new epoch:
		// the retirement is no longer needed once no old decision remains.
		if err := log.foldLaggardsAndRecycleLocked(); err != nil {
			return err
		}
		return nil
	}
	if databaseTxnBeforeRetirementAppendHook != nil {
		databaseTxnBeforeRetirementAppendHook(log)
	}
	if _, err := log.marker.AppendRetirement(storeID); err != nil {
		if errors.Is(err, storeio.ErrTxnMarkerFull) {
			return err
		}
		return log.poisonMarkerLocked(err)
	}
	if err := log.marker.Sync(); err != nil {
		return log.poisonMarkerLocked(err)
	}
	return nil
}

// rescanMarker closes and reopens the decision log under commitMu so
// DropTable observes decisions appended since open. The caller holds
// commitMu; catalog exclusion prevents concurrent commit.
func (l *TxnLog) rescanMarker() (*storeio.TxnDecisions, error) {
	if l == nil || l.marker == nil {
		return nil, nil
	}
	marker, decisions, err := l.openMarkerAtRoot()
	if err != nil {
		return nil, err
	}
	old := l.marker
	sameFile, sameErr := old.SameFile(marker)
	if sameErr != nil || !sameFile || old.Header() != marker.Header() {
		_ = marker.Close()
		if sameErr != nil {
			return nil, sameErr
		}
		return nil, fmt.Errorf(
			"%w: transaction log identity changed during rescan",
			storeio.ErrTxnMarkerCorrupt,
		)
	}
	l.marker = marker
	if err := l.verifyMarkerDirectoryLocked(); err != nil {
		l.marker = old
		_ = marker.Close()
		return nil, err
	}
	if err := old.Close(); err != nil {
		l.marker = nil
		_ = marker.Close()
		return nil, err
	}
	return decisions, nil
}
