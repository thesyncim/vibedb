package durable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tablename"
)

type storeIDIndexSlot struct {
	id   [16]byte
	idx  int
	used bool
}

type storeIDIndexTable struct {
	slots []storeIDIndexSlot
	count int
}

func hashStoreID(id [16]byte) uint64 {
	h := binary.LittleEndian.Uint64(id[:8]) ^ (binary.LittleEndian.Uint64(id[8:]) * 0x9e3779b97f4a7c15)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func (t *storeIDIndexTable) init(entries int) {
	if entries <= 0 {
		return
	}
	size := 16
	for size < entries*2 {
		size <<= 1
	}
	t.slots = make([]storeIDIndexSlot, size)
}

func (t *storeIDIndexTable) grow(nextCap int) {
	old := t.slots
	slots := make([]storeIDIndexSlot, nextCap)
	mask := uint64(nextCap - 1)
	for i := range old {
		if !old[i].used {
			continue
		}
		for pos := hashStoreID(old[i].id) & mask; ; pos = (pos + 1) & mask {
			if !slots[pos].used {
				slots[pos] = old[i]
				break
			}
		}
	}
	t.slots = slots
}

func (t *storeIDIndexTable) get(id [16]byte) (int, bool) {
	if t.count == 0 {
		return 0, false
	}
	mask := uint64(len(t.slots) - 1)
	for pos := hashStoreID(id) & mask; ; pos = (pos + 1) & mask {
		s := t.slots[pos]
		if !s.used {
			return 0, false
		}
		if s.id == id {
			return s.idx, true
		}
	}
}

func (t *storeIDIndexTable) set(id [16]byte, idx int) {
	if len(t.slots) == 0 {
		t.grow(16)
	}
	mask := uint64(len(t.slots) - 1)
	for pos := hashStoreID(id) & mask; ; pos = (pos + 1) & mask {
		s := &t.slots[pos]
		if !s.used {
			if (t.count+1)*2 > len(t.slots) {
				t.grow(len(t.slots) * 2)
				t.set(id, idx)
				return
			}
			*s = storeIDIndexSlot{id: id, idx: idx, used: true}
			t.count++
			return
		}
		if s.id == id {
			s.idx = idx
			return
		}
	}
}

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
		return nil, nil, fmt.Errorf(
			"%w: transaction catalog has %d tables, maximum %d",
			ErrTxnTooLarge, len(requests), MaxSnapshotTables,
		)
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
	abort := func(collections []*Table, cause error) (
		[]*Table, *TxnLog, error,
	) {
		cleanupErr := error(nil)
		for i := len(collections) - 1; i >= 0; i-- {
			if collections[i] != nil {
				cleanupErr = errors.Join(
					cleanupErr, collections[i].closeResources(),
				)
			}
		}
		if recovery.log != nil {
			cleanupErr = errors.Join(cleanupErr, recovery.log.Close())
			recovery.log = nil
		}
		return nil, nil, errors.Join(cause, cleanupErr)
	}

	collections := make([]*Table, len(requests))
	var seenStores storeIDIndexTable
	seenStores.init(len(requests))
	for i := range requests {
		cfg := collectionOpenConfig{
			deferJournalReplay:           true,
			checkpointGroupNamespaceHeld: true,
		}
		if recovery.absent {
			cfg.absentLog = true
		} else {
			cfg.decisions = recovery.decisions
		}
		collection, openErr := openTable(
			requests[i].File, requests[i].Options, cfg,
		)
		if openErr != nil {
			return abort(collections[:i], openErr)
		}
		collections[i] = collection
		if previous, duplicate := seenStores.get(collection.storeID); duplicate {
			return abort(collections[:i+1], fmt.Errorf(
				"%w: requests %d and %d have duplicate StoreID %x",
				ErrTxnTable, previous, i, collection.storeID,
			))
		}
		seenStores.set(collection.storeID, i)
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

func validateTransactionTableRequests(
	directory os.FileInfo, requests []TransactionTableOpen,
) error {
	infos := make([]os.FileInfo, len(requests))
	for i := range requests {
		file := requests[i].File
		if file == nil {
			return fmt.Errorf(
				"%w: nil table file at request %d", ErrTxnTable, i,
			)
		}
		for previous := 0; previous < i; previous++ {
			if requests[previous].File == file {
				return fmt.Errorf(
					"%w: duplicate table file at request %d", ErrTxnTable, i,
				)
			}
		}
		info, statErr := file.Stat()
		if statErr != nil {
			return statErr
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf(
				"%w: request %d is not a regular file", ErrTxnTable, i,
			)
		}
		for previous := 0; previous < i; previous++ {
			if os.SameFile(info, infos[previous]) {
				return fmt.Errorf(
					"%w: requests %d and %d name the same physical file",
					ErrTxnTable, previous, i,
				)
			}
		}
		infos[i] = info
		matches, matchErr := storeio.FileMatchesDirectory(
			directory, file,
		)
		if matchErr != nil {
			return fmt.Errorf(
				"vibedb: prove table transaction directory: %w", matchErr,
			)
		}
		if !matches {
			return ErrTransactionLogDirectoryMismatch
		}
	}
	return nil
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
		var resolve recoveryJournalDecisionResolver
		var epoch uint64
		if recovery.absent {
			resolve = absentLogResolver()
			last, _ := c.journal.LastConditional()
			epoch = last.MarkerEpoch
		} else {
			resolve = targetBindingResolver(
				recovery.decisions, c.storeID, c.journalID,
			)
			epoch = recovery.decisions.Epoch()
		}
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
		var resolve recoveryJournalDecisionResolver
		var epoch uint64
		if recovery.absent {
			resolve = absentLogResolver()
			last, _ := c.journal.LastConditional()
			epoch = last.MarkerEpoch
		} else {
			resolve = targetBindingResolver(
				recovery.decisions, c.storeID, c.journalID,
			)
			epoch = recovery.decisions.Epoch()
		}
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
		if err := c.replayRecoveryJournalResolvedPolicyLocked(
			rootGeneration, resolve, epoch, false, keep,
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

func (l *TxnLog) loadDatabaseTxnRecovery(requests []TransactionTableOpen) (*databaseTxnRecovery, error) {
	recovery := &databaseTxnRecovery{dir: l.dir, log: l}

	info, statErr := l.root.Lstat(txnMarkerFilename)
	if statErr != nil {
		if !os.IsNotExist(statErr) {
			_ = l.Close()
			return nil, statErr
		}
		holds, holdErr := directoryHoldsAnyConditional(l.root)
		if holdErr == nil && !holds {
			holds, holdErr = requestsHoldAnyConditional(requests)
		}
		if holdErr != nil {
			_ = l.Close()
			return nil, holdErr
		}
		if holds {
			_ = l.Close()
			return nil, ErrTransactionLogMissing
		}
		recovery.absent = true
		return recovery, nil
	}
	if !info.Mode().IsRegular() {
		_ = l.Close()
		return nil, fmt.Errorf(
			"%w: %q is not a regular non-symlink file",
			ErrUnsupportedDatabaseLayout, txnMarkerFilename,
		)
	}

	marker, decisions, err := storeio.OpenTxnMarkerAt(
		l.root, txnMarkerFilename,
		storeio.TxnMarkerOptions{
			Capacity: l.opts.Capacity, SealedCapacity: l.opts.SealedCapacity, PortableCapacity: l.opts.PortableCapacity,
		},
	)
	if err != nil {
		if errors.Is(err, storeio.ErrTxnMarkerNoValidHeader) {
			holds, holdErr := directoryHoldsAnyConditional(l.root)
			if holdErr == nil && !holds {
				holds, holdErr = requestsHoldAnyConditional(requests)
			}
			if holdErr != nil {
				_ = l.Close()
				return nil, holdErr
			}
			if holds {
				_ = l.Close()
				return nil, fmt.Errorf(
					"%w: %w",
					ErrTransactionLogMissing, storeio.ErrTxnMarkerNoValidHeader,
				)
			}
			// L2 creation residue: no journal references the file; remove and
			// reopen as absent so the next commit can create a fresh marker.
			current, identityErr := l.root.Lstat(txnMarkerFilename)
			if identityErr != nil || !current.Mode().IsRegular() ||
				!os.SameFile(info, current) {
				_ = l.Close()
				if identityErr != nil {
					return nil, identityErr
				}
				return nil, fmt.Errorf(
					"%w: transaction marker changed during mint residue recovery",
					storeio.ErrTxnMarkerCorrupt,
				)
			}
			if rmErr := l.root.Remove(txnMarkerFilename); rmErr != nil &&
				!errors.Is(rmErr, os.ErrNotExist) {
				_ = l.Close()
				return nil, rmErr
			}
			if syncErr := syncTxnLogDirectory(l.root); syncErr != nil {
				_ = l.Close()
				return nil, syncErr
			}
			recovery.absent = true
			return recovery, nil
		}
		_ = l.Close()
		return nil, err
	}

	l.marker = marker
	if decisions.MaxTxnID() == ^uint64(0) {
		_ = marker.Close()
		l.marker = nil
		_ = l.Close()
		return nil, fmt.Errorf("%w: transaction id space exhausted", ErrTxnTooLarge)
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

func advanceTxnWatermark(prev, next storeio.TxnWatermark) storeio.TxnWatermark {
	if next == (storeio.TxnWatermark{}) {
		return prev
	}
	if prev == (storeio.TxnWatermark{}) || next.MarkerID != prev.MarkerID {
		return next
	}
	if next.Epoch > prev.Epoch || (next.Epoch == prev.Epoch && next.TxnID > prev.TxnID) {
		return next
	}
	return prev
}

func (c *Table) effectiveTxnWatermark(explicit storeio.TxnWatermark) storeio.TxnWatermark {
	wm := c.txnWatermark
	if c != nil && c.journalReplaying {
		wm = advanceTxnWatermark(wm, c.replayTxnWatermark)
	}
	return advanceTxnWatermark(wm, explicit)
}

// validateTxnDecisionWatermarks fails closed whenever txn.vtm is rolled back,
// truncated, or corrupted behind any participant table's durable watermark.
// A different MarkerID is permitted here because L4 removes a fully discharged
// marker before a later transaction mints a new identity; any live conditional
// prepare from the old marker is still fenced by targetBindingResolver.
// A strictly newer epoch is permitted because recycle advances Epoch only after
// every conditional record in the prior epoch has been folded past.
func validateTxnDecisionWatermarks(
	decisions *storeio.TxnDecisions, collections []*Table,
) error {
	if decisions == nil {
		return nil
	}
	markerID, epoch, maxTxnID := decisions.MarkerID(), decisions.Epoch(), decisions.MaxTxnID()
	for _, c := range collections {
		if c == nil {
			continue
		}
		st := c.state.Load()
		if st == nil {
			continue
		}
		wm := st.root.TxnWatermark
		if wm == (storeio.TxnWatermark{}) || wm.MarkerID != markerID {
			continue
		}
		if wm.Epoch > epoch {
			return fmt.Errorf(
				"%w: transaction decision log epoch %d is behind table store %x watermark epoch %d (marker %x)",
				storeio.ErrTxnMarkerCorrupt, epoch, c.storeID, wm.Epoch, wm.MarkerID,
			)
		}
		if wm.Epoch == epoch && wm.TxnID > maxTxnID {
			return fmt.Errorf(
				"%w: transaction decision log max txn %d is behind table store %x watermark txn %d (marker %x epoch %d)",
				storeio.ErrTxnMarkerCorrupt, maxTxnID, c.storeID, wm.TxnID, wm.MarkerID, wm.Epoch,
			)
		}
	}
	return nil
}

// Recovery checks the catalog twice, before and after replay. Within one
// check, prove target coverage and marker retention from the same journal
// scan. Uncommitted prepares can pin a marker even if every decision retired.
type txnRecoveryProof struct {
	discharged bool
	holds      bool
}

func validateTxnDecisionTables(
	decisions *storeio.TxnDecisions, collections []*Table,
) (txnRecoveryProof, error) {
	proof := txnRecoveryProof{discharged: true}
	if decisions == nil {
		return proof, nil
	}
	// A single marker and epoch govern this check. Store only the
	// remaining identity fields, with the first prepare inline.
	type prepare struct{ txnID, generation uint64 }
	type participant struct {
		table    *Table
		first    prepare
		hasFirst bool
		more     []prepare
	}
	participants := make([]participant, 0, len(collections))
	var byStore storeIDIndexTable
	byStore.init(len(collections))
	markerID, epoch := decisions.MarkerID(), decisions.Epoch()
	for _, c := range collections {
		if c == nil {
			continue
		}
		entry := participant{table: c}
		c.writer.Lock()
		err := c.visitConditionalPrepares(func(id conditionalPrepareIdentity) {
			if id.markerID != markerID || id.epoch != epoch {
				return
			}
			key := prepare{id.txnID, id.generation}
			if !entry.hasFirst {
				entry.first, entry.hasFirst = key, true
				return
			}
			if entry.first == key || slices.Contains(entry.more, key) {
				return
			}
			entry.more = append(entry.more, key)
		})
		c.writer.Unlock()
		if err != nil {
			return txnRecoveryProof{}, err
		}
		byStore.set(c.storeID, len(participants))
		participants = append(participants, entry)
		proof.holds = proof.holds || entry.hasFirst
	}
	var validationErr error
	decisions.RangeDecisions(func(
		txnID uint64, targets []storeio.TxnTableRef) bool {
		for _, p := range targets {
			if decisions.Retired(p.StoreID) {
				continue
			}
			pIdx, exists := byStore.get(p.StoreID)
			if !exists {
				validationErr = fmt.Errorf(
					"%w: store %x",
					ErrTransactionTableMissing, p.StoreID,
				)
				return false
			}
			entry := &participants[pIdx]
			c := entry.table
			if c.journalID != p.JournalID {
				validationErr = fmt.Errorf(
					"%w: journal identity mismatch for store %x",
					ErrTransactionTableMissing, p.StoreID,
				)
				return false
			}
			// A selected root at PreparedGeneration is not consumption proof: a
			// narrower replay may have checkpointed only a prefix while retaining
			// the conditional record. Only an exact live prepare or a paired journal
			// base advanced past it by a successful recycle proves recoverability.
			if c.journal != nil &&
				c.journal.BaseGeneration() >= p.PreparedGeneration {
				continue
			}
			proof.discharged = false
			key := prepare{txnID, p.PreparedGeneration}
			if entry.hasFirst && entry.first == key {
				continue
			}
			if !slices.Contains(entry.more, key) {
				validationErr = fmt.Errorf(
					"%w: store %x journal %x has neither a recycled base covering generation %d nor exact transaction %d prepare at that generation",
					ErrTransactionTableMissing, p.StoreID, p.JournalID,
					p.PreparedGeneration, txnID,
				)
				return false
			}
		}
		return true
	})
	return proof, validationErr
}

type conditionalPrepareIdentity struct {
	markerID   [16]byte
	epoch      uint64
	txnID      uint64
	generation uint64
}

func (c *Table) conditionalPrepares() (map[conditionalPrepareIdentity]struct{}, error) {
	var prepares map[conditionalPrepareIdentity]struct{}
	err := c.visitConditionalPrepares(func(id conditionalPrepareIdentity) {
		if prepares == nil {
			prepares = make(map[conditionalPrepareIdentity]struct{})
		}
		prepares[id] = struct{}{}
	})
	if err != nil {
		return nil, err
	}
	return prepares, nil
}

func (c *Table) visitConditionalPrepares(visit func(conditionalPrepareIdentity)) error {
	if c == nil || c.journal == nil || c.journal.Cursor() == 0 {
		return nil
	}
	return c.journal.Replay(c.journal.BaseGeneration(), func(rec storeio.RecoveryRecord) error {
		if rec.Kind == storeio.RecoveryRecordKindConditionalBatch {
			visit(conditionalPrepareIdentity{markerID: rec.Conditional.MarkerID, epoch: rec.Conditional.MarkerEpoch, txnID: rec.Conditional.TxnID, generation: rec.Generation})
		}
		return nil
	})
}

func txnDecisionsNameStore(
	decisions *storeio.TxnDecisions, storeID [16]byte,
) bool {
	if decisions == nil || decisions.Retired(storeID) {
		return false
	}
	found := false
	decisions.RangeDecisions(func(
		_ uint64, targets []storeio.TxnTableRef) bool {
		for _, p := range targets {
			if p.StoreID == storeID {
				found = true
				return false
			}
		}
		return true
	})
	return found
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
	if log.checkpointGroup != nil || log.checkpointGroupRetired {
		return ErrCheckpointGroupOwned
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
	marker, decisions, err := storeio.OpenTxnMarkerAt(
		l.root, txnMarkerFilename,
		storeio.TxnMarkerOptions{
			Capacity: l.opts.Capacity, SealedCapacity: l.opts.SealedCapacity, PortableCapacity: l.opts.PortableCapacity,
		},
	)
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

func targetBindingResolver(
	decisions *storeio.TxnDecisions, storeID, journalID [16]byte,
) recoveryJournalDecisionResolver {
	return func(
		markerID [16]byte, epoch, txnID, preparedGeneration uint64,
	) (bool, error) {
		if decisions == nil || markerID != decisions.MarkerID() ||
			epoch != decisions.Epoch() {
			return false, ErrTransactionTableBinding
		}
		targets, ok := decisions.Lookup(markerID, epoch, txnID)
		if !ok {
			return false, nil
		}
		for _, p := range targets {
			if p.StoreID == storeID && p.JournalID == journalID &&
				p.PreparedGeneration == preparedGeneration {
				return true, nil
			}
		}
		return false, ErrTransactionTableBinding
	}
}

func absentLogResolver() recoveryJournalDecisionResolver {
	return func([16]byte, uint64, uint64, uint64) (bool, error) {
		return false, ErrTransactionLogMissing
	}
}

// directoryHoldsAnyConditional reports whether any stable recovery-journal
// sidecar under root still holds a conditional record. Caller-owned catalogs
// (notably SQL) use current opaque storage identities rather than
// tablename's encoded names. Arbitrary files that merely share the
// journal suffix are outside the database namespace and must remain untouched.
// Used for absent-marker and mint-residue policy before tables are opened;
// root keeps the scan in the same physical directory whose marker was checked.
func directoryHoldsAnyConditional(root *os.Root) (bool, error) {
	if root == nil {
		return false, fmt.Errorf("vibedb: transaction recovery directory is not open")
	}
	directory, err := root.Open(".")
	if err != nil {
		return false, err
	}
	items, readErr := directory.ReadDir(-1)
	closeErr := directory.Close()
	if readErr != nil || closeErr != nil {
		return false, errors.Join(readErr, closeErr)
	}
	for _, item := range items {
		base := item.Name()
		if !databaseTxnRecoveryJournalName(base) {
			continue
		}
		before, err := root.Lstat(base)
		if err != nil {
			return false, err
		}
		if !before.Mode().IsRegular() {
			return false, fmt.Errorf(
				"%w: recovery journal %q is not a regular non-symlink file",
				ErrUnsupportedDatabaseLayout, base,
			)
		}
		file, err := root.OpenFile(base, os.O_RDONLY, 0)
		if err != nil {
			return false, err
		}
		fileInfo, statErr := file.Stat()
		after, pathErr := root.Lstat(base)
		if statErr != nil || pathErr != nil || !fileInfo.Mode().IsRegular() ||
			!after.Mode().IsRegular() || !os.SameFile(before, after) ||
			!os.SameFile(fileInfo, after) {
			_ = file.Close()
			if statErr != nil {
				return false, statErr
			}
			if pathErr != nil {
				return false, pathErr
			}
			return false, fmt.Errorf(
				"%w: recovery journal %q changed while opening",
				ErrUnsupportedDatabaseLayout, base,
			)
		}
		holds, _, _, bindingErr := journalConditionalBinding(file)
		if bindingErr != nil {
			return false, bindingErr
		}
		if holds {
			return true, nil
		}
	}
	return false, nil
}

// databaseTxnRecoveryJournalName admits the two current database-owned journal
// namespaces: reversible durable table names and SQL's 32-byte opaque
// storage identities encoded as 64 lowercase hexadecimal characters. It does
// not claim arbitrary application sidecars ending in .rjournal.
func databaseTxnRecoveryJournalName(base string) bool {
	if _, canonical := tablename.DecodeJournal(base); canonical {
		return true
	}
	const sqlStorageIdentityHexLength = 64
	const sqlJournalSuffix = tablename.PrimarySuffix + tablename.JournalSuffix
	if !strings.HasSuffix(base, sqlJournalSuffix) {
		return false
	}
	identity := strings.TrimSuffix(base, sqlJournalSuffix)
	if len(identity) != sqlStorageIdentityHexLength {
		return false
	}
	for i := range identity {
		c := identity[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func requestsHoldAnyConditional(
	requests []TransactionTableOpen,
) (bool, error) {
	for i := range requests {
		if requests[i].File == nil {
			continue
		}
		holds, _, _, err := journalFileConditionalBinding(
			RecoveryJournalPath(requests[i].File.Name()),
		)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, err
		}
		if holds {
			return true, nil
		}
	}
	return false, nil
}

// journalFileConditionalBinding opens a journal file and reports whether its
// live window holds any kind-4 record, returning one observed binding for the
// absent-log epoch plumbing.
func journalFileConditionalBinding(
	path string,
) (holds bool, markerID [16]byte, epoch uint64, err error) {
	file, err := os.Open(path)
	if err != nil {
		return false, [16]byte{}, 0, err
	}
	return journalConditionalBinding(file)
}

// journalConditionalBinding consumes file on every return path.
func journalConditionalBinding(
	file *os.File,
) (holds bool, markerID [16]byte, epoch uint64, err error) {
	journal, err := storeio.InspectRecoveryJournal(file)
	if err != nil {
		return false, [16]byte{}, 0, errors.Join(err, file.Close())
	}
	defer func() {
		// RecoveryJournalInspection owns and closes file after a successful open.
		err = errors.Join(err, journal.Close())
	}()
	last, found := journal.LastConditional()
	return found, last.MarkerID, last.MarkerEpoch, nil
}

// peekTableConditionalEpoch returns a kind-4 MarkerEpoch from the
// table's paired journal, if any. Open uses it so the absent-log resolver
// is reached for uncovered records (epoch checks run before the resolver).
func peekTableConditionalEpoch(primaryPath string) (uint64, bool, error) {
	path := RecoveryJournalPath(primaryPath)
	holds, _, epoch, err := journalFileConditionalBinding(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return epoch, holds, nil
}

func isTxnMarkerFilename(base string) bool {
	return base == txnMarkerFilename
}

func validateTxnMarkerLayout(root *os.Root, base string) error {
	info, err := root.Lstat(base)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf(
			"%w: reserved database entry %q is not a regular non-symlink file",
			ErrUnsupportedDatabaseLayout, base,
		)
	}
	return nil
}
