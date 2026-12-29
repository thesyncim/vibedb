package durable

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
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
		if !c.supportsDatabaseTxn() {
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
	watermark := storeio.TxnWatermark{
		MarkerID: header.MarkerID,
		Epoch:    header.Epoch,
		TxnID:    txnID,
	}
	for i := range order {
		c := order[i].Table
		c.snapshotGate.Lock()
	}
	for i := range order {
		c := order[i].Table
		c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
		staged[i].txnWatermark = watermark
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
	decisions, err := l.rescanMarker()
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

// Database↔TxnLog registry. Sharded across 64 cache-line-padded RCU buckets
// with flat immutable entry slices so lookupTxnLog is wait-free (1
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

func (d *Database) txnShard() *databaseTxnShard {
	h := d.registryID * 0x9e3779b97f4a7c15
	h ^= h >> 32
	return &databaseTxnRegistryShards[h&(databaseTxnRegistryShardCount-1)]
}

func (d *Database) attachTxnLog(l *TxnLog) {
	if d == nil || l == nil {
		return
	}
	s := d.txnShard()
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

func (d *Database) lookupTxnLog() *TxnLog {
	if d == nil {
		return nil
	}
	p := d.txnShard().snap.Load()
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

func (d *Database) detachTxnLog() *TxnLog {
	if d == nil {
		return nil
	}
	s := d.txnShard()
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

func (d *Database) ensureTxnLog() (*TxnLog, error) {
	if d == nil {
		return nil, ErrDatabaseClosed
	}
	if l := d.lookupTxnLog(); l != nil {
		return l, nil
	}
	s := d.txnShard()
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
