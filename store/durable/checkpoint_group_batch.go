package durable

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibekit/bytemap"
)

// checkpointGroupBatchWorkspace is protected by CheckpointGroup.mu. Fixed
// group ownership means every update can reuse the same bounded private
// staging backings, key indexes, and byte arenas; only cold growth allocates.
// Public DatabaseBatch and WriteBatch owner wrappers are fresh per callback.
type checkpointGroupBatchWorkspace struct {
	private       bool
	privateDB     DatabaseBatch
	privateWrites []WriteBatch
	members       []NamedTable
	database      *DatabaseBatch
	nameIdx       bytemap.Table[uint32]
	writeBackings []writeBatchWorkspace
	batches       []*WriteBatch
	dirty         []NamedTable
	order         []NamedTable
	staged        []stagedPrimaryBatch
	targets       []storeio.TxnTableRef
}

func (workspace *checkpointGroupBatchWorkspace) prepare(
	members []NamedTable,
) (*DatabaseBatch, error) {
	return workspace.prepareBatch(members, workspace.private)
}

// Reuse handles only when no caller can observe them. Public callback
// handles must remain invalid even after the next checkout of this workspace.
func (workspace *checkpointGroupBatchWorkspace) prepareBatch(members []NamedTable, private bool) (*DatabaseBatch, error) {
	if len(members) == 0 {
		return nil, nil
	}
	for index := range members {
		member := members[index]
		if member.Name == "" {
			return nil, ErrTableName
		}
		if member.Table == nil {
			return nil, fmt.Errorf("%w: nil table %q", ErrTxnTable, member.Name)
		}
		if member.BatchDocumentsHint < 0 ||
			member.BatchDocumentsHint > member.Table.options.MaxBatchDocuments {
			return nil, fmt.Errorf(
				"%w: table %q batch hint %d exceeds [0,%d]",
				ErrTxnTable, member.Name, member.BatchDocumentsHint,
				member.Table.options.MaxBatchDocuments,
			)
		}
		for prior := range index {
			if members[prior].Name == member.Name {
				return nil, fmt.Errorf(
					"%w: duplicate name %q", ErrTxnTable, member.Name,
				)
			}
			if members[prior].Table == member.Table {
				return nil, fmt.Errorf(
					"vibedb: one durable table cannot be cataloged as both %q and %q",
					members[prior].Name, member.Name,
				)
			}
		}
	}
	useNameIdx := len(members) > 8
	if useNameIdx {
		workspace.nameIdx.Reset()
		workspace.nameIdx.Reserve(len(members))
	} else {
		workspace.nameIdx.Reset()
	}
	if cap(workspace.writeBackings) < len(members) {
		workspace.writeBackings = make([]writeBatchWorkspace, len(members))
	} else {
		workspace.writeBackings = workspace.writeBackings[:len(members)]
	}
	if cap(workspace.batches) < len(members) {
		workspace.batches = make([]*WriteBatch, len(members))
	} else {
		workspace.batches = workspace.batches[:len(members)]
	}
	type smallBatchHandles struct {
		db      DatabaseBatch
		handles [4]WriteBatch
	}
	var database *DatabaseBatch
	var handleSlice []WriteBatch
	if private {
		database = &workspace.privateDB
		workspace.privateWrites = slices.Grow(workspace.privateWrites[:0], len(members))[:len(members)]
		handleSlice = workspace.privateWrites
	} else if len(members) <= 4 {
		slab := new(smallBatchHandles)
		database = &slab.db
		handleSlice = slab.handles[:len(members)]
	} else {
		database = &DatabaseBatch{}
		handleSlice = make([]WriteBatch, len(members))
	}
	for index, member := range members {
		backing := &workspace.writeBackings[index]
		backing.collection = member.Table
		hint := member.BatchDocumentsHint
		if hint == 0 {
			hint = member.Table.options.MaxBatchDocuments
		}
		backing.positionHint = hint
		backing.reset()
		write := &handleSlice[index]
		write.writeBatchWorkspace = backing
		backing.owner = write
		workspace.batches[index] = write
		if useNameIdx {
			workspace.nameIdx.PutString(member.Name, uint32(index))
		}
	}
	if useNameIdx {
		database.nameIdx = &workspace.nameIdx
	} else {
		database.nameIdx = nil
	}
	database.members = members
	database.batches = workspace.batches
	database.owner = database
	workspace.database = database
	workspace.dirty = workspace.dirty[:0]
	return database, nil
}

func (workspace *checkpointGroupBatchWorkspace) release() {
	workspace.database.close()
	workspace.database = nil
	for index := range workspace.batches {
		write := workspace.batches[index]
		if write != nil {
			write.close()
		}
		workspace.writeBackings[index].collection = nil
		workspace.batches[index] = nil
	}
	// Bound copied table names independently of the member count.
	if workspace.nameIdx.ArenaBytes() > 64<<10 {
		workspace.nameIdx = bytemap.Table[uint32]{}
	} else {
		workspace.nameIdx.Reset()
	}
	clear(workspace.dirty)
	workspace.batches = workspace.batches[:0]
	workspace.dirty = workspace.dirty[:0]
}

// Seed publishes the sole non-consecutive first transition admitted by a
// seeded format-0 group. The certificate already binds Applied, Member, and
// the exact Envelope. Seed writes exactly one key in that member, then
// certifies and physically folds the transition before returning success.
// Retrying after a certified outcome is idempotent only when the rooted value
// is byte-identical to the certificate commitment.
func (g *CheckpointGroup) Seed(
	seed CheckpointGroupSeed,
	member NamedTable,
	limits TxnLimits,
	key []byte,
) error {
	if g == nil || member.Table == nil || len(key) == 0 {
		return ErrCheckpointGroupOwned
	}
	applied, stateCommitment, memberDigest, err := checkpointGroupSeedProfile(seed)
	if err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	owned := g.memberByName(member.Name)
	if owned == nil || owned != member.Table || member.Name != seed.Member ||
		g.seedApplied != applied || g.seedState != stateCommitment ||
		g.seedMember != memberDigest {
		return fmt.Errorf("%w: seed profile or member", ErrCheckpointGroupCorrupt)
	}
	if g.applied == applied && g.certApplied.Load() == applied {
		value, found, readErr := owned.AppendRaw(nil, key)
		if readErr != nil || !found || !slices.Equal(value, seed.Envelope) {
			return errors.Join(
				fmt.Errorf("%w: certified seed row differs", ErrCheckpointGroupCorrupt),
				readErr,
			)
		}
		return g.checkpointLocked()
	}
	if g.applied != 0 || g.txn != 0 || g.foldedTxn.Load() != 0 ||
		g.certApplied.Load() != 0 || g.certTxn.Load() != 0 {
		return fmt.Errorf("%w: seed requires cut zero", ErrCheckpointGroupSequence)
	}
	// The seed member needs a one-entry DCSN/generation budget before building or
	// staging its row. Clean undeclared journals remain exact no-ops during the
	// mandatory final all-member checkpoint.
	if err := owned.checkCheckpointMutation(1); err != nil {
		return err
	}
	// Seed publishes and certifies one mutation before returning. Keep that final
	// certificate generation available before building or appending the seed.
	if err := g.requireCertificateSequenceBudgetLocked(1); err != nil {
		return err
	}
	if _, _, _, _, err := g.markerAdmissionSnapshotLocked(1, false); err != nil {
		return err
	}

	wb := owned.newOwnedWriteBatch(1)
	defer closeDurableWriteBatches([]*WriteBatch{wb})
	if err := wb.Put(key, seed.Envelope); err != nil {
		return err
	}
	if wb.Len() != 1 {
		return fmt.Errorf("%w: seed must contain exactly one state row", ErrCheckpointGroupSequence)
	}
	if err := checkTxnLimits(
		limits, 1, 1, int64(len(wb.keys)+len(wb.values)),
	); err != nil {
		return err
	}
	dirty := []NamedTable{{Name: member.Name, Table: owned}}
	dirtyBatches := []*WriteBatch{wb}
	batchIdx := writeBatchIndex{members: dirty, batches: dirtyBatches}
	for attempt := 0; attempt < 2; attempt++ {
		room, roomErr := g.markerRoomLocked(1)
		if roomErr != nil {
			return roomErr
		}
		if !room {
			// One same-cut certificate rolls the empty marker. The second certifies
			// the seed. Refuse before either persistent transition if only one remains.
			if err := g.requireCertificateSequenceBudgetLocked(2); err != nil {
				return err
			}
			if err := g.checkpointLocked(); err != nil {
				return err
			}
			if err := g.recycleMarkerLocked(); err != nil {
				return err
			}
			continue
		}
		err = g.commitTransitionLocked(1, applied, dirty, batchIdx, limits)
		if errors.Is(err, ErrCheckpointGroupPressure) {
			if err := g.checkpointLocked(); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		g.txn = 1
		g.applied = applied
		g.updates.Add(1)
		return g.checkpointLocked()
	}
	return ErrCheckpointGroupPressure
}

// Update publishes one fixed-group transition. The normal per-transition path
// appends conditional target records and one decision with zero Sync. All
// fallible work precedes the simultaneous snapshot-gate publication.
func (g *CheckpointGroup) Update(
	applied uint64,
	members []NamedTable,
	limits TxnLimits,
	fn func(*DatabaseBatch) error,
) error {
	if g == nil || fn == nil {
		return ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.updateLocked(checkpointGroupUpdate{
		firstApplied: applied, lastApplied: applied,
	}, members, limits, fn)
}

// UpdateConsecutive publishes one physical fixed-group transaction for a
// bounded, non-empty range of consecutive replicated apply indices. The
// caller has already evaluated every logical transition in [firstApplied,
// lastApplied] in order and fn must write their exact final net state. The
// certificate and reader-visible group cut advance directly to lastApplied.
// recovery either retains the complete transaction or none of it.
//
// Same-index metadata transitions deliberately remain on Update. A seeded
// group must also bind its required same-index snapshot base through Update
// before this method can advance beyond the imported cut.
func (g *CheckpointGroup) UpdateConsecutive(
	firstApplied, lastApplied uint64,
	members []NamedTable,
	limits TxnLimits,
	fn func(*DatabaseBatch) error,
) error {
	if g == nil || fn == nil {
		return ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.updateLocked(checkpointGroupUpdate{
		firstApplied: firstApplied, lastApplied: lastApplied, consecutive: true,
	}, members, limits, fn)
}

func (g *CheckpointGroup) unlockPrivate() {
	g.batch.private = false
	g.mu.Unlock()
}

// UpdateConsecutivePrivate is UpdateConsecutive for callers that guarantee
// neither the *DatabaseBatch nor any *WriteBatch obtained inside fn escapes fn.
// It reuses the group's private handle slabs to avoid per-transaction heap
// allocations.
func (g *CheckpointGroup) UpdateConsecutivePrivate(
	firstApplied, lastApplied uint64,
	members []NamedTable,
	limits TxnLimits,
	fn func(*DatabaseBatch) error,
) error {
	if g == nil || fn == nil {
		return ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	g.batch.private = true
	defer g.unlockPrivate()
	return g.updateLocked(checkpointGroupUpdate{
		firstApplied: firstApplied, lastApplied: lastApplied, consecutive: true,
	}, members, limits, fn)
}

type checkpointGroupUpdate struct {
	firstApplied uint64
	lastApplied  uint64
	consecutive  bool
}

func (g *CheckpointGroup) updateLocked(
	update checkpointGroupUpdate,
	members []NamedTable,
	limits TxnLimits,
	fn func(*DatabaseBatch) error,
) error {
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	if g.walBacked {
		return g.updateWALBackedLocked(update, members, limits, fn)
	}
	if g.seedApplied > 1 {
		switch {
		case g.txn == 0:
			// The cut-zero certificate grants exactly one mutation authority:
			// Seed must publish the committed state envelope. Letting an
			// ordinary update consume txn 1 would strand or replace that proof.
			return fmt.Errorf(
				"%w: seeded cut zero requires Seed", ErrCheckpointGroupSequence,
			)
		case g.txn == 1 && g.applied == g.seedApplied &&
			(update.consecutive || update.lastApplied != g.seedApplied):
			// The first transition after Seed binds the immutable snapshot
			// base at the imported cut. It cannot advance apply and thereby
			// make an unbound child appear activation-complete.
			return fmt.Errorf(
				"%w: seeded snapshot-base binding must remain at applied %d",
				ErrCheckpointGroupSequence, g.seedApplied,
			)
		}
	}
	if err := g.validateCheckpointGroupUpdateSequence(update); err != nil {
		return err
	}
	batch, err := g.batch.prepare(members)
	if err != nil {
		return err
	}
	if batch == nil {
		return fmt.Errorf("%w: transition has no durable mutation", ErrCheckpointGroupSequence)
	}
	defer g.batch.release()
	ordered := members
	if err := g.validateCheckpointGroupMembers(ordered, false); err != nil {
		return err
	}
	// One terminal transaction ID is reserved by the marker grammar. Refuse
	// before fn just as certificate exhaustion does. The two counters advance
	// independently and neither may rely on the other's preflight.
	if g.txn >= math.MaxUint64-1 {
		return ErrCheckpointGroupSequence
	}
	// Every accepted update needs one future certificate. An existing visible
	// suffix may additionally need a pressure/admission checkpoint. Qualify this
	// base budget before marker lineage so an aligned certificate-terminal owner
	// with a retained aborted marker suffix remains a read-only endpoint rather
	// than being misclassified as live corruption.
	requiredSequences := uint64(1)
	if g.certTxn.Load() != g.txn {
		requiredSequences++
	}
	if err := g.requireCertificateSequenceBudgetLocked(requiredSequences); err != nil {
		return err
	}
	preflightMarker := math.MaxUint64-g.sequence <= 3
	markerCursor, markerCapacity, markerMayNeedRollover, markerWindowCaptured, err :=
		g.markerAdmissionSnapshotLocked(len(ordered), preflightMarker)
	if err != nil {
		return err
	}
	// Only within the final three generations inspect the marker before fn: a
	// non-empty marker means the actual dirty subset may also require a same-cut
	// rollover. Far from exhaustion the post-callback exact check remains the sole
	// hot-path marker lock. An empty marker cannot require rollover for any subset
	// that fits it.
	if preflightMarker && markerMayNeedRollover {
		requiredSequences++
		if err := g.requireCertificateSequenceBudgetLocked(requiredSequences); err != nil {
			return err
		}
	}
	// Periodic barriers are admission work for the next physical transaction.
	// This keeps every checkpoint failure pre-mutation: a caller never receives
	// a terminal checkpoint error after its requested publication is visible.
	checkpointDue := g.txn-g.certTxn.Load() >= g.opts.CheckpointEvery
	if checkpointDue {
		if _, err := g.checkpointCountingLocked(&g.periodicCheckpoints); err != nil {
			return err
		}
	}

	if err := fn(batch); err != nil {
		return err
	}

	dirty, _, err := g.collectCheckpointGroupDirty(ordered, batch, limits)
	if err != nil {
		return err
	}
	// Near terminal exhaustion, reuse the cursor/capacity captured under commitMu
	// before fn. g.mu excludes every group marker writer. Otherwise retain the
	// single exact marker-room acquisition used by the ordinary hot path.
	actualMarkerRoom := false
	if markerWindowCaptured {
		padded, ok := txnDecisionRecordBytes(len(dirty))
		if !ok || uint64(padded) > markerCapacity {
			return ErrTxnTooLarge
		}
		actualMarkerRoom = uint64(padded) <= markerCapacity-markerCursor
	} else {
		actualMarkerRoom, err = g.markerRoomLocked(len(dirty))
		if err != nil {
			return err
		}
	}

	certificationRetry := false
	pressureRetry := false
	for attempt := 0; attempt < 3; attempt++ {
		if !actualMarkerRoom {
			requiredSequences := uint64(2) // marker successor + future update certificate
			if g.certTxn.Load() != g.txn {
				requiredSequences++
			}
			if err := g.requireCertificateSequenceBudgetLocked(requiredSequences); err != nil {
				return err
			}
			if _, err := g.checkpointCountingLocked(&g.markerCheckpoints); err != nil {
				return err
			}
			if err := g.recycleMarkerLocked(); err != nil {
				return err
			}
			actualMarkerRoom, err = g.markerRoomLocked(len(dirty))
			if err != nil {
				return err
			}
			if !actualMarkerRoom {
				return ErrTxnTooLarge
			}
		}
		err = g.commitTransitionLocked(g.txn+1, update.lastApplied, dirty, batch.batchIndex(), limits)
		if isExactCheckpointGroupCertificationRequired(err) {
			if certificationRetry {
				return err
			}
			certificationRetry = true
			// commitTransitionLocked has unwound all staged members and released
			// commitMu/writers before returning. Certification therefore keeps the
			// established group lock order and does not deadlock on a dirty member.
			if err := g.certifyLocked(); err != nil {
				return err
			}
			continue
		}
		// Only the exact sentinel above authorizes certification and a retry. A
		// wrapped or joined sentinel also carries an inner failure from the
		// unwinding path; keep that terminal error intact rather than allowing the
		// generic public-pressure retry to consume it.
		if errors.Is(err, errCheckpointGroupCertificationRequired) {
			return err
		}
		if !errors.Is(err, ErrCheckpointGroupPressure) {
			if err == nil {
				g.recordCheckpointGroupApplied(update)
			}
			return err
		}
		if pressureRetry {
			return err
		}
		pressureRetry = true
		requiredSequences := uint64(1) // future certificate for this update
		if g.certTxn.Load() != g.txn {
			requiredSequences++
		}
		if err := g.requireCertificateSequenceBudgetLocked(requiredSequences); err != nil {
			return err
		}
		if _, err := g.checkpointCountingLocked(&g.pressureCheckpoints); err != nil {
			return err
		}
	}
	return ErrCheckpointGroupPressure
}

func (g *CheckpointGroup) checkpointCountingLocked(counter *atomic.Uint64) (bool, error) {
	before := g.physicalCheckpoints.Load()
	var err error
	if g.walBacked {
		err = g.checkpointWALBackedLocked()
	} else {
		err = g.checkpointLocked()
	}
	if err != nil {
		return false, err
	}
	if g.physicalCheckpoints.Load() != before {
		counter.Add(1)
		return true, nil
	}
	return false, nil
}

func (g *CheckpointGroup) commitTransitionLocked(
	txnID uint64,
	applied uint64,
	dirty []NamedTable,
	batches writeBatchIndex,
	limits TxnLimits,
) (err error) {
	log := g.log
	log.commitMu.Lock()
	defer log.commitMu.Unlock()
	if log.checkpointGroup != g {
		return ErrCheckpointGroupOwned
	}
	if log.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, log.poison)
	}
	if log.root == nil || log.rootInfo == nil {
		return fmt.Errorf("vibedb: transaction log directory is not open")
	}
	if log.marker == nil || log.marker.Header().MarkerID != g.markerID ||
		log.marker.Header().Epoch != g.markerEpoch {
		return fmt.Errorf("%w: transaction marker identity", ErrCheckpointGroupCorrupt)
	}
	if log.marker.Header().BaseSequence != g.txnBase ||
		log.marker.NextSequence() != txnID {
		return fmt.Errorf("%w: transaction marker sequence lineage", ErrCheckpointGroupCorrupt)
	}

	order := g.lockCheckpointGroupOrder(dirty)
	defer g.unlockCheckpointGroupOrder(order)

	for i := range order {
		c := order[i].Table
		if c.checkpointGroup.Load() != g || c.closed {
			return ErrCheckpointGroupOwned
		}
		if failure := c.PersistenceError(); failure != nil {
			return fmt.Errorf("vibedb: table %q persistence: %w", order[i].Name, failure)
		}
	}
	staged, stagedLive, err := g.stageCheckpointGroupOrder(order, dirty, batches, limits)
	defer func() {
		g.releaseCheckpointGroupStaged(order, staged, stagedLive, err != nil)
	}()
	if err != nil {
		return err
	}

	header := log.marker.Header()
	if cap(g.batch.targets) < len(order) {
		g.batch.targets = make([]storeio.TxnTableRef, len(order))
	} else {
		g.batch.targets = g.batch.targets[:len(order)]
	}
	targets := g.batch.targets
	for i := range order {
		c := order[i].Table
		if prepErr := c.preparePrimaryBatchConditionalLocked(
			&staged[i], header.MarkerID, header.Epoch, txnID, false,
		); prepErr != nil {
			return prepErr
		}
		targets[i] = storeio.TxnTableRef{
			StoreID: c.storeID, JournalID: c.journalID,
			PreparedGeneration: staged[i].generation,
		}
	}
	if checkpointGroupFaultHook != nil {
		for i := range order {
			if c := order[i].Table; c != nil && c.journal != nil {
				if flushErr := c.journal.Flush(); flushErr != nil {
					return flushErr
				}
			}
		}
		if err := checkpointGroupFaultHook(checkpointGroupAfterPrepareAppend); err != nil {
			return err
		}
	}
	dcsn, appendErr := log.marker.AppendDecision(txnID, targets)
	if appendErr != nil {
		poisoned := journalCommitOutcomeUnknown(appendErr)
		log.poison = poisoned
		g.poison = poisoned
		return poisoned
	}
	if dcsn != txnID {
		poisoned := journalCommitOutcomeUnknown(fmt.Errorf(
			"%w: decision sequence %d, want transaction %d",
			ErrCheckpointGroupCorrupt, dcsn, txnID,
		))
		log.poison = poisoned
		g.poison = poisoned
		return poisoned
	}
	if checkpointGroupFaultHook != nil {
		if flushErr := log.marker.Flush(); flushErr != nil {
			poisoned := journalCommitOutcomeUnknown(flushErr)
			log.poison = poisoned
			g.poison = poisoned
			return poisoned
		}
		if hookErr := checkpointGroupFaultHook(checkpointGroupAfterDecisionAppend); hookErr != nil {
			poisoned := journalCommitOutcomeUnknown(hookErr)
			log.poison = poisoned
			g.poison = poisoned
			return poisoned
		}
	}

	g.publishCheckpointGroupStagedGateHeld(order, staged, txnID, applied)
	stagedLive = 0
	return nil
}

func (g *CheckpointGroup) validateCheckpointGroupUpdateSequence(update checkpointGroupUpdate) error {
	if update.consecutive {
		if g.applied == math.MaxUint64 || update.firstApplied != g.applied+1 ||
			update.lastApplied < update.firstApplied ||
			update.lastApplied == math.MaxUint64 ||
			update.lastApplied-update.firstApplied >= MaxCheckpointGroupUpdateEntries {
			return fmt.Errorf(
				"%w: have %d, consecutive range [%d,%d]",
				ErrCheckpointGroupSequence, g.applied,
				update.firstApplied, update.lastApplied,
			)
		}
		return nil
	}
	if update.lastApplied < g.applied ||
		update.lastApplied > g.applied+1 || update.lastApplied == math.MaxUint64 {
		return fmt.Errorf(
			"%w: have %d, transition %d",
			ErrCheckpointGroupSequence, g.applied, update.lastApplied,
		)
	}
	return nil
}

func (g *CheckpointGroup) validateCheckpointGroupMembers(members []NamedTable, walBacked bool) error {
	for i, member := range members {
		if i < len(g.members) && g.members[i].name == member.Name && g.members[i].collection == member.Table {
			// Common ordered path avoids a map lookup.
		} else if owned := g.memberByName(member.Name); owned == nil || owned != member.Table {
			return fmt.Errorf(
				"%w: member %q is outside the fixed group",
				ErrCheckpointGroupOwned, member.Name,
			)
		}
		if !walBacked {
			if err := member.Table.checkCheckpointMutation(member.Table.options.MaxBatchDocuments); err != nil {
				return err
			}
		}
	}
	return nil
}

func (g *CheckpointGroup) collectCheckpointGroupDirty(
	members []NamedTable,
	batch *DatabaseBatch,
	limits TxnLimits,
) ([]NamedTable, int64, error) {
	dirty := g.batch.dirty[:0]
	totalDocs := 0
	var totalBytes int64
	for i, member := range members {
		wb := batch.batches[i]
		if wb.Len() == 0 {
			continue
		}
		dirty = append(dirty, member)
		totalDocs += wb.Len()
		totalBytes += int64(len(wb.keys) + len(wb.values))
	}
	g.batch.dirty = dirty
	if len(dirty) == 0 {
		return nil, 0, fmt.Errorf("%w: transition has no durable mutation", ErrCheckpointGroupSequence)
	}
	if err := checkTxnLimits(limits, len(dirty), totalDocs, totalBytes); err != nil {
		return nil, 0, err
	}
	return dirty, totalBytes, nil
}

func (g *CheckpointGroup) recordCheckpointGroupApplied(update checkpointGroupUpdate) {
	if update.consecutive {
		span := update.lastApplied - update.firstApplied + 1
		if span > 1 && uint8(span) > g.maxApplySpan {
			g.maxApplySpan = uint8(span)
			g.maxSpanTxn = g.txn + 1
			g.maxSpanFirst = update.firstApplied
			g.maxSpanLast = update.lastApplied
		}
	}
	g.txn++
	g.applied = update.lastApplied
	g.updates.Add(1)
}

func (g *CheckpointGroup) lockCheckpointGroupOrder(dirty []NamedTable) []NamedTable {
	if cap(g.batch.order) < len(dirty) {
		g.batch.order = make([]NamedTable, len(dirty))
	} else {
		g.batch.order = g.batch.order[:len(dirty)]
	}
	order := g.batch.order
	copy(order, dirty)
	sortNamedTableSnapshotOrder(order)
	for i := range order {
		order[i].Table.writer.Lock()
	}
	return order
}

func (g *CheckpointGroup) unlockCheckpointGroupOrder(order []NamedTable) {
	for i := len(order) - 1; i >= 0; i-- {
		order[i].Table.writer.Unlock()
	}
	clear(order)
	g.batch.order = g.batch.order[:0]
}

func (g *CheckpointGroup) stageCheckpointGroupOrder(
	order, dirty []NamedTable,
	batches writeBatchIndex,
	limits TxnLimits,
) ([]stagedPrimaryBatch, int, error) {
	if err := canonicalizePrimaryTransactionBatches(dirty, batches, limits); err != nil {
		return nil, 0, err
	}
	if cap(g.batch.staged) < len(order) {
		g.batch.staged = make([]stagedPrimaryBatch, len(order))
	} else {
		g.batch.staged = g.batch.staged[:len(order)]
		clear(g.batch.staged)
	}
	staged := g.batch.staged
	stagedLive := 0
	for i := range order {
		c := order[i].Table
		st, stageErr := c.stagePrimaryBatchConditionalLocked(batches.get(order[i].Name))
		if stageErr != nil {
			return staged, stagedLive, stageErr
		}
		if !st.live {
			return staged, stagedLive, fmt.Errorf("%w: staged empty member %q", ErrTxnTable, order[i].Name)
		}
		staged[i] = st
		stagedLive = i + 1
	}
	return staged, stagedLive, nil
}

func (g *CheckpointGroup) releaseCheckpointGroupStaged(
	order []NamedTable,
	staged []stagedPrimaryBatch,
	stagedLive int,
	unwind bool,
) {
	if unwind {
		for i := stagedLive - 1; i >= 0; i-- {
			order[i].Table.unwindStagedPrimaryBatch(&staged[i])
		}
	}
	if staged != nil {
		clear(staged)
	}
	g.batch.staged = g.batch.staged[:0]
}

func (g *CheckpointGroup) publishCheckpointGroupStagedGateHeld(
	order []NamedTable,
	staged []stagedPrimaryBatch,
	txnID, applied uint64,
) {
	for i := range order {
		order[i].Table.snapshotGate.Lock()
	}
	for i := range order {
		c := order[i].Table
		c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
		c.publishPrimaryBatchGateHeld(staged[i])
		staged[i].live = false
	}
	g.visibleTxn.Store(txnID)
	g.visibleApplied.Store(applied)
	for i := len(order) - 1; i >= 0; i-- {
		order[i].Table.snapshotGate.Unlock()
	}
}

func checkpointNamedMembers(members []checkpointGroupMember) []NamedTable {
	result := make([]NamedTable, len(members))
	for i := range members {
		result[i] = NamedTable{Name: members[i].name, Table: members[i].collection}
	}
	return result
}

func (c *Table) checkCheckpointRecycle() error {
	if c == nil || c.journal == nil {
		return ErrCheckpointGroupCorrupt
	}
	header := c.journal.Header()
	if header.RecycleCount != math.MaxUint64 {
		return nil
	}
	// RecoveryJournal.Recycle is an exact no-op for an empty journal already
	// anchored at this table's visible generation. A final-DCSN endpoint
	// remains foldable for the same reason. Only a header-changing checkpoint
	// needs a recycle successor.
	if c.journal.Cursor() == 0 &&
		header.BaseGeneration == c.Generation() {
		return nil
	}
	return ErrCheckpointGroupSequence
}

func (c *Table) checkCheckpointMutation(maxDocuments int) error {
	if c == nil || c.journal == nil {
		return ErrCheckpointGroupCorrupt
	}
	// A final legal append can consume DCSN Max and leave NextSequence at the
	// zero sentinel. That terminal journal may still be certified and folded,
	// but it cannot accept another mutation.
	if c.journal.NextSequence() == 0 {
		return ErrCheckpointGroupSequence
	}
	if maxDocuments <= 0 {
		return ErrCheckpointGroupCorrupt
	}
	// The primary batch stage loop has exactly
	// 2*N+primaryStructuralRetryLimit+8 attempts. Each attempt either publishes
	// at most one content-equivalent topology generation and retries, or stages
	// the final logical generation and returns. Therefore one call consumes at
	// most B generations: B-1 topology generations plus the final publication on
	// success, or B topology generations before its already-bounded retry error.
	// Reserve B from the table's hard MaxBatchDocuments limit before fn so
	// terminal exhaustion can never be discovered after a topology publication.
	required, ok := checkpointGroupMemberGenerationBudget(maxDocuments)
	if !ok {
		return ErrCheckpointGroupSequence
	}
	recycleRequired, ok := checkpointGroupMemberRecycleBudget(maxDocuments)
	if !ok || c.journal.Header().RecycleCount >
		math.MaxUint64-recycleRequired {
		return ErrCheckpointGroupSequence
	}
	generation := c.Generation()
	if generation > fileLogicalCutGenerationMask ||
		required > fileLogicalCutGenerationMask-generation {
		return ErrCheckpointGroupSequence
	}
	return nil
}

func checkpointGroupMemberGenerationBudget(maxDocuments int) (uint64, bool) {
	budget, ok := primaryBatchStageAttemptBudget(maxDocuments)
	if !ok {
		return 0, false
	}
	return uint64(budget), true
}

func checkpointGroupMemberRecycleBudget(maxDocuments int) (uint64, bool) {
	budget, ok := checkpointGroupMemberGenerationBudget(maxDocuments)
	if !ok || budget > math.MaxUint64-2 {
		return 0, false
	}
	// B covers every topology generation plus the final logical fold. One older
	// certified/pressure suffix may need folding before it, and one oversized
	// conditional record may grow the journal exactly once.
	return budget + 2, true
}
