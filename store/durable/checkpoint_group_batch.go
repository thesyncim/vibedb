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
		return g.checkpointWALBackedLocked()
	}
	if g.applied != 0 || g.txn != 0 || g.foldedTxn.Load() != 0 ||
		g.certApplied.Load() != 0 || g.certTxn.Load() != 0 {
		return fmt.Errorf("%w: seed requires cut zero", ErrCheckpointGroupSequence)
	}
	if g.rootVectorSequence > math.MaxUint64-2 {
		return ErrCheckpointGroupSequence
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
	if err := g.commitTransitionWALBackedLocked(1, applied, dirty, batchIdx, limits); err != nil {
		return err
	}
	g.txn = 1
	g.applied = applied
	g.updates.Add(1)
	return g.checkpointWALBackedLocked()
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

func (g *CheckpointGroup) checkSeededUpdateLocked(update checkpointGroupUpdate) error {
	if g.seedApplied <= 1 {
		return nil
	}
	switch {
	case g.txn == 0:
		return fmt.Errorf("%w: seeded cut zero requires Seed", ErrCheckpointGroupSequence)
	case g.txn == 1 && g.applied == g.seedApplied &&
		(update.consecutive || update.lastApplied != g.seedApplied):
		return fmt.Errorf("%w: seeded snapshot-base binding must remain at applied %d", ErrCheckpointGroupSequence, g.seedApplied)
	}
	return nil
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
	return g.updateWALBackedLocked(update, members, limits, fn)
}

func (g *CheckpointGroup) checkpointCountingLocked(counter *atomic.Uint64) (bool, error) {
	before := g.physicalCheckpoints.Load()
	if err := g.checkpointWALBackedLocked(); err != nil {
		return false, err
	}
	if g.physicalCheckpoints.Load() != before {
		counter.Add(1)
		return true, nil
	}
	return false, nil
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
