package replicatedstate

import (
	"bytes"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// A page already owns each distinct intent key in its planned rows.
// Store only row offsets (plus one for the empty sentinel). At most one
// insertion per mutation keeps this table at or below half full.
type pageIntentIndex struct {
	seed  maphash.Seed
	slots []uint32
}

func newPageIntentIndex(mutations int) pageIntentIndex {
	return pageIntentIndex{seed: maphash.MakeSeed(), slots: make([]uint32, 2*mutations)}
}

// findOrReserve reserves the next row on a miss. Append that row before
// the next lookup. Probe order never determines durable row order.
func (idx pageIntentIndex) findOrReserve(rows []transactionRowMutation, key []byte) *transactionRowMutation {
	slot := int(maphash.Bytes(idx.seed, key) % uint64(len(idx.slots)))
	for {
		n := idx.slots[slot]
		if n == 0 {
			idx.slots[slot] = uint32(len(rows) + 1)
			return nil
		}
		if bytes.Equal(rows[n-1].key, key) {
			return &rows[n-1]
		}
		slot++
		if slot == len(idx.slots) {
			slot = 0
		}
	}
}

// A paged target spreads one participant's write set over two or more
// commands, each of which is an ordinary bounded apply batch. Stage pages
// install intents and page-keyed payload rows; the last page votes after it
// proves the chained digest of every page. Release and abort pages publish
// or delete one page each. All progress lives in the target control, so a
// crash between pages resumes from the counters.

// planTargetStagePage stages page control.Page.Index of a paged target. A
// final page also votes. A page that meets this transaction's own intent, a
// foreign intent, a route drain or a failed condition records a no vote
// instead of failing the replica: the machine cannot trust the split.
func (m *Machine) planTargetStagePage(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	existing TransactionControl,
	found bool,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
	final bool,
) (transactionCommandPlan, error) {
	index := control.Page.Index
	if found {
		if !existing.Paged || existing.Role != distributedtxn.ReplicatedRoleTarget ||
			distributedtxn.TargetState(existing.State) != distributedtxn.TargetStaged ||
			!transactionPagedStageMatches(control, existing) {
			return transactionConflict(plan), nil
		}
		if existing.PrepareResultCode != 0 {
			// A refused target stages nothing more. Every later page, and the
			// final prepare, answers with the recorded vote and changes nothing.
			plan.command.resultCode = existing.PrepareResultCode
			return plan, nil
		}
		if index != existing.PagesStaged {
			return transactionConflict(plan), nil
		}
	} else if index != 0 || final {
		return transactionConflict(plan), nil
	}

	pageRows, pageResident, intentResident, pageRowCount, intentRowCount, refusal, err :=
		m.stageTargetPageRows(&plan, command, control.ID, index, snapshot)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	pageBytes := transactionCanonicalRelationBytes(command)
	pageMutations := uint64(command.MutationCount())
	var payloads [replication.MaxRelationsPerBundle]TransactionRelationPayloadView
	used := 0
	if refusal == 0 {
		for _, row := range pageRows {
			payload, openErr := OpenTransactionRelationPayload(row.value)
			if openErr != nil {
				return transactionCommandPlan{}, openErr
			}
			payloads[used] = payload
			used++
		}
	}
	var finishPlan commandPlan
	if refusal == 0 {
		changes, spans, digest, _, code, planErr := m.planStoredTransactionMutations(
			command, payloads[:used], plan.command.dataChainDigest, relationSnapshots, nil,
		)
		if planErr != nil {
			return transactionCommandPlan{}, planErr
		}
		if code != ResultApplied && !transactionRejectedVote(code) && code != ResultWrongShard {
			return transactionCommandPlan{}, fmt.Errorf(
				"%w: paged stage result %d", ErrTransactionStateCorrupt, code,
			)
		}
		refusal = code
		if code == ResultApplied {
			refusal = 0
			finishPlan = commandPlan{changes: changes, relations: spans, dataChainDigest: digest}
		}
	}

	next := existing
	if !found {
		next = TransactionControl{
			ID: control.ID, Role: control.Role, Paged: true,
			State:              uint8(distributedtxn.TargetStaged),
			ControllerEpoch:    control.ControllerEpoch,
			ExecutionPinDigest: control.ExecutionPinDigest,
			PayloadKind:        control.PayloadKind,
			PayloadDigest:      control.Target.MutationDigest,
			CoordinatorGroup:   replication.ID128(control.Target.CoordinatorGroup),
			CoordinatorShardIncarnation: replication.ID128(
				control.Target.CoordinatorShardIncarnation,
			),
			CoordinatorAllocation: control.Target.CoordinatorAllocation,
			MutationDigest:        control.Target.MutationDigest,
			BucketBits:            control.Target.BucketBits,
			IntentScopes:          control.Target.IntentScopes,
			PageChain:             distributedtxn.TargetPageChainSeed(control.ID),
		}
	} else if control.ControllerEpoch > next.ControllerEpoch {
		next.ControllerEpoch = control.ControllerEpoch
	}
	chain := distributedtxn.AdvanceTargetPageChain(
		next.PageChain, index, command.RelationMutationDigest(),
	)
	if refusal == 0 && final &&
		distributedtxn.FinishTargetPageChain(chain, index+1) != control.Target.MutationDigest {
		// A gap, reordering, substitution or missing page cannot reproduce
		// the root every command of the target carries.
		refusal = ResultIndexConflict
	}
	oldControlBytes := next.ResidentControlBytes
	if refusal != 0 {
		plan.rows = plan.rows[:0]
		next.PrepareResultCode = refusal
		next.PrepareCommandDigest = commandDigest
		next.PageChain = distributedtxn.Digest{}
		if !found {
			// Page 0 refused: like an unpaged no vote, nothing but the compact
			// witness becomes durable, and cleanup needs no proposal.
			next.State = uint8(distributedtxn.TargetReleased)
			next.Revision = 3
			next.PayloadBytes, next.PayloadCount = pageBytes, pageMutations
		} else {
			next.Revision++
		}
		pageResident, intentResident, pageRowCount, intentRowCount = 0, 0, 0, 0
	} else {
		if next.PayloadCount > math.MaxUint64-pageMutations ||
			next.PayloadBytes > math.MaxUint64-pageBytes ||
			next.ResidentMutationBytes > math.MaxUint64-pageResident ||
			next.ResidentIntentBytes > math.MaxUint64-intentResident {
			return transactionCommandPlan{}, ErrAdmissionBound
		}
		next.PayloadCount += pageMutations
		next.PayloadBytes += pageBytes
		next.ResidentMutationBytes += pageResident
		next.ResidentIntentBytes += intentResident
		next.PagesStaged = index + 1
		if final {
			next.State = uint8(distributedtxn.TargetPrepared)
			next.Revision += 2
			next.PageChain = distributedtxn.Digest{}
			next.PrepareResultCode = ResultApplied
			next.PrepareCommandDigest = commandDigest
			next.PrepareTimestamp = plan.entryClock
			plan.holdAdd = plan.entryClock
		} else {
			next.Revision++
			next.PageChain = chain
		}
	}
	controlBytes, err := transactionControlRecordResidentBytes(next)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	next.ResidentControlBytes = controlBytes
	resultCode := uint32(ResultApplied)
	if refusal != 0 {
		resultCode = refusal
	}
	next.LastOperation = control.Operation
	next.LastExpectedRevision = control.ExpectedRevision
	next.LastCommandDigest = commandDigest
	next.LastResultCode = resultCode
	next.LastAppliedIndex = applied
	encoded, err := AppendTransactionControl(nil, next)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(plan.rows, newTransactionPut(controlKey[:], encoded))
	plan.delta = transactionStateDelta{
		payloadRows: pageRowCount, intentRows: intentRowCount,
		residentByte: int64(controlBytes) - int64(oldControlBytes) +
			int64(pageResident) + int64(intentResident),
	}
	if !found {
		plan.delta.controls = 1
		if refusal == 0 {
			plan.delta.active = 1
		}
	}
	plan.command.resultCode = resultCode
	if refusal == 0 {
		// The page's release publishes its mutations and deletes its rows in
		// one batch. Refuse now if that batch could not fit, while nothing of
		// this page is durable.
		finishPlan.systemRows = make([]transactionRowMutation, len(plan.rows))
		for i, row := range plan.rows[:len(plan.rows)-1] {
			finishPlan.systemRows[i] = transactionRowMutation{key: row.key, delete: true}
		}
		finishPlan.systemRows[len(plan.rows)-1] = plan.rows[len(plan.rows)-1]
		state, stateErr := m.hypotheticalTransactionState(command, plan)
		if stateErr != nil {
			return transactionCommandPlan{}, stateErr
		}
		state.DataChainDigest = finishPlan.dataChainDigest
		if err := m.checkTransitionCapacity(state, finishPlan.changes, finishPlan); err != nil {
			return transactionCommandPlan{}, err
		}
	}
	return plan, nil
}

// stageTargetPageRows appends one page's relation rows and intents to plan
// and returns the relation rows, the resident charges and row counts. A
// non-zero refusal means the page votes no and writes nothing.
func (m *Machine) stageTargetPageRows(
	plan *transactionCommandPlan,
	command replication.CommandView,
	id distributedtxn.ID,
	page uint64,
	snapshot pointSnapshot,
) ([]transactionRowMutation, uint64, uint64, int64, int64, uint32, error) {
	if m.routeGate.Draining() {
		return nil, 0, 0, 0, 0, ResultIndexConflict, nil
	}
	var residentMutation, residentIntent uint64
	var relationRows, intentRows int64
	// Own one packed intent arena for this plan. Count only keys, never
	// reserve space proportional to potentially large document values.
	total := command.MutationCount() * (transactionIntentKeyBytes + transactionIntentHeaderBytes + recordChecksumLen)
	sizes := command.RelationBatches()
	for sizes.Next() {
		mutations := sizes.Batch().Mutations()
		for mutations.Next() {
			total += len(mutations.Mutation().Key)
		}
	}
	arena := make([]byte, 0, total)
	plan.rows = slices.Grow(plan.rows, command.MutationCount()+command.RelationCount()+1)
	seen := newPageIntentIndex(command.MutationCount())
	relations := command.RelationBatches()
	for relations.Next() {
		batch := relations.Batch()
		row, err := AppendTransactionPagedRelationPayload(nil, id, page, batch)
		if err != nil {
			return nil, 0, 0, 0, 0, 0, err
		}
		key, err := TransactionPagedRelationPayloadStorageKey(id, page, batch.Relation)
		if err != nil {
			return nil, 0, 0, 0, 0, 0, err
		}
		plan.rows = append(plan.rows, newTransactionPut(key[:], row))
		resident, _ := TransactionPagedRelationPayloadResidentBytes(len(batch.MutationBytes()))
		residentMutation += resident
		relationRows++
		mutations := batch.Mutations()
		for mutations.Next() {
			view := mutations.Mutation()
			intentKey, _ := TransactionIntentStorageKey(batch.Relation, view.Key)
			if prior := seen.findOrReserve(plan.rows, intentKey[:]); prior != nil {
				if _, err := OpenTransactionIntentForKey(prior.value, batch.Relation, view.Key); err != nil {
					return nil, 0, 0, 0, 0, 0, ErrTransactionStateCorrupt
				}
				continue
			}
			raw, found, err := snapshot.appendRaw(nil, intentKey[:])
			if err != nil {
				return nil, 0, 0, 0, 0, 0, err
			}
			if found {
				intent, openErr := OpenTransactionIntentForKey(raw, batch.Relation, view.Key)
				if openErr != nil {
					return nil, 0, 0, 0, 0, 0, openErr
				}
				if intent.ID != id {
					return nil, 0, 0, 0, 0, ResultIndexConflict, nil
				}
				// The same key in two pages: the split did not keep a key's
				// mutations together. Vote no rather than plan it twice.
				return nil, 0, 0, 0, 0, m.pagedDuplicateKeyResult(batch.Relation), nil
			}
			start := len(arena)
			arena = append(arena, intentKey[:]...)
			split := len(arena)
			arena, err = AppendTransactionIntent(arena, id, batch.Relation, view.Key)
			if err != nil {
				return nil, 0, 0, 0, 0, 0, err
			}
			plan.rows = append(plan.rows, transactionRowMutation{key: arena[start:split:split], value: arena[split:len(arena):len(arena)]})
			intentBytes, _ := TransactionIntentResidentBytes(len(view.Key))
			residentIntent += intentBytes
			intentRows++
		}
	}
	relationOnly := make([]transactionRowMutation, 0, relationRows)
	for _, row := range plan.rows {
		if len(row.key) == transactionPagedRelationPayloadKeyBytes &&
			row.key[0] == transactionMutationPrefix {
			relationOnly = append(relationOnly, row)
		}
	}
	return relationOnly, residentMutation, residentIntent, relationRows, intentRows, 0, nil
}

func (m *Machine) pagedDuplicateKeyResult(relation replication.RelationID) uint32 {
	ordinal := int(relation) - 1
	if ordinal >= 0 && ordinal < len(m.relations) && m.relations[ordinal].globalIndex.Unique {
		return ResultUniqueIndexViolation
	}
	return ResultIndexConflict
}

func transactionPagedStageMatches(
	control distributedtxn.ReplicatedCommand,
	existing TransactionControl,
) bool {
	return existing.MutationDigest == control.Target.MutationDigest &&
		existing.CoordinatorGroup == replication.ID128(control.Target.CoordinatorGroup) &&
		existing.CoordinatorShardIncarnation == replication.ID128(control.Target.CoordinatorShardIncarnation) &&
		existing.CoordinatorAllocation == control.Target.CoordinatorAllocation &&
		existing.BucketBits == control.Target.BucketBits &&
		slices.Equal(existing.IntentScopes, control.Target.IntentScopes)
}

// planTargetReleasePage publishes (apply) or deletes (abort) page
// control.Page.Index of a paged target. Pages release in index order; the
// final page releases the closure hold and the active slot.
func (m *Machine) planTargetReleasePage(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	existing TransactionControl,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
) (transactionCommandPlan, error) {
	apply := control.Operation == distributedtxn.ReplicatedApplyReleaseTarget ||
		control.Operation == distributedtxn.ReplicatedApplyReleaseTargetPage
	final := control.Operation == distributedtxn.ReplicatedApplyReleaseTarget ||
		control.Operation == distributedtxn.ReplicatedAbortReleaseTarget
	index := control.Page.Index
	if !existing.Paged || !control.Page.Paged || index != existing.PagesReleased ||
		index >= existing.PagesStaged || final != (index+1 == existing.PagesStaged) {
		return transactionConflict(plan), nil
	}
	switch distributedtxn.TargetState(existing.State) {
	case distributedtxn.TargetPrepared:
	case distributedtxn.TargetReleasing:
		releasingApply := existing.LastOperation == distributedtxn.ReplicatedApplyReleaseTargetPage
		if releasingApply != apply {
			return transactionConflict(plan), nil
		}
	case distributedtxn.TargetStaged:
		// Only an abort removes a target that never voted yes.
		if apply {
			return transactionConflict(plan), nil
		}
	default:
		return transactionConflict(plan), nil
	}
	// The closure hold covers every page from the vote to the final release,
	// so no AS OF read at or after the commit runs between pages.
	var releaseHold hlc.Timestamp
	if targetHoldsClosure(existing) {
		releaseHold = existing.PrepareTimestamp
	}
	if apply {
		if distributedtxn.TargetState(existing.State) == distributedtxn.TargetPrepared {
			if !control.CommitTimestamp.IsEmpty() {
				if control.CommitTimestamp.Less(existing.PrepareTimestamp) {
					plan = transactionConflict(plan)
					plan.command.refusal = ErrCommitBelowPrepare
					return plan, nil
				}
				existing.CommitTimestamp = control.CommitTimestamp
			}
		} else if control.CommitTimestamp != existing.CommitTimestamp {
			// Every page publishes at the decision's one commit timestamp.
			return transactionConflict(plan), nil
		}
		plan.commitTimestamp = existing.CommitTimestamp
	}
	batches, err := loadTransactionPagePayloads(snapshot, control.ID, index)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	if apply {
		changes, spans, digest, affectedRows, code, err := m.planStoredTransactionMutations(
			command, batches, plan.command.dataChainDigest, relationSnapshots, nil,
		)
		if err != nil {
			return transactionCommandPlan{}, err
		}
		if code != ResultApplied {
			// Intents froze the page's keys from its stage, so its re-plan
			// sees exactly the values its stage saw.
			return transactionCommandPlan{}, fmt.Errorf(
				"%w: prepared page apply result %d", ErrTransactionStateCorrupt, code,
			)
		}
		plan.command.changes, plan.command.relations = changes, spans
		plan.command.dataChainDigest = digest
		if existing.AffectedRows > math.MaxInt64-affectedRows {
			return transactionCommandPlan{}, ErrTransactionStateCorrupt
		}
		existing.AffectedRows += affectedRows
	}
	var removedMutation, removedIntent uint64
	var count int
	for _, payload := range batches {
		count += payload.Batch.MutationCount()
	}
	plan.rows = slices.Grow(plan.rows, count+len(batches)+1)
	keys := make([]byte, 0, count*transactionIntentKeyBytes)
	intentKeys := newPageIntentIndex(count)
	for _, payload := range batches {
		key, n, keyErr := payload.RowKey()
		if keyErr != nil {
			return transactionCommandPlan{}, keyErr
		}
		plan.rows = append(plan.rows, newTransactionDelete(key[:n]))
		removedMutation += uint64(n + len(payload.Bytes()))
		mutations := payload.Batch.Mutations()
		for mutations.Next() {
			mutation := mutations.Mutation()
			intentKey, _ := TransactionIntentStorageKey(payload.Relation, mutation.Key)
			if intentKeys.findOrReserve(plan.rows, intentKey[:]) != nil {
				continue
			}
			bytes, _ := TransactionIntentResidentBytes(len(mutation.Key))
			removedIntent += bytes
			plan.delta.intentRows--
			start := len(keys)
			keys = append(keys, intentKey[:]...)
			plan.rows = append(plan.rows, transactionRowMutation{key: keys[start:len(keys):len(keys)], delete: true})
		}
	}
	if removedMutation > existing.ResidentMutationBytes || removedIntent > existing.ResidentIntentBytes {
		return transactionCommandPlan{}, fmt.Errorf("%w: paged release accounting", ErrTransactionStateCorrupt)
	}
	existing.ResidentMutationBytes -= removedMutation
	existing.ResidentIntentBytes -= removedIntent
	existing.PagesReleased++
	if final {
		if existing.ResidentMutationBytes != 0 || existing.ResidentIntentBytes != 0 {
			return transactionCommandPlan{}, fmt.Errorf("%w: paged release residue", ErrTransactionStateCorrupt)
		}
		existing.State = uint8(distributedtxn.TargetReleased)
		existing.Revision += 2
		existing.AffectedRowsValid = apply
		if !apply {
			existing.AffectedRows = 0
		}
		plan.delta.active = -1
		plan.holdRelease = releaseHold
	} else {
		existing.State = uint8(distributedtxn.TargetReleasing)
		existing.Revision++
	}
	// Leaving the staged state drops the page chain; the digest slot then
	// holds the prepare command digest, which is zero for an unvoted target.
	existing.PageChain = distributedtxn.Digest{}
	stampTransactionWitness(&existing, control, commandDigest, applied, ResultApplied)
	encoded, err := AppendTransactionControl(nil, existing)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(plan.rows, newTransactionPut(controlKey[:], encoded))
	plan.delta.payloadRows = -int64(len(batches))
	plan.delta.residentByte = -int64(removedMutation + removedIntent)
	plan.command.resultCode = ResultApplied
	return plan, nil
}

// loadTransactionPagePayloads reads one page's relation rows with one prefix
// scan. Memory is bounded by the page, never by the transaction.
func loadTransactionPagePayloads(
	snapshot pointSnapshot,
	id distributedtxn.ID,
	page uint64,
) ([]TransactionRelationPayloadView, error) {
	if snapshot.value == nil && snapshot.live == nil || snapshot.overlay != nil {
		return nil, ErrTransactionStateCorrupt
	}
	prefix := transactionPagedRelationPayloadPrefix(id, page)
	rows := make([]TransactionRelationPayloadView, 0, 4)
	err := snapshot.rangePrefixRaw(prefix[:], func(key, value []byte) error {
		view, err := OpenTransactionRelationPayload(bytes.Clone(value))
		if err != nil || view.ID != id || !view.Paged || view.Page != page {
			return errors.Join(err, ErrTransactionStateCorrupt)
		}
		want, n, keyErr := view.RowKey()
		if keyErr != nil || !bytes.Equal(key, want[:n]) ||
			len(rows) != 0 && rows[len(rows)-1].Relation >= view.Relation ||
			len(rows) == replication.MaxRelationsPerBundle {
			return ErrTransactionStateCorrupt
		}
		rows = append(rows, view)
		return nil
	})
	if err != nil || len(rows) == 0 {
		return nil, errors.Join(err, fmt.Errorf("%w: page %d has no payload", ErrTransactionStateCorrupt, page))
	}
	return rows, nil
}
