package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// A participant whose mutations do not fit one replicated command stages
// them as a paged target (docs/design/paged-transaction-targets.md): each
// page is an ordinary bounded command, the last page votes, and release and
// abort go page by page. Every count is unbounded; only one page has to fit
// the per-command bounds.

// pagedTargetPageBytes bounds one page's estimated mutation bytes. A page
// stores at most PagedTargetPageFramingBytes more than the same mutations
// staged unpaged, so it is reserved from the single-command budget.
const pagedTargetPageBytes = maxTargetBatchEstimatedBytes - replicatedstate.PagedTargetPageFramingBytes

// splitTargetPages cuts a target's canonical relation batches into pages.
// Relation order is kept within and across pages, a page holds at most one
// batch per relation with at most MaxDistinctMutations mutations, and its
// estimated bytes stay within pagedTargetPageBytes. Every key appears once
// per relation, so no key spans pages. The split is a pure function of the
// batches, so a retry rebuilds identical pages. A target that fits one
// command returns it unchanged as the only page.
func fitsSingleTargetPage(batches []replication.RelationMutationBatch) bool {
	total, nbytes := 0, 0
	for i := range batches {
		if len(batches[i].Mutations) > replicatedstate.MaxDistinctMutations {
			return false
		}
		for _, mutation := range batches[i].Mutations {
			nbytes += estimatedMutationWireBytes(mutation)
		}
		total += len(batches[i].Mutations)
	}
	return total <= replication.MaxMutations && nbytes <= maxTargetBatchEstimatedBytes
}

func splitTargetPages(batches []replication.RelationMutationBatch) ([][]replication.RelationMutationBatch, error) {
	if fitsSingleTargetPage(batches) {
		return [][]replication.RelationMutationBatch{batches}, nil
	}
	var pages [][]replication.RelationMutationBatch
	var page []replication.RelationMutationBatch
	pageBytes := 0
	closePage := func() {
		if len(page) != 0 {
			pages = append(pages, page)
		}
		page, pageBytes = nil, 0
	}
	for i := range batches {
		relation := batches[i].Relation
		mutations := batches[i].Mutations
		start := 0
		for start < len(mutations) {
			if len(page) != 0 && page[len(page)-1].Relation == relation {
				// Continue this relation in a fresh page.
				closePage()
			}
			end, chunkBytes := start, 0
			for end < len(mutations) && end-start < replicatedstate.MaxDistinctMutations {
				size := estimatedMutationWireBytes(mutations[end])
				if size > pagedTargetPageBytes {
					return nil, fmt.Errorf("%w: one mutation exceeds a page", ErrTransactionMutationLimit)
				}
				if pageBytes+chunkBytes+size > pagedTargetPageBytes {
					break
				}
				chunkBytes += size
				end++
			}
			if end == start {
				closePage()
				continue
			}
			page = append(page, replication.RelationMutationBatch{
				Relation: relation, Mutations: mutations[start:end:end],
			})
			pageBytes += chunkBytes
			start = end
		}
	}
	closePage()
	return pages, nil
}

// targetPageRoot is the chain root every command of a paged target binds.
func targetPageRoot(id distributedtxn.ID, pages [][]replication.RelationMutationBatch) (distributedtxn.Digest, error) {
	chain := distributedtxn.TargetPageChainSeed(id)
	for index, page := range pages {
		digest, err := replication.TransactionMutationDigest(page)
		if err != nil {
			return distributedtxn.Digest{}, err
		}
		chain = distributedtxn.AdvanceTargetPageChain(chain, uint64(index), digest)
	}
	return distributedtxn.FinishTargetPageChain(chain, uint64(len(pages))), nil
}

// proposeTargetPage proposes one paged command and returns its result. An
// ambiguous transport failure retries the identical command: the machine
// answers a duplicate from its retry witness, so a page never applies twice.
func (s *ReplicatedShardParticipantStore) proposeTargetPage(
	ctx context.Context,
	snap *Snapshot,
	groupID uint64,
	control distributedtxn.ReplicatedCommand,
	batches []replication.RelationMutationBatch,
) (uint32, replicatedstate.TransactionCompletionResult, error) {
	var last error
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, replicatedstate.TransactionCompletionResult{}, err
		}
		route, err := s.resolveRoute(snap, groupID)
		if err != nil {
			return 0, replicatedstate.TransactionCompletionResult{}, err
		}
		cmd, err := s.encodeTargetCommand(route, control, batches)
		if err != nil {
			return 0, replicatedstate.TransactionCompletionResult{}, err
		}
		s.invokeBeforePropose(control.Operation, groupID, cmd)
		proposal, err := s.executor.Propose(ctx, route, cmd)
		if err != nil {
			if next, ok := s.maybeRefresh(ctx, snap, err); ok {
				snap = next
				continue
			}
			if isReplicatedRowLockRefusal(err) || isReplicatedWriteConflictRefusal(err) {
				return 0, replicatedstate.TransactionCompletionResult{}, err
			}
			last = err
			continue
		}
		return durableDistributedCompletion(cmd, control, proposal.Completion)
	}
	return 0, replicatedstate.TransactionCompletionResult{}, errors.Join(last, ErrStaleGeneration)
}

// stagePagedTarget stages every page and votes with the last. It returns the
// vote's result code and completion. A refusal after page 0 leaves earlier
// pages durable; the caller aborts them.
func (s *ReplicatedShardParticipantStore) stagePagedTarget(
	ctx context.Context,
	snap *Snapshot,
	groupID uint64,
	stage distributedtxn.ReplicatedCommand,
	count uint64,
	pageAt func(uint64) ([]replication.RelationMutationBatch, error),
) (uint32, replicatedstate.TransactionCompletionResult, pagedTargetProgress, error) {
	last := count - 1
	for index := uint64(0); index <= last; index++ {
		page, err := pageAt(index)
		if err != nil {
			// Nothing of this page was sent; earlier pages may be durable.
			return 0, replicatedstate.TransactionCompletionResult{}, pagedTargetProgress{revision: index, staged: index, known: true}, err
		}
		control := stage
		control.Operation = distributedtxn.ReplicatedStagePrepareTargetPage
		if index == last {
			control.Operation = distributedtxn.ReplicatedStagePrepareTarget
		}
		control.ExpectedRevision = index
		control.Page = distributedtxn.TargetPage{Index: index, Paged: true}
		if index != 0 {
			// Only page 0 creates the control.
			control.BeginWall = 0
		}
		// A long phase 1 keeps its coordinator lease from its own pages.
		s.RenewTxnRecordIfDue(ctx, stage.ID)
		code, result, err := s.proposeTargetPage(ctx, snap, groupID, control, page)
		switch {
		case err != nil:
			// A refusal before apply changes nothing; an ambiguous error
			// leaves the progress unknown.
			return code, result, pagedTargetProgress{revision: index, staged: index, known: isReplicatedRowLockRefusal(err) || isReplicatedWriteConflictRefusal(err)}, err
		case code != replicatedstate.ResultApplied:
			if index == 0 {
				// Page 0's no vote leaves only a released witness.
				return code, result, pagedTargetProgress{known: true}, nil
			}
			// A later no vote advances the revision and keeps the staged
			// pages for the abort.
			return code, result, pagedTargetProgress{revision: index + 1, staged: index, known: true}, nil
		case index == last:
			return code, result, pagedTargetProgress{revision: index + 2, staged: index + 1, known: true}, nil
		}
	}
	return 0, replicatedstate.TransactionCompletionResult{}, pagedTargetProgress{}, ErrReplicatedTransaction
}

// pagedResolveBase strips a stage command to the fields every release or
// abort page carries, plus its begin wall, which only an abort fence uses.
func pagedResolveBase(stage distributedtxn.ReplicatedCommand) distributedtxn.ReplicatedCommand {
	return distributedtxn.ReplicatedCommand{
		Role: stage.Role, ID: stage.ID,
		ControllerEpoch: stage.ControllerEpoch, ExecutionPinDigest: stage.ExecutionPinDigest,
		BeginWall: stage.BeginWall,
	}
}

// pagedTargetProgress is the durable position of a paged target as its
// stager last saw it, so a resolve needs no recovery read. A resolver
// without it, or whose position turns out stale, reads the counters.
type pagedTargetProgress struct {
	revision uint64
	staged   uint64
	released uint64
	known    bool
}

// A committed page sequence has a valid affected-row count even when
// the count is zero. Never confirm the opposite decision on a cold retry.
func checkPagedDecision(record replicatedstate.TransactionRecoveryRecord, commit bool) error {
	if !record.Paged || record.PagesReleased != record.PagesStaged || record.AffectedRowsValid != commit ||
		commit && record.PagesStaged < 2 || !commit && (record.AffectedRows != 0 || !record.CommitTimestamp.IsEmpty()) {
		return fmt.Errorf("%w: paged target release disagrees with decision", ErrReplicatedTransaction)
	}
	return nil
}

// resolvePagedTarget releases (commit) or aborts every remaining page of a
// paged target, resuming from the durable counters. It reads the target's
// recovery record once, then follows each completion's revision. A
// conflict re-reads the record, so a resolve that raced a crash, a leader
// change or another resolver continues exactly where the target stands.
// It reports whether the target was paged; an unpaged target is untouched.
func (s *ReplicatedShardParticipantStore) resolvePagedTarget(
	ctx context.Context,
	snap *Snapshot,
	groupID uint64,
	base distributedtxn.ReplicatedCommand,
	commit bool,
	progressRef *pagedTargetProgress,
) (bool, error) {
	var progress pagedTargetProgress
	if progressRef != nil {
		progress = *progressRef
	}
	// Each applied page advances the caller's copy, so a retry after a
	// failure resumes from the last page this gateway saw apply.
	remember := func(record replicatedstate.TransactionRecoveryRecord) {
		if progressRef != nil {
			*progressRef = pagedTargetProgress{
				revision: record.Revision, staged: record.PagesStaged,
				released: record.PagesReleased, known: true,
			}
		}
	}
	forget := func() {
		if progressRef != nil {
			*progressRef = pagedTargetProgress{}
		}
	}
	var record replicatedstate.TransactionRecoveryRecord
	if progress.known {
		if progress.staged == 0 {
			// Nothing was staged, or page 0 voted no. Only abort is safe.
			if commit {
				return true, ErrReplicatedTransaction
			}
			return true, nil
		}
		record = replicatedstate.TransactionRecoveryRecord{
			Paged: true, Revision: progress.revision,
			PagesStaged: progress.staged, PagesReleased: progress.released,
		}
	} else {
		read, found, err := s.readTargetRecovery(ctx, snap, groupID, base.ID)
		if err != nil {
			return false, err
		}
		for fences := 0; !found && !commit; fences++ {
			// Nothing reached this shard yet, but a stage page of the
			// crashed attempt may still be in flight. Fence the ID so a late
			// page meets a released target and stages nothing.
			fenced, fenceErr := s.fenceTarget(ctx, snap, groupID, base)
			if fenceErr != nil {
				return false, fenceErr
			}
			if fenced {
				remember(replicatedstate.TransactionRecoveryRecord{
					Revision: 1, State: uint8(distributedtxn.TargetReleased),
				})
				return true, nil
			}
			if fences >= defaultMaxRetries {
				return false, fmt.Errorf("%w: target abort fence kept conflicting", ErrReplicatedTransaction)
			}
			// A page applied first: settle it from its counters.
			if read, found, err = s.readTargetRecovery(ctx, snap, groupID, base.ID); err != nil {
				return false, err
			}
		}
		if !found || !read.Paged {
			return false, nil
		}
		record = read
	}
	for rereads := 0; ; {
		if record.State == uint8(distributedtxn.TargetReleased) {
			return true, checkPagedDecision(record, commit)
		}
		index, pages := record.PagesReleased, record.PagesStaged
		if pages == 0 || index >= pages {
			return true, fmt.Errorf("%w: paged target progress %d/%d", ErrReplicatedTransaction, index, pages)
		}
		control := base
		control.BeginWall = 0
		control.PayloadKind = distributedtxn.ReplicatedPayloadNone
		control.ExpectedRevision = record.Revision
		control.Page = distributedtxn.TargetPage{Index: index, Paged: true}
		final := index+1 == pages
		switch {
		case commit && final:
			control.Operation = distributedtxn.ReplicatedApplyReleaseTarget
		case commit:
			control.Operation = distributedtxn.ReplicatedApplyReleaseTargetPage
		case final:
			control.Operation = distributedtxn.ReplicatedAbortReleaseTarget
		default:
			control.Operation = distributedtxn.ReplicatedAbortReleaseTargetPage
		}
		if !commit {
			control.CommitTimestamp = hlc.Timestamp{}
		}
		code, result, err := s.proposeTargetPage(ctx, snap, groupID, control, nil)
		if err == nil && code == replicatedstate.ResultApplied {
			record.Revision = result.Revision
			record.PagesReleased++
			if final {
				record.State = uint8(distributedtxn.TargetReleased)
				record.AffectedRowsValid = result.AffectedRowsValid
			}
			remember(record)
			continue
		}
		forget()
		if err == nil && code != replicatedstate.ResultTransactionConflict {
			return true, fmt.Errorf("%w: paged resolve result code %d", ErrReplicatedTransaction, code)
		}
		if rereads++; rereads > defaultMaxRetries {
			return true, errors.Join(err, ErrStaleGeneration)
		}
		read, found, readErr := s.readTargetRecovery(ctx, snap, groupID, base.ID)
		if readErr != nil {
			return true, errors.Join(err, readErr)
		}
		if !found {
			return true, fmt.Errorf("%w: paged target vanished", ErrReplicatedTransaction)
		}
		record = read
	}
}

// fenceTarget proposes the abort fence for a target ID this shard has never
// seen: a released witness that refuses any later stage of the same ID. It
// reports false when a control already exists.
func (s *ReplicatedShardParticipantStore) fenceTarget(
	ctx context.Context,
	snap *Snapshot,
	groupID uint64,
	base distributedtxn.ReplicatedCommand,
) (bool, error) {
	if base.BeginWall <= 0 {
		// No begin wall is known: the fence takes this gateway's clock,
		// once, so every attempt proposes the same bytes.
		base.BeginWall = s.nowNano()
	}
	var last error
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		route, err := s.resolveRoute(snap, groupID)
		if err != nil {
			return false, err
		}
		control := base
		control.Operation = distributedtxn.ReplicatedAbortReleaseTarget
		control.ExpectedRevision = 0
		control.PayloadKind = distributedtxn.ReplicatedPayloadTargetStage
		control.CommitTimestamp = hlc.Timestamp{}
		control.Page = distributedtxn.TargetPage{}
		control.Target = distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(route.Group.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(route.Group.ShardIncarnation),
			CoordinatorAllocation:       route.AllocationGeneration,
			MutationDigest:              targetFenceDigest(base.ID),
		}
		cmd, err := s.encodeTargetCommand(route, control, nil)
		if err != nil {
			return false, err
		}
		s.invokeBeforePropose(control.Operation, groupID, cmd)
		proposal, err := s.executor.Propose(ctx, route, cmd)
		if err != nil {
			if next, ok := s.maybeRefresh(ctx, snap, err); ok {
				snap = next
				continue
			}
			if isReplicatedWriteConflictRefusal(err) {
				return false, nil
			}
			last = err
			continue
		}
		code, _, err := durableDistributedCompletion(cmd, control, proposal.Completion)
		if err != nil {
			return false, err
		}
		switch code {
		case replicatedstate.ResultApplied:
			return true, nil
		case replicatedstate.ResultTransactionConflict:
			return false, nil
		default:
			return false, fmt.Errorf("%w: target abort fence result code %d", ErrReplicatedTransaction, code)
		}
	}
	return false, errors.Join(last, ErrStaleGeneration)
}

// targetFenceDigest names an abort fence's empty mutation; it only has to be
// nonzero and stable across fence retries.
func targetFenceDigest(id distributedtxn.ID) distributedtxn.Digest {
	h := sha256.New()
	h.Write([]byte("vibedb target abort fence\x00"))
	h.Write(id[:])
	var digest distributedtxn.Digest
	h.Sum(digest[:0])
	return digest
}

func (s *ReplicatedShardParticipantStore) readTargetRecovery(
	ctx context.Context,
	snap *Snapshot,
	groupID uint64,
	id distributedtxn.ID,
) (replicatedstate.TransactionRecoveryRecord, bool, error) {
	route, err := s.resolveRoute(snap, groupID)
	if err != nil {
		return replicatedstate.TransactionRecoveryRecord{}, false, err
	}
	if s.recovery != (serviceauthz.Authority{}) {
		// Recovery reads run under the gateway's own authority, not the
		// session's.
		if ctx, err = serviceauthz.WithAuthority(ctx, s.recovery); err != nil {
			return replicatedstate.TransactionRecoveryRecord{}, false, err
		}
	}
	result, err := s.executor.ReadTransactionRecovery(ctx, route, replicatedstate.TransactionRecoveryReadRequest{
		Kind: replicatedstate.TransactionRecoveryLookupTarget, ID: id,
		MinimumApplied: 1, MaxRows: 1, MaxBytes: replicatedstate.TransactionRecoverySummaryBytes,
	})
	if err != nil {
		return replicatedstate.TransactionRecoveryRecord{}, false, err
	}
	if len(result.Records) == 0 {
		return replicatedstate.TransactionRecoveryRecord{}, false, nil
	}
	return result.Records[0], true, nil
}
