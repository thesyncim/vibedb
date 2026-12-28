package gateway

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/replication"
)

func (authority *ReplicatedCatalogAuthority) validateScalingCompletion(ctx context.Context, intent ScalingIntent) error {
	if len(intent.Blockers) != 0 {
		return ErrScalingState
	}
	if intent.Request.Kind != ScalingScaleIn && intent.Request.Kind != ScalingDecommission {
		return nil
	}
	node, nodeErr := authority.ReadNode(ctx, intent.Request.Drain.NodeID, intent.Request.Drain.Incarnation)
	if nodeErr != nil {
		return nodeErr
	}
	var reference NodeReferenceEvidence
	var scanErr error
	if intent.Request.Kind == ScalingDecommission && node.Lifecycle == NodeDecommissioned {
		reference, scanErr = authority.ScanDecommissionedNodeReferences(ctx, node.NodeID, node.Incarnation)
	} else {
		reference, scanErr = authority.ScanNodeReferences(ctx, node.NodeID, node.Incarnation)
	}
	if scanErr != nil || !intent.Evidence.MatchesReference(reference) {
		return errors.Join(scanErr, ErrScalingRevision)
	}
	if intent.Request.Kind == ScalingScaleIn {
		if !intent.Evidence.SafeForDataEvacuation() ||
			(node.Lifecycle != NodeDraining && node.Lifecycle != NodeDecommissioned) {
			return ErrScalingState
		}
		return nil
	}
	// RetireNode stores the pre-transition scan witness on the terminal node
	// record. The node-directory cut necessarily advances when that record is
	// changed to Decommissioned, so the completion proof must bind the fresh
	// post-transition zero-reference scan rather than compare its digest to the
	// pre-transition witness. RetireNode already atomically fenced that witness;
	// this scan prevents a later catalog/control publication from being hidden.
	if !intent.Evidence.SafeToStop() || node.Lifecycle != NodeDecommissioned ||
		node.RetirementScanDigest == (replication.Digest{}) ||
		node.RetirementScanDirectoryRevision == 0 || node.RetirementScanCutRevision == 0 ||
		!reference.ZeroAllReferences() {
		return ErrScalingState
	}
	return nil
}

func (authority *ReplicatedCatalogAuthority) scalingCompletionFenceMutations(
	ctx context.Context, evidence SafeToStopEvidence,
) ([]NativeMutation, error) {
	emptyEnrollment, err := appendScalingIDDirectory(nil, enrollmentDirectoryDocumentID[:], nil, maxEnrollmentDirectoryBytes)
	if err != nil {
		return nil, err
	}
	emptyOperations, err := appendReplicatedOperationDirectory(nil, nil)
	if err != nil {
		return nil, err
	}
	descriptors := []struct {
		key      []byte
		maximum  uint32
		expected replication.Digest
		empty    []byte
	}{
		{key: scalingNodeDirectoryKey, maximum: maxScalingNodeDirectoryBytes, expected: evidence.ScanDirectoryDigest},
		{key: replicatedCatalogHeadKey, maximum: maxReplicatedCatalogBytes, expected: evidence.CatalogHeadDigest},
		{key: enrollmentDirectoryKey, maximum: maxEnrollmentDirectoryBytes, expected: evidence.EnrollmentDirectoryDigest, empty: emptyEnrollment},
		{key: replicatedOperationDirectoryKey[:], maximum: maxReplicatedOperationDirectoryBytes, expected: evidence.OperationDirectoryDigest, empty: emptyOperations},
	}
	mutations := make([]NativeMutation, 0, len(descriptors))
	for _, descriptor := range descriptors {
		result, readErr := authority.readRaw(ctx, descriptor.key, descriptor.maximum)
		if readErr != nil {
			return nil, readErr
		}
		if (result.Found && descriptor.expected == (replication.Digest{})) ||
			(!result.Found && descriptor.expected != (replication.Digest{})) ||
			(result.Found && scalingDigest(result.Value) != descriptor.expected) {
			return nil, ErrScalingRevision
		}
		if !result.Found && len(descriptor.empty) == 0 {
			return nil, ErrScalingRevision
		}
		mutations = append(mutations, scalingPresenceFenceMutation(result, descriptor.key, descriptor.empty))
	}
	return mutations, nil
}

func (authority *ReplicatedCatalogAuthority) PutScalingIntent(ctx context.Context, intent ScalingIntent, expectedRevision uint64) error {
	if authority == nil || authority.session == nil || ctx == nil || !intent.Valid() {
		return ErrInvalidScalingMetadata
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	if intent.State == ScalingComplete {
		if err = authority.validateScalingCompletion(ctx, intent); err != nil {
			return err
		}
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	key := scalingIntentKey(intent.ID)
	current, err := authority.readRaw(ctx, key, maxScalingIntentRecordBytes)
	if err != nil {
		return err
	}
	var prior ScalingIntent
	if current.Found {
		prior, err = openScalingIntentRecord(current.Value, intent.ID)
		if err != nil {
			return err
		}
		if revisionRetryMatches(expectedRevision, intent.Revision) && bytes.Equal(current.Value, mustAppendScalingIntent(intent)) {
			return nil
		}
		if expectedRevision != prior.Revision || intent.Revision != prior.Revision+1 ||
			intent.CatalogGeneration != prior.CatalogGeneration || intent.Request.ID() != prior.Request.ID() ||
			intent.Request.Kind != prior.Request.Kind {
			return ErrScalingRevision
		}
		if prior.State >= ScalingComplete {
			return ErrScalingState
		}
		if intent.State != prior.State && !prior.State.Allows(intent.State) {
			return ErrScalingState
		}
		if !sameScalingIntentImmutable(prior, intent) {
			return ErrScalingIdentity
		}
		if len(intent.OutstandingMoves) != 0 && intent.State == ScalingCancelled {
			return ErrScalingState
		}
		if intent.State == ScalingCancelled && len(prior.OutstandingMoves) != 0 {
			return ErrScalingState
		}
	} else if expectedRevision != 0 || intent.Revision != 1 || intent.State != ScalingReserved {
		return ErrScalingRevision
	}
	var terminalEnrollmentFence []NativeMutation
	if intent.State >= ScalingComplete {
		// Parent status is only a projection of child work. Even before a
		// move operation is journaled, a Reserved/Prepared child can own a
		// physical side effect. Fence the full active directory so child
		// admission and cancellation cannot both commit from the same cut.
		enrollmentResult, readErr := authority.readRaw(ctx, enrollmentDirectoryKey, maxEnrollmentDirectoryBytes)
		if readErr != nil {
			return readErr
		}
		if enrollmentResult.Found {
			entries, openErr := openScalingIDDirectory(enrollmentResult.Value, enrollmentDirectoryDocumentID[:], maxEnrollmentDirectoryBytes, MaxEnrollmentIntents)
			if openErr != nil {
				return openErr
			}
			for _, entry := range entries {
				var id [32]byte
				copy(id[:], entry.ID)
				child, readErr := authority.readEnrollmentDirectoryEntry(ctx, id, entry)
				if readErr != nil {
					return readErr
				}
				if child.ParentScalingIntentID == intent.ID && child.State < EnrollmentComplete {
					return ErrScalingState
				}
			}
		}
		empty, appendErr := appendScalingIDDirectory(nil, enrollmentDirectoryDocumentID[:], nil, maxEnrollmentDirectoryBytes)
		if appendErr != nil {
			return appendErr
		}
		terminalEnrollmentFence = append(terminalEnrollmentFence, scalingPresenceFenceMutation(enrollmentResult, enrollmentDirectoryKey, empty))
	}
	var drainNodeResult ReplicatedPointResult
	var drainNodeKey []byte
	var gatewayDrainAdmission bool
	if intent.Request.Kind == ScalingScaleIn || intent.Request.Kind == ScalingDecommission {
		if !intent.Request.Drain.Valid() {
			return ErrScalingIdentity
		}
		drainNodeKey = scalingNodeKey(intent.Request.Drain.NodeID, intent.Request.Drain.Incarnation)
		drainNodeResult, err = authority.readRaw(ctx, drainNodeKey, maxScalingNodeRecordBytes)
		if err != nil || !drainNodeResult.Found {
			return errors.Join(err, ErrScalingIdentity)
		}
		drainNode, openErr := openScalingNodeRecord(drainNodeResult.Value, intent.Request.Drain.NodeID, intent.Request.Drain.Incarnation)
		if openErr != nil {
			return openErr
		}
		if !current.Found && drainNode.Lifecycle != NodeActive {
			return ErrScalingState
		}
		if current.Found && drainNode.Lifecycle != NodeActive && drainNode.Lifecycle != NodeDraining && drainNode.Lifecycle != NodeDecommissioned {
			return ErrScalingState
		}
		gatewayDrainAdmission = !current.Found && intent.Request.Kind == ScalingDecommission &&
			drainNode.Roles&NodeRoleGateway != 0
	}
	directoryResult, err := authority.readRaw(ctx, scalingIntentDirectoryKey, maxScalingIntentDirectoryBytes)
	if err != nil {
		return err
	}
	// A gateway frontend has one irreversible admission fence.  Refuse a
	// second distinct decommission while the first gateway intent is still
	// live, before this intent can be published and before its frontend can
	// reserve a drain slot or close admission.  The guard is evaluated against
	// exactly the directory bytes the digest CAS below expects, so two
	// authorities racing from one cut cannot both pass it: a guard read at an
	// earlier cut than the CAS would admit both.
	if gatewayDrainAdmission {
		activeGatewayDrains, readErr := authority.activeGatewayFrontendDrainIDsAt(ctx, directoryResult)
		if readErr != nil {
			return readErr
		}
		if activeGatewayDrains != nil && activeGatewayDrains.Len() > 0 {
			var conflict bool
			activeGatewayDrains.Iterate(func(key []byte) bool {
				if len(key) != 32 || [32]byte(key) != intent.ID {
					conflict = true
					return false
				}
				return true
			})
			if conflict {
				return errors.Join(ErrScalingState, ErrConcurrentFrontendDrain)
			}
		}
	}
	var completionFences []NativeMutation
	if intent.State == ScalingComplete &&
		(intent.Request.Kind == ScalingScaleIn || intent.Request.Kind == ScalingDecommission) {
		if (!directoryResult.Found && intent.Evidence.ScalingDirectoryDigest != (replication.Digest{})) ||
			(directoryResult.Found && scalingDigest(directoryResult.Value) != intent.Evidence.ScalingDirectoryDigest) {
			return ErrScalingRevision
		}
		completionFences, err = authority.scalingCompletionFenceMutations(ctx, intent.Evidence)
		if err != nil {
			return err
		}
	}
	var entries []scalingIDDirectoryEntry
	if directoryResult.Found {
		entries, err = openScalingIDDirectory(directoryResult.Value, scalingIntentDirectoryDocumentID[:], maxScalingIntentDirectoryBytes, MaxScalingIntents)
		if err != nil {
			return err
		}
	}
	recordBytes, err := appendScalingIntentRecord(nil, intent)
	if err != nil {
		return err
	}
	recordDigest := scalingDigest(recordBytes)
	var historyResult ReplicatedPointResult
	var historyEntries []scalingIDDirectoryEntry
	var historyBytes []byte
	var evictedHistory scalingIDDirectoryEntry
	var evictedHistoryFound bool
	if intent.State >= ScalingComplete {
		removeScalingDirectoryEntry(&entries, intent.ID)
		historyEntries, historyResult, err = authority.readTerminalHistory(ctx, scalingHistoryKey, scalingHistoryDocumentID[:], maxScalingTerminalHistoryBytes, maxScalingTerminalHistory)
		if err != nil {
			return err
		}
		// A completed decommission intent remains the terminal node's durable
		// SafeToStop proof. Do not evict such a history row while its
		// Decommissioned node record still exists; otherwise a later nodes read
		// would regress from a committed terminal ACK to an unexplained
		// tombstone. Replacement removes the old node row atomically, after
		// which its history entry becomes evictable again.
		if _, alreadyRetained := findScalingDirectoryEntry(historyEntries, intent.ID); !alreadyRetained &&
			len(historyEntries) >= maxScalingTerminalHistory {
			evictable, found, findErr := authority.findEvictableScalingTerminalHistory(ctx, historyEntries)
			if findErr != nil {
				return findErr
			}
			if !found {
				return ErrScalingMetadataBound
			}
			for index, entry := range historyEntries {
				if bytes.Equal(entry.ID, evictable.ID) {
					historyEntries = append(historyEntries[:index], historyEntries[index+1:]...)
					break
				}
			}
			evictedHistory, evictedHistoryFound = evictable, true
		}
		if !evictedHistoryFound {
			evictedHistory, evictedHistoryFound = terminalHistoryEntry(&historyEntries, intent.ID, intent.Revision, recordDigest, maxScalingTerminalHistory)
		} else {
			// The selected evictable entry was removed above, so this insertion
			// cannot evict a protected terminal row a second time.
			_, _ = terminalHistoryEntry(&historyEntries, intent.ID, intent.Revision, recordDigest, maxScalingTerminalHistory)
		}
		historyBytes, err = appendScalingIDDirectory(nil, scalingHistoryDocumentID[:], historyEntries, maxScalingTerminalHistoryBytes)
		if err != nil {
			return err
		}
	} else {
		insertScalingDirectoryEntry(&entries, intent.ID, intent.Revision, recordDigest)
	}
	directoryBytes, err := appendScalingIDDirectory(nil, scalingIntentDirectoryDocumentID[:], entries, maxScalingIntentDirectoryBytes)
	if err != nil {
		return err
	}
	mutations := make([]NativeMutation, 0, 5)
	if drainNodeResult.Found {
		mutations = append(mutations, NativeMutation{Kind: replication.MutationPutDigestEqual, Key: drainNodeKey,
			Value: drainNodeResult.Value, ExpectedValueLength: uint64(len(drainNodeResult.Value)),
			ExpectedValueDigest: scalingDigest(drainNodeResult.Value)})
	}
	mutations = append(mutations,
		scalingRecordMutation(current, key, recordBytes),
		scalingDirectoryMutation(directoryResult, scalingIntentDirectoryKey, directoryBytes))
	if intent.State >= ScalingComplete {
		mutations = append(mutations, scalingDirectoryMutation(historyResult, scalingHistoryKey, historyBytes))
		if evictedHistoryFound {
			var evictedID [32]byte
			copy(evictedID[:], evictedHistory.ID)
			evictedRaw, readErr := authority.readRaw(ctx, scalingIntentKey(evictedID), maxScalingIntentRecordBytes)
			if readErr != nil || !evictedRaw.Found || scalingDigest(evictedRaw.Value) != replication.Digest(evictedHistory.Digest) {
				return errors.Join(readErr, ErrReplicatedCatalogConflict)
			}
			mutations = append(mutations, NativeMutation{Kind: replication.MutationDeleteDigestEqual,
				Key: scalingIntentKey(evictedID), ExpectedValueLength: uint64(len(evictedRaw.Value)),
				ExpectedValueDigest: scalingDigest(evictedRaw.Value)})
		}
	}
	mutations = append(mutations, completionFences...)
	// Scale-in/decommission completion already fences the enrollment directory
	// as part of its reference evidence. Avoid duplicate mutations for that key.
	if len(completionFences) == 0 {
		mutations = append(mutations, terminalEnrollmentFence...)
	}
	result, err := authority.session.MutateBatch(ctx, mutations)
	return scalingMutationError(result, err, authority.session)
}

// activeGatewayFrontendDrainIDs returns the exact durable identities that
// currently own a gateway admission fence.  It is intentionally derived from
// the complete scaling-intent cut and each immutable node record, so a role
// bit on a caller or a process-local drain flag cannot create a false guard.
// Completed/cancelled intents release the fence only after their terminal
// acknowledgement and completion are durable; a terminal node alone does not
// release an unfinished decommission intent.
func (authority *ReplicatedCatalogAuthority) activeGatewayFrontendDrainIDs(
	ctx context.Context,
) (*bytemap.Set, error) {
	if authority == nil || ctx == nil {
		return nil, ErrInvalidScalingMetadata
	}
	intents, err := authority.ListScalingIntents(ctx)
	if err != nil {
		return nil, err
	}
	return authority.gatewayFrontendDrainIDs(ctx, intents)
}

// activeGatewayFrontendDrainIDsAt derives the active gateway drains from one
// exact scaling-intent directory cut. Each record must match its directory
// digest, so a caller that CASes on the same directory bytes admits against
// precisely the intents it evaluated.
func (authority *ReplicatedCatalogAuthority) activeGatewayFrontendDrainIDsAt(
	ctx context.Context, directoryResult ReplicatedPointResult,
) (*bytemap.Set, error) {
	if authority == nil || ctx == nil {
		return nil, ErrInvalidScalingMetadata
	}
	if !directoryResult.Found {
		return nil, nil
	}
	entries, err := openScalingIDDirectory(directoryResult.Value, scalingIntentDirectoryDocumentID[:], maxScalingIntentDirectoryBytes, MaxScalingIntents)
	if err != nil {
		return nil, err
	}
	intents := make([]ScalingIntent, len(entries))
	for index, entry := range entries {
		var id [32]byte
		copy(id[:], entry.ID)
		// A digest mismatch means the directory moved past this cut; the CAS
		// would fail anyway, so surface the conflict for the caller to retry.
		if intents[index], err = authority.readScalingIntentDirectoryEntry(ctx, id, entry); err != nil {
			return nil, err
		}
	}
	return authority.gatewayFrontendDrainIDs(ctx, intents)
}

func (authority *ReplicatedCatalogAuthority) gatewayFrontendDrainIDs(
	ctx context.Context, intents []ScalingIntent,
) (*bytemap.Set, error) {
	var active bytemap.Set
	for _, intent := range intents {
		if intent.State >= ScalingComplete || intent.Request.Kind != ScalingDecommission ||
			!intent.Request.Drain.Valid() {
			continue
		}
		node, readErr := authority.ReadNode(ctx, intent.Request.Drain.NodeID, intent.Request.Drain.Incarnation)
		if readErr != nil {
			if errors.Is(readErr, ErrScalingNodeMissing) {
				continue
			}
			return nil, readErr
		}
		// The scaling intent remains the exclusive admission owner until its
		// terminal acknowledgement and completion are durable.  A node CAS to
		// Decommissioned is not that completion boundary; dropping the intent
		// here would let a second gateway drain reserve the only slot while the
		// first terminal proof is still being retried.
		if node.Roles&NodeRoleGateway == 0 {
			continue
		}
		drainID := NewFrontendDrainID(intent.ID, intent.Request.Drain)
		if drainID == ([32]byte{}) {
			return nil, ErrScalingIdentity
		}
		active.Add(drainID[:])
	}
	return &active, nil
}

func sameScalingIntentImmutable(left, right ScalingIntent) bool {
	return left.ID == right.ID && left.Request.ID() == right.Request.ID() &&
		left.Request.Kind == right.Request.Kind && left.Request.Drain == right.Request.Drain &&
		left.Request.DesiredNodeCount == right.Request.DesiredNodeCount &&
		left.Request.MaxMoves == right.Request.MaxMoves &&
		left.Request.MaxMigrationBytes == right.Request.MaxMigrationBytes &&
		left.Request.HysteresisPPM == right.Request.HysteresisPPM &&
		slices.Equal(left.Request.Targets, right.Request.Targets) &&
		left.CatalogGeneration == right.CatalogGeneration
}

func mustAppendScalingIntent(intent ScalingIntent) []byte {
	raw, _ := appendScalingIntentRecord(nil, intent)
	return raw
}

func (authority *ReplicatedCatalogAuthority) SubmitScalingIntent(ctx context.Context, intent ScalingIntent) error {
	return authority.PutScalingIntent(ctx, intent, 0)
}

// CancelScalingIntent performs the only safe operator cancellation: it can
// cancel a reserved/running intent only after all journaled moves have
// settled. The transition remains replicated and CAS-fenced, so a caller
// losing its response can reread the terminal tombstone and retry safely.
func (authority *ReplicatedCatalogAuthority) CancelScalingIntent(ctx context.Context, id [32]byte, expectedRevision uint64) (ScalingIntent, error) {
	if authority == nil || ctx == nil || id == ([32]byte{}) {
		return ScalingIntent{}, ErrInvalidScalingMetadata
	}
	current, err := authority.ReadScalingIntent(ctx, id)
	if err != nil {
		return ScalingIntent{}, err
	}
	if current.State >= ScalingComplete || len(current.OutstandingMoves) != 0 {
		return current, ErrScalingState
	}
	if expectedRevision == 0 {
		expectedRevision = current.Revision
	}
	if expectedRevision != current.Revision {
		return current, ErrScalingRevision
	}
	next := current
	next.State = ScalingCancelled
	next.Revision++
	next.DirectoryRevision = next.Revision
	if err = authority.PutScalingIntent(ctx, next, current.Revision); err != nil {
		return current, err
	}
	return next, nil
}

// PutEnrollmentIntent advances the durable enrollment state machine.  The
// Prepared -> Enrolled edge is intentionally unavailable here: only
// PublishEnrollmentReceipt may cross it after validating and atomically
// publishing the catalog's G+1 enrolled-target cut.
