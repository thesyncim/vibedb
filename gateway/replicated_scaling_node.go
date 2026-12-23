package gateway

import (
	"bytes"
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	vibejson "github.com/thesyncim/vibejson"
)

func (authority *ReplicatedCatalogAuthority) PutNode(ctx context.Context, record NodeRecord, expectedRevision uint64) error {
	return authority.putNode(ctx, record, expectedRevision, nil, nil)
}

func (authority *ReplicatedCatalogAuthority) certifiedNodeReplacementIntent(
	ctx context.Context, predecessor NodeRecord,
) (ScalingIntent, error) {
	history, err := authority.ListScalingTerminalIntents(ctx)
	if err != nil {
		return ScalingIntent{}, err
	}
	want := NodeReference{NodeID: predecessor.NodeID, Incarnation: predecessor.Incarnation}
	for _, intent := range history {
		if intent.State != ScalingComplete || intent.Request.Kind != ScalingDecommission ||
			intent.Request.Drain != want || !intent.Evidence.SafeToStop() ||
			!predecessor.MatchesSafeToStopEvidence(intent.Evidence) {
			continue
		}
		return intent, nil
	}
	return ScalingIntent{}, ErrScalingState
}

func (authority *ReplicatedCatalogAuthority) validateNodeReplacement(
	ctx context.Context, predecessor, successor NodeRecord,
) error {
	if predecessor.Lifecycle != NodeDecommissioned || !predecessor.HasRetirementProof() ||
		predecessor.NodeID != successor.NodeID || successor.Incarnation <= predecessor.Incarnation ||
		predecessor.Roles != successor.Roles || successor.Replacement == nil ||
		successor.Replacement.PredecessorIncarnation != predecessor.Incarnation ||
		successor.Replacement.PredecessorServiceKeyDigest != predecessor.ServiceKeyDigest {
		return ErrScalingIdentity
	}
	if successor.Roles&NodeRoleGateway != 0 && successor.Replacement.PredecessorGateway != predecessor.Gateway {
		return ErrScalingIdentity
	}
	intent, err := authority.certifiedNodeReplacementIntent(ctx, predecessor)
	if err != nil {
		return err
	}
	if successor.Replacement.IntentID != intent.ID {
		return ErrScalingIdentity
	}
	expected, err := CertifiedNodeReplacementDigest(predecessor, intent, successor)
	if err != nil || successor.Replacement.ProofDigest != expected {
		return errors.Join(err, ErrScalingIdentity)
	}
	return nil
}

// RetireNode is the only path that can cross Draining -> Decommissioned.  It
// requires a fresh complete reference scan and persists its digest beside the
// terminal node state so a restart cannot lose the safe-to-stop witness.
func (authority *ReplicatedCatalogAuthority) RetireNode(ctx context.Context, node rafttransport.NodeID, incarnation uint64, expectedRevision uint64, evidence NodeReferenceEvidence) error {
	if node == (rafttransport.NodeID{}) || incarnation == 0 || evidence.NodeID != node ||
		evidence.Incarnation != incarnation || evidence.DirectoryRevision != expectedRevision ||
		evidence.DirectoryCutRevision == 0 || evidence.DirectoryCutDigest == (replication.Digest{}) ||
		evidence.CatalogHeadDigest == (replication.Digest{}) ||
		!evidence.ZeroAllReferences() || evidence.Digest == (replication.Digest{}) {
		return ErrScalingState
	}
	fresh, err := authority.ScanNodeReferences(ctx, node, incarnation)
	if err != nil || !sameNodeReferenceEvidence(fresh, evidence) {
		return errors.Join(err, ErrScalingRevision)
	}
	headResult, err := authority.readRaw(ctx, replicatedCatalogHeadKey, maxReplicatedCatalogBytes)
	if err != nil || !headResult.Found {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	if scalingDigest(headResult.Value) != evidence.CatalogHeadDigest {
		return ErrReplicatedCatalogConflict
	}
	headPayload, err := openTypedControlPlaneDocument(headResult.Value, replicatedCatalogHeadDocumentID[:], maxReplicatedCatalogBytes)
	if err != nil {
		return err
	}
	headSnapshot, err := OpenSnapshotDocument(headPayload)
	if err != nil || headSnapshot.Generation() != evidence.CatalogGeneration {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	current, err := authority.ReadNode(ctx, node, incarnation)
	if err != nil {
		return err
	}
	if current.Lifecycle != NodeDraining || current.Revision != expectedRevision ||
		evidence.CatalogGeneration < current.CatalogGeneration {
		return ErrScalingState
	}
	next := current
	next.Lifecycle = NodeDecommissioned
	next.Revision++
	next.CatalogGeneration = evidence.CatalogGeneration
	next.RetirementScanDigest = evidence.Digest
	next.RetirementScanDirectoryRevision = evidence.DirectoryRevision
	next.RetirementScanCutRevision = evidence.DirectoryCutRevision
	return authority.putNodeWithExtra(ctx, next, expectedRevision, &evidence, &headResult,
		authority.appendRetiredFrontendDrainMutations)
}

func (authority *ReplicatedCatalogAuthority) putNode(ctx context.Context, record NodeRecord, expectedRevision uint64, retirement *NodeReferenceEvidence, catalogHead *ReplicatedPointResult) error {
	return authority.putNodeWithExtra(ctx, record, expectedRevision, retirement, catalogHead, nil)
}

type nodeMutationAppender func(context.Context, NodeRecord, NodeRecord, uint64, replication.Digest) ([]NativeMutation, error)

func (authority *ReplicatedCatalogAuthority) putNodeWithExtra(ctx context.Context, record NodeRecord, expectedRevision uint64, retirement *NodeReferenceEvidence, catalogHead *ReplicatedPointResult, extra nodeMutationAppender) error {
	if authority == nil || authority.session == nil || ctx == nil || !record.Valid() {
		return ErrInvalidScalingMetadata
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return err
	}
	if authority.session.Status().Pending {
		return ErrReplicatedCatalogPending
	}
	key := scalingNodeKey(record.NodeID, record.Incarnation)
	current, err := authority.readRaw(ctx, key, maxScalingNodeRecordBytes)
	if err != nil {
		return err
	}
	var priorRecord NodeRecord
	if current.Found {
		prior, openErr := openScalingNodeRecord(current.Value, record.NodeID, record.Incarnation)
		if openErr != nil {
			return openErr
		}
		priorRecord = prior
		if revisionRetryMatches(expectedRevision, record.Revision) && bytes.Equal(current.Value, mustAppendNode(record)) {
			return nil
		}
		if expectedRevision != prior.Revision || record.Revision != prior.Revision+1 ||
			record.CatalogGeneration < prior.CatalogGeneration {
			return ErrScalingRevision
		}
		if prior.Lifecycle == NodeDraining && record.Lifecycle == NodeDecommissioned && retirement == nil {
			return ErrScalingState
		}
		// A gateway's Active -> Draining transition carries the immutable
		// closed-admission proof and the matching service authority in the same
		// native mutation. Generic PutNode cannot construct that proof, so
		// allowing it here would publish a lifecycle the receiver projection is
		// required to reject. Storage-only nodes retain the ordinary lifecycle
		// path because they have no frontend admission surface.
		if prior.Lifecycle == NodeActive && record.Lifecycle == NodeDraining &&
			record.Roles&NodeRoleGateway != 0 && extra == nil {
			return ErrScalingState
		}
		if prior.Lifecycle == NodeDecommissioned {
			return ErrScalingState
		}
		if err = validateNodeTransition(prior, record); err != nil {
			return err
		}
		if retirement != nil && (record.RetirementScanDigest != retirement.Digest ||
			record.RetirementScanDirectoryRevision != retirement.DirectoryRevision ||
			record.RetirementScanCutRevision != retirement.DirectoryCutRevision) {
			return ErrScalingState
		}
	} else if expectedRevision != 0 || record.Revision != 1 || record.Lifecycle != NodeJoining {
		return ErrScalingRevision
	}
	directoryResult, err := authority.readRaw(ctx, scalingNodeDirectoryKey, maxScalingNodeDirectoryBytes)
	if err != nil {
		return err
	}
	if retirement != nil {
		if !directoryResult.Found || scalingDigest(directoryResult.Value) != retirement.DirectoryCutDigest {
			return ErrScalingRevision
		}
		if record.Roles&NodeRoleGateway != 0 {
			if authority.gatewayParticipants == nil {
				return ErrScalingState
			}
			participant, scanErr := authority.gatewayParticipants.ScanGatewayParticipant(ctx, priorRecord)
			if scanErr != nil {
				return scanErr
			}
			// The live participant scan was taken against the prior Draining
			// record. The terminal record below necessarily increments its
			// physical revision, so binding the witness to record would reject a
			// fresh proof solely because of the CAS it is authorizing.
			if !participant.ValidFor(priorRecord) || participant.Active ||
				participant.DirectoryRevision != retirement.GatewayDirectoryRevision ||
				participant.Digest != retirement.GatewayDirectoryDigest {
				return ErrScalingRevision
			}
		}
	}
	var entries []scalingNodeDirectoryEntry
	var directoryRevision uint64
	var retiredNodeGC []NativeMutation
	if directoryResult.Found {
		entries, err = openScalingNodeDirectory(directoryResult.Value)
		if err != nil {
			return err
		}
		payload, openErr := openTypedControlPlaneDocument(directoryResult.Value, scalingNodeDirectoryDocumentID[:], maxScalingNodeDirectoryBytes)
		if openErr != nil {
			return openErr
		}
		var directory scalingNodeDirectory
		if err = vibejson.Unmarshal(payload, &directory); err != nil || directory.Revision == 0 {
			return errors.Join(err, ErrInvalidScalingMetadata)
		}
		directoryRevision = directory.Revision
	}
	// A physical NodeID may be reincarnated only after its prior incarnation
	// reached Decommissioned with a durable retirement witness. Retain the new
	// joining record and remove all older terminal incarnations in the same
	// directory CAS; otherwise repeated replacement cycles would eventually
	// exhaust the bounded historical node directory.
	if !current.Found && record.Lifecycle == NodeJoining {
		filtered := make([]scalingNodeDirectoryEntry, 0, len(entries))
		var predecessor NodeRecord
		var predecessorFound bool
		for _, oldEntry := range entries {
			if !bytes.Equal(oldEntry.NodeID, record.NodeID[:]) {
				filtered = append(filtered, oldEntry)
				continue
			}
			if oldEntry.Incarnation >= record.Incarnation {
				return ErrScalingIdentity
			}
			var oldNode rafttransport.NodeID
			copy(oldNode[:], oldEntry.NodeID)
			oldRaw, readErr := authority.readRaw(ctx, scalingNodeKey(oldNode, oldEntry.Incarnation), maxScalingNodeRecordBytes)
			if readErr != nil || !oldRaw.Found || scalingDigest(oldRaw.Value) != replication.Digest(oldEntry.Digest) {
				return errors.Join(readErr, ErrReplicatedCatalogConflict)
			}
			oldRecord, openErr := openScalingNodeRecord(oldRaw.Value, oldNode, oldEntry.Incarnation)
			if openErr != nil || oldRecord.Lifecycle != NodeDecommissioned ||
				oldRecord.RetirementScanDigest == (replication.Digest{}) {
				return errors.Join(openErr, ErrScalingState)
			}
			if !predecessorFound || oldRecord.Incarnation > predecessor.Incarnation {
				predecessor, predecessorFound = oldRecord, true
			}
			retiredNodeGC = append(retiredNodeGC, NativeMutation{Kind: replication.MutationDeleteDigestEqual,
				Key: scalingNodeKey(oldNode, oldEntry.Incarnation), Value: nil,
				ExpectedValueLength: uint64(len(oldRaw.Value)), ExpectedValueDigest: scalingDigest(oldRaw.Value)})
		}
		entries = filtered
		if predecessorFound {
			if err := authority.validateNodeReplacement(ctx, predecessor, record); err != nil {
				return err
			}
		} else if record.Replacement != nil {
			return ErrScalingIdentity
		}
	}
	nextDirectoryRevision := directoryRevision + 1
	if nextDirectoryRevision == 0 {
		return ErrScalingMetadataBound
	}
	recordBytes, err := appendScalingNodeRecord(nil, record)
	if err != nil {
		return err
	}
	recordDigest := scalingDigest(recordBytes)
	position := 0
	entry := scalingNodeDirectoryEntry{NodeID: append([]byte(nil), record.NodeID[:]...), Incarnation: record.Incarnation,
		Revision: record.Revision, Digest: bytes.Clone(recordDigest[:])}
	for position < len(entries) && compareNodeDirectoryEntry(entries[position], entry) < 0 {
		position++
	}
	if position == len(entries) || compareNodeDirectoryEntry(entries[position], entry) != 0 {
		entries = append(entries, scalingNodeDirectoryEntry{})
		copy(entries[position+1:], entries[position:])
		entries[position] = entry
	} else {
		entries[position] = entry
	}
	directoryBytes, err := appendScalingNodeDirectoryAt(nil, entries, nextDirectoryRevision)
	if err != nil {
		return err
	}
	mutations := []NativeMutation{
		scalingRecordMutation(current, key, recordBytes),
		scalingDirectoryMutation(directoryResult, scalingNodeDirectoryKey, directoryBytes),
	}
	mutations = append(mutations, retiredNodeGC...)
	if retirement != nil {
		if catalogHead == nil || !catalogHead.Found {
			return ErrScalingState
		}
		if catalogHeadDigest := scalingDigest(catalogHead.Value); catalogHeadDigest != retirement.CatalogHeadDigest {
			return ErrScalingRevision
		}
		mutations = append(mutations, NativeMutation{Kind: replication.MutationPutDigestEqual,
			Key: replicatedCatalogHeadKey, Value: catalogHead.Value,
			ExpectedValueLength: uint64(len(catalogHead.Value)),
			ExpectedValueDigest: scalingDigest(catalogHead.Value)})
		emptyScaling, emptyErr := appendScalingIDDirectory(nil, scalingIntentDirectoryDocumentID[:], nil, maxScalingIntentDirectoryBytes)
		if emptyErr != nil {
			return emptyErr
		}
		emptyEnrollment, emptyErr := appendScalingIDDirectory(nil, enrollmentDirectoryDocumentID[:], nil, maxEnrollmentDirectoryBytes)
		if emptyErr != nil {
			return emptyErr
		}
		emptyOperations, emptyErr := appendReplicatedOperationDirectory(nil, nil)
		if emptyErr != nil {
			return emptyErr
		}
		for _, fence := range []struct {
			key      []byte
			expected replication.Digest
			empty    []byte
			maximum  uint32
		}{
			{key: scalingIntentDirectoryKey, expected: retirement.ScalingDirectoryDigest, empty: emptyScaling, maximum: maxScalingIntentDirectoryBytes},
			{key: enrollmentDirectoryKey, expected: retirement.EnrollmentDirectoryDigest, empty: emptyEnrollment, maximum: maxEnrollmentDirectoryBytes},
			{key: replicatedOperationDirectoryKey[:], expected: retirement.OperationDirectoryDigest, empty: emptyOperations, maximum: maxReplicatedOperationDirectoryBytes},
		} {
			result, readErr := authority.readRaw(ctx, fence.key, fence.maximum)
			if readErr != nil {
				return readErr
			}
			if (result.Found && fence.expected == (replication.Digest{})) ||
				(!result.Found && fence.expected != (replication.Digest{})) ||
				(result.Found && scalingDigest(result.Value) != fence.expected) {
				return ErrScalingRevision
			}
			mutations = append(mutations, scalingPresenceFenceMutation(result, fence.key, fence.empty))
		}
	}
	if extra != nil {
		extraMutations, appendErr := extra(ctx, priorRecord, record, directoryRevision, scalingDigest(directoryResult.Value))
		if appendErr != nil {
			return appendErr
		}
		mutations = append(mutations, extraMutations...)
	}
	result, err := authority.session.MutateBatch(ctx, mutations)
	return scalingMutationError(result, err, authority.session)
}

func mustAppendNode(record NodeRecord) []byte {
	raw, _ := appendScalingNodeRecord(nil, record)
	return raw
}
