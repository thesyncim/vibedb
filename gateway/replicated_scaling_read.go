package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	vibejson "github.com/thesyncim/vibejson"
)

func (authority *ReplicatedCatalogAuthority) ReadNode(ctx context.Context, node rafttransport.NodeID, incarnation uint64) (NodeRecord, error) {
	if authority == nil || node == (rafttransport.NodeID{}) || incarnation == 0 {
		return NodeRecord{}, ErrInvalidScalingMetadata
	}
	key := scalingNodeKey(node, incarnation)
	result, err := authority.readRaw(ctx, key, maxScalingNodeRecordBytes)
	if err != nil {
		return NodeRecord{}, err
	}
	if !result.Found {
		return NodeRecord{}, ErrScalingNodeMissing
	}
	return openScalingNodeRecord(result.Value, node, incarnation)
}

func (authority *ReplicatedCatalogAuthority) ListNodes(ctx context.Context) ([]NodeRecord, error) {
	nodes, _, err := authority.ReadNodeDirectory(ctx)
	return nodes, err
}

// reduceCurrentNodeDirectory removes historical incarnations from the current
// physical-node cut. The replicated directory intentionally retains old keys so
// an exact drain/recovery lookup can still address them, but a current snapshot
// must contain one authoritative record per physical NodeID.
func reduceCurrentNodeDirectory(nodes []NodeRecord) ([]NodeRecord, error) {
	if len(nodes) > MaxScalingNodes {
		return nil, ErrScalingMetadataBound
	}
	latest := make(map[rafttransport.NodeID]NodeRecord, len(nodes))
	for _, node := range nodes {
		if !node.Valid() {
			return nil, ErrInvalidScalingMetadata
		}
		prior, found := latest[node.NodeID]
		if !found || node.Incarnation > prior.Incarnation {
			latest[node.NodeID] = node
			continue
		}
		if node.Incarnation == prior.Incarnation && prior != node {
			return nil, ErrReplicatedCatalogConflict
		}
	}
	result := make([]NodeRecord, 0, len(latest))
	for _, node := range latest {
		result = append(result, node)
	}
	slices.SortFunc(result, func(left, right NodeRecord) int {
		return bytes.Compare(left.NodeID[:], right.NodeID[:])
	})
	return result, nil
}

func (authority *ReplicatedCatalogAuthority) readNodeDirectoryCut(ctx context.Context, requireFound bool) ([]NodeRecord, uint64, replication.Digest, bool, error) {
	for attempt := 0; attempt < authority.executor.maxAttempts; attempt++ {
		directoryResult, err := authority.readRaw(ctx, scalingNodeDirectoryKey, maxScalingNodeDirectoryBytes)
		if err != nil {
			return nil, 0, replication.Digest{}, false, err
		}
		if !directoryResult.Found {
			if requireFound {
				return nil, 0, replication.Digest{}, false, ErrScalingNodeMissing
			}
			return nil, 0, replication.Digest{}, false, nil
		}
		entries, err := openScalingNodeDirectory(directoryResult.Value)
		if err != nil {
			return nil, 0, replication.Digest{}, false, err
		}
		payload, err := openTypedControlPlaneDocument(directoryResult.Value, scalingNodeDirectoryDocumentID[:], maxScalingNodeDirectoryBytes)
		if err != nil {
			return nil, 0, replication.Digest{}, false, err
		}
		var directory scalingNodeDirectory
		if err = vibejson.Unmarshal(payload, &directory); err != nil || directory.Revision == 0 {
			return nil, 0, replication.Digest{}, false, errors.Join(err, ErrInvalidScalingMetadata)
		}
		nodes := make([]NodeRecord, len(entries))
		for index, entry := range entries {
			var node rafttransport.NodeID
			copy(node[:], entry.NodeID)
			result, readErr := authority.readRaw(ctx, scalingNodeKey(node, entry.Incarnation), maxScalingNodeRecordBytes)
			if readErr != nil {
				return nil, 0, replication.Digest{}, false, readErr
			}
			if !result.Found || scalingDigest(result.Value) != replication.Digest(entry.Digest) {
				continue
			}
			nodes[index], err = openScalingNodeRecord(result.Value, node, entry.Incarnation)
			if err != nil {
				return nil, 0, replication.Digest{}, false, err
			}
		}
		latest, err := authority.readRaw(ctx, scalingNodeDirectoryKey, maxScalingNodeDirectoryBytes)
		if err != nil {
			return nil, 0, replication.Digest{}, false, err
		}
		if latest.Found && bytes.Equal(latest.Value, directoryResult.Value) {
			return nodes, directory.Revision, scalingDigest(directoryResult.Value), true, nil
		}
	}
	return nil, 0, replication.Digest{}, false, ErrReplicatedCatalogConflict
}

// ReadNodeDirectory returns the complete node cut and the replicated
// directory revision in the same linearizable read. The revision is global to
// the cut; deriving it from per-node record revisions would reject a valid
// add/remove when existing records have older revisions.
func (authority *ReplicatedCatalogAuthority) ReadNodeDirectory(
	ctx context.Context,
) ([]NodeRecord, uint64, error) {
	if authority == nil || ctx == nil {
		return nil, 0, ErrInvalidScalingMetadata
	}
	nodes, revision, _, found, err := authority.readNodeDirectoryCut(ctx, false)
	if err != nil || !found {
		return nil, 0, err
	}
	current, err := reduceCurrentNodeDirectory(nodes)
	if err != nil {
		return nil, 0, err
	}
	return current, revision, nil
}

// ReadNodeDirectoryCut returns a complete, globally revisioned physical-node
// directory. Every child digest and the directory document itself are checked
// before the cut is returned, so a caller can use the digest as a retry fence.
func (authority *ReplicatedCatalogAuthority) ReadNodeDirectoryCut(ctx context.Context) (NodeDirectoryCut, error) {
	if authority == nil || ctx == nil {
		return NodeDirectoryCut{}, ErrInvalidScalingMetadata
	}
	nodes, revision, digest, _, err := authority.readNodeDirectoryCut(ctx, true)
	if err != nil {
		return NodeDirectoryCut{}, err
	}
	var generation uint64
	for _, node := range nodes {
		if node.CatalogGeneration > generation {
			generation = node.CatalogGeneration
		}
	}
	cut := NodeDirectoryCut{Revision: revision, Digest: digest, CatalogGeneration: generation, Nodes: nodes}
	if !cut.Valid() {
		return NodeDirectoryCut{}, ErrInvalidScalingMetadata
	}
	return cut, nil
}

func (authority *ReplicatedCatalogAuthority) ReadScalingIntent(ctx context.Context, id [32]byte) (ScalingIntent, error) {
	if authority == nil || ctx == nil || id == ([32]byte{}) {
		return ScalingIntent{}, ErrInvalidScalingMetadata
	}
	key := scalingIntentKey(id)
	result, err := authority.readRaw(ctx, key, maxScalingIntentRecordBytes)
	if err != nil {
		return ScalingIntent{}, err
	}
	if !result.Found {
		return ScalingIntent{}, ErrScalingIntentMissing
	}
	return openScalingIntentRecord(result.Value, id)
}

func (authority *ReplicatedCatalogAuthority) ReadScalingIntentAt(ctx context.Context, id [32]byte, revision uint64, digest replication.Digest) (ScalingIntent, error) {
	if authority == nil || ctx == nil || id == ([32]byte{}) || revision == 0 || digest == (replication.Digest{}) {
		return ScalingIntent{}, ErrScalingRevision
	}
	key := scalingIntentKey(id)
	raw, err := authority.readRaw(ctx, key, maxScalingIntentRecordBytes)
	if err != nil {
		return ScalingIntent{}, err
	}
	if !raw.Found || scalingDigest(raw.Value) != digest {
		return ScalingIntent{}, ErrScalingRevision
	}
	intent, err := openScalingIntentRecord(raw.Value, id)
	if err != nil || intent.Revision != revision {
		return ScalingIntent{}, errors.Join(err, ErrScalingRevision)
	}
	return intent, nil
}

func (authority *ReplicatedCatalogAuthority) readScalingIntentDirectoryEntry(ctx context.Context, id [32]byte, entry scalingIDDirectoryEntry) (ScalingIntent, error) {
	key := scalingIntentKey(id)
	result, err := authority.readRaw(ctx, key, maxScalingIntentRecordBytes)
	if err != nil || !result.Found || scalingDigest(result.Value) != replication.Digest(entry.Digest) {
		return ScalingIntent{}, errors.Join(err, ErrReplicatedCatalogConflict)
	}
	intent, err := openScalingIntentRecord(result.Value, id)
	if err != nil || intent.Revision != entry.Revision {
		return ScalingIntent{}, errors.Join(err, ErrReplicatedCatalogConflict)
	}
	return intent, nil
}

func readConsistentScalingDirectory[T any](
	ctx context.Context,
	authority *ReplicatedCatalogAuthority,
	key []byte,
	docID []byte,
	maxBytes uint32,
	maxEntries int,
	retryOnConflict bool,
	load func(context.Context, [32]byte, scalingIDDirectoryEntry) (T, error),
	keep func(T) bool,
) ([]T, error) {
retryCut:
	for attempt := 0; attempt < authority.executor.maxAttempts; attempt++ {
		directoryResult, err := authority.readRaw(ctx, key, maxBytes)
		if err != nil {
			return nil, err
		}
		if !directoryResult.Found {
			return nil, nil
		}
		entries, err := openScalingIDDirectory(directoryResult.Value, docID, int(maxBytes), maxEntries)
		if err != nil {
			return nil, err
		}
		items := make([]T, 0, len(entries))
		for _, entry := range entries {
			var id [32]byte
			copy(id[:], entry.ID)
			item, readErr := load(ctx, id, entry)
			if readErr != nil {
				if retryOnConflict && errors.Is(readErr, ErrReplicatedCatalogConflict) {
					continue retryCut
				}
				return nil, readErr
			}
			if keep == nil || keep(item) {
				items = append(items, item)
			}
		}
		latest, err := authority.readRaw(ctx, key, maxBytes)
		if err != nil {
			return nil, err
		}
		if latest.Found && bytes.Equal(latest.Value, directoryResult.Value) {
			return items, nil
		}
	}
	return nil, ErrReplicatedCatalogConflict
}

func (authority *ReplicatedCatalogAuthority) ListScalingIntents(ctx context.Context) ([]ScalingIntent, error) {
	if authority == nil || ctx == nil {
		return nil, ErrInvalidScalingMetadata
	}
	return readConsistentScalingDirectory(ctx, authority, scalingIntentDirectoryKey,
		scalingIntentDirectoryDocumentID[:], maxScalingIntentDirectoryBytes, MaxScalingIntents,
		true, authority.readScalingIntentDirectoryEntry, nil)
}

// ListScalingTerminalIntents reads the bounded completion history. Completed
// intents leave the active directory so new admissions do not treat them as
// live work, but their exact terminal evidence remains addressable until the
// history bound evicts it. Status projections use this history to retain a
// SafeToStop witness after the active row is removed.
func (authority *ReplicatedCatalogAuthority) ListScalingTerminalIntents(ctx context.Context) ([]ScalingIntent, error) {
	if authority == nil || ctx == nil {
		return nil, ErrInvalidScalingMetadata
	}
	return readConsistentScalingDirectory(ctx, authority, scalingHistoryKey,
		scalingHistoryDocumentID[:], maxScalingTerminalHistoryBytes, maxScalingTerminalHistory,
		true, authority.readScalingIntentDirectoryEntry, nil)
}

func (authority *ReplicatedCatalogAuthority) ReadEnrollmentIntent(ctx context.Context, id [32]byte) (GroupEnrollmentIntent, error) {
	if authority == nil || ctx == nil || id == ([32]byte{}) {
		return GroupEnrollmentIntent{}, ErrInvalidScalingMetadata
	}
	key := enrollmentIntentKey(id)
	result, err := authority.readRaw(ctx, key, maxEnrollmentRecordBytes)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	if !result.Found {
		return GroupEnrollmentIntent{}, ErrEnrollmentIntentMissing
	}
	return openEnrollmentIntentRecord(result.Value, id)
}

func (authority *ReplicatedCatalogAuthority) ReadEnrollmentIntentAt(ctx context.Context, id [32]byte, revision uint64, digest replication.Digest) (GroupEnrollmentIntent, error) {
	if authority == nil || ctx == nil || id == ([32]byte{}) || revision == 0 || digest == (replication.Digest{}) {
		return GroupEnrollmentIntent{}, ErrScalingRevision
	}
	key := enrollmentIntentKey(id)
	raw, err := authority.readRaw(ctx, key, maxEnrollmentRecordBytes)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	if !raw.Found || scalingDigest(raw.Value) != digest {
		return GroupEnrollmentIntent{}, ErrScalingRevision
	}
	intent, err := openEnrollmentIntentRecord(raw.Value, id)
	if err != nil || intent.Revision != revision {
		return GroupEnrollmentIntent{}, errors.Join(err, ErrScalingRevision)
	}
	return intent, nil
}

func (authority *ReplicatedCatalogAuthority) readEnrollmentDirectoryEntry(ctx context.Context, id [32]byte, entry scalingIDDirectoryEntry) (GroupEnrollmentIntent, error) {
	key := enrollmentIntentKey(id)
	result, err := authority.readRaw(ctx, key, maxEnrollmentRecordBytes)
	if err != nil || !result.Found || scalingDigest(result.Value) != replication.Digest(entry.Digest) {
		return GroupEnrollmentIntent{}, errors.Join(err, ErrReplicatedCatalogConflict)
	}
	intent, err := openEnrollmentIntentRecord(result.Value, id)
	if err != nil || intent.Revision != entry.Revision {
		return GroupEnrollmentIntent{}, errors.Join(err, ErrReplicatedCatalogConflict)
	}
	return intent, nil
}

func (authority *ReplicatedCatalogAuthority) ListEnrollmentIntents(ctx context.Context, groupKey raftmember.GroupKey) ([]GroupEnrollmentIntent, error) {
	if authority == nil || ctx == nil || invalidGroupKey(groupKey) {
		return nil, ErrInvalidScalingMetadata
	}
	return readConsistentScalingDirectory(ctx, authority, enrollmentDirectoryKey,
		enrollmentDirectoryDocumentID[:], maxEnrollmentDirectoryBytes, MaxEnrollmentIntents,
		true, authority.readEnrollmentDirectoryEntry, func(intent GroupEnrollmentIntent) bool {
			return intent.Group == groupKey
		})
}

func (authority *ReplicatedCatalogAuthority) ScanNodeReferences(ctx context.Context, node rafttransport.NodeID, incarnation uint64) (NodeReferenceEvidence, error) {
	return authority.scanNodeReferences(ctx, node, incarnation, true)
}

// ScanDecommissionedNodeReferences returns a fresh catalog/reference cut for
// a terminal node. RetireNode already committed the gateway admission proof
// against the prior Draining record; requiring the retired process to answer
// again would compare that revision-2 acknowledgement with its revision-3
// successor and make an offline terminal node impossible to observe.
func (authority *ReplicatedCatalogAuthority) ScanDecommissionedNodeReferences(
	ctx context.Context, node rafttransport.NodeID, incarnation uint64,
) (NodeReferenceEvidence, error) {
	if authority == nil || ctx == nil || node == (rafttransport.NodeID{}) || incarnation == 0 {
		return NodeReferenceEvidence{}, ErrInvalidScalingMetadata
	}
	record, err := authority.ReadNode(ctx, node, incarnation)
	if err != nil {
		return NodeReferenceEvidence{}, err
	}
	if !record.HasRetirementProof() {
		return NodeReferenceEvidence{}, ErrScalingState
	}
	// The terminal record's durable witness is the authority for the retired
	// gateway process. The remaining fields are recomputed from a current
	// catalog cut below, so references published after retirement still block.
	return authority.scanNodeReferences(ctx, node, incarnation, false)
}

func (authority *ReplicatedCatalogAuthority) scanNodeReferences(
	ctx context.Context, node rafttransport.NodeID, incarnation uint64, includeGateway bool,
) (NodeReferenceEvidence, error) {
	if authority == nil || ctx == nil || node == (rafttransport.NodeID{}) || incarnation == 0 {
		return NodeReferenceEvidence{}, ErrInvalidScalingMetadata
	}
	directoryCut, err := authority.ReadNodeDirectoryCut(ctx)
	if err != nil {
		return NodeReferenceEvidence{}, err
	}
	nodes := directoryCut.Nodes
	var directoryRevision uint64
	for _, record := range nodes {
		if record.NodeID == node && record.Incarnation == incarnation {
			directoryRevision = record.Revision
			break
		}
	}
	if directoryRevision == 0 {
		return NodeReferenceEvidence{}, ErrScalingNodeMissing
	}
	if directoryCut.Revision == 0 {
		return NodeReferenceEvidence{}, ErrReplicatedCatalogConflict
	}
	snapshot, err := authority.Read(ctx)
	if err != nil {
		return NodeReferenceEvidence{}, err
	}
	headResult, err := authority.readRaw(ctx, replicatedCatalogHeadKey, maxReplicatedCatalogBytes)
	if err != nil || !headResult.Found {
		return NodeReferenceEvidence{}, errors.Join(err, ErrReplicatedCatalogConflict)
	}
	evidence := NodeReferenceEvidence{NodeID: node, Incarnation: incarnation,
		DirectoryRevision: directoryRevision, DirectoryCutRevision: directoryCut.Revision,
		DirectoryCutDigest: directoryCut.Digest, CatalogHeadDigest: scalingDigest(headResult.Value)}
	evidence.CatalogGeneration = snapshot.Generation()
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	for index := 0; index < snapshot.ReplicatedRouteCount(); index++ {
		route, ok := snapshot.ReplicatedRouteAt(index, replicas[:0])
		if !ok {
			return NodeReferenceEvidence{}, ErrReplicatedCatalogConflict
		}
		isCatalog := route.Distribution == ReplicatedCatalogDistribution
		for _, replica := range route.Replicas {
			if replica.Node != node || replica.NodeIncarnation != incarnation {
				continue
			}
			evidence.ServingReplicas++
			if isCatalog {
				evidence.CatalogVoterReferences++
				evidence.ControlVoterReferences++
			}
		}
		membership, membershipOK := snapshot.ResolveReplicatedMembershipRoute(route.Distribution, route.Shard, replicas[:0])
		if !membershipOK {
			return NodeReferenceEvidence{}, ErrReplicatedCatalogConflict
		}
		if membership.HasEnrolledTarget && membership.EnrolledTarget.Node == node &&
			membership.EnrolledTarget.NodeIncarnation == incarnation {
			evidence.EnrolledTargets++
		}
	}
	// A prepared artifact is conservatively counted as a learner/reference
	// until its enrollment row reaches Complete. This may delay retirement but
	// can never produce a false safe-to-stop result.
	intents, err := listAllEnrollmentIntents(ctx, authority)
	if err != nil {
		return NodeReferenceEvidence{}, err
	}
	hash := sha256.New()
	hash.Write(node[:])
	var scalar [8]byte
	putScalar := func(value uint64) {
		binary.LittleEndian.PutUint64(scalar[:], value)
		hash.Write(scalar[:])
	}
	putScalar(evidence.CatalogGeneration)
	putScalar(evidence.DirectoryRevision)
	putScalar(evidence.DirectoryCutRevision)
	hash.Write(evidence.DirectoryCutDigest[:])
	hash.Write(evidence.CatalogHeadDigest[:])
	for _, intent := range intents {
		if intent.State >= EnrollmentReserved && intent.State < EnrollmentComplete {
			if intent.Target.Node == node && intent.Target.NodeIncarnation == incarnation {
				evidence.LearnerReplicas++
			}
			if intent.Source.Node == node && intent.Source.NodeIncarnation == incarnation {
				evidence.OutstandingMoves++
			}
		}
		if intent.State < EnrollmentComplete {
			hash.Write(intent.IntentID[:])
			intentDigest := intent.Digest()
			hash.Write(intentDigest[:])
		}
	}
	scalingIntents, err := authority.ListScalingIntents(ctx)
	if err != nil {
		return NodeReferenceEvidence{}, err
	}
	for _, intent := range scalingIntents {
		if intent.Request.Drain.NodeID == node && intent.Request.Drain.Incarnation == incarnation && intent.State < ScalingComplete {
			evidence.OutstandingMoves += uint32(len(intent.OutstandingMoves))
		}
		if intent.State < ScalingComplete {
			hash.Write(intent.ID[:])
		}
	}
	operationIDs, err := authority.ReadOperationIDs(ctx)
	if err != nil {
		return NodeReferenceEvidence{}, err
	}
	for _, operationID := range operationIDs {
		operation, readErr := authority.ReadOperation(ctx, operationID)
		if readErr != nil {
			return NodeReferenceEvidence{}, readErr
		}
		if operation.Kind == ReplicatedOperationMove && operation.State < ReplicatedOperationComplete {
			evidence.OutstandingMoves++
			hash.Write(operationID[:])
		}
	}
	for _, directory := range []struct {
		key []byte
		set func(replication.Digest)
	}{
		{key: enrollmentDirectoryKey, set: func(digest replication.Digest) { evidence.EnrollmentDirectoryDigest = digest }},
		{key: scalingIntentDirectoryKey, set: func(digest replication.Digest) { evidence.ScalingDirectoryDigest = digest }},
		{key: replicatedOperationDirectoryKey[:], set: func(digest replication.Digest) { evidence.OperationDirectoryDigest = digest }},
	} {
		result, readErr := authority.readRaw(ctx, directory.key, maxEnrollmentDirectoryBytes)
		if readErr != nil {
			return NodeReferenceEvidence{}, readErr
		}
		if result.Found {
			directory.set(scalingDigest(result.Value))
		}
	}
	hash.Write(evidence.ScalingDirectoryDigest[:])
	hash.Write(evidence.EnrollmentDirectoryDigest[:])
	hash.Write(evidence.OperationDirectoryDigest[:])
	for _, record := range nodes {
		if includeGateway && record.NodeID == node && record.Incarnation == incarnation && record.Roles&NodeRoleGateway != 0 {
			if authority.gatewayParticipants == nil {
				// A role bit is a capability only. Without an authenticated live
				// participant cut, conservatively keep the node referenced.
				evidence.GatewayParticipantRefs++
			} else {
				participant, scanErr := authority.gatewayParticipants.ScanGatewayParticipant(ctx, record)
				if scanErr != nil {
					return NodeReferenceEvidence{}, scanErr
				}
				if !participant.ValidFor(record) {
					return NodeReferenceEvidence{}, ErrReplicatedCatalogConflict
				}
				evidence.GatewayDirectoryRevision = participant.DirectoryRevision
				evidence.GatewayDirectoryDigest = participant.Digest
				if participant.Active {
					evidence.GatewayParticipantRefs++
				}
				hash.Write(participant.ServiceKeyDigest[:])
				var participantNodeRevision [8]byte
				binary.LittleEndian.PutUint64(participantNodeRevision[:], participant.NodeRevision)
				hash.Write(participantNodeRevision[:])
				binary.LittleEndian.PutUint64(participantNodeRevision[:], participant.CatalogGeneration)
				hash.Write(participantNodeRevision[:])
				hash.Write(participant.GatewayNodeID[:])
				var gatewayIncarnation [8]byte
				binary.LittleEndian.PutUint64(gatewayIncarnation[:], participant.GatewayIncarnation)
				hash.Write(gatewayIncarnation[:])
				hash.Write(participant.GatewayServiceKeyDigest[:])
				hash.Write(participant.ServiceID[:])
				hash.Write(participant.SessionID[:])
				hash.Write(participant.ParticipantDigest[:])
				var participantRevision [8]byte
				binary.LittleEndian.PutUint64(participantRevision[:], participant.SessionRevision)
				hash.Write(participantRevision[:])
				hash.Write(participant.Digest[:])
			}
		}
	}
	putScalar(evidence.GatewayDirectoryRevision)
	hash.Write(evidence.GatewayDirectoryDigest[:])
	// A nonzero digest binds the returned summary to the complete set of rows
	// that was read. It is a witness only; callers must still CAS the node and
	// re-run this scan before a terminal transition.
	for _, record := range nodes {
		if record.NodeID == node && record.Incarnation == incarnation {
			raw, marshalErr := vibejson.Marshal(&record)
			if marshalErr != nil {
				return NodeReferenceEvidence{}, marshalErr
			}
			recordDigest := scalingDigest(raw)
			hash.Write(recordDigest[:])
		}
	}
	evidence.Digest = replication.Digest(sha256.Sum256(hash.Sum(nil)))
	return evidence, nil
}

func listAllEnrollmentIntents(ctx context.Context, authority *ReplicatedCatalogAuthority) ([]GroupEnrollmentIntent, error) {
	return readConsistentScalingDirectory(ctx, authority, enrollmentDirectoryKey,
		enrollmentDirectoryDocumentID[:], maxEnrollmentDirectoryBytes, MaxEnrollmentIntents,
		false, authority.readEnrollmentDirectoryEntry, nil)
}

func sameNodeReferenceEvidence(left, right NodeReferenceEvidence) bool {
	return left.NodeID == right.NodeID && left.Incarnation == right.Incarnation &&
		left.CatalogGeneration == right.CatalogGeneration &&
		left.DirectoryRevision == right.DirectoryRevision &&
		left.DirectoryCutRevision == right.DirectoryCutRevision &&
		left.DirectoryCutDigest == right.DirectoryCutDigest &&
		left.CatalogHeadDigest == right.CatalogHeadDigest &&
		left.ScalingDirectoryDigest == right.ScalingDirectoryDigest &&
		left.EnrollmentDirectoryDigest == right.EnrollmentDirectoryDigest &&
		left.OperationDirectoryDigest == right.OperationDirectoryDigest &&
		left.GatewayDirectoryRevision == right.GatewayDirectoryRevision &&
		left.GatewayDirectoryDigest == right.GatewayDirectoryDigest &&
		left.ServingReplicas == right.ServingReplicas && left.LearnerReplicas == right.LearnerReplicas &&
		left.EnrolledTargets == right.EnrolledTargets && left.OutstandingMoves == right.OutstandingMoves &&
		left.CatalogVoterReferences == right.CatalogVoterReferences &&
		left.ControlVoterReferences == right.ControlVoterReferences &&
		left.GatewayParticipantRefs == right.GatewayParticipantRefs &&
		left.RetirementDrainGeneration == right.RetirementDrainGeneration && left.Digest == right.Digest
}
