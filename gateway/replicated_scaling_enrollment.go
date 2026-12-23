package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	vibejson "github.com/thesyncim/vibejson"
)

func (authority *ReplicatedCatalogAuthority) PutEnrollmentIntent(ctx context.Context, intent GroupEnrollmentIntent, expectedRevision uint64) error {
	return authority.putEnrollmentIntent(ctx, intent, expectedRevision, false)
}

func (authority *ReplicatedCatalogAuthority) putEnrollmentIntent(ctx context.Context, intent GroupEnrollmentIntent, expectedRevision uint64, allowReceipt bool) error {
	return authority.putEnrollmentIntentWithMove(ctx, intent, expectedRevision, allowReceipt, nil, nil)
}

func (authority *ReplicatedCatalogAuthority) putEnrollmentIntentWithMove(ctx context.Context, intent GroupEnrollmentIntent,
	expectedRevision uint64, allowReceipt bool, move *ReplicatedOperationRecord, expectedOperations [][32]byte,
) error {
	if authority == nil || authority.session == nil || ctx == nil || !intent.Valid() {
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
	key := enrollmentIntentKey(intent.IntentID)
	current, err := authority.readRaw(ctx, key, maxEnrollmentRecordBytes)
	if err != nil {
		return err
	}
	var prior GroupEnrollmentIntent
	if current.Found {
		prior, err = openEnrollmentIntentRecord(current.Value, intent.IntentID)
		if err != nil {
			return err
		}
		if move != nil && prior.Revision >= intent.Revision &&
			(prior.State == EnrollmentMoving || prior.State == EnrollmentComplete) &&
			prior.MoveOperationID == move.ID && prior.Digest() == intent.Digest() &&
			prior.Proof != nil && intent.Proof != nil && *prior.Proof == *intent.Proof &&
			prior.Receipt != nil && intent.Receipt != nil && *prior.Receipt == *intent.Receipt {
			return authority.validateAdmittedEnrollmentMove(ctx, *move)
		}
		if revisionRetryMatches(expectedRevision, intent.Revision) {
			// A create retry may carry the caller's pre-admission zero head
			// witness.  The first attempt normalized that field from the
			// authoritative catalog row before committing the reservation.  Treat
			// only this exact immutable retry as idempotent; a nonzero mismatch
			// remains an identity error below.
			retryIntent := intent
			if retryIntent.ExpectedCatalogHeadDigest == (replication.Digest{}) {
				retryIntent.ExpectedCatalogHeadDigest = prior.ExpectedCatalogHeadDigest
			}
			if bytes.Equal(current.Value, mustAppendEnrollmentIntent(retryIntent)) {
				return nil
			}
		}
		if prior.ExpectedCatalogHeadDigest != intent.ExpectedCatalogHeadDigest {
			return ErrScalingIdentity
		}
		if expectedRevision != prior.Revision || intent.Revision != prior.Revision+1 {
			return ErrScalingRevision
		}
		if prior.State >= EnrollmentComplete {
			return ErrScalingState
		}
		if prior.State == EnrollmentCancelled {
			return ErrScalingState
		}
		if intent.State != prior.State && !prior.State.Allows(intent.State) {
			return ErrScalingState
		}
		if prior.State == EnrollmentReserved && prior.PreparationClaim != ([32]byte{}) {
			if intent.State == EnrollmentCancelled {
				// The generic writer must enforce the same cancellation fence as
				// CancelEnrollmentIntent: a claimed reservation may already have
				// created a physical artifact whose proof has not been recorded.
				return ErrScalingState
			}
			if intent.State == EnrollmentReserved && intent.PreparationClaim != prior.PreparationClaim {
				return ErrScalingIdentity
			}
			if intent.State == EnrollmentPrepared && intent.PreparationClaim != ([32]byte{}) {
				return ErrScalingState
			}
		} else if prior.State == EnrollmentReserved && intent.State == EnrollmentPrepared {
			// Prepared may only be published after a durable claim.  This closes
			// the cancellation window between an external Prepare side effect and
			// its metadata CAS. The claim is consumed by this edge; later states
			// use the persisted proof and certified receipt as their authority.
			return ErrScalingState
		}
		if prior.State == EnrollmentPrepared && intent.State == EnrollmentEnrolled && !allowReceipt {
			return ErrScalingState
		}
		if prior.Digest() != intent.Digest() {
			return ErrScalingIdentity
		}
		if prior.Proof != nil && intent.Proof != nil && *prior.Proof != *intent.Proof {
			return ErrScalingIdentity
		}
		if prior.Receipt != nil && intent.Receipt != nil && *prior.Receipt != *intent.Receipt {
			return ErrScalingIdentity
		}
		if prior.Receipt != nil && intent.Receipt == nil {
			return ErrScalingIdentity
		}
		if prior.MoveOperationID != ([32]byte{}) && prior.MoveOperationID != intent.MoveOperationID {
			return ErrScalingIdentity
		}
	} else if expectedRevision != 0 || intent.Revision != 1 || intent.State != EnrollmentReserved ||
		intent.PreparationClaim != ([32]byte{}) {
		return ErrScalingRevision
	}
	var moveMutations []NativeMutation
	if move != nil {
		if !current.Found || prior.State != EnrollmentEnrolled {
			return ErrScalingState
		}
		cut, cutErr := authority.readCatalogCut(ctx)
		if cutErr != nil || !enrollmentReceiptMatchesCatalog(prior, cut) || cut.snapshot.Generation() != move.CatalogGeneration {
			return errors.Join(cutErr, ErrReplicatedCatalogConflict)
		}
		moveMutations, err = authority.prepareOperationAdmission(ctx, []ReplicatedOperationRecord{*move}, expectedOperations, true)
		if err != nil {
			return err
		}
		moveMutations = append(moveMutations,
			NativeMutation{Kind: replication.MutationPutDigestEqual, Key: replicatedCatalogHeadKey,
				Value: cut.head, ExpectedValueLength: uint64(len(cut.head)), ExpectedValueDigest: scalingDigest(cut.head)},
			NativeMutation{Kind: replication.MutationPutDigestEqual, Key: replicatedCatalogHeadWitnessKey,
				Value: cut.witness, ExpectedValueLength: uint64(len(cut.witness)), ExpectedValueDigest: scalingDigest(cut.witness)},
		)
	}
	parentMutations, err := authority.enrollmentParentMutations(ctx, intent, prior, current.Found)
	if err != nil {
		return err
	}
	var enrollmentBaseHead, enrollmentBaseWitness ReplicatedPointResult
	if !current.Found {
		headResult, headErr := authority.readRaw(ctx, replicatedCatalogHeadKey, maxReplicatedCatalogBytes)
		if headErr != nil || !headResult.Found {
			return errors.Join(headErr, ErrReplicatedCatalogConflict)
		}
		enrollmentBaseHead = headResult
		witnessResult, witnessErr := authority.readRaw(ctx, replicatedCatalogHeadWitnessKey, maxReplicatedCatalogBytes)
		if witnessErr != nil || !witnessResult.Found {
			return errors.Join(witnessErr, ErrReplicatedCatalogConflict)
		}
		enrollmentBaseWitness = witnessResult
		headDigest := scalingDigest(headResult.Value)
		if intent.ExpectedCatalogHeadDigest == (replication.Digest{}) {
			intent.ExpectedCatalogHeadDigest = headDigest
		} else if headDigest != intent.ExpectedCatalogHeadDigest {
			return ErrReplicatedCatalogConflict
		}
		headPayload, headErr := openTypedControlPlaneDocument(headResult.Value, replicatedCatalogHeadDocumentID[:], maxReplicatedCatalogBytes)
		if headErr != nil {
			return headErr
		}
		headSnapshot, headErr := OpenSnapshotDocument(headPayload)
		if headErr != nil || headSnapshot.Generation() != intent.CatalogGeneration ||
			validateReplicatedCatalogHeadWitness(witnessResult.Value, headSnapshot.Generation(), headResult.Value) != nil {
			return errors.Join(headErr, ErrReplicatedCatalogConflict)
		}
	}
	// Reservation must observe an exact Active target revision. The active
	// enrollment directory is also the durable per-distribution transition
	// owner: a sibling group queues until the current owner reaches Complete.
	// Once a reservation has reached Prepared/Enrolled, the target may legitimately
	// enter Draining while the existing saga finishes; it is still fenced by a
	// compare-put of the observed target row below and can never be reused for
	// a new group transition.
	targetKey := scalingNodeKey(intent.Target.Node, intent.Target.NodeIncarnation)
	targetResult, err := authority.readRaw(ctx, targetKey, maxScalingNodeRecordBytes)
	if err != nil || !targetResult.Found {
		return errors.Join(err, ErrScalingIdentity)
	}
	target, err := openScalingNodeRecord(targetResult.Value, intent.Target.Node, intent.Target.NodeIncarnation)
	if err != nil {
		return errors.Join(err, ErrScalingIdentity)
	}
	if !current.Found {
		if target.Lifecycle != NodeActive || !target.PlacementEligible() || target.Revision != intent.TargetNodeRevision {
			return ErrScalingIdentity
		}
	} else if target.Lifecycle != NodeActive && target.Lifecycle != NodeDraining {
		return ErrScalingIdentity
	}
	directoryResult, err := authority.readRaw(ctx, enrollmentDirectoryKey, maxEnrollmentDirectoryBytes)
	if err != nil {
		return err
	}
	var entries []scalingIDDirectoryEntry
	if directoryResult.Found {
		entries, err = openScalingIDDirectory(directoryResult.Value, enrollmentDirectoryDocumentID[:], maxEnrollmentDirectoryBytes, MaxEnrollmentIntents)
		if err != nil {
			return err
		}
	}
	if !current.Found {
		for _, entry := range entries {
			var id [32]byte
			copy(id[:], entry.ID)
			existing, readErr := authority.readEnrollmentDirectoryEntry(ctx, id, entry)
			if readErr != nil {
				return readErr
			}
			if existing.Distribution == intent.Distribution && existing.State < EnrollmentComplete &&
				existing.State != EnrollmentCancelled {
				return ErrScalingState
			}
		}
	}
	recordBytes, err := appendEnrollmentIntentRecord(nil, intent)
	if err != nil {
		return err
	}
	recordDigest := scalingDigest(recordBytes)
	var historyMutations []NativeMutation
	if intent.State >= EnrollmentComplete {
		removeScalingDirectoryEntry(&entries, intent.IntentID)
		historyMutations, err = authority.enrollmentHistoryMutations(ctx, intent, recordDigest,
			authority.session.bundle.maxMutations-3-len(parentMutations))
		if err != nil {
			return err
		}
	} else {
		insertScalingDirectoryEntry(&entries, intent.IntentID, intent.Revision, recordDigest)
	}
	directoryBytes, err := appendScalingIDDirectory(nil, enrollmentDirectoryDocumentID[:], entries, maxEnrollmentDirectoryBytes)
	if err != nil {
		return err
	}
	targetMutation := NativeMutation{Kind: replication.MutationPutDigestEqual, Key: targetKey,
		Value: targetResult.Value, ExpectedValueLength: uint64(len(targetResult.Value)),
		ExpectedValueDigest: scalingDigest(targetResult.Value)}
	mutations := make([]NativeMutation, 0, 5)
	if !current.Found {
		// The immutable base catalog provenance is admitted only together with
		// the exact head and witness observed above.  A concurrent publication
		// therefore cannot leave a Reserved intent claiming a stale descriptor
		// cut or a head/witness pair from different catalog generations.
		mutations = append(mutations, NativeMutation{Kind: replication.MutationPutDigestEqual,
			Key: replicatedCatalogHeadKey, Value: enrollmentBaseHead.Value,
			ExpectedValueLength: uint64(len(enrollmentBaseHead.Value)),
			ExpectedValueDigest: scalingDigest(enrollmentBaseHead.Value)}, NativeMutation{
			Kind: replication.MutationPutDigestEqual, Key: replicatedCatalogHeadWitnessKey,
			Value: enrollmentBaseWitness.Value, ExpectedValueLength: uint64(len(enrollmentBaseWitness.Value)),
			ExpectedValueDigest: scalingDigest(enrollmentBaseWitness.Value)})
	}
	mutations = append(mutations,
		targetMutation,
		scalingRecordMutation(current, key, recordBytes),
		scalingDirectoryMutation(directoryResult, enrollmentDirectoryKey, directoryBytes),
	)
	mutations = append(mutations, parentMutations...)
	mutations = append(mutations, historyMutations...)
	mutations = append(mutations, moveMutations...)
	result, err := authority.session.MutateBatch(ctx, mutations)
	return scalingMutationError(result, err, authority.session)
}

// enrollmentParentMutations keeps operator progress at the same durable
// boundary as child work. Terminal-history eviction cannot erase completed
// progress, and a stale controller cannot admit work after cancellation.
func (authority *ReplicatedCatalogAuthority) enrollmentParentMutations(ctx context.Context, intent, prior GroupEnrollmentIntent, exists bool) ([]NativeMutation, error) {
	if intent.ParentScalingIntentID == ([32]byte{}) {
		return nil, nil
	}
	key := scalingIntentKey(intent.ParentScalingIntentID)
	row, err := authority.readRaw(ctx, key, maxScalingIntentRecordBytes)
	if err != nil || !row.Found {
		return nil, errors.Join(err, ErrScalingIntentMissing)
	}
	parent, err := openScalingIntentRecord(row.Value, intent.ParentScalingIntentID)
	if err != nil {
		return nil, err
	}
	if parent.State != ScalingRunning {
		return nil, ErrScalingState
	}
	next := parent
	changed := false
	if !exists {
		if next.PlannedReplicas >= MaxScalingMovesPerIntent || next.PlannedReplicas >= uint32(next.Request.MaxMoves) ||
			intent.ReservedMigrationBytes > ^uint64(0)-next.AdmittedMigrationBytes {
			return nil, ErrScalingMetadataBound
		}
		if next.Request.MaxMigrationBytes != 0 &&
			(next.AdmittedMigrationBytes > next.Request.MaxMigrationBytes ||
				intent.ReservedMigrationBytes > next.Request.MaxMigrationBytes-next.AdmittedMigrationBytes) {
			return nil, ErrScalingMetadataBound
		}
		next.PlannedReplicas++
		next.AdmittedMigrationBytes += intent.ReservedMigrationBytes
		changed = true
	} else if intent.State != prior.State {
		switch intent.State {
		case EnrollmentMoving:
			if slices.Contains(next.OutstandingMoves, intent.MoveOperationID) {
				return nil, ErrScalingIdentity
			}
			next.OutstandingMoves = append(slices.Clone(next.OutstandingMoves), intent.MoveOperationID)
			slices.SortFunc(next.OutstandingMoves, func(left, right [32]byte) int { return bytes.Compare(left[:], right[:]) })
			changed = true
		case EnrollmentComplete:
			if next.CompletedReplicas >= next.PlannedReplicas {
				return nil, ErrScalingState
			}
			next.CompletedReplicas++
			if intent.Distribution == ReplicatedCatalogDistribution || intent.Distribution == "request-ledger" {
				next.CompletedInternalReplicas++
			}
			next.OutstandingMoves = slices.DeleteFunc(slices.Clone(next.OutstandingMoves), func(id [32]byte) bool { return id == intent.MoveOperationID })
			changed = true
		case EnrollmentCancelled:
			if next.PlannedReplicas <= next.CompletedReplicas || next.AdmittedMigrationBytes < intent.ReservedMigrationBytes {
				return nil, ErrScalingState
			}
			next.PlannedReplicas--
			next.AdmittedMigrationBytes -= intent.ReservedMigrationBytes
			changed = true
		}
	}
	if !changed {
		return []NativeMutation{scalingDirectoryMutation(row, key, row.Value)}, nil
	}
	if next.Revision == ^uint64(0) {
		return nil, ErrScalingMetadataBound
	}
	next.Revision++
	next.DirectoryRevision = next.Revision
	raw, err := appendScalingIntentRecord(nil, next)
	if err != nil {
		return nil, err
	}
	directory, err := authority.readRaw(ctx, scalingIntentDirectoryKey, maxScalingIntentDirectoryBytes)
	if err != nil || !directory.Found {
		return nil, errors.Join(err, ErrScalingRevision)
	}
	entries, err := openScalingIDDirectory(directory.Value, scalingIntentDirectoryDocumentID[:], maxScalingIntentDirectoryBytes, MaxScalingIntents)
	if err != nil {
		return nil, err
	}
	entry, found := findScalingDirectoryEntry(entries, parent.ID)
	if !found || entry.Revision != parent.Revision || replication.Digest(entry.Digest) != scalingDigest(row.Value) {
		return nil, ErrScalingRevision
	}
	insertScalingDirectoryEntry(&entries, parent.ID, next.Revision, scalingDigest(raw))
	directoryBytes, err := appendScalingIDDirectory(nil, scalingIntentDirectoryDocumentID[:], entries, maxScalingIntentDirectoryBytes)
	if err != nil {
		return nil, err
	}
	return []NativeMutation{
		scalingRecordMutation(row, key, raw),
		scalingDirectoryMutation(directory, scalingIntentDirectoryKey, directoryBytes),
	}, nil
}

func (authority *ReplicatedCatalogAuthority) SubmitEnrollmentIntent(ctx context.Context, intent GroupEnrollmentIntent) error {
	return authority.PutEnrollmentIntent(ctx, intent, 0)
}

// ClaimEnrollmentPreparation durably reserves the right to perform the first
// node-control side effect.  The claim is a same-state revision so a second
// authority either observes the exact owner or loses the CAS before it can
// call PrepareReplica.
func (authority *ReplicatedCatalogAuthority) ClaimEnrollmentPreparation(ctx context.Context, id [32]byte, expectedRevision uint64) (GroupEnrollmentIntent, error) {
	if authority == nil || ctx == nil || id == ([32]byte{}) {
		return GroupEnrollmentIntent{}, ErrInvalidScalingMetadata
	}
	current, err := authority.ReadEnrollmentIntent(ctx, id)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	if current.State != EnrollmentReserved {
		return current, ErrScalingState
	}
	claim := EnrollmentPreparationClaim(current)
	if current.PreparationClaim == claim {
		if expectedRevision == 0 || expectedRevision == current.Revision ||
			expectedRevision != ^uint64(0) && expectedRevision+1 == current.Revision {
			return current, nil
		}
		return current, ErrScalingRevision
	}
	if expectedRevision == 0 {
		expectedRevision = current.Revision
	}
	if expectedRevision != current.Revision {
		return current, ErrScalingRevision
	}
	if current.PreparationClaim != ([32]byte{}) {
		return current, ErrScalingState
	}
	next := current
	next.PreparationClaim = claim
	next.Revision++
	if err = authority.PutEnrollmentIntent(ctx, next, current.Revision); err != nil {
		return current, err
	}
	return next, nil
}

// EnrollmentTransitionID derives the stable membership-transition identity
// for one immutable enrollment tuple.  The first sixteen bytes are consumed
// by the existing membership-grant grammar; the full tuple remains bound by
// GroupEnrollmentIntent.Digest and the receipt below.
func EnrollmentTransitionID(intent GroupEnrollmentIntent) [16]byte {
	digest := EnrollmentTransitionDigest(intent)
	var transition [16]byte
	copy(transition[:], digest[:16])
	return transition
}

// EnrollmentTransitionDigest is retained in the receipt so later membership
// grants can prove they belong to the same transition owner, not just the same
// target member.
func EnrollmentTransitionDigest(intent GroupEnrollmentIntent) [32]byte {
	if intent.IntentID == ([32]byte{}) {
		return [32]byte{}
	}
	raw := append([]byte("vibedb/enrollment-transition/1\x00"), intent.IntentID[:]...)
	digest := intent.Digest()
	raw = append(raw, digest[:]...)
	return sha256.Sum256(raw)
}

// EnrollmentGrantDigest is the canonical digest retained in a certified
// enrollment receipt.  It lets the later learner/membership step prove that
// it is using the grant planned by the same G+1 catalog publication.
func EnrollmentGrantDigest(grant membershipgrant.Grant) replication.Digest {
	if !grant.Valid() {
		return replication.Digest{}
	}
	raw, err := vibejson.Marshal(&grant)
	if err != nil {
		return replication.Digest{}
	}
	return sha256.Sum256(raw)
}

func enrollmentReplicaMatchesCatalog(identity ReplicaIdentity, replica ReplicatedReplicaDescriptor) bool {
	return identity.Member == replica.Member && identity.Node == replica.Node &&
		identity.NodeIncarnation == replica.NodeIncarnation && identity.StoreID == replica.StoreID &&
		identity.Endpoint == replica.Endpoint && identity.NativeEndpoint == replica.NativeEndpoint &&
		identity.ControlEndpoint == replica.ControlEndpoint
}

// enrollmentCatalogWithTarget constructs the only catalog cut admitted by
// PublishEnrollmentReceipt: it preserves every immutable field and adds the
// exact target outside the serving RF3.  Rebuilding through the persisted
// catalog image retains tables, schemas, request-ledger topology, and lineage
// metadata instead of silently dropping unrelated control-plane state.
func enrollmentCatalogWithTarget(current *Snapshot, intent GroupEnrollmentIntent, node NodeRecord) (*Snapshot, int, error) {
	if current == nil || !intent.Valid() || current.Generation() == ^uint64(0) {
		return nil, -1, ErrReplicatedCatalogConflict
	}
	descriptors := current.ReplicatedShardDescriptors()
	matched := -1
	for index := range descriptors {
		descriptor := descriptors[index]
		if descriptor.Group != intent.Group || descriptor.Distribution != intent.Distribution || descriptor.Shard != intent.Shard {
			continue
		}
		if matched >= 0 || descriptor.AllocationGeneration != intent.AllocationGeneration ||
			descriptor.Command != intent.ExpectedCommand || descriptor.EnrolledTarget != nil ||
			replicatedCatalogInitialRosterDigest(current, index) != intent.ExpectedRosterDigest ||
			replicatedCatalogInitialDescriptorDigest(current, index) != intent.ExpectedDescriptorDigest {
			return nil, -1, ErrReplicatedCatalogConflict
		}
		if int(intent.ReplicaOrdinal) >= len(descriptor.Replicas) ||
			!enrollmentReplicaMatchesCatalog(intent.Source, descriptor.Replicas[int(intent.ReplicaOrdinal)]) {
			return nil, -1, ErrReplicatedCatalogConflict
		}
		for _, replica := range descriptor.Replicas {
			if replica.Member == intent.Target.Member || replica.Node == intent.Target.Node ||
				replica.StoreID == intent.Target.StoreID {
				return nil, -1, ErrReplicatedCatalogConflict
			}
		}
		matched = index
	}
	if matched < 0 {
		return nil, -1, ErrReplicatedCatalogConflict
	}
	nextDescriptors := make([]ReplicatedShardDescriptor, len(current.ReplicatedShardDescriptors()))
	copy(nextDescriptors, current.ReplicatedShardDescriptors())
	target := ReplicatedReplicaDescriptor{Member: intent.Target.Member, Node: intent.Target.Node,
		StoreID: intent.Target.StoreID, NodeIncarnation: intent.Target.NodeIncarnation,
		Endpoint: intent.Target.Endpoint, NativeEndpoint: intent.Target.NativeEndpoint,
		ControlEndpoint: intent.Target.ControlEndpoint}
	nextDescriptors[matched].EnrolledTarget = &target
	if node.NodeID != intent.Target.Node || node.Incarnation != intent.Target.NodeIncarnation ||
		node.DataEndpoint != intent.Target.Endpoint || node.NativeEndpoint != intent.Target.NativeEndpoint ||
		node.ControlEndpoint != intent.Target.ControlEndpoint {
		return nil, -1, ErrScalingIdentity
	}
	endpoints := cloneEndpoints(current.endpoints)
	for _, binding := range []struct {
		id      distribution.EndpointID
		address string
	}{
		{node.DataEndpoint, node.DataAddress}, {node.NativeEndpoint, node.NativeAddress}, {node.ControlEndpoint, node.ControlAddress},
	} {
		if prior, exists := endpoints[binding.id]; exists && prior != binding.address {
			return nil, -1, ErrReplicatedCatalogConflict
		}
		endpoints[binding.id] = binding.address
	}
	next, err := NewSnapshotWithReplicatedTableMetadata(
		current.config, endpoints, current.Generation()+1,
		current.indexDescriptors(), current.statistics.Descriptors(), nextDescriptors,
		current.replicatedTableProfiles(), current.ReplicatedTableDeclarations(),
	)
	if err != nil {
		return nil, -1, err
	}
	if topology, ok := current.DurableRequestLedgerTopology(); ok {
		topology.Generation = next.Generation()
		if err = next.attachDurableRequestLedgerTopology(*topology); err != nil {
			return nil, -1, err
		}
	} else if err = next.attachDurableRequestLedgerRangesFromDescriptors(nextDescriptors); err != nil {
		return nil, -1, err
	}
	certified, err := advanceCatalogState(current, next)
	if err != nil {
		return nil, -1, err
	}
	return certified, matched, nil
}

func enrollmentReceiptMatchesCatalog(intent GroupEnrollmentIntent, cut replicatedCatalogCut) bool {
	if !intent.Valid() || intent.Receipt == nil || !intent.Receipt.Valid() {
		return false
	}
	receipt := *intent.Receipt
	if receipt.IntentID != intent.IntentID || receipt.IntentDigest != intent.Digest() ||
		receipt.Target != intent.Target || cut.snapshot == nil ||
		cut.snapshot.Generation() < receipt.EnrolledCatalogGeneration {
		return false
	}
	descriptors := cut.snapshot.ReplicatedShardDescriptors()
	for index := range descriptors {
		descriptor := descriptors[index]
		if descriptor.Group != intent.Group || descriptor.Distribution != intent.Distribution || descriptor.Shard != intent.Shard ||
			descriptor.EnrolledTarget == nil || !enrollmentReplicaMatchesCatalog(intent.Target, *descriptor.EnrolledTarget) {
			continue
		}
		return replicatedCatalogInitialDescriptorDigest(cut.snapshot, index) == receipt.EnrolledDescriptorDigest
	}
	return false
}

// PublishEnrollmentReceipt is the sole authority crossing Prepared ->
// Enrolled.  It atomically publishes the non-serving enrolled-target catalog
// cut, its head witness, the exact target-row fence, and the durable receipt
// row.  A generic PutEnrollmentIntent cannot manufacture this transition.
func (authority *ReplicatedCatalogAuthority) PublishEnrollmentReceipt(ctx context.Context, intent GroupEnrollmentIntent) (GroupEnrollmentIntent, error) {
	if authority == nil || authority.session == nil || ctx == nil || !intent.Valid() ||
		intent.State != EnrollmentPrepared || intent.Proof == nil || authority.session.bundle.maxMutations < 7 {
		return GroupEnrollmentIntent{}, ErrInvalidScalingMetadata
	}
	ctx, err := authority.authorizedContext(ctx)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	authority.mu.Lock()
	defer authority.mu.Unlock()
	if err = authority.requireRouteSeedServingLocked(); err != nil {
		return GroupEnrollmentIntent{}, err
	}
	if authority.session.Status().Pending {
		return GroupEnrollmentIntent{}, ErrReplicatedCatalogPending
	}
	rowKey := enrollmentIntentKey(intent.IntentID)
	rowResult, err := authority.readRaw(ctx, rowKey, maxEnrollmentRecordBytes)
	if err != nil || !rowResult.Found {
		return GroupEnrollmentIntent{}, errors.Join(err, ErrEnrollmentIntentMissing)
	}
	currentIntent, err := openEnrollmentIntentRecord(rowResult.Value, intent.IntentID)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	if currentIntent.State == EnrollmentEnrolled {
		cut, cutErr := authority.readCatalogCut(ctx)
		if cutErr != nil || !enrollmentReceiptMatchesCatalog(currentIntent, cut) {
			return GroupEnrollmentIntent{}, errors.Join(cutErr, ErrReplicatedCatalogConflict)
		}
		return currentIntent, nil
	}
	if currentIntent.State != EnrollmentPrepared || currentIntent.Digest() != intent.Digest() ||
		currentIntent.Revision != intent.Revision || currentIntent.Proof == nil || *currentIntent.Proof != *intent.Proof {
		return GroupEnrollmentIntent{}, ErrScalingRevision
	}
	cut, err := authority.readCatalogCut(ctx)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	if cut.snapshot == nil || cut.snapshot.Generation() < intent.CatalogGeneration ||
		intent.ExpectedCatalogHeadDigest == (replication.Digest{}) {
		return GroupEnrollmentIntent{}, ErrReplicatedCatalogConflict
	}
	targetKey := scalingNodeKey(intent.Target.Node, intent.Target.NodeIncarnation)
	targetResult, err := authority.readRaw(ctx, targetKey, maxScalingNodeRecordBytes)
	if err != nil || !targetResult.Found {
		return GroupEnrollmentIntent{}, errors.Join(err, ErrScalingIdentity)
	}
	target, err := openScalingNodeRecord(targetResult.Value, intent.Target.Node, intent.Target.NodeIncarnation)
	if err != nil || (target.Lifecycle != NodeActive && target.Lifecycle != NodeDraining) {
		return GroupEnrollmentIntent{}, errors.Join(err, ErrScalingIdentity)
	}
	certified, shardIndex, err := enrollmentCatalogWithTarget(cut.snapshot, intent, target)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	nextHead, err := appendReplicatedCatalogDocument(nil, certified, maxReplicatedCatalogBytes)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	nextWitness, err := appendReplicatedCatalogHeadWitness(nil, certified.Generation(), nextHead)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	nextDescriptorDigest := replication.Digest(replicatedCatalogInitialDescriptorDigest(certified, shardIndex))
	if nextDescriptorDigest == (replication.Digest{}) {
		return GroupEnrollmentIntent{}, ErrReplicatedCatalogConflict
	}
	grant, err := BuildReplicaReplacementMembershipGrant(certified, intent.Group,
		EnrollmentTransitionID(intent), intent.CatalogGeneration, intent.Source.Member, intent.Target.Member)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	receipt := CertifiedEnrollmentReceipt{
		IntentID: intent.IntentID, IntentDigest: intent.Digest(),
		BaseCatalogGeneration:            intent.CatalogGeneration,
		BaseCatalogHeadDigest:            intent.ExpectedCatalogHeadDigest,
		BaseDescriptorDigest:             intent.ExpectedDescriptorDigest,
		PublicationPredecessorGeneration: cut.snapshot.Generation(),
		PublicationPredecessorHeadDigest: replication.Digest(sha256.Sum256(cut.head)),
		EnrolledCatalogGeneration:        certified.Generation(),
		EnrolledCatalogHeadDigest:        replication.Digest(sha256.Sum256(nextHead)),
		EnrolledDescriptorDigest:         nextDescriptorDigest,
		Target:                           intent.Target, InitialReplicaSetVersion: intent.ExpectedCommand.ReplicaSetVersion,
		GrantDigest: EnrollmentGrantDigest(grant), TransitionID: EnrollmentTransitionDigest(intent),
	}
	if !receipt.Valid() || !ValidateEnrollmentReceipt(intent, receipt,
		receipt.PublicationPredecessorHeadDigest, receipt.EnrolledCatalogHeadDigest) {
		return GroupEnrollmentIntent{}, ErrReplicatedCatalogConflict
	}
	enrolled := currentIntent
	enrolled.State = EnrollmentEnrolled
	enrolled.Revision++
	enrolled.Receipt = &receipt
	recordBytes, err := appendEnrollmentIntentRecord(nil, enrolled)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	directoryResult, err := authority.readRaw(ctx, enrollmentDirectoryKey, maxEnrollmentDirectoryBytes)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	var entries []scalingIDDirectoryEntry
	if directoryResult.Found {
		entries, err = openScalingIDDirectory(directoryResult.Value, enrollmentDirectoryDocumentID[:], maxEnrollmentDirectoryBytes, MaxEnrollmentIntents)
		if err != nil {
			return GroupEnrollmentIntent{}, err
		}
	}
	entry, found := findScalingDirectoryEntry(entries, intent.IntentID)
	rowDigest := scalingDigest(rowResult.Value)
	if !found || entry.Revision != currentIntent.Revision || !bytes.Equal(entry.Digest, rowDigest[:]) {
		return GroupEnrollmentIntent{}, ErrReplicatedCatalogConflict
	}
	insertScalingDirectoryEntry(&entries, intent.IntentID, enrolled.Revision, scalingDigest(recordBytes))
	directoryBytes, err := appendScalingIDDirectory(nil, enrollmentDirectoryDocumentID[:], entries, maxEnrollmentDirectoryBytes)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	// The receipt and its membership grant form one authorization boundary.
	// Publishing the enrolled target without the grant leaves the move saga
	// unable to authenticate its first membership step; publishing them in
	// separate catalog CAS operations also lets an unrelated head advance in
	// between the two operations. Keep the exact grant derived above adjacent
	// to the G+1 cut and retain its bounded page witness in the same batch.
	grantKey, grantPageKey := replicatedMembershipGrantKeys(grant.Group)
	grantResult, err := authority.readRaw(ctx, grantKey[:], maxReplicatedMembershipGrantBytes)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	grantPageResult, err := authority.readRaw(ctx, grantPageKey[:], maxReplicatedMembershipGrantPageBytes)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	var grantGroups []raftmember.GroupKey
	if grantPageResult.Found {
		grantGroups, err = openReplicatedMembershipGrantPage(grantPageKey.bucket(), grantPageResult.Value)
		if err != nil {
			return GroupEnrollmentIntent{}, err
		}
	}
	grantPosition, grantFound := findReplicatedMembershipGrantGroup(grantGroups, grant.Group)
	grantBytes, err := appendReplicatedMembershipGrant(nil, grant)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	replaceSettledGrant := false
	if grantResult.Found {
		stored, openErr := openReplicatedMembershipGrant(grantResult.Value)
		if openErr != nil || !grantFound {
			return GroupEnrollmentIntent{}, errors.Join(openErr, ErrReplicatedCatalogConflict)
		}
		if stored != grant {
			// A previous replacement may be replaced only after its exact
			// source-removal receipt proves settlement. An unrelated catalog
			// advance does not revoke an active grant or prove that transition.
			if settleErr := authority.validateReplicaGrantSettlement(ctx, stored, cut); settleErr != nil {
				return GroupEnrollmentIntent{}, errors.Join(settleErr, ErrReplicatedCatalogConflict)
			}
			replaceSettledGrant = true
		}
	} else if grantFound || len(grantGroups) >= maxReplicatedMembershipGrantsPerPage {
		return GroupEnrollmentIntent{}, ErrReplicatedCatalogConflict
	} else {
		grantGroups = append(grantGroups, raftmember.GroupKey{})
		copy(grantGroups[grantPosition+1:], grantGroups[grantPosition:])
		grantGroups[grantPosition] = grant.Group
	}
	grantPageBytes, err := appendReplicatedMembershipGrantPage(nil, grantPageKey.bucket(), grantGroups)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	headDigest := sha256.Sum256(cut.head)
	witnessDigest := sha256.Sum256(cut.witness)
	mutations := make([]NativeMutation, 0, 7)
	mutations = append(mutations,
		NativeMutation{Kind: replication.MutationPutDigestEqual, Key: replicatedCatalogHeadKey, Value: nextHead,
			ExpectedValueLength: uint64(len(cut.head)), ExpectedValueDigest: replication.Digest(headDigest)},
		NativeMutation{Kind: replication.MutationPutDigestEqual, Key: replicatedCatalogHeadWitnessKey, Value: nextWitness,
			ExpectedValueLength: uint64(len(cut.witness)), ExpectedValueDigest: replication.Digest(witnessDigest)},
		NativeMutation{Kind: replication.MutationPutDigestEqual, Key: targetKey, Value: targetResult.Value,
			ExpectedValueLength: uint64(len(targetResult.Value)), ExpectedValueDigest: scalingDigest(targetResult.Value)},
		NativeMutation{Kind: replication.MutationPutDigestEqual, Key: rowKey, Value: recordBytes,
			ExpectedValueLength: uint64(len(rowResult.Value)), ExpectedValueDigest: scalingDigest(rowResult.Value)},
		scalingDirectoryMutation(directoryResult, enrollmentDirectoryKey, directoryBytes),
	)
	if !grantResult.Found {
		mutations = append(mutations, NativeMutation{Kind: replication.MutationPutAbsentOrEqual,
			Key: grantKey[:], Value: grantBytes})
	} else {
		grantDigest := sha256.Sum256(grantResult.Value)
		if replaceSettledGrant {
			mutations = append(mutations, NativeMutation{Kind: replication.MutationPutDigestEqual,
				Key: grantKey[:], Value: grantBytes,
				ExpectedValueLength: uint64(len(grantResult.Value)), ExpectedValueDigest: replication.Digest(grantDigest)})
		} else {
			// Even an exact replay fences the grant row. This prevents a
			// concurrent finalization from turning a successful receipt CAS into
			// a publication with no matching grant.
			mutations = append(mutations, NativeMutation{Kind: replication.MutationPutDigestEqual,
				Key: grantKey[:], Value: grantResult.Value,
				ExpectedValueLength: uint64(len(grantResult.Value)), ExpectedValueDigest: replication.Digest(grantDigest)})
		}
	}
	if !grantPageResult.Found {
		mutations = append(mutations, NativeMutation{Kind: replication.MutationPutAbsentOrEqual,
			Key: grantPageKey[:], Value: grantPageBytes})
	} else {
		grantPageDigest := sha256.Sum256(grantPageResult.Value)
		mutations = append(mutations, NativeMutation{Kind: replication.MutationPutDigestEqual,
			Key: grantPageKey[:], Value: grantPageBytes,
			ExpectedValueLength: uint64(len(grantPageResult.Value)), ExpectedValueDigest: replication.Digest(grantPageDigest)})
	}
	result, err := authority.session.MutateBatch(ctx, mutations)
	if err != nil {
		if errors.Is(err, ErrNativeCommandPending) || authority.session.Status().Pending {
			authority.pendingCatalog, authority.pendingExpected = certified, intent.CatalogGeneration
			authority.pendingGrant = membershipgrant.Grant{}
			return GroupEnrollmentIntent{}, errors.Join(ErrReplicatedCatalogPending, err)
		}
		return GroupEnrollmentIntent{}, err
	}
	if result.Completion.ResultCode == replicatedstate.ResultIndexConflict {
		return GroupEnrollmentIntent{}, ErrReplicatedCatalogConflict
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied {
		return GroupEnrollmentIntent{}, ErrReplicatedCatalog
	}
	if err = authority.observePublishedCatalog(ctx, certified); err != nil {
		return GroupEnrollmentIntent{}, err
	}
	if err = authority.publishCommittedCatalogAfter(intent.CatalogGeneration, certified); err != nil {
		return GroupEnrollmentIntent{}, err
	}
	return enrolled, nil
}

// CancelEnrollmentIntent only cancels a Reserved row. At that point no
// provisioner side effect is authorized, so removing the active reservation
// cannot strand a prepared artifact or silently discard a learner grant.
// Prepared and later rows require the node-control abort/settlement workflow
// and are therefore rejected here rather than being marked falsely complete.
func (authority *ReplicatedCatalogAuthority) CancelEnrollmentIntent(ctx context.Context, id [32]byte, expectedRevision uint64) (GroupEnrollmentIntent, error) {
	if authority == nil || ctx == nil || id == ([32]byte{}) {
		return GroupEnrollmentIntent{}, ErrInvalidScalingMetadata
	}
	current, err := authority.ReadEnrollmentIntent(ctx, id)
	if err != nil {
		return GroupEnrollmentIntent{}, err
	}
	if current.State != EnrollmentReserved {
		return current, ErrScalingState
	}
	if current.PreparationClaim != ([32]byte{}) {
		return current, ErrScalingState
	}
	if expectedRevision == 0 {
		expectedRevision = current.Revision
	}
	if expectedRevision != current.Revision {
		return current, ErrScalingRevision
	}
	next := current
	next.State = EnrollmentCancelled
	next.Revision++
	if err = authority.PutEnrollmentIntent(ctx, next, current.Revision); err != nil {
		return current, err
	}
	return next, nil
}

func mustAppendEnrollmentIntent(intent GroupEnrollmentIntent) []byte {
	raw, _ := appendEnrollmentIntentRecord(nil, intent)
	return raw
}

func searchScalingDirectoryEntry(entries []scalingIDDirectoryEntry, id [32]byte) (int, bool) {
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cmp := bytes.Compare(entries[mid].ID, id[:])
		if cmp < 0 {
			lo = mid + 1
		} else if cmp > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

func insertScalingDirectoryEntry(entries *[]scalingIDDirectoryEntry, id [32]byte, revision uint64, digest replication.Digest) {
	values := *entries
	position, found := searchScalingDirectoryEntry(values, id)
	if found {
		values[position].Revision = revision
		values[position].Digest = bytes.Clone(digest[:])
		return
	}
	values = append(values, scalingIDDirectoryEntry{})
	copy(values[position+1:], values[position:])
	values[position] = scalingIDDirectoryEntry{ID: bytes.Clone(id[:]), Revision: revision, Digest: bytes.Clone(digest[:])}
	*entries = values
}

func removeScalingDirectoryEntry(entries *[]scalingIDDirectoryEntry, id [32]byte) {
	values := *entries
	position, found := searchScalingDirectoryEntry(values, id)
	if !found {
		return
	}
	copy(values[position:], values[position+1:])
	*entries = values[:len(values)-1]
}

// terminalHistoryEntry adds one terminal row to a bounded, lexicographically
// ordered tombstone directory. The record itself remains addressable until it
// is evicted, so status/wait can settle a lost response; once the bound is
// reached the smallest deterministic ID is removed in the same CAS batch.
func terminalHistoryEntry(entries *[]scalingIDDirectoryEntry, id [32]byte, revision uint64, digest replication.Digest, maximum int) (scalingIDDirectoryEntry, bool) {
	if entries == nil || maximum <= 0 {
		return scalingIDDirectoryEntry{}, false
	}
	values := *entries
	// A retry or a terminal update for an already retained ID must update the
	// existing entry in place.  In particular, never choose the just-finished
	// record as the eviction victim: doing so leaves the caller trying to
	// compare/delete a digest that was only written by the same terminal CAS.
	position, found := searchScalingDirectoryEntry(values, id)
	if found {
		values[position].Revision = revision
		values[position].Digest = bytes.Clone(digest[:])
		*entries = values
		return scalingIDDirectoryEntry{}, false
	}
	var evicted scalingIDDirectoryEntry
	var evictedFound bool
	if len(values) >= maximum {
		// Remove the opposite end from the insertion point.  This preserves the
		// new terminal record even when its ID sorts before every retained row.
		if position == 0 {
			evicted = values[len(values)-1]
			values = values[:len(values)-1]
		} else {
			evicted = values[0]
			values = values[1:]
			position--
		}
		evictedFound = true
	}
	values = append(values, scalingIDDirectoryEntry{})
	copy(values[position+1:], values[position:])
	values[position] = scalingIDDirectoryEntry{ID: bytes.Clone(id[:]), Revision: revision, Digest: bytes.Clone(digest[:])}
	*entries = values
	return evicted, evictedFound
}

// findEvictableScalingTerminalHistory chooses a completed row whose terminal
// node lifecycle is no longer present. Completed decommission rows whose
// Decommissioned node still exists are retained as the canonical terminal
// SafeToStop proof, even when the bounded history is otherwise full.
func (authority *ReplicatedCatalogAuthority) findEvictableScalingTerminalHistory(
	ctx context.Context, entries []scalingIDDirectoryEntry,
) (scalingIDDirectoryEntry, bool, error) {
	if authority == nil || ctx == nil {
		return scalingIDDirectoryEntry{}, false, ErrReplicatedCatalogConflict
	}
	for _, entry := range entries {
		if len(entry.ID) != len([32]byte{}) || len(entry.Digest) != sha256.Size {
			return scalingIDDirectoryEntry{}, false, ErrReplicatedCatalogConflict
		}
		var id [32]byte
		copy(id[:], entry.ID)
		raw, err := authority.readRaw(ctx, scalingIntentKey(id), maxScalingIntentRecordBytes)
		if err != nil {
			return scalingIDDirectoryEntry{}, false, err
		}
		if !raw.Found || scalingDigest(raw.Value) != replication.Digest(entry.Digest) {
			return scalingIDDirectoryEntry{}, false, ErrReplicatedCatalogConflict
		}
		intent, err := openScalingIntentRecord(raw.Value, id)
		if err != nil {
			return scalingIDDirectoryEntry{}, false, err
		}
		if intent.Request.Kind != ScalingDecommission || !intent.Request.Drain.Valid() {
			return entry, true, nil
		}
		node, readErr := authority.ReadNode(ctx, intent.Request.Drain.NodeID, intent.Request.Drain.Incarnation)
		if errors.Is(readErr, ErrScalingNodeMissing) {
			// A missing predecessor is a safe history-eviction boundary only
			// when the latest row for this NodeID carries the exact certified
			// replacement marker. An unexplained missing row must never be
			// guessed away here, because its history may be the only durable
			// SafeToStop proof a lagging reader still has.
			replaced, replacementErr := authority.hasCertifiedReplacementSuccessor(ctx, intent)
			if replacementErr != nil {
				return scalingIDDirectoryEntry{}, false, replacementErr
			}
			if replaced {
				return entry, true, nil
			}
			return scalingIDDirectoryEntry{}, false, ErrReplicatedCatalogConflict
		}
		if readErr != nil {
			return scalingIDDirectoryEntry{}, false, readErr
		}
		if node.Lifecycle != NodeDecommissioned || !node.HasRetirementProof() ||
			!intent.Evidence.SafeToStop() || !node.MatchesSafeToStopEvidence(intent.Evidence) {
			return scalingIDDirectoryEntry{}, false, ErrReplicatedCatalogConflict
		}
	}
	return scalingIDDirectoryEntry{}, false, nil
}

// hasCertifiedReplacementSuccessor proves that a missing terminal row was
// removed at the physical replacement boundary. The node directory is the
// writer's canonical latest-row index; requiring its highest incarnation to
// carry the exact predecessor intent marker keeps history GC coupled to the
// same durable replacement evidence used by the receiver projection.
func (authority *ReplicatedCatalogAuthority) hasCertifiedReplacementSuccessor(
	ctx context.Context, intent ScalingIntent,
) (bool, error) {
	if authority == nil || ctx == nil || intent.Request.Kind != ScalingDecommission ||
		!intent.Request.Drain.Valid() {
		return false, ErrReplicatedCatalogConflict
	}
	directoryResult, err := authority.readRaw(ctx, scalingNodeDirectoryKey, maxScalingNodeDirectoryBytes)
	if err != nil {
		return false, err
	}
	if !directoryResult.Found {
		return false, nil
	}
	entries, err := openScalingNodeDirectory(directoryResult.Value)
	if err != nil {
		return false, err
	}
	var latest scalingNodeDirectoryEntry
	var found bool
	for _, entry := range entries {
		if !bytes.Equal(entry.NodeID, intent.Request.Drain.NodeID[:]) ||
			entry.Incarnation <= intent.Request.Drain.Incarnation {
			continue
		}
		if !found || entry.Incarnation > latest.Incarnation {
			latest, found = entry, true
		}
	}
	if !found {
		return false, nil
	}
	var successorID rafttransport.NodeID
	copy(successorID[:], latest.NodeID)
	successorResult, err := authority.readRaw(ctx, scalingNodeKey(successorID, latest.Incarnation), maxScalingNodeRecordBytes)
	if err != nil {
		return false, err
	}
	if !successorResult.Found || scalingDigest(successorResult.Value) != replication.Digest(latest.Digest) {
		return false, ErrReplicatedCatalogConflict
	}
	successor, err := openScalingNodeRecord(successorResult.Value, successorID, latest.Incarnation)
	if err != nil {
		return false, err
	}
	marker := successor.Replacement
	if marker == nil || marker.IntentID != intent.ID ||
		marker.PredecessorIncarnation != intent.Request.Drain.Incarnation ||
		!marker.ValidFor(successor) {
		return false, ErrReplicatedCatalogConflict
	}
	return true, nil
}

func findScalingDirectoryEntry(entries []scalingIDDirectoryEntry, id [32]byte) (scalingIDDirectoryEntry, bool) {
	position, found := searchScalingDirectoryEntry(entries, id)
	if !found {
		return scalingIDDirectoryEntry{}, false
	}
	return entries[position], true
}

func (authority *ReplicatedCatalogAuthority) readTerminalHistory(
	ctx context.Context, key, documentID []byte, maximum, maximumEntries int,
) ([]scalingIDDirectoryEntry, ReplicatedPointResult, error) {
	result, err := authority.readRaw(ctx, key, uint32(maximum))
	if err != nil || !result.Found {
		return nil, result, err
	}
	entries, err := openScalingIDDirectory(result.Value, documentID, maximum, maximumEntries)
	return entries, result, err
}

func revisionRetryMatches(expected, desired uint64) bool {
	return expected == desired || expected != ^uint64(0) && expected+1 == desired
}
