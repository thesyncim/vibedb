package rebalance

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	vibejson "github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// MaxPlanIntentBytes bounds the canonical control-plane record. The binary
// certificate is base64 encoded by vibejson, so twice its strict binary bound
// leaves room for the fixed request and operation identity without inventing a
// target-count restriction.
const MaxPlanIntentBytes = 2 * replicatedstate.MaxSnapshotBaseCertificateBytes

var ErrPlanIntent = errors.New("rebalance: invalid persisted replica move intent")

type ReplicaMoveIntentIdentity struct {
	TransitionKey    gateway.GroupTransitionKey
	Transition       gateway.GroupTransitionIntent
	Operation        OperationID
	SourceGeneration uint64
	Request          MoveRequest
}

// InspectReplicaMoveIntent verifies canonical persisted bytes and returns only
// the immutable addressing identity needed to collect the next remote cut. It
// does not reconstruct a Plan or grant execution authority.
func InspectReplicaMoveIntent(raw []byte) (ReplicaMoveIntentIdentity, error) {
	intent, request, err := openPersistedPlanIntent(raw)
	if err != nil || len(intent.Certificate) != 0 {
		return ReplicaMoveIntentIdentity{}, errors.Join(err, ErrPlanIntent)
	}
	var transition gateway.GroupTransitionIntent
	if len(intent.Transition) != 0 {
		transition, err = gateway.OpenGroupTransitionIntent(intent.Transition)
		if err != nil {
			return ReplicaMoveIntentIdentity{}, err
		}
	}
	return ReplicaMoveIntentIdentity{Operation: OperationID(intent.Operation),
		SourceGeneration: intent.SourceGeneration, Request: request, TransitionKey: transition.Key, Transition: transition}, nil
}

type persistedPlanIntent struct {
	Operation        [32]byte             `json:"operation"`
	SourceGeneration uint64               `json:"source_generation"`
	Request          persistedMoveRequest `json:"request"`
	Certificate      []byte               `json:"certificate"`
	FailureAuthority []byte               `json:"failure_authority,omitempty"`
	Transition       []byte               `json:"transition,omitempty"`
}

type persistedMoveRequest struct {
	Distribution         distribution.DistributionName `json:"distribution"`
	Shard                distribution.ShardID          `json:"shard"`
	ClusterID            [16]byte                      `json:"cluster_id"`
	Incarnation          [16]byte                      `json:"cluster_incarnation"`
	Recovery             uint64                        `json:"topology_recovery_epoch"`
	ShardID              [16]byte                      `json:"shard_incarnation"`
	GroupID              [16]byte                      `json:"group_id"`
	RetiringMember       uint64                        `json:"retiring_member"`
	SnapshotSourceMember uint64                        `json:"snapshot_source_member"`
	TargetMember         uint64                        `json:"target_member"`
	Source               distribution.EndpointID       `json:"source"`
	Target               distribution.EndpointID       `json:"target"`
	RetiringNode         [16]byte                      `json:"retiring_node"`
	RetiringStore        [16]byte                      `json:"retiring_store"`
	RetiringIncarnation  uint64                        `json:"retiring_incarnation"`
	RetiringControl      distribution.EndpointID       `json:"retiring_control"`
}

// AppendPlanIntent appends the unique canonical restart image for a replica
// move. A bound plan carries the exact authenticated snapshot-base envelope;
// an unbound plan has one canonical empty certificate.
func AppendPlanIntent(dst []byte, catalog *gateway.Snapshot, plan *Plan) ([]byte, error) {
	if catalog == nil || plan == nil || plan.operation == (OperationID{}) ||
		!intentCatalogCompatible(catalog, plan) {
		return dst, ErrPlanIntent
	}
	if !plan.transitionReady {
		if _, err := plan.catalogStage(catalog); err != nil {
			return dst, errors.Join(err, ErrPlanIntent)
		}
	}
	transition, err := persistedTransition(catalog, plan)
	if err != nil {
		return dst, err
	}
	intent := persistedPlanIntent{
		Operation: [32]byte(plan.operation), SourceGeneration: plan.catalogGeneration,
		Request: persistMoveRequest(plan.request), FailureAuthority: bytes.Clone(plan.failureAuthorization),
		Transition: transition,
	}
	if plan.baseBound {
		if plan.certificate.Digest == ([32]byte{}) {
			return dst, ErrPlanIntent
		}
		snapshot, err := replicatedstate.BuildSnapshotBase(
			plan.certificate.Manifest, plan.certificate.StaticBootstrap,
		)
		if err != nil {
			return dst, errors.Join(err, ErrPlanIntent)
		}
		intent.Certificate, err = proto.MarshalOptions{Deterministic: true}.Marshal(snapshot)
		if err != nil {
			return dst, errors.Join(err, ErrPlanIntent)
		}
	}
	raw, err := vibejson.Marshal(&intent)
	if err != nil {
		return dst, errors.Join(err, ErrPlanIntent)
	}
	start := len(dst)
	dst, err = vibejson.AppendCanonicalize(dst, raw)
	if err != nil || len(dst)-start == 0 || len(dst)-start > MaxPlanIntentBytes {
		return dst[:start], errors.Join(err, ErrPlanIntent)
	}
	return dst, nil
}

// AppendReplicaMoveIntent appends the immutable, canonical operation intent
// stored in the replicated operation journal. Snapshot-base certificates are
// deliberately excluded: they can be much larger than the journal's bounded
// intent cell and become available only after the learner exists. Recovery
// obtains that already-authenticated durable certificate from the injected
// runtime observer instead of rewriting the operation identity or intent.
func AppendReplicaMoveIntent(dst []byte, catalog *gateway.Snapshot, plan *Plan) ([]byte, error) {
	if catalog == nil || plan == nil || plan.operation == (OperationID{}) ||
		!intentCatalogCompatible(catalog, plan) {
		return dst, ErrPlanIntent
	}
	if !plan.transitionReady {
		if _, err := plan.catalogStage(catalog); err != nil {
			return dst, errors.Join(err, ErrPlanIntent)
		}
	}
	transition, err := persistedTransition(catalog, plan)
	if err != nil {
		return dst, err
	}
	return appendPersistedPlanIntent(dst, persistedPlanIntent{
		Operation: [32]byte(plan.operation), SourceGeneration: plan.catalogGeneration,
		Request: persistMoveRequest(plan.request), FailureAuthority: bytes.Clone(plan.failureAuthorization),
		Transition: transition,
	})
}

func intentCatalogCompatible(catalog *gateway.Snapshot, plan *Plan) bool {
	if catalog == nil || plan == nil {
		return false
	}
	if plan.transitionReady {
		manifest, ok := catalog.Manifest(plan.request.Distribution)
		if !ok || catalog.Generation() < plan.catalogGeneration {
			return false
		}
		return manifest.Equal(plan.sourceManifest) || manifest.Equal(plan.targetManifest)
	}
	return catalog.Generation() == plan.catalogGeneration ||
		catalog.Generation() == plan.nextCatalogGeneration ||
		catalog.Generation() == plan.postRemoveGeneration
}

// OpenPlanIntent validates canonical uniqueness and reconstructs the immutable
// move against either its source catalog or its already-published successor.
func OpenPlanIntent(
	raw []byte,
	catalog *gateway.Snapshot,
	publication raftmodel.Publication,
) (*Plan, error) {
	if catalog == nil {
		return nil, ErrPlanIntent
	}
	intent, request, err := openPersistedPlanIntent(raw)
	if err != nil {
		return nil, err
	}
	var certificate *replicatedstate.SnapshotBaseCertificate
	if len(intent.Certificate) != 0 {
		snapshot := new(pb.Snapshot)
		if proto.Unmarshal(intent.Certificate, snapshot) != nil {
			return nil, ErrPlanIntent
		}
		encoded, marshalErr := proto.MarshalOptions{Deterministic: true}.Marshal(snapshot)
		if marshalErr != nil || !bytes.Equal(encoded, intent.Certificate) {
			return nil, errors.Join(marshalErr, ErrPlanIntent)
		}
		opened, openErr := replicatedstate.OpenSnapshotBase(snapshot)
		if openErr != nil {
			return nil, errors.Join(openErr, ErrPlanIntent)
		}
		certificate = &opened
	}
	return recoverPersistedPlanIntent(intent, request, catalog, publication, certificate)
}

// OpenReplicaMoveIntent reconstructs the immutable journal intent against one
// observed controller cut. Before snapshot creation, membership is sufficient
// to rebuild the plan. Afterwards the observer supplies the authenticated
// certificate retained by the shard runtime, allowing recovery after
// promotion, catalog cutover, source removal, and controller restart without
// copying the certificate through the catalog operation record.
func OpenReplicaMoveIntent(
	raw []byte,
	catalog *gateway.Snapshot,
	publication raftmodel.Publication,
	certificate *replicatedstate.SnapshotBaseCertificate,
) (*Plan, error) {
	if catalog == nil {
		return nil, ErrPlanIntent
	}
	intent, request, err := openPersistedPlanIntent(raw)
	if err != nil || len(intent.Certificate) != 0 {
		return nil, errors.Join(err, ErrPlanIntent)
	}
	return recoverPersistedPlanIntent(intent, request, catalog, publication, certificate)
}

// OpenReplicaMoveRecord reconstructs a journaled move from its immutable
// intent and, once the move has bound its snapshot base, from the base the
// record retains. A replica serves the base certificate only while that
// certificate is its current WAL base; a later checkpoint replaces it, so
// after binding the record, not the observed cut, supplies the base.
func OpenReplicaMoveRecord(
	record gateway.ReplicatedOperationRecord,
	catalog *gateway.Snapshot,
	publication raftmodel.Publication,
	certificate *replicatedstate.SnapshotBaseCertificate,
) (*Plan, error) {
	if len(record.MoveBase) != 0 {
		recorded, err := openReplicaMoveBase(record.MoveBase)
		if err != nil {
			return nil, err
		}
		certificate = &recorded
	}
	plan, err := OpenReplicaMoveIntent(record.Intent, catalog, publication, certificate)
	if err != nil {
		return nil, err
	}
	if len(record.MoveBase) != 0 && (!plan.baseBound || plan.baseDigest != certificate.Digest) {
		return nil, fmt.Errorf("%w: recovered plan does not bind the recorded snapshot base", ErrPlanIntent)
	}
	plan.baseRecorded = len(record.MoveBase) != 0
	return plan, nil
}

// appendReplicaMoveBase appends the bound base a move record retains: the
// certificate digest followed by the canonical state the certificate
// certifies. Recovery binds exactly these two values; the bulk certificate
// stays with the replicas.
func appendReplicaMoveBase(dst []byte, plan *Plan) ([]byte, error) {
	if plan == nil || !plan.baseBound || plan.baseDigest == ([32]byte{}) {
		return dst, ErrPlanIntent
	}
	start := len(dst)
	dst = append(dst, plan.baseDigest[:]...)
	dst, err := replicatedstate.AppendState(dst, plan.baseState)
	if err != nil || len(dst)-start > gateway.MaxReplicatedOperationMoveBaseBytes {
		return dst[:start], errors.Join(err, ErrPlanIntent)
	}
	return dst, nil
}

// openReplicaMoveBase returns the recorded base in certificate form. Only the
// digest and certified state are present, which is all a plan binds.
func openReplicaMoveBase(raw []byte) (replicatedstate.SnapshotBaseCertificate, error) {
	if len(raw) <= len([32]byte{}) || len(raw) > gateway.MaxReplicatedOperationMoveBaseBytes {
		return replicatedstate.SnapshotBaseCertificate{}, fmt.Errorf("%w: recorded snapshot base has %d bytes", ErrPlanIntent, len(raw))
	}
	var base replicatedstate.SnapshotBaseCertificate
	copy(base.Digest[:], raw[:len(base.Digest)])
	state, err := replicatedstate.OpenState(raw[len(base.Digest):])
	if err != nil || base.Digest == ([32]byte{}) {
		return replicatedstate.SnapshotBaseCertificate{}, errors.Join(err, ErrPlanIntent)
	}
	canonical, err := replicatedstate.AppendState(nil, state)
	if err != nil || !bytes.Equal(canonical, raw[len(base.Digest):]) {
		return replicatedstate.SnapshotBaseCertificate{}, errors.Join(err, ErrPlanIntent)
	}
	base.Manifest.State = state
	return base, nil
}

// Both restart formats carry the same operation and transition provenance.
// Only the source of their authenticated snapshot certificate differs.
func recoverPersistedPlanIntent(
	intent persistedPlanIntent,
	request MoveRequest,
	catalog *gateway.Snapshot,
	publication raftmodel.Publication,
	certificate *replicatedstate.SnapshotBaseCertificate,
) (*Plan, error) {
	var plan *Plan
	var err error
	if len(intent.Transition) != 0 {
		plan, err = recoverOwnedReplicaMove(intent, request, catalog, publication, certificate)
	} else if certificate == nil {
		if catalog.Generation() != intent.SourceGeneration {
			return nil, fmt.Errorf("%w: unbound source head %d observed %d", ErrPlanIntent, intent.SourceGeneration, catalog.Generation())
		}
		plan, err = PlanReplicaMove(catalog, publication, request)
	} else {
		plan, err = recoverReplicaMoveCertificate(catalog, publication, request, *certificate)
	}
	if err == nil && len(intent.FailureAuthority) != 0 {
		err = restoreFailedReplicaAuthorization(plan, intent.FailureAuthority)
	}
	if err != nil || plan == nil {
		return nil, fmt.Errorf("reconstruct source plan: %w", errors.Join(ErrPlanIntent, err))
	}
	if plan.catalogGeneration != intent.SourceGeneration {
		return nil, fmt.Errorf("%w: source generation reconstructed %d persisted %d", ErrPlanIntent, plan.catalogGeneration, intent.SourceGeneration)
	}
	if [32]byte(plan.OperationID()) != intent.Operation {
		return nil, fmt.Errorf("%w: reconstructed operation identity differs", ErrPlanIntent)
	}
	if err = restoreTransitionIntent(plan, intent.Transition); err != nil {
		return nil, fmt.Errorf("restore durable transition (present=%t reconstructed=%t): %w", len(intent.Transition) != 0, plan.transitionReady, err)
	}
	return plan, nil
}

func appendPersistedPlanIntent(dst []byte, intent persistedPlanIntent) ([]byte, error) {
	raw, err := vibejson.Marshal(&intent)
	if err != nil {
		return dst, errors.Join(err, ErrPlanIntent)
	}
	start := len(dst)
	dst, err = vibejson.AppendCanonicalize(dst, raw)
	if err != nil || len(dst)-start == 0 || len(dst)-start > MaxPlanIntentBytes {
		return dst[:start], errors.Join(err, ErrPlanIntent)
	}
	return dst, nil
}

func persistedTransition(catalog *gateway.Snapshot, plan *Plan) ([]byte, error) {
	if catalog == nil || plan == nil {
		return nil, ErrPlanIntent
	}
	if !plan.TransitionRequired(catalog) {
		return nil, nil
	}
	transition, ok := plan.TransitionIntent()
	if !ok || transition.Key.OperationID != [32]byte(plan.operation) {
		return nil, ErrPlanIntent
	}
	encoded, err := gateway.AppendGroupTransitionIntent(nil, transition)
	if err != nil {
		return nil, errors.Join(err, ErrPlanIntent)
	}
	return encoded, nil
}

func restoreTransitionIntent(plan *Plan, raw []byte) error {
	if plan == nil {
		return ErrPlanIntent
	}
	if len(raw) == 0 {
		if plan.transitionReady {
			return ErrPlanIntent
		}
		return nil
	}
	transition, err := gateway.OpenGroupTransitionIntent(raw)
	if err != nil {
		return errors.Join(err, ErrPlanIntent)
	}
	if err = plan.bindTransitionIntent(transition); err != nil {
		return errors.Join(err, ErrPlanIntent)
	}
	return nil
}

func openPersistedPlanIntent(raw []byte) (persistedPlanIntent, MoveRequest, error) {
	if len(raw) == 0 || len(raw) > MaxPlanIntentBytes {
		return persistedPlanIntent{}, MoveRequest{}, ErrPlanIntent
	}
	var intent persistedPlanIntent
	if err := vibejson.Unmarshal(raw, &intent); err != nil {
		return persistedPlanIntent{}, MoveRequest{}, errors.Join(err, ErrPlanIntent)
	}
	canonical, err := vibejson.Marshal(&intent)
	if err == nil {
		canonical, err = vibejson.AppendCanonicalize(nil, canonical)
	}
	request := openMoveRequest(intent.Request)
	if err != nil || !bytes.Equal(raw, canonical) || intent.Operation == ([32]byte{}) ||
		intent.SourceGeneration == 0 || invalidMoveRequest(request) ||
		len(intent.Certificate) == 0 && intent.Certificate != nil ||
		len(intent.Transition) > gateway.MaxGroupTransitionIntentBytes {
		return persistedPlanIntent{}, MoveRequest{}, errors.Join(err, ErrPlanIntent)
	}
	if len(intent.FailureAuthority) != 0 {
		if _, authorizationErr := openFailureAuthorization(intent.FailureAuthority); authorizationErr != nil {
			return persistedPlanIntent{}, MoveRequest{}, errors.Join(authorizationErr, ErrPlanIntent)
		}
	}
	if len(intent.Transition) != 0 {
		if _, transitionErr := gateway.OpenGroupTransitionIntent(intent.Transition); transitionErr != nil {
			return persistedPlanIntent{}, MoveRequest{}, errors.Join(transitionErr, ErrPlanIntent)
		}
	}
	return intent, request, nil
}

func persistMoveRequest(request MoveRequest) persistedMoveRequest {
	return persistedMoveRequest{
		Distribution: request.Distribution, Shard: request.Shard,
		ClusterID: request.Group.ClusterID, Incarnation: request.Group.ClusterIncarnation,
		Recovery: request.Group.TopologyRecoveryEpoch, ShardID: request.Group.ShardIncarnation,
		GroupID: request.Group.GroupID, RetiringMember: request.RetiringMember,
		SnapshotSourceMember: request.SnapshotSourceMember,
		TargetMember:         request.TargetMember, Source: request.Source, Target: request.Target,
		RetiringNode:        request.RetiringReplica.Node,
		RetiringStore:       request.RetiringReplica.StoreID,
		RetiringIncarnation: request.RetiringReplica.NodeIncarnation,
		RetiringControl:     request.RetiringReplica.ControlEndpoint,
	}
}

func openMoveRequest(request persistedMoveRequest) MoveRequest {
	return MoveRequest{
		Distribution: request.Distribution, Shard: request.Shard,
		Group: raftmember.GroupKey{
			ClusterID: request.ClusterID, ClusterIncarnation: request.Incarnation,
			TopologyRecoveryEpoch: request.Recovery, ShardIncarnation: request.ShardID,
			GroupID: request.GroupID,
		},
		RetiringMember:       request.RetiringMember,
		SnapshotSourceMember: request.SnapshotSourceMember,
		TargetMember:         request.TargetMember,
		Source:               request.Source, Target: request.Target,
		RetiringReplica: ReplicaIdentity{
			Member: request.RetiringMember, Node: request.RetiringNode,
			StoreID: request.RetiringStore, NodeIncarnation: request.RetiringIncarnation,
			ControlEndpoint: request.RetiringControl,
		},
	}
}
