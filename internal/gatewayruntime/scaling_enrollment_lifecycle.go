package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/scaling"
	vibejson "github.com/thesyncim/vibejson"
)

// resumeEnrollments settles the group-scoped physical preparation state that
// belongs to one scaling intent.  Ownership is proved by the deterministic
// intent ID; no process-local queue is consulted.  The exact row is reread
// immediately before every side effect so a CAS conflict cannot authorize a
// stale Prepare or Adopt call.
func (controller *ScalingController) resumeEnrollments(ctx context.Context, parent gateway.ScalingIntent) (bool, error) {
	snapshot, err := controller.catalog.Read(ctx)
	if err != nil || snapshot == nil {
		return false, errors.Join(err, errors.New("catalog snapshot unavailable while resuming enrollment"))
	}
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	seen := makeScalingGroupSet(snapshot.ReplicatedRouteCount())
	progressed := false
	var waiting error
	for index := 0; index < snapshot.ReplicatedRouteCount(); index++ {
		route, ok := snapshot.ReplicatedRouteAt(index, replicas[:0])
		if !ok {
			return progressed, errors.New("catalog route inventory changed while resuming enrollment")
		}
		if !seen.add(route.Group) {
			continue
		}
		rows, listErr := controller.directory.ListEnrollmentIntents(ctx, route.Group)
		if listErr != nil {
			return progressed, listErr
		}
		for _, row := range rows {
			if row.State >= gateway.EnrollmentComplete || scalingEnrollmentID(parent.ID, row) != row.IntentID {
				continue
			}
			current, readErr := controller.directory.ReadEnrollmentIntent(ctx, row.IntentID)
			if readErr != nil {
				return progressed, readErr
			}
			if current.Digest() != row.Digest() || current.State >= gateway.EnrollmentComplete {
				continue
			}
			switched, stepErr := controller.resumeEnrollment(ctx, current)
			var stale *staleReplicaError
			if errors.As(stepErr, &stale) {
				// This group waits for a replica to catch up; the others do not.
				waiting = errors.Join(waiting, stepErr)
				continue
			}
			if stepErr != nil {
				return progressed, stepErr
			}
			progressed = progressed || switched
		}
	}
	return progressed, waiting
}

// reconcileIntentProgress projects durable group enrollment rows back onto
// their parent operation. The parent is the operator status boundary, while
// each enrollment row is the side-effect boundary; rebuilding this projection
// on every pass makes a crash between either write resumable.
func (controller *ScalingController) reconcileIntentProgress(ctx context.Context, parent gateway.ScalingIntent) (*gateway.ScalingIntent, error) {
	// Child transitions update this row in the same transaction. In particular,
	// resumeEnrollments may have just completed a move in this pass.
	current, err := controller.directory.ReadScalingIntent(ctx, parent.ID)
	if err != nil {
		return nil, err
	}
	parentChanged := current.Revision != parent.Revision
	parent = current
	snapshot, err := controller.catalog.Read(ctx)
	if err != nil || snapshot == nil {
		return nil, errors.Join(err, errors.New("catalog snapshot unavailable while reconciling scaling progress"))
	}
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	seen := makeScalingGroupSet(snapshot.ReplicatedRouteCount())
	// Completion is counted atomically with the terminal child write. Terminal
	// enrollment rows leave the active directory and may later be collected;
	// never reconstruct this durable counter from a bounded history listing.
	planned := parent.CompletedReplicas
	var outstanding [][32]byte
	for index := 0; index < snapshot.ReplicatedRouteCount(); index++ {
		route, ok := snapshot.ReplicatedRouteAt(index, replicas[:0])
		if !ok {
			return nil, errors.New("catalog route inventory changed while reconciling scaling progress")
		}
		if !seen.add(route.Group) {
			continue
		}
		rows, listErr := controller.directory.ListEnrollmentIntents(ctx, route.Group)
		if listErr != nil {
			return nil, listErr
		}
		for _, row := range rows {
			if row.State < gateway.EnrollmentReserved || row.State >= gateway.EnrollmentComplete ||
				scalingEnrollmentID(parent.ID, row) != row.IntentID {
				continue
			}
			if planned >= gateway.MaxScalingMovesPerIntent {
				return nil, errors.New("scaling enrollment inventory exceeds the parent move bound")
			}
			planned++
			if row.MoveOperationID != ([32]byte{}) {
				outstanding = append(outstanding, row.MoveOperationID)
			}
		}
	}
	slices.SortFunc(outstanding, func(a, b [32]byte) int {
		return bytes.Compare(a[:], b[:])
	})
	if parent.PlannedReplicas == planned && slices.Equal(parent.OutstandingMoves, outstanding) {
		if parentChanged {
			return &parent, nil
		}
		return nil, nil
	}
	next := parent
	next.PlannedReplicas = planned
	next.OutstandingMoves = outstanding
	next.Revision++
	next.DirectoryRevision = next.Revision
	if err := controller.writer.PutScalingIntent(ctx, next, parent.Revision); err != nil {
		return nil, err
	}
	return &next, nil
}

func (controller *ScalingController) claimPreparation(ctx context.Context, id [32]byte, revision uint64) (gateway.GroupEnrollmentIntent, error) {
	claimer, ok := controller.writer.(gateway.EnrollmentPreparationClaimer)
	if !ok {
		return gateway.GroupEnrollmentIntent{}, errors.New("durable enrollment preparation claim is unavailable")
	}
	return claimer.ClaimEnrollmentPreparation(ctx, id, revision)
}

func (controller *ScalingController) resumeEnrollment(ctx context.Context, row gateway.GroupEnrollmentIntent) (bool, error) {
	switch row.State {
	case gateway.EnrollmentReserved:
		if controller.provision == nil {
			return false, nil
		}
		if row.PreparationClaim == ([32]byte{}) {
			_, err := controller.claimPreparation(ctx, row.IntentID, row.Revision)
			return err == nil, err
		}
		proof, err := controller.provision.PrepareReplica(ctx, row)
		if err != nil {
			return false, err
		}
		current, err := controller.directory.ReadEnrollmentIntent(ctx, row.IntentID)
		if err != nil || current.Digest() != row.Digest() || current.State != gateway.EnrollmentReserved ||
			current.PreparationClaim != row.PreparationClaim {
			return false, errors.Join(err, gateway.ErrScalingRevision)
		}
		next := current
		next.State = gateway.EnrollmentPrepared
		next.Revision++
		next.PreparationClaim = [32]byte{}
		next.Proof = &proof
		if err = controller.writer.PutEnrollmentIntent(ctx, next, current.Revision); err != nil {
			return false, err
		}
		return true, nil
	case gateway.EnrollmentPrepared:
		if row.Proof == nil {
			return false, gateway.ErrInvalidScalingMetadata
		}
		current, err := controller.directory.ReadEnrollmentIntent(ctx, row.IntentID)
		if err != nil {
			return false, err
		}
		if current.Digest() != row.Digest() || current.State != gateway.EnrollmentPrepared || current.Proof == nil {
			return false, gateway.ErrScalingRevision
		}
		receipter, ok := controller.writer.(gateway.EnrollmentReceiptPublisher)
		if !ok {
			return false, nil
		}
		enrolled, err := receipter.PublishEnrollmentReceipt(ctx, current)
		if err != nil {
			return false, err
		}
		if !enrolled.Valid() || enrolled.State != gateway.EnrollmentEnrolled || enrolled.Receipt == nil {
			return false, errors.New("invalid certified enrollment receipt")
		}
		return true, nil
	case gateway.EnrollmentEnrolled:
		if row.Proof == nil || controller.provision == nil {
			return false, nil
		}
		current, err := controller.directory.ReadEnrollmentIntent(ctx, row.IntentID)
		if err != nil {
			return false, err
		}
		if current.Digest() != row.Digest() || current.State != gateway.EnrollmentEnrolled || current.Proof == nil || current.Receipt == nil {
			return false, gateway.ErrScalingRevision
		}
		if err := controller.provision.EnrollReplica(ctx, current, *current.Proof); err != nil {
			return false, err
		}
		if current.MoveOperationID != ([32]byte{}) {
			return false, nil
		}
		return controller.submitEnrollmentMove(ctx, current)
	case gateway.EnrollmentMoving:
		if row.MoveOperationID == ([32]byte{}) {
			return false, gateway.ErrInvalidScalingMetadata
		}
		reader, ok := controller.directory.(interface {
			ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error)
		})
		if !ok {
			return false, nil
		}
		record, err := reader.ReadOperation(ctx, row.MoveOperationID)
		if errors.Is(err, gateway.ErrReplicatedOperationMissing) {
			// Completed move records are collected immediately after their
			// terminal journal write. A missing record is therefore retryable
			// only when the authoritative catalog and the retained transition
			// receipt prove the exact post-remove target/source and ownership
			// fences for this enrollment.
			snapshot, readErr := controller.catalog.Read(ctx)
			reader, readerOK := controller.catalog.(gateway.GroupTransitionOperationReader)
			if readErr != nil || !readerOK {
				return false, errors.Join(err, readErr, gateway.ErrGroupTransition)
			}
			transition, publication, found, receiptErr := reader.ReadGroupPublicationReceiptForOperation(
				ctx, row.MoveOperationID, row.Group,
			)
			if receiptErr != nil || !found ||
				!gateway.EnrollmentMoveMatchesSnapshotWithReceipt(row, snapshot, transition, publication) {
				return false, errors.Join(err, receiptErr, gateway.ErrGroupTransition)
			}
		} else if err != nil || record.State != gateway.ReplicatedOperationComplete {
			return false, err
		}
		current, err := controller.directory.ReadEnrollmentIntent(ctx, row.IntentID)
		if err != nil || current.State != gateway.EnrollmentMoving || current.MoveOperationID != row.MoveOperationID {
			return false, errors.Join(err, gateway.ErrScalingRevision)
		}
		next := current
		next.State = gateway.EnrollmentComplete
		next.Revision++
		if err = controller.writer.PutEnrollmentIntent(ctx, next, current.Revision); err != nil {
			return false, err
		}
		return true, nil
	default:
		return false, nil
	}
}

func (controller *ScalingController) submitEnrollmentMove(ctx context.Context, row gateway.GroupEnrollmentIntent) (bool, error) {
	if controller.moves == nil || controller.observation == nil {
		return false, nil
	}
	snapshot, err := controller.catalog.Read(ctx)
	if err != nil || snapshot == nil {
		return false, errors.Join(err, errors.New("catalog snapshot unavailable while submitting enrolled move"))
	}
	membership, found := snapshot.ResolveReplicatedMembershipRoute(row.Distribution, row.Shard, nil)
	if !found || !gateway.EnrollmentReceiptMatchesSnapshot(row, snapshot) {
		return false, errors.New("enrollment receipt is not present in the current catalog cut")
	}
	request := replicacontrol.Request{Operation: row.IntentID,
		Step: scalingCapacityStep(row.IntentID, row.Group, row.ReplicaOrdinal), Group: row.Group, TargetMember: row.Target.Member}
	var leader replicacontrol.Observation
	var leaderFound bool
	var observedErr error
	for _, endpoint := range membership.Serving.Replicas {
		candidate, observeErr := controller.observation.Observe(ctx, endpoint.Node, request)
		if observeErr != nil {
			observedErr = errors.Join(observedErr, observeErr)
			continue
		}
		if candidate.Status.MemberID != endpoint.Member || candidate.Status.LeaderID != endpoint.Member ||
			candidate.Status.Term == 0 || candidate.Publication.Applied == 0 || candidate.Publication.ReplicaSetVersion == 0 {
			continue
		}
		leader, leaderFound = candidate, true
		break
	}
	if !leaderFound {
		return false, errors.Join(observedErr, errors.New("no authenticated current leader observation for enrolled move"))
	}
	// Preparation can take long enough for the reserved donor to fall behind.
	donors, err := upToDateDonors(ctx, controller.observation, request, membership, row.Source.Member)
	if err != nil {
		return false, err
	}
	if !slices.Contains(donors, row.SnapshotSourceMember) {
		return false, &staleReplicaError{group: row.Group, retiring: row.Source.Member,
			voters: len(membership.Serving.Replicas), upToDate: len(donors),
			stale: []string{"member " + strconv.FormatUint(row.SnapshotSourceMember, 10) + ", the reserved snapshot source, is behind"}}
	}
	moveRequest := rebalance.MoveRequest{Distribution: row.Distribution, Shard: row.Shard, Group: row.Group,
		RetiringMember: row.Source.Member, SnapshotSourceMember: row.SnapshotSourceMember,
		TargetMember: row.Target.Member, Source: row.Source.Endpoint, Target: row.Target.Endpoint,
		RetiringReplica: rebalance.ReplicaIdentity{Member: row.Source.Member, Node: row.Source.Node,
			StoreID: row.Source.StoreID, NodeIncarnation: row.Source.NodeIncarnation, ControlEndpoint: row.Source.ControlEndpoint}}
	plan, err := rebalance.PlanReplicaMove(snapshot, leader.Publication, moveRequest)
	if err != nil {
		return false, err
	}
	move, operations, err := controller.moves.Prepare(ctx, plan)
	if err != nil {
		return false, err
	}
	current, err := controller.directory.ReadEnrollmentIntent(ctx, row.IntentID)
	if err != nil || current.State != gateway.EnrollmentEnrolled || current.Digest() != row.Digest() {
		return false, errors.Join(err, gateway.ErrScalingRevision)
	}
	next := current
	next.State = gateway.EnrollmentMoving
	next.Revision++
	next.MoveOperationID = [32]byte(plan.OperationID())
	admitter, ok := controller.writer.(gateway.EnrollmentMoveAdmitter)
	if !ok {
		return false, ErrScalingControllerConfig
	}
	if err = admitter.AdmitEnrollmentMove(ctx, next, current.Revision, move, operations); err != nil {
		return false, err
	}
	return true, nil
}

func (controller *ScalingController) admitMoves(ctx context.Context, intent gateway.ScalingIntent, plan scaling.PlacementPlan) error {
	if controller.enrollment == nil {
		return controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{Code: "enrollment_builder_unavailable", Detail: "certified public preparation-spec builder is not configured"})
	}
	snapshot, err := controller.catalog.Read(ctx)
	if err != nil || snapshot == nil {
		return errors.Join(err, errors.New("catalog snapshot unavailable while admitting moves"))
	}
	if controller.observation == nil {
		return controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{Code: "move_controller_unavailable", Detail: "authenticated replica move saga is not configured"})
	}
	// Judge every group before the first reservation: a refused group must not
	// hold back the others, and its blocker needs the unmodified intent revision.
	type admissibleMove struct {
		scaling.ReplicaMove
		membership gateway.ReplicatedMembershipRoute
		donor      uint64
	}
	var refused []gateway.ScalingBlocker
	admissible := make([]admissibleMove, 0, len(plan.Moves))
	for _, move := range plan.Moves {
		membership, found := snapshot.ResolveReplicatedMembershipRoute(move.Distribution, move.Shard, nil)
		if !found {
			return errors.New("membership route disappeared before enrollment reservation")
		}
		donors, donorErr := upToDateDonors(ctx, controller.observation, replicacontrol.Request{Operation: intent.ID,
			Step: scalingCapacityStep(intent.ID, move.Group, move.ReplicaOrdinal), Group: move.Group}, membership, move.Source.Member)
		var stale *staleReplicaError
		if errors.As(donorErr, &stale) {
			blocker := scalingBlockerFromError(donorErr)
			blocker.Shard, blocker.ReplicaOrdinal = move.Shard, move.ReplicaOrdinal
			refused = append(refused, blocker)
			continue
		}
		if donorErr != nil {
			return donorErr
		}
		admissible = append(admissible, admissibleMove{ReplicaMove: move, membership: membership, donor: donors[0]})
	}
	if len(admissible) == 0 {
		return controller.recordBlockers(ctx, intent, refused)
	}
	for _, move := range admissible {
		enrollment, buildErr := controller.enrollment.BuildEnrollment(ctx, intent, move.ReplicaMove, move.membership, move.Target, move.donor)
		if buildErr != nil {
			return buildErr
		}
		if !enrollment.Valid() {
			return errors.New("enrollment builder returned invalid immutable intent")
		}
		// Create-only admission may race another controller. An ErrScalingRevision
		// is permission to reread and compare the complete immutable tuple, never
		// permission to perform PrepareReplica against the caller's stale copy.
		if err = controller.writer.PutEnrollmentIntent(ctx, enrollment, 0); err != nil {
			if !errors.Is(err, gateway.ErrScalingRevision) {
				return err
			}
			current, readErr := controller.directory.ReadEnrollmentIntent(ctx, enrollment.IntentID)
			if readErr != nil || current.Digest() != enrollment.Digest() {
				return errors.Join(readErr, gateway.ErrScalingRevision)
			}
			if current.State != gateway.EnrollmentReserved {
				// Prepared/Enrolled/Moving rows are resumed from their durable
				// phase on the next pass; do not replay a side effect here.
				continue
			}
			enrollment = current
		}
		current, readErr := controller.directory.ReadEnrollmentIntent(ctx, enrollment.IntentID)
		if readErr != nil || current.Digest() != enrollment.Digest() || current.State != gateway.EnrollmentReserved {
			return errors.Join(readErr, gateway.ErrScalingRevision)
		}
		enrollment = current
		if enrollment.PreparationClaim == ([32]byte{}) {
			enrollment, err = controller.claimPreparation(ctx, enrollment.IntentID, enrollment.Revision)
			if err != nil {
				return err
			}
		}
		if enrollment.PreparationClaim != gateway.EnrollmentPreparationClaim(enrollment) {
			return gateway.ErrScalingRevision
		}
		proof, prepareErr := controller.provision.PrepareReplica(ctx, enrollment)
		if prepareErr != nil {
			return prepareErr
		}
		current, readErr = controller.directory.ReadEnrollmentIntent(ctx, enrollment.IntentID)
		if readErr != nil || current.Digest() != enrollment.Digest() || current.State != gateway.EnrollmentReserved ||
			current.PreparationClaim != enrollment.PreparationClaim {
			return errors.Join(readErr, gateway.ErrScalingRevision)
		}
		prepared := enrollment
		prepared.State = gateway.EnrollmentPrepared
		prepared.Proof = &proof
		prepared.PreparationClaim = [32]byte{}
		prepared.Revision = current.Revision + 1
		if err = controller.writer.PutEnrollmentIntent(ctx, prepared, current.Revision); err != nil {
			return err
		}
		current, readErr = controller.directory.ReadEnrollmentIntent(ctx, prepared.IntentID)
		if readErr != nil || current.Digest() != prepared.Digest() || current.State != gateway.EnrollmentPrepared || current.Proof == nil {
			return errors.Join(readErr, gateway.ErrScalingRevision)
		}
		prepared = current
		// Receipt publication is a catalog-generation transition owned by the
		// authority.  It is intentionally left to an optional concrete adapter;
		// without it the durable row remains Prepared and the next pass retries
		// this exact proof rather than activating a learner early.
		receipter, ok := controller.writer.(gateway.EnrollmentReceiptPublisher)
		if !ok {
			return controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{Code: "enrollment_receipt_unavailable", Detail: "catalog enrollment receipt publisher is not configured"})
		}
		enrolled, receiptErr := receipter.PublishEnrollmentReceipt(ctx, prepared)
		if receiptErr != nil {
			return receiptErr
		}
		if !enrolled.Valid() || enrolled.State != gateway.EnrollmentEnrolled || enrolled.Receipt == nil {
			return errors.New("catalog enrollment receipt publisher returned invalid enrolled intent")
		}
		current, readErr = controller.directory.ReadEnrollmentIntent(ctx, enrolled.IntentID)
		if readErr != nil || current.Digest() != enrolled.Digest() || current.State != gateway.EnrollmentEnrolled || current.Proof == nil || current.Receipt == nil {
			return errors.Join(readErr, gateway.ErrScalingRevision)
		}
		enrolled = current
		if err = controller.provision.EnrollReplica(ctx, enrolled, *enrolled.Proof); err != nil {
			return err
		}
		// Submit through the existing rebalanceexec saga. The operation ID is
		// derived from the exact observed publication and is persisted in the
		// enrollment row only after the journal admits the immutable move.
		if controller.moves == nil || controller.observation == nil {
			return controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{Code: "move_controller_unavailable", Detail: "authenticated replica move saga is not configured"})
		}
		if _, submitErr := controller.submitEnrollmentMove(ctx, enrolled); submitErr != nil {
			return submitErr
		}
	}
	return nil
}

func scalingEnrollmentID(parent [32]byte, intent gateway.GroupEnrollmentIntent) [32]byte {
	intent.IntentID = [32]byte{}
	// Enrollment state, revision, preparation claim, proof, receipt, and move operation are
	// recovery fields. Ownership must remain stable across Reserved ->
	// Prepared -> Enrolled -> Moving so a restart can rediscover the same row.
	intent.State = gateway.EnrollmentReserved
	intent.Revision = 0
	intent.PreparationClaim = [32]byte{}
	// The source payload contains this intent ID; its digest is certified only
	// after the ID is assigned. It cannot participate in that ID derivation.
	intent.ExpectedManifestDigest = replication.Digest{}
	intent.Proof = nil
	intent.Receipt = nil
	intent.MoveOperationID = [32]byte{}
	raw, err := vibejson.Marshal(&intent)
	if err != nil {
		return [32]byte{}
	}
	hash := sha256.New()
	hash.Write([]byte("vibedb/scaling/enrollment/v1\x00"))
	hash.Write(parent[:])
	hash.Write(raw)
	var result [32]byte
	hash.Sum(result[:0])
	return result
}
