package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clustercontrol"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/scaling"
	vibejson "github.com/thesyncim/vibejson"
)

func (backend *ScalingOperatorBackend) observeResponse(ctx context.Context, response clustercontrol.Response, operation [32]byte, waitMillis uint64) clustercontrol.Response {
	return observeClusterControlStatus(ctx, time.Duration(waitMillis)*time.Millisecond, func(readContext context.Context) clustercontrol.Response {
		return backend.observeOnce(readContext, response, operation)
	})
}

func observeClusterControlStatus(ctx context.Context, wait time.Duration, observe func(context.Context) clustercontrol.Response) clustercontrol.Response {
	deadline := time.Now().Add(wait)
	// The optional long-poll budget must not cancel the initial authoritative
	// read. Every successful response is backed by a completed observation.
	last := observe(ctx)
	terminal := func(value clustercontrol.Response) bool {
		return value.State == "complete" || value.State == "decommissioned" || value.SafeToStop || len(value.Blockers) != 0
	}
	if wait == 0 || !last.OK || last.Error != "" || terminal(last) {
		return last
	}
	waitContext, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	const pollInterval = 25 * time.Millisecond
	timer := time.NewTimer(pollInterval)
	defer timer.Stop()
	for {
		select {
		case <-waitContext.Done():
			return last
		case <-timer.C:
		}
		observed := observe(waitContext)
		if !observed.OK || observed.Error != "" {
			if waitContext.Err() != nil {
				return last
			}
			return observed
		}
		last = observed
		if terminal(last) {
			return last
		}
		timer.Reset(pollInterval)
	}
}

func (backend *ScalingOperatorBackend) observeOnce(ctx context.Context, response clustercontrol.Response, operation [32]byte) clustercontrol.Response {
	response.OperationID = hex.EncodeToString(operation[:])
	intent, err := backend.directory.ReadScalingIntent(ctx, operation)
	if err != nil {
		response.Error = boundedClusterControlError(err)
		return response
	}
	response.OK = true
	response.State = scalingStateName(intent.State)
	response.Blockers = backend.clusterBlockers(ctx, intent, intent.Blockers)
	response.Evidence = clusterEvidence(intent.Evidence)
	response.SafeToStop = intent.Evidence.SafeToStop()
	response.Budget = backend.budgetStatus()
	progress, progressErr := backend.progress(ctx, intent)
	if progressErr != nil {
		response.Error = boundedClusterControlError(progressErr)
		response.OK = false
		return response
	}
	response.Phase = progress.phase
	if progress.moveFailure != "" {
		response.Blockers = append(response.Blockers, clustercontrol.Blocker{
			Code: "move_execution", Detail: progress.moveFailure,
		})
	}
	response.ApplicationGroupsMoved = progress.applicationGroupsMoved
	response.InternalGroupsMoved = progress.internalGroupsMoved
	response.GroupInventoryDigest = progress.inventoryDigest
	response.Enrollments = progress.enrollments
	response.Advisories = append(slices.Clip(response.Advisories), clusterUnplacedAdvisories(intent)...)
	nodes, generation, revision, err := backend.readNodeDirectoryStatus(ctx)
	if err == nil {
		response.Nodes = backend.renderNodeStatuses(ctx, nodes)
	} else {
		response.Nodes = nil
	}
	response.CatalogGeneration, response.DirectoryRevision = generation, revision
	if intent.Request.Kind == gateway.ScalingScaleIn || intent.Request.Kind == gateway.ScalingDecommission {
		backend.observeRetirement(ctx, &response, intent)
	}
	return response
}

func (backend *ScalingOperatorBackend) observeRetirement(ctx context.Context, response *clustercontrol.Response, intent gateway.ScalingIntent) {
	drain := intent.Request.Drain
	node, err := backend.directory.ReadNode(ctx, drain.NodeID, drain.Incarnation)
	if err != nil {
		return
	}

	var evidence gateway.NodeReferenceEvidence
	if intent.Request.Kind == gateway.ScalingDecommission {
		response.State = lifecycleName(node.Lifecycle)
		response.Phase = response.State
		evidence, err = scanRetirementReferences(ctx, backend.directory, node)
	} else {
		// Scale-in still counts the live gateway participant.
		evidence, err = backend.directory.ScanNodeReferences(ctx, node.NodeID, node.Incarnation)
	}
	response.SafeToStop = false
	if err != nil {
		response.Blockers = append(response.Blockers, clustercontrol.Blocker{
			Code: "retirement_scan_unavailable", Detail: boundedClusterControlError(err),
			NodeID: nodeIDHex(node.NodeID), NodeIncarnation: node.Incarnation, Revision: node.Revision,
		})
		return
	}

	fresh := scalingEvidenceFromNode(evidence)
	response.RetiringReferences = nodeReferenceCount(evidence)
	// Draining fences admission. Only a terminal CAS with a durable
	// acknowledgement of the current cut can authorize a stop.
	if node.Lifecycle == gateway.NodeDecommissioned {
		if applyTerminalDrainAcknowledgement(&fresh, &intent.Evidence, node.NodeID, node.Incarnation) {
			response.SafeToStop = fresh.SafeToStop()
		} else {
			response.Blockers = append(response.Blockers, clustercontrol.Blocker{
				Code:   "frontend_drain_terminal_ack_pending",
				Detail: "terminal exact cut acknowledgement is not durable",
				NodeID: nodeIDHex(node.NodeID), NodeIncarnation: node.Incarnation, Revision: node.Revision,
			})
		}
	}
	response.Evidence = clusterEvidence(fresh)
	if !evidence.ZeroAllReferences() {
		response.Blockers = append(response.Blockers, clusterBlockersForReference(blockersFromEvidence(evidence), node.NodeID, node.Incarnation)...)
	} else if response.SafeToStop {
		// A fresh terminal proof supersedes any older controller blockers.
		response.Blockers = nil
	}
}

// clusterUnplacedAdvisories renders the terminal advisory outcome of a
// completed scale-out or rebalance: replicas that stayed in place because
// every target that could receive them violated a placement constraint.
func clusterUnplacedAdvisories(intent gateway.ScalingIntent) []clustercontrol.Advisory {
	if len(intent.Unplaced) == 0 {
		return nil
	}
	target := "any other storage node"
	if intent.Request.Kind == gateway.ScalingScaleOut {
		target = "the requested target"
	}
	result := make([]clustercontrol.Advisory, 0, len(intent.Unplaced))
	for _, unplaced := range intent.Unplaced {
		var reason string
		switch unplaced.Code {
		case scaling.BlockerFailureDomain:
			reason = "its failure domain is already used by another replica of the group"
		case scaling.BlockerExistingMember:
			reason = "it already hosts a replica of the group"
		default:
			reason = "it violates a placement constraint"
		}
		result = append(result, clustercontrol.Advisory{
			Code: "unplaced_" + strings.ReplaceAll(unplaced.Code, "-", "_"), Replicas: unplaced.Replicas,
			Detail: "completed with " + strconv.FormatUint(uint64(unplaced.Replicas), 10) +
				" replicas not movable to " + target + ": " + unplaced.Code + " (" + reason + "); they remain on their current nodes",
		})
	}
	return result
}

func (backend *ScalingOperatorBackend) budgetStatus() *clustercontrol.BudgetStatus {
	if backend == nil || backend.distributedMetrics == nil {
		return nil
	}
	aggregate, err := backend.distributedMetrics.Aggregate()
	if err != nil || aggregate.Budget.MaxActive == 0 {
		return nil
	}
	return &clustercontrol.BudgetStatus{ThrottledCalls: aggregate.Budget.ThrottledCalls,
		ThrottledBytes: aggregate.Budget.ThrottledBytes, PeakActive: uint32(aggregate.Budget.PeakActive),
		MaxActive: uint32(aggregate.Budget.MaxActive)}
}

type clusterControlProgress struct {
	phase                  string
	applicationGroupsMoved uint32
	internalGroupsMoved    uint32
	inventoryDigest        string
	moveFailure            string
	enrollments            []clustercontrol.EnrollmentStatus
}

// progress derives operator-visible movement facts from the current catalog
// route inventory and atomically committed parent counters. Active enrollment
// rows describe only the current phase. It intentionally does not
// use planner output, in-memory queues, or node counts as a completion signal.
func (backend *ScalingOperatorBackend) progress(ctx context.Context, parent gateway.ScalingIntent) (clusterControlProgress, error) {
	if backend == nil || backend.catalog == nil {
		return clusterControlProgress{}, errClusterControlUnavailable
	}
	snapshot, err := backend.catalog.Read(ctx)
	if err != nil || snapshot == nil {
		return clusterControlProgress{}, errors.Join(err, errClusterControlUnavailable)
	}
	if parent.CompletedInternalReplicas > parent.CompletedReplicas {
		return clusterControlProgress{}, gateway.ErrInvalidScalingMetadata
	}
	result := clusterControlProgress{phase: scalingStateName(parent.State),
		applicationGroupsMoved: parent.CompletedReplicas - parent.CompletedInternalReplicas,
		internalGroupsMoved:    parent.CompletedInternalReplicas}
	var phase gateway.EnrollmentState
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	seen := makeScalingGroupSet(snapshot.ReplicatedRouteCount())
	hash := sha256.New()
	hash.Write([]byte("vibedb/cluster-control/group-inventory/v2\x00"))
	for index := 0; index < snapshot.ReplicatedRouteCount(); index++ {
		route, ok := snapshot.ReplicatedRouteAt(index, replicas[:0])
		if !ok {
			return clusterControlProgress{}, errors.New("catalog route inventory changed while rendering status")
		}
		if !seen.add(route.Group) {
			continue
		}
		// Inventory describes the current committed physical placement, not
		// retained operation history. It is unchanged by history collection.
		entry := struct {
			Group                raftmember.GroupKey
			Distribution         distribution.DistributionName
			Shard                distribution.ShardID
			AllocationGeneration uint64
			Replicas             []gateway.ReplicatedEndpoint
		}{route.Group, route.Distribution, route.Shard, route.AllocationGeneration, route.Replicas}
		if parent.ID != ([32]byte{}) && parent.State < gateway.ScalingComplete {
			rows, listErr := backend.directory.ListEnrollmentIntents(ctx, route.Group)
			if listErr != nil {
				return clusterControlProgress{}, listErr
			}
			for _, row := range rows {
				if row.State >= gateway.EnrollmentComplete ||
					scalingEnrollmentID(parent.ID, row) != row.IntentID {
					continue
				}
				phase = max(phase, row.State)
				if len(result.enrollments) < clustercontrol.MaxEnrollments {
					enrollment := clustercontrol.EnrollmentStatus{
						Group: hex.EncodeToString(row.Group.GroupID[:]), ReplicaOrdinal: row.ReplicaOrdinal,
						State: enrollmentPhaseName(row.State), TargetNodeID: nodeIDHex(row.Target.Node),
					}
					if row.MoveOperationID != ([32]byte{}) {
						enrollment.MoveOperationID = hex.EncodeToString(row.MoveOperationID[:])
					}
					result.enrollments = append(result.enrollments, enrollment)
				}
				if result.moveFailure == "" && row.MoveOperationID != ([32]byte{}) && backend.moveFailure != nil {
					if detail := backend.moveFailure(row.MoveOperationID); detail != "" {
						result.moveFailure = boundedClusterControlMessage(detail)
					}
				}
			}
		}
		encoded, marshalErr := vibejson.Marshal(&entry)
		if marshalErr != nil {
			return clusterControlProgress{}, marshalErr
		}
		hash.Write(encoded)
	}
	var digest [sha256.Size]byte
	result.inventoryDigest = hex.EncodeToString(hash.Sum(digest[:0]))
	if phase != 0 {
		result.phase = enrollmentPhaseName(phase)
	}
	return result, nil
}

func enrollmentPhaseName(state gateway.EnrollmentState) string {
	switch state {
	case gateway.EnrollmentReserved:
		return "reserved"
	case gateway.EnrollmentPrepared:
		return "prepared"
	case gateway.EnrollmentEnrolled:
		return "enrolled"
	case gateway.EnrollmentMoving:
		return "moving"
	case gateway.EnrollmentComplete:
		return "complete"
	default:
		return "unknown"
	}
}

func nodeReferenceCount(evidence gateway.NodeReferenceEvidence) uint32 {
	return evidence.ServingReplicas + evidence.LearnerReplicas + evidence.EnrolledTargets +
		evidence.OutstandingMoves + evidence.CatalogVoterReferences + evidence.ControlVoterReferences +
		evidence.GatewayParticipantRefs
}

func scalingStateName(state gateway.ScalingIntentState) string {
	switch state {
	case gateway.ScalingReserved:
		return "reserved"
	case gateway.ScalingRunning:
		return "running"
	case gateway.ScalingComplete:
		return "complete"
	case gateway.ScalingCancelled:
		return "cancelled"
	default:
		return "unknown"
	}
}

func clusterBlockers(blockers []gateway.ScalingBlocker) []clustercontrol.Blocker {
	result := make([]clustercontrol.Blocker, 0, len(blockers))
	for _, blocker := range blockers {
		item := clustercontrol.Blocker{Code: blocker.Code, Detail: boundedClusterControlMessage(blocker.Detail), Revision: blocker.Revision}
		if blocker.Node != (rafttransport.NodeID{}) {
			item.NodeID = nodeIDHex(blocker.Node)
		}
		result = append(result, item)
	}
	return result
}

// clusterBlockers enriches the public blocker with the exact physical
// incarnation whenever the directory can prove it. ScalingBlocker predates
// the operator DTO and stores a directory revision, so that revision must
// never be copied into node_incarnation as if it were an identity fence.
func (backend *ScalingOperatorBackend) clusterBlockers(ctx context.Context, intent gateway.ScalingIntent, blockers []gateway.ScalingBlocker) []clustercontrol.Blocker {
	result := clusterBlockers(blockers)
	if len(result) == 0 || backend == nil || backend.directory == nil {
		return result
	}
	nodes, _, _, err := backend.readNodeDirectoryStatus(ctx)
	if err != nil {
		return result
	}
	for index, blocker := range blockers {
		if blocker.Node == (rafttransport.NodeID{}) {
			continue
		}
		if intent.Request.Drain.Valid() && blocker.Node == intent.Request.Drain.NodeID {
			result[index].NodeIncarnation = intent.Request.Drain.Incarnation
			continue
		}
		var matched uint64
		for _, node := range nodes {
			if node.NodeID != blocker.Node || (blocker.Revision != 0 && node.Revision != blocker.Revision) {
				continue
			}
			if matched != 0 {
				// A revision-free blocker must not choose between historical
				// incarnations. Omit the field instead of guessing.
				matched = 0
				break
			}
			matched = node.Incarnation
		}
		result[index].NodeIncarnation = matched
		if matched == 0 {
			result[index].NodeID = ""
			result[index].Revision = 0
		}
	}
	return result
}

func clusterBlockersForReference(blockers []gateway.ScalingBlocker, node rafttransport.NodeID, incarnation uint64) []clustercontrol.Blocker {
	result := clusterBlockers(blockers)
	for index, blocker := range blockers {
		if blocker.Node == node {
			result[index].NodeIncarnation = incarnation
		}
	}
	return result
}

func clusterEvidence(evidence gateway.SafeToStopEvidence) *clustercontrol.SafeToStopEvidence {
	if evidence.NodeID == (rafttransport.NodeID{}) || evidence.ScanCatalogGeneration == 0 || evidence.ScanDirectoryRevision == 0 {
		return nil
	}
	digest := hex.EncodeToString(evidence.Digest[:])
	return &clustercontrol.SafeToStopEvidence{NodeID: nodeIDHex(evidence.NodeID), NodeIncarnation: evidence.NodeIncarnation,
		CatalogGeneration: evidence.ScanCatalogGeneration, DirectoryRevision: evidence.ScanDirectoryRevision,
		ServingReplicas: evidence.ServingReplicas, LearnerReplicas: evidence.LearnerReplicas,
		EnrolledTargets: evidence.EnrolledTargets, OutstandingMoves: evidence.OutstandingMoves,
		CatalogVoters: evidence.CatalogVoters, ControlVoters: evidence.ControlVoters,
		GatewayParticipants: evidence.GatewayParticipants, DrainAcknowledged: evidence.DrainAcknowledged,
		RetiredAcknowledged: evidence.RetiredAcknowledged, CatalogControlMigrated: evidence.CatalogControlMigrated, Digest: digest}
}
