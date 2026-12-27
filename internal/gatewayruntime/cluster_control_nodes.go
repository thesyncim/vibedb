package gatewayruntime

import (
	"cmp"
	"context"
	"encoding/hex"
	"slices"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clustercontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/servicemetrics"
)

func (backend *ScalingOperatorBackend) nodesResponse(ctx context.Context, response clustercontrol.Response) clustercontrol.Response {
	nodes, generation, revision, err := backend.readNodeDirectoryStatus(ctx)
	if err != nil {
		response.Error = boundedClusterControlError(err)
		return response
	}
	progress, err := backend.progress(ctx, gateway.ScalingIntent{})
	if err != nil {
		response.Error = boundedClusterControlError(err)
		return response
	}
	response.OK = true
	// The node-wide pacing totals let an operator (or a qualification) take
	// a baseline before submitting an operation.
	response.Budget = backend.budgetStatus()
	response.CatalogGeneration = generation
	response.DirectoryRevision = revision
	response.GroupInventoryDigest = progress.inventoryDigest
	response.Nodes = backend.renderNodeStatuses(ctx, nodes)
	return response
}

// nodePacing returns each registered node aggregate's process-lifetime
// throttle counters keyed by the exact node incarnation that registered it.
func (backend *ScalingOperatorBackend) nodePacing() map[NodeReferenceKey]servicemetrics.MigrationBudgetSnapshot {
	if backend == nil || backend.distributedMetrics == nil {
		return nil
	}
	count := backend.distributedMetrics.Len()
	result := make(map[NodeReferenceKey]servicemetrics.MigrationBudgetSnapshot, count)
	for index := 0; index < count; index++ {
		sample, err := backend.distributedMetrics.SnapshotAt(index)
		if err != nil || !sample.NodeAggregate || sample.NodeIncarnation == 0 {
			continue
		}
		result[NodeReferenceKey{NodeID: sample.Node, Incarnation: sample.NodeIncarnation}] = sample.Budget
	}
	return result
}

// renderNodeStatuses sorts the detached directory rows in place. Both node
// listings and operation status must use the exact same incarnation keys.
func (backend *ScalingOperatorBackend) renderNodeStatuses(ctx context.Context, nodes []gateway.NodeRecord) []clustercontrol.NodeStatus {
	slices.SortFunc(nodes, compareNodeRecords)
	result := make([]clustercontrol.NodeStatus, 0, len(nodes))
	acknowledged := backend.terminalDrainAcknowledgements(ctx)
	pacing := backend.nodePacing()
	for _, node := range nodes {
		key := NodeReferenceKey{NodeID: node.NodeID, Incarnation: node.Incarnation}
		status := backend.nodeStatus(ctx, node, acknowledged[key])
		budget := pacing[key]
		status.ThrottledCalls, status.ThrottledBytes = budget.ThrottledCalls, budget.ThrottledBytes
		result = append(result, status)
	}
	return result
}

func (backend *ScalingOperatorBackend) readNodeDirectoryStatus(ctx context.Context) ([]gateway.NodeRecord, uint64, uint64, error) {
	if backend == nil || backend.directory == nil {
		return nil, 0, 0, errClusterControlUnavailable
	}
	if reader, ok := backend.directory.(gateway.NodeDirectoryCutReader); ok {
		cut, err := reader.ReadNodeDirectoryCut(ctx)
		if err != nil {
			return nil, 0, 0, err
		}
		return slices.Clone(cut.Nodes), cut.CatalogGeneration, cut.Revision, nil
	}
	nodes, err := backend.directory.ListNodes(ctx)
	if err != nil {
		return nil, 0, 0, err
	}
	var generation, revision uint64
	for _, node := range nodes {
		generation = max(generation, node.CatalogGeneration)
		revision = max(revision, node.Revision)
	}
	return nodes, generation, revision, nil
}

func compareNodeRecords(left, right gateway.NodeRecord) int {
	if order := compareNodeIDs(left.NodeID, right.NodeID); order != 0 {
		return order
	}
	return cmp.Compare(left.Incarnation, right.Incarnation)
}

// NodeReferenceKey identifies the physical incarnation used by a terminal
// acknowledgement. It keeps status projections independent of a stale
// operator intent's textual title or request ordering.
type NodeReferenceKey struct {
	NodeID      rafttransport.NodeID
	Incarnation uint64
}

func (backend *ScalingOperatorBackend) terminalDrainAcknowledgements(
	ctx context.Context,
) map[NodeReferenceKey]gateway.SafeToStopEvidence {
	result := make(map[NodeReferenceKey]gateway.SafeToStopEvidence)
	if backend == nil || backend.directory == nil || ctx == nil {
		return result
	}
	intents, err := backend.directory.ListScalingIntents(ctx)
	if err != nil {
		return result
	}
	terminal, err := backend.directory.ListScalingTerminalIntents(ctx)
	if err != nil {
		terminal = nil
	}
	// Visit retained acknowledgements last without appending to either
	// directory-owned slice or copying entire scaling intents.
	for _, rows := range [...][]gateway.ScalingIntent{intents, terminal} {
		for i := range rows {
			intent := &rows[i]
			drain := intent.Request.Drain
			if intent.Request.Kind != gateway.ScalingDecommission || !drain.Valid() || !intent.Evidence.RetiredAcknowledged {
				continue
			}
			result[NodeReferenceKey{NodeID: drain.NodeID, Incarnation: drain.Incarnation}] = intent.Evidence
		}
	}
	return result
}

func (backend *ScalingOperatorBackend) nodeStatus(
	ctx context.Context, node gateway.NodeRecord, acknowledged gateway.SafeToStopEvidence,
) clustercontrol.NodeStatus {
	status := clustercontrol.NodeStatus{NodeID: nodeIDHex(node.NodeID), Incarnation: node.Incarnation,
		Lifecycle: lifecycleName(node.Lifecycle), Revision: node.Revision, CatalogGeneration: node.CatalogGeneration}
	if node.Lifecycle != gateway.NodeDecommissioned {
		return status
	}
	evidence, err := scanRetirementReferences(ctx, backend.directory, node)
	if err == nil {
		proof := scalingEvidenceFromNode(evidence)
		status.SafeToStop = applyTerminalDrainAcknowledgement(&proof, &acknowledged, node.NodeID, node.Incarnation) && proof.SafeToStop()
	}
	return status
}

// Bind the durable acknowledgement to the current identity and fresh
// reference counts. Completion can advance the scaling, enrollment and
// operation directory digests. The node directory and catalog head must
// still match exactly. A terminal node record alone never proves shutdown.
func applyTerminalDrainAcknowledgement(
	fresh, ack *gateway.SafeToStopEvidence, node rafttransport.NodeID, incarnation uint64,
) bool {
	if ack.NodeID != node || ack.NodeIncarnation != incarnation ||
		!ack.RetiredAcknowledged || !ack.SafeToStop() ||
		ack.ScanCatalogGeneration != fresh.ScanCatalogGeneration ||
		ack.ScanDirectoryRevision != fresh.ScanDirectoryRevision ||
		ack.ScanDirectoryDigest != fresh.ScanDirectoryDigest ||
		ack.CatalogHeadDigest != fresh.CatalogHeadDigest ||
		ack.ServingReplicas != fresh.ServingReplicas ||
		ack.LearnerReplicas != fresh.LearnerReplicas ||
		ack.EnrolledTargets != fresh.EnrolledTargets ||
		ack.OutstandingMoves != fresh.OutstandingMoves ||
		ack.CatalogVoters != fresh.CatalogVoters ||
		ack.ControlVoters != fresh.ControlVoters ||
		ack.GatewayParticipants != fresh.GatewayParticipants {
		return false
	}
	fresh.DrainAcknowledged = ack.DrainAcknowledged
	fresh.RetiredAcknowledged = ack.RetiredAcknowledged
	fresh.CatalogControlMigrated = ack.CatalogControlMigrated
	return true
}

func nodeIDHex(node rafttransport.NodeID) string { return hex.EncodeToString(node[:]) }

func lifecycleName(lifecycle gateway.NodeLifecycle) string {
	switch lifecycle {
	case gateway.NodeJoining:
		return "joining"
	case gateway.NodeActive:
		return "active"
	case gateway.NodeDraining:
		return "draining"
	case gateway.NodeDecommissioned:
		return "decommissioned"
	default:
		return "unknown"
	}
}
