package gatewayruntime

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clustercontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
)

func (controller *ScalingController) reconcileRetirement(ctx context.Context, intent gateway.ScalingIntent) (bool, error) {
	node, err := controller.directory.ReadNode(ctx, intent.Request.Drain.NodeID, intent.Request.Drain.Incarnation)
	if err != nil {
		return false, err
	}
	if controller.controllerNode != (rafttransport.NodeID{}) && node.NodeID == controller.controllerNode &&
		node.Lifecycle != gateway.NodeDecommissioned {
		const detail = "the sole configured topology controller must remain serving; controller handoff is not configured"
		if blockerErr := controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{
			Code: "sole_designated_controller", Detail: detail, Node: node.NodeID, Revision: node.Revision,
		}); blockerErr != nil {
			return false, blockerErr
		}
		return false, fmt.Errorf("%w: %s", ErrScalingControllerBlocked, detail)
	}
	retired := node.HasRetirementProof()
	if node.Lifecycle == gateway.NodeActive {
		node, err = controller.beginNodeDrain(ctx, intent, node)
		if err != nil {
			return false, err
		}
	}
	if !retired && node.Lifecycle != gateway.NodeDraining {
		return false, controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{
			Code: "invalid_drain_lifecycle", Detail: "decommission requires an Active or Draining node", Node: node.NodeID, Revision: node.Revision})
	}

	evidence, err := scanRetirementReferences(ctx, controller.directory, node)
	if err != nil {
		return false, err
	}
	if !evidence.ZeroAllReferences() || evidence.Digest == (replication.Digest{}) {
		return false, controller.recordEvidence(ctx, intent, scalingEvidenceFromNode(evidence), blockersFromEvidence(evidence))
	}
	if !retired {
		// Acknowledge the draining cut before the fenced retirement CAS.
		if err = controller.acknowledgeFrontendDrainLifecycle(ctx, intent, node); err != nil {
			return false, err
		}
		retirer, ok := controller.directory.(interface {
			RetireNode(context.Context, rafttransport.NodeID, uint64, uint64, gateway.NodeReferenceEvidence) error
		})
		if !ok {
			return false, controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{Code: "retirement_unavailable", Detail: "catalog does not expose the fenced retirement authority", Node: node.NodeID, Revision: node.Revision})
		}
		if err = retirer.RetireNode(ctx, node.NodeID, node.Incarnation, node.Revision, evidence); err != nil {
			return false, err
		}
		terminal, readErr := controller.directory.ReadNode(ctx, node.NodeID, node.Incarnation)
		if readErr != nil {
			return false, readErr
		}
		if !terminal.HasRetirementProof() {
			return false, gateway.ErrScalingRevision
		}
		node = terminal
	}

	// Both a fresh retirement and recovery after the CAS must acknowledge
	// the terminal cut. Completion takes another scan after this barrier.
	if err = controller.acknowledgeFrontendDrainLifecycle(ctx, intent, node); err != nil {
		return false, err
	}
	return controller.completeIntent(ctx, intent, &node)
}

// beginNodeDrain fences admission before any placement work. A gateway's
// lifecycle change and drain enforcement must commit atomically.
func (controller *ScalingController) beginNodeDrain(ctx context.Context, intent gateway.ScalingIntent, node gateway.NodeRecord) (gateway.NodeRecord, error) {
	if node.Roles&gateway.NodeRoleGateway == 0 {
		next := node
		next.Lifecycle = gateway.NodeDraining
		next.Revision++
		return next, controller.writer.PutNode(ctx, next, node.Revision)
	}
	if controller.drain == nil {
		return gateway.NodeRecord{}, errors.Join(ErrScalingControllerBlocked, controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{
			Code: "frontend_drain_unavailable", Detail: "gateway has no frontend drain preparer",
			Node: node.NodeID, Revision: node.Revision,
		}))
	}
	if prepareErr := controller.drain.PrepareFrontendDrain(ctx, node); prepareErr != nil {
		return gateway.NodeRecord{}, errors.Join(prepareErr, controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{
			Code: "frontend_drain_unavailable", Detail: boundedScalingError(prepareErr),
			Node: node.NodeID, Revision: node.Revision,
		}))
	}
	enforcer, enforceOK := controller.writer.(gateway.FrontendDrainLifecycleEnforcer)
	if !enforceOK {
		return gateway.NodeRecord{}, errors.Join(ErrScalingControllerBlocked, controller.recordBlocker(ctx, intent, gateway.ScalingBlocker{
			Code: "frontend_drain_unavailable", Detail: "catalog does not expose the atomic frontend drain enforcer",
			Node: node.NodeID, Revision: node.Revision,
		}))
	}
	drainID := gateway.NewFrontendDrainID(intent.ID, gateway.NodeReference{
		NodeID: node.NodeID, Incarnation: node.Incarnation,
	})
	if err := enforcer.EnforceFrontendDrain(ctx, drainID, node.NodeID, node.Incarnation, node.Revision); err != nil {
		return gateway.NodeRecord{}, err
	}
	node, err := controller.directory.ReadNode(ctx, node.NodeID, node.Incarnation)
	if err != nil {
		return gateway.NodeRecord{}, err
	}
	if refresher, refreshOK := controller.drain.(interface {
		RefreshFrontendDrainIdentity(context.Context, gateway.NodeRecord) error
	}); refreshOK {
		if err = refresher.RefreshFrontendDrainIdentity(ctx, node); err != nil {
			return gateway.NodeRecord{}, err
		}
	}
	if err = controller.acknowledgeFrontendDrainLifecycle(ctx, intent, node); err != nil {
		return gateway.NodeRecord{}, err
	}
	return node, nil
}

// acknowledgeFrontendDrainLifecycle is the durable lifecycle barrier used by
// retirement. A gateway child must acknowledge the current exact source cut;
// storage-only nodes have no frontend surface and intentionally return nil.
func (controller *ScalingController) acknowledgeFrontendDrainLifecycle(
	ctx context.Context, intent gateway.ScalingIntent, node gateway.NodeRecord,
) error {
	if node.Roles&gateway.NodeRoleGateway == 0 {
		return nil
	}
	if controller == nil || controller.drain == nil {
		return fmt.Errorf("%w: frontend drain lifecycle acknowledger is unavailable", ErrScalingControllerBlocked)
	}
	acknowledger, ok := controller.drain.(ScalingFrontendDrainLifecycleAcknowledger)
	if !ok {
		return fmt.Errorf("%w: frontend drain lifecycle acknowledger is unavailable", ErrScalingControllerBlocked)
	}
	drainID := gateway.NewFrontendDrainID(intent.ID, gateway.NodeReference{
		NodeID: node.NodeID, Incarnation: node.Incarnation,
	})
	if drainID == ([32]byte{}) {
		return gateway.ErrScalingIdentity
	}
	return acknowledger.AcknowledgeFrontendDrainLifecycle(ctx, node, drainID)
}

// Only a terminal CAS witness permits excluding the retired gateway
// participant. Older directory adapters still perform the full live scan.
func scanRetirementReferences(
	ctx context.Context, directory gateway.DirectoryReader, node gateway.NodeRecord,
) (gateway.NodeReferenceEvidence, error) {
	if node.HasRetirementProof() {
		if scanner, ok := directory.(gateway.TerminalNodeReferenceScanner); ok {
			return scanner.ScanDecommissionedNodeReferences(ctx, node.NodeID, node.Incarnation)
		}
	}
	return directory.ScanNodeReferences(ctx, node.NodeID, node.Incarnation)
}

func (controller *ScalingController) completeIntent(ctx context.Context, intent gateway.ScalingIntent, node *gateway.NodeRecord) (bool, error) {
	next := intent
	next.State = gateway.ScalingComplete
	next.Blockers = nil
	next.OutstandingMoves = nil
	if intent.Request.Kind == gateway.ScalingScaleIn || intent.Request.Kind == gateway.ScalingDecommission {
		// Terminal metadata validation requires the authority's complete,
		// current reference cut. Re-scan here even when the planner returned no
		// moves; a concurrent catalog publication must turn completion into a
		// retry rather than a false safe-to-stop result.
		terminal := intent.Request.Kind == gateway.ScalingDecommission && node != nil && node.Lifecycle == gateway.NodeDecommissioned
		var reference gateway.NodeReferenceEvidence
		var err error
		if terminal {
			reference, err = scanRetirementReferences(ctx, controller.directory, *node)
		} else {
			reference, err = controller.directory.ScanNodeReferences(ctx, intent.Request.Drain.NodeID, intent.Request.Drain.Incarnation)
		}
		if err != nil {
			return false, err
		}
		next.Evidence = scalingEvidenceFromNode(reference)
		next.Evidence.RetiredAcknowledged = terminal
	}
	next.Revision++
	next.DirectoryRevision = next.Revision
	if node != nil {
		if node.Lifecycle != gateway.NodeDecommissioned || !next.Evidence.SafeToStop() {
			return false, ErrScalingControllerBlocked
		}
		next.Evidence.NodeID = node.NodeID
		next.Evidence.NodeIncarnation = node.Incarnation
	}
	if err := controller.writer.PutScalingIntent(ctx, next, intent.Revision); err != nil {
		return false, err
	}
	return true, nil
}

func scalingEvidenceFromNode(evidence gateway.NodeReferenceEvidence) gateway.SafeToStopEvidence {
	result := gateway.SafeToStopEvidenceFromReference(evidence)
	result.DrainAcknowledged = evidence.ZeroDataReferences()
	result.CatalogControlMigrated = evidence.CatalogVoterReferences == 0 && evidence.ControlVoterReferences == 0
	return result
}

func blockersFromEvidence(evidence gateway.NodeReferenceEvidence) []gateway.ScalingBlocker {
	result := make([]gateway.ScalingBlocker, 0, 8)
	add := func(code string, count uint32) {
		if count != 0 {
			result = append(result, gateway.ScalingBlocker{Code: code, Detail: code + " reference count=" + strconv.FormatUint(uint64(count), 10), Node: evidence.NodeID, Revision: evidence.DirectoryRevision})
		}
	}
	add("serving_replicas", evidence.ServingReplicas)
	add("learner_replicas", evidence.LearnerReplicas)
	add("enrolled_targets", evidence.EnrolledTargets)
	add("outstanding_moves", evidence.OutstandingMoves)
	add("catalog_voters", evidence.CatalogVoterReferences)
	add("control_voters", evidence.ControlVoterReferences)
	add(clustercontrol.BlockerGatewaySessions, evidence.GatewayParticipantRefs)
	if len(result) == 0 {
		result = append(result, gateway.ScalingBlocker{Code: "retirement_fence", Detail: "reference scan is not yet a safe-to-stop proof", Node: evidence.NodeID, Revision: evidence.DirectoryRevision})
	}
	return result
}
