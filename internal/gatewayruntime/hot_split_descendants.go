package gatewayruntime

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hotshard"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
)

const (
	// gatewayMaxSplitLineageDepth bounds how many committed split origins one
	// derivation walks from a source to its nearest registered ancestor.
	gatewayMaxSplitLineageDepth = 8
	// gatewayMaxDescendantRootBytes bounds a derived child root. 1024 bytes is
	// the smallest PATH_MAX among supported hosts (Darwin); the remaining 256
	// bytes hold the next split's "/<64 hex operation>/child-<k>" runtime
	// directory and the files a shard creates beneath it.
	gatewayMaxDescendantRootBytes = 1024 - 256
)

// Every refusal is distinct, wraps the pressure-cut refusal the sink reports,
// and is raised before AdmitReplicatedPlan: a prepare failure after admission
// retries forever instead of failing the cut.
var (
	errGatewayHotSplitSourceUnregistered = fmt.Errorf("%w: hot split source has no registered or committed descendant authority", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitParentUnregistered = fmt.Errorf("%w: hot split descendant has no registered ancestor source", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitParentMissing      = fmt.Errorf("%w: hot split descendant parent is absent from the catalog", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitCreationMismatch   = fmt.Errorf("%w: hot split descendant does not match its creation checkpoint", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitCreationPending    = fmt.Errorf("%w: hot split descendant creating operation is not collected", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitJournalUnbound     = fmt.Errorf("%w: hot split descendant derivation has no operation journal", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitNotNested          = fmt.Errorf("%w: hot split root source does not opt into nested descendant roots", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitSchemaAdvanced     = fmt.Errorf("%w: hot split descendant schema advanced past its creation checkpoint", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitReplicaMoved       = fmt.Errorf("%w: hot split descendant replica is not a creation replica", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitReplicaRootMissing = fmt.Errorf("%w: hot split descendant replica node has no derived child root", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitRootCollision      = fmt.Errorf("%w: hot split descendant root is registered to another source", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitLineageDepth       = fmt.Errorf("%w: hot split descendant lineage exceeds its depth bound", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitLineageCycle       = fmt.Errorf("%w: hot split descendant lineage is cyclic", hotshard.ErrInvalidPressureCut)
	errGatewayHotSplitPathBound          = fmt.Errorf("%w: hot split descendant root exceeds its path bound", hotshard.ErrInvalidPressureCut)
)

type gatewayHotSplitOperationReader interface {
	ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error)
}

// BindOperationJournal installs the journal read handle once at startup. Like
// InstallOperationAuthorities it refuses replacement: a pending admission's
// derivation must not change authority mid-retry.
func (factory *gatewayHotSplitFactory) BindOperationJournal(reader gatewayHotSplitOperationReader) bool {
	if factory == nil || reader == nil {
		return false
	}
	factory.mu.Lock()
	defer factory.mu.Unlock()
	if factory.operations != nil {
		return false
	}
	factory.operations = reader
	return true
}

func (factory *gatewayHotSplitFactory) registeredSource(key gatewayHotSplitSourceKey) (gatewaySplitSource, bool) {
	factory.mu.RLock()
	defer factory.mu.RUnlock()
	source, found := factory.sourceVersions.get(key)
	return source, found
}

// resolveSource returns the split-source authority for one catalog
// descriptor. A registered exact version wins. Otherwise the source is derived
// on demand from committed catalog state alone: the descriptor's immutable
// split origin and creation checkpoint, its ancestors in the same snapshot,
// and the nearest registered ancestor. Nothing derived is cached, so every
// gateway and every restart computes identical bytes from (registered
// inventory, snapshot). The derived leaf then passes the unchanged startup
// validator against this snapshot; there is no second authority path.
func (factory *gatewayHotSplitFactory) resolveSource(
	ctx context.Context, catalog *gateway.Snapshot, leaf gateway.ReplicatedShardDescriptor,
) (gatewaySplitSource, error) {
	if factory == nil || ctx == nil || catalog == nil {
		return gatewaySplitSource{}, errGatewayHotSplitSourceUnregistered
	}
	if source, found := factory.sourceForDescriptor(leaf); found {
		return source, nil
	}
	if leaf.SplitOrigin == nil {
		return gatewaySplitSource{}, errGatewayHotSplitSourceUnregistered
	}
	descriptors := catalog.ReplicatedShardDescriptors()
	var lineage [gatewayMaxSplitLineageDepth]gateway.ReplicatedShardDescriptor
	depth, current := 0, leaf
	var source gatewaySplitSource
	for {
		origin := current.SplitOrigin
		if origin == nil {
			return gatewaySplitSource{}, errGatewayHotSplitParentUnregistered
		}
		if depth == len(lineage) {
			return gatewaySplitSource{}, errGatewayHotSplitLineageDepth
		}
		lineage[depth], depth = current, depth+1
		parent, found := gatewayReplicatedDescriptorForGroup(descriptors, origin.ParentGroup)
		if !found {
			return gatewaySplitSource{}, errGatewayHotSplitParentMissing
		}
		for index := 0; index < depth; index++ {
			if lineage[index].Group == parent.Group {
				return gatewaySplitSource{}, errGatewayHotSplitLineageCycle
			}
		}
		// The child was planned from the parent's schema version named by
		// its origin, which later parent schema changes do not rewrite.
		registered, found := factory.registeredSource(gatewayHotSplitSourceKey{
			Group: parent.Group, AllocationGeneration: uint64(parent.AllocationGeneration),
			SchemaGeneration: origin.SchemaGeneration, RelationManifestDigest: origin.RelationManifestDigest,
		})
		if found {
			source = registered
			break
		}
		current = parent
	}
	if !source.NestedDescendants {
		return gatewaySplitSource{}, errGatewayHotSplitNotNested
	}
	factory.mu.RLock()
	journal := factory.operations
	factory.mu.RUnlock()
	if journal == nil {
		return gatewaySplitSource{}, errGatewayHotSplitJournalUnbound
	}
	for index := depth - 1; index >= 0; index-- {
		derived, err := deriveGatewayHotSplitChildSource(ctx, journal, source, lineage[index])
		if err != nil {
			return gatewaySplitSource{}, err
		}
		source = derived
	}
	if err := gatewayHotSplitDescendantServesCreationState(source, leaf); err != nil {
		return gatewaySplitSource{}, err
	}
	validated, err := gatewayHotSplitSources(gatewayReplicaControlManifest{
		Shards: factory.shards, SplitSnapshots: factory.splitSnapshots,
		SplitSources: []gatewaySplitSource{source},
	}, catalog)
	if err != nil {
		return gatewaySplitSource{}, err
	}
	source, found := validated.get(leaf.Group)
	if !found {
		return gatewaySplitSource{}, errGatewayHotSplitSourceUnregistered
	}
	// A node directory never authorizes two groups, across registered and
	// derived sources alike.
	factory.mu.RLock()
	defer factory.mu.RUnlock()
	for i := range factory.sourceVersions.slots {
		if !factory.sourceVersions.slots[i].occupied {
			continue
		}
		key := factory.sourceVersions.slots[i].key
		registered := factory.sourceVersions.slots[i].val
		if key.Group == source.Group {
			continue
		}
		for _, left := range registered.Replicas {
			for _, right := range source.Replicas {
				if left.Node == right.Node && left.Root == right.Root {
					return gatewaySplitSource{}, errGatewayHotSplitRootCollision
				}
			}
		}
	}
	return source, nil
}

// deriveGatewayHotSplitChildSource recomputes one non-retained child's source
// from the exact parent source it was planned from and its committed origin.
// It depends only on immutable allocation fields, so an ancestor's later
// moves, cuts and schema changes do not alter its descendants' derivations.
func deriveGatewayHotSplitChildSource(
	ctx context.Context, journal gatewayHotSplitOperationReader,
	parent gatewaySplitSource, child gateway.ReplicatedShardDescriptor,
) (gatewaySplitSource, error) {
	origin := child.SplitOrigin
	creation := origin.Creation
	if parent.Group != origin.ParentGroup || parent.SchemaGeneration != origin.SchemaGeneration ||
		parent.RelationManifestDigest != origin.RelationManifestDigest {
		return gatewaySplitSource{}, errGatewayHotSplitCreationMismatch
	}
	// Convergence barrier: the creating operation's record is deleted only
	// after it is terminal, and a published child's operation ID is never
	// readmitted, so absence is monotone and check-then-act cannot race.
	if _, err := journal.ReadOperation(ctx, origin.Operation); err == nil {
		return gatewaySplitSource{}, errGatewayHotSplitCreationPending
	} else if !errors.Is(err, gateway.ErrReplicatedOperationMissing) {
		return gatewaySplitSource{}, err
	}
	group := gatewayHotSplitChildGroup(parent.Group, origin.Operation, origin.Child)
	if group != child.Group {
		return gatewaySplitSource{}, errGatewayHotSplitCreationMismatch
	}
	fence := creation.Fence
	identity, err := gatewayHotSplitChildReplicaIdentity(origin.Operation, origin.Child, 0, group,
		child.Distribution, child.Shard, child.AllocationGeneration, creation.Member,
		clusterdriver.ReplicatedAuthorityProfile{ActivePolicyGeneration: fence.ActivePolicyGeneration,
			ProtectionEpoch: fence.ProtectionEpoch, OwnershipEpoch: fence.OwnershipEpoch,
			SchemaGeneration: fence.SchemaGeneration, RoutingVersion: fence.RoutingVersion,
			RouteGeneration: fence.RouteGeneration},
		creation.Range, parent)
	if err != nil {
		return gatewaySplitSource{}, errors.Join(errGatewayHotSplitCreationMismatch, err)
	}
	digest, err := clusterdriver.ReplicatedSchemaManifest(identity.SQL, identity.Apply.Placement, parent.LocalIndexes)
	if err != nil || digest != fence.RelationManifestDigest {
		return gatewaySplitSource{}, errors.Join(errGatewayHotSplitCreationMismatch, err)
	}
	derived := gatewaySplitSource{Group: group, SchemaGeneration: fence.SchemaGeneration,
		RelationManifestDigest: digest, LogicalSchemaDigest: parent.LogicalSchemaDigest,
		Table: parent.Table, SQL: identity.SQL, LocalIndexes: cloneGatewaySplitIndexes(parent.LocalIndexes),
		Placement: identity.Apply.Placement, Template: parent.Template, NestedDescendants: true}
	for index, replica := range parent.Replicas {
		// An adopted child serves with its runtime root as member root, and
		// the shard creates that member's own children beneath it.
		root := splitcontroller.SplitChildRegistryRoot(
			splitcontroller.SplitChildRuntimeRoot(replica.Root, origin.Operation, origin.Child))
		if len(root) > gatewayMaxDescendantRootBytes {
			return gatewaySplitSource{}, errGatewayHotSplitPathBound
		}
		derived.Replicas[index] = gatewaySplitReplica{Node: replica.Node, Root: root, Snapshot: replica.Snapshot}
	}
	return derived, nil
}

// A derived source names the child's creation replicas and schema. Moved
// replicas serve from roots chosen by the move, not the nested rule, and a
// schema change replaces the machine digest; either would make a prepared
// child root or binding wrong only after admission.
func gatewayHotSplitDescendantServesCreationState(source gatewaySplitSource, leaf gateway.ReplicatedShardDescriptor) error {
	origin := leaf.SplitOrigin
	if leaf.Command.SchemaGeneration != source.SchemaGeneration ||
		leaf.Command.RelationManifestDigest != source.RelationManifestDigest {
		return errGatewayHotSplitSchemaAdvanced
	}
	for _, replica := range leaf.Replicas {
		created := -1
		for index := 0; index < len(source.Replicas); index++ {
			if replica.StoreID == gatewayHotSplitID("store", origin.Operation, origin.Child, uint8(index)) {
				created = index
				break
			}
		}
		if created < 0 {
			return errGatewayHotSplitReplicaMoved
		}
		if created == 0 && replica.Member != origin.Creation.Member {
			return errGatewayHotSplitCreationMismatch
		}
		rooted := false
		for _, candidate := range source.Replicas {
			rooted = rooted || candidate.Node == replica.Node
		}
		if !rooted {
			return errGatewayHotSplitReplicaRootMissing
		}
	}
	return nil
}

func gatewayReplicatedDescriptorForGroup(
	descriptors []gateway.ReplicatedShardDescriptor, group raftmember.GroupKey,
) (gateway.ReplicatedShardDescriptor, bool) {
	for _, descriptor := range descriptors {
		if descriptor.Group == group {
			return descriptor, true
		}
	}
	return gateway.ReplicatedShardDescriptor{}, false
}
