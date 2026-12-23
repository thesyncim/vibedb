package splitcontroller

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/splitartifact"
)

type dynamicSplitDataEntry struct {
	history      ReceiptHistory
	plan         *Plan
	planDigest   [32]byte
	source       *LocalSourceActions
	sourceLease  *RuntimeStoreLease
	children     [autosplit.MaxSplitChildren]TailStreamApplyTarget
	childLeases  [autosplit.MaxSplitChildren]*RuntimeStoreLease
	childCleanup [autosplit.MaxSplitChildren]func() error
	sourceNodes  []rafttransport.NodeID
}

// DynamicSplitData is the bounded data-plane registry populated by durable
// PlanAdmission binding. It serves immutable artifacts and tail application
// only for exact live operations; terminal cleanup removes the whole entry.
type DynamicSplitData struct {
	mu      sync.Mutex
	entries map[OperationID]*dynamicSplitDataEntry
	snap    atomic.Pointer[map[OperationID]*dynamicSplitDataEntry]
	limit   int
}

func NewDynamicSplitData(limit int) (*DynamicSplitData, error) {
	if limit <= 0 || limit > AbsoluteMaxShardActionGrants {
		return nil, ErrRemoteExecution
	}
	entries := make(map[OperationID]*dynamicSplitDataEntry, min(limit, 64))
	registry := &DynamicSplitData{entries: entries, limit: limit}
	registry.snap.Store(&entries)
	return registry, nil
}

func (registry *DynamicSplitData) InstallSource(
	plan *Plan, digest [32]byte, lease *RuntimeStoreLease, actions *LocalSourceActions,
	sourceNodes []rafttransport.NodeID, history ReceiptHistory,
) error {
	if registry == nil || plan == nil || digest == ([32]byte{}) || lease == nil || actions == nil ||
		len(sourceNodes) == 0 || len(sourceNodes) > 8 {
		return ErrRemoteExecution
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	entry, err := registry.entryCloneLocked(plan, digest)
	if err != nil {
		return err
	}
	if entry.source != nil && (entry.source != actions || entry.sourceLease != lease) {
		return ErrRemoteExecution
	}
	entry.source, entry.sourceLease, entry.history = actions, lease, history
	entry.sourceNodes = slices.Clone(sourceNodes)
	registry.entries[plan.OperationID()] = entry
	next := maps.Clone(registry.entries)
	registry.snap.Store(&next)
	return nil
}

func (registry *DynamicSplitData) InstallChildTarget(
	plan *Plan, digest [32]byte, child uint8, lease *RuntimeStoreLease, actions TailStreamApplyTarget,
) error {
	return registry.InstallChildTargetWithCleanup(plan, digest, child, lease, actions, nil)
}

func (registry *DynamicSplitData) InstallChildTargetWithCleanup(
	plan *Plan, digest [32]byte, child uint8, lease *RuntimeStoreLease,
	actions TailStreamApplyTarget, cleanup func() error,
) error {
	if registry == nil || plan == nil || digest == ([32]byte{}) || lease == nil || actions == nil ||
		!plan.validNonRetainedChild(child) {
		return ErrRemoteExecution
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	entry, err := registry.entryCloneLocked(plan, digest)
	if err != nil {
		return err
	}
	if entry.children[child] != nil &&
		(entry.children[child] != actions || entry.childLeases[child] != lease) {
		return ErrRemoteExecution
	}
	if entry.childCleanup[child] != nil && cleanup != nil {
		return ErrRemoteExecution
	}
	entry.children[child], entry.childLeases[child], entry.childCleanup[child] = actions, lease, cleanup
	registry.entries[plan.OperationID()] = entry
	next := maps.Clone(registry.entries)
	registry.snap.Store(&next)
	return nil
}

func (registry *DynamicSplitData) entryCloneLocked(plan *Plan, digest [32]byte) (*dynamicSplitDataEntry, error) {
	if existing := registry.entries[plan.OperationID()]; existing != nil {
		if existing.plan != plan || existing.planDigest != digest {
			return nil, ErrRemoteExecution
		}
		clone := *existing
		if existing.sourceNodes != nil {
			clone.sourceNodes = slices.Clone(existing.sourceNodes)
		}
		return &clone, nil
	}
	if len(registry.entries) == registry.limit {
		return nil, ErrRuntimeRegistryCapacity
	}
	return &dynamicSplitDataEntry{plan: plan, planDigest: digest}, nil
}

func (registry *DynamicSplitData) loadEntry(operation OperationID) *dynamicSplitDataEntry {
	if snapPtr := registry.snap.Load(); snapPtr != nil {
		return (*snapPtr)[operation]
	}
	return nil
}

func (registry *DynamicSplitData) OpenSplitArtifact(
	ctx context.Context, identity splitartifact.Identity,
) (splitartifact.Artifact, error) {
	if registry == nil || ctx == nil || !identity.Valid() {
		return nil, ErrRemoteExecution
	}
	entry := registry.loadEntry(OperationID(identity.Operation))
	if entry == nil || entry.source == nil || entry.sourceLease == nil {
		return nil, ErrRemoteExecution
	}
	plan, actions, lease := entry.plan, entry.source, entry.sourceLease
	artifacts, err := loadObservedArtifacts(lease)
	if err != nil || artifacts == nil || int(identity.Child) >= len(artifacts.Children) {
		return nil, errors.Join(ErrRemoteExecution, err)
	}
	want, err := splitartifact.NewIdentity(identity.Operation, artifacts.Children[identity.Child])
	if err != nil || want != identity {
		return nil, errors.Join(ErrRemoteExecution, err)
	}
	return actions.OpenChildArtifact(plan, *artifacts, identity.Child)
}

func (registry *DynamicSplitData) ResolveSplitTail(
	ctx context.Context, operation OperationID, child uint8,
) (TailStreamResolvedTarget, error) {
	if registry == nil || ctx == nil {
		return TailStreamResolvedTarget{}, ErrTailStreamControl
	}
	entry := registry.loadEntry(operation)
	if entry == nil || child >= uint8(len(entry.children)) || entry.children[child] == nil ||
		entry.childLeases[child] == nil {
		return TailStreamResolvedTarget{}, ErrTailStreamControl
	}
	plan, actions, lease := entry.plan, entry.children[child], entry.childLeases[child]
	artifacts, err := loadObservedArtifacts(lease)
	if err != nil || artifacts == nil {
		return TailStreamResolvedTarget{}, errors.Join(ErrTailStreamControl, err)
	}
	target, ok := plan.Target(child)
	if !ok || plan.partitioner.ValidateChildArtifactSet(*artifacts) != nil {
		return TailStreamResolvedTarget{}, ErrTailStreamControl
	}
	return TailStreamResolvedTarget{
		Operation: plan.OperationID(), Partitioner: plan.partitioner,
		Manifest: artifacts.Children[child],
		TrustDomain: rafttransport.TrustDomain{
			ClusterID: target.WAL.ClusterID, ClusterIncarnation: target.WAL.ClusterIncarnation,
		},
		Target: actions,
	}, nil
}

func (registry *DynamicSplitData) AuthorizeArtifact(
	peer rafttransport.PeerIdentity, identity splitartifact.Identity,
) bool {
	if registry == nil {
		return false
	}
	entry := registry.loadEntry(OperationID(identity.Operation))
	if entry == nil || identity.PlanDigest != entry.plan.partitioner.Digest() {
		return false
	}
	target, ok := entry.plan.Target(identity.Child)
	if !ok || peer.TrustDomain != (rafttransport.TrustDomain{
		ClusterID: target.WAL.ClusterID, ClusterIncarnation: target.WAL.ClusterIncarnation,
	}) {
		return false
	}
	for _, replica := range target.Replicas {
		if replica.Node == peer.Node {
			return true
		}
	}
	return false
}

func (registry *DynamicSplitData) AuthorizeTail(
	peer rafttransport.PeerIdentity, binding rangesplit.TailStreamBinding,
) bool {
	if registry == nil {
		return false
	}
	entry := registry.loadEntry(OperationID(binding.Operation))
	if entry == nil || binding.PlanDigest != entry.plan.partitioner.Digest() {
		return false
	}
	target, ok := entry.plan.Target(binding.Child)
	if !ok || peer.TrustDomain != (rafttransport.TrustDomain{
		ClusterID: target.WAL.ClusterID, ClusterIncarnation: target.WAL.ClusterIncarnation,
	}) {
		return false
	}
	for _, node := range entry.sourceNodes {
		if node == peer.Node {
			return true
		}
	}
	return false
}

func (registry *DynamicSplitData) retireTerminal(ctx context.Context, operation OperationID, digest [32]byte) error {
	if registry == nil {
		return nil
	}
	var source *LocalSourceActions
	var plan *Plan
	if entry := registry.loadEntry(operation); entry != nil && entry.planDigest == digest {
		source, plan = entry.source, entry.plan
	}
	// The split completed only after its capture retirement committed on the
	// source group, so terminal retirement only reclaims this replica's backlog.
	for source != nil && plan != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		done, err := source.ReclaimRetiredCapture(plan, defaultCaptureReclaimBatchLimit)
		if err != nil {
			return err
		}
		if done {
			break
		}
	}
	return registry.retire(operation, digest)
}

func (registry *DynamicSplitData) retire(operation OperationID, digest [32]byte) error {
	if registry == nil {
		return nil
	}
	var cleanup [autosplit.MaxSplitChildren]func() error
	registry.mu.Lock()
	if entry := registry.entries[operation]; entry != nil && entry.planDigest == digest {
		cleanup = entry.childCleanup
		delete(registry.entries, operation)
		next := maps.Clone(registry.entries)
		registry.snap.Store(&next)
	}
	registry.mu.Unlock()
	var result error
	for _, closeChild := range cleanup {
		if closeChild != nil {
			result = errors.Join(result, closeChild())
		}
	}
	return result
}

// RevokeLocal removes one non-terminal process-local data binding. Durable
// state and store leases remain controlled by admission replay/retirement.
func (registry *DynamicSplitData) RevokeLocal(operation OperationID, digest [32]byte) error {
	return registry.retire(operation, digest)
}

// Close removes all process-local data capabilities and settles every child
// stage owner. It grants no terminal authority and leaves durable operation
// state intact for admission replay after restart.
func (registry *DynamicSplitData) Close() error {
	if registry == nil {
		return nil
	}
	var cleanup []func() error
	registry.mu.Lock()
	for operation, entry := range registry.entries {
		for _, closeChild := range entry.childCleanup {
			if closeChild != nil {
				cleanup = append(cleanup, closeChild)
			}
		}
		delete(registry.entries, operation)
	}
	empty := map[OperationID]*dynamicSplitDataEntry{}
	registry.snap.Store(&empty)
	registry.mu.Unlock()
	var result error
	for _, closeChild := range cleanup {
		result = errors.Join(result, closeChild())
	}
	return result
}

var _ splitartifact.Source = (*DynamicSplitData)(nil)
var _ TailStreamTargetResolver = (*DynamicSplitData)(nil)
