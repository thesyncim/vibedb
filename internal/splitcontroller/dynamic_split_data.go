package splitcontroller

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/splitartifact"
)

type dynamicSplitDataEntry struct {
	history         ReceiptHistory
	plan            *Plan
	planDigest      [32]byte
	source          *LocalSourceActions
	sourceLease     *RuntimeStoreLease
	children        [autosplit.MaxSplitChildren]TailStreamApplyTarget
	childLeases     [autosplit.MaxSplitChildren]*RuntimeStoreLease
	childCleanup    [autosplit.MaxSplitChildren]func() error
	sourceNodes     [8]rafttransport.NodeID
	sourceNodeCount uint8
}

type dynamicSplitDataSlot struct {
	operation OperationID
	entry     *dynamicSplitDataEntry
}

func findDynamicSplitData(slots []dynamicSplitDataSlot, operation OperationID) int {
	for i := range slots {
		if slots[i].operation == operation {
			return i
		}
	}
	return -1
}

func cloneDynamicSplitDataSlots(src []dynamicSplitDataSlot) []dynamicSplitDataSlot {
	if len(src) == 0 {
		return nil
	}
	dst := make([]dynamicSplitDataSlot, len(src))
	copy(dst, src)
	return dst
}

// DynamicSplitData is the bounded data-plane registry populated by durable
// PlanAdmission binding. It serves immutable artifacts and tail application
// only for exact live operations; terminal cleanup removes the whole entry.
type DynamicSplitData struct {
	mu      sync.Mutex
	entries []dynamicSplitDataSlot
	snap    atomic.Pointer[[]dynamicSplitDataSlot]
	limit   int
}

func NewDynamicSplitData(limit int) (*DynamicSplitData, error) {
	if limit <= 0 || limit > AbsoluteMaxShardActionGrants {
		return nil, ErrRemoteExecution
	}
	var empty []dynamicSplitDataSlot
	registry := &DynamicSplitData{entries: make([]dynamicSplitDataSlot, 0, min(limit, 64)), limit: limit}
	registry.snap.Store(&empty)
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
	entry, idx, err := registry.entryCloneLocked(plan, digest)
	if err != nil {
		return err
	}
	if entry.source != nil && (entry.source != actions || entry.sourceLease != lease) {
		return ErrRemoteExecution
	}
	entry.source, entry.sourceLease, entry.history = actions, lease, history
	entry.sourceNodeCount = uint8(len(sourceNodes))
	copy(entry.sourceNodes[:], sourceNodes)
	if idx >= 0 {
		registry.entries[idx].entry = entry
	} else {
		registry.entries = append(registry.entries, dynamicSplitDataSlot{operation: plan.OperationID(), entry: entry})
	}
	next := cloneDynamicSplitDataSlots(registry.entries)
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
	entry, idx, err := registry.entryCloneLocked(plan, digest)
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
	if idx >= 0 {
		registry.entries[idx].entry = entry
	} else {
		registry.entries = append(registry.entries, dynamicSplitDataSlot{operation: plan.OperationID(), entry: entry})
	}
	next := cloneDynamicSplitDataSlots(registry.entries)
	registry.snap.Store(&next)
	return nil
}

func (registry *DynamicSplitData) entryCloneLocked(plan *Plan, digest [32]byte) (*dynamicSplitDataEntry, int, error) {
	if idx := findDynamicSplitData(registry.entries, plan.OperationID()); idx >= 0 {
		existing := registry.entries[idx].entry
		if existing.plan != plan || existing.planDigest != digest {
			return nil, -1, ErrRemoteExecution
		}
		clone := *existing
		return &clone, idx, nil
	}
	if len(registry.entries) == registry.limit {
		return nil, -1, ErrRuntimeRegistryCapacity
	}
	return &dynamicSplitDataEntry{plan: plan, planDigest: digest}, -1, nil
}

func (registry *DynamicSplitData) loadEntry(operation OperationID) *dynamicSplitDataEntry {
	if snapPtr := registry.snap.Load(); snapPtr != nil {
		if idx := findDynamicSplitData(*snapPtr, operation); idx >= 0 {
			return (*snapPtr)[idx].entry
		}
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
	artifacts, err := lease.loadObservedArtifacts()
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
	artifacts, err := lease.loadObservedArtifacts()
	if err != nil || artifacts == nil {
		return TailStreamResolvedTarget{}, errors.Join(ErrTailStreamControl, err)
	}
	target, ok := plan.Target(child)
	if !ok || plan.partitioner.ValidateChildArtifactSet(*artifacts) != nil {
		return TailStreamResolvedTarget{}, ErrTailStreamControl
	}
	return TailStreamResolvedTarget{
		Operation: plan.OperationID(), Partitioner: plan.partitioner,
		Manifest:    artifacts.Children[child],
		TrustDomain: trustDomainFromChildTarget(target),
		Target:      actions,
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
	if !ok || peer.TrustDomain != trustDomainFromChildTarget(target) {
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
	if !ok || peer.TrustDomain != trustDomainFromChildTarget(target) {
		return false
	}
	for i := uint8(0); i < entry.sourceNodeCount; i++ {
		if entry.sourceNodes[i] == peer.Node {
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
	if idx := findDynamicSplitData(registry.entries, operation); idx >= 0 {
		if entry := registry.entries[idx].entry; entry != nil && entry.planDigest == digest {
			cleanup = entry.childCleanup
			last := len(registry.entries) - 1
			registry.entries[idx] = registry.entries[last]
			registry.entries[last] = dynamicSplitDataSlot{}
			registry.entries = registry.entries[:last]
			next := cloneDynamicSplitDataSlots(registry.entries)
			registry.snap.Store(&next)
		}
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
	for i := range registry.entries {
		entry := registry.entries[i].entry
		for _, closeChild := range entry.childCleanup {
			if closeChild != nil {
				cleanup = append(cleanup, closeChild)
			}
		}
	}
	clear(registry.entries)
	registry.entries = registry.entries[:0]
	var empty []dynamicSplitDataSlot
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
