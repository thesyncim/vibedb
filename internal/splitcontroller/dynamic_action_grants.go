package splitcontroller

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

type shardActionGrantEntry struct {
	key   shardActionGrantKey
	grant ShardActionGrant
}

func findShardActionGrant(entries []shardActionGrantEntry, key shardActionGrantKey) (int, bool) {
	if len(entries) <= 16 {
		for i := range entries {
			if entries[i].key == key {
				return i, true
			}
		}
		return 0, false
	}
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := compareShardActionGrantKey(entries[mid].key, key)
		if c < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(entries) && entries[lo].key == key {
		return lo, true
	}
	return 0, false
}

func cloneGrantEntries(src []shardActionGrantEntry) []shardActionGrantEntry {
	if len(src) == 0 {
		return nil
	}
	dst := make([]shardActionGrantEntry, len(src))
	copy(dst, src)
	return dst
}

func upsertGrantEntry(entries []shardActionGrantEntry, key shardActionGrantKey, grant ShardActionGrant) []shardActionGrantEntry {
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := compareShardActionGrantKey(entries[mid].key, key)
		if c < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(entries) && entries[lo].key == key {
		entries[lo].grant = grant
		return entries
	}
	entries = append(entries, shardActionGrantEntry{})
	copy(entries[lo+1:], entries[lo:])
	entries[lo] = shardActionGrantEntry{key: key, grant: grant}
	return entries
}

// DynamicShardActionGrants is the bounded serving index populated only after
// PlanAdmissionInstaller has durably settled an operation. It contains no
// historical entries loaded by directory scan; gateway replay repopulates it
// after restart before actions become reachable.
type DynamicShardActionGrants struct {
	mu     sync.Mutex
	grants []shardActionGrantEntry
	snap   atomic.Pointer[[]shardActionGrantEntry]
	limit  int
}

func NewDynamicShardActionGrants(limit int) (*DynamicShardActionGrants, error) {
	if limit <= 0 || limit > AbsoluteMaxShardActionGrants {
		return nil, ErrRemoteExecution
	}
	var empty []shardActionGrantEntry
	out := &DynamicShardActionGrants{grants: make([]shardActionGrantEntry, 0, min(limit, 64)), limit: limit}
	out.snap.Store(&empty)
	return out, nil
}

// Install publishes one operation's complete local capability set atomically.
// Existing exact keys are replaced so a gateway replay can rebind freshly
// reopened local runtimes without temporarily removing authorization.
func (grants *DynamicShardActionGrants) Install(input []ShardActionGrant) error {
	if grants == nil || len(input) == 0 || len(input) > grants.limit {
		return ErrRemoteExecution
	}
	keys := make([]shardActionGrantKey, len(input))
	for index := range input {
		grant := input[index]
		if !validShardActionGrant(grant) {
			return ErrRemoteExecution
		}
		keys[index] = shardActionGrantKey{grant.Operation, grant.PlanDigest, grant.Target}
		for prior := 0; prior < index; prior++ {
			if compareShardActionGrantKey(keys[prior], keys[index]) == 0 {
				return ErrRemoteExecution
			}
		}
	}
	grants.mu.Lock()
	defer grants.mu.Unlock()
	fresh := 0
	for _, key := range keys {
		if _, found := findShardActionGrant(grants.grants, key); !found {
			fresh++
		}
	}
	if fresh > grants.limit-len(grants.grants) {
		return ErrRemoteExecution
	}
	for index, key := range keys {
		grants.grants = upsertGrantEntry(grants.grants, key, input[index])
	}
	next := cloneGrantEntries(grants.grants)
	grants.snap.Store(&next)
	return nil
}

// rebindCatalog advances only the authenticated catalog witness for an exact
// live admission. Data-plane executors and their pinned stores remain the same
// objects: rebuilding them after publication could attempt to reclaim an SQL
// stage that has already transferred ownership to a serving child runtime.
func (grants *DynamicShardActionGrants) rebindCatalog(
	operation OperationID, digest [32]byte, catalog *gateway.Snapshot, admission PlanAdmission,
) error {
	if grants == nil || operation == (OperationID{}) || digest == ([32]byte{}) || catalog == nil ||
		admission.Operation != operation || admission.PlanDigest != digest ||
		catalog.Generation() != admission.CatalogGeneration {
		return ErrRemoteExecution
	}
	grants.mu.Lock()
	defer grants.mu.Unlock()
	found := false
	for i := range grants.grants {
		if grants.grants[i].key.operation != operation || grants.grants[i].key.digest != digest {
			continue
		}
		grant := grants.grants[i].grant
		grant.Admission, grant.Catalog = admission, catalog
		if !validShardActionGrant(grant) {
			return ErrRemoteExecution
		}
		grants.grants[i].grant = grant
		found = true
	}
	if !found {
		return ErrRemoteExecution
	}
	next := cloneGrantEntries(grants.grants)
	grants.snap.Store(&next)
	return nil
}

func (grants *DynamicShardActionGrants) resolve(
	operation OperationID, digest [32]byte, target ShardActionTarget,
) (ShardActionGrant, bool) {
	if grants == nil {
		return ShardActionGrant{}, false
	}
	snapPtr := grants.snap.Load()
	if snapPtr == nil {
		return ShardActionGrant{}, false
	}
	table := *snapPtr
	if idx, found := findShardActionGrant(table, shardActionGrantKey{operation, digest, target}); found {
		return table[idx].grant, true
	}
	// A source's exact seal is already part of its admitted plan. Reuse
	// that one executor/lease only for post-seal actions, without creating
	// a duplicate lifecycle owner or accepting arbitrary later epochs.
	for i := range table {
		key := table[i].key
		candidate := table[i].grant
		if key.operation != operation || key.digest != digest || candidate.Plan == nil ||
			candidate.Actions&sourceSplitActionMask() == 0 {
			continue
		}
		source := candidate.Target
		if target.Member == 0 {
			continue
		}
		sealed := source
		sealed.Authority.OwnershipEpoch = uint64(candidate.Plan.children[candidate.Plan.retained].OwnershipEpoch)
		sealed.Authority.RoutingVersion = uint64(candidate.Plan.targetManifest.Version())
		sealed.Authority.RouteGeneration = candidate.Plan.planTargetRouteGeneration()
		if sealed == target {
			grant := candidate
			grant.Target, grant.Actions = target, candidate.Actions&sourceSealedActionMask()
			return grant, true
		}
	}
	return ShardActionGrant{}, false
}

func sourceSealedActionMask() uint16 {
	return actionBit(ActionCatchUpTail) | actionBit(ActionCertifyCutover) | actionBit(ActionPruneRetained)
}

// retire removes every capability for one exact admitted operation. Matching
// the plan digest prevents a stale terminal notification from revoking a
// replacement admission for the same operation identity.
func (grants *DynamicShardActionGrants) retire(operation OperationID, digest [32]byte) {
	if grants == nil || operation == (OperationID{}) || digest == ([32]byte{}) {
		return
	}
	grants.mu.Lock()
	kept := grants.grants[:0]
	deleted := false
	for i := range grants.grants {
		if grants.grants[i].key.operation == operation && grants.grants[i].key.digest == digest {
			deleted = true
			continue
		}
		kept = append(kept, grants.grants[i])
	}
	if deleted {
		clear(grants.grants[len(kept):])
		grants.grants = kept
		next := cloneGrantEntries(grants.grants)
		grants.snap.Store(&next)
	}
	grants.mu.Unlock()
}

type PlanAdmissionGrantFactory interface {
	BuildAdmittedShardActionGrants(
		context.Context, *gateway.Snapshot, *Plan, PlanAdmission, []*RuntimeStoreLease,
	) ([]ShardActionGrant, error)
}

// AdmittedShardExecutorActivation separates construction from publication.
// Factories may prepare bounded handles, but observation/data capabilities do
// not become reachable until the binder has atomically installed every grant.
type AdmittedShardExecutorActivation interface {
	ActivateAdmittedShardExecutor() error
	AbortAdmittedShardExecutor() error
}

// BoundPlanAdmissionBinder is the production bridge from durable admission to
// the live action dispatcher. The factory receives the already-authenticated
// Plan and may bind only local manifest-owned observers/executors.
type BoundPlanAdmissionBinder struct {
	mu          sync.Mutex
	factory     PlanAdmissionGrantFactory
	grants      *DynamicShardActionGrants
	activeIdx   bytemap.Table[uint32]
	active      []boundPlanAdmission
	leases      []leaseSlot
	registries  []registrySlot
	activations []AdmittedShardExecutorActivation
	limit       int
	closed      bool
}

type leaseSlot struct {
	lease *RuntimeStoreLease
	prev  int32
}

type registrySlot struct {
	registry *RuntimeStoreRegistry
	prev     int32
}

type boundPlanAdmission struct {
	operation         OperationID
	digest            [32]byte
	catalogGeneration uint64
	catalogDigest     [32]byte
	leaseHead         int32
	regHead           int32
	actOff            uint32
	actLen            uint32
}

func NewBoundPlanAdmissionBinder(
	factory PlanAdmissionGrantFactory,
	grants *DynamicShardActionGrants,
) (*BoundPlanAdmissionBinder, error) {
	if factory == nil || grants == nil {
		return nil, ErrRemoteExecution
	}
	return &BoundPlanAdmissionBinder{factory: factory, grants: grants}, nil
}

func (binder *BoundPlanAdmissionBinder) pushLeases(head int32, leases []*RuntimeStoreLease) int32 {
	for _, lease := range leases {
		next := int32(len(binder.leases))
		binder.leases = append(binder.leases, leaseSlot{lease: lease, prev: head})
		head = next
	}
	return head
}

func (binder *BoundPlanAdmissionBinder) pushRegistries(head int32, leases []*RuntimeStoreLease) int32 {
	for _, lease := range leases {
		if lease == nil || lease.registry == nil {
			continue
		}
		dup := false
		for cur := head; cur >= 0; cur = binder.registries[cur].prev {
			if binder.registries[cur].registry == lease.registry {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		next := int32(len(binder.registries))
		binder.registries = append(binder.registries, registrySlot{registry: lease.registry, prev: head})
		head = next
	}
	return head
}

func (binder *BoundPlanAdmissionBinder) pushActivations(grants []ShardActionGrant) (off, length uint32) {
	start := len(binder.activations)
	for index := range grants {
		if activation, ok := grants[index].Executor.(AdmittedShardExecutorActivation); ok {
			binder.activations = append(binder.activations, activation)
		}
	}
	return uint32(start), uint32(len(binder.activations) - start)
}

func (binder *BoundPlanAdmissionBinder) removeActiveLocked(idx uint32) {
	last := len(binder.active) - 1
	removedOp := binder.active[idx].operation
	binder.activeIdx.Delete(removedOp[:])
	if int(idx) != last {
		moved := binder.active[last]
		binder.active[idx] = moved
		binder.activeIdx.Put(moved.operation[:], idx)
	}
	binder.active[last] = boundPlanAdmission{}
	binder.active = binder.active[:last]
	if len(binder.active) == 0 {
		clear(binder.leases)
		binder.leases = binder.leases[:0]
		clear(binder.registries)
		binder.registries = binder.registries[:0]
		clear(binder.activations)
		binder.activations = binder.activations[:0]
		binder.activeIdx.Reset()
	}
}

func (binder *BoundPlanAdmissionBinder) BindPlanAdmission(
	ctx context.Context, catalog *gateway.Snapshot, plan *Plan,
	admission PlanAdmission, leases []*RuntimeStoreLease,
) error {
	if binder == nil || ctx == nil || catalog == nil || plan == nil ||
		plan.OperationID() != admission.Operation ||
		len(leases) == 0 {
		return ErrRemoteExecution
	}
	binder.mu.Lock()
	defer binder.mu.Unlock()
	if binder.closed {
		return ErrRemoteExecution
	}
	if binder.limit == 0 {
		binder.limit = binder.grants.limit
	}
	op := admission.Operation
	if idx, found := binder.activeIdx.Get(op[:]); found {
		current := &binder.active[idx]
		if current.digest != admission.PlanDigest ||
			admission.CatalogGeneration < current.catalogGeneration ||
			admission.CatalogGeneration == current.catalogGeneration &&
				admission.CatalogDigest != current.catalogDigest {
			return ErrRemoteExecution
		}
		if admission.CatalogGeneration == current.catalogGeneration {
			for _, lease := range leases {
				if err := lease.Release(); err != nil {
					return err
				}
			}
			return nil
		}
		if err := binder.grants.rebindCatalog(
			admission.Operation, admission.PlanDigest, catalog, admission,
		); err != nil {
			return err
		}
		current.catalogGeneration = admission.CatalogGeneration
		current.catalogDigest = admission.CatalogDigest
		current.leaseHead = binder.pushLeases(current.leaseHead, leases)
		current.regHead = binder.pushRegistries(current.regHead, leases)
		return nil
	}
	if len(binder.active) == binder.limit {
		return ErrRemoteExecution
	}
	created, err := binder.factory.BuildAdmittedShardActionGrants(ctx, catalog, plan, admission, leases)
	if err != nil || len(created) == 0 {
		return ErrRemoteExecution
	}
	for index := range created {
		grant := created[index]
		if grant.Operation != admission.Operation || grant.PlanDigest != admission.PlanDigest ||
			grant.Plan != plan {
			return ErrRemoteExecution
		}
	}
	if err = binder.grants.Install(created); err != nil {
		for index := range created {
			if activation, ok := created[index].Executor.(AdmittedShardExecutorActivation); ok {
				err = errors.Join(err, activation.AbortAdmittedShardExecutor())
			}
		}
		return err
	}
	for index := range created {
		activation, ok := created[index].Executor.(AdmittedShardExecutorActivation)
		if !ok {
			continue
		}
		if err = activation.ActivateAdmittedShardExecutor(); err != nil {
			binder.grants.retire(admission.Operation, admission.PlanDigest)
			for rollback := range created {
				if item, found := created[rollback].Executor.(AdmittedShardExecutorActivation); found {
					err = errors.Join(err, item.AbortAdmittedShardExecutor())
				}
			}
			return errors.Join(ErrRemoteExecution, err)
		}
	}
	actOff, actLen := binder.pushActivations(created)
	idx := uint32(len(binder.active))
	binder.active = append(binder.active, boundPlanAdmission{
		operation:         op,
		digest:            admission.PlanDigest,
		catalogGeneration: admission.CatalogGeneration,
		catalogDigest:     admission.CatalogDigest,
		leaseHead:         binder.pushLeases(-1, leases),
		regHead:           binder.pushRegistries(-1, leases),
		actOff:            actOff,
		actLen:            actLen,
	})
	binder.activeIdx.Put(op[:], idx)
	return nil
}

// Close revokes every memory-only action capability and releases its durable
// store pins. It does not collect operation directories: process shutdown is
// not replicated terminal authority, so replay can safely rebind them.
func (binder *BoundPlanAdmissionBinder) Close() error {
	if binder == nil {
		return nil
	}
	binder.mu.Lock()
	defer binder.mu.Unlock()
	if binder.closed {
		return nil
	}
	binder.closed = true
	var result error
	for i := range binder.active {
		current := binder.active[i]
		binder.grants.retire(current.operation, current.digest)
		for _, activation := range binder.activations[current.actOff : current.actOff+current.actLen] {
			result = errors.Join(result, activation.AbortAdmittedShardExecutor())
		}
		for cur := current.leaseHead; cur >= 0; cur = binder.leases[cur].prev {
			result = errors.Join(result, binder.leases[cur].lease.Release())
		}
	}
	clear(binder.active)
	binder.active = binder.active[:0]
	clear(binder.leases)
	binder.leases = binder.leases[:0]
	clear(binder.registries)
	binder.registries = binder.registries[:0]
	clear(binder.activations)
	binder.activations = binder.activations[:0]
	binder.activeIdx.Reset()
	return result
}

// retire releases the store pins retained by one exact admission. Release is
// attempted for every lease and is retry-safe because RuntimeStoreLease.Release
// is idempotent. The admission stays indexed when any release reports an error,
// allowing the terminal cleanup call to settle an outcome-unknown close.
func (binder *BoundPlanAdmissionBinder) retire(
	ctx context.Context, operation OperationID, digest [32]byte,
) error {
	if binder == nil || ctx == nil || operation == (OperationID{}) || digest == ([32]byte{}) {
		return ErrRemoteExecution
	}
	binder.mu.Lock()
	defer binder.mu.Unlock()
	idx, found := binder.activeIdx.Get(operation[:])
	if !found {
		return nil
	}
	current := binder.active[idx]
	if current.digest != digest {
		return ErrRemoteExecution
	}
	var releaseErr error
	for _, activation := range binder.activations[current.actOff : current.actOff+current.actLen] {
		releaseErr = errors.Join(releaseErr, activation.AbortAdmittedShardExecutor())
	}
	for cur := current.leaseHead; cur >= 0; cur = binder.leases[cur].prev {
		lease := binder.leases[cur].lease
		if lease == nil {
			releaseErr = errors.Join(releaseErr, ErrRemoteExecution)
			continue
		}
		releaseErr = errors.Join(releaseErr, lease.Release())
	}
	if releaseErr == nil {
		for cur := current.regHead; cur >= 0; cur = binder.registries[cur].prev {
			registry := binder.registries[cur].registry
			if registry == nil || registry.authority == nil {
				continue
			}
			_, releaseErr = registry.CollectTerminal(ctx, operation)
			if releaseErr != nil {
				break
			}
		}
		if releaseErr == nil {
			binder.removeActiveLocked(idx)
		}
	}
	return releaseErr
}

func (binder *BoundPlanAdmissionBinder) retireCertified(
	operation OperationID, digest [32]byte, catalogGeneration uint64,
	catalogDigest [32]byte, proof [32]byte,
) error {
	if binder == nil || operation == (OperationID{}) || digest == ([32]byte{}) ||
		catalogGeneration == 0 || catalogDigest == ([32]byte{}) || proof == ([32]byte{}) {
		return ErrRemoteExecution
	}
	binder.mu.Lock()
	defer binder.mu.Unlock()
	idx, found := binder.activeIdx.Get(operation[:])
	if !found {
		return nil
	}
	current := binder.active[idx]
	if current.digest != digest || current.catalogGeneration != catalogGeneration ||
		current.catalogDigest != catalogDigest {
		return ErrRemoteExecution
	}
	binder.grants.retire(operation, digest)
	var result error
	for _, activation := range binder.activations[current.actOff : current.actOff+current.actLen] {
		result = errors.Join(result, activation.AbortAdmittedShardExecutor())
	}
	for cur := current.leaseHead; cur >= 0; cur = binder.leases[cur].prev {
		result = errors.Join(result, binder.leases[cur].lease.Release())
	}
	if result != nil {
		return result
	}
	for cur := current.regHead; cur >= 0; cur = binder.registries[cur].prev {
		registry := binder.registries[cur].registry
		if registry == nil {
			return ErrRemoteExecution
		}
		_, result = registry.CollectCertifiedTerminal(operation, proof)
		if result != nil {
			return result
		}
	}
	binder.removeActiveLocked(idx)
	return nil
}

// validateCertifiedRetirement checks the exact live admission before any
// sibling runtime capability is revoked. An absent admission is an idempotent
// replay after terminal table; a mismatched live admission fails closed.
func (binder *BoundPlanAdmissionBinder) validateCertifiedRetirement(
	operation OperationID, digest [32]byte, catalogGeneration uint64,
	catalogDigest [32]byte, proof [32]byte,
) error {
	if binder == nil || operation == (OperationID{}) || digest == ([32]byte{}) ||
		catalogGeneration == 0 || catalogDigest == ([32]byte{}) || proof == ([32]byte{}) {
		return ErrRemoteExecution
	}
	binder.mu.Lock()
	defer binder.mu.Unlock()
	idx, found := binder.activeIdx.Get(operation[:])
	if !found {
		return nil
	}
	current := binder.active[idx]
	if current.digest != digest || current.catalogGeneration != catalogGeneration ||
		current.catalogDigest != catalogDigest {
		return ErrRemoteExecution
	}
	return nil
}

func validShardActionGrant(grant ShardActionGrant) bool {
	witnessed := validPlanAdmission(grant.Admission) && grant.Catalog != nil && len(grant.Leases) != 0 &&
		grant.Admission.Operation == grant.Operation && grant.Admission.PlanDigest == grant.PlanDigest &&
		grant.Catalog.Generation() == grant.Admission.CatalogGeneration
	return grant.Operation != (OperationID{}) && grant.PlanDigest != ([32]byte{}) &&
		grant.Target.valid() && grant.Plan != nil && (grant.Observer != nil || witnessed) && grant.Executor != nil &&
		grant.Actions != 0 && grant.Actions&^uint16((1<<uint(ActionComplete))-1) == 0 &&
		grant.Plan.OperationID() == grant.Operation
}
