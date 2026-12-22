// Package raftserve provides a bounded proposal waiter and result settlement
// safe point. It does not provide a listener, authentication, leader routing,
// gateway integration, or a complete serving protocol.
package raftserve

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

const (
	AbsoluteMaxOutstandingIdentities         = 65536
	AbsoluteMaxOutstandingAttempts           = 65536
	AbsoluteMaxWaiters                       = 65536
	AbsoluteMaxAttemptsPerIdentity           = 64
	AbsoluteMaxRetainedCompletionBytes int64 = 128 << 20

	tenantSlotBytes              = replication.MaxIdentityBytes
	completionSlotBytes          = replicatedstate.MaxCompletionEnvelopeBytes
	maxRegistryShards            = 64
	minShardedGroups             = 16
	minIdentitiesPerShard        = 32
	minPositionShardedIdentities = 512
	// maxRegistryRefusalSlots bounds the per-shard advisory MutationRefusal
	// sidecar slab without inflating entryRecord, attemptRecord, or waiterRecord.
	maxRegistryRefusalSlots = 64
	// maxRegistryReturnDocSlots bounds the per-shard lazy ReturnDocs sidecar
	// slab (16 x 8 KiB = 128 KiB hard cap per shard, zero pointers inside slots).
	maxRegistryReturnDocSlots = 16
)

type refusalSidecarSlot struct {
	entry      uint32
	generation uint64
	length     uint8
	data       [raftmodel.MaxNormalApplyRefusalBytes]byte
}

type returnDocSidecarSlot struct {
	entry      uint32
	generation uint64
	length     uint16
	data       [raftmodel.MaxNormalApplyReturnDocsBytes]byte
}

const noIndex = ^uint32(0)

var (
	ErrInvalidLimits              = errors.New("raftserve: invalid registry limits")
	ErrRegistryClosed             = errors.New("raftserve: registry is closed")
	ErrGroupCapacity              = errors.New("raftserve: outstanding group capacity reached")
	ErrIdentityCapacity           = errors.New("raftserve: outstanding identity capacity reached")
	ErrAttemptCapacity            = errors.New("raftserve: outstanding attempt capacity reached")
	ErrWaiterCapacity             = errors.New("raftserve: waiter capacity reached")
	ErrAttemptsPerIdentity        = errors.New("raftserve: attempts per identity capacity reached")
	ErrCommandGroupMismatch       = errors.New("raftserve: command belongs to another group")
	ErrWaiterClosed               = errors.New("raftserve: waiter is closed")
	ErrWaiterPending              = errors.New("raftserve: waiter result is pending")
	ErrWaiterBusy                 = errors.New("raftserve: waiter already has a blocking claimant")
	ErrWaitContext                = errors.New("raftserve: wait context is required")
	ErrCompletionDestinationSmall = errors.New("raftserve: completion destination is too small")
	ErrSettlementRange            = errors.New("raftserve: invalid applied settlement range")
	ErrSettlementResult           = errors.New("raftserve: invalid applied settlement result")
	ErrRegistryCorrupt            = errors.New("raftserve: registry invariant failure")
	ErrGenerationExhausted        = errors.New("raftserve: registry generation exhausted")
	ErrSourceOwnerClaimed         = errors.New("raftserve: applied source already has a live owner")
	ErrSourceOwnerMismatch        = errors.New("raftserve: applied source owner mismatch")
	ErrSourceOwnersLive           = errors.New("raftserve: applied source owners are still live")
	ErrProposalRefused            = errors.New("raftserve: proposal refused before local core admission")
)

var nextRegistryID atomic.Uint64

func allocateRegistryID() (uint64, error) {
	for {
		current := nextRegistryID.Load()
		if current == math.MaxUint64 {
			return 0, ErrGenerationExhausted
		}
		if nextRegistryID.CompareAndSwap(current, current+1) {
			return current + 1, nil
		}
	}
}

// Limits fixes every retained registry dimension. All fields are required.
type Limits struct {
	MaxGroups                  int
	MaxOutstandingIdentities   int
	MaxOutstandingAttempts     int
	MaxWaiters                 int
	MaxAttemptsPerIdentity     int
	MaxRetainedCompletionBytes int64
}

// Stats is a detached view of live and fixed-capacity registry storage.
type Stats struct {
	OutstandingGroups       int
	OutstandingIdentities   int
	OutstandingAttempts     int
	Waiters                 int
	RetainedCompletionBytes int
	PeakIdentities          int
	PeakGroups              int
	PeakAttempts            int
	PeakWaiters             int
	PeakCompletionBytes     int
	IdentityCapacity        int
	AttemptCapacity         int
	WaiterCapacity          int
	TableCapacity           int
	GroupCapacity           int
	GroupTableCapacity      int
	PendingGroups           int
	PendingAdmittedAttempts int
	LiveSourceOwners        int
	TenantArenaBytes        int
	CompletionArenaBytes    int
	LastLookupProbes        int
	PeakLookupProbes        int
}

type tableState uint8

const (
	tableEmpty tableState = iota
	tableOccupied
)

type positionSlot struct {
	hash       uint64
	entry      uint32
	generation uint64
	state      tableState
}

type pendingGroupSlot struct {
	group                raftmember.GroupKey
	hash                 uint64
	allocationGeneration uint64
	memberID             uint64
	storeID              [16]byte
	nodeIncarnation      uint64
	ownerEpoch           uint64
	identityCount        uint32
	pendingAttempts      uint32
	entryHead            uint32
	pendingHead          uint32
	lifecycleAttempts    uint32
	state                tableState
}

type entryRecord struct {
	position          requestPosition
	fingerprint       replication.Digest
	logical           [32]byte
	generation        uint64
	completionApplied uint64
	freeOrGroupNext   uint32
	groupPrevious     uint32
	attemptHead       uint32
	tableSlot         uint32
	attemptCount      uint16
	tenantLen         uint16
	completionLen     uint16
	active            bool
}

type attemptState uint8

const (
	attemptPending attemptState = iota + 1
	attemptSettling
	attemptComplete
)

type attemptFlags uint8

const (
	attemptHasCompletion attemptFlags = 1 << iota
	attemptLifecyclePending
	attemptAdmitted
	attemptSettlementPinned
	attemptActive
)

type attemptRecord struct {
	digest            [32]byte
	generation        uint64
	ownerEpoch        uint64
	appliedIndex      uint64
	freeOrPendingNext uint32
	next              uint32
	waiterHead        uint32
	entry             uint32
	entryGeneration   uint64
	waiterCount       uint32
	outcome           OutcomeCode
	state             attemptState
	flags             attemptFlags
	pendingPrevious   uint32
	entryPrevious     uint32
}

func (attempt *attemptRecord) hasFlag(flag attemptFlags) bool {
	return attempt.flags&flag != 0
}

func (attempt *attemptRecord) setFlag(flag attemptFlags) {
	attempt.flags |= flag
}

func (attempt *attemptRecord) clearFlag(flag attemptFlags) {
	attempt.flags &^= flag
}

type waiterRecord struct {
	wake              chan struct{}
	generation        uint64
	freeNext          uint32
	previous          uint32
	next              uint32
	attempt           uint32
	attemptGeneration uint64
	blocking          bool
	releasePending    bool
	active            bool
}

// ProposalEnqueuer is the serialized tracked Host ingress used after registry
// reservation. multiraft.Host implements it.
type ProposalEnqueuer interface {
	EnqueueTrackedProposal(
		raftmember.GroupKey,
		[]byte,
		multiraft.ProposalToken,
	) error
}

type paddedRegistryShard struct {
	registry Registry
	_        [64]byte
}

// Registry owns bounded waiter identities for one or more serialized Host
// lanes. Live Hosts sharing a Registry must own disjoint GroupKeys. Replacing a
// GroupKey owner requires fencing old ingress, terminating and closing the old
// Host, and releasing its exact registry/epoch capability before replacement
// admission. Cancellation, waiting, result copying, ownership, and settlement
// are synchronized.
type Registry struct {
	mu             sync.Mutex
	_              [56]byte // keep mu and settleMu on distinct cache lines
	settleMu       sync.Mutex
	limits         Limits
	seed           maphash.Seed
	hashMask       uint64
	registryID     uint64
	nextOwnerEpoch uint64

	shardSeed       maphash.Seed
	shardMask       uint64
	shards          []paddedRegistryShard
	shardByPosition bool

	table             []positionSlot
	groupTable        []pendingGroupSlot
	entries           []entryRecord
	attempts          []attemptRecord
	waiters           []waiterRecord
	tenantArena       []byte
	completionArena   []byte
	settlementScratch []byte
	settlementWork    *settlementWorkspace
	settlementLookup  raftmember.AppliedBatchCompletionWorkspace

	refusalSlots   [maxRegistryRefusalSlots]refusalSidecarSlot
	refusalCount   int
	returnDocSlots *[maxRegistryReturnDocSlots]returnDocSidecarSlot
	returnDocCount int

	freeEntry   uint32
	freeAttempt uint32
	freeWaiter  uint32
	stats       Stats
	failure     error
	closed      bool
}

func chooseRegistryShardCount(limits Limits) int {
	if limits.MaxGroups < minShardedGroups {
		return 1
	}
	shards := maxRegistryShards
	for shards > 1 {
		perIdentities := limits.MaxOutstandingIdentities / shards
		perAttempts := limits.MaxOutstandingAttempts / shards
		perWaiters := limits.MaxWaiters / shards
		perCompletion := limits.MaxRetainedCompletionBytes / int64(shards)
		if limits.MaxGroups >= shards &&
			perIdentities >= minIdentitiesPerShard &&
			perAttempts >= perIdentities &&
			perAttempts >= limits.MaxAttemptsPerIdentity &&
			perWaiters >= perIdentities &&
			int64(perIdentities)*int64(completionSlotBytes) <= perCompletion {
			return shards
		}
		shards >>= 1
	}
	return 1
}

func choosePositionShardCount(limits Limits) int {
	if limits.MaxGroups >= minShardedGroups || limits.MaxOutstandingIdentities < minPositionShardedIdentities {
		return 1
	}
	shards := maxRegistryShards
	for shards > 1 {
		perIdentities := limits.MaxOutstandingIdentities / shards
		perAttempts := limits.MaxOutstandingAttempts / shards
		perWaiters := limits.MaxWaiters / shards
		perCompletion := limits.MaxRetainedCompletionBytes / int64(shards)
		if perIdentities >= minIdentitiesPerShard &&
			perAttempts >= perIdentities &&
			perAttempts >= limits.MaxAttemptsPerIdentity &&
			perWaiters >= perIdentities &&
			int64(perIdentities)*int64(completionSlotBytes) <= perCompletion {
			return shards
		}
		shards >>= 1
	}
	return 1
}

func positionShardLimitsForIndex(limits Limits, shards, index int) Limits {
	s := shardLimitsForIndex(limits, shards, index)
	// Every group can have entries in every position sub-shard.
	s.MaxGroups = limits.MaxGroups
	return s
}

func shardLimitsForIndex(limits Limits, shards, index int) Limits {
	perGroups := min(limits.MaxGroups, max(16, (limits.MaxGroups/shards)*2))
	perIdentities := limits.MaxOutstandingIdentities / shards
	if index < limits.MaxOutstandingIdentities%shards {
		perIdentities++
	}
	perAttempts := limits.MaxOutstandingAttempts / shards
	if index < limits.MaxOutstandingAttempts%shards {
		perAttempts++
	}
	perWaiters := limits.MaxWaiters / shards
	if index < limits.MaxWaiters%shards {
		perWaiters++
	}
	perCompletion := limits.MaxRetainedCompletionBytes / int64(shards)
	if int64(index) < limits.MaxRetainedCompletionBytes%int64(shards) {
		perCompletion++
	}
	if needed := int64(perIdentities) * int64(completionSlotBytes); perCompletion < needed {
		perCompletion = needed
	}
	return Limits{
		MaxGroups:                  perGroups,
		MaxOutstandingIdentities:   perIdentities,
		MaxOutstandingAttempts:     perAttempts,
		MaxWaiters:                 perWaiters,
		MaxAttemptsPerIdentity:     limits.MaxAttemptsPerIdentity,
		MaxRetainedCompletionBytes: perCompletion,
	}
}

func initRegistryState(
	registry *Registry,
	limits Limits,
	registryID uint64,
	completionBytes int,
	tenantBytes int,
	tableSize int,
	groupTableSize int,
) {
	registry.limits = limits
	registry.seed = maphash.MakeSeed()
	registry.hashMask = math.MaxUint64
	registry.registryID = registryID
	registry.table = make([]positionSlot, tableSize)
	registry.groupTable = make([]pendingGroupSlot, groupTableSize)
	registry.entries = make([]entryRecord, limits.MaxOutstandingIdentities)
	registry.attempts = make([]attemptRecord, limits.MaxOutstandingAttempts)
	registry.waiters = make([]waiterRecord, limits.MaxWaiters)
	registry.tenantArena = make([]byte, tenantBytes)
	registry.completionArena = make([]byte, completionBytes)
	registry.settlementScratch = make([]byte, completionSlotBytes)
	registry.settlementWork = &settlementWorkspace{}
	registry.freeEntry = 0
	registry.freeAttempt = 0
	registry.freeWaiter = 0
	for index := range registry.entries {
		registry.entries[index].freeOrGroupNext = nextFree(index, len(registry.entries))
		registry.entries[index].groupPrevious = noIndex
		registry.entries[index].attemptHead = noIndex
		registry.entries[index].tableSlot = noIndex
	}
	for index := range registry.attempts {
		registry.attempts[index].freeOrPendingNext = nextFree(index, len(registry.attempts))
		registry.attempts[index].next = noIndex
		registry.attempts[index].waiterHead = noIndex
		registry.attempts[index].entry = noIndex
		registry.attempts[index].pendingPrevious = noIndex
		registry.attempts[index].entryPrevious = noIndex
	}
	for index := range registry.waiters {
		registry.waiters[index].freeNext = nextFree(index, len(registry.waiters))
		registry.waiters[index].previous = noIndex
		registry.waiters[index].next = noIndex
		registry.waiters[index].attempt = noIndex
		registry.waiters[index].wake = make(chan struct{}, 1)
	}
	registry.stats.IdentityCapacity = len(registry.entries)
	registry.stats.AttemptCapacity = len(registry.attempts)
	registry.stats.WaiterCapacity = len(registry.waiters)
	registry.stats.TableCapacity = len(registry.table)
	registry.stats.GroupCapacity = limits.MaxGroups
	registry.stats.GroupTableCapacity = len(registry.groupTable)
	registry.stats.TenantArenaBytes = len(registry.tenantArena)
	registry.stats.CompletionArenaBytes = len(registry.completionArena)
}

func (registry *Registry) shardForGroup(group raftmember.GroupKey) *Registry {
	if len(registry.shards) == 0 {
		return registry
	}
	hash := hashGroup(registry.shardSeed, group)
	return &registry.shards[hash&registry.shardMask].registry
}

func (registry *Registry) settleOwnedAppliedBatchSharded(
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
	batch raftmember.AppliedBatch,
) error {
	if registry == nil {
		return ErrRegistryClosed
	}
	if registry.shardByPosition {
		return settleAppliedBatchPositionSharded(registry, batch, token, true)
	}
	return registry.shardForGroup(owner.Group).settleOwnedAppliedBatch(owner, token, batch)
}

// NewRegistry allocates every retained table, identity byte, completion byte,
// and waiter wake channel before any proposal can be registered.
func NewRegistry(limits Limits) (*Registry, error) {
	completionBytes, tenantBytes, tableSize, groupTableSize, err := validateLimits(limits)
	if err != nil {
		return nil, err
	}
	registryID, err := allocateRegistryID()
	if err != nil {
		return nil, err
	}
	shardCount := chooseRegistryShardCount(limits)
	byPosition := false
	if shardCount == 1 {
		if posCount := choosePositionShardCount(limits); posCount > 1 {
			shardCount = posCount
			byPosition = true
		}
	}
	if shardCount == 1 {
		registry := &Registry{}
		initRegistryState(
			registry, limits, registryID,
			completionBytes, tenantBytes, tableSize, groupTableSize,
		)
		return registry, nil
	}
	type validatedShardPlan struct {
		limits     Limits
		completion int
		tenant     int
		table      int
		groupTable int
	}
	var plans [maxRegistryShards]validatedShardPlan
	for index := 0; index < shardCount; index++ {
		var sLimits Limits
		if byPosition {
			sLimits = positionShardLimitsForIndex(limits, shardCount, index)
		} else {
			sLimits = shardLimitsForIndex(limits, shardCount, index)
		}
		sComp, sTenant, sTable, sGroupTable, err := validateLimits(sLimits)
		if err != nil {
			registry := &Registry{}
			initRegistryState(
				registry, limits, registryID,
				completionBytes, tenantBytes, tableSize, groupTableSize,
			)
			return registry, nil
		}
		plans[index] = validatedShardPlan{
			limits:     sLimits,
			completion: sComp,
			tenant:     sTenant,
			table:      sTable,
			groupTable: sGroupTable,
		}
	}
	registry := &Registry{
		limits:          limits,
		seed:            maphash.MakeSeed(),
		hashMask:        math.MaxUint64,
		registryID:      registryID,
		shardSeed:       maphash.MakeSeed(),
		shardMask:       uint64(shardCount - 1),
		shards:          make([]paddedRegistryShard, shardCount),
		shardByPosition: byPosition,
	}
	for index := range registry.shards {
		plan := plans[index]
		initRegistryState(
			&registry.shards[index].registry, plan.limits, registryID,
			plan.completion, plan.tenant, plan.table, plan.groupTable,
		)
	}
	return registry, nil
}

func validateLimits(limits Limits) (
	completionBytes int,
	tenantBytes int,
	tableSize int,
	groupTableSize int,
	err error,
) {
	if limits.MaxGroups <= 0 || limits.MaxGroups > multiraft.AbsoluteMaxGroups ||
		limits.MaxOutstandingIdentities <= 0 ||
		limits.MaxOutstandingIdentities > AbsoluteMaxOutstandingIdentities ||
		limits.MaxOutstandingAttempts < limits.MaxOutstandingIdentities ||
		limits.MaxOutstandingAttempts > AbsoluteMaxOutstandingAttempts ||
		limits.MaxWaiters < limits.MaxOutstandingIdentities ||
		limits.MaxWaiters > AbsoluteMaxWaiters ||
		limits.MaxAttemptsPerIdentity <= 0 ||
		limits.MaxAttemptsPerIdentity > AbsoluteMaxAttemptsPerIdentity ||
		limits.MaxOutstandingAttempts < limits.MaxAttemptsPerIdentity ||
		limits.MaxRetainedCompletionBytes <= 0 ||
		limits.MaxRetainedCompletionBytes > AbsoluteMaxRetainedCompletionBytes {
		return 0, 0, 0, 0, ErrInvalidLimits
	}
	completion64 := int64(limits.MaxOutstandingIdentities) * int64(completionSlotBytes)
	tenant64 := int64(limits.MaxOutstandingIdentities) * int64(tenantSlotBytes)
	maxInt := int64(^uint(0) >> 1)
	if completion64 > limits.MaxRetainedCompletionBytes ||
		completion64 > maxInt || tenant64 > maxInt {
		return 0, 0, 0, 0, ErrInvalidLimits
	}
	tableSize = 1
	for tableSize < limits.MaxOutstandingIdentities*2 {
		tableSize <<= 1
	}
	groupTableSize = 1
	for groupTableSize < limits.MaxGroups*2 {
		groupTableSize <<= 1
	}
	return int(completion64), int(tenant64), tableSize, groupTableSize, nil
}

func nextFree(index, count int) uint32 {
	if index+1 >= count {
		return noIndex
	}
	return uint32(index + 1)
}

// Enqueue validates and reserves one exact command attempt before Host queue
// admission. Exact repeats share an attempt and do not amplify the Raft log.
// A changed acknowledgement or mutable fence creates a distinct attempt and is
// enqueued once while sharing the logical result identity. The selected Host
// must be the sole live owner of the group across every Host sharing this
// Registry; an old owner must be fenced, terminated, and closed before
// replacement admission.
func (registry *Registry) Enqueue(
	host ProposalEnqueuer,
	group raftmember.GroupKey,
	data []byte,
) (Waiter, error) {
	if registry == nil {
		return Waiter{}, ErrRegistryClosed
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			if host == nil {
				return Waiter{}, multiraft.ErrHostClosed
			}
			identity, err := openCommandIdentity(group, data)
			if err != nil {
				return Waiter{}, err
			}
			shardIdx := uint32(hashPosition(registry.shardSeed, identity.position, identity.tenant) & registry.shardMask)
			return registry.shards[shardIdx].registry.enqueueWithIdentity(host, group, data, identity, shardIdx, true)
		}
		return registry.shardForGroup(group).Enqueue(host, group, data)
	}
	if host == nil {
		return Waiter{}, multiraft.ErrHostClosed
	}
	identity, err := openCommandIdentity(group, data)
	if err != nil {
		return Waiter{}, err
	}
	return registry.enqueueWithIdentity(host, group, data, identity, 0, false)
}

func (registry *Registry) enqueueWithIdentity(
	host ProposalEnqueuer,
	group raftmember.GroupKey,
	data []byte,
	identity commandIdentity,
	shardIdx uint32,
	packShard bool,
) (Waiter, error) {
	registry.mu.Lock()
	waiter, token, enqueue, err := registry.registerLocked(identity)
	registry.mu.Unlock()
	if err != nil || !enqueue {
		return waiter, err
	}
	pt := token.proposalToken()
	if packShard {
		pt[0] |= uint64(shardIdx) << 32
	}
	if err := host.EnqueueTrackedProposal(group, data, pt); err != nil {
		registry.mu.Lock()
		registry.rollbackRegistrationLocked(token)
		registry.mu.Unlock()
		return Waiter{}, err
	}
	return waiter, nil
}

type registrationToken struct {
	entry             uint32
	entryGeneration   uint64
	attempt           uint32
	attemptGeneration uint64
	waiter            uint32
	waiterGeneration  uint64
}

func (token registrationToken) proposalToken() multiraft.ProposalToken {
	return multiraft.ProposalToken{
		uint64(token.entry), token.entryGeneration,
		uint64(token.attempt), token.attemptGeneration,
	}
}

func (registry *Registry) registerLocked(
	identity commandIdentity,
) (Waiter, registrationToken, bool, error) {
	if registry == nil || registry.closed {
		return Waiter{}, registrationToken{}, false, ErrRegistryClosed
	}
	if registry.failure != nil {
		return Waiter{}, registrationToken{}, false, registry.failure
	}
	hash := hashPosition(registry.seed, identity.position, identity.tenant) & registry.hashMask
	entryIndex, tableIndex, found, err := registry.findEntryLocked(identity, hash)
	if err != nil {
		if errors.Is(err, ErrRegistryCorrupt) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(err)
		}
		return Waiter{}, registrationToken{}, false, err
	}
	if found {
		entry := &registry.entries[entryIndex]
		if entry.fingerprint != identity.fingerprint || entry.logical != identity.logical {
			return Waiter{}, registrationToken{}, false, &replicatedstate.RequestConflictError{
				Key: identity.position.sessionDigest,
			}
		}
		ownerEpoch, sourceErr := registry.groupOwnerEpochLocked(identity.position.group)
		if sourceErr != nil {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(sourceErr)
		}
		attemptIndex, ok, findErr := registry.findAttemptLocked(
			entry, identity.attempt, ownerEpoch,
		)
		if findErr != nil {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(findErr)
		}
		if ok {
			waiterIndex, waiterGeneration, allocErr := registry.allocateWaiterLocked(attemptIndex)
			if allocErr != nil {
				return Waiter{}, registrationToken{}, false, allocErr
			}
			return Waiter{
				registry: registry, index: waiterIndex, generation: waiterGeneration,
			}, registrationToken{}, false, nil
		}
		if int(entry.attemptCount) >= registry.limits.MaxAttemptsPerIdentity {
			return Waiter{}, registrationToken{}, false, ErrAttemptsPerIdentity
		}
		attemptIndex, attemptGeneration, allocErr := registry.allocateAttemptLocked(
			entryIndex, ownerEpoch,
		)
		if allocErr != nil {
			return Waiter{}, registrationToken{}, false, allocErr
		}
		attempt := &registry.attempts[attemptIndex]
		attempt.digest = identity.attempt
		waiterIndex, waiterGeneration, allocErr := registry.allocateWaiterLocked(attemptIndex)
		if allocErr != nil {
			if !registry.finishAttemptLifecycleLocked(attempt) {
				return Waiter{}, registrationToken{}, false, registry.corruptLocked(
					errors.New("failed waiter allocation lost attempt lifecycle"),
				)
			}
			if !registry.removeAttemptLocked(attemptIndex) {
				return Waiter{}, registrationToken{}, false, registry.failure
			}
			return Waiter{}, registrationToken{}, false, allocErr
		}
		token := registrationToken{
			entry: entryIndex, entryGeneration: entry.generation,
			attempt: attemptIndex, attemptGeneration: attemptGeneration,
			waiter: waiterIndex, waiterGeneration: waiterGeneration,
		}
		return Waiter{
			registry: registry, index: waiterIndex, generation: waiterGeneration,
		}, token, true, nil
	}
	if registry.freeEntry == noIndex {
		if registry.stats.OutstandingIdentities != len(registry.entries) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(
				errors.New("identity free list ended before capacity"),
			)
		}
		return Waiter{}, registrationToken{}, false, ErrIdentityCapacity
	}
	if registry.freeAttempt == noIndex {
		if registry.stats.OutstandingAttempts != len(registry.attempts) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(
				errors.New("attempt free list ended before capacity"),
			)
		}
		return Waiter{}, registrationToken{}, false, ErrAttemptCapacity
	}
	if registry.freeWaiter == noIndex {
		if registry.stats.Waiters != len(registry.waiters) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(
				errors.New("waiter free list ended before capacity"),
			)
		}
		return Waiter{}, registrationToken{}, false, ErrWaiterCapacity
	}
	groupIndex, retainErr := registry.retainGroupIdentityLocked(identity.position.group)
	if retainErr != nil {
		if errors.Is(retainErr, ErrRegistryCorrupt) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(retainErr)
		}
		return Waiter{}, registrationToken{}, false, retainErr
	}
	entryIndex, entryGeneration, allocErr := registry.allocateEntryLocked(
		identity, hash, tableIndex, groupIndex,
	)
	if allocErr != nil {
		if !registry.releaseGroupIdentityLocked(identity.position.group) {
			registry.poisonLocked(errors.New("new identity lost its group capacity record"))
		}
		return Waiter{}, registrationToken{}, false, allocErr
	}
	ownerEpoch := registry.groupTable[groupIndex].ownerEpoch
	attemptIndex, attemptGeneration, allocErr := registry.allocateAttemptLocked(
		entryIndex, ownerEpoch,
	)
	if allocErr != nil {
		if !registry.removeEntryLocked(entryIndex) {
			return Waiter{}, registrationToken{}, false, registry.failure
		}
		return Waiter{}, registrationToken{}, false, allocErr
	}
	registry.attempts[attemptIndex].digest = identity.attempt
	waiterIndex, waiterGeneration, allocErr := registry.allocateWaiterLocked(attemptIndex)
	if allocErr != nil {
		if !registry.finishAttemptLifecycleLocked(&registry.attempts[attemptIndex]) {
			return Waiter{}, registrationToken{}, false, registry.corruptLocked(
				errors.New("failed waiter allocation lost new attempt lifecycle"),
			)
		}
		if !registry.removeAttemptLocked(attemptIndex) {
			return Waiter{}, registrationToken{}, false, registry.failure
		}
		return Waiter{}, registrationToken{}, false, allocErr
	}
	token := registrationToken{
		entry: entryIndex, entryGeneration: entryGeneration,
		attempt: attemptIndex, attemptGeneration: attemptGeneration,
		waiter: waiterIndex, waiterGeneration: waiterGeneration,
	}
	return Waiter{
		registry: registry, index: waiterIndex, generation: waiterGeneration,
	}, token, true, nil
}

func (registry *Registry) rollbackRegistrationLocked(token registrationToken) {
	if int(token.attempt) >= len(registry.attempts) ||
		int(token.entry) >= len(registry.entries) {
		return
	}
	attempt := &registry.attempts[token.attempt]
	entry := &registry.entries[token.entry]
	if !attempt.hasFlag(attemptActive) || attempt.generation != token.attemptGeneration ||
		attempt.entry != token.entry || !entry.active ||
		entry.generation != token.entryGeneration ||
		!attempt.hasFlag(attemptLifecyclePending) || attempt.hasFlag(attemptAdmitted) {
		return
	}
	if attempt.state != attemptPending && attempt.state != attemptSettling &&
		attempt.state != attemptComplete {
		registry.poisonLocked(errors.New("rollback found invalid proposal lifecycle state"))
		return
	}
	if !registry.finishAttemptLifecycleLocked(attempt) {
		registry.poisonLocked(errors.New("rollback lost proposal lifecycle count"))
		return
	}
	if int(token.waiter) < len(registry.waiters) {
		waiter := &registry.waiters[token.waiter]
		if waiter.active && waiter.generation == token.waiterGeneration {
			if !registry.releaseWaiterLocked(token.waiter) {
				return
			}
		}
	}
	if attempt.hasFlag(attemptActive) && attempt.generation == token.attemptGeneration {
		switch attempt.state {
		case attemptPending:
			if attempt.waiterCount == 0 {
				registry.removeAttemptLocked(token.attempt)
				return
			}
			attempt.outcome = OutcomeProposalRefused
			attempt.state = attemptComplete
			if !registry.signalAttemptLocked(token.attempt, attempt) {
				return
			}
		case attemptSettling:
			attempt.outcome = OutcomeProposalRefused
		case attemptComplete:
			if attempt.waiterCount == 0 && registry.attemptRemovableLocked(attempt) {
				registry.removeAttemptLocked(token.attempt)
			}
		}
	}
}

func (registry *Registry) settleProposalAdmission(
	admission multiraft.ProposalAdmission,
) {
	if registry == nil {
		return
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			shardIdx := admission.Token[0] >> 32
			if shardIdx >= uint64(len(registry.shards)) {
				return
			}
			admission.Token[0] = uint64(uint32(admission.Token[0]))
			registry.shards[shardIdx].registry.settleProposalAdmission(admission)
			return
		}
		registry.shardForGroup(admission.Group).settleProposalAdmission(admission)
		return
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed || registry.failure != nil {
		return
	}
	ownerEpoch, sourceErr := registry.validateCallbackSourceLocked(
		admission.Group, admission.SourceOwner, admission.SourceToken,
	)
	if sourceErr != nil {
		registry.poisonLocked(errors.Join(errors.New("proposal admission source"), sourceErr))
		return
	}
	entryIndex := uint32(admission.Token[0])
	entryGeneration := admission.Token[1]
	attemptIndex := uint32(admission.Token[2])
	attemptGeneration := admission.Token[3]
	if admission.Token == (multiraft.ProposalToken{}) ||
		uint64(entryIndex) != admission.Token[0] ||
		uint64(attemptIndex) != admission.Token[2] ||
		admission.Admitted == (admission.Cause != nil) {
		registry.poisonLocked(errors.New("malformed proposal lifecycle admission"))
		return
	}
	if int(attemptIndex) >= len(registry.attempts) ||
		int(entryIndex) >= len(registry.entries) {
		registry.poisonLocked(errors.New("unknown proposal lifecycle token"))
		return
	}
	attempt := &registry.attempts[attemptIndex]
	entry := &registry.entries[entryIndex]
	if !attempt.hasFlag(attemptActive) || attempt.generation != attemptGeneration ||
		attempt.entry != entryIndex || !entry.active || entry.generation != entryGeneration ||
		entry.position.group != admission.Group ||
		!attempt.hasFlag(attemptLifecyclePending) {
		registry.poisonLocked(errors.New("stale or duplicate proposal lifecycle token"))
		return
	}
	if !registry.finishAttemptLifecycleLocked(attempt) {
		registry.poisonLocked(errors.New("proposal admission lost lifecycle count"))
		return
	}
	if admission.Admitted {
		switch attempt.state {
		case attemptPending, attemptSettling:
			if attempt.ownerEpoch != ownerEpoch {
				registry.poisonLocked(errors.New("admitted proposal changed source epoch"))
				return
			}
			if !registry.linkGroupPendingAttemptLocked(attemptIndex) {
				registry.poisonLocked(errors.New("admitted proposal has no group capacity record"))
				return
			}
		case attemptComplete:
		default:
			registry.poisonLocked(errors.New("proposal admission found an invalid attempt state"))
			return
		}
		if attempt.waiterCount == 0 && registry.attemptRemovableLocked(attempt) {
			if !registry.removeAttemptLocked(attemptIndex) {
				return
			}
		}
		return
	}
	if attempt.state == attemptComplete {
		if attempt.waiterCount == 0 && registry.attemptRemovableLocked(attempt) {
			if !registry.removeAttemptLocked(attemptIndex) {
				return
			}
		}
		return
	}
	if attempt.hasFlag(attemptAdmitted) ||
		(attempt.state != attemptPending && attempt.state != attemptSettling) {
		registry.poisonLocked(errors.New("proposal refusal after local admission"))
		return
	}
	attempt.outcome = OutcomeProposalRefused
	if errors.Is(admission.Cause, raftmodel.ErrNotLeader) {
		attempt.outcome = OutcomeNotLeader
	} else if errors.Is(admission.Cause, nodemem.ErrRaftMemory) {
		attempt.outcome = OutcomeMemoryPressure
	} else if deterministic, known := outcomeCode(admission.Cause); known {
		attempt.outcome = deterministic
	}
	if attempt.state == attemptSettling {
		return
	}
	attempt.state = attemptComplete
	if !registry.signalAttemptLocked(attemptIndex, attempt) {
		return
	}
	if attempt.waiterCount == 0 {
		registry.removeAttemptLocked(attemptIndex)
	}
}

// TerminateGroup resolves every admitted pending attempt whose local apply path
// ended at one closed infrastructure boundary. The caller must linearize the
// boundary after fencing old Host ingress, then close the old Host before any
// replacement owner admits the GroupKey.
func (registry *Registry) TerminateGroup(
	group raftmember.GroupKey,
	reason multiraft.ProposalGroupTerminationReason,
) error {
	if registry == nil {
		return ErrRegistryClosed
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			var firstErr error
			for i := range registry.shards {
				if err := registry.shards[i].registry.TerminateGroup(group, reason); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			return firstErr
		}
		return registry.shardForGroup(group).TerminateGroup(group, reason)
	}
	registry.settleMu.Lock()
	defer registry.settleMu.Unlock()
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return ErrRegistryClosed
	}
	if registry.failure != nil {
		return registry.failure
	}
	if groupIndex, found, findErr := registry.findGroupLocked(group); findErr != nil {
		return findErr
	} else if found && registry.groupTable[groupIndex].ownerEpoch != 0 {
		return ErrSourceOwnerMismatch
	}
	err := registry.terminateGroupLocked(group, reason)
	if err != nil && errors.Is(err, ErrRegistryCorrupt) {
		return registry.corruptLocked(err)
	}
	return err
}

func (registry *Registry) settleProposalGroupTermination(
	termination multiraft.ProposalGroupTermination,
) {
	if registry == nil {
		return
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			for i := range registry.shards {
				registry.shards[i].registry.settleProposalGroupTermination(termination)
			}
			return
		}
		registry.shardForGroup(termination.Group).settleProposalGroupTermination(termination)
		return
	}
	registry.settleMu.Lock()
	defer registry.settleMu.Unlock()
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed || registry.failure != nil {
		return
	}
	if _, err := registry.validateCallbackSourceLocked(
		termination.Group, termination.SourceOwner, termination.SourceToken,
	); err != nil {
		registry.poisonLocked(errors.Join(errors.New("proposal group termination source"), err))
		return
	}
	if err := registry.terminateGroupLocked(
		termination.Group, termination.Reason,
	); err != nil {
		registry.poisonLocked(err)
	}
}

func (registry *Registry) terminateGroupLocked(
	group raftmember.GroupKey,
	reason multiraft.ProposalGroupTerminationReason,
) error {
	if group == (raftmember.GroupKey{}) {
		return errors.New("invalid proposal group termination identity")
	}
	outcome := OutcomeProposalAbandoned
	switch reason {
	case multiraft.ProposalGroupLeadershipLost:
		outcome = OutcomeNotLeader
	case multiraft.ProposalGroupRemoved,
		multiraft.ProposalGroupFaulted,
		multiraft.ProposalHostClosed:
	case 0:
		return errors.New("invalid proposal group termination reason")
	default:
		return errors.New("unknown proposal group termination reason")
	}
	groupIndex, found, groupErr := registry.findGroupLocked(group)
	if groupErr != nil {
		return groupErr
	}
	if !found {
		return nil
	}
	groupRecord := &registry.groupTable[groupIndex]
	if int(groupRecord.identityCount) > registry.stats.OutstandingIdentities ||
		int(groupRecord.identityCount) > registry.limits.MaxOutstandingIdentities ||
		(groupRecord.pendingAttempts == 0) != (groupRecord.pendingHead == noIndex) {
		return ErrRegistryCorrupt
	}
	if groupRecord.pendingAttempts == 0 {
		return nil
	}
	if groupRecord.identityCount == 0 || groupRecord.entryHead == noIndex ||
		groupRecord.pendingHead == noIndex ||
		registry.stats.PendingGroups <= 0 || registry.stats.PendingGroups > registry.limits.MaxGroups ||
		registry.stats.PendingAdmittedAttempts < int(groupRecord.pendingAttempts) {
		return ErrRegistryCorrupt
	}
	visited := uint32(0)
	previous := noIndex
	for attemptIndex := groupRecord.pendingHead; attemptIndex != noIndex; {
		if visited >= groupRecord.pendingAttempts || int(attemptIndex) >= len(registry.attempts) {
			return ErrRegistryCorrupt
		}
		attempt := &registry.attempts[attemptIndex]
		if !attempt.hasFlag(attemptActive) || !attempt.hasFlag(attemptAdmitted) ||
			attempt.hasFlag(attemptLifecyclePending) ||
			attempt.hasFlag(attemptSettlementPinned) ||
			attempt.state != attemptPending || attempt.ownerEpoch != groupRecord.ownerEpoch ||
			attempt.pendingPrevious != previous || int(attempt.entry) >= len(registry.entries) ||
			!registry.validateAttemptWaitersLocked(attemptIndex, attempt) {
			return ErrRegistryCorrupt
		}
		entry := &registry.entries[attempt.entry]
		if !entry.active || entry.generation != attempt.entryGeneration ||
			entry.position.group != group {
			return ErrRegistryCorrupt
		}
		if attempt.waiterCount == 0 &&
			(!registry.validateAttemptEntryLinksLocked(attemptIndex, attempt) ||
				registry.stats.OutstandingAttempts <= 0 ||
				registry.stats.OutstandingAttempts > len(registry.attempts) ||
				(registry.freeAttempt != noIndex &&
					(int(registry.freeAttempt) >= len(registry.attempts) ||
						registry.attempts[registry.freeAttempt].hasFlag(attemptActive)))) {
			return ErrRegistryCorrupt
		}
		visited++
		previous = attemptIndex
		attemptIndex = attempt.freeOrPendingNext
	}
	if visited != groupRecord.pendingAttempts {
		return ErrRegistryCorrupt
	}
	reapHead := noIndex
	attemptIndex := groupRecord.pendingHead
	for remaining := visited; remaining != 0; remaining-- {
		attempt := &registry.attempts[attemptIndex]
		next := attempt.freeOrPendingNext
		if !registry.unlinkGroupPendingAttemptAtLocked(groupIndex, attemptIndex) {
			return ErrRegistryCorrupt
		}
		attempt.outcome = outcome
		attempt.state = attemptComplete
		if !registry.signalAttemptLocked(attemptIndex, attempt) {
			return registry.failure
		}
		if attempt.waiterCount == 0 {
			attempt.freeOrPendingNext = reapHead
			reapHead = attemptIndex
		}
		attemptIndex = next
	}
	if attemptIndex != noIndex {
		return ErrRegistryCorrupt
	}
	for reapHead != noIndex {
		attempt := &registry.attempts[reapHead]
		next := attempt.freeOrPendingNext
		attempt.freeOrPendingNext = noIndex
		if !registry.removeAttemptLocked(reapHead) {
			return registry.failure
		}
		reapHead = next
	}
	return nil
}

func (registry *Registry) poisonLocked(cause error) {
	if registry == nil || registry.failure != nil || registry.closed {
		return
	}
	registry.failure = errors.Join(ErrRegistryCorrupt, cause)
	for index := range registry.waiters {
		if registry.waiters[index].active {
			notify(registry.waiters[index].wake)
		}
	}
}

func (registry *Registry) corruptLocked(cause error) error {
	registry.poisonLocked(cause)
	if registry.failure != nil {
		return registry.failure
	}
	return errors.Join(ErrRegistryCorrupt, cause)
}

func (registry *Registry) findEntryLocked(
	identity commandIdentity,
	hash uint64,
) (entry uint32, table uint32, found bool, err error) {
	mask := uint64(len(registry.table) - 1)
	probes := 0
	defer func() {
		registry.stats.LastLookupProbes = probes
		registry.stats.PeakLookupProbes = max(registry.stats.PeakLookupProbes, probes)
	}()
	for offset := uint64(0); offset < uint64(len(registry.table)); offset++ {
		probes++
		index := uint32((hash + offset) & mask)
		slot := &registry.table[index]
		switch slot.state {
		case tableEmpty:
			return noIndex, index, false, nil
		case tableOccupied:
			if int(slot.entry) >= len(registry.entries) {
				return noIndex, noIndex, false, ErrRegistryCorrupt
			}
			candidate := &registry.entries[slot.entry]
			if !candidate.active || candidate.generation != slot.generation ||
				candidate.tableSlot != index ||
				int(candidate.tenantLen) > tenantSlotBytes ||
				int(candidate.completionLen) > completionSlotBytes ||
				candidate.position.group == (raftmember.GroupKey{}) ||
				(candidate.attemptCount == 0) != (candidate.attemptHead == noIndex) {
				return noIndex, noIndex, false, ErrRegistryCorrupt
			}
			if slot.hash == hash && registry.entryPositionEqual(slot.entry, candidate, identity) {
				return slot.entry, index, true, nil
			}
		default:
			return noIndex, noIndex, false, ErrRegistryCorrupt
		}
	}
	return noIndex, noIndex, false, ErrIdentityCapacity
}

func (registry *Registry) findGroupLocked(
	group raftmember.GroupKey,
) (uint32, bool, error) {
	hash := hashGroup(registry.seed, group) & registry.hashMask
	mask := uint64(len(registry.groupTable) - 1)
	for offset := uint64(0); offset < uint64(len(registry.groupTable)); offset++ {
		index := uint32((hash + offset) & mask)
		slot := &registry.groupTable[index]
		switch slot.state {
		case tableEmpty:
			return index, false, nil
		case tableOccupied:
			if slot.hash == hash && slot.group == group {
				return index, true, nil
			}
		default:
			return noIndex, false, ErrRegistryCorrupt
		}
	}
	return noIndex, false, ErrGroupCapacity
}

func (registry *Registry) groupOwnerEpochLocked(group raftmember.GroupKey) (uint64, error) {
	index, found, err := registry.findGroupLocked(group)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, ErrRegistryCorrupt
	}
	slot := &registry.groupTable[index]
	if slot.identityCount == 0 || slot.entryHead == noIndex {
		return 0, ErrRegistryCorrupt
	}
	return slot.ownerEpoch, nil
}

func (registry *Registry) finishAttemptLifecycleLocked(attempt *attemptRecord) bool {
	if attempt == nil || !attempt.hasFlag(attemptActive) ||
		!attempt.hasFlag(attemptLifecyclePending) ||
		int(attempt.entry) >= len(registry.entries) {
		return false
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration {
		return false
	}
	groupIndex, found, err := registry.findGroupLocked(entry.position.group)
	if err != nil || !found {
		return false
	}
	slot := &registry.groupTable[groupIndex]
	if slot.lifecycleAttempts == 0 || slot.identityCount == 0 ||
		slot.ownerEpoch != attempt.ownerEpoch {
		return false
	}
	slot.lifecycleAttempts--
	attempt.clearFlag(attemptLifecyclePending)
	return true
}

func (registry *Registry) retainGroupIdentityLocked(
	group raftmember.GroupKey,
) (uint32, error) {
	if group == (raftmember.GroupKey{}) {
		return noIndex, ErrRegistryCorrupt
	}
	if registry.stats.OutstandingGroups < 0 ||
		registry.stats.OutstandingGroups > registry.limits.MaxGroups ||
		registry.stats.OutstandingIdentities < 0 ||
		registry.stats.OutstandingIdentities > len(registry.entries) {
		return noIndex, ErrRegistryCorrupt
	}
	index, found, err := registry.findGroupLocked(group)
	if err != nil {
		return noIndex, err
	}
	if found {
		slot := &registry.groupTable[index]
		if registry.stats.OutstandingGroups == 0 ||
			int(slot.identityCount) > registry.stats.OutstandingIdentities ||
			slot.identityCount >= uint32(registry.limits.MaxOutstandingIdentities) ||
			(slot.identityCount == 0 && slot.ownerEpoch == 0) ||
			(slot.identityCount == 0) != (slot.entryHead == noIndex) ||
			(slot.pendingAttempts == 0) != (slot.pendingHead == noIndex) ||
			(slot.identityCount == 0 && slot.lifecycleAttempts != 0) ||
			int(slot.lifecycleAttempts) > registry.stats.OutstandingAttempts {
			return noIndex, ErrRegistryCorrupt
		}
		slot.identityCount++
		return index, nil
	}
	if registry.stats.OutstandingGroups >= registry.limits.MaxGroups {
		return noIndex, ErrGroupCapacity
	}
	hash := hashGroup(registry.seed, group) & registry.hashMask
	registry.groupTable[index] = pendingGroupSlot{
		group: group, hash: hash, identityCount: 1,
		entryHead: noIndex, pendingHead: noIndex, state: tableOccupied,
	}
	registry.stats.OutstandingGroups++
	registry.stats.PeakGroups = max(
		registry.stats.PeakGroups,
		registry.stats.OutstandingGroups,
	)
	return index, nil
}

func (registry *Registry) releaseGroupIdentityLocked(
	group raftmember.GroupKey,
) bool {
	if registry.stats.OutstandingGroups <= 0 ||
		registry.stats.OutstandingGroups > registry.limits.MaxGroups {
		return false
	}
	index, found, err := registry.findGroupLocked(group)
	if err != nil || !found {
		return false
	}
	slot := &registry.groupTable[index]
	if slot.identityCount == 0 ||
		slot.identityCount > uint32(registry.limits.MaxOutstandingIdentities) {
		return false
	}
	if slot.identityCount == 1 &&
		(slot.pendingAttempts != 0 || slot.pendingHead != noIndex ||
			slot.lifecycleAttempts != 0 || slot.entryHead != noIndex) {
		return false
	}
	if slot.identityCount > 1 && slot.entryHead == noIndex {
		return false
	}
	slot.identityCount--
	if slot.identityCount != 0 {
		return true
	}
	if slot.ownerEpoch != 0 {
		return true
	}
	if !registry.deleteGroupSlotLocked(index) {
		return false
	}
	registry.stats.OutstandingGroups--
	return true
}

func validAppliedSourceOwner(owner raftmember.AppliedSourceOwner) bool {
	return owner.Group != (raftmember.GroupKey{}) && owner.AllocationGeneration != 0 &&
		owner.MemberID != 0 && owner.StoreID != ([16]byte{}) && owner.NodeIncarnation != 0
}

func groupSlotOwner(slot *pendingGroupSlot) raftmember.AppliedSourceOwner {
	if slot == nil || slot.ownerEpoch == 0 {
		return raftmember.AppliedSourceOwner{}
	}
	return raftmember.AppliedSourceOwner{
		Group: slot.group, AllocationGeneration: slot.allocationGeneration,
		MemberID: slot.memberID, StoreID: slot.storeID,
		NodeIncarnation: slot.nodeIncarnation,
	}
}

func (registry *Registry) validateSourceOwnerLocked(
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
) (uint32, error) {
	if !validAppliedSourceOwner(owner) || token.RegistryID == 0 || token.OwnerEpoch == 0 ||
		token.RegistryID != registry.registryID {
		return noIndex, ErrSourceOwnerMismatch
	}
	index, found, err := registry.findGroupLocked(owner.Group)
	if err != nil {
		return noIndex, err
	}
	if !found {
		return noIndex, ErrSourceOwnerMismatch
	}
	slot := &registry.groupTable[index]
	if slot.ownerEpoch != token.OwnerEpoch || groupSlotOwner(slot) != owner {
		return noIndex, ErrSourceOwnerMismatch
	}
	return index, nil
}

func (registry *Registry) validateCallbackSourceLocked(
	group raftmember.GroupKey,
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
) (uint64, error) {
	if owner == (raftmember.AppliedSourceOwner{}) &&
		token == (raftmember.AppliedSourceToken{}) {
		if group == (raftmember.GroupKey{}) {
			return 0, ErrSourceOwnerMismatch
		}
		index, found, err := registry.findGroupLocked(group)
		if err != nil {
			return 0, err
		}
		if found && registry.groupTable[index].ownerEpoch != 0 {
			return 0, ErrSourceOwnerMismatch
		}
		return 0, nil
	}
	if owner.Group != group {
		return 0, ErrSourceOwnerMismatch
	}
	if _, err := registry.validateSourceOwnerLocked(owner, token); err != nil {
		return 0, err
	}
	return token.OwnerEpoch, nil
}

func (registry *Registry) claimAppliedSource(
	owner raftmember.AppliedSourceOwner,
) (raftmember.AppliedSourceToken, error) {
	if registry == nil {
		return raftmember.AppliedSourceToken{}, ErrRegistryClosed
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			return registry.claimAppliedSourcePositionSharded(owner)
		}
		return registry.shardForGroup(owner.Group).claimAppliedSource(owner)
	}
	return registry.claimAppliedSourceWithEpoch(owner, 0)
}

func (registry *Registry) claimAppliedSourcePositionSharded(
	owner raftmember.AppliedSourceOwner,
) (raftmember.AppliedSourceToken, error) {
	if !validAppliedSourceOwner(owner) {
		return raftmember.AppliedSourceToken{}, ErrSourceOwnerMismatch
	}
	registry.mu.Lock()
	if registry.nextOwnerEpoch == math.MaxUint64 {
		registry.mu.Unlock()
		return raftmember.AppliedSourceToken{}, ErrGenerationExhausted
	}
	registry.nextOwnerEpoch++
	epoch := registry.nextOwnerEpoch
	registry.mu.Unlock()
	token := raftmember.AppliedSourceToken{RegistryID: registry.registryID, OwnerEpoch: epoch}
	for i := range registry.shards {
		if _, err := registry.shards[i].registry.claimAppliedSourceWithEpoch(owner, epoch); err != nil {
			for j := i - 1; j >= 0; j-- {
				_ = registry.shards[j].registry.releaseAppliedSource(owner, token)
			}
			return raftmember.AppliedSourceToken{}, err
		}
	}
	return token, nil
}

func (registry *Registry) claimAppliedSourceWithEpoch(
	owner raftmember.AppliedSourceOwner,
	fixedEpoch uint64,
) (raftmember.AppliedSourceToken, error) {
	if !validAppliedSourceOwner(owner) {
		return raftmember.AppliedSourceToken{}, ErrSourceOwnerMismatch
	}
	registry.settleMu.Lock()
	defer registry.settleMu.Unlock()
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return raftmember.AppliedSourceToken{}, ErrRegistryClosed
	}
	if registry.failure != nil {
		return raftmember.AppliedSourceToken{}, registry.failure
	}
	index, found, err := registry.findGroupLocked(owner.Group)
	if err != nil {
		return raftmember.AppliedSourceToken{}, err
	}
	if found {
		slot := &registry.groupTable[index]
		if slot.ownerEpoch != 0 {
			return raftmember.AppliedSourceToken{}, ErrSourceOwnerClaimed
		}
		if slot.pendingAttempts != 0 || slot.pendingHead != noIndex ||
			slot.lifecycleAttempts != 0 {
			return raftmember.AppliedSourceToken{}, ErrSourceOwnersLive
		}
		if slot.identityCount == 0 || slot.entryHead == noIndex ||
			registry.stats.OutstandingGroups <= 0 {
			return raftmember.AppliedSourceToken{}, registry.corruptLocked(
				errors.New("source claim found an ownerless empty group slot"),
			)
		}
	} else {
		if registry.stats.OutstandingGroups >= registry.limits.MaxGroups {
			return raftmember.AppliedSourceToken{}, ErrGroupCapacity
		}
		registry.groupTable[index] = pendingGroupSlot{
			group: owner.Group, hash: hashGroup(registry.seed, owner.Group) & registry.hashMask,
			entryHead: noIndex, pendingHead: noIndex, state: tableOccupied,
		}
		registry.stats.OutstandingGroups++
		registry.stats.PeakGroups = max(registry.stats.PeakGroups, registry.stats.OutstandingGroups)
	}
	var epoch uint64
	if fixedEpoch != 0 {
		epoch = fixedEpoch
		if registry.nextOwnerEpoch < epoch {
			registry.nextOwnerEpoch = epoch
		}
	} else {
		if registry.nextOwnerEpoch == math.MaxUint64 {
			if !found && !registry.deleteGroupSlotLocked(index) {
				return raftmember.AppliedSourceToken{}, registry.failure
			}
			if !found {
				registry.stats.OutstandingGroups--
			}
			return raftmember.AppliedSourceToken{}, ErrGenerationExhausted
		}
		registry.nextOwnerEpoch++
		epoch = registry.nextOwnerEpoch
	}
	slot := &registry.groupTable[index]
	slot.allocationGeneration = owner.AllocationGeneration
	slot.memberID = owner.MemberID
	slot.storeID = owner.StoreID
	slot.nodeIncarnation = owner.NodeIncarnation
	slot.ownerEpoch = epoch
	registry.stats.LiveSourceOwners++
	return raftmember.AppliedSourceToken{
		RegistryID: registry.registryID, OwnerEpoch: slot.ownerEpoch,
	}, nil
}

func (registry *Registry) releaseAppliedSource(
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
) error {
	if registry == nil {
		return ErrRegistryClosed
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			var firstErr error
			for i := range registry.shards {
				if err := registry.shards[i].registry.releaseAppliedSource(owner, token); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			return firstErr
		}
		return registry.shardForGroup(owner.Group).releaseAppliedSource(owner, token)
	}
	registry.settleMu.Lock()
	defer registry.settleMu.Unlock()
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return ErrRegistryClosed
	}
	if registry.failure != nil {
		return registry.failure
	}
	index, err := registry.validateSourceOwnerLocked(owner, token)
	if err != nil {
		return err
	}
	slot := &registry.groupTable[index]
	if slot.pendingAttempts != 0 || slot.pendingHead != noIndex || slot.lifecycleAttempts != 0 ||
		registry.stats.LiveSourceOwners <= 0 {
		return ErrSourceOwnersLive
	}
	slot.allocationGeneration = 0
	slot.memberID = 0
	slot.storeID = [16]byte{}
	slot.nodeIncarnation = 0
	slot.ownerEpoch = 0
	registry.stats.LiveSourceOwners--
	if slot.identityCount != 0 {
		return nil
	}
	if slot.entryHead != noIndex || !registry.deleteGroupSlotLocked(index) {
		return registry.corruptLocked(errors.New("released source retained an invalid empty group"))
	}
	registry.stats.OutstandingGroups--
	return nil
}

func (registry *Registry) linkGroupPendingAttemptLocked(attemptIndex uint32) bool {
	if int(attemptIndex) >= len(registry.attempts) {
		return false
	}
	attempt := &registry.attempts[attemptIndex]
	if !attempt.hasFlag(attemptActive) || attempt.hasFlag(attemptAdmitted) ||
		attempt.hasFlag(attemptLifecyclePending) ||
		(attempt.state != attemptPending && attempt.state != attemptSettling) ||
		attempt.freeOrPendingNext != noIndex || attempt.pendingPrevious != noIndex ||
		int(attempt.entry) >= len(registry.entries) {
		return false
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration {
		return false
	}
	groupIndex, found, err := registry.findGroupLocked(entry.position.group)
	if err != nil || !found {
		return false
	}
	slot := &registry.groupTable[groupIndex]
	if slot.identityCount == 0 || slot.entryHead == noIndex ||
		slot.ownerEpoch != attempt.ownerEpoch ||
		slot.pendingAttempts >= uint32(registry.limits.MaxOutstandingAttempts) ||
		registry.stats.PendingAdmittedAttempts < 0 ||
		registry.stats.PendingAdmittedAttempts >= registry.limits.MaxOutstandingAttempts ||
		(slot.pendingAttempts == 0) != (slot.pendingHead == noIndex) {
		return false
	}
	if slot.pendingAttempts == 0 {
		if registry.stats.PendingGroups < 0 ||
			registry.stats.PendingGroups >= registry.limits.MaxGroups {
			return false
		}
		registry.stats.PendingGroups++
	} else {
		if registry.stats.PendingGroups <= 0 || int(slot.pendingHead) >= len(registry.attempts) {
			return false
		}
		head := &registry.attempts[slot.pendingHead]
		if !head.hasFlag(attemptActive) || !head.hasFlag(attemptAdmitted) ||
			head.hasFlag(attemptLifecyclePending) ||
			(head.state != attemptPending && head.state != attemptSettling) ||
			head.pendingPrevious != noIndex || head.ownerEpoch != slot.ownerEpoch ||
			int(head.entry) >= len(registry.entries) {
			return false
		}
		headEntry := &registry.entries[head.entry]
		if !headEntry.active || headEntry.generation != head.entryGeneration ||
			headEntry.position.group != entry.position.group {
			return false
		}
	}
	attempt.freeOrPendingNext = slot.pendingHead
	attempt.pendingPrevious = noIndex
	if slot.pendingHead != noIndex {
		registry.attempts[slot.pendingHead].pendingPrevious = attemptIndex
	}
	slot.pendingHead = attemptIndex
	slot.pendingAttempts++
	registry.stats.PendingAdmittedAttempts++
	attempt.setFlag(attemptAdmitted)
	return true
}

func (registry *Registry) unlinkGroupPendingAttemptLocked(attemptIndex uint32) bool {
	if int(attemptIndex) >= len(registry.attempts) {
		return false
	}
	attempt := &registry.attempts[attemptIndex]
	if !attempt.hasFlag(attemptActive) || int(attempt.entry) >= len(registry.entries) {
		return false
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration {
		return false
	}
	groupIndex, found, err := registry.findGroupLocked(entry.position.group)
	if err != nil || !found {
		return false
	}
	return registry.unlinkGroupPendingAttemptAtLocked(groupIndex, attemptIndex)
}

func (registry *Registry) unlinkGroupPendingAttemptAtLocked(
	groupIndex uint32,
	attemptIndex uint32,
) bool {
	if int(attemptIndex) >= len(registry.attempts) {
		return false
	}
	attempt := &registry.attempts[attemptIndex]
	if !attempt.hasFlag(attemptActive) || !attempt.hasFlag(attemptAdmitted) ||
		attempt.hasFlag(attemptLifecyclePending) ||
		(attempt.state != attemptPending && attempt.state != attemptSettling) ||
		int(attempt.entry) >= len(registry.entries) ||
		attempt.pendingPrevious == attemptIndex || attempt.freeOrPendingNext == attemptIndex ||
		(attempt.pendingPrevious != noIndex &&
			attempt.pendingPrevious == attempt.freeOrPendingNext) {
		return false
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration {
		return false
	}
	if int(groupIndex) >= len(registry.groupTable) {
		return false
	}
	slot := &registry.groupTable[groupIndex]
	if slot.state != tableOccupied || slot.group != entry.position.group ||
		slot.identityCount == 0 || slot.pendingAttempts == 0 ||
		slot.pendingHead == noIndex || slot.ownerEpoch != attempt.ownerEpoch ||
		registry.stats.PendingAdmittedAttempts <= 0 ||
		registry.stats.PendingAdmittedAttempts > registry.limits.MaxOutstandingAttempts ||
		registry.stats.PendingGroups <= 0 ||
		registry.stats.PendingGroups > registry.limits.MaxGroups ||
		int(slot.pendingAttempts) > registry.stats.PendingAdmittedAttempts {
		return false
	}
	previous := attempt.pendingPrevious
	next := attempt.freeOrPendingNext
	if (slot.pendingAttempts == 1 && (previous != noIndex || next != noIndex)) ||
		(slot.pendingAttempts > 1 && previous == noIndex && next == noIndex) {
		return false
	}
	if previous == noIndex {
		if slot.pendingHead != attemptIndex {
			return false
		}
	} else {
		if int(previous) >= len(registry.attempts) {
			return false
		}
		previousAttempt := &registry.attempts[previous]
		if !previousAttempt.hasFlag(attemptActive) ||
			!previousAttempt.hasFlag(attemptAdmitted) ||
			previousAttempt.ownerEpoch != attempt.ownerEpoch ||
			previousAttempt.freeOrPendingNext != attemptIndex ||
			int(previousAttempt.entry) >= len(registry.entries) {
			return false
		}
		previousEntry := &registry.entries[previousAttempt.entry]
		if !previousEntry.active || previousEntry.generation != previousAttempt.entryGeneration ||
			previousEntry.position.group != entry.position.group {
			return false
		}
	}
	if next != noIndex {
		if int(next) >= len(registry.attempts) {
			return false
		}
		nextAttempt := &registry.attempts[next]
		if !nextAttempt.hasFlag(attemptActive) || !nextAttempt.hasFlag(attemptAdmitted) ||
			nextAttempt.ownerEpoch != attempt.ownerEpoch ||
			nextAttempt.pendingPrevious != attemptIndex ||
			int(nextAttempt.entry) >= len(registry.entries) {
			return false
		}
		nextEntry := &registry.entries[nextAttempt.entry]
		if !nextEntry.active || nextEntry.generation != nextAttempt.entryGeneration ||
			nextEntry.position.group != entry.position.group {
			return false
		}
	}
	if previous == noIndex {
		slot.pendingHead = next
	} else {
		registry.attempts[previous].freeOrPendingNext = next
	}
	if next != noIndex {
		registry.attempts[next].pendingPrevious = previous
	}
	attempt.freeOrPendingNext = noIndex
	attempt.pendingPrevious = noIndex
	attempt.clearFlag(attemptAdmitted)
	slot.pendingAttempts--
	registry.stats.PendingAdmittedAttempts--
	if slot.pendingAttempts == 0 {
		if slot.pendingHead != noIndex {
			return false
		}
		registry.stats.PendingGroups--
	}
	return true
}

func (registry *Registry) hasPendingOwnedGroup(
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
) bool {
	if registry == nil {
		return true
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			for i := range registry.shards {
				if registry.shards[i].registry.hasPendingOwnedGroup(owner, token) {
					return true
				}
			}
			return false
		}
		return registry.shardForGroup(owner.Group).hasPendingOwnedGroup(owner, token)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed || registry.failure != nil {
		return true
	}
	index, err := registry.validateSourceOwnerLocked(owner, token)
	if err != nil {
		registry.poisonLocked(err)
		return true
	}
	return registry.groupTable[index].pendingAttempts != 0
}

// GroupHasPendingProposals reports admitted or still-registering proposals for
// one group. A closed or corrupt registry fails closed so a caller does not
// treat an unreadable pipeline as idle.
func (registry *Registry) GroupHasPendingProposals(group raftmember.GroupKey) bool {
	if registry == nil {
		return true
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			for i := range registry.shards {
				if registry.shards[i].registry.GroupHasPendingProposals(group) {
					return true
				}
			}
			return false
		}
		return registry.shardForGroup(group).GroupHasPendingProposals(group)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed || registry.failure != nil {
		return true
	}
	index, found, err := registry.findGroupLocked(group)
	if err != nil {
		registry.poisonLocked(err)
		return true
	}
	if !found {
		return false
	}
	slot := &registry.groupTable[index]
	return slot.pendingAttempts != 0 || slot.lifecycleAttempts != 0
}

func (registry *Registry) hasPendingGroup(group raftmember.GroupKey) bool {
	if registry == nil {
		return true
	}
	if len(registry.shards) != 0 {
		if registry.shardByPosition {
			for i := range registry.shards {
				if registry.shards[i].registry.hasPendingGroup(group) {
					return true
				}
			}
			return false
		}
		return registry.shardForGroup(group).hasPendingGroup(group)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed || registry.failure != nil {
		return true
	}
	index, found, err := registry.findGroupLocked(group)
	if err != nil {
		registry.poisonLocked(err)
		return true
	}
	if found && registry.groupTable[index].ownerEpoch != 0 {
		return true
	}
	return found && registry.groupTable[index].pendingAttempts != 0
}

func (registry *Registry) unlinkGroupEntryLocked(
	entryIndex uint32,
	entry *entryRecord,
) bool {
	if entry == nil || !entry.active || int(entryIndex) >= len(registry.entries) {
		return false
	}
	groupIndex, found, err := registry.findGroupLocked(entry.position.group)
	if err != nil || !found {
		return false
	}
	group := &registry.groupTable[groupIndex]
	if group.identityCount == 0 ||
		(group.identityCount == 1 &&
			(group.pendingAttempts != 0 || group.pendingHead != noIndex ||
				group.lifecycleAttempts != 0)) {
		return false
	}
	previous := entry.groupPrevious
	next := entry.freeOrGroupNext
	if previous == entryIndex || next == entryIndex ||
		(previous != noIndex && previous == next) {
		return false
	}
	if previous == noIndex {
		if group.entryHead != entryIndex {
			return false
		}
	} else {
		if int(previous) >= len(registry.entries) {
			return false
		}
		previousEntry := &registry.entries[previous]
		if !previousEntry.active ||
			previousEntry.position.group != entry.position.group ||
			previousEntry.freeOrGroupNext != entryIndex {
			return false
		}
	}
	if next != noIndex {
		if int(next) >= len(registry.entries) {
			return false
		}
		nextEntry := &registry.entries[next]
		if !nextEntry.active || nextEntry.position.group != entry.position.group ||
			nextEntry.groupPrevious != entryIndex {
			return false
		}
	}
	if group.identityCount == 1 && (previous != noIndex || next != noIndex) {
		return false
	}
	if previous == noIndex {
		group.entryHead = next
	} else {
		registry.entries[previous].freeOrGroupNext = next
	}
	if next != noIndex {
		registry.entries[next].groupPrevious = previous
	}
	entry.groupPrevious = noIndex
	entry.freeOrGroupNext = noIndex
	return true
}

func (registry *Registry) entryPositionEqual(
	entryIndex uint32,
	entry *entryRecord,
	identity commandIdentity,
) bool {
	if entry == nil || entry.position != identity.position ||
		int(entry.tenantLen) != len(identity.tenant) {
		return false
	}
	stored := registry.tenantSlot(entryIndex)
	return bytes.Equal(stored[:entry.tenantLen], identity.tenant)
}

func (registry *Registry) findAttemptLocked(
	entry *entryRecord,
	digest [32]byte,
	ownerEpoch uint64,
) (uint32, bool, error) {
	if entry == nil || !entry.active ||
		entry.attemptCount > uint16(registry.limits.MaxAttemptsPerIdentity) ||
		int(entry.attemptCount) > registry.stats.OutstandingAttempts ||
		(entry.attemptCount == 0) != (entry.attemptHead == noIndex) {
		return noIndex, false, ErrRegistryCorrupt
	}
	visited := uint16(0)
	previous := noIndex
	for index := entry.attemptHead; index != noIndex; {
		if visited >= entry.attemptCount || int(index) >= len(registry.attempts) {
			return noIndex, false, ErrRegistryCorrupt
		}
		attempt := &registry.attempts[index]
		if !attempt.hasFlag(attemptActive) ||
			attempt.entryGeneration != entry.generation ||
			attempt.entry >= uint32(len(registry.entries)) ||
			&registry.entries[attempt.entry] != entry || attempt.entryPrevious != previous {
			return noIndex, false, ErrRegistryCorrupt
		}
		visited++
		if attempt.digest == digest && attempt.ownerEpoch == ownerEpoch {
			return index, true, nil
		}
		previous = index
		index = attempt.next
	}
	if visited != entry.attemptCount {
		return noIndex, false, ErrRegistryCorrupt
	}
	return noIndex, false, nil
}

func (registry *Registry) allocateEntryLocked(
	identity commandIdentity,
	hash uint64,
	tableIndex uint32,
	groupIndex uint32,
) (uint32, uint64, error) {
	index := registry.freeEntry
	if index == noIndex {
		if registry.stats.OutstandingIdentities != len(registry.entries) {
			return noIndex, 0, registry.corruptLocked(
				errors.New("identity free list ended before capacity"),
			)
		}
		return noIndex, 0, ErrIdentityCapacity
	}
	if int(index) >= len(registry.entries) || int(tableIndex) >= len(registry.table) ||
		int(groupIndex) >= len(registry.groupTable) {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid identity allocation index"))
	}
	if registry.stats.OutstandingIdentities < 0 ||
		registry.stats.OutstandingIdentities >= len(registry.entries) ||
		registry.table[tableIndex].state != tableEmpty {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid identity allocation count or table slot"))
	}
	groupSlot := &registry.groupTable[groupIndex]
	if groupSlot.state != tableOccupied ||
		groupSlot.group != identity.position.group || groupSlot.identityCount == 0 ||
		int(groupSlot.identityCount) > registry.stats.OutstandingIdentities+1 {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid identity allocation group"))
	}
	if groupSlot.entryHead != noIndex {
		if int(groupSlot.entryHead) >= len(registry.entries) {
			return noIndex, 0, registry.corruptLocked(errors.New("identity allocation group head is out of range"))
		}
		head := &registry.entries[groupSlot.entryHead]
		if !head.active || head.position.group != identity.position.group ||
			head.groupPrevious != noIndex {
			return noIndex, 0, registry.corruptLocked(errors.New("identity allocation group head is corrupt"))
		}
	}
	record := &registry.entries[index]
	if record.active || record.freeOrGroupNext == index ||
		(record.freeOrGroupNext != noIndex && int(record.freeOrGroupNext) >= len(registry.entries)) {
		return noIndex, 0, registry.corruptLocked(errors.New("corrupt identity free-list record"))
	}
	generation, err := nextGeneration(record.generation)
	if err != nil {
		registry.poisonLocked(err)
		return noIndex, 0, registry.failure
	}
	registry.freeEntry = record.freeOrGroupNext
	*record = entryRecord{
		position:        identity.position,
		fingerprint:     identity.fingerprint,
		logical:         identity.logical,
		generation:      generation,
		freeOrGroupNext: groupSlot.entryHead, groupPrevious: noIndex,
		attemptHead: noIndex,
		tableSlot:   tableIndex, tenantLen: uint16(len(identity.tenant)), active: true,
	}
	if groupSlot.entryHead != noIndex {
		registry.entries[groupSlot.entryHead].groupPrevious = index
	}
	groupSlot.entryHead = index
	tenant := registry.tenantSlot(index)
	copy(tenant, identity.tenant)
	registry.table[tableIndex] = positionSlot{
		hash: hash, entry: index, generation: generation, state: tableOccupied,
	}
	registry.stats.OutstandingIdentities++
	registry.stats.PeakIdentities = max(registry.stats.PeakIdentities, registry.stats.OutstandingIdentities)
	return index, generation, nil
}

func (registry *Registry) allocateAttemptLocked(
	entryIndex uint32,
	ownerEpoch uint64,
) (uint32, uint64, error) {
	if registry.freeAttempt == noIndex {
		if registry.stats.OutstandingAttempts != len(registry.attempts) {
			return noIndex, 0, registry.corruptLocked(
				errors.New("attempt free list ended before capacity"),
			)
		}
		return noIndex, 0, ErrAttemptCapacity
	}
	if int(registry.freeAttempt) >= len(registry.attempts) ||
		int(entryIndex) >= len(registry.entries) {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid attempt free-list head"))
	}
	entry := &registry.entries[entryIndex]
	if !entry.active ||
		(entry.attemptCount == 0) != (entry.attemptHead == noIndex) ||
		entry.attemptCount >= uint16(registry.limits.MaxAttemptsPerIdentity) ||
		int(entry.attemptCount) > registry.stats.OutstandingAttempts ||
		registry.stats.OutstandingAttempts < 0 ||
		registry.stats.OutstandingAttempts >= registry.limits.MaxOutstandingAttempts {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid attempt allocation owner or count"))
	}
	groupIndex, found, groupErr := registry.findGroupLocked(entry.position.group)
	if groupErr != nil || !found {
		return noIndex, 0, registry.corruptLocked(errors.New("attempt allocation lost its group"))
	}
	group := &registry.groupTable[groupIndex]
	if group.identityCount == 0 || group.entryHead == noIndex ||
		group.ownerEpoch != ownerEpoch ||
		group.lifecycleAttempts >= uint32(registry.limits.MaxOutstandingAttempts) {
		return noIndex, 0, registry.corruptLocked(errors.New("attempt allocation has invalid lifecycle count"))
	}
	if entry.attemptHead != noIndex {
		if int(entry.attemptHead) >= len(registry.attempts) {
			return noIndex, 0, registry.corruptLocked(errors.New("attempt allocation head is out of range"))
		}
		head := &registry.attempts[entry.attemptHead]
		if !head.hasFlag(attemptActive) || head.entry != entryIndex ||
			head.entryGeneration != entry.generation || head.entryPrevious != noIndex {
			return noIndex, 0, registry.corruptLocked(errors.New("attempt allocation head is corrupt"))
		}
	}
	index := registry.freeAttempt
	record := &registry.attempts[index]
	if record.flags != 0 || record.state != 0 || record.next != noIndex ||
		record.waiterHead != noIndex || record.entry != noIndex ||
		record.pendingPrevious != noIndex || record.entryPrevious != noIndex ||
		record.freeOrPendingNext == index ||
		(record.freeOrPendingNext != noIndex && int(record.freeOrPendingNext) >= len(registry.attempts)) {
		return noIndex, 0, registry.corruptLocked(errors.New("corrupt attempt free-list record"))
	}
	generation, err := nextGeneration(record.generation)
	if err != nil {
		registry.poisonLocked(err)
		return noIndex, 0, registry.failure
	}
	registry.freeAttempt = record.freeOrPendingNext
	*record = attemptRecord{
		generation: generation, ownerEpoch: ownerEpoch, freeOrPendingNext: noIndex,
		next: entry.attemptHead, waiterHead: noIndex,
		entry: entryIndex, entryGeneration: entry.generation,
		state:           attemptPending,
		flags:           attemptLifecyclePending | attemptActive,
		pendingPrevious: noIndex, entryPrevious: noIndex,
	}
	if entry.attemptHead != noIndex {
		registry.attempts[entry.attemptHead].entryPrevious = index
	}
	entry.attemptHead = index
	entry.attemptCount++
	group.lifecycleAttempts++
	registry.stats.OutstandingAttempts++
	registry.stats.PeakAttempts = max(registry.stats.PeakAttempts, registry.stats.OutstandingAttempts)
	return index, generation, nil
}

func (registry *Registry) allocateWaiterLocked(
	attemptIndex uint32,
) (uint32, uint64, error) {
	if registry.freeWaiter == noIndex {
		if registry.stats.Waiters != len(registry.waiters) {
			return noIndex, 0, registry.corruptLocked(
				errors.New("waiter free list ended before capacity"),
			)
		}
		return noIndex, 0, ErrWaiterCapacity
	}
	if int(registry.freeWaiter) >= len(registry.waiters) ||
		int(attemptIndex) >= len(registry.attempts) {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid waiter free-list head"))
	}
	attempt := &registry.attempts[attemptIndex]
	if !attempt.hasFlag(attemptActive) || registry.stats.Waiters < 0 ||
		registry.stats.Waiters >= registry.limits.MaxWaiters ||
		attempt.waiterCount >= uint32(registry.limits.MaxWaiters) ||
		int(attempt.waiterCount) > registry.stats.Waiters ||
		(attempt.waiterCount == 0) != (attempt.waiterHead == noIndex) {
		return noIndex, 0, registry.corruptLocked(errors.New("invalid waiter allocation owner or count"))
	}
	if attempt.waiterHead != noIndex {
		if int(attempt.waiterHead) >= len(registry.waiters) {
			return noIndex, 0, registry.corruptLocked(errors.New("waiter allocation head is out of range"))
		}
		head := &registry.waiters[attempt.waiterHead]
		if !head.active || head.attempt != attemptIndex ||
			head.attemptGeneration != attempt.generation || head.previous != noIndex {
			return noIndex, 0, registry.corruptLocked(errors.New("waiter allocation head is corrupt"))
		}
	}
	index := registry.freeWaiter
	record := &registry.waiters[index]
	if record.active || record.blocking || record.releasePending || record.wake == nil ||
		cap(record.wake) != 1 || record.freeNext == index ||
		(record.freeNext != noIndex && int(record.freeNext) >= len(registry.waiters)) {
		return noIndex, 0, registry.corruptLocked(errors.New("corrupt waiter free-list record"))
	}
	generation, err := nextGeneration(record.generation)
	if err != nil {
		registry.poisonLocked(err)
		return noIndex, 0, registry.failure
	}
	registry.freeWaiter = record.freeNext
	drainSignal(record.wake)
	wake := record.wake
	*record = waiterRecord{
		wake: wake, generation: generation, freeNext: noIndex,
		previous: noIndex, next: attempt.waiterHead,
		attempt: attemptIndex, attemptGeneration: attempt.generation,
		active: true,
	}
	if attempt.waiterHead != noIndex {
		registry.waiters[attempt.waiterHead].previous = index
	}
	attempt.waiterHead = index
	attempt.waiterCount++
	registry.stats.Waiters++
	registry.stats.PeakWaiters = max(registry.stats.PeakWaiters, registry.stats.Waiters)
	return index, generation, nil
}

func nextGeneration(previous uint64) (uint64, error) {
	if previous == math.MaxUint64 {
		return 0, ErrGenerationExhausted
	}
	return previous + 1, nil
}

func drainSignal(signal chan struct{}) {
	select {
	case <-signal:
	default:
	}
}

func notify(signal chan struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}

func (registry *Registry) releaseWaiterLocked(index uint32) bool {
	if int(index) >= len(registry.waiters) {
		registry.corruptLocked(errors.New("waiter release index is out of range"))
		return false
	}
	waiter := &registry.waiters[index]
	if !waiter.active || waiter.blocking || int(waiter.attempt) >= len(registry.attempts) {
		registry.corruptLocked(errors.New("waiter release found an invalid active record"))
		return false
	}
	attemptIndex := waiter.attempt
	attempt := &registry.attempts[attemptIndex]
	if !attempt.hasFlag(attemptActive) || attempt.generation != waiter.attemptGeneration ||
		attempt.waiterCount == 0 ||
		attempt.waiterCount > uint32(registry.limits.MaxWaiters) ||
		registry.stats.Waiters <= 0 || registry.stats.Waiters > len(registry.waiters) ||
		int(attempt.waiterCount) > registry.stats.Waiters ||
		waiter.wake == nil || cap(waiter.wake) != 1 ||
		(registry.freeWaiter != noIndex && int(registry.freeWaiter) >= len(registry.waiters)) ||
		registry.freeWaiter == index ||
		waiter.previous == index || waiter.next == index ||
		(waiter.previous != noIndex && waiter.previous == waiter.next) {
		registry.corruptLocked(errors.New("waiter release found invalid ownership or counts"))
		return false
	}
	if registry.freeWaiter != noIndex && registry.waiters[registry.freeWaiter].active {
		registry.corruptLocked(errors.New("waiter release found an active free-list head"))
		return false
	}
	if waiter.previous == noIndex {
		if attempt.waiterHead != index {
			registry.corruptLocked(errors.New("waiter release lost the attempt head"))
			return false
		}
	} else {
		if int(waiter.previous) >= len(registry.waiters) {
			registry.corruptLocked(errors.New("waiter release previous link is out of range"))
			return false
		}
		previous := &registry.waiters[waiter.previous]
		if !previous.active || previous.attempt != attemptIndex ||
			previous.attemptGeneration != attempt.generation || previous.next != index {
			registry.corruptLocked(errors.New("waiter release previous link is corrupt"))
			return false
		}
	}
	if waiter.next != noIndex {
		if int(waiter.next) >= len(registry.waiters) {
			registry.corruptLocked(errors.New("waiter release next link is out of range"))
			return false
		}
		next := &registry.waiters[waiter.next]
		if !next.active || next.attempt != attemptIndex ||
			next.attemptGeneration != attempt.generation || next.previous != index {
			registry.corruptLocked(errors.New("waiter release next link is corrupt"))
			return false
		}
	}
	if waiter.previous == noIndex {
		attempt.waiterHead = waiter.next
	} else {
		registry.waiters[waiter.previous].next = waiter.next
	}
	if waiter.next != noIndex {
		registry.waiters[waiter.next].previous = waiter.previous
	}
	attempt.waiterCount--
	wake := waiter.wake
	generation := waiter.generation
	*waiter = waiterRecord{
		wake: wake, generation: generation, freeNext: registry.freeWaiter,
		previous: noIndex, next: noIndex, attempt: noIndex,
	}
	registry.freeWaiter = index
	registry.stats.Waiters--
	if attempt.waiterCount == 0 && registry.attemptRemovableLocked(attempt) {
		return registry.removeAttemptLocked(attemptIndex)
	}
	return true
}

func (registry *Registry) requestWaiterReleaseLocked(index uint32) bool {
	if int(index) >= len(registry.waiters) {
		return false
	}
	waiter := &registry.waiters[index]
	if !waiter.active || waiter.releasePending {
		return false
	}
	if waiter.wake == nil || cap(waiter.wake) != 1 {
		registry.corruptLocked(errors.New("waiter release request found an invalid notification channel"))
		return false
	}
	if waiter.blocking {
		waiter.releasePending = true
		notify(waiter.wake)
		return true
	}
	return registry.releaseWaiterLocked(index)
}

func (registry *Registry) attemptRemovableLocked(attempt *attemptRecord) bool {
	if attempt == nil || !attempt.hasFlag(attemptActive) {
		return false
	}
	if attempt.hasFlag(attemptSettlementPinned) || attempt.hasFlag(attemptAdmitted) {
		return false
	}
	switch attempt.state {
	case attemptSettling:
		return false
	case attemptComplete:
		return !attempt.hasFlag(attemptLifecyclePending)
	case attemptPending:
		return !attempt.hasFlag(attemptLifecyclePending) &&
			!attempt.hasFlag(attemptAdmitted)
	default:
		registry.corruptLocked(errors.New("attempt removal predicate found an invalid state"))
		return false
	}
}

func (registry *Registry) validateAttemptEntryLinksLocked(
	index uint32,
	attempt *attemptRecord,
) bool {
	if int(index) >= len(registry.attempts) || attempt == nil ||
		&registry.attempts[index] != attempt || !attempt.hasFlag(attemptActive) ||
		int(attempt.entry) >= len(registry.entries) || attempt.entryPrevious == index ||
		attempt.next == index ||
		(attempt.entryPrevious != noIndex && attempt.entryPrevious == attempt.next) {
		return false
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration ||
		entry.attemptCount == 0 ||
		entry.attemptCount > uint16(registry.limits.MaxAttemptsPerIdentity) ||
		int(entry.attemptCount) > registry.stats.OutstandingAttempts ||
		(entry.attemptCount == 1) !=
			(attempt.entryPrevious == noIndex && attempt.next == noIndex) {
		return false
	}
	if attempt.entryPrevious == noIndex {
		if entry.attemptHead != index {
			return false
		}
	} else {
		if entry.attemptHead == index || int(attempt.entryPrevious) >= len(registry.attempts) {
			return false
		}
		previous := &registry.attempts[attempt.entryPrevious]
		if !previous.hasFlag(attemptActive) || previous.entry != attempt.entry ||
			previous.entryGeneration != entry.generation || previous.next != index {
			return false
		}
	}
	if attempt.next != noIndex {
		if int(attempt.next) >= len(registry.attempts) {
			return false
		}
		next := &registry.attempts[attempt.next]
		if !next.hasFlag(attemptActive) || next.entry != attempt.entry ||
			next.entryGeneration != entry.generation || next.entryPrevious != index {
			return false
		}
	}
	return true
}

func (registry *Registry) removeAttemptLocked(index uint32) bool {
	if int(index) >= len(registry.attempts) {
		registry.corruptLocked(errors.New("attempt removal index is out of range"))
		return false
	}
	attempt := &registry.attempts[index]
	if !attempt.hasFlag(attemptActive) || attempt.hasFlag(attemptAdmitted) ||
		attempt.hasFlag(attemptLifecyclePending) ||
		attempt.hasFlag(attemptSettlementPinned) || attempt.waiterCount != 0 ||
		attempt.waiterHead != noIndex || attempt.next == index ||
		attempt.entryPrevious == index ||
		attempt.freeOrPendingNext != noIndex || attempt.pendingPrevious != noIndex ||
		int(attempt.entry) >= len(registry.entries) ||
		(registry.freeAttempt != noIndex && int(registry.freeAttempt) >= len(registry.attempts)) ||
		registry.freeAttempt == index {
		registry.corruptLocked(errors.New("attempt removal found an invalid active record"))
		return false
	}
	if registry.freeAttempt != noIndex &&
		registry.attempts[registry.freeAttempt].hasFlag(attemptActive) {
		registry.corruptLocked(errors.New("attempt removal found an active free-list head"))
		return false
	}
	if !registry.validateAttemptEntryLinksLocked(index, attempt) ||
		registry.stats.OutstandingAttempts <= 0 ||
		registry.stats.OutstandingAttempts > len(registry.attempts) {
		registry.corruptLocked(errors.New("attempt removal found invalid entry links or counts"))
		return false
	}
	entryIndex := attempt.entry
	entry := &registry.entries[entryIndex]
	previous := attempt.entryPrevious
	next := attempt.next
	if previous == noIndex {
		entry.attemptHead = next
	} else {
		registry.attempts[previous].next = next
	}
	if next != noIndex {
		registry.attempts[next].entryPrevious = previous
	}
	entry.attemptCount--
	generation := attempt.generation
	*attempt = attemptRecord{
		generation: generation, freeOrPendingNext: registry.freeAttempt,
		next: noIndex, waiterHead: noIndex, entry: noIndex,
		pendingPrevious: noIndex, entryPrevious: noIndex,
	}
	registry.freeAttempt = index
	registry.stats.OutstandingAttempts--
	if entry.attemptCount == 0 {
		return registry.removeEntryLocked(entryIndex)
	}
	return true
}

func (registry *Registry) removeEntryLocked(index uint32) bool {
	if int(index) >= len(registry.entries) {
		registry.corruptLocked(errors.New("identity removal index is out of range"))
		return false
	}
	entry := &registry.entries[index]
	if !entry.active || entry.attemptCount != 0 || entry.attemptHead != noIndex ||
		int(entry.tableSlot) >= len(registry.table) ||
		registry.stats.OutstandingIdentities <= 0 ||
		registry.stats.OutstandingIdentities > len(registry.entries) ||
		(registry.freeEntry != noIndex && int(registry.freeEntry) >= len(registry.entries)) ||
		registry.freeEntry == index || int(entry.tenantLen) > tenantSlotBytes ||
		int(entry.completionLen) > completionSlotBytes ||
		registry.stats.RetainedCompletionBytes < 0 ||
		registry.stats.RetainedCompletionBytes > len(registry.completionArena) ||
		int(entry.completionLen) > registry.stats.RetainedCompletionBytes {
		registry.corruptLocked(errors.New("identity removal found invalid ownership or counts"))
		return false
	}
	if registry.freeEntry != noIndex && registry.entries[registry.freeEntry].active {
		registry.corruptLocked(errors.New("identity removal found an active free-list head"))
		return false
	}
	slot := &registry.table[entry.tableSlot]
	if slot.state != tableOccupied || slot.entry != index || slot.generation != entry.generation {
		registry.corruptLocked(errors.New("identity removal found a corrupt table slot"))
		return false
	}
	group := entry.position.group
	if !registry.unlinkGroupEntryLocked(index, entry) {
		registry.poisonLocked(errors.New("identity lost its group entry link"))
		return false
	}
	if !registry.releaseGroupIdentityLocked(group) {
		registry.poisonLocked(errors.New("identity lost its group capacity record"))
		return false
	}
	if !registry.deleteTableSlotLocked(entry.tableSlot) {
		return false
	}
	clear(registry.tenantSlot(index)[:entry.tenantLen])
	clear(registry.completionSlot(index)[:entry.completionLen])
	registry.stats.RetainedCompletionBytes -= int(entry.completionLen)
	generation := entry.generation
	registry.clearRefusalLocked(index, generation)
	registry.clearReturnDocsLocked(index, generation)
	*entry = entryRecord{
		generation: generation, freeOrGroupNext: registry.freeEntry,
		groupPrevious: noIndex,
		attemptHead:   noIndex, tableSlot: noIndex,
	}
	registry.freeEntry = index
	registry.stats.OutstandingIdentities--
	return true
}

func (registry *Registry) deleteGroupSlotLocked(hole uint32) bool {
	if int(hole) >= len(registry.groupTable) ||
		registry.groupTable[hole].state != tableOccupied {
		registry.corruptLocked(errors.New("group table deletion hole is invalid"))
		return false
	}
	mask := uint32(len(registry.groupTable) - 1)
	for scanned, scan := 0, (hole+1)&mask; scanned < len(registry.groupTable); scanned, scan = scanned+1, (scan+1)&mask {
		slot := registry.groupTable[scan]
		if slot.state == tableEmpty {
			registry.groupTable[hole] = pendingGroupSlot{}
			return true
		}
		if slot.state != tableOccupied || slot.group == (raftmember.GroupKey{}) ||
			(slot.identityCount == 0) != (slot.entryHead == noIndex) ||
			(slot.pendingAttempts == 0) != (slot.pendingHead == noIndex) ||
			(slot.identityCount == 0 && slot.ownerEpoch == 0) ||
			(slot.identityCount == 0 && slot.lifecycleAttempts != 0) ||
			(slot.identityCount != 0 && int(slot.entryHead) >= len(registry.entries)) ||
			int(slot.pendingAttempts) > registry.stats.PendingAdmittedAttempts ||
			int(slot.lifecycleAttempts) > registry.stats.OutstandingAttempts ||
			(slot.pendingAttempts != 0 && slot.identityCount == 0) ||
			(slot.ownerEpoch == 0 && (slot.allocationGeneration != 0 || slot.memberID != 0 ||
				slot.storeID != ([16]byte{}) || slot.nodeIncarnation != 0)) ||
			(slot.ownerEpoch != 0 && !validAppliedSourceOwner(groupSlotOwner(&slot))) {
			registry.corruptLocked(errors.New("group table deletion found a corrupt slot"))
			return false
		}
		if slot.identityCount != 0 {
			head := &registry.entries[slot.entryHead]
			if !head.active || head.position.group != slot.group ||
				head.groupPrevious != noIndex {
				registry.corruptLocked(errors.New("group table deletion found a corrupt entry head"))
				return false
			}
		}
		if slot.pendingAttempts != 0 {
			if int(slot.pendingHead) >= len(registry.attempts) {
				registry.corruptLocked(errors.New("group table deletion found an invalid pending head"))
				return false
			}
			pending := &registry.attempts[slot.pendingHead]
			if !pending.hasFlag(attemptActive) || !pending.hasFlag(attemptAdmitted) ||
				pending.pendingPrevious != noIndex ||
				pending.ownerEpoch != slot.ownerEpoch || int(pending.entry) >= len(registry.entries) {
				registry.corruptLocked(errors.New("group table deletion found a corrupt pending head"))
				return false
			}
			pendingEntry := &registry.entries[pending.entry]
			if !pendingEntry.active || pendingEntry.generation != pending.entryGeneration ||
				pendingEntry.position.group != slot.group {
				registry.corruptLocked(errors.New("group table deletion found a corrupt pending head"))
				return false
			}
		}
		home := uint32(slot.hash) & mask
		toScan := (scan - home) & mask
		toHole := (hole - home) & mask
		if toHole >= toScan {
			continue
		}
		registry.groupTable[hole] = slot
		hole = scan
	}
	registry.corruptLocked(errors.New("group table deletion found no empty slot"))
	return false
}

func (registry *Registry) deleteTableSlotLocked(hole uint32) bool {
	if int(hole) >= len(registry.table) || registry.table[hole].state != tableOccupied {
		registry.corruptLocked(errors.New("identity table deletion hole is invalid"))
		return false
	}
	mask := uint32(len(registry.table) - 1)
	for scanned, scan := 0, (hole+1)&mask; scanned < len(registry.table); scanned, scan = scanned+1, (scan+1)&mask {
		slot := registry.table[scan]
		if slot.state == tableEmpty {
			registry.table[hole] = positionSlot{}
			return true
		}
		if slot.state != tableOccupied {
			registry.corruptLocked(errors.New("identity table deletion found an invalid state"))
			return false
		}
		home := uint32(slot.hash) & mask
		toScan := (scan - home) & mask
		toHole := (hole - home) & mask
		if toHole >= toScan {
			continue
		}
		if int(slot.entry) >= len(registry.entries) {
			registry.poisonLocked(errors.New("table shift references unknown entry"))
			return false
		}
		entry := &registry.entries[slot.entry]
		if !entry.active || entry.generation != slot.generation || entry.tableSlot != scan {
			registry.corruptLocked(errors.New("table shift references a corrupt entry"))
			return false
		}
		registry.table[hole] = slot
		registry.entries[slot.entry].tableSlot = hole
		hole = scan
	}
	registry.corruptLocked(errors.New("identity table deletion found no empty slot"))
	return false
}

func (registry *Registry) tenantSlot(index uint32) []byte {
	if int(index) >= len(registry.entries) {
		return nil
	}
	start := int(index) * tenantSlotBytes
	return registry.tenantArena[start : start+tenantSlotBytes : start+tenantSlotBytes]
}

func (registry *Registry) completionSlot(index uint32) []byte {
	if int(index) >= len(registry.entries) {
		return nil
	}
	start := int(index) * completionSlotBytes
	return registry.completionArena[start : start+completionSlotBytes : start+completionSlotBytes]
}

// Stats returns current live use and immutable capacity bounds.
func (registry *Registry) Stats() Stats {
	if registry == nil {
		return Stats{}
	}
	if len(registry.shards) != 0 {
		var total Stats
		total.GroupCapacity = registry.limits.MaxGroups
		for index := range registry.shards {
			shard := &registry.shards[index].registry
			shard.mu.Lock()
			s := shard.stats
			shard.mu.Unlock()
			total.OutstandingGroups += s.OutstandingGroups
			total.OutstandingIdentities += s.OutstandingIdentities
			total.OutstandingAttempts += s.OutstandingAttempts
			total.Waiters += s.Waiters
			total.RetainedCompletionBytes += s.RetainedCompletionBytes
			total.PeakIdentities += s.PeakIdentities
			total.PeakGroups += s.PeakGroups
			total.PeakAttempts += s.PeakAttempts
			total.PeakWaiters += s.PeakWaiters
			total.PeakCompletionBytes += s.PeakCompletionBytes
			total.IdentityCapacity += s.IdentityCapacity
			total.AttemptCapacity += s.AttemptCapacity
			total.WaiterCapacity += s.WaiterCapacity
			total.TableCapacity += s.TableCapacity
			total.GroupTableCapacity += s.GroupTableCapacity
			total.PendingGroups += s.PendingGroups
			total.PendingAdmittedAttempts += s.PendingAdmittedAttempts
			if registry.shardByPosition {
				if index == 0 {
					total.LiveSourceOwners = s.LiveSourceOwners
				}
			} else {
				total.LiveSourceOwners += s.LiveSourceOwners
			}
			total.TenantArenaBytes += s.TenantArenaBytes
			total.CompletionArenaBytes += s.CompletionArenaBytes
			total.LastLookupProbes = max(total.LastLookupProbes, s.LastLookupProbes)
			total.PeakLookupProbes = max(total.PeakLookupProbes, s.PeakLookupProbes)
		}
		return total
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	return registry.stats
}

func (registry *Registry) closeSharded() error {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.closed {
		return nil
	}
	for index := range registry.shards {
		shard := &registry.shards[index].registry
		shard.settleMu.Lock()
		shard.mu.Lock()
	}
	unlockAll := func() {
		for index := len(registry.shards) - 1; index >= 0; index-- {
			shard := &registry.shards[index].registry
			shard.mu.Unlock()
			shard.settleMu.Unlock()
		}
	}
	for index := range registry.shards {
		if registry.shards[index].registry.stats.LiveSourceOwners != 0 {
			unlockAll()
			return ErrSourceOwnersLive
		}
	}
	for index := range registry.shards {
		shard := &registry.shards[index].registry
		if shard.closed {
			continue
		}
		shard.mu.Unlock()
		err := shard.settlementLookup.Release()
		shard.mu.Lock()
		if err != nil {
			unlockAll()
			return err
		}
	}
	for index := range registry.shards {
		shard := &registry.shards[index].registry
		if !shard.closed {
			shard.resetClosedLocked()
		}
	}
	registry.closed = true
	unlockAll()
	return nil
}

func (registry *Registry) resetClosedLocked() {
	registry.closed = true
	for index := range registry.waiters {
		if registry.waiters[index].active {
			notify(registry.waiters[index].wake)
		}
	}
	clear(registry.table)
	clear(registry.groupTable)
	clear(registry.tenantArena)
	clear(registry.completionArena)
	clear(registry.settlementScratch)
	if registry.settlementWork != nil {
		*registry.settlementWork = settlementWorkspace{}
	}
	for index := range registry.entries {
		generation := registry.entries[index].generation
		registry.entries[index] = entryRecord{
			generation:      generation,
			freeOrGroupNext: nextFree(index, len(registry.entries)),
			groupPrevious:   noIndex,
			attemptHead:     noIndex, tableSlot: noIndex,
		}
	}
	for index := range registry.attempts {
		generation := registry.attempts[index].generation
		registry.attempts[index] = attemptRecord{
			generation:        generation,
			freeOrPendingNext: nextFree(index, len(registry.attempts)),
			next:              noIndex, waiterHead: noIndex, entry: noIndex,
			pendingPrevious: noIndex, entryPrevious: noIndex,
		}
	}
	for index := range registry.waiters {
		wake := registry.waiters[index].wake
		generation := registry.waiters[index].generation
		registry.waiters[index] = waiterRecord{
			wake: wake, generation: generation,
			freeNext: nextFree(index, len(registry.waiters)),
			previous: noIndex, next: noIndex, attempt: noIndex,
		}
	}
	registry.freeEntry = 0
	registry.freeAttempt = 0
	registry.freeWaiter = 0
	registry.stats.OutstandingIdentities = 0
	registry.stats.OutstandingGroups = 0
	registry.stats.OutstandingAttempts = 0
	registry.stats.Waiters = 0
	registry.stats.RetainedCompletionBytes = 0
	registry.stats.PendingGroups = 0
	registry.stats.PendingAdmittedAttempts = 0
	registry.stats.LiveSourceOwners = 0
}

// Close releases every waiter and retained byte. Callers must first close the
// associated Host successfully. A Host close blocked on result settlement must
// remain paired with an open Registry so RunOne can retry that settlement.
func (registry *Registry) Close() error {
	if registry == nil {
		return nil
	}
	if len(registry.shards) != 0 {
		return registry.closeSharded()
	}
	registry.settleMu.Lock()
	defer registry.settleMu.Unlock()
	registry.mu.Lock()
	if registry.closed {
		registry.mu.Unlock()
		return nil
	}
	if registry.stats.LiveSourceOwners != 0 {
		registry.mu.Unlock()
		return ErrSourceOwnersLive
	}
	registry.mu.Unlock()
	if err := registry.settlementLookup.Release(); err != nil {
		return err
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	registry.resetClosedLocked()
	return nil
}

// Waiter owns one bounded notification slot for one exact attempt.
type Waiter struct {
	registry   *Registry
	index      uint32
	generation uint64
}

// Poll returns ready=false while the exact attempt has not been observed in a
// published applied range.
func (waiter Waiter) Poll() (outcome Outcome, ready bool, err error) {
	registry := waiter.registry
	if registry == nil {
		return Outcome{}, false, ErrWaiterClosed
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	return registry.pollWaiterLocked(waiter)
}

// Wait waits without a helper goroutine. If cancellation linearizes before
// completion, it releases this waiter. If completion linearizes first, the
// ready outcome wins and remains owned until TakeCompletionInto or Cancel. At
// most one goroutine may block on a waiter and ctx must be non-nil.
func (waiter Waiter) Wait(ctx context.Context) (Outcome, error) {
	registry := waiter.registry
	if registry == nil {
		return Outcome{}, ErrWaiterClosed
	}
	if ctx == nil {
		return Outcome{}, ErrWaitContext
	}
	registry.mu.Lock()
	outcome, ready, err := registry.pollWaiterLocked(waiter)
	if err != nil || ready {
		registry.mu.Unlock()
		return outcome, err
	}
	record := &registry.waiters[waiter.index]
	if record.blocking {
		registry.mu.Unlock()
		return Outcome{}, ErrWaiterBusy
	}
	record.blocking = true
	signal := record.wake
	registry.mu.Unlock()
	for {
		select {
		case <-signal:
		case <-ctx.Done():
		}
		registry.mu.Lock()
		outcome, ready, err = registry.pollWaiterLocked(waiter)
		if err != nil {
			if int(waiter.index) < len(registry.waiters) {
				record = &registry.waiters[waiter.index]
				if record.active && record.generation == waiter.generation && record.blocking {
					record.blocking = false
					if record.releasePending && !registry.releaseWaiterLocked(waiter.index) {
						err = registry.failure
					}
				}
			}
			registry.mu.Unlock()
			return Outcome{}, err
		}
		record = &registry.waiters[waiter.index]
		if ready {
			record.blocking = false
			registry.mu.Unlock()
			return outcome, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			record.blocking = false
			if !registry.releaseWaiterLocked(waiter.index) {
				registry.mu.Unlock()
				return Outcome{}, registry.failure
			}
			registry.mu.Unlock()
			return Outcome{}, ctxErr
		}
		registry.mu.Unlock()
	}
}

func (registry *Registry) pollWaiterLocked(
	waiter Waiter,
) (Outcome, bool, error) {
	if registry.failure != nil {
		return Outcome{}, false, registry.failure
	}
	if int(waiter.index) >= len(registry.waiters) {
		return Outcome{}, false, ErrWaiterClosed
	}
	record := &registry.waiters[waiter.index]
	if !record.active || record.generation != waiter.generation {
		return Outcome{}, false, ErrWaiterClosed
	}
	if record.releasePending {
		return Outcome{}, false, ErrWaiterClosed
	}
	if int(record.attempt) >= len(registry.attempts) {
		return Outcome{}, false, registry.corruptLocked(
			errors.New("waiter attempt index is out of range"),
		)
	}
	attempt := &registry.attempts[record.attempt]
	if !attempt.hasFlag(attemptActive) || attempt.generation != record.attemptGeneration {
		return Outcome{}, false, registry.corruptLocked(
			errors.New("waiter references an invalid attempt"),
		)
	}
	switch attempt.state {
	case attemptPending, attemptSettling:
		return Outcome{}, false, nil
	case attemptComplete:
	default:
		return Outcome{}, false, registry.corruptLocked(
			errors.New("waiter observed an invalid attempt state"),
		)
	}
	if int(attempt.entry) >= len(registry.entries) {
		return Outcome{}, false, registry.corruptLocked(
			errors.New("waiter attempt entry is out of range"),
		)
	}
	entry := &registry.entries[attempt.entry]
	if !entry.active || entry.generation != attempt.entryGeneration {
		return Outcome{}, false, registry.corruptLocked(
			errors.New("waiter attempt references an invalid identity"),
		)
	}
	completionBytes := 0
	completionApplied := uint64(0)
	if attempt.hasFlag(attemptHasCompletion) {
		if entry.completionLen == 0 || int(entry.completionLen) > completionSlotBytes {
			return Outcome{}, false, registry.corruptLocked(
				errors.New("waiter completion metadata is invalid"),
			)
		}
		completionBytes = int(entry.completionLen)
		completionApplied = entry.completionApplied
	}
	return Outcome{
		Code: attempt.outcome, AppliedIndex: attempt.appliedIndex,
		CompletionAppliedSequence: completionApplied,
		CompletionBytes:           completionBytes,
	}, true, nil
}

// TakeCompletionInto copies a ready canonical completion into dst and releases
// this waiter. It returns ErrCompletionDestinationSmall without changing dst
// or releasing ownership when caller capacity is insufficient. A concurrent
// blocking Wait owns reclamation and makes TakeCompletionInto return
// ErrWaiterBusy.
func (waiter Waiter) TakeCompletionInto(
	dst []byte,
) ([]byte, Outcome, error) {
	dst, _, outcome, err := waiter.TakeCompletionIntoWithRefusal(dst, nil)
	return dst, outcome, err
}

// TakeCompletionIntoWithRefusal is TakeCompletionInto plus optional copy of the
// advisory MutationRefusal bytes recorded for the entry at apply time.
func (waiter Waiter) TakeCompletionIntoWithRefusal(
	dst []byte,
	refusalDst []byte,
) ([]byte, []byte, Outcome, error) {
	dst, refusalDst, _, outcome, err := waiter.TakeCompletionIntoWithSidecars(dst, refusalDst, nil)
	return dst, refusalDst, outcome, err
}

// TakeCompletionIntoWithSidecars is TakeCompletionInto plus optional copies of
// the advisory MutationRefusal and ReturnDocs sidecars recorded at apply time.
func (waiter Waiter) TakeCompletionIntoWithSidecars(
	dst []byte,
	refusalDst []byte,
	returnDocDst []byte,
) ([]byte, []byte, []byte, Outcome, error) {
	registry := waiter.registry
	if registry == nil {
		return dst, refusalDst, returnDocDst, Outcome{}, ErrWaiterClosed
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	outcome, ready, err := registry.pollWaiterLocked(waiter)
	if err != nil {
		return dst, refusalDst, returnDocDst, Outcome{}, err
	}
	record := &registry.waiters[waiter.index]
	if record.blocking {
		return dst, refusalDst, returnDocDst, Outcome{}, ErrWaiterBusy
	}
	if !ready {
		return dst, refusalDst, returnDocDst, Outcome{}, ErrWaiterPending
	}
	if outcome.CompletionBytes > cap(dst)-len(dst) {
		return dst, refusalDst, returnDocDst, outcome, ErrCompletionDestinationSmall
	}
	attempt := &registry.attempts[record.attempt]
	if attempt.hasFlag(attemptHasCompletion) {
		entry := &registry.entries[attempt.entry]
		slot := registry.completionSlot(attempt.entry)
		dst = append(dst, slot[:entry.completionLen]...)
		if refusalDst != nil && registry.refusalCount != 0 {
			refusalDst = registry.loadRefusalLocked(attempt.entry, entry.generation, refusalDst)
		}
		if returnDocDst != nil && registry.returnDocCount != 0 {
			returnDocDst = registry.loadReturnDocsLocked(attempt.entry, entry.generation, returnDocDst)
		}
	}
	if !registry.releaseWaiterLocked(waiter.index) {
		return dst, refusalDst, returnDocDst, Outcome{}, registry.failure
	}
	return dst, refusalDst, returnDocDst, outcome, nil
}

// HasReturnDocs reports whether entry waiter is currently holding a ReturnDocs
// sidecar frame without copying it.
func (waiter Waiter) HasReturnDocs() (int, bool) {
	registry := waiter.registry
	if registry == nil {
		return 0, false
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.returnDocCount == 0 || registry.returnDocSlots == nil {
		return 0, false
	}
	if _, ready, err := registry.pollWaiterLocked(waiter); err != nil || !ready {
		return 0, false
	}
	record := &registry.waiters[waiter.index]
	attempt := &registry.attempts[record.attempt]
	if !attempt.hasFlag(attemptHasCompletion) {
		return 0, false
	}
	entry := &registry.entries[attempt.entry]
	for i := range registry.returnDocSlots {
		slot := &registry.returnDocSlots[i]
		if slot.length != 0 && slot.entry == attempt.entry && slot.generation == entry.generation {
			return int(slot.length), true
		}
	}
	return 0, false
}

func (registry *Registry) storeReturnDocsLocked(entry uint32, generation uint64, data []byte) {
	if len(data) == 0 || len(data) > raftmodel.MaxNormalApplyReturnDocsBytes {
		return
	}
	if registry.returnDocSlots == nil {
		registry.returnDocSlots = new([maxRegistryReturnDocSlots]returnDocSidecarSlot)
	}
	free := -1
	for i := range registry.returnDocSlots {
		slot := &registry.returnDocSlots[i]
		if slot.length == 0 {
			if free < 0 {
				free = i
			}
			continue
		}
		if slot.entry == entry && slot.generation == generation {
			copy(slot.data[:len(data)], data)
			slot.length = uint16(len(data))
			return
		}
	}
	if free < 0 {
		return
	}
	slot := &registry.returnDocSlots[free]
	slot.entry = entry
	slot.generation = generation
	slot.length = uint16(len(data))
	copy(slot.data[:len(data)], data)
	registry.returnDocCount++
}

func (registry *Registry) loadReturnDocsLocked(entry uint32, generation uint64, dst []byte) []byte {
	if registry.returnDocSlots == nil {
		return dst
	}
	for i := range registry.returnDocSlots {
		slot := &registry.returnDocSlots[i]
		if slot.length != 0 && slot.entry == entry && slot.generation == generation {
			if cap(dst)-len(dst) >= int(slot.length) {
				dst = append(dst, slot.data[:slot.length]...)
			}
			return dst
		}
	}
	return dst
}

func (registry *Registry) clearReturnDocsLocked(entry uint32, generation uint64) {
	if registry.returnDocCount == 0 || registry.returnDocSlots == nil {
		return
	}
	for i := range registry.returnDocSlots {
		slot := &registry.returnDocSlots[i]
		if slot.length != 0 && slot.entry == entry && slot.generation == generation {
			slot.length = 0
			slot.entry = 0
			slot.generation = 0
			registry.returnDocCount--
			return
		}
	}
}

func (registry *Registry) storeRefusalLocked(entry uint32, generation uint64, data []byte) {
	if len(data) == 0 || len(data) > raftmodel.MaxNormalApplyRefusalBytes {
		return
	}
	free := -1
	for i := range registry.refusalSlots {
		slot := &registry.refusalSlots[i]
		if slot.length == 0 {
			if free < 0 {
				free = i
			}
			continue
		}
		if slot.entry == entry && slot.generation == generation {
			copy(slot.data[:len(data)], data)
			slot.length = uint8(len(data))
			return
		}
	}
	if free < 0 {
		return
	}
	slot := &registry.refusalSlots[free]
	slot.entry = entry
	slot.generation = generation
	slot.length = uint8(len(data))
	copy(slot.data[:len(data)], data)
	registry.refusalCount++
}

func (registry *Registry) loadRefusalLocked(entry uint32, generation uint64, dst []byte) []byte {
	for i := range registry.refusalSlots {
		slot := &registry.refusalSlots[i]
		if slot.length != 0 && slot.entry == entry && slot.generation == generation {
			if cap(dst)-len(dst) >= int(slot.length) {
				dst = append(dst, slot.data[:slot.length]...)
			}
			return dst
		}
	}
	return dst
}

func (registry *Registry) clearRefusalLocked(entry uint32, generation uint64) {
	if registry.refusalCount == 0 {
		return
	}
	for i := range registry.refusalSlots {
		slot := &registry.refusalSlots[i]
		if slot.length != 0 && slot.entry == entry && slot.generation == generation {
			slot.length = 0
			slot.entry = 0
			slot.generation = 0
			registry.refusalCount--
			return
		}
	}
}

// Cancel releases only this waiter's ownership. It never removes or blocks a
// Raft proposal that has already entered Host. If a Wait is blocking, physical
// slot reuse is deferred until that claimant observes cancellation and
// acknowledges the release.
func (waiter Waiter) Cancel() bool {
	registry := waiter.registry
	if registry == nil {
		return false
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if int(waiter.index) >= len(registry.waiters) {
		return false
	}
	record := &registry.waiters[waiter.index]
	if !record.active || record.generation != waiter.generation {
		return false
	}
	return registry.requestWaiterReleaseLocked(waiter.index)
}

func (registry *Registry) checkOpenForHostLocked() error {
	if registry.closed {
		return ErrRegistryClosed
	}
	if registry.failure != nil {
		return registry.failure
	}
	for index := range registry.shards {
		shard := &registry.shards[index].registry
		shard.mu.Lock()
		closed := shard.closed
		failure := shard.failure
		shard.mu.Unlock()
		if closed {
			return ErrRegistryClosed
		}
		if failure != nil {
			return failure
		}
	}
	return nil
}

// NewHost constructs a Host wired to this registry's settlement sink. Every
// live Host constructed from one Registry must own disjoint GroupKeys. Before a
// replacement Host admits the same GroupKey, callers must fence ingress,
// terminate pending attempts, and close the old Host. The ordinary
// multiraft.NewHost constructor keeps its explicit no-waiter sink.
func (registry *Registry) NewHost(limits multiraft.Limits) (*multiraft.Host, error) {
	if registry == nil {
		return nil, ErrRegistryClosed
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if err := registry.checkOpenForHostLocked(); err != nil {
		return nil, err
	}
	return multiraft.NewHostWithServingSinks(limits, multiraft.ServingSinks{
		Settle:          registry.settleOwnedAppliedBatchSharded,
		Proposals:       registry.settleProposalAdmission,
		ProposalGroups:  registry.settleProposalGroupTermination,
		ProposalPending: registry.hasPendingOwnedGroup,
		ClaimSource:     registry.claimAppliedSource,
		ReleaseSource:   registry.releaseAppliedSource,
	})
}

// NewExecutionLanes constructs deterministic Host lanes sharing this
// registry's concurrency-safe serving sinks.
func (registry *Registry) NewExecutionLanes(count int, limits multiraft.Limits) (*multiraft.ExecutionLanes, error) {
	if registry == nil {
		return nil, ErrRegistryClosed
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if err := registry.checkOpenForHostLocked(); err != nil {
		return nil, err
	}
	return multiraft.NewExecutionLanesWithServingSinks(count, limits, multiraft.ServingSinks{
		Settle:          registry.settleOwnedAppliedBatchSharded,
		Proposals:       registry.settleProposalAdmission,
		ProposalGroups:  registry.settleProposalGroupTermination,
		ProposalPending: registry.hasPendingOwnedGroup,
		ClaimSource:     registry.claimAppliedSource,
		ReleaseSource:   registry.releaseAppliedSource,
	})
}

func (registry *Registry) signalAttemptLocked(
	attemptIndex uint32,
	attempt *attemptRecord,
) bool {
	if attempt == nil || !attempt.hasFlag(attemptActive) ||
		int(attemptIndex) >= len(registry.attempts) ||
		&registry.attempts[attemptIndex] != attempt ||
		attempt.waiterCount > uint32(len(registry.waiters)) ||
		(attempt.waiterCount == 0) != (attempt.waiterHead == noIndex) {
		registry.corruptLocked(errors.New("attempt signal found an invalid owner or count"))
		return false
	}
	visited := uint32(0)
	previous := noIndex
	for index := attempt.waiterHead; index != noIndex; {
		if visited >= attempt.waiterCount || int(index) >= len(registry.waiters) {
			registry.corruptLocked(errors.New("attempt signal found a corrupt or cyclic waiter chain"))
			return false
		}
		waiter := &registry.waiters[index]
		if !waiter.active || waiter.attempt != attemptIndex ||
			waiter.attemptGeneration != attempt.generation || waiter.previous != previous ||
			waiter.wake == nil {
			registry.corruptLocked(errors.New("attempt signal found a foreign waiter record"))
			return false
		}
		notify(waiter.wake)
		visited++
		previous = index
		index = waiter.next
	}
	if visited != attempt.waiterCount {
		registry.corruptLocked(errors.New("attempt signal waiter count mismatch"))
		return false
	}
	return true
}

func (registry *Registry) validateAttemptWaitersLocked(
	attemptIndex uint32,
	attempt *attemptRecord,
) bool {
	if attempt == nil || !attempt.hasFlag(attemptActive) ||
		int(attemptIndex) >= len(registry.attempts) ||
		&registry.attempts[attemptIndex] != attempt ||
		attempt.waiterCount > uint32(len(registry.waiters)) ||
		(attempt.waiterCount == 0) != (attempt.waiterHead == noIndex) {
		return false
	}
	visited := uint32(0)
	previous := noIndex
	for index := attempt.waiterHead; index != noIndex; {
		if visited >= attempt.waiterCount || int(index) >= len(registry.waiters) {
			return false
		}
		waiter := &registry.waiters[index]
		if !waiter.active || waiter.attempt != attemptIndex ||
			waiter.attemptGeneration != attempt.generation || waiter.previous != previous ||
			waiter.wake == nil {
			return false
		}
		visited++
		previous = index
		index = waiter.next
	}
	return visited == attempt.waiterCount
}

func unexpectedSettlementError(err error) error {
	return fmt.Errorf("%w: %v", ErrSettlementResult, err)
}
