// Package raftserve provides a bounded proposal waiter and result settlement
// safe point. It does not provide a listener, authentication, leader routing,
// gateway integration, or a complete serving protocol.
package raftserve

import (
	"errors"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"hash/maphash"
	"math"
	"sync"
	"sync/atomic"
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
