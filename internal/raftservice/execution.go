package raftservice

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

var ErrExecutionGroup = errors.New("raftservice: group is not assigned to an execution lane owner")

const (
	executionOwnersReady uint32 = iota
	executionOwnersRunning
	executionOwnersClosed
)

// ExecutionOptions configures one Owner loop for every lane in Lanes. Member
// metadata is split by the deterministic ExecutionLanes hash; callers never
// choose a lane at an ingress boundary.
type ExecutionOptions struct {
	Registry                   *raftserve.Registry
	Lanes                      *multiraft.ExecutionLanes
	Members                    []raftmember.RuntimeIdentity
	CommandFences              []CommandFence
	ReadSources                []ReadSource
	TransactionRecoverySources []TransactionRecoverySource
	MembershipAuthority        MembershipAuthority
	Outbound                   OutboundSink
	Pulse                      <-chan struct{}
	Limits                     Limits
	ProgressMetrics            *ProgressMetrics
}

// ExecutionOwners is the group-keyed serving capability over all execution
// lanes. It owns no transport: one shared transport can be installed as its
// Outbound sink and its TryInboundBestEffort method can serve one shared
// receiver without cross-lane head-of-line blocking.
type ExecutionOwners struct {
	lanes   *multiraft.ExecutionLanes
	owners  []*Owner
	metrics *ProgressMetrics
	byGroup atomic.Pointer[executionOwnerGroups]
	pulse   <-chan struct{}
	ticks   []chan struct{}

	// liveness and pinger are installed once by the authenticated peer
	// composition before Run; both are nil without one.
	liveness       *peerLiveness
	pinger         livenessPinger
	boot           uint64
	inboundDropped atomic.Uint64
	now            func() time.Time

	state   atomic.Uint32
	started chan struct{}
	done    chan struct{}
}

const executionOwnerLinearCap = 16

type executionOwnerEntry struct {
	group raftmember.GroupKey
	route executionOwnerRoute
}

type executionOwnerGroups struct {
	entries []executionOwnerEntry
	index   []int32 // open-addressed hash table (entryIdx+1, 0=empty) when len(entries) > executionOwnerLinearCap
}

func newExecutionOwnerGroups(entries []executionOwnerEntry) *executionOwnerGroups {
	g := &executionOwnerGroups{entries: entries}
	if len(entries) > executionOwnerLinearCap {
		capSize := 64
		for capSize < len(entries)*2 {
			capSize <<= 1
		}
		index := make([]int32, capSize)
		mask := uint64(capSize - 1)
		for i := range entries {
			slot := hashGroupKey(entries[i].group) & mask
			for index[slot] != 0 {
				slot = (slot + 1) & mask
			}
			index[slot] = int32(i + 1)
		}
		g.index = index
	}
	return g
}

func (g *executionOwnerGroups) lookup(group raftmember.GroupKey) (executionOwnerRoute, bool) {
	if g == nil || len(g.entries) == 0 {
		return executionOwnerRoute{}, false
	}
	if len(g.index) != 0 {
		mask := uint64(len(g.index) - 1)
		slot := hashGroupKey(group) & mask
		for {
			entry := g.index[slot]
			if entry == 0 {
				return executionOwnerRoute{}, false
			}
			idx := int(entry - 1)
			if g.entries[idx].group == group {
				return g.entries[idx].route, true
			}
			slot = (slot + 1) & mask
		}
	}
	for i := range g.entries {
		if g.entries[i].group == group {
			return g.entries[i].route, true
		}
	}
	return executionOwnerRoute{}, false
}

type executionOwnerRoute struct {
	owner *Owner
	ready *atomic.Bool
	point *pointReadViewSlot
}

// ExecutionGroup is the complete serving metadata installed with one adopted
// Runtime. Runtime ownership transfers only when the serialized lane owner
// has published every field and invoked the supplied transport commit.
type ExecutionGroup struct {
	Runtime  *raftmember.Runtime
	Identity raftmember.RuntimeIdentity
	Command  CommandFence
	Read     ReadSource
	Recovery TransactionRecoverySource
}

func NewExecutionOwners(options ExecutionOptions) (*ExecutionOwners, error) {
	if options.Lanes == nil || options.Registry == nil || options.Lanes.Count() == 0 ||
		len(options.CommandFences) != len(options.Members) ||
		(len(options.ReadSources) != 0 && len(options.ReadSources) != len(options.Members)) ||
		(len(options.TransactionRecoverySources) != 0 && len(options.TransactionRecoverySources) != len(options.Members)) {
		return nil, ErrInvalidOwner
	}
	count := options.Lanes.Count()
	type laneMetadata struct {
		members    []raftmember.RuntimeIdentity
		commands   []CommandFence
		reads      []ReadSource
		recoveries []TransactionRecoverySource
	}
	metadata := make([]laneMetadata, count)
	seen := make([]raftmember.GroupKey, 0, len(options.Members))
	var seenIdx []int32
	if len(options.Members) > executionOwnerLinearCap {
		capSize := 64
		for capSize < len(options.Members)*2 {
			capSize <<= 1
		}
		seenIdx = make([]int32, capSize)
	}
	for index, member := range options.Members {
		if len(seenIdx) != 0 {
			mask := uint64(len(seenIdx) - 1)
			slot := hashGroupKey(member.Group) & mask
			for {
				entry := seenIdx[slot]
				if entry == 0 {
					seenIdx[slot] = int32(len(seen) + 1)
					break
				}
				if seen[entry-1] == member.Group {
					return nil, ErrInvalidOwner
				}
				slot = (slot + 1) & mask
			}
		} else {
			for i := range seen {
				if seen[i] == member.Group {
					return nil, ErrInvalidOwner
				}
			}
		}
		seen = append(seen, member.Group)
		lane, err := options.Lanes.Lane(member.Group)
		if err != nil {
			return nil, ErrInvalidOwner
		}
		item := &metadata[lane]
		item.members = append(item.members, member)
		item.commands = append(item.commands, options.CommandFences[index])
		if len(options.ReadSources) != 0 {
			item.reads = append(item.reads, options.ReadSources[index])
		}
		if len(options.TransactionRecoverySources) != 0 {
			item.recoveries = append(item.recoveries, options.TransactionRecoverySources[index])
		}
	}
	result := &ExecutionOwners{
		lanes: options.Lanes, owners: make([]*Owner, count),
		metrics: options.ProgressMetrics,
		pulse:   options.Pulse, ticks: make([]chan struct{}, count),
		started: make(chan struct{}), done: make(chan struct{}),
	}
	entries := make([]executionOwnerEntry, 0, len(options.Members))
	for lane := 0; lane < count; lane++ {
		view, err := options.Lanes.OwnerLane(lane)
		if err != nil {
			return nil, err
		}
		result.ticks[lane] = make(chan struct{}, 1)
		item := metadata[lane]
		pointSlots := make(map[raftmember.GroupKey]*pointReadViewSlot, len(item.members))
		for _, member := range item.members {
			pointSlots[member.Group] = &pointReadViewSlot{}
		}
		owner, err := newOwner(Options{
			Registry: options.Registry, Members: item.members, CommandFences: item.commands,
			ReadSources: item.reads, TransactionRecoverySources: item.recoveries,
			MembershipAuthority: options.MembershipAuthority, Outbound: options.Outbound,
			Pulse: result.ticks[lane], Limits: options.Limits,
			ProgressMetrics: options.ProgressMetrics, pointReadSlots: pointSlots,
		}, view, true)
		if err != nil {
			return nil, err
		}
		result.owners[lane] = owner
		for _, member := range item.members {
			entries = append(entries, executionOwnerEntry{
				group: member.Group,
				route: executionOwnerRoute{owner: owner, point: pointSlots[member.Group]},
			})
		}
	}
	result.byGroup.Store(newExecutionOwnerGroups(entries))
	return result, nil
}

// ProgressMetrics returns the current bounded RF3 serving counter cut. It is
// safe to call concurrently with every owner lane.
func (owners *ExecutionOwners) ProgressMetrics() ProgressMetricsSnapshot {
	if owners == nil {
		return ProgressMetricsSnapshot{}
	}
	return owners.metrics.Snapshot()
}

// GroupProgressMetrics returns the local member identity and exact counters
// for one group without entering an owner lane.
func (owners *ExecutionOwners) GroupProgressMetrics(group raftmember.GroupKey) (raftmember.RuntimeIdentity, ProgressMetricsSnapshot, bool) {
	if owners == nil || owners.metrics == nil {
		return raftmember.RuntimeIdentity{}, ProgressMetricsSnapshot{}, false
	}
	return owners.metrics.GroupProgressMetrics(group)
}

// EnsureReadAuthorityRound offers one bounded due-threshold renewal or
// acquisition opportunity to the exact serialized execution lane. A usable
// token is reused until its conservative renewal lead window, so this method
// may be called for every read without starting a quorum round per read.
func (owners *ExecutionOwners) EnsureReadAuthorityRound(group raftmember.GroupKey) error {
	if owners == nil || owners.lanes == nil {
		return ErrOwnerClosed
	}
	return owners.lanes.EnsureReadAuthorityRound(group)
}

// ReadAuthorityRoundMetrics returns actual protocol rounds started across all
// groups. It is intentionally separate from ProgressMetrics.AuthorityRoundAttempts,
// which counts owner-side per-read offers and cannot prove quorum amortization.
func (owners *ExecutionOwners) ReadAuthorityRoundMetrics() raftmember.ReadAuthorityRoundMetrics {
	if owners == nil || owners.lanes == nil {
		return raftmember.ReadAuthorityRoundMetrics{}
	}
	return owners.lanes.ReadAuthorityRoundMetrics()
}

// ReadAuthorityEvidence returns one detached authority record for every live
// group. ExecutionLanes takes each owner lock before reading its Runtime, so a
// diagnostic snapshot cannot race a protocol mutation.
func (owners *ExecutionOwners) ReadAuthorityEvidence() []raftmember.ReadAuthorityEvidence {
	if owners == nil || owners.lanes == nil {
		return nil
	}
	return owners.lanes.ReadAuthorityEvidence()
}

func (owners *ExecutionOwners) owner(group raftmember.GroupKey) (*Owner, error) {
	route, err := owners.ownerRoute(group)
	if err != nil {
		return nil, err
	}
	return route.owner, nil
}

func (owners *ExecutionOwners) ownerRoute(group raftmember.GroupKey) (executionOwnerRoute, error) {
	if owners == nil || group == (raftmember.GroupKey{}) {
		return executionOwnerRoute{}, ErrExecutionGroup
	}
	groups := owners.byGroup.Load()
	if groups == nil {
		return executionOwnerRoute{}, ErrExecutionGroup
	}
	route, found := groups.lookup(group)
	if !found || route.owner == nil || route.ready != nil && !route.ready.Load() {
		return executionOwnerRoute{}, ErrExecutionGroup
	}
	return route, nil
}

// installGroup runs the entire registry transaction on the owning lane.
// Acquiring the registry lock before enqueueing would deadlock with that
// lane publishing committed membership. The final publication remains a
// no-fail handoff after Host ownership and serving metadata are installed.
func (owners *ExecutionOwners) installGroup(group ExecutionGroup, change func(func(func()) error) error) error {
	if owners == nil || change == nil || group.Runtime == nil ||
		group.Identity != group.Runtime.Identity() || owners.state.Load() != executionOwnersRunning {
		return ErrInvalidOwner
	}
	laneIndex, err := owners.lanes.Lane(group.Identity.Group)
	if err != nil || laneIndex < 0 || laneIndex >= len(owners.owners) {
		return errors.Join(ErrExecutionGroup, err)
	}
	owner := owners.owners[laneIndex]
	ready := new(atomic.Bool)
	point := &pointReadViewSlot{}
	return owner.installExecutionGroup(group, point, func(install func(func()) error) error {
		return change(func(publish func()) error {
			return install(func() {
				current := owners.byGroup.Load()
				var curLen int
				if current != nil {
					curLen = len(current.entries)
				}
				nextEntries := make([]executionOwnerEntry, curLen, curLen+1)
				if current != nil {
					copy(nextEntries, current.entries)
				}
				nextEntries = append(nextEntries, executionOwnerEntry{
					group: group.Identity.Group,
					route: executionOwnerRoute{owner: owner, ready: ready, point: point},
				})
				owners.byGroup.Store(newExecutionOwnerGroups(nextEntries))
				publish()
				ready.Store(true)
			})
		})
	})
}

func (owners *ExecutionOwners) removeGroup(
	identity raftmember.RuntimeIdentity,
	change func(func(func()) error) error,
) error {
	group := identity.Group
	if owners == nil || group == (raftmember.GroupKey{}) || change == nil ||
		owners.state.Load() != executionOwnersRunning {
		return ErrInvalidOwner
	}
	owner, err := owners.owner(group)
	if err != nil {
		return err
	}
	route, _ := owners.byGroup.Load().lookup(group)
	return owner.removeExecutionGroup(identity, func(remove func(func()) error) error {
		return change(func(withdraw func()) error {
			return remove(func() {
				if route.ready != nil {
					route.ready.Store(false)
				}
				withdraw()
				current := owners.byGroup.Load()
				nextEntries := make([]executionOwnerEntry, 0, len(current.entries)-1)
				for i := range current.entries {
					if current.entries[i].group != group {
						nextEntries = append(nextEntries, current.entries[i])
					}
				}
				owners.byGroup.Store(newExecutionOwnerGroups(nextEntries))
			})
		})
	})
}

// Run starts every lane owner before publishing readiness. The first lane
// exit cancels and joins all others, then closes the aggregate lane set.
func (owners *ExecutionOwners) Run(parent context.Context) error {
	if owners == nil || parent == nil || !owners.state.CompareAndSwap(executionOwnersReady, executionOwnersRunning) {
		return ErrOwnerClosed
	}
	ctx, cancel := context.WithCancelCause(parent)
	defer close(owners.done)
	defer owners.state.Store(executionOwnersClosed)
	results := make(chan error, len(owners.owners))
	for _, owner := range owners.owners {
		go func(owner *Owner) { results <- owner.Run(ctx) }(owner)
	}
	for _, owner := range owners.owners {
		<-owner.Started()
	}
	close(owners.started)
	go owners.fanoutTicks(ctx)
	first := <-results
	if first == nil {
		first = ErrOwnerClosed
	}
	cancel(first)
	joined := first
	for completed := 1; completed < len(owners.owners); completed++ {
		if err := <-results; err != nil && !errors.Is(err, first) {
			joined = errors.Join(joined, err)
		}
	}
	return errors.Join(joined, owners.lanes.Close())
}

func (owners *ExecutionOwners) fanoutTicks(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-owners.pulse:
			if !ok {
				owners.pulse = nil
				continue
			}
			// Node liveness runs on every pulse, independent of whether any
			// lane has an active group: it is what wakes quiesced groups.
			owners.pulseLiveness()
			for lane, tick := range owners.ticks {
				if !owners.owners[lane].hasActiveGroups() {
					continue
				}
				select {
				case tick <- struct{}{}:
				default:
				}
			}
		}
	}
}

func (owners *ExecutionOwners) HandleInbound(ctx context.Context, inbound rafttransport.Inbound) error {
	if owners != nil && owners.liveness != nil {
		owners.liveness.observe(inbound.Node, inbound.Ping)
	}
	if inbound.Ping != 0 {
		// A ping is node-level liveness only; it belongs to no group.
		return nil
	}
	owner, err := owners.owner(inbound.Group)
	if err != nil {
		return err
	}
	return owner.HandleInbound(ctx, inbound)
}

// TryInboundBestEffort routes one authenticated inbound frame non-blockingly to
// its owning lane. Transient unknown-group races (ErrExecutionGroup) and
// per-lane queue backpressure drop the ordinary Raft packet cleanly and
// increment InboundDropped instead of blocking sibling lanes or killing the
// shared peer stream.
func (owners *ExecutionOwners) TryInboundBestEffort(ctx context.Context, inbound rafttransport.Inbound) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if owners == nil {
		return ErrOwnerClosed
	}
	state := owners.state.Load()
	if state == executionOwnersClosed {
		return ErrOwnerClosed
	}
	if owners.liveness != nil {
		owners.liveness.observe(inbound.Node, inbound.Ping)
	}
	if inbound.Ping != 0 {
		// A ping is node-level liveness only; it belongs to no group.
		return nil
	}
	if state != executionOwnersRunning {
		return ErrOwnerClosed
	}
	owner, err := owners.owner(inbound.Group)
	if err != nil {
		if err == ErrExecutionGroup {
			if release := inbound.ControlRelease(); release != nil {
				release()
			}
			owners.inboundDropped.Add(1)
			return nil
		}
		return err
	}
	return owner.TryInboundBestEffort(ctx, inbound)
}

// InboundDropped returns the cumulative number of authenticated inbound Raft
// packets dropped across routing and every execution lane via
// TryInboundBestEffort.
func (owners *ExecutionOwners) InboundDropped() uint64 {
	if owners == nil {
		return 0
	}
	total := owners.inboundDropped.Load()
	for _, owner := range owners.owners {
		total += owner.InboundDropped()
	}
	return total
}
func (owners *ExecutionOwners) Probe(ctx context.Context, group raftmember.GroupKey) (ServingState, error) {
	owner, err := owners.owner(group)
	if err != nil {
		return ServingState{}, err
	}
	return owner.Probe(ctx, group)
}
func (owners *ExecutionOwners) Campaign(ctx context.Context, group raftmember.GroupKey) error {
	owner, err := owners.owner(group)
	if err != nil {
		return err
	}
	return owner.Campaign(ctx, group)
}
func (owners *ExecutionOwners) WakeGroup(ctx context.Context, group raftmember.GroupKey) error {
	owner, err := owners.owner(group)
	if err != nil {
		return err
	}
	return owner.WakeGroup(ctx, group)
}

// peerRetirementSource reports physical peer retirements; node liveness drops
// a retired peer instead of reporting it lapsed forever.
type peerRetirementSource interface {
	OnPeerRetired(func(rafttransport.NodeID))
}

// livenessPinger queues node-pair pings to peers whose streams are idle.
type livenessPinger interface {
	PingIdlePeers(now time.Time, bootIncarnation uint64, idle time.Duration) int
}

// installLiveness wires node-pair liveness before Run. Without it a peer
// disconnect falls back to waking every group.
func (owners *ExecutionOwners) installLiveness(
	local rafttransport.NodeID,
	tickInterval time.Duration,
	peers []rafttransport.NodeID,
	resolver memberNodeResolver,
	pinger livenessPinger,
) {
	if owners == nil || tickInterval <= 0 {
		return
	}
	sinks := make([]nodeWakeSink, 0, len(owners.owners))
	for _, owner := range owners.owners {
		owner.nodeWakes.resolver = resolver
		sinks = append(sinks, owner)
	}
	owners.liveness = newPeerLiveness(local, tickInterval, peers, sinks)
	if source, ok := resolver.(peerRetirementSource); ok {
		source.OnPeerRetired(owners.liveness.forget)
	}
	owners.pinger = pinger
	owners.boot = owners.lanes.BootIncarnation()
	if owners.now == nil {
		owners.now = time.Now
	}
}

func (owners *ExecutionOwners) pulseLiveness() {
	if owners.liveness == nil {
		return
	}
	now := owners.now()
	owners.liveness.check(now)
	if owners.pinger != nil {
		owners.pinger.PingIdlePeers(now, owners.boot, owners.liveness.pingAfter)
	}
}

// peerDisconnected handles one peer stream failure. With node liveness the
// peer lapses and only the groups it leads wake; without it every group
// wakes, as before liveness existed.
func (owners *ExecutionOwners) peerDisconnected(node rafttransport.NodeID) {
	if owners == nil {
		return
	}
	if owners.liveness != nil {
		owners.liveness.disconnect(node)
		return
	}
	owners.NotifyPeerDisconnect()
}

// NotifyPeerDisconnect signals every execution lane without blocking to wake
// quiescent groups and reset idle quiescence counters after a peer disconnect.
func (owners *ExecutionOwners) NotifyPeerDisconnect() {
	if owners == nil {
		return
	}
	for _, owner := range owners.owners {
		owner.NotifyPeerDisconnect()
	}
}
func (owners *ExecutionOwners) SubmitOwned(ctx context.Context, fence ServingFence, data []byte) (Result, error) {
	owner, err := owners.owner(fence.Group)
	if err != nil {
		return Result{}, err
	}
	return owner.SubmitOwned(ctx, fence, data)
}
func (owners *ExecutionOwners) SubmitOwnedAuthorized(
	ctx context.Context,
	fence ServingFence,
	data []byte,
	authorize ProposalAuthorization,
) (Result, error) {
	owner, err := owners.owner(fence.Group)
	if err != nil {
		return Result{}, err
	}
	return owner.SubmitOwnedAuthorized(ctx, fence, data, authorize)
}
func (owners *ExecutionOwners) ApplyMembership(ctx context.Context, request MembershipRequest) error {
	owner, err := owners.owner(request.Fence.Group)
	if err != nil {
		return err
	}
	return owner.ApplyMembership(ctx, request)
}
func (owners *ExecutionOwners) ProposeOwnershipTransition(ctx context.Context, fence ServingFence, command []byte) error {
	owner, err := owners.owner(fence.Group)
	if err != nil {
		return err
	}
	return owner.ProposeOwnershipTransition(ctx, fence, command)
}
func (owners *ExecutionOwners) ProposeSchemaTransition(ctx context.Context, fence ServingFence, command []byte) error {
	owner, err := owners.owner(fence.Group)
	if err != nil {
		return err
	}
	return owner.ProposeSchemaTransition(ctx, fence, command)
}
func (owners *ExecutionOwners) ObserveSchemaTransition(
	ctx context.Context, group raftmember.GroupKey, command []byte,
) (bool, error) {
	owner, err := owners.owner(group)
	if err != nil {
		return false, err
	}
	return owner.ObserveSchemaTransition(ctx, group, command)
}
func (owners *ExecutionOwners) QuiesceSchemaGeneration(ctx context.Context, fence ServingFence, command []byte) error {
	owner, err := owners.owner(fence.Group)
	if err != nil {
		return err
	}
	return owner.QuiesceSchemaGeneration(ctx, fence, command)
}
func (owners *ExecutionOwners) QuiesceCommittedSchemaGeneration(
	ctx context.Context, group raftmember.GroupKey, command []byte,
) error {
	owner, err := owners.owner(group)
	if err != nil {
		return err
	}
	return owner.QuiesceCommittedSchemaGeneration(ctx, group, command)
}
func (owners *ExecutionOwners) FenceCommittedSchemaGeneration(
	ctx context.Context, group raftmember.GroupKey, command []byte,
) error {
	owner, err := owners.owner(group)
	if err != nil {
		return err
	}
	return owner.FenceCommittedSchemaGeneration(ctx, group, command)
}
func (owners *ExecutionOwners) InstallSchemaGeneration(
	ctx context.Context, group raftmember.GroupKey,
	database *sqldriver.Database, apply *sqldriver.ReplicatedApply,
	expectedSQL sqldriver.ReplicatedShardStoreIdentity,
	expectedApply sqldriver.ReplicatedApplyIdentity,
) error {
	owner, err := owners.owner(group)
	if err != nil {
		return err
	}
	return owner.InstallSchemaGeneration(
		ctx, group, database, apply, expectedSQL, expectedApply,
	)
}
func (owners *ExecutionOwners) RetireReplicaSource(ctx context.Context, request ReplicaRetirementRequest) error {
	owner, err := owners.owner(request.Fence.Group)
	if err != nil {
		return err
	}
	return owner.RetireReplicaSource(ctx, request)
}
func (owners *ExecutionOwners) ObserveReplica(ctx context.Context, group raftmember.GroupKey, target uint64) (ReplicaObservation, error) {
	owner, err := owners.owner(group)
	if err != nil {
		return ReplicaObservation{}, err
	}
	return owner.ObserveReplica(ctx, group, target)
}
func (owners *ExecutionOwners) ObserveReplicaHealth(
	ctx context.Context, group raftmember.GroupKey, target uint64,
) (ReplicaHealthObservation, error) {
	owner, err := owners.owner(group)
	if err != nil {
		return ReplicaHealthObservation{}, err
	}
	return owner.ObserveReplicaHealth(ctx, group, target)
}
func (owners *ExecutionOwners) ReadPoint(ctx context.Context, request PointReadRequest) (PointReadResult, PointReadLease, error) {
	owner, err := owners.owner(request.Fence.Group)
	if err != nil {
		return PointReadResult{}, nil, err
	}
	return owner.ReadPoint(ctx, request)
}
func (owners *ExecutionOwners) ReadTransaction(ctx context.Context, request TransactionReadRequest) (TransactionReadResult, TransactionReadLease, error) {
	owner, err := owners.owner(request.Fence.Group)
	if err != nil {
		return TransactionReadResult{}, nil, err
	}
	return owner.ReadTransaction(ctx, request)
}
func (owners *ExecutionOwners) ReadRequestLedger(ctx context.Context, request RequestLedgerReadRequest) (RequestLedgerReadResult, RequestLedgerReadLease, error) {
	owner, err := owners.owner(request.Fence.Group)
	if err != nil {
		return RequestLedgerReadResult{}, nil, err
	}
	return owner.ReadRequestLedger(ctx, request)
}
func (owners *ExecutionOwners) ReadExecutionPin(ctx context.Context, request ExecutionPinReadRequest) (ExecutionPinReadResult, ExecutionPinReadLease, error) {
	owner, err := owners.owner(request.Fence.Group)
	if err != nil {
		return ExecutionPinReadResult{}, nil, err
	}
	return owner.ReadExecutionPin(ctx, request)
}
func (owners *ExecutionOwners) ReadLinearizableSnapshot(ctx context.Context,
	request LinearizableSnapshotRequest,
) (*LinearizableSnapshotCut, error) {
	owner, err := owners.owner(request.Fence.Group)
	if err != nil {
		return nil, err
	}
	return owner.ReadLinearizableSnapshot(ctx, request)
}
func (owners *ExecutionOwners) Started() <-chan struct{} {
	if owners == nil {
		return nil
	}
	return owners.started
}
func (owners *ExecutionOwners) Done() <-chan struct{} {
	if owners == nil {
		return nil
	}
	return owners.done
}
func (owners *ExecutionOwners) Running() bool {
	if owners == nil || owners.state.Load() != executionOwnersRunning {
		return false
	}
	for _, owner := range owners.owners {
		if !owner.Running() {
			return false
		}
	}
	return true
}
