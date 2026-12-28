package gateway

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/servicemetrics"
)

const AbsoluteMaxDistributedMetricSamples = 1 << 15

var ErrDistributedMetrics = errors.New("gateway: invalid distributed metrics collection")

type DistributedMetricsOpen interface {
	OpenShardControl(context.Context, rafttransport.NodeID) (rafttransport.PeerConnection, error)
}

// DistributedMetricsEndpointOpen is implemented by openers that retain the
// authenticated directory identity, rather than resolving a node ID through
// a mutable address map.  It lets node aggregates prove that a sample came
// from the exact current incarnation that registered the slot.
type DistributedMetricsEndpointOpen interface {
	OpenShardControlEndpoint(context.Context, ReplicatedEndpoint) (rafttransport.PeerConnection, error)
}

type DistributedMetricsSample struct {
	Group  raftmember.GroupKey
	Member uint64
	Node   rafttransport.NodeID
	// NodeIncarnation is the directory incarnation a node-aggregate slot was
	// registered for; zero for group samples.
	NodeIncarnation uint64
	Cut             raftservice.ProgressMetricsSnapshot
	Stages          servicemetrics.StageMetricsSnapshot
	Budget          servicemetrics.MigrationBudgetSnapshot
	NodeAggregate   bool
	Reads           uint64
	Faults          uint64
}

type DistributedMetricsAggregate struct {
	Cut      raftservice.ProgressMetricsSnapshot
	Stages   servicemetrics.StageMetricsSnapshot
	Budget   servicemetrics.MigrationBudgetSnapshot
	Samples  uint64
	Reads    uint64
	Faults   uint64
	Overflow bool
}

type distributedMetricsSlot struct {
	group           raftmember.GroupKey
	member          uint64
	node            rafttransport.NodeID
	nodeIncarnation uint64
	controlAddress  string
	seq             atomic.Uint64
	refreshing      atomic.Bool
	values          [9]atomic.Uint64
	stages          [27]atomic.Uint64
	budget          [4]atomic.Uint64
	nodeAggregate   bool
	reads           atomic.Uint64
	faults          atomic.Uint64
}

type distributedMetricsView struct {
	slots  []*distributedMetricsSlot
	active []int
}

type DistributedMetrics struct {
	opener DistributedMetricsOpen
	mu     sync.Mutex
	view   atomic.Pointer[distributedMetricsView]
	slots  []*distributedMetricsSlot
	active []int
}

type distributedMetricsNodeIdentity struct {
	node        rafttransport.NodeID
	incarnation uint64
}

// NewDistributedMetrics fixes the complete group/member directory once. The
// serving read path subsequently loads only atomics and caller-owned storage.
func NewDistributedMetrics(opener DistributedMetricsOpen, routes []ReplicatedRoute) (*DistributedMetrics, error) {
	if opener == nil || len(routes) == 0 || len(routes) > AbsoluteMaxDistributedMetricSamples {
		return nil, ErrDistributedMetrics
	}
	count := 0
	for _, route := range routes {
		if route.Group == (raftmember.GroupKey{}) || len(route.Replicas) == 0 ||
			count > AbsoluteMaxDistributedMetricSamples-len(route.Replicas) {
			return nil, ErrDistributedMetrics
		}
		count += len(route.Replicas)
	}
	nodes := make([]distributedMetricsNodeIdentity, 0, count)
	for _, route := range routes {
		for _, endpoint := range route.Replicas {
			if endpoint.Node == (rafttransport.NodeID{}) {
				return nil, ErrDistributedMetrics
			}
			identity := distributedMetricsNodeIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
			found := false
			for _, node := range nodes {
				if node == identity {
					found = true
					break
				}
			}
			if !found {
				nodes = append(nodes, identity)
			}
		}
	}
	if count > AbsoluteMaxDistributedMetricSamples-len(nodes) {
		return nil, ErrDistributedMetrics
	}
	metrics := &DistributedMetrics{opener: opener, slots: make([]*distributedMetricsSlot, count+len(nodes))}
	for i := range metrics.slots {
		metrics.slots[i] = &distributedMetricsSlot{}
	}
	index := 0
	for _, route := range routes {
		for _, endpoint := range route.Replicas {
			if endpoint.Member == 0 || endpoint.Node == (rafttransport.NodeID{}) {
				return nil, ErrDistributedMetrics
			}
			for prior := 0; prior < index; prior++ {
				if metrics.slots[prior].group == route.Group && metrics.slots[prior].member == endpoint.Member {
					return nil, ErrDistributedMetrics
				}
			}
			metrics.slots[index].group, metrics.slots[index].member, metrics.slots[index].node =
				route.Group, endpoint.Member, endpoint.Node
			metrics.slots[index].nodeIncarnation, metrics.slots[index].controlAddress =
				endpoint.NodeIncarnation, endpoint.ControlAddress
			index++
		}
	}
	for _, node := range nodes {
		metrics.slots[index].node, metrics.slots[index].nodeIncarnation,
			metrics.slots[index].nodeAggregate = node.node, node.incarnation, true
		index++
	}
	metrics.active = make([]int, len(metrics.slots))
	for index := range metrics.active {
		metrics.active[index] = index
	}
	metrics.view.Store(&distributedMetricsView{slots: metrics.slots, active: metrics.active})
	return metrics, nil
}

func (metrics *DistributedMetrics) Len() int {
	if metrics == nil {
		return 0
	}
	if v := metrics.view.Load(); v != nil {
		return len(v.active)
	}
	return 0
}

// UpdateNodeAggregates replaces the node-aggregate directory with the current
// authenticated control-directory cut. A gateway's initial catalog can be
// smaller than the live control directory while an empty target is joining,
// so node-wide metrics must grow with that directory rather than silently
// omitting the target's authenticated budget. Repeated registrations are
// idempotent for an exact node/incarnation identity; stale identities are
// removed from the active view while their bounded cache remains reusable.
func (metrics *DistributedMetrics) UpdateNodeAggregates(endpoints []ReplicatedEndpoint) error {
	if metrics == nil {
		return ErrDistributedMetrics
	}
	unique := make([]ReplicatedEndpoint, 0, len(endpoints))
	findUnique := func(identity distributedMetricsNodeIdentity) int {
		for i := range unique {
			if unique[i].Node == identity.node && unique[i].NodeIncarnation == identity.incarnation {
				return i
			}
		}
		return -1
	}
	for _, endpoint := range endpoints {
		if endpoint.Node == (rafttransport.NodeID{}) || endpoint.NodeIncarnation == 0 || endpoint.ControlAddress == "" {
			return ErrDistributedMetrics
		}
		identity := distributedMetricsNodeIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
		if prior := findUnique(identity); prior >= 0 {
			if unique[prior].ControlAddress != endpoint.ControlAddress {
				return ErrDistributedMetrics
			}
			continue
		}
		unique = append(unique, endpoint)
	}
	if len(unique) > AbsoluteMaxDistributedMetricSamples {
		return ErrDistributedMetrics
	}
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	missing := 0
	type nodeSlotIndex struct {
		identity distributedMetricsNodeIdentity
		index    int
	}
	indices := make([]nodeSlotIndex, 0, len(unique))
	findSlot := func(identity distributedMetricsNodeIdentity) int {
		for i := range indices {
			if indices[i].identity == identity {
				return indices[i].index
			}
		}
		return -1
	}
	for index := range metrics.slots {
		slot := metrics.slots[index]
		if !slot.nodeAggregate {
			continue
		}
		identity := distributedMetricsNodeIdentity{node: slot.node, incarnation: slot.nodeIncarnation}
		if findSlot(identity) < 0 {
			indices = append(indices, nodeSlotIndex{identity: identity, index: index})
		}
	}
	for _, endpoint := range unique {
		identity := distributedMetricsNodeIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
		if index := findSlot(identity); index >= 0 {
			if address := metrics.slots[index].controlAddress; address != "" && address != endpoint.ControlAddress {
				return ErrDistributedMetrics
			}
			continue
		}
		missing++
	}
	if len(metrics.slots) > AbsoluteMaxDistributedMetricSamples ||
		missing > AbsoluteMaxDistributedMetricSamples-len(metrics.slots) {
		return ErrDistributedMetrics
	}
	for _, endpoint := range unique {
		identity := distributedMetricsNodeIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
		index := findSlot(identity)
		if index < 0 {
			index = len(metrics.slots)
			metrics.slots = append(metrics.slots, &distributedMetricsSlot{
				node: endpoint.Node, nodeIncarnation: endpoint.NodeIncarnation,
				controlAddress: endpoint.ControlAddress, nodeAggregate: true,
			})
			indices = append(indices, nodeSlotIndex{identity: identity, index: index})
			continue
		}
		if metrics.slots[index].controlAddress == "" {
			old := metrics.slots[index]
			metrics.slots[index] = &distributedMetricsSlot{
				group: old.group, member: old.member, node: old.node,
				nodeIncarnation: old.nodeIncarnation, controlAddress: endpoint.ControlAddress,
				nodeAggregate: old.nodeAggregate,
			}
		}
	}
	active := make([]int, 0, len(metrics.slots))
	for index := range metrics.slots {
		if !metrics.slots[index].nodeAggregate {
			active = append(active, index)
		}
	}
	for _, endpoint := range unique {
		identity := distributedMetricsNodeIdentity{node: endpoint.Node, incarnation: endpoint.NodeIncarnation}
		active = append(active, findSlot(identity))
	}
	slotsSnap := make([]*distributedMetricsSlot, len(metrics.slots))
	copy(slotsSnap, metrics.slots)
	metrics.active = active
	metrics.view.Store(&distributedMetricsView{slots: slotsSnap, active: active})
	return nil
}

// RefreshOne performs one authenticated fixed-width exchange. Publication is
// a seqlock write; readers never observe fields from two remote cuts.
func (metrics *DistributedMetrics) RefreshOne(ctx context.Context, index int) error {
	if metrics == nil || ctx == nil {
		return ErrDistributedMetrics
	}
	view := metrics.view.Load()
	if view == nil || index < 0 || index >= len(view.active) {
		return ErrDistributedMetrics
	}
	slot := view.slots[view.active[index]]
	node, nodeIncarnation, controlAddress := slot.node, slot.nodeIncarnation, slot.controlAddress
	group, member, nodeAggregate := slot.group, slot.member, slot.nodeAggregate
	if !slot.refreshing.CompareAndSwap(false, true) {
		return ErrDistributedMetrics
	}
	defer slot.refreshing.Store(false)
	client := servicemetrics.Client{Open: func(openCtx context.Context) (rafttransport.PeerConnection, error) {
		if nodeIncarnation != 0 && controlAddress != "" {
			if opener, ok := metrics.opener.(DistributedMetricsEndpointOpen); ok {
				return opener.OpenShardControlEndpoint(openCtx, ReplicatedEndpoint{
					Node: node, NodeIncarnation: nodeIncarnation, ControlAddress: controlAddress,
				})
			}
		}
		return metrics.opener.OpenShardControl(openCtx, node)
	}}
	var snapshot servicemetrics.Snapshot
	var err error
	if nodeAggregate {
		snapshot, err = client.ReadNode(ctx)
	} else {
		snapshot, err = client.ReadGroup(ctx, group)
	}
	slot.reads.Add(1)
	if err != nil || snapshot.Group != group || snapshot.Member != member {
		slot.faults.Add(1)
		return errors.Join(ErrDistributedMetrics, err)
	}
	values := [...]uint64{snapshot.Metrics.ProposalCommands, snapshot.Metrics.ProposalBytes,
		snapshot.Metrics.AppliedEntries, snapshot.Metrics.ReadyPersisted,
		snapshot.Metrics.SnapshotsFinished, snapshot.Metrics.ReadCompletions, snapshot.Metrics.Faults,
		snapshot.Metrics.CommitAdvancements, snapshot.Metrics.CommittedEntries}
	slot.seq.Add(1)
	for i, value := range values {
		slot.values[i].Store(value)
	}
	stages := snapshot.Stages
	stageValues := [...]uint64{stages.CheckpointApplied, stages.Checkpoints, stages.PhysicalCheckpoints,
		stages.CheckpointBarrierSyncs, stages.WALLiveBytes, stages.WALEntries, stages.WALSyncs,
		stages.BackupRequests, stages.BackupFaults, stages.BackupLogicalBytes, stages.BackupScanBytes,
		stages.SnapshotTransferChunks, stages.SnapshotTransferBytes, stages.SnapshotResidentBytes,
		stages.ReplicaActionRequests, stages.ReplicaActionCompletions, stages.ReplicaActionFaults,
		stages.SplitControlRequests, stages.SplitControlCompletions, stages.SplitControlFaults,
		stages.BootstrapRequests, stages.BootstrapChunks, stages.BootstrapBytes, stages.BootstrapCompletions,
		stages.BootstrapFaults, stages.BootstrapResidentBytes, stages.BootstrapInflight}
	for i, value := range stageValues {
		slot.stages[i].Store(value)
	}
	budgetValues := [...]uint64{snapshot.Budget.ThrottledCalls, snapshot.Budget.ThrottledBytes,
		snapshot.Budget.PeakActive, snapshot.Budget.MaxActive}
	for i, value := range budgetValues {
		slot.budget[i].Store(value)
	}
	slot.seq.Add(1)
	return nil
}

// RunRefresh refreshes the immutable directory with a fixed worker set. Slow
// nodes consume only their worker and the configured shard-control deadline;
// no goroutine is created per sample or interval.
func (metrics *DistributedMetrics) RunRefresh(ctx context.Context, interval time.Duration, concurrency int) error {
	if metrics == nil || ctx == nil || interval <= 0 || concurrency <= 0 || concurrency > metrics.Len() {
		return ErrDistributedMetrics
	}
	type job struct {
		index int
		done  *sync.WaitGroup
	}
	jobs := make(chan job, concurrency)
	var workers sync.WaitGroup
	workers.Add(concurrency)
	for range concurrency {
		go func() {
			defer workers.Done()
			for work := range jobs {
				_ = metrics.RefreshOne(ctx, work.index)
				work.done.Done()
			}
		}()
	}
	defer func() { close(jobs); workers.Wait() }()
	refresh := func() bool {
		count := metrics.Len()
		var done sync.WaitGroup
		done.Add(count)
		for index := 0; index < count; index++ {
			select {
			case jobs <- job{index: index, done: &done}:
			case <-ctx.Done():
				// Balance work that was never submitted before joining submitted
				// jobs; workers observe the same cancellation through RefreshOne.
				for unsent := index; unsent < count; unsent++ {
					done.Done()
				}
				done.Wait()
				return false
			}
		}
		done.Wait()
		return true
	}
	if !refresh() {
		return context.Cause(ctx)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if !refresh() {
				return context.Cause(ctx)
			}
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

// SnapshotInto copies the current cache into caller-owned memory and computes
// a saturating aggregate. It allocates nothing and performs bounded work.
func (metrics *DistributedMetrics) SnapshotInto(dst []DistributedMetricsSample) ([]DistributedMetricsSample, DistributedMetricsAggregate, error) {
	if metrics == nil {
		return dst[:0], DistributedMetricsAggregate{}, ErrDistributedMetrics
	}
	count := metrics.Len()
	if cap(dst) < count {
		return dst[:0], DistributedMetricsAggregate{}, ErrDistributedMetrics
	}
	dst = dst[:count]
	aggregate := DistributedMetricsAggregate{Samples: uint64(len(dst))}
	for index := 0; index < count; index++ {
		sample, values, stageValues, budgetValues, err := metrics.snapshotAt(index)
		if err != nil {
			return dst[:index], aggregate, ErrDistributedMetrics
		}
		dst[index] = sample
		aggregate.Reads, aggregate.Overflow = saturatingAdd(aggregate.Reads, sample.Reads, aggregate.Overflow)
		aggregate.Faults, aggregate.Overflow = saturatingAdd(aggregate.Faults, sample.Faults, aggregate.Overflow)
		if sample.NodeAggregate {
			mergeDistributedBudget(&aggregate.Budget, budgetValues, &aggregate.Overflow)
			mergeDistributedStages(&aggregate.Stages, stageValues, &aggregate.Overflow)
			continue
		}
		mergeDistributedCut(&aggregate.Cut, values, &aggregate.Overflow)
	}
	return dst, aggregate, nil
}

// SnapshotAt exposes one stable cached sample without allocation.
func (metrics *DistributedMetrics) SnapshotAt(index int) (DistributedMetricsSample, error) {
	sample, _, _, _, err := metrics.snapshotAt(index)
	return sample, err
}

// Aggregate returns the saturating cluster cut without allocating sample
// storage. It intentionally reuses SnapshotInto's exact aggregation contract.
func (metrics *DistributedMetrics) Aggregate() (DistributedMetricsAggregate, error) {
	if metrics == nil {
		return DistributedMetricsAggregate{}, ErrDistributedMetrics
	}
	count := metrics.Len()
	aggregate := DistributedMetricsAggregate{Samples: uint64(count)}
	for index := 0; index < count; index++ {
		sample, values, stageValues, budgetValues, err := metrics.snapshotAt(index)
		if err != nil {
			return DistributedMetricsAggregate{}, err
		}
		aggregate.Reads, aggregate.Overflow = saturatingAdd(aggregate.Reads, sample.Reads, aggregate.Overflow)
		aggregate.Faults, aggregate.Overflow = saturatingAdd(aggregate.Faults, sample.Faults, aggregate.Overflow)
		if sample.NodeAggregate {
			mergeDistributedBudget(&aggregate.Budget, budgetValues, &aggregate.Overflow)
			mergeDistributedStages(&aggregate.Stages, stageValues, &aggregate.Overflow)
			continue
		}
		mergeDistributedCut(&aggregate.Cut, values, &aggregate.Overflow)
	}
	return aggregate, nil
}

func (metrics *DistributedMetrics) snapshotAt(index int) (DistributedMetricsSample, [9]uint64, [27]uint64, [4]uint64, error) {
	if metrics == nil {
		return DistributedMetricsSample{}, [9]uint64{}, [27]uint64{}, [4]uint64{}, ErrDistributedMetrics
	}
	view := metrics.view.Load()
	if view == nil || index < 0 || index >= len(view.active) {
		return DistributedMetricsSample{}, [9]uint64{}, [27]uint64{}, [4]uint64{}, ErrDistributedMetrics
	}
	slot := view.slots[view.active[index]]
	group, member, node, nodeAggregate := slot.group, slot.member, slot.node, slot.nodeAggregate
	nodeIncarnation := slot.nodeIncarnation
	var values [9]uint64
	var stages [27]uint64
	var budget [4]uint64
	for range 4 {
		before := slot.seq.Load()
		if before&1 != 0 {
			continue
		}
		for field := range values {
			values[field] = slot.values[field].Load()
		}
		for field := range stages {
			stages[field] = slot.stages[field].Load()
		}
		for field := range budget {
			budget[field] = slot.budget[field].Load()
		}
		if slot.seq.Load() != before {
			continue
		}
		if !nodeAggregate {
			nodeIncarnation = 0
		}
		return DistributedMetricsSample{Group: group, Member: member, Node: node, NodeIncarnation: nodeIncarnation,
			NodeAggregate: nodeAggregate, Reads: slot.reads.Load(), Faults: slot.faults.Load(),
			Cut:    raftservice.ProgressMetricsSnapshot{ProposalCommands: values[0], ProposalBytes: values[1], AppliedEntries: values[2], ReadyPersisted: values[3], SnapshotsFinished: values[4], ReadCompletions: values[5], Faults: values[6], CommitAdvancements: values[7], CommittedEntries: values[8]},
			Stages: servicemetrics.StageMetricsSnapshot{CheckpointApplied: stages[0], Checkpoints: stages[1], PhysicalCheckpoints: stages[2], CheckpointBarrierSyncs: stages[3], WALLiveBytes: stages[4], WALEntries: stages[5], WALSyncs: stages[6], BackupRequests: stages[7], BackupFaults: stages[8], BackupLogicalBytes: stages[9], BackupScanBytes: stages[10], SnapshotTransferChunks: stages[11], SnapshotTransferBytes: stages[12], SnapshotResidentBytes: stages[13], ReplicaActionRequests: stages[14], ReplicaActionCompletions: stages[15], ReplicaActionFaults: stages[16], SplitControlRequests: stages[17], SplitControlCompletions: stages[18], SplitControlFaults: stages[19], BootstrapRequests: stages[20], BootstrapChunks: stages[21], BootstrapBytes: stages[22], BootstrapCompletions: stages[23], BootstrapFaults: stages[24], BootstrapResidentBytes: stages[25], BootstrapInflight: stages[26]},
			Budget: servicemetrics.MigrationBudgetSnapshot{ThrottledCalls: budget[0], ThrottledBytes: budget[1], PeakActive: budget[2], MaxActive: budget[3]},
		}, values, stages, budget, nil
	}
	return DistributedMetricsSample{}, values, stages, budget, ErrDistributedMetrics
}

func mergeDistributedCut(dst *raftservice.ProgressMetricsSnapshot, values [9]uint64, overflow *bool) {
	ov := *overflow
	dst.ProposalCommands, ov = saturatingAdd(dst.ProposalCommands, values[0], ov)
	dst.ProposalBytes, ov = saturatingAdd(dst.ProposalBytes, values[1], ov)
	dst.AppliedEntries, ov = saturatingAdd(dst.AppliedEntries, values[2], ov)
	dst.ReadyPersisted, ov = saturatingAdd(dst.ReadyPersisted, values[3], ov)
	dst.SnapshotsFinished, ov = saturatingAdd(dst.SnapshotsFinished, values[4], ov)
	dst.ReadCompletions, ov = saturatingAdd(dst.ReadCompletions, values[5], ov)
	dst.Faults, ov = saturatingAdd(dst.Faults, values[6], ov)
	dst.CommitAdvancements, ov = saturatingAdd(dst.CommitAdvancements, values[7], ov)
	dst.CommittedEntries, ov = saturatingAdd(dst.CommittedEntries, values[8], ov)
	*overflow = ov
}

func mergeDistributedStages(dst *servicemetrics.StageMetricsSnapshot, v [27]uint64, overflow *bool) {
	ov := *overflow
	dst.CheckpointApplied, ov = saturatingAdd(dst.CheckpointApplied, v[0], ov)
	dst.Checkpoints, ov = saturatingAdd(dst.Checkpoints, v[1], ov)
	dst.PhysicalCheckpoints, ov = saturatingAdd(dst.PhysicalCheckpoints, v[2], ov)
	dst.CheckpointBarrierSyncs, ov = saturatingAdd(dst.CheckpointBarrierSyncs, v[3], ov)
	dst.WALLiveBytes, ov = saturatingAdd(dst.WALLiveBytes, v[4], ov)
	dst.WALEntries, ov = saturatingAdd(dst.WALEntries, v[5], ov)
	dst.WALSyncs, ov = saturatingAdd(dst.WALSyncs, v[6], ov)
	dst.BackupRequests, ov = saturatingAdd(dst.BackupRequests, v[7], ov)
	dst.BackupFaults, ov = saturatingAdd(dst.BackupFaults, v[8], ov)
	dst.BackupLogicalBytes, ov = saturatingAdd(dst.BackupLogicalBytes, v[9], ov)
	dst.BackupScanBytes, ov = saturatingAdd(dst.BackupScanBytes, v[10], ov)
	dst.SnapshotTransferChunks, ov = saturatingAdd(dst.SnapshotTransferChunks, v[11], ov)
	dst.SnapshotTransferBytes, ov = saturatingAdd(dst.SnapshotTransferBytes, v[12], ov)
	dst.SnapshotResidentBytes, ov = saturatingAdd(dst.SnapshotResidentBytes, v[13], ov)
	dst.ReplicaActionRequests, ov = saturatingAdd(dst.ReplicaActionRequests, v[14], ov)
	dst.ReplicaActionCompletions, ov = saturatingAdd(dst.ReplicaActionCompletions, v[15], ov)
	dst.ReplicaActionFaults, ov = saturatingAdd(dst.ReplicaActionFaults, v[16], ov)
	dst.SplitControlRequests, ov = saturatingAdd(dst.SplitControlRequests, v[17], ov)
	dst.SplitControlCompletions, ov = saturatingAdd(dst.SplitControlCompletions, v[18], ov)
	dst.SplitControlFaults, ov = saturatingAdd(dst.SplitControlFaults, v[19], ov)
	dst.BootstrapRequests, ov = saturatingAdd(dst.BootstrapRequests, v[20], ov)
	dst.BootstrapChunks, ov = saturatingAdd(dst.BootstrapChunks, v[21], ov)
	dst.BootstrapBytes, ov = saturatingAdd(dst.BootstrapBytes, v[22], ov)
	dst.BootstrapCompletions, ov = saturatingAdd(dst.BootstrapCompletions, v[23], ov)
	dst.BootstrapFaults, ov = saturatingAdd(dst.BootstrapFaults, v[24], ov)
	dst.BootstrapResidentBytes, ov = saturatingAdd(dst.BootstrapResidentBytes, v[25], ov)
	dst.BootstrapInflight, ov = saturatingAdd(dst.BootstrapInflight, v[26], ov)
	*overflow = ov
}

func mergeDistributedBudget(dst *servicemetrics.MigrationBudgetSnapshot, values [4]uint64, overflow *bool) {
	if dst == nil || overflow == nil {
		return
	}
	// The throttle counters are process-lifetime counters, so sum one
	// authenticated node aggregate per physical node. PeakActive is a
	// historical per-node maximum and MaxActive is its configured capacity;
	// taking their maxima keeps those meanings intact instead of pretending
	// that samples from different nodes occurred at one instant.
	dst.ThrottledCalls, *overflow = saturatingAdd(dst.ThrottledCalls, values[0], *overflow)
	dst.ThrottledBytes, *overflow = saturatingAdd(dst.ThrottledBytes, values[1], *overflow)
	if values[2] > dst.PeakActive {
		dst.PeakActive = values[2]
	}
	if values[3] > dst.MaxActive {
		dst.MaxActive = values[3]
	}
}

func saturatingAdd(left, right uint64, overflow bool) (uint64, bool) {
	if right > math.MaxUint64-left {
		return math.MaxUint64, true
	}
	return left + right, overflow
}
