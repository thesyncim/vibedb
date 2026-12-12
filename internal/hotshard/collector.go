package hotshard

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/topologyscheduler"
)

// CapacityProvider supplies like-unit capacity and migration evidence for one
// detached recorder window. It is advisory; catalog and source identity are
// rechecked again by Controller before any admission.
type CapacityProvider interface {
	PressureCapacity(autosplit.Pulse) (autosplit.CapacitySet, autosplit.CapacityVector, uint64, bool)
}

type PressurePublisher interface {
	ReadPressureRecord(context.Context) (gateway.ReplicatedPressureRecord, error)
	PublishPressureRecord(context.Context, uint64, gateway.ReplicatedPressureRecord) error
	RetryPending(context.Context) error
}

type collectorEntry struct {
	group    raftmember.GroupKey
	source   autosplit.SourceIdentity
	leader   distribution.EndpointID
	recorder *autosplit.Recorder
}

// Collector is the bounded gateway intake for routed read/write pressure. One
// striped recorder is retained per physical RF3 allocation in the catalog cut;
// neither requests nor tenants can increase its cardinality.
type Collector struct {
	mu            sync.Mutex
	provider      CapacityProvider
	policy        autosplit.Policy
	entries       []collectorEntry
	bySource      map[autosplit.SourceIdentity]int
	endpointNodes map[distribution.EndpointID]rafttransport.NodeID

	catalogGeneration uint64
	sequence          uint64
	pending           *gateway.ReplicatedPressureRecord
	poisoned          bool

	// Reusable per-publish scratch buffers eliminate O(N) Sketch and node-index
	// heap churn on every rotation at 500-range scale.
	scratchSketch   autosplit.Sketch
	nodeByEndpoint  map[distribution.EndpointID]int
	nodeByIdentity  map[rafttransport.NodeID]int
}

func NewCollector(
	catalog *gateway.Snapshot, firstSequence uint64, lanes int,
	provider CapacityProvider, policy autosplit.Policy,
) (*Collector, error) {
	if catalog == nil || firstSequence == 0 || provider == nil ||
		lanes < 0 || lanes > autosplit.MaxRecorderLanes {
		return nil, ErrInvalidPressureCut
	}
	descriptors := catalog.ReplicatedShardDescriptors()
	if len(descriptors) == 0 || len(descriptors) > MaxReports {
		return nil, ErrInvalidPressureCut
	}
	collector := &Collector{provider: provider, policy: policy, sequence: firstSequence,
		catalogGeneration: catalog.Generation(),
		entries:           make([]collectorEntry, 0, len(descriptors)),
		bySource:          make(map[autosplit.SourceIdentity]int, len(descriptors)),
		endpointNodes:     make(map[distribution.EndpointID]rafttransport.NodeID, len(descriptors)*gateway.ServingReplicaCount)}
	bucketBitsByDist := make(map[distribution.DistributionName]uint8, catalog.DistributionCount())
	for ordinal := 0; ordinal < catalog.DistributionCount(); ordinal++ {
		if spec, found := catalog.DistributionAt(ordinal); found {
			bucketBitsByDist[spec.Name] = spec.EffectiveBucketBits()
		}
	}
	type shardAllocKey struct {
		shard      distribution.ShardID
		allocation distribution.ShardAllocationGeneration
	}
	manifestIndex := make(map[distribution.DistributionName]map[shardAllocKey]int, len(bucketBitsByDist))
	for _, descriptor := range descriptors {
		for _, replica := range descriptor.Replicas {
			if !collector.bindReplicaEndpoints(replica) {
				return nil, ErrInvalidPressureCut
			}
		}
		manifest, ok := catalog.Manifest(descriptor.Distribution)
		if !ok || descriptor.Group == (raftmember.GroupKey{}) {
			return nil, ErrInvalidPressureCut
		}
		byShard, cached := manifestIndex[descriptor.Distribution]
		if !cached {
			byShard = make(map[shardAllocKey]int, manifest.ShardCount())
			for ordinal := 0; ordinal < manifest.ShardCount(); ordinal++ {
				if metadata, found := manifest.ShardMetadataAt(ordinal); found {
					byShard[shardAllocKey{shard: metadata.ID, allocation: metadata.AllocationGeneration}] = ordinal
				}
			}
			manifestIndex[descriptor.Distribution] = byShard
		}
		ordinal, found := byShard[shardAllocKey{shard: descriptor.Shard, allocation: descriptor.AllocationGeneration}]
		bucketBits := bucketBitsByDist[descriptor.Distribution]
		if !found || bucketBits == 0 {
			return nil, ErrInvalidPressureCut
		}
		metadata, metaOK := manifest.ShardMetadataAt(ordinal)
		leader, leaderOK := manifest.ShardLeaderAt(ordinal, 0)
		if !metaOK || !leaderOK {
			return nil, ErrInvalidPressureCut
		}
		source := autosplit.SourceIdentity{
			Distribution: descriptor.Distribution, Shard: descriptor.Shard,
			AllocationGeneration: descriptor.AllocationGeneration, Range: metadata.Range,
			BucketBits: bucketBits, RoutingVersion: manifest.Version(), OwnershipEpoch: metadata.Epoch,
		}
		recorder, err := autosplit.NewRecorder(source, firstSequence, lanes)
		if err != nil {
			return nil, errors.Join(err, ErrInvalidPressureCut)
		}
		collector.entries = append(collector.entries, collectorEntry{
			group: descriptor.Group, source: source, leader: leader, recorder: recorder,
		})
	}
	slices.SortFunc(collector.entries, func(left, right collectorEntry) int {
		return compareGroup(left.group, right.group)
	})
	for index := range collector.entries {
		entry := &collector.entries[index]
		if index != 0 && compareGroup(collector.entries[index-1].group, entry.group) >= 0 {
			return nil, ErrInvalidPressureCut
		}
		if _, duplicate := collector.bySource[entry.source]; duplicate {
			return nil, ErrInvalidPressureCut
		}
		collector.bySource[entry.source] = index
	}
	return collector, nil
}

// bindReplicaEndpoints maps a replica's data and native endpoints to its
// physical node. The replicated catalog accepts either one as the replica's
// manifest endpoint, so a shard leader may be named by either; resolving only
// one would leave such a leader without a capacity node.
func (collector *Collector) bindReplicaEndpoints(replica gateway.ReplicatedReplicaDescriptor) bool {
	for _, endpoint := range [...]distribution.EndpointID{replica.Endpoint, replica.NativeEndpoint} {
		if endpoint == "" {
			continue
		}
		if prior, found := collector.endpointNodes[endpoint]; found && prior != replica.Node {
			return false
		}
		collector.endpointNodes[endpoint] = replica.Node
	}
	return true
}

// ObservePressure implements gateway.PressureObserver. Exact single-bucket
// scopes retain locality; wider or absent scopes contribute exact total demand
// plus conservative fanout without inventing key placement.
func (collector *Collector) ObservePressure(observation gateway.PressureObservation) {
	if collector == nil {
		return
	}
	index, found := collector.bySource[observation.Source]
	if !found {
		return
	}
	load := autosplit.LoadVector{autosplit.ResourceRequests: 1}
	if observation.Write {
		load[autosplit.ResourceWriteCPU] = 1
	} else {
		load[autosplit.ResourceReadCPU] = 1
	}
	recorder := collector.entries[index].recorder
	if observation.HasPoint {
		// Locality comes from the same native mapper and pinned catalog that
		// selected the RF3 owner, never from SQL text or a guessed primary key.
		bucket, valid := distribution.VirtualBucketForPoint(observation.Point, observation.Source.BucketBits)
		if valid && len(observation.AccessScopes) == 0 {
			interval, ok := distribution.VirtualBucketRange(bucket, observation.Source.BucketBits)
			if ok && recorder.ObserveBucket(interval.Start, load, 1, 1) {
				return
			}
		}
		recorder.ObserveUnknown(load, 1)
		return
	}
	if len(observation.AccessScopes) == 1 &&
		observation.AccessScopes[0].End == observation.AccessScopes[0].Start+1 {
		bucket, ok := distribution.VirtualBucketRange(
			distribution.VirtualBucket(observation.AccessScopes[0].Start), observation.Source.BucketBits,
		)
		if ok && recorder.ObserveBucket(bucket.Start, load, 1, 1) {
			return
		}
	}
	if !distributedtxn.ValidateIntentScopes(observation.AccessScopes, observation.Source.BucketBits) {
		recorder.ObserveUnknown(load, 1)
		return
	}
	recorder.ObserveUniform(load)
	for _, scope := range observation.AccessScopes {
		startRange, startOK := distribution.VirtualBucketRange(
			distribution.VirtualBucket(scope.Start), observation.Source.BucketBits,
		)
		if !startOK {
			continue
		}
		var end distribution.KeyspaceEnd
		if scope.End == distribution.VirtualBucketCount(observation.Source.BucketBits) {
			end.Max = true
		} else if endRange, ok := distribution.VirtualBucketRange(
			distribution.VirtualBucket(scope.End), observation.Source.BucketBits,
		); ok {
			end.Point = endRange.Start
		} else {
			continue
		}
		recorder.ObserveSpan(startRange.Start, end, 1)
	}
}

// Publish rotates every recorder into one canonical view and CAS-publishes it
// in catalog RF3. An outcome-unknown publish is settled through the native
// session and exact record read; the detached payload is retained until then.
func (collector *Collector) Publish(
	ctx context.Context, publisher PressurePublisher,
	nodes []topologyscheduler.NodeCapacity,
) (gateway.ReplicatedPressureRecord, error) {
	if collector == nil || ctx == nil || publisher == nil ||
		len(nodes) == 0 || len(nodes) > topologyscheduler.MaxPlacementNodes ||
		capacityNodesGeneration(nodes) != collector.catalogGeneration {
		return gateway.ReplicatedPressureRecord{}, ErrInvalidPressureCut
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.poisoned {
		return gateway.ReplicatedPressureRecord{}, ErrInvalidPressureCut
	}
	if collector.pending == nil {
		view, err := collector.rotate(nodes)
		if err != nil {
			collector.poisoned = true
			return gateway.ReplicatedPressureRecord{}, err
		}
		raw, err := AppendView(nil, view)
		if err != nil {
			return gateway.ReplicatedPressureRecord{}, err
		}
		record := gateway.ReplicatedPressureRecord{CatalogGeneration: view.CatalogGeneration,
			AuthorityRevision: view.AuthorityRevision, PayloadDigest: sha256.Sum256(raw), Payload: raw}
		collector.pending = &record
	}
	record := *collector.pending
	expected := record.AuthorityRevision - 1
	err := publisher.PublishPressureRecord(ctx, expected, record)
	if errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		if retryErr := publisher.RetryPending(ctx); retryErr != nil {
			return record, retryErr
		}
		settled, readErr := publisher.ReadPressureRecord(ctx)
		if readErr != nil || !equalPressureRecord(settled, record) {
			return record, errors.Join(readErr, ErrInvalidPressureCut)
		}
		err = nil
	}
	if err == nil {
		collector.pending = nil
	}
	return record, err
}

func (collector *Collector) rotate(nodes []topologyscheduler.NodeCapacity) (View, error) {
	if collector.sequence == ^uint64(0) {
		return View{}, ErrInvalidPressureCut
	}
	view := View{CatalogGeneration: collector.catalogGeneration,
		AuthorityRevision: collector.sequence,
		Reports:           make([]Report, len(collector.entries)),
		Nodes:             slices.Clone(nodes)}
	collector.indexRotateNodes(view.Nodes)
	for index := range collector.entries {
		entry := &collector.entries[index]
		window, err := entry.recorder.RotateInto(collector.sequence+1, &collector.scratchSketch)
		if err != nil {
			return View{}, errors.Join(err, ErrInvalidPressureCut)
		}
		pulse := window.Pulse()
		capacities, demand, migration, ok := collector.provider.PressureCapacity(pulse)
		if !ok || capacities.Source != entry.source ||
			capacities.WindowSequence != collector.sequence {
			return View{}, ErrInvalidPressureCut
		}
		view.Reports[index] = Report{Group: entry.group,
			Recommendation: autosplit.Recommend(window, capacities, collector.policy),
			Demand:         demand, MigrationBytes: migration}
		if !collector.addIndexedNodeDemand(view.Nodes, entry.leader, demand) {
			return View{}, fmt.Errorf("%w: leader endpoint %q of %s/%s resolves to no single capacity node",
				ErrInvalidPressureCut, entry.leader, entry.source.Distribution, entry.source.Shard)
		}
	}
	collector.sequence++
	return view, nil
}

const ambiguousNodeIndex = -1

func (collector *Collector) indexRotateNodes(nodes []topologyscheduler.NodeCapacity) {
	if collector.nodeByEndpoint == nil {
		collector.nodeByEndpoint = make(map[distribution.EndpointID]int, len(nodes))
	} else {
		clear(collector.nodeByEndpoint)
	}
	if collector.nodeByIdentity == nil {
		collector.nodeByIdentity = make(map[rafttransport.NodeID]int, len(nodes))
	} else {
		clear(collector.nodeByIdentity)
	}
	for index := range nodes {
		endpoint := nodes[index].Endpoint
		if _, exists := collector.nodeByEndpoint[endpoint]; !exists {
			collector.nodeByEndpoint[endpoint] = index
		}
		if identity, found := collector.endpointNodes[endpoint]; found && identity != (rafttransport.NodeID{}) {
			if _, exists := collector.nodeByIdentity[identity]; exists {
				collector.nodeByIdentity[identity] = ambiguousNodeIndex
			} else {
				collector.nodeByIdentity[identity] = index
			}
		}
	}
}

func (collector *Collector) addIndexedNodeDemand(
	nodes []topologyscheduler.NodeCapacity,
	endpoint distribution.EndpointID,
	demand autosplit.CapacityVector,
) bool {
	if idx, found := collector.nodeByEndpoint[endpoint]; found {
		addDemandAt(&nodes[idx], demand)
		return true
	}
	identity, found := collector.endpointNodes[endpoint]
	if !found || identity == (rafttransport.NodeID{}) {
		return false
	}
	idx, ok := collector.nodeByIdentity[identity]
	if !ok || idx == ambiguousNodeIndex {
		return false
	}
	addDemandAt(&nodes[idx], demand)
	return true
}

func addDemandAt(node *topologyscheduler.NodeCapacity, demand autosplit.CapacityVector) {
	for resource := range autosplit.ResourceCount {
		if demand[resource] > ^uint64(0)-node.Used[resource] {
			node.Used[resource] = ^uint64(0)
		} else {
			node.Used[resource] += demand[resource]
		}
	}
}

// Multiple Raft groups may name different endpoint aliases on the same
// enrolled node. Charge its single provisioned capacity entry, never invent
// another node or duplicate capacity merely because a new table was created.
func (collector *Collector) addNodeDemand(nodes []topologyscheduler.NodeCapacity, endpoint distribution.EndpointID,
	demand autosplit.CapacityVector,
) bool {
	if addNodeDemand(nodes, endpoint, demand) {
		return true
	}
	identity, found := collector.endpointNodes[endpoint]
	if !found || identity == (rafttransport.NodeID{}) {
		return false
	}
	var canonical distribution.EndpointID
	for _, node := range nodes {
		if collector.endpointNodes[node.Endpoint] != identity {
			continue
		}
		if canonical != "" {
			return false // Ambiguous provisioning must not multiply capacity.
		}
		canonical = node.Endpoint
	}
	return canonical != "" && addNodeDemand(nodes, canonical, demand)
}

func addNodeDemand(
	nodes []topologyscheduler.NodeCapacity,
	endpoint distribution.EndpointID,
	demand autosplit.CapacityVector,
) bool {
	for index := range nodes {
		if nodes[index].Endpoint != endpoint {
			continue
		}
		for resource := range autosplit.ResourceCount {
			if demand[resource] > ^uint64(0)-nodes[index].Used[resource] {
				nodes[index].Used[resource] = ^uint64(0)
			} else {
				nodes[index].Used[resource] += demand[resource]
			}
		}
		return true
	}
	return false
}

// Node evidence and sources are both fenced to one catalog generation. Every
// node report must carry the same generation; no wall-clock freshness exists.
func capacityNodesGeneration(nodes []topologyscheduler.NodeCapacity) uint64 {
	if len(nodes) == 0 || nodes[0].CatalogGeneration == 0 {
		return 0
	}
	generation := nodes[0].CatalogGeneration
	for index := 1; index < len(nodes); index++ {
		if nodes[index].CatalogGeneration != generation {
			return 0
		}
	}
	return generation
}

func equalPressureRecord(left, right gateway.ReplicatedPressureRecord) bool {
	return left.CatalogGeneration == right.CatalogGeneration &&
		left.AuthorityRevision == right.AuthorityRevision &&
		left.PayloadDigest == right.PayloadDigest && bytes.Equal(left.Payload, right.Payload)
}
