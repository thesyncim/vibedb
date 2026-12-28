package hotshard

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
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

type sourceIndexSlot struct {
	entry int32 // -1 means empty
}

type endpointNodeEntry struct {
	endpoint distribution.EndpointID
	node     rafttransport.NodeID
}

type endpointIdxEntry struct {
	endpoint distribution.EndpointID
	index    int
}

type nodeIdxEntry struct {
	node  rafttransport.NodeID
	index int
}

func hashSourceIdentity(s autosplit.SourceIdentity) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(s.Distribution); i++ {
		h ^= uint64(s.Distribution[i])
		h *= prime64
	}
	h ^= 0xff
	h *= prime64
	for i := 0; i < len(s.Shard); i++ {
		h ^= uint64(s.Shard[i])
		h *= prime64
	}
	var buf [32]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(s.AllocationGeneration))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(s.RoutingVersion))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(s.OwnershipEpoch))
	buf[24] = s.BucketBits
	for i := 0; i < 25; i++ {
		h ^= uint64(buf[i])
		h *= prime64
	}
	for _, b := range s.Range.Start {
		h ^= uint64(b)
		h *= prime64
	}
	h ^= 0xfe
	h *= prime64
	for _, b := range s.Range.End.Point {
		h ^= uint64(b)
		h *= prime64
	}
	if s.Range.End.Max {
		h ^= 1
		h *= prime64
	}
	return h ^ (h >> 33)
}

func compareEndpointID(a, b distribution.EndpointID) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func compareNodeID(a, b rafttransport.NodeID) int {
	return bytes.Compare(a[:], b[:])
}

func lookupEndpointNode(entries []endpointNodeEntry, endpoint distribution.EndpointID) (rafttransport.NodeID, bool) {
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if entries[mid].endpoint < endpoint {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(entries) && entries[lo].endpoint == endpoint {
		return entries[lo].node, true
	}
	return rafttransport.NodeID{}, false
}

func lookupEndpointIdx(entries []endpointIdxEntry, endpoint distribution.EndpointID) (int, bool) {
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if entries[mid].endpoint < endpoint {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(entries) && entries[lo].endpoint == endpoint {
		return entries[lo].index, true
	}
	return 0, false
}

func lookupNodeIdx(entries []nodeIdxEntry, node rafttransport.NodeID) (int, bool) {
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(entries[mid].node[:], node[:]) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(entries) && entries[lo].node == node {
		return entries[lo].index, true
	}
	return 0, false
}

func equalSourceIdentity(a, b autosplit.SourceIdentity) bool {
	return a == b
}

func (collector *Collector) rebuildSourceIndex() bool {
	tableCap := 16
	for tableCap < len(collector.entries)*2 {
		tableCap <<= 1
	}
	collector.sourceTable = make([]sourceIndexSlot, tableCap)
	for i := range collector.sourceTable {
		collector.sourceTable[i].entry = -1
	}
	mask := uint64(tableCap - 1)
	for index := range collector.entries {
		entry := &collector.entries[index]
		slot := hashSourceIdentity(entry.source) & mask
		for {
			existing := collector.sourceTable[slot].entry
			if existing < 0 {
				collector.sourceTable[slot].entry = int32(index)
				break
			}
			if equalSourceIdentity(collector.entries[existing].source, entry.source) {
				return false
			}
			slot = (slot + 1) & mask
		}
	}
	return true
}

func (collector *Collector) lookupSource(source autosplit.SourceIdentity) (int, bool) {
	if len(collector.sourceTable) == 0 {
		return 0, false
	}
	mask := uint64(len(collector.sourceTable) - 1)
	slot := hashSourceIdentity(source) & mask
	for {
		idx := collector.sourceTable[slot].entry
		if idx < 0 {
			return 0, false
		}
		if equalSourceIdentity(collector.entries[idx].source, source) {
			return int(idx), true
		}
		slot = (slot + 1) & mask
	}
}

// Collector is the bounded gateway intake for routed read/write pressure. One
// striped recorder is retained per physical RF3 allocation in the catalog cut;
// neither requests nor tenants can increase its cardinality.
type Collector struct {
	mu            sync.Mutex
	provider      CapacityProvider
	policy        autosplit.Policy
	entries       []collectorEntry
	sourceTable   []sourceIndexSlot
	endpointNodes []endpointNodeEntry

	catalogGeneration uint64
	sequence          uint64
	pending           *gateway.ReplicatedPressureRecord
	poisoned          bool

	// Reusable per-publish scratch buffers eliminate O(N) Sketch and node-index
	// heap churn on every rotation at 500-range scale.
	scratchSketch  autosplit.Sketch
	nodeByEndpoint []endpointIdxEntry
	nodeByIdentity []nodeIdxEntry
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
		endpointNodes:     make([]endpointNodeEntry, 0, len(descriptors)*gateway.ServingReplicaCount)}
	type distBucketBits struct {
		name distribution.DistributionName
		bits uint8
	}
	bucketBitsByDist := make([]distBucketBits, 0, catalog.DistributionCount())
	for ordinal := 0; ordinal < catalog.DistributionCount(); ordinal++ {
		if spec, found := catalog.DistributionAt(ordinal); found {
			bucketBitsByDist = append(bucketBitsByDist, distBucketBits{name: spec.Name, bits: spec.EffectiveBucketBits()})
		}
	}
	type shardAllocEntry struct {
		shard      distribution.ShardID
		allocation distribution.ShardAllocationGeneration
		ordinal    int
	}
	type manifestCacheEntry struct {
		name   distribution.DistributionName
		shards []shardAllocEntry
	}
	manifestIndex := make([]manifestCacheEntry, 0, len(bucketBitsByDist))
	findBucketBits := func(name distribution.DistributionName) uint8 {
		for i := range bucketBitsByDist {
			if bucketBitsByDist[i].name == name {
				return bucketBitsByDist[i].bits
			}
		}
		return 0
	}
	findManifestOrdinal := func(name distribution.DistributionName, manifest *distribution.Manifest, shard distribution.ShardID, alloc distribution.ShardAllocationGeneration) (int, bool) {
		var cached *manifestCacheEntry
		for i := range manifestIndex {
			if manifestIndex[i].name == name {
				cached = &manifestIndex[i]
				break
			}
		}
		if cached == nil {
			shards := make([]shardAllocEntry, 0, manifest.ShardCount())
			for ordinal := 0; ordinal < manifest.ShardCount(); ordinal++ {
				if metadata, found := manifest.ShardMetadataAt(ordinal); found {
					shards = append(shards, shardAllocEntry{shard: metadata.ID, allocation: metadata.AllocationGeneration, ordinal: ordinal})
				}
			}
			slices.SortFunc(shards, func(a, b shardAllocEntry) int {
				if a.shard < b.shard {
					return -1
				}
				if a.shard > b.shard {
					return 1
				}
				if a.allocation < b.allocation {
					return -1
				}
				if a.allocation > b.allocation {
					return 1
				}
				return 0
			})
			manifestIndex = append(manifestIndex, manifestCacheEntry{name: name, shards: shards})
			cached = &manifestIndex[len(manifestIndex)-1]
		}
		shards := cached.shards
		lo, hi := 0, len(shards)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if shards[mid].shard < shard || (shards[mid].shard == shard && shards[mid].allocation < alloc) {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < len(shards) && shards[lo].shard == shard && shards[lo].allocation == alloc {
			return shards[lo].ordinal, true
		}
		return 0, false
	}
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
		ordinal, found := findManifestOrdinal(descriptor.Distribution, manifest, descriptor.Shard, descriptor.AllocationGeneration)
		bucketBits := findBucketBits(descriptor.Distribution)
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
		if index != 0 && compareGroup(collector.entries[index-1].group, collector.entries[index].group) >= 0 {
			return nil, ErrInvalidPressureCut
		}
	}
	if !collector.rebuildSourceIndex() {
		return nil, ErrInvalidPressureCut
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
		lo, hi := 0, len(collector.endpointNodes)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if collector.endpointNodes[mid].endpoint < endpoint {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < len(collector.endpointNodes) && collector.endpointNodes[lo].endpoint == endpoint {
			if collector.endpointNodes[lo].node != replica.Node {
				return false
			}
			continue
		}
		collector.endpointNodes = append(collector.endpointNodes, endpointNodeEntry{})
		copy(collector.endpointNodes[lo+1:], collector.endpointNodes[lo:])
		collector.endpointNodes[lo] = endpointNodeEntry{endpoint: endpoint, node: replica.Node}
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
	index, found := collector.lookupSource(observation.Source)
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
	if cap(collector.nodeByEndpoint) < len(nodes) {
		collector.nodeByEndpoint = make([]endpointIdxEntry, 0, len(nodes))
	} else {
		collector.nodeByEndpoint = collector.nodeByEndpoint[:0]
	}
	if cap(collector.nodeByIdentity) < len(nodes) {
		collector.nodeByIdentity = make([]nodeIdxEntry, 0, len(nodes))
	} else {
		collector.nodeByIdentity = collector.nodeByIdentity[:0]
	}
	for index := range nodes {
		endpoint := nodes[index].Endpoint
		collector.nodeByEndpoint = append(collector.nodeByEndpoint, endpointIdxEntry{endpoint: endpoint, index: index})
		if identity, found := lookupEndpointNode(collector.endpointNodes, endpoint); found && identity != (rafttransport.NodeID{}) {
			collector.nodeByIdentity = append(collector.nodeByIdentity, nodeIdxEntry{node: identity, index: index})
		}
	}
	slices.SortFunc(collector.nodeByEndpoint, func(a, b endpointIdxEntry) int {
		return compareEndpointID(a.endpoint, b.endpoint)
	})
	epOut := collector.nodeByEndpoint[:0]
	for i := range collector.nodeByEndpoint {
		if len(epOut) > 0 && epOut[len(epOut)-1].endpoint == collector.nodeByEndpoint[i].endpoint {
			continue
		}
		epOut = append(epOut, collector.nodeByEndpoint[i])
	}
	collector.nodeByEndpoint = epOut

	slices.SortFunc(collector.nodeByIdentity, func(a, b nodeIdxEntry) int {
		return compareNodeID(a.node, b.node)
	})
	idOut := collector.nodeByIdentity[:0]
	for i := range collector.nodeByIdentity {
		if len(idOut) > 0 && idOut[len(idOut)-1].node == collector.nodeByIdentity[i].node {
			idOut[len(idOut)-1].index = ambiguousNodeIndex
			continue
		}
		idOut = append(idOut, collector.nodeByIdentity[i])
	}
	collector.nodeByIdentity = idOut
}

func (collector *Collector) addIndexedNodeDemand(
	nodes []topologyscheduler.NodeCapacity,
	endpoint distribution.EndpointID,
	demand autosplit.CapacityVector,
) bool {
	if idx, found := lookupEndpointIdx(collector.nodeByEndpoint, endpoint); found {
		addDemandAt(&nodes[idx], demand)
		return true
	}
	identity, found := lookupEndpointNode(collector.endpointNodes, endpoint)
	if !found || identity == (rafttransport.NodeID{}) {
		return false
	}
	idx, ok := lookupNodeIdx(collector.nodeByIdentity, identity)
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
	identity, found := lookupEndpointNode(collector.endpointNodes, endpoint)
	if !found || identity == (rafttransport.NodeID{}) {
		return false
	}
	var canonical distribution.EndpointID
	for _, node := range nodes {
		if n, ok := lookupEndpointNode(collector.endpointNodes, node.Endpoint); !ok || n != identity {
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
		addDemandAt(&nodes[index], demand)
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
