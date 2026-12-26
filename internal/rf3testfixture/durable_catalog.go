package rf3testfixture

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replication"
)

var ErrDurableCatalogFixture = errors.New("rf3 test fixture: invalid durable catalog")

// DurableCatalogGroup describes one already prepared RF3 group. Data groups
// carry a base-table profile; the one ledger group carries authenticated home
// ranges and deliberately has no public table profile.
type DurableCatalogGroup struct {
	Route            gateway.ReplicatedRoute
	Table            string
	PrimaryKey       string
	Relation         replication.RelationID
	MaxKeyBytes      uint16
	MaxDocumentBytes uint32
	LedgerRanges     []gateway.DurableRequestLedgerRangeDescriptor
	EnrolledTarget   *gateway.ReplicatedEndpoint
	AdditionalTables []DurableCatalogTable
}

// DurableCatalogTable describes an additional logical relation colocated in
// the same already-prepared physical RF3 group as DurableCatalogGroup.Table.
// It is test-only fixture metadata; ledger groups may not carry tables.
type DurableCatalogTable struct {
	Table            string
	PrimaryKey       string
	Relation         replication.RelationID
	MaxKeyBytes      uint16
	MaxDocumentBytes uint32
}

// DurableCatalogOptions is the complete immutable catalog input shared by two
// gateway fixtures. AckKey is supplied once and returned byte-identically; the
// helper never derives a security capability from public topology identity.
type DurableCatalogOptions struct {
	Generation uint64
	Groups     []DurableCatalogGroup
	Indexes    []gateway.IndexDescriptor
	AckKey     gateway.DurableRequestAckDerivationKey
}

// DurableCatalog is a catalog snapshot plus the exact shared terminal ACK
// authority used by every gateway instance in one fault test.
type DurableCatalog struct {
	Snapshot *gateway.Snapshot
	AckKey   gateway.DurableRequestAckDerivationKey
}

// NewDurableCatalog constructs a catalog containing one or more user-data RF3
// groups and exactly one dedicated request-ledger RF3 group. Each fixture group
// owns a distinct one-shard distribution, which keeps its physical Raft route
// explicit while allowing the SQL adapter to address multiple logical tables.
func NewDurableCatalog(options DurableCatalogOptions) (DurableCatalog, error) {
	if options.Generation == 0 || len(options.Groups) < 2 ||
		options.AckKey == (gateway.DurableRequestAckDerivationKey{}) {
		return DurableCatalog{}, ErrDurableCatalogFixture
	}
	config := distribution.ClusterConfig{
		Distributions: make([]distribution.DistributionSpec, 0, len(options.Groups)),
		Placements:    make([]distribution.TablePlacement, 0, len(options.Groups)),
		Manifests:     make([]*distribution.Manifest, 0, len(options.Groups)),
	}
	endpoints := make(map[distribution.EndpointID]string, len(options.Groups)*gateway.ServingReplicaCount*3)
	descriptors := make([]gateway.ReplicatedShardDescriptor, 0, len(options.Groups))
	profiles := make([]gateway.ReplicatedTableProfile, 0, len(options.Groups)-1)
	seenDistributions := make(map[distribution.DistributionName]struct{}, len(options.Groups))
	seenTables := make(map[string]struct{}, len(options.Groups))
	ledgerGroups := 0
	for ordinal := range options.Groups {
		group := options.Groups[ordinal]
		route := group.Route
		if route.Distribution == "" || route.Shard == "" || route.AllocationGeneration == 0 ||
			!route.Command.Valid() || route.LogicalSchemaDigest == (replication.Digest{}) || route.RangeIdentity == (replication.Digest{}) ||
			route.LineageDigest == (replication.Digest{}) ||
			route.ForwardingRuleDigest == (replication.Digest{}) ||
			len(route.Replicas) != gateway.ServingReplicaCount || group.Table == "" ||
			group.PrimaryKey == "" {
			return DurableCatalog{}, ErrDurableCatalogFixture
		}
		if _, exists := seenDistributions[route.Distribution]; exists {
			return DurableCatalog{}, ErrDurableCatalogFixture
		}
		seenDistributions[route.Distribution] = struct{}{}
		if _, exists := seenTables[group.Table]; exists {
			return DurableCatalog{}, ErrDurableCatalogFixture
		}
		seenTables[group.Table] = struct{}{}

		replicas := make([]gateway.ReplicatedReplicaDescriptor, 0, gateway.ServingReplicaCount)
		leaders := make([]distribution.EndpointID, 0, gateway.ServingReplicaCount)
		for replicaOrdinal := range route.Replicas {
			replica, err := registerFixtureReplica(
				endpoints,
				fmt.Sprintf("fixture-g%d-m%d", ordinal, route.Replicas[replicaOrdinal].Member),
				route.Replicas[replicaOrdinal],
			)
			if err != nil {
				return DurableCatalog{}, err
			}
			leaders = append(leaders, replica.Endpoint)
			replicas = append(replicas, replica)
		}
		manifest, err := distribution.NewManifest(route.Distribution,
			distribution.RoutingVersion(route.Command.RoutingVersion), []distribution.Shard{{
				ID:                   route.Shard,
				AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
				Range:                distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
				Leaders:              leaders, Epoch: distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
			}})
		if err != nil {
			return DurableCatalog{}, errors.Join(ErrDurableCatalogFixture, err)
		}
		config.Distributions = append(config.Distributions, distribution.DistributionSpec{
			Name: route.Distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
		})
		config.Placements = append(config.Placements, distribution.TablePlacement{
			Table: group.Table, Distribution: route.Distribution, Columns: []string{group.PrimaryKey},
		})
		config.Manifests = append(config.Manifests, manifest)
		descriptor := gateway.ReplicatedShardDescriptor{
			Distribution: route.Distribution, Shard: route.Shard, Group: route.Group,
			AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
			Command:              route.Command, RangeIdentity: route.RangeIdentity,
			LogicalSchemaDigest: route.LogicalSchemaDigest,
			LineageDigest:       route.LineageDigest, ForwardingRuleDigest: route.ForwardingRuleDigest,
			RequestLedgerRanges: group.LedgerRanges, Replicas: replicas,
		}
		if group.EnrolledTarget != nil {
			target, err := registerFixtureReplica(
				endpoints,
				fmt.Sprintf("fixture-g%d-target", ordinal),
				*group.EnrolledTarget,
			)
			if err != nil {
				return DurableCatalog{}, err
			}
			descriptor.EnrolledTarget = &target
		}
		descriptors = append(descriptors, descriptor)
		if len(group.LedgerRanges) != 0 {
			ledgerGroups++
			if group.Relation != 0 || len(group.AdditionalTables) != 0 {
				return DurableCatalog{}, ErrDurableCatalogFixture
			}
			continue
		}
		if group.Relation == 0 || group.MaxKeyBytes == 0 || group.MaxDocumentBytes == 0 {
			return DurableCatalog{}, ErrDurableCatalogFixture
		}
		newProfile := func(table, primaryKey string, relation replication.RelationID, maxKey uint16, maxDoc uint32) gateway.ReplicatedTableProfile {
			return gateway.ReplicatedTableProfile{
				Table: table, Relation: relation, PrimaryKeys: []string{primaryKey},
				SchemaGeneration:    route.Command.SchemaGeneration,
				LogicalSchemaDigest: route.LogicalSchemaDigest,
				MaxKeyBytes:         maxKey, MaxDocumentBytes: maxDoc,
			}
		}
		profiles = append(profiles, newProfile(
			group.Table, group.PrimaryKey, group.Relation, group.MaxKeyBytes, group.MaxDocumentBytes,
		))
		for _, table := range group.AdditionalTables {
			if table.Table == "" || table.PrimaryKey == "" || table.Relation == 0 ||
				table.MaxKeyBytes == 0 || table.MaxDocumentBytes == 0 {
				return DurableCatalog{}, ErrDurableCatalogFixture
			}
			if _, exists := seenTables[table.Table]; exists {
				return DurableCatalog{}, ErrDurableCatalogFixture
			}
			seenTables[table.Table] = struct{}{}
			config.Placements = append(config.Placements, distribution.TablePlacement{
				Table: table.Table, Distribution: route.Distribution,
				Columns: []string{table.PrimaryKey},
			})
			profiles = append(profiles, newProfile(
				table.Table, table.PrimaryKey, table.Relation, table.MaxKeyBytes, table.MaxDocumentBytes,
			))
		}
	}
	if ledgerGroups != 1 || len(profiles) < len(options.Groups)-1 {
		return DurableCatalog{}, ErrDurableCatalogFixture
	}
	snapshot, err := gateway.NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, options.Generation, options.Indexes, nil, descriptors, profiles,
	)
	if err != nil {
		return DurableCatalog{}, errors.Join(ErrDurableCatalogFixture, err)
	}
	return DurableCatalog{Snapshot: snapshot, AckKey: options.AckKey}, nil
}

func registerFixtureReplica(
	endpoints map[distribution.EndpointID]string,
	prefix string,
	ep gateway.ReplicatedEndpoint,
) (gateway.ReplicatedReplicaDescriptor, error) {
	dataAddress := firstAddress(ep.DataAddress, ep.Endpoint, ep.Address)
	nativeAddress := firstAddress(ep.NativeEndpoint, ep.Address)
	controlAddress := firstAddress(ep.ControlAddress, ep.ControlEndpoint, ep.Address)
	if ep.Member == 0 || dataAddress == "" || nativeAddress == "" || controlAddress == "" {
		return gateway.ReplicatedReplicaDescriptor{}, ErrDurableCatalogFixture
	}
	// The in-memory RF3 harness exposes only one real native listener.
	// Catalog identity still requires traffic-class-separated addresses;
	// retain the dialable native address and mint explicit non-dialed data
	// and control fixture namespaces when the route aliases them.
	if dataAddress == nativeAddress || dataAddress == controlAddress {
		dataAddress = "fixture-data/" + dataAddress
	}
	if controlAddress == nativeAddress || controlAddress == dataAddress {
		controlAddress = "fixture-control/" + controlAddress
	}
	dataID := distribution.EndpointID(prefix + "-data")
	nativeID := distribution.EndpointID(prefix + "-native")
	controlID := distribution.EndpointID(prefix + "-control")
	endpoints[dataID], endpoints[nativeID], endpoints[controlID] = dataAddress, nativeAddress, controlAddress
	return gateway.ReplicatedReplicaDescriptor{
		Member: ep.Member, Node: ep.Node, StoreID: ep.StoreID,
		NodeIncarnation: ep.NodeIncarnation, Endpoint: dataID,
		NativeEndpoint: nativeID, ControlEndpoint: controlID,
	}, nil
}

func firstAddress(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
