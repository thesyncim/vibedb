package kubeoperator

import (
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

func bootstrapCatalogSourceSeeds(
	certs []bootstrapCert, state bootstrapState,
) ([]nodecontrol.BootstrapGatewaySeed, error) {
	seeds := make([]nodecontrol.BootstrapGatewaySeed, 3)
	for member := range seeds {
		nodeRaw, err := hex.DecodeString(state.ShardNodeIDs[member])
		if err != nil || len(nodeRaw) != 16 {
			return nil, errors.New("bootstrap: invalid role node identity")
		}
		var node rafttransport.NodeID
		copy(node[:], nodeRaw)
		block, _ := pem.Decode(certs[member].cert)
		if block == nil {
			return nil, errors.New("bootstrap: missing source certificate")
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, err
		}
		digest := sha256.Sum256(certificate.RawSubjectPublicKeyInfo)
		seeds[member] = nodecontrol.BootstrapGatewaySeed{
			NodeID: node, Incarnation: 1,
			ControlAddress: fmt.Sprintf("vibedb-catalog-%d.vibedb-catalog-peer:7711", member),
			SPKIPinDigest:  replication.Digest(digest),
		}
		if !seeds[member].Valid() {
			return nil, errors.New("bootstrap: invalid canonical source seed")
		}
	}
	return seeds, nil
}

func bootstrapCatalogGenesisForMember(
	role bootstrapRole, member int, state bootstrapState, catalogRaw, directoryRaw []byte,
) (bootstrapCatalogGenesis, []byte, error) {
	if member < 0 || member >= len(role.stores) || role.group.ClusterID == ([16]byte{}) ||
		role.group.ClusterIncarnation == ([16]byte{}) || role.group.ShardIncarnation == ([16]byte{}) ||
		role.group.GroupID == ([16]byte{}) || role.stores[member] == ([16]byte{}) {
		return bootstrapCatalogGenesis{}, nil, ErrBootstrap
	}
	nodeID := state.ShardNodeIDs[member]
	if len(nodeID) != 32 {
		return bootstrapCatalogGenesis{}, nil, ErrBootstrap
	}
	config := bootstrapCatalogGenesis{
		PlanPath:                 fmt.Sprintf("/bootstrap/catalog-genesis-plan-catalog-%d.vibejson", member),
		CatalogPath:              "/bootstrap/cluster.vibejson",
		InitialNodeDirectoryPath: "/bootstrap/initial-node-directory.vibejson",
		SessionJournal:           fmt.Sprintf("/var/lib/vibedb/member/gateway/catalog-genesis-session-%d", member),
		ClientID:                 nodeID, RetryHome: nodeID[:16],
		Distribution: string(role.distribution), Shard: string(role.shard),
		ClusterID:             hex.EncodeToString(role.group.ClusterID[:]),
		ClusterIncarnation:    hex.EncodeToString(role.group.ClusterIncarnation[:]),
		TopologyRecoveryEpoch: role.group.TopologyRecoveryEpoch,
		AllocationGeneration:  1,
		ShardIncarnation:      hex.EncodeToString(role.group.ShardIncarnation[:]),
		GroupID:               hex.EncodeToString(role.group.GroupID[:]), MemberID: uint64(member + 1),
		StoreID: hex.EncodeToString(role.stores[member][:]), NodeID: nodeID,
		NodeIncarnation: 1, Relation: 1,
	}
	configRaw, err := vibejson.Marshal(&config)
	if err != nil {
		return bootstrapCatalogGenesis{}, nil, err
	}
	catalogDigest := sha256.Sum256(catalogRaw)
	directoryDigest := sha256.Sum256(directoryRaw)
	combinedDigest := bootstrapCatalogGenesisCombinedDigest(catalogRaw, directoryRaw)
	configDigest := sha256.Sum256(configRaw)
	plan := bootstrapCatalogGenesisPlan{
		Format: 1, CatalogPath: config.CatalogPath,
		InitialNodeDirectoryPath:   config.InitialNodeDirectoryPath,
		CatalogDigest:              hex.EncodeToString(catalogDigest[:]),
		InitialNodeDirectoryDigest: hex.EncodeToString(directoryDigest[:]),
		ConfigDigest:               hex.EncodeToString(configDigest[:]),
		CombinedDigest:             hex.EncodeToString(combinedDigest[:]),
	}
	planRaw, err := vibejson.Marshal(&plan)
	if err != nil {
		return bootstrapCatalogGenesis{}, nil, err
	}
	return config, planRaw, nil
}

func bootstrapCatalogGenesisCombinedDigest(catalog, directory []byte) [sha256.Size]byte {
	input := make([]byte, 0, len(catalog)+len(directory)+64)
	input = append(input, []byte("vibedb/catalog-genesis-plan\x00")...)
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(catalog)))
	input = append(input, length[:]...)
	input = append(input, catalog...)
	binary.BigEndian.PutUint64(length[:], uint64(len(directory)))
	input = append(input, length[:]...)
	input = append(input, directory...)
	return sha256.Sum256(input)
}

func probeBootstrapRole(role bootstrapRole) (replication.Digest, replication.Digest, sqldriver.ReplicatedShardStoreLimits, error) {
	binding := sqldriver.ReplicatedShardStoreBinding{
		ClusterID: role.group.ClusterID, ClusterIncarnation: role.group.ClusterIncarnation,
		TopologyRecoveryEpoch: role.group.TopologyRecoveryEpoch,
		Distribution:          string(role.distribution), Shard: string(role.shard), AllocationGeneration: 1,
		ShardIncarnation: role.group.ShardIncarnation, GroupID: role.group.GroupID,
		MemberID: 1, StoreID: role.stores[0],
		Authority: sqldriver.ReplicatedAuthorityProfile{
			ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1,
			SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1,
		},
	}
	placement := sqldriver.ReplicatedPlacementProfile{
		Format: sqldriver.ReplicatedPlacementProfileFormat, ShardKeys: []string{role.primary},
		TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	schema := sqldriver.InitialReplicatedRelationSchema{Table: role.table, PrimaryKeys: []string{role.primary}}
	digest, limits, err := sqldriver.InitialReplicatedRelationManifest(binding, placement, schema)
	if err != nil {
		return replication.Digest{}, replication.Digest{}, limits, err
	}
	logical, err := sqldriver.InitialReplicatedLogicalSchemaDigest(binding, placement, schema)
	return replication.Digest(digest), replication.Digest(logical), limits, err
}

func bootstrapLedgerIdentity(group raftmember.GroupKey) (result replication.Digest) {
	h := sha256.New()
	h.Write([]byte("vibedb/dev/request-ledger-home/format-0\x00"))
	appendGroup(h, group)
	var width [4]byte
	binary.BigEndian.PutUint32(width[:], uint32(len("request-ledger")))
	h.Write(width[:])
	h.Write([]byte("request-ledger"))
	binary.BigEndian.PutUint32(width[:], 3)
	h.Write(width[:])
	h.Write([]byte("all"))
	h.Write(make([]byte, 64))
	copy(result[:], h.Sum(nil))
	return
}
func appendGroup(w io.Writer, g raftmember.GroupKey) {
	w.Write(g.ClusterID[:])
	w.Write(g.ClusterIncarnation[:])
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], g.TopologyRecoveryEpoch)
	w.Write(b[:])
	w.Write(g.ShardIncarnation[:])
	w.Write(g.GroupID[:])
}
func authorityDigest(domain string, g raftmember.GroupKey, d distribution.DistributionName, s distribution.ShardID, m replication.Digest) (r replication.Digest) {
	h := sha256.New()
	h.Write([]byte(domain))
	appendGroup(h, g)
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], uint32(len(d)))
	h.Write(b[:])
	h.Write([]byte(d))
	binary.BigEndian.PutUint32(b[:], uint32(len(s)))
	h.Write(b[:])
	h.Write([]byte(s))
	var gen [16]byte
	binary.BigEndian.PutUint64(gen[:8], 1)
	binary.BigEndian.PutUint64(gen[8:], 1)
	h.Write(gen[:])
	h.Write(m[:])
	copy(r[:], h.Sum(nil))
	return
}

func bootstrapCatalog(root string, roles [3]bootstrapRole) ([]byte, error) {
	endpoints := map[distribution.EndpointID]string{}
	manifests := make([]*distribution.Manifest, 3)
	descriptors := make([]gateway.ReplicatedShardDescriptor, 3)
	for ri, r := range roles {
		leaders := make([]distribution.EndpointID, 3)
		replicas := make([]gateway.ReplicatedReplicaDescriptor, 3)
		for mi := 0; mi < 3; mi++ {
			prefix := fmt.Sprintf("%s-member-%d", r.name, mi+1)
			leaders[mi] = distribution.EndpointID(prefix)
			native, control := distribution.EndpointID(prefix+"-native"), distribution.EndpointID(prefix+"-control")
			host := fmt.Sprintf("vibedb-%s-%d.vibedb-%s-peer", r.name, mi, r.name)
			endpoints[leaders[mi]] = host + ":7411"
			endpoints[native] = host + ":7511"
			endpoints[control] = host + ":7711"
			replicas[mi] = gateway.ReplicatedReplicaDescriptor{Member: uint64(mi + 1), Node: r.nodes[mi], StoreID: r.stores[mi], NodeIncarnation: 1, Endpoint: leaders[mi], NativeEndpoint: native, ControlEndpoint: control}
		}
		manifest, e := distribution.NewManifest(r.distribution, 1, []distribution.Shard{{ID: r.shard, AllocationGeneration: 1, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, Leaders: leaders, Epoch: 1}})
		if e != nil {
			return nil, e
		}
		manifests[ri] = manifest
		rangeID := authorityDigest("vibedb/dev/range-identity/format-0\x00", r.group, r.distribution, r.shard, r.digest)
		lineage := authorityDigest("vibedb/dev/range-lineage/format-0\x00", r.group, r.distribution, r.shard, r.digest)
		forward := authorityDigest("vibedb/dev/forwarding-rule/format-0\x00", r.group, r.distribution, r.shard, r.digest)
		desc := gateway.ReplicatedShardDescriptor{Distribution: r.distribution, Shard: r.shard, Group: r.group, AllocationGeneration: 1, Command: raftservice.CommandFence{ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1, SchemaGeneration: 1, RelationManifestDigest: r.digest, RoutingVersion: 1, RouteGeneration: 1}, LogicalSchemaDigest: r.logicalSchema, RangeIdentity: rangeID, LineageDigest: lineage, ForwardingRuleDigest: forward, Replicas: replicas}
		if ri == 1 {
			desc.RequestLedgerRanges = []gateway.DurableRequestLedgerRangeDescriptor{{Identity: bootstrapLedgerIdentity(r.group)}}
		}
		descriptors[ri] = desc
	}
	config := distribution.ClusterConfig{Distributions: []distribution.DistributionSpec{{Name: roles[0].distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion}, {Name: roles[1].distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion}, {Name: roles[2].distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion}}, Placements: []distribution.TablePlacement{{Table: roles[0].table, Distribution: roles[0].distribution, Columns: []string{roles[0].primary}}, {Table: roles[1].table, Distribution: roles[1].distribution, Columns: []string{roles[1].primary}}, {Table: roles[2].table, Distribution: roles[2].distribution, Columns: []string{roles[2].primary}}}, Manifests: manifests}
	profile := gateway.ReplicatedTableProfile{Table: roles[2].table, Relation: 1, PrimaryKeys: []string{roles[2].primary}, SchemaGeneration: 1, LogicalSchemaDigest: roles[2].logicalSchema, MaxKeyBytes: uint16(roles[2].limits.MaxKeyBytes), MaxDocumentBytes: uint32(roles[2].limits.MaxDocumentBytes)}
	snapshot, e := gateway.NewSnapshotWithReplicatedTableMetadata(config, endpoints, 1, nil, nil, descriptors, []gateway.ReplicatedTableProfile{profile})
	if e != nil {
		return nil, e
	}
	path := filepath.Join(root, ".catalog.vibejson")
	if e = gateway.SaveSnapshot(path, snapshot); e != nil {
		return nil, e
	}
	raw, e := os.ReadFile(path)
	_ = os.Remove(path)
	_ = os.Remove(path + ".lock")
	return raw, e
}

func bootstrapReplicaControl(roles [3]bootstrapRole, state bootstrapState) ([]byte, error) {
	local := bootstrapEndpoint{
		Node: state.GatewayNodeID, Incarnation: 1,
		ControlAddress: "vibedb-gateway-0.vibedb-gateway-peer:7401",
	}
	m := bootstrapControl{
		Generation: 1, LocalGateway: local,
		TLS: bootstrapControlTLS{
			"/run/secrets/vibedb/gateway-cert.pem",
			"/run/secrets/vibedb/gateway-key.pem",
			"/run/secrets/vibedb/cluster-roots.pem",
			bootstrapOID,
			"/etc/vibedb/authorization-policy.vibejson",
		},
		Bounds:           bootstrapBounds{64, 16, 8, 100, 2000, 5000},
		GatewayEndpoints: []bootstrapEndpoint{local},
		// Init containers have not prepared their actual SQL identities yet.
		// No split source can be enrolled before that schema is authenticated.
		SplitSources: []struct{}{},
	}
	for roleIndex, role := range roles {
		for member := 0; member < 3; member++ {
			host := fmt.Sprintf("vibedb-%s-%d.vibedb-%s-peer", role.name, member, role.name)
			node := state.ShardNodeIDs[roleIndex*3+member]
			m.ShardEndpoints = append(m.ShardEndpoints, bootstrapShardEndpoint{
				node, host + ":7711", host + ":7611",
			})
			m.Candidates = append(m.Candidates, bootstrapCandidate{
				uint64(100 + roleIndex*3 + member), node,
				hex.EncodeToString(role.candidateStores[member][:]), 1,
				fmt.Sprintf("%s-member-%d", role.name, member+1), 0,
			})
		}
	}
	sort.Slice(m.ShardEndpoints, func(i, j int) bool { return m.ShardEndpoints[i].Node < m.ShardEndpoints[j].Node })
	sort.Slice(m.Candidates, func(i, j int) bool { return m.Candidates[i].Node < m.Candidates[j].Node })
	return vibejson.Marshal(&m)
}

func bootstrapNodeDirectory(roles [3]bootstrapRole, state bootstrapState, certs []bootstrapCert, random io.Reader) ([]byte, error) {
	records := make([]gateway.NodeRecord, 0, 9)
	certificateDigest := func(index int) ([32]byte, error) {
		block, _ := pem.Decode(certs[index].cert)
		if block == nil {
			return [32]byte{}, errors.New("bootstrap: missing service certificate")
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return [32]byte{}, err
		}
		return sha256.Sum256(certificate.RawSubjectPublicKeyInfo), nil
	}
	for ri := range roles {
		for mi := 0; mi < 3; mi++ {
			host := fmt.Sprintf("vibedb-%s-%d.vibedb-%s-peer", roles[ri].name, mi, roles[ri].name)
			pin, err := certificateDigest(ri*3 + mi)
			if err != nil {
				return nil, err
			}
			prefix := fmt.Sprintf("%s-member-%d", roles[ri].name, mi+1)
			record := gateway.NodeRecord{NodeID: roles[ri].nodes[mi], Incarnation: 1, ServiceKeyDigest: replication.Digest(pin),
				DataEndpoint: distribution.EndpointID(prefix), NativeEndpoint: distribution.EndpointID(prefix + "-native"), ControlEndpoint: distribution.EndpointID(prefix + "-control"),
				DataAddress: host + ":7411", NativeAddress: host + ":7511", ControlAddress: host + ":7711",
				FailureDomain: host, Roles: gateway.NodeRoleStorage | gateway.NodeRoleControl, Lifecycle: gateway.NodeActive, Revision: 1, CatalogGeneration: 1}
			if ri == 0 {
				record.Roles |= gateway.NodeRoleCatalog
			}
			records = append(records, record)
		}
	}
	gatewayPin, err := certificateDigest(9)
	if err != nil {
		return nil, err
	}
	var gatewayNode rafttransport.NodeID
	rawNode, err := hex.DecodeString(state.GatewayNodeID)
	if err != nil || len(rawNode) != len(gatewayNode) {
		return nil, errors.New("bootstrap: invalid gateway identity")
	}
	copy(gatewayNode[:], rawNode)
	serviceID, err := readBootstrap16(random)
	if err != nil {
		return nil, err
	}
	sessionID, err := readBootstrap16(random)
	if err != nil {
		return nil, err
	}
	records[0].Roles |= gateway.NodeRoleGateway
	records[0].GatewayEndpoint = "vibedb-gateway-0.vibedb-gateway-peer:7401"
	records[0].GatewayAddress = string(records[0].GatewayEndpoint)
	records[0].Gateway = gateway.GatewayIdentity{NodeID: gatewayNode, Incarnation: 1, ServiceKeyDigest: replication.Digest(gatewayPin),
		ServiceID: serviceID, SessionID: sessionID, SessionRevision: 1, ParticipantDigest: replication.Digest(sha256.Sum256(sessionID[:]))}
	sort.Slice(records, func(i, j int) bool { return bytes.Compare(records[i].NodeID[:], records[j].NodeID[:]) < 0 })
	for _, record := range records {
		if !record.Valid() {
			return nil, errors.New("bootstrap: invalid initial physical directory")
		}
	}
	return vibejson.Marshal(&records)
}
