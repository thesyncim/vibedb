package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hotshard"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"time"
)

func writeDevCredentials(root string, domain rafttransport.TrustDomain, nodes []rafttransport.NodeID) ([][2]string, string, error) {
	return writeDevCredentialsWithCA(root, domain, nodes, "", "")
}

// A fresh local cluster knows the public keys it just signed. Capture
// only public identity and file digests, never private key material.
type devIssuedIdentity struct {
	node                        rafttransport.NodeID
	pin                         replication.Digest
	certHash, keyHash, rootHash [32]byte
}

// writeDevCredentialsWithCA is the explicit local-development PKI seam used
// by process qualification fixtures. With no CA paths it preserves the
// historical self-generated CA behavior. When both paths are supplied, the
// caller owns a CA that is read locally and used only to mint this cluster's
// leaves; neither the certificate nor private key enters a manifest or wire
// request. The CA key is never copied into the cluster root.
func writeDevCredentialsWithCA(root string, domain rafttransport.TrustDomain, nodes []rafttransport.NodeID, caCertificatePath, caKeyPath string) ([][2]string, string, error) {
	return issueDevCredentials(root, domain, nodes, caCertificatePath, caKeyPath, nil)
}
func issueDevCredentials(root string, domain rafttransport.TrustDomain, nodes []rafttransport.NodeID, caCertificatePath, caKeyPath string, issued *bytemap.Table[devIssuedIdentity]) ([][2]string, string, error) {
	if (caCertificatePath == "") != (caKeyPath == "") {
		return nil, "", errDevCluster
	}
	var (
		caKey  *ecdsa.PrivateKey
		caCert *x509.Certificate
		caDER  []byte
		err    error
	)
	now := time.Now().UTC()
	if caCertificatePath == "" {
		caKey, err = ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
		if err != nil {
			return nil, "", err
		}
		ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "VibeDB local development CA"}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(30 * 24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
		caDER, err = x509.CreateCertificate(cryptorand.Reader, ca, ca, &caKey.PublicKey, caKey)
		if err != nil {
			return nil, "", err
		}
		caCert, err = x509.ParseCertificate(caDER)
		if err != nil {
			return nil, "", err
		}
	} else {
		certificatePEM, readErr := os.ReadFile(caCertificatePath)
		if readErr != nil || len(certificatePEM) == 0 || len(certificatePEM) > 1<<20 {
			return nil, "", errors.Join(errDevCluster, readErr)
		}
		block, rest := pem.Decode(certificatePEM)
		if block == nil || block.Type != "CERTIFICATE" || len(bytes.TrimSpace(rest)) != 0 {
			return nil, "", errDevCluster
		}
		caDER = append([]byte(nil), block.Bytes...)
		caCert, err = x509.ParseCertificate(caDER)
		if err != nil || !caCert.IsCA || !caCert.BasicConstraintsValid {
			return nil, "", errors.Join(errDevCluster, err)
		}
		keyPEM, readErr := os.ReadFile(caKeyPath)
		if readErr != nil || len(keyPEM) == 0 || len(keyPEM) > 1<<20 {
			return nil, "", errors.Join(errDevCluster, readErr)
		}
		keyBlock, keyRest := pem.Decode(keyPEM)
		if keyBlock == nil || len(bytes.TrimSpace(keyRest)) != 0 {
			return nil, "", errDevCluster
		}
		if caKey, err = x509.ParseECPrivateKey(keyBlock.Bytes); err != nil {
			parsed, parseErr := x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
			if parseErr != nil {
				return nil, "", errors.Join(errDevCluster, err, parseErr)
			}
			var ok bool
			caKey, ok = parsed.(*ecdsa.PrivateKey)
			if !ok {
				return nil, "", errDevCluster
			}
		}
		caPublic, ok := caCert.PublicKey.(*ecdsa.PublicKey)
		if !ok || !caKey.PublicKey.Equal(caPublic) {
			return nil, "", errDevCluster
		}
	}
	roots := filepath.Join(root, "roots.pem")
	rootsPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	if err = writeDevExclusive(roots, rootsPEM); err != nil {
		return nil, "", err
	}
	// Every leaf uses the same subject and validity window. Only the
	// serial, public key and authenticated peer extension vary by node.
	subject := pkix.Name{CommonName: "VibeDB local node"}
	rawSubject, err := asn1.Marshal(subject.ToRDNSequence())
	if err != nil {
		return nil, "", err
	}
	leaf := x509.Certificate{
		SerialNumber: new(big.Int), RawSubject: rawSubject,
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(30 * 24 * time.Hour),
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		ExtraExtensions: make([]pkix.Extension, 1),
	}
	var chain, private bytes.Buffer
	chain.Grow(1024 + len(rootsPEM))
	private.Grow(256)
	rootsHash := sha256.Sum256(rootsPEM)
	result := make([][2]string, len(nodes))
	for i, node := range nodes {
		key, e := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
		if e != nil {
			return nil, "", e
		}
		extension, e := rafttransport.PeerIdentityExtension(devIdentityOID, rafttransport.PeerIdentity{TrustDomain: domain, Node: node})
		if e != nil {
			return nil, "", e
		}
		leaf.SerialNumber.SetInt64(int64(i) + 2)
		leaf.ExtraExtensions[0] = extension
		der, e := x509.CreateCertificate(cryptorand.Reader, &leaf, caCert, &key.PublicKey, caKey)
		if e != nil {
			return nil, "", e
		}
		certPath := filepath.Join(root, fmt.Sprintf("node-%d-cert.pem", i+1))
		keyPath := filepath.Join(root, fmt.Sprintf("node-%d-key.pem", i+1))
		chain.Reset()
		if e = pem.Encode(&chain, &pem.Block{Type: "CERTIFICATE", Bytes: der}); e != nil {
			return nil, "", e
		}
		chain.Write(rootsPEM)
		certPEM := chain.Bytes()
		keyDER, e := x509.MarshalECPrivateKey(key)
		if e != nil {
			return nil, "", e
		}
		if e = writeDevExclusive(certPath, certPEM); e != nil {
			return nil, "", e
		}
		private.Reset()
		if e = pem.Encode(&private, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}); e != nil {
			return nil, "", e
		}
		keyPEM := private.Bytes()
		if e = writeDevExclusive(keyPath, keyPEM); e != nil {
			return nil, "", e
		}
		if issued != nil {
			spki, e := x509.MarshalPKIXPublicKey(&key.PublicKey)
			if e != nil {
				return nil, "", e
			}
			issued.PutString(certPath, devIssuedIdentity{node: node, pin: sha256.Sum256(spki), certHash: sha256.Sum256(certPEM), keyHash: sha256.Sum256(keyPEM), rootHash: rootsHash})
		}
		result[i] = [2]string{certPath, keyPath}
	}
	return result, roots, nil
}

var devIdentityOID = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}

func writeDevPolicy(path string, nodes []rafttransport.NodeID, client rafttransport.NodeID) error {
	if len(nodes) == 0 || client == (rafttransport.NodeID{}) {
		return errDevCluster
	}
	caps := []string{"data_read", "data_write", "schema", "delegate", "membership", "topology", "transaction_recovery", "request_ledger", "execution_pin"}
	policy := devPolicy{Generation: 1, Principals: make([]devPrincipal, len(nodes)+1)}
	for i, n := range nodes {
		if n == (rafttransport.NodeID{}) || n == client {
			return errDevCluster
		}
		policy.Principals[i] = devPrincipal{Node: hex.EncodeToString(n[:]), Capabilities: caps}
	}
	policy.Principals[len(nodes)] = devPrincipal{Node: hex.EncodeToString(client[:]), Capabilities: []string{"data_read", "data_write"}}
	sort.Slice(policy.Principals, func(i, j int) bool { return policy.Principals[i].Node < policy.Principals[j].Node })
	for i := 1; i < len(policy.Principals); i++ {
		if policy.Principals[i-1].Node == policy.Principals[i].Node {
			return errDevCluster
		}
	}
	raw, err := vibejson.Marshal(&policy)
	if err != nil {
		return err
	}
	return writeDevExclusive(path, raw)
}

func writeDevHotShardCapacity(
	path string, catalog, ledger, data []devClusterMember,
) error {
	if path == "" || len(catalog) == 0 || len(catalog) != len(ledger) ||
		len(catalog) != len(data) {
		return errDevCluster
	}
	var capacity autosplit.CapacityVector
	for resource := range autosplit.ResourceCount {
		capacity[resource] = 64
	}
	config := hotshard.StaticCapacityConfig{Format: hotshard.StaticCapacityFormat,
		RecorderLanes: 4, WindowCapacity: capacity, NodeCapacity: capacity,
		MigrationCapacity: 1 << 30, ShardMigrationBytes: 384 << 20, MaxReceives: 2,
		Nodes: make([]hotshard.StaticCapacityNode, 0, len(catalog)+len(ledger)+len(data))}
	prefixes := [...]string{"catalog-member-", "data-member-", "ledger-member-"}
	for role, members := range [][]devClusterMember{catalog, data, ledger} {
		prefix := prefixes[role]
		for index := range members {
			config.Nodes = append(config.Nodes, hotshard.StaticCapacityNode{
				Endpoint:      distribution.EndpointID(prefix + strconv.Itoa(index+1)),
				FailureDomain: uint32(index + 1),
			})
		}
	}
	raw, err := hotshard.AppendStaticCapacityConfig(nil, config)
	if err != nil {
		return errors.Join(errDevCluster, err)
	}
	return writeDevExclusive(path, raw)
}

func writeDevReplicaControl(path string, cluster devClusterManifest) error {
	manifest, err := devReplicaControlConfig(cluster)
	if err != nil {
		return err
	}
	raw, err := vibejson.Marshal(&manifest)
	if err != nil {
		return err
	}
	return writeDevExclusive(path, raw)
}

func devReplicaControlConfig(cluster devClusterManifest) (devReplicaControlManifest, error) {
	members := [][]devClusterMember{cluster.Members, cluster.LedgerMembers, cluster.DataMembers}
	if len(cluster.Members) == 0 || len(cluster.Members) != len(cluster.LedgerMembers) ||
		len(cluster.Members) != len(cluster.DataMembers) ||
		!physicalAddressValidator(filepath.Dir(cluster.CatalogPath))(cluster.GatewayControl) {
		return devReplicaControlManifest{}, errDevCluster
	}
	local := devReplicaControlEndpoint{Node: cluster.GatewayNode, Incarnation: 1,
		ControlAddress: cluster.GatewayControl}
	manifest := devReplicaControlManifest{Generation: 1, LocalGateway: local,
		TLS: devReplicaControlTLS{Certificate: cluster.GatewayCertificate, Key: cluster.GatewayKey,
			Roots: cluster.Roots, IdentityOID: devClusterOID,
			AuthorizationPolicy: cluster.AuthorizationPolicy},
		Bounds: devReplicaControlBounds{MaxConnections: 64, MaxHandshakes: 16,
			MaxConcurrentDrains: 8, ControllerInterval: 100, ReadTimeout: 2_000, WriteTimeout: 5_000},
		GatewayEndpoints: []devReplicaControlEndpoint{local}}
	if cluster.Nodes == devClusterRF3 {
		source, err := devReplicaSplitSourceForCluster(cluster)
		if err != nil {
			return devReplicaControlManifest{}, err
		}
		manifest.SplitSources = []devReplicaSplitSource{source}
	}
	// A physical node can host one member in each independent group. The
	// gateway control grammar is node-wide, so collapse those repeated roster
	// entries while proving that every group agrees on its shared listeners.
	var shardIndex bytemap.Table[uint32]
	shardIndex.Reserve(len(cluster.Members))
	manifest.ShardEndpoints = make([]devReplicaControlShard, 0, len(cluster.Members))
	for _, roleMembers := range members {
		for _, member := range roleMembers {
			candidate := devReplicaControlShard{Node: member.Node, ControlAddress: member.Control,
				SplitSnapshotAddress: member.Snapshot}
			if idx, found := shardIndex.GetString(member.Node); found {
				if manifest.ShardEndpoints[idx] != candidate {
					return devReplicaControlManifest{}, errDevCluster
				}
				continue
			}
			shardIndex.PutString(member.Node, uint32(len(manifest.ShardEndpoints)))
			manifest.ShardEndpoints = append(manifest.ShardEndpoints, candidate)
		}
	}
	sort.Slice(manifest.ShardEndpoints, func(left, right int) bool {
		return manifest.ShardEndpoints[left].Node < manifest.ShardEndpoints[right].Node
	})
	return manifest, nil
}

// Build from immutable preparation authority and the actual prepared SQL
// identity before processes start. No storage names or log IDs are synthesized.
func devReplicaSplitSourceForCluster(cluster devClusterManifest) (devReplicaSplitSource, error) {
	if cluster.Nodes != devClusterRF3 || len(cluster.DataMembers) != devClusterRF3 {
		return devReplicaSplitSource{}, errDevCluster
	}
	var prepare devPrepareManifest
	var err error
	if cluster.PhysicalNodes != 0 {
		prepare, err = cluster.readDevPhysicalGroup(cluster.DataMembers[0].GroupRoot)
	} else {
		raw, e := readDevFile(filepath.Join(filepath.Dir(cluster.CatalogPath), "prepare-data-member-1.vibejson"), 1<<20)
		if e != nil {
			return devReplicaSplitSource{}, e
		}
		err = vibejson.Unmarshal(raw, &prepare)
	}
	if err != nil {
		return devReplicaSplitSource{}, err
	}
	member := cluster.DataMembers[0]
	if prepare.MemberID != member.Member || prepare.StoreID != member.Store ||
		prepare.Root != devMemberRoot(member) ||
		prepare.Distribution != string(devDataDistribution) || prepare.Shard != string(devDataShard) ||
		prepare.Table != devDataTable {
		return devReplicaSplitSource{}, errDevCluster
	}
	var entry devReplicaSplitSource
	for _, item := range []struct {
		encoded string
		target  *[16]byte
	}{
		{prepare.ClusterID, &entry.ClusterID}, {prepare.ClusterIncarnation, &entry.ClusterIncarnation},
		{prepare.ShardIncarnation, &entry.ShardIncarnation}, {prepare.GroupID, &entry.GroupID},
	} {
		*item.target, err = decodeDev16(item.encoded)
		if err != nil {
			return devReplicaSplitSource{}, err
		}
	}
	storeID, err := decodeDev16(prepare.StoreID)
	if err != nil {
		return devReplicaSplitSource{}, err
	}
	entry.TopologyRecoveryEpoch, entry.SchemaGeneration, entry.Table = prepare.TopologyRecoveryEpoch, prepare.Authority.SchemaGeneration, prepare.Table
	binding := sqldriver.ReplicatedShardStoreBinding{
		ClusterID: entry.ClusterID, ClusterIncarnation: entry.ClusterIncarnation, TopologyRecoveryEpoch: entry.TopologyRecoveryEpoch,
		Distribution: prepare.Distribution, Shard: prepare.Shard, AllocationGeneration: prepare.AllocationGeneration,
		ShardIncarnation: entry.ShardIncarnation, GroupID: entry.GroupID, MemberID: prepare.MemberID, StoreID: storeID,
		Authority: sqldriver.ReplicatedAuthorityProfile{ActivePolicyGeneration: prepare.Authority.ActivePolicyGeneration,
			ProtectionEpoch: prepare.Authority.ProtectionEpoch, OwnershipEpoch: prepare.Authority.OwnershipEpoch,
			SchemaGeneration: prepare.Authority.SchemaGeneration, RoutingVersion: prepare.Authority.RoutingVersion,
			RouteGeneration: prepare.Authority.RouteGeneration}}
	identityRaw, err := readDevFile(filepath.Join(prepare.Root, "sql-identity.vibejson"), 1<<20)
	if err != nil {
		return devReplicaSplitSource{}, err
	}
	if err := entry.SQL.UnmarshalJSON(identityRaw); err != nil {
		return devReplicaSplitSource{}, errors.Join(errDevCluster, err)
	}
	if entry.SQL.Binding != binding || entry.SQL.UserTable != prepare.Table ||
		!slices.Equal(entry.SQL.UserPrimaryKeys, []string{devDataPrimaryKey}) || entry.SQL.RelationCount != 1 {
		return devReplicaSplitSource{}, errDevCluster
	}
	placement := sqldriver.ReplicatedPlacementProfile{Format: sqldriver.ReplicatedPlacementProfileFormat,
		ShardKeys: slices.Clone(prepare.Apply.ShardKeys), TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}}
	digest, limits, err := sqldriver.InitialReplicatedRelationManifest(binding, placement,
		sqldriver.InitialReplicatedRelationSchema{Table: prepare.Table, PrimaryKeys: []string{devDataPrimaryKey}})
	if err != nil {
		return devReplicaSplitSource{}, err
	}
	actualDigest, err := sqldriver.ReplicatedSchemaManifest(entry.SQL, placement, nil)
	if err != nil || actualDigest != digest || entry.SQL.UserLimits != limits {
		return devReplicaSplitSource{}, errors.Join(errDevCluster, err)
	}
	entry.RelationManifestDigest = digest
	entry.Placement = devReplicaSplitPlacement{
		Format: placement.Format, ShardKeys: slices.Clone(placement.ShardKeys),
		TupleVersion: uint16(placement.TupleVersion), MapperVersion: uint16(placement.MapperVersion),
		RangeStart: [8]byte(placement.Range.Start), RangeEnd: [8]byte(placement.Range.End.Point),
		RangeEndMax: placement.Range.End.Max,
	}
	entry.Template = devReplicaSplitTemplate{MaxSessions: prepare.Apply.MaxSessions, RetryWindow: prepare.Apply.RetryWindow,
		TxnLimits: durable.TxnLimits{MaxTables: prepare.Apply.MaxTables, MaxDocuments: prepare.Apply.MaxDocuments, MaxBytes: prepare.Apply.MaxBytes},
		Format:    placement.Format, ShardKeys: slices.Clone(placement.ShardKeys), TupleVersion: uint16(placement.TupleVersion), MapperVersion: uint16(placement.MapperVersion),
		MaxBatchDocuments: limits.MaxBatchDocuments, MaxBatchBytes: limits.MaxBatchBytes}
	for _, member := range cluster.DataMembers {
		entry.Replicas = append(entry.Replicas, devReplicaSplitSourceReplica{Node: member.Node,
			ChildRoot: filepath.Join(devMemberRoot(member), "split-children")})
	}
	sort.Slice(entry.Replicas, func(i, j int) bool { return entry.Replicas[i].Node < entry.Replicas[j].Node })
	// Dynamic split children require the shared node log, and their own
	// children nest beneath each child's member root. Only a node-log
	// cluster may let the gateway derive those descendant sources.
	if cluster.NodeLog {
		entry.DescendantRoots = "nested"
	}
	return entry, nil
}
