package kubeoperator

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

const (
	bootstrapEntryBinary uint8 = 1 << iota
	bootstrapEntrySecret
)

type bootstrapDataEntry struct {
	key   string
	val   []byte
	flags uint8
}

type bootstrapDataTable struct {
	index   bytemap.Table[uint32]
	entries []bootstrapDataEntry
}

func (t *bootstrapDataTable) putString(key string, val []byte, flags uint8) {
	if slot, ok := t.index.GetString(key); ok {
		t.entries[slot].val = val
		t.entries[slot].flags = flags
		return
	}
	slot := uint32(len(t.entries))
	t.entries = append(t.entries, bootstrapDataEntry{key: key, val: val, flags: flags})
	t.index.PutString(key, slot)
}

func (t *bootstrapDataTable) appendSortedEntries(dst []bootstrapDataEntry) []bootstrapDataEntry {
	start := len(dst)
	dst = append(dst, t.entries...)
	slices.SortFunc(dst[start:], func(a, b bootstrapDataEntry) int {
		return strings.Compare(a.key, b.key)
	})
	return dst
}

type bootstrapRole struct {
	name                   string
	distribution           distribution.DistributionName
	shard                  distribution.ShardID
	table, create, primary string
	group                  raftmember.GroupKey
	nodes                  [3]rafttransport.NodeID
	stores                 [3][16]byte
	candidateStores        [3][16]byte
	digest                 replication.Digest
	logicalSchema          replication.Digest
	limits                 sqldriver.ReplicatedShardStoreLimits
}

func readBootstrap16(reader io.Reader) (v [16]byte, err error) {
	_, err = io.ReadFull(reader, v[:])
	return
}
func readBootstrapNode(reader io.Reader) (v rafttransport.NodeID, err error) {
	_, err = io.ReadFull(reader, v[:])
	return
}

func buildBootstrap(c BootstrapConfig, random io.Reader) ([]byte, bootstrapState, error) {
	cluster, err := readBootstrap16(random)
	if err != nil {
		return nil, bootstrapState{}, err
	}
	incarnation, err := readBootstrap16(random)
	if err != nil {
		return nil, bootstrapState{}, err
	}
	gatewayNode, err := readBootstrapNode(random)
	if err != nil {
		return nil, bootstrapState{}, err
	}
	clientNode, err := readBootstrapNode(random)
	if err != nil {
		return nil, bootstrapState{}, err
	}
	state := bootstrapState{Format: bootstrapFormat, Namespace: c.Namespace, ManifestConfigMap: c.ManifestConfigMap, TLSSecret: c.TLSSecret, GatewayConfigMap: c.GatewayConfigMap, GatewayTLSSecret: c.GatewayTLSSecret, GatewayNodeID: hex.EncodeToString(gatewayNode[:]), ClientNodeID: hex.EncodeToString(clientNode[:])}
	roles := [3]bootstrapRole{{name: "catalog", distribution: gateway.ReplicatedCatalogDistribution, shard: gateway.ReplicatedCatalogShard, table: gateway.ReplicatedCatalogTable, create: "CREATE TABLE controlplane (PRIMARY KEY (id))", primary: "/id"}, {name: "ledger", distribution: "request-ledger", shard: "all", table: "request_ledger", create: "CREATE TABLE request_ledger (PRIMARY KEY (id))", primary: "/id"}, {name: "data", distribution: "data", shard: "all", table: "documents", create: "CREATE TABLE documents (PRIMARY KEY (id))", primary: "/id"}}
	allNodes := make([]rafttransport.NodeID, 0, 10)
	for ri := range roles {
		shardIncarnation, readErr := readBootstrap16(random)
		if readErr != nil {
			return nil, state, readErr
		}
		groupID, readErr := readBootstrap16(random)
		if readErr != nil {
			return nil, state, readErr
		}
		roles[ri].group = raftmember.GroupKey{ClusterID: cluster, ClusterIncarnation: incarnation, TopologyRecoveryEpoch: 1, ShardIncarnation: shardIncarnation, GroupID: groupID}
		for mi := 0; mi < 3; mi++ {
			roles[ri].nodes[mi], readErr = readBootstrapNode(random)
			if readErr != nil {
				return nil, state, readErr
			}
			roles[ri].stores[mi], readErr = readBootstrap16(random)
			if readErr != nil {
				return nil, state, readErr
			}
			roles[ri].candidateStores[mi], readErr = readBootstrap16(random)
			if readErr != nil {
				return nil, state, readErr
			}
			allNodes = append(allNodes, roles[ri].nodes[mi])
			state.ShardNodeIDs[ri*3+mi] = hex.EncodeToString(roles[ri].nodes[mi][:])
		}
	}
	allNodes = append(allNodes, gatewayNode, clientNode)
	now := time.Now().UTC()
	if c.Now != nil {
		now = c.Now().UTC()
	}
	certs, roots, err := bootstrapCredentials(random, now, rafttransport.TrustDomain{ClusterID: cluster, ClusterIncarnation: incarnation}, allNodes)
	if err != nil {
		return nil, state, err
	}
	policy := bootstrapPolicy{Generation: 1, Principals: make([]bootstrapPrincipal, 0, len(allNodes))}
	caps := []string{"data_read", "data_write", "schema", "delegate", "membership", "topology", "transaction_recovery", "request_ledger", "execution_pin"}
	for index, node := range allNodes {
		nodeCaps := caps
		if index == len(allNodes)-1 {
			nodeCaps = []string{"data_read", "data_write"}
		}
		policy.Principals = append(policy.Principals, bootstrapPrincipal{Node: hex.EncodeToString(node[:]), Capabilities: nodeCaps})
	}
	slices.SortFunc(policy.Principals, func(a, b bootstrapPrincipal) int { return strings.Compare(a.Node, b.Node) })
	policyRaw, err := vibejson.Marshal(&policy)
	if err != nil {
		return nil, state, err
	}
	ledgerIdentity := bootstrapLedgerIdentity(roles[1].group)
	for i := range roles {
		digest, logical, limits, e := probeBootstrapRole(roles[i])
		if e != nil {
			return nil, state, e
		}
		roles[i].digest, roles[i].logicalSchema, roles[i].limits = digest, logical, limits
	}
	catalogRaw, err := bootstrapCatalog(c.StateDirectory, roles)
	if err != nil {
		return nil, state, err
	}
	var walKey [32]byte
	if _, err = io.ReadFull(random, walKey[:]); err != nil {
		return nil, state, err
	}
	var ack [32]byte
	if _, err = io.ReadFull(random, ack[:]); err != nil {
		return nil, state, err
	}
	var manifests, shardSecret, gatewaySecret, clientSecret, gatewayConfig bootstrapDataTable
	shardSecret.putString("cluster-roots.pem", roots, bootstrapEntrySecret)
	shardSecret.putString("wal-key-source", walKey[:], bootstrapEntrySecret)
	gatewaySecret.putString("cluster-roots.pem", roots, bootstrapEntrySecret)
	gatewaySecret.putString("gateway-cert.pem", certs[9].cert, bootstrapEntrySecret)
	gatewaySecret.putString("gateway-key.pem", certs[9].key, bootstrapEntrySecret)
	gatewaySecret.putString("durable-ack-key", []byte(hex.EncodeToString(ack[:])), bootstrapEntrySecret)
	clientSecret.putString("cluster-roots.pem", roots, bootstrapEntrySecret)
	clientSecret.putString("client-cert.pem", certs[10].cert, bootstrapEntrySecret)
	clientSecret.putString("client-key.pem", certs[10].key, bootstrapEntrySecret)
	var peerKeys [3][]bootstrapPeerKey
	for ri := range roles {
		for mi := 0; mi < 3; mi++ {
			block, _ := pem.Decode(certs[ri*3+mi].cert)
			if block == nil {
				return nil, state, errors.New("bootstrap: missing peer certificate")
			}
			certificate, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				return nil, state, err
			}
			digest := sha256.Sum256(certificate.RawSubjectPublicKeyInfo)
			peerKeys[ri] = append(peerKeys[ri], bootstrapPeerKey{state.ShardNodeIDs[ri*3+mi], hex.EncodeToString(digest[:])})
		}
		slices.SortFunc(peerKeys[ri], func(a, b bootstrapPeerKey) int { return strings.Compare(a.NodeID, b.NodeID) })
	}
	directoryRaw, err := bootstrapNodeDirectory(roles, state, certs, random)
	if err != nil {
		return nil, state, err
	}
	for ri := range roles {
		members := make([]bootstrapMember, 3)
		grants := make([]bootstrapGrant, 3)
		for mi := 0; mi < 3; mi++ {
			host := fmt.Sprintf("vibedb-%s-%d.vibedb-%s-peer", roles[ri].name, mi, roles[ri].name)
			members[mi] = bootstrapMember{MemberID: uint64(mi + 1), NodeID: state.ShardNodeIDs[ri*3+mi], PeerAddress: host + ":7411"}
			grants[mi] = bootstrapGrant{NodeID: state.ShardNodeIDs[ri*3+mi], Actions: ^uint16(0)}
		}
		sourceSeeds, seedErr := bootstrapCatalogSourceSeeds(certs, state)
		if seedErr != nil {
			return nil, state, seedErr
		}
		for mi := 0; mi < 3; mi++ {
			prefix := roles[ri].name + "-" + fmt.Sprint(mi)
			certName, keyName := prefix+"-cert.pem", prefix+"-key.pem"
			shardSecret.putString(certName, certs[ri*3+mi].cert, bootstrapEntrySecret)
			shardSecret.putString(keyName, certs[ri*3+mi].key, bootstrapEntrySecret)
			apply := bootstrapApply{MaxSessions: 128, RetryWindow: 8, MaxTables: 16, MaxDocuments: 4096, MaxBytes: 384 << 20, ShardKeys: []string{roles[ri].primary}}
			if ri == 1 {
				z := strings.Repeat("0", 64)
				apply.RequestLedgerCapacityBytes = 64 << 20
				apply.RequestLedgerCleanupReserveBytes = 8 << 20
				apply.RequestLedgerRangeStart = z
				apply.RequestLedgerRangeEnd = z
				apply.RequestLedgerRangeIdentity = hex.EncodeToString(ledgerIdentity[:])
			}
			p := bootstrapPrepare{Root: filepath.Join("/var/lib/vibedb/member", "group-0"), Distribution: string(roles[ri].distribution), Shard: string(roles[ri].shard), ClusterID: hex.EncodeToString(cluster[:]), ClusterIncarnation: hex.EncodeToString(incarnation[:]), TopologyRecoveryEpoch: 1, AllocationGeneration: 1, ShardIncarnation: hex.EncodeToString(roles[ri].group.ShardIncarnation[:]), GroupID: hex.EncodeToString(roles[ri].group.GroupID[:]), MemberID: uint64(mi + 1), StoreID: hex.EncodeToString(roles[ri].stores[mi][:]), Table: roles[ri].table, CreateTable: roles[ri].create, Authority: bootstrapAuthority{1, 1, 1, 1, 1, 1}, WAL: bootstrapWAL{"kubernetes-test-key", "/run/secrets/vibedb/wal-key-source", "development-only", raftstore.DefaultMaxFileBytes, raftstore.DefaultMaxRecordBytes, raftstore.DefaultMaxRecords, raftstore.DefaultMaxEntries, raftstore.DefaultMaxLiveBytes}, Apply: apply, Listeners: bootstrapListeners{"0.0.0.0:7411", "0.0.0.0:7511", "0.0.0.0:7611", "0.0.0.0:7711"}, TLS: bootstrapTLS{"/run/secrets/vibedb/" + certName, "/run/secrets/vibedb/" + keyName, "/run/secrets/vibedb/cluster-roots.pem", bootstrapOID, peerKeys[ri]}, AuthorizationPolicy: "/bootstrap/authorization-policy.vibejson", SplitControl: bootstrapSplit{4096, 64 << 20, grants, 8, 32 << 20}, Members: members}
			node := bootstrapNodePrepare{Root: "/var/lib/vibedb/member",
				NodeLog: bootstrapNodeLog{Format: 1, Path: "/var/lib/vibedb/member/node-log",
					KeyID: "kubernetes-test-key", WrappedKey: "development-only",
					KeyMaterialPath: "/run/secrets/vibedb/wal-key-source",
					Options:         raftstore.NodeStoreOptions{MaxGroups: 64}},
				CanonicalSourceSeeds: sourceSeeds, Groups: []bootstrapPrepare{p}}
			if ri == 0 {
				config, plan, planErr := bootstrapCatalogGenesisForMember(
					roles[ri], mi, state, catalogRaw, directoryRaw,
				)
				if planErr != nil {
					return nil, state, planErr
				}
				node.CatalogGenesis = &config
				manifests.putString(fmt.Sprintf("catalog-genesis-plan-catalog-%d.vibejson", mi), plan, bootstrapEntryBinary)
			}
			raw, e := vibejson.Marshal(&node)
			if e != nil {
				return nil, state, e
			}
			manifests.putString(fmt.Sprintf("%s-%d.vibejson", roles[ri].name, mi), raw, bootstrapEntryBinary)
		}
	}
	controlRaw, err := bootstrapReplicaControl(roles, state)
	if err != nil {
		return nil, state, err
	}
	manifests.putString("cluster.vibejson", catalogRaw, bootstrapEntryBinary)
	manifests.putString("initial-node-directory.vibejson", directoryRaw, bootstrapEntryBinary)
	gatewayConfig.putString("cluster.vibejson", catalogRaw, bootstrapEntryBinary)
	gatewayConfig.putString("authorization-policy.vibejson", policyRaw, bootstrapEntryBinary)
	gatewayConfig.putString("replica-control.vibejson", controlRaw, bootstrapEntryBinary)
	gatewayConfig.putString("initial-node-directory.vibejson", directoryRaw, bootstrapEntryBinary)
	manifests.putString("authorization-policy.vibejson", policyRaw, bootstrapEntryBinary)
	var out bytes.Buffer
	appendConfigMap(&out, c.Namespace, c.ManifestConfigMap, &manifests)
	appendSecret(&out, c.Namespace, c.TLSSecret, &shardSecret)
	appendConfigMap(&out, c.Namespace, c.GatewayConfigMap, &gatewayConfig)
	appendSecret(&out, c.Namespace, c.GatewayTLSSecret, &gatewaySecret)
	appendSecret(&out, c.Namespace, "vibedb-qualification-client-tls", &clientSecret)
	return out.Bytes(), state, nil
}

type bootstrapCert struct{ cert, key []byte }

func bootstrapCredentials(random io.Reader, now time.Time, domain rafttransport.TrustDomain, nodes []rafttransport.NodeID) ([]bootstrapCert, []byte, error) {
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	caKey, e := ecdsa.GenerateKey(elliptic.P256(), random)
	if e != nil {
		return nil, nil, e
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "vibedb kubernetes test CA"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(7 * 24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
	der, e := x509.CreateCertificate(random, tmpl, tmpl, &caKey.PublicKey, caKey)
	if e != nil {
		return nil, nil, e
	}
	ca, e := x509.ParseCertificate(der)
	if e != nil {
		return nil, nil, e
	}
	roots := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	result := make([]bootstrapCert, len(nodes))
	for i, node := range nodes {
		key, x := ecdsa.GenerateKey(elliptic.P256(), random)
		if x != nil {
			return nil, nil, x
		}
		ext, x := rafttransport.PeerIdentityExtension(oid, rafttransport.PeerIdentity{TrustDomain: domain, Node: node})
		if x != nil {
			return nil, nil, x
		}
		leaf := &x509.Certificate{SerialNumber: big.NewInt(int64(i + 2)), Subject: pkix.Name{CommonName: "vibedb kubernetes test identity"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(7 * 24 * time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, ExtraExtensions: []pkix.Extension{ext}}
		leafDER, x := x509.CreateCertificate(random, leaf, ca, &key.PublicKey, caKey)
		if x != nil {
			return nil, nil, x
		}
		keyDER, x := x509.MarshalECPrivateKey(key)
		if x != nil {
			return nil, nil, x
		}
		result[i] = bootstrapCert{append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), roots...), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})}
	}
	return result, roots, nil
}

func appendConfigMap(w *bytes.Buffer, ns, name string, data *bootstrapDataTable) {
	fmt.Fprintf(w, "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: %s, namespace: %s}\nbinaryData:\n", name, ns)
	appendBootstrapData(w, data)
}

func appendSecret(w *bytes.Buffer, ns, name string, data *bootstrapDataTable) {
	fmt.Fprintf(w, "apiVersion: v1\nkind: Secret\nmetadata: {name: %s, namespace: %s}\ntype: Opaque\ndata:\n", name, ns)
	appendBootstrapData(w, data)
}

func appendBootstrapData(w *bytes.Buffer, data *bootstrapDataTable) {
	var stack [32]bootstrapDataEntry
	for _, e := range data.appendSortedEntries(stack[:0]) {
		fmt.Fprintf(w, "  %s: %s\n", e.key, base64.StdEncoding.EncodeToString(e.val))
	}
	w.WriteString("---\n")
}
