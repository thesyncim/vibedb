//go:build !norepl

package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func TestDevTableDDLHasRealColumnsAndRejectsUnsafeInputs(t *testing.T) {
	name, primary, err := parseDevTableDDL(`CREATE TABLE employees (id TEXT PRIMARY KEY, name TEXT NOT NULL, score INTEGER NOT NULL)`)
	if err != nil || name != "employees" || len(primary) != 1 || primary[0] != "/id" {
		t.Fatalf("declaration: %s %s %v", name, primary, err)
	}
	for _, source := range []string{
		`CREATE TABLE documents (PRIMARY KEY (id))`,
		`CREATE TABLE "../escape" (PRIMARY KEY (id))`,
		`CREATE TABLE employees (PRIMARY KEY (id)); DELETE FROM documents`,
		`CREATE TABLE IF NOT EXISTS employees (PRIMARY KEY (id))`,
		`INSERT INTO employees VALUES ('x')`,
	} {
		if _, _, err := parseDevTableDDL(source); err == nil {
			t.Fatalf("accepted unsafe provisioning: %s", source)
		}
	}
}

func TestEnsureDevTablesThreadsNodeLogNestedDescendantRoots(t *testing.T) {
	for _, nodeLog := range []bool{true, false} {
		name := "node_log_false"
		wantDescendant := ""
		if nodeLog {
			name = "node_log_true"
			wantDescendant = "nested"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			identity := func(seed byte) string { return hex.EncodeToString(bytes.Repeat([]byte{seed}, 16)) }
			table := devTableProvision{
				Table:                 "events",
				PrimaryKeys:           []string{"/id"},
				CreateTable:           `CREATE TABLE events (id TEXT PRIMARY KEY, body TEXT)`,
				ProvisionBundleFormat: gateway.ReplicatedTableProvisionBundleFormat,
				GroupID:               identity(0x71),
				ShardIncarnation:      identity(0x72),
			}
			table.Distribution = "table-" + table.Table + "-" + table.GroupID[:12]
			group := raftmember.GroupKey{
				ClusterID:             [16]byte(bytes.Repeat([]byte{0x21}, 16)),
				ClusterIncarnation:    [16]byte(bytes.Repeat([]byte{0x22}, 16)),
				TopologyRecoveryEpoch: 1,
				GroupID:               [16]byte(bytes.Repeat([]byte{0x71}, 16)),
				ShardIncarnation:      [16]byte(bytes.Repeat([]byte{0x72}, 16)),
			}

			cluster := devClusterManifest{
				Format:      devClusterFormat,
				Nodes:       devClusterRF3,
				NodeLog:     nodeLog,
				DataMembers: make([]devClusterMember, devClusterRF3),
			}
			for i := 0; i < devClusterRF3; i++ {
				table.Stores[i] = identity(byte(0x81 + i))
				dataRoot := filepath.Join(root, fmt.Sprintf("data-member-%d", i+1))
				if err := os.MkdirAll(dataRoot, 0o700); err != nil {
					t.Fatal(err)
				}
				cluster.DataMembers[i] = devClusterMember{
					Member:        uint64(i + 1),
					Node:          identity(byte(0x91 + i)),
					Store:         identity(byte(0xa1 + i)),
					ServeManifest: filepath.Join(dataRoot, "serve-rf3.vibejson"),
					Peer:          fmt.Sprintf("127.0.0.1:%d", 8101+i),
					Native:        fmt.Sprintf("127.0.0.1:%d", 8201+i),
					Control:       fmt.Sprintf("127.0.0.1:%d", 8301+i),
				}
			}

			authority := clusterdriver.ReplicatedAuthorityProfile{
				ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1,
				SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1,
			}
			for i, dm := range cluster.DataMembers {
				// Write template prepare-data-member-N.vibejson read by prepareDevTable.
				basePrep := devPrepareManifest{
					Root:                  filepath.Dir(dm.ServeManifest),
					Distribution:          "data",
					Shard:                 "all",
					ClusterID:             hex.EncodeToString(group.ClusterID[:]),
					ClusterIncarnation:    hex.EncodeToString(group.ClusterIncarnation[:]),
					TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
					AllocationGeneration:  1,
					ShardIncarnation:      identity(0xb1),
					GroupID:               identity(0xb2),
					MemberID:              dm.Member,
					StoreID:               dm.Store,
					Table:                 "documents",
					CreateTable:           `CREATE TABLE documents (id TEXT PRIMARY KEY)`,
					Authority: devPrepareAuthority{
						ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1,
						SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1,
					},
					Apply: devPrepareApplyProfile([]string{"/id"}, [32]byte{}),
				}
				for _, peer := range cluster.DataMembers {
					basePrep.Members = append(basePrep.Members, devPrepareMember{MemberID: peer.Member, NodeID: peer.Node, PeerAddress: peer.Peer})
				}
				prepRaw, err := vibejson.Marshal(&basePrep)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(root, fmt.Sprintf("prepare-data-member-%d.vibejson", i+1)), prepRaw, 0o600); err != nil {
					t.Fatal(err)
				}

				// Prepare real member store for the table group so prepareDevTable skips external CLI.
				tableRoot := filepath.Join(root, fmt.Sprintf("%s-member-%d", table.artifactStem(), i+1))
				if err := os.MkdirAll(tableRoot, 0o700); err != nil {
					t.Fatal(err)
				}
				storeID, err := decodeDev16(table.Stores[i])
				if err != nil {
					t.Fatal(err)
				}
				key := raftstore.Key{ID: "dev-table-key", Wrapped: []byte("opaque")}
				for k := range key.Material {
					key.Material[k] = byte(k + i + 1)
				}
				bootstrap := rf3testfixture.InitialBootstrap([]uint64{1, 2, 3})
				bootstrap.TopologyRecoveryEpoch = group.TopologyRecoveryEpoch
				prepared, err := rf3testfixture.PrepareMember(rf3testfixture.MemberOptions{
					Root: tableRoot, Table: table.Table, CreateTable: table.CreateTable,
					Identity: raftstore.Identity{
						ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
						Distribution: table.Distribution, Shard: "all", AllocationGeneration: 1,
						ShardIncarnation: group.ShardIncarnation, GroupID: group.GroupID,
						MemberID: dm.Member, StoreID: storeID,
					},
					Key: key, WAL: minimumDevTestWALOptions(), Bootstrap: bootstrap, Authority: authority,
					Apply: clusterdriver.ReplicatedApplyOptions{
						MaxSessions: 128, RetryWindow: 8,
						TxnLimits: durable.TxnLimits{MaxTables: 16, MaxDocuments: 4096, MaxBytes: 384 << 20},
						Placement: clusterdriver.ReplicatedPlacementProfile{
							Format: clusterdriver.ReplicatedPlacementProfileFormat, ShardKeys: table.PrimaryKeys,
							TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
							Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
						},
					},
				})
				if errors.Is(err, storeio.ErrStrictAllocationUnsupported) || errors.Is(err, raftstore.ErrPlatformUnsupported) {
					t.Skipf("RF3 strict durable allocation unsupported: %v", err)
				}
				if err != nil {
					t.Fatal(err)
				}
				baseRaw, baseErr := vibejson.Marshal(&prepared.Base)
				applyRaw, applyErr := vibejson.Marshal(&prepared.ApplyIdentity)
				if err := errors.Join(baseErr, applyErr, prepared.Close()); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(tableRoot, "sql-identity.vibejson"), baseRaw, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(tableRoot, "apply-identity.vibejson"), applyRaw, 0o600); err != nil {
					t.Fatal(err)
				}
				serveObj := map[string]any{
					"listeners":            map[string]any{"peer": dm.Peer},
					"tls":                  map[string]any{"cert": "c"},
					"authorization_policy": map[string]any{"path": "p"},
					"replica_control":      map[string]any{"path": "r"},
					"read_authority":       map[string]any{"mode": "lease"},
					"wal":                  map[string]any{"path": "w"},
					"sql":                  map[string]any{"path": "s"},
					"route":                map[string]any{"group": table.GroupID},
					"members":              []any{1, 2, 3},
					"split_control": map[string]any{
						"journal_path":   "j",
						"max_records":    16,
						"max_file_bytes": 1024,
						"grants":         []any{},
						"child_registry": map[string]any{"max_operations": 8},
					},
				}
				serveRaw, err := json.Marshal(serveObj)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(dm.ServeManifest, serveRaw, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(tableRoot, "serve-rf3.vibejson"), serveRaw, 0o600); err != nil {
					t.Fatal(err)
				}
			}

			inv := devTableInventory{Tables: []devTableProvision{table}}
			invRaw, err := vibejson.Marshal(&inv)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, "tables.vibejson"), invRaw, 0o600); err != nil {
				t.Fatal(err)
			}

			// First pass builds the split-source bundle.
			if err := ensureDevTables(root, "", &cluster, "", nil); err != nil {
				t.Fatalf("ensureDevTables (initial): %v", err)
			}
			bundlePath := filepath.Join(root, table.artifactStem()+devTableProvisionBundleSuffix)
			bundleRaw, err := os.ReadFile(bundlePath)
			if err != nil {
				t.Fatalf("read split-source bundle: %v", err)
			}
			_, sourceRaw, err := gateway.OpenReplicatedTableProvisionBundle(bundleRaw)
			if err != nil {
				t.Fatalf("OpenReplicatedTableProvisionBundle: %v", err)
			}
			var source devReplicaSplitSource
			if err := vibejson.Unmarshal(sourceRaw, &source); err != nil {
				t.Fatalf("unmarshal split source: %v", err)
			}
			if source.DescendantRoots != wantDescendant {
				t.Fatalf("source.DescendantRoots = %q, want %q (NodeLog=%t)", source.DescendantRoots, wantDescendant, nodeLog)
			}

			// Second pass validates the retained bundle against cluster.NodeLog.
			if err := ensureDevTables(root, "", &cluster, "", nil); err != nil {
				t.Fatalf("ensureDevTables (restart validation): %v", err)
			}

			// Flipping NodeLog without rebuilding must fail closed during validation.
			flipped := cluster
			flipped.NodeLog = !cluster.NodeLog
			if err := ensureDevTables(root, "", &flipped, "", nil); err == nil {
				t.Fatalf("ensureDevTables accepted bundle with mismatched NodeLog=%t", flipped.NodeLog)
			}
		})
	}
}
