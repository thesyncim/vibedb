//go:build !norepl

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hotshard"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

func TestDevPhysicalPlacementIsDeterministicAndCoversSixNodes(t *testing.T) {
	placements := [3][]int{}
	seen := make(map[int]bool)
	for group := range placements {
		placements[group] = devPhysicalPlacement(devClusterPhysicalNodes6, group)
		if len(placements[group]) != devClusterRF3 {
			t.Fatalf("group %d placement=%v", group, placements[group])
		}
		for _, node := range placements[group] {
			seen[node] = true
		}
	}
	if len(seen) != devClusterPhysicalNodes6 {
		t.Fatalf("placement union=%v, want every physical node", seen)
	}
	if placements[0][2] != placements[1][0] || placements[1][2] != placements[2][0] {
		t.Fatalf("placements do not overlap deterministically: %v", placements)
	}
	for group := range placements {
		again := devPhysicalPlacement(devClusterPhysicalNodes6, group)
		for index := range again {
			if again[index] != placements[group][index] {
				t.Fatalf("group %d changed from %v to %v", group, placements[group], again)
			}
		}
	}
}

func TestDevNodeRuntimeManifestOrderRoundTripsAllBootstrapFields(t *testing.T) {
	var fields devManifestFieldMap
	fields.set("node_log", json.RawMessage(`{}`))
	fields.set("node_incarnation", json.RawMessage(`1`))
	fields.set("listeners", json.RawMessage(`{}`))
	fields.set("tls", json.RawMessage(`{}`))
	fields.set("authorization_policy", json.RawMessage(`"policy"`))
	fields.set("bootstrap_gateway_seeds", json.RawMessage(`[]`))
	fields.set("canonical_source_seeds", json.RawMessage(`[]`))
	fields.set("replica_control", json.RawMessage(`{}`))
	fields.set("split_control", json.RawMessage(`{}`))
	fields.set("catalog_genesis", json.RawMessage(`{}`))
	fields.set("read_authority", json.RawMessage(`{}`))
	fields.set("gateway", json.RawMessage(`{}`))
	fields.set("groups", json.RawMessage(`[]`))
	raw, err := orderedDevManifestObject(fields, devNodeRuntimeManifestOrder(fields))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"node_log":{},"node_incarnation":1,"listeners":{},"tls":{},"authorization_policy":"policy","bootstrap_gateway_seeds":[],"canonical_source_seeds":[],"replica_control":{},"split_control":{},"catalog_genesis":{},"read_authority":{},"gateway":{},"groups":[]}`
	if string(raw) != want {
		t.Fatalf("canonical runtime order=%s, want %s", raw, want)
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(raw, &decoded); err != nil || len(decoded) != fields.len() {
		t.Fatalf("runtime manifest roundtrip fields=%d err=%v", len(decoded), err)
	}
	fields.iterate(func(key []byte, value json.RawMessage) bool {
		if !bytes.Equal(decoded[string(key)], value) {
			t.Fatalf("runtime field %q changed: %s != %s", key, decoded[string(key)], value)
		}
		return true
	})
	var processFields devManifestFieldMap
	processFields.set("listeners", json.RawMessage(`{}`))
	processFields.set("tls", json.RawMessage(`{}`))
	processFields.set("authorization_policy", json.RawMessage(`"policy"`))
	processFields.set("replica_control", json.RawMessage(`{}`))
	processFields.set("split_control", json.RawMessage(`{}`))
	processFields.set("groups", json.RawMessage(`[]`))
	processRaw, err := orderedDevManifestObject(processFields, devNodeRuntimeManifestOrder(processFields))
	if err != nil || string(processRaw) != `{"listeners":{},"tls":{},"authorization_policy":"policy","replica_control":{},"split_control":{},"groups":[]}` {
		t.Fatalf("group process order=%s err=%v", processRaw, err)
	}
}

func TestInitializeDevPhysicalClusterPersistsPerFrontendGatewayConfig(t *testing.T) {
	for _, physical := range []int{devClusterPhysicalNodes3, devClusterPhysicalNodes6} {
		t.Run(filepath.Base(filepath.Join("nodes", string(rune('0'+physical)))), func(t *testing.T) {
			root := t.TempDir()
			manifest, err := initializeDevCluster(devClusterOptions{root: root, replicas: devClusterRF3, physicalNodes: physical, shardBinary: "/usr/bin/true"}, filepath.Join(root, "cluster.vibejson"))
			if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("initialize physical=%d error=%v", physical, err)
			}
			if manifest.PhysicalNodes != uint8(physical) || len(manifest.NodeManifests) != physical || !validDevManifest(manifest, root) {
				t.Fatalf("invalid physical manifest=%+v", manifest)
			}
			seenGateway := make(map[string]bool)
			seenSession := make(map[string]bool)
			for index, node := range manifest.NodeManifests {
				if len(node.Groups) == 0 || node.ServeManifest != filepath.Join(root, "node-"+itoa(index+1), "serve-rf3.vibejson") {
					t.Fatalf("node %d inventory=%+v", index, node)
				}
				raw, readErr := os.ReadFile(filepath.Join(root, "node-"+itoa(index+1)) + ".prepare-node.vibejson")
				if readErr != nil {
					t.Fatal(readErr)
				}
				var input devPrepareNodeManifest
				if unmarshalErr := vibejson.Unmarshal(raw, &input); unmarshalErr != nil || input.Gateway == nil {
					t.Fatalf("node %d input gateway=%+v err=%v", index, input.Gateway, unmarshalErr)
				}
				if input.Gateway.CatalogClientID == node.Node || input.Gateway.CatalogClientID == "" || seenGateway[input.Gateway.CatalogClientID] {
					t.Fatalf("node %d gateway identity=%q", index, input.Gateway.CatalogClientID)
				}
				seenGateway[input.Gateway.CatalogClientID] = true
				if input.Gateway.CatalogSessionJournal == "" || seenSession[input.Gateway.CatalogSessionJournal] {
					t.Fatalf("node %d session journal=%q", index, input.Gateway.CatalogSessionJournal)
				}
				seenSession[input.Gateway.CatalogSessionJournal] = true
				if input.Gateway.TLS.Certificate == node.Certificate || input.Gateway.TLS.Certificate == "" {
					t.Fatalf("node %d reused storage TLS certificate", index)
				}
				canonical, marshalErr := vibejson.Marshal(&input)
				if marshalErr != nil || string(canonical) != string(raw) {
					t.Fatalf("node %d input not canonical: %v", index, marshalErr)
				}
			}
		})
	}
}

func itoa(value int) string {
	const digits = "0123456789"
	if value == 0 {
		return "0"
	}
	result := make([]byte, 0, 3)
	for value > 0 {
		result = append([]byte{digits[value%10]}, result...)
		value /= 10
	}
	return string(result)
}

func TestDevClusterSupervisorLockRetainsOneInode(t *testing.T) {
	root := t.TempDir()
	unlock, err := lockDevCluster(root)
	if err != nil {
		t.Fatal(err)
	}
	first, err := os.Stat(filepath.Join(root, devClusterLockName))
	if err != nil {
		t.Fatal(err)
	}
	if competing, err := lockDevCluster(root); !errors.Is(err, storeio.ErrWriterLocked) {
		if competing != nil {
			competing()
		}
		t.Fatalf("competing supervisor error=%v", err)
	}
	unlock()
	unlock, err = lockDevCluster(root)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	second, err := os.Stat(filepath.Join(root, devClusterLockName))
	if err != nil || !os.SameFile(first, second) {
		t.Fatalf("lock inode replaced: %v", err)
	}
}

func TestDevPhysicalPGEndpointsAreExplicitAndUnambiguous(t *testing.T) {
	for _, tc := range []struct {
		single, multiple string
		physical         int
	}{
		{"127.0.0.1:5000", "127.0.0.1:5001,127.0.0.1:5002,127.0.0.1:5003", 3},
		{"", "127.0.0.1:5001,127.0.0.1:5002", 3},
		{"", "127.0.0.1:5001,127.0.0.1:5001,127.0.0.1:5003", 3},
		{"", "127.0.0.1:5001,,127.0.0.1:5003", 3},
		{"0.0.0.0:5001", "", 3},
		{"127.0.0.1:05001", "", 3},
	} {
		if _, err := devPhysicalPGListens(tc.single, tc.multiple, 3, tc.physical); err == nil {
			t.Fatalf("accepted endpoints %+v", tc)
		}
	}
	if values, err := devPhysicalPGListens("", "127.0.0.1:5001,[::1]:5002,127.0.0.2:5003", 3, 3); err != nil || len(values) != 3 {
		t.Fatalf("valid explicit endpoints: %v %v", values, err)
	}
}

func TestDevPhysicalMetricsEndpointsAreExplicitAndUnambiguous(t *testing.T) {
	for _, tc := range []struct {
		value              string
		replicas, physical int
	}{
		{"127.0.0.1:9001,127.0.0.1:9002", 3, 3},
		{"127.0.0.1:9001,127.0.0.1:9001,127.0.0.1:9003", 3, 3},
		{"127.0.0.1:9001,,127.0.0.1:9003", 3, 3},
		{"0.0.0.0:9001,127.0.0.1:9002,127.0.0.1:9003", 3, 3},
		{"127.0.0.1:09001,127.0.0.1:9002,127.0.0.1:9003", 3, 3},
		{"127.0.0.1:9001", 1, 0},
	} {
		if _, err := devPhysicalMetricsListens(tc.value, tc.replicas, tc.physical); err == nil {
			t.Fatalf("accepted metrics endpoints %+v", tc)
		}
	}
	if values, err := devPhysicalMetricsListens("", 1, 0); err != nil || values != nil {
		t.Fatalf("omitted metrics endpoints: %v %v", values, err)
	}
	if values, err := devPhysicalMetricsListens("127.0.0.1:9001,[::1]:9002,127.0.0.2:9003", 3, 3); err != nil || len(values) != 3 {
		t.Fatalf("valid metrics endpoints: %v %v", values, err)
	}
}

func TestDevPhysicalPlannedPlacementAndCapacity(t *testing.T) {
	for _, physical := range []int{3, 6} {
		t.Run(fmt.Sprint(physical), func(t *testing.T) {
			root := t.TempDir()
			cluster, err := initializeDevPhysicalCluster(devClusterOptions{root: root, replicas: 3, physicalNodes: physical, shardBinary: "/usr/bin/true"}, filepath.Join(root, "cluster.vibejson"))
			if !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(cluster.HotShardCapacity)
			if err != nil {
				t.Fatal(err)
			}
			capacity, err := hotshard.OpenStaticCapacityConfig(raw)
			if err != nil || len(capacity.Nodes) != physical {
				t.Fatalf("capacity nodes=%d error=%v", len(capacity.Nodes), err)
			}
			var inventory devTableInventory
			seen := map[string]bool{}
			for ordinal := range 3 {
				table, err := planDevPhysicalTable(cluster, devTableProvision{Table: fmt.Sprintf("table_%d", ordinal), PrimaryKeys: []string{"/id"}, CreateTable: fmt.Sprintf("CREATE TABLE table_%d (PRIMARY KEY (id))", ordinal)}, uint64(ordinal))
				if err != nil {
					t.Fatal(err)
				}
				inventory.Tables = append(inventory.Tables, table)
				inventory.NextPlacement++
				if err := cluster.reservePhysicalTablePlans(inventory); err != nil {
					t.Fatal(err)
				}
				for _, target := range table.PhysicalNodes {
					known := map[string]bool{}
					for _, role := range [][]devClusterMember{cluster.Members, cluster.LedgerMembers, cluster.DataMembers} {
						hosted := false
						for _, member := range role {
							hosted = hosted || member.Node == target
						}
						if hosted {
							for _, member := range role {
								known[member.Node] = true
							}
						}
					}
					for _, peer := range table.PhysicalNodes {
						if !known[peer] {
							t.Fatalf("placement gives node %s an unregistered Raft peer %s", target, peer)
						}
					}
				}
				for _, node := range table.PhysicalNodes {
					seen[node] = true
				}
			}
			if len(seen) != physical {
				t.Fatalf("table placement covers %d physical nodes, want %d", len(seen), physical)
			}
			bad := inventory
			bad.Tables = append([]devTableProvision(nil), inventory.Tables...)
			bad.Tables[0].GroupRoots[0] = bad.Tables[0].GroupRoots[1]
			if err := cluster.reservePhysicalTablePlans(bad); err == nil {
				t.Fatal("accepted a substituted physical root")
			}
			for index := range cluster.NodeManifests {
				node := &cluster.NodeManifests[index]
				for len(node.Groups) < devPhysicalMaxGroups {
					node.Groups = append(node.Groups, filepath.Join(filepath.Dir(node.ServeManifest), fmt.Sprintf("group-%d", len(node.Groups))))
				}
			}
			before, _ := vibejson.Marshal(&cluster)
			if _, err := planDevPhysicalTable(cluster, devTableProvision{Table: "full", PrimaryKeys: []string{"/id"}, CreateTable: "CREATE TABLE full (PRIMARY KEY (id))"}, inventory.NextPlacement); err == nil {
				t.Fatal("accepted group above per-node capacity")
			}
			after, _ := vibejson.Marshal(&cluster)
			if !bytes.Equal(before, after) {
				t.Fatal("capacity rejection changed cluster inventory")
			}
		})
	}
}

func TestDevPhysicalCatalogRoutesBindPhysicalAddressesAcrossRoleAliases(t *testing.T) {
	for _, physical := range []int{devClusterPhysicalNodes3, devClusterPhysicalNodes6} {
		t.Run(fmt.Sprint(physical), func(t *testing.T) {
			snapshot, records := devPhysicalAliasCatalogFixture(t, physical)
			byNode := make(map[rafttransport.NodeID]gateway.NodeRecord, len(records))
			for _, record := range records {
				byNode[record.NodeID] = record
			}
			aliases := 0
			for _, descriptor := range snapshot.ReplicatedShardDescriptors() {
				route, ok := snapshot.ResolveReplicatedRoute(descriptor.Distribution, descriptor.Shard, nil)
				if !ok {
					t.Fatalf("resolve %s/%s", descriptor.Distribution, descriptor.Shard)
				}
				for _, replica := range route.Replicas {
					record, found := byNode[replica.Node]
					if !found || record.Incarnation != replica.NodeIncarnation ||
						record.DataAddress != replica.DataAddress || record.NativeAddress != replica.Address ||
						record.ControlAddress != replica.ControlAddress {
						t.Fatalf("%s/%s replica=%+v physical-record=%+v", descriptor.Distribution, descriptor.Shard, replica, record)
					}
					if replica.Endpoint != string(record.DataEndpoint) || replica.NativeEndpoint != string(record.NativeEndpoint) ||
						replica.ControlEndpoint != string(record.ControlEndpoint) {
						aliases++
					}
				}
			}
			if aliases == 0 {
				t.Fatal("catalog role routes did not exercise distinct role-handle aliases")
			}
		})
	}
}

func devPhysicalAliasCatalogFixture(t *testing.T, physical int) (*gateway.Snapshot, []gateway.NodeRecord) {
	t.Helper()
	if physical != devClusterPhysicalNodes3 && physical != devClusterPhysicalNodes6 {
		t.Fatalf("unsupported physical fixture size %d", physical)
	}
	base, dataBase, groups := testDevCatalogSnapshot(t)
	_ = base
	roleNames := []string{"catalog", "ledger", "data"}
	placements := [][]int{{0, 1, 2}, {0, 1, 2}, {0, 1, 2}}
	if physical == devClusterPhysicalNodes6 {
		placements = [][]int{{0, 1, 2}, {2, 3, 4}, {4, 5, 0}}
	}
	endpoints := make(map[distribution.EndpointID]string, len(roleNames)*devClusterRF3*3)
	physicalAddresses := make([][3]string, physical)
	for index := range physicalAddresses {
		physicalAddresses[index] = [3]string{
			fmt.Sprintf("127.0.0.1:%d", 7001+index), fmt.Sprintf("127.0.0.1:%d", 7101+index),
			fmt.Sprintf("127.0.0.1:%d", 7201+index),
		}
	}
	routes := make([]devPreparedRoute, len(roleNames))
	for roleIndex, role := range roleNames {
		route := devPreparedRoute{
			leaders: make([]distribution.EndpointID, devClusterRF3), replicas: make([]gateway.ReplicatedReplicaDescriptor, devClusterRF3),
			digest: [32]byte{byte(0x31 + roleIndex)}, applyDigest: [32]byte{byte(0x41 + roleIndex)},
			logicalSchemaDigest: replication.Digest{byte(0x51 + roleIndex)}, schemaGeneration: 1,
		}
		for ordinal, physicalIndex := range placements[roleIndex] {
			prefix := fmt.Sprintf("%s-member-%d", role, ordinal+1)
			dataEndpoint := distribution.EndpointID(prefix)
			nativeEndpoint := distribution.EndpointID(prefix + "-native")
			controlEndpoint := distribution.EndpointID(prefix + "-control")
			endpointSet := []distribution.EndpointID{dataEndpoint, nativeEndpoint, controlEndpoint}
			for lane, endpoint := range endpointSet {
				endpoints[endpoint] = physicalAddresses[physicalIndex][lane]
			}
			route.leaders[ordinal] = dataEndpoint
			route.replicas[ordinal] = gateway.ReplicatedReplicaDescriptor{
				Member: uint64(ordinal + 1), Node: rafttransport.NodeID{byte(physicalIndex + 1)},
				StoreID: [16]byte{byte(0x61 + roleIndex*devClusterRF3 + ordinal)}, NodeIncarnation: 1,
				Endpoint: dataEndpoint, NativeEndpoint: nativeEndpoint, ControlEndpoint: controlEndpoint,
			}
		}
		routes[roleIndex] = route
	}
	routes[2].table = dataBase.table
	routes[2].digest = dataBase.digest
	routes[2].applyDigest = dataBase.applyDigest
	routes[2].logicalSchemaDigest = dataBase.logicalSchemaDigest
	routes[2].schemaGeneration = dataBase.schemaGeneration
	snapshot, err := newDevCatalogSnapshot(endpoints, groups[0], groups[1], groups[2], routes[0], routes[1], routes[2])
	if err != nil {
		t.Fatal(err)
	}
	records := make([]gateway.NodeRecord, physical)
	for index := range records {
		firstRole := 0
		if physical == devClusterPhysicalNodes6 {
			firstRole = 2
			for roleIndex, placement := range placements {
				for _, physicalIndex := range placement {
					if physicalIndex == index {
						firstRole = roleIndex
						break
					}
				}
				if firstRole == roleIndex {
					break
				}
			}
		}
		prefix := fmt.Sprintf("%s-member-%d", roleNames[firstRole], index+1)
		records[index] = gateway.NodeRecord{
			NodeID: rafttransport.NodeID{byte(index + 1)}, Incarnation: 1, ServiceKeyDigest: replication.Digest{byte(0x90 + index)},
			DataEndpoint: distribution.EndpointID(prefix), NativeEndpoint: distribution.EndpointID(prefix + "-native"),
			ControlEndpoint: distribution.EndpointID(prefix + "-control"), DataAddress: physicalAddresses[index][0],
			NativeAddress: physicalAddresses[index][1], ControlAddress: physicalAddresses[index][2], FailureDomain: fmt.Sprintf("dev-%d", index+1),
			Roles: gateway.NodeRoleStorage | gateway.NodeRoleCatalog, Lifecycle: gateway.NodeActive, Revision: 1, CatalogGeneration: 1,
		}
		if !records[index].Valid() {
			t.Fatalf("invalid physical record %d: %+v", index, records[index])
		}
	}
	return snapshot, records
}

// This opt-in test invokes the shipped Linux preparer, including its strict
// gateway parser and real NodeStore creation. It exercises recovery at the
// durable inventory boundary and after a partially prepared RF3 group.
func TestDevPhysicalRealPreparationRecoversExactPlans(t *testing.T) {
	binary := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if binary == "" {
		t.Skip("set VIBEDB_PHYSICAL_TEST_SHARD_BINARY to a real Linux vibedb-shard binary")
	}
	if runtime.GOOS != "linux" {
		t.Fatal("real physical preparation requires Linux")
	}
	for _, physical := range []int{3, 6} {
		t.Run(fmt.Sprint(physical), func(t *testing.T) {
			root := t.TempDir()
			options := devClusterOptions{root: root, replicas: 3, physicalNodes: physical, shardBinary: binary}
			cluster, err := ensureDevCluster(options)
			if err != nil {
				t.Fatal(err)
			}
			initial := make(map[string][]byte)
			gatewayBytes := make(map[string][]byte)
			for index, node := range cluster.NodeManifests {
				raw, err := os.ReadFile(node.ServeManifest)
				if err != nil {
					t.Fatal(err)
				}
				initial[node.ServeManifest] = raw
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(raw, &fields); err != nil {
					t.Fatal(err)
				}
				gatewayBytes[node.ServeManifest] = fields["gateway"]
				controlRaw, err := os.ReadFile(devPhysicalControlPath(cluster, index))
				if err != nil {
					t.Fatal(err)
				}
				var control devReplicaControlManifest
				if err := vibejson.Unmarshal(controlRaw, &control); err != nil || control.LocalGateway.Node != node.GatewayNode || len(control.GatewayEndpoints) != physical || len(control.ShardEndpoints) != physical {
					t.Fatalf("node control inventory: %+v %v", control, err)
				}
			}
			// A command wrapper fails before member two. The failure is
			// observed, so the unfinished table is discarded: the plan, the
			// prepared member root and the reserved node groups all go, and
			// restart and the next CREATE TABLE start from the prior state.
			wrapper := filepath.Join(t.TempDir(), "fail-second-member")
			script := "#!/bin/sh\ncase \"$3\" in *member-2.vibejson) exit 79;; esac\nexec '" + strings.ReplaceAll(binary, "'", "'\\''") + "' \"$@\"\n"
			if err := os.WriteFile(wrapper, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			schema := filepath.Join(root, "test-table.sql")
			if err := os.WriteFile(schema, []byte("CREATE TABLE recover_alpha (value TEXT, PRIMARY KEY (id))"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := ensureDevTables(root, wrapper, &cluster, schema, nil); err == nil {
				t.Fatal("injected member preparation failure did not fail")
			}
			inventoryPath := filepath.Join(root, "tables.vibejson")
			discarded, err := os.ReadFile(inventoryPath)
			if err != nil {
				t.Fatal(err)
			}
			var inventory devTableInventory
			if err := vibejson.Unmarshal(discarded, &inventory); err != nil || len(inventory.Tables) != 0 || inventory.NextPlacement != 0 {
				t.Fatalf("failed preparation left a durable plan: %+v %v", inventory, err)
			}
			for _, node := range cluster.NodeManifests {
				raw, err := os.ReadFile(node.ServeManifest)
				if err != nil || !bytes.Equal(raw, initial[node.ServeManifest]) {
					t.Fatalf("failed preparation left node %s serving manifest changed: %v", node.Node, err)
				}
				next := filepath.Join(filepath.Dir(node.ServeManifest), fmt.Sprintf("group-%d", len(node.Groups)))
				if _, err := os.Stat(next); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("failed preparation left a member root on %s: %v", node.Node, err)
				}
			}
			cluster, err = ensureDevCluster(options)
			if err != nil {
				t.Fatal("physical restart failed", err)
			}
			if err := ensureDevTables(root, binary, &cluster, "", nil); err != nil {
				t.Fatal("restart after a failed preparation failed", err)
			}
			if err := ensureDevTables(root, binary, &cluster, schema, nil); err != nil {
				t.Fatal("CREATE TABLE after a failed preparation failed", err)
			}
			planned, err := os.ReadFile(inventoryPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := vibejson.Unmarshal(planned, &inventory); err != nil || len(inventory.Tables) != 1 || inventory.Tables[0].PlacementOrdinal != 0 {
				t.Fatalf("table plan after the discarded attempt: %+v %v", inventory, err)
			}
			if inventory.Tables[0].ProvisionBundleFormat != gateway.ReplicatedTableProvisionBundleFormat {
				t.Fatalf("new plan did not persist mandatory bundle marker: %d", inventory.Tables[0].ProvisionBundleFormat)
			}
			cluster, err = ensureDevCluster(options)
			if err != nil {
				t.Fatal("physical restart failed", err)
			}
			if err := ensureDevTables(root, binary, &cluster, "", nil); err != nil {
				t.Fatal("resume failed", err)
			}
			after, err := os.ReadFile(inventoryPath)
			if err != nil || !bytes.Equal(planned, after) {
				t.Fatalf("restart replaced the planned identities: %v", err)
			}
			alpha := inventory.Tables[0]
			alphaFragmentPath := filepath.Join(root, alpha.artifactStem()+"-catalog.vibejson")
			alphaBundlePath := filepath.Join(root, alpha.artifactStem()+devTableProvisionBundleSuffix)
			alphaFragment, err := os.ReadFile(alphaFragmentPath)
			if err != nil {
				t.Fatal(err)
			}
			alphaBundle, err := os.ReadFile(alphaBundlePath)
			if err != nil {
				t.Fatal(err)
			}
			// The mandatory marker prevents an interrupted new plan from being
			// treated as a legacy fragment-only table. A present fragment with a
			// missing bundle may recover only by rebuilding the exact source from
			// its durable preparation witnesses; the retained bytes must remain
			// unchanged.
			if err := os.Remove(alphaBundlePath); err != nil {
				t.Fatal(err)
			}
			if err := ensureDevTables(root, binary, &cluster, "", nil); err != nil {
				t.Fatalf("exact bundle recovery from durable witnesses: %v", err)
			}
			retainedFragment, readErr := os.ReadFile(alphaFragmentPath)
			if readErr != nil || !bytes.Equal(retainedFragment, alphaFragment) {
				t.Fatalf("missing-bundle recovery changed the retained fragment: %v", readErr)
			}
			rebuiltBundle, readErr := os.ReadFile(alphaBundlePath)
			if readErr != nil || !bytes.Equal(rebuiltBundle, alphaBundle) {
				t.Fatalf("missing-bundle recovery changed the exact bundle: %v", readErr)
			}
			// Conversely, a complete immutable bundle can reconstruct only its
			// exact native fragment. This exercises the restart path after the
			// fragment write but before bundle publication was completed.
			if err := os.Remove(alphaFragmentPath); err != nil {
				t.Fatal(err)
			}
			if err := ensureDevTables(root, binary, &cluster, "", nil); err != nil {
				t.Fatalf("bundle-backed fragment recovery: %v", err)
			}
			restoredFragment, err := os.ReadFile(alphaFragmentPath)
			if err != nil || !bytes.Equal(restoredFragment, alphaFragment) {
				t.Fatalf("bundle-backed fragment recovery changed bytes: %v", err)
			}
			retainedBundle, err := os.ReadFile(alphaBundlePath)
			if err != nil || !bytes.Equal(retainedBundle, alphaBundle) {
				t.Fatalf("bundle-backed fragment recovery changed bundle: %v", err)
			}
			alphaMembers, alphaGroup, err := devPhysicalTableMembers(cluster, alpha)
			if err != nil {
				t.Fatal(err)
			}
			// Hold the exact SQL writer locks a live serve-node owns. The next
			// CREATE must validate alpha's completed proof without reopening it.
			for _, member := range alphaMembers {
				lock, err := os.OpenFile(filepath.Join(member.GroupRoot, "member.vdb.lock"), os.O_RDWR, 0o600)
				if err != nil {
					t.Fatal(err)
				}
				if err := storeio.LockWriter(lock); err != nil {
					lock.Close()
					t.Fatal(err)
				}
				t.Cleanup(func() {
					storeio.UnlockWriter(lock)
					lock.Close()
				})
			}
			if _, err := buildDevPhysicalTableProvision(alpha, alphaMembers, alphaGroup, false); !errors.Is(err, storeio.ErrWriterLocked) {
				t.Fatalf("cold validation did not observe the live writer lock: %v", err)
			}
			foreignIdentity, err := os.ReadFile(filepath.Join(alpha.GroupRoots[1], "sql-identity.vibejson"))
			if err != nil {
				t.Fatal(err)
			}
			for _, mismatch := range []struct {
				name, path string
				replace    func([]byte) []byte
			}{
				{"fragment_schema", filepath.Join(root, alpha.artifactStem()+"-catalog.vibejson"), func(raw []byte) []byte {
					return bytes.ReplaceAll(raw, []byte("value TEXT"), []byte("value INTEGER"))
				}},
				{"preparation", filepath.Join(root, "prepare-"+alpha.artifactStem()+"-member-1.vibejson"), func(raw []byte) []byte {
					return bytes.ReplaceAll(raw, []byte(alpha.Stores[0]), []byte(alpha.Stores[1]))
				}},
				{"store_binding", filepath.Join(alpha.GroupRoots[0], "sql-identity.vibejson"), func([]byte) []byte {
					return foreignIdentity
				}},
				{"apply_identity", filepath.Join(alpha.GroupRoots[0], "apply-identity.vibejson"), func([]byte) []byte {
					return []byte("{}")
				}},
				{"bundle_template", filepath.Join(root, alpha.artifactStem()+devTableProvisionBundleSuffix), func(raw []byte) []byte {
					return bytes.Replace(raw, []byte(`\"max_sessions\":128`), []byte(`\"max_sessions\":129`), 1)
				}},
			} {
				t.Run(mismatch.name, func(t *testing.T) {
					original, err := os.ReadFile(mismatch.path)
					if err != nil {
						t.Fatal(err)
					}
					changed := mismatch.replace(original)
					if bytes.Equal(changed, original) {
						t.Fatal("mismatch did not change the retained proof")
					}
					if err := os.WriteFile(mismatch.path, changed, 0o600); err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						if err := os.WriteFile(mismatch.path, original, 0o600); err != nil {
							t.Fatal(err)
						}
					})
					if err := ensureDevTables(root, binary, &cluster, "", nil); err == nil {
						t.Fatal("accepted a substituted completed preparation witness")
					}
					retained, err := os.ReadFile(mismatch.path)
					if err != nil || !bytes.Equal(retained, changed) {
						t.Fatalf("repaired a mismatched completed witness: %v", err)
					}
				})
			}
			for _, name := range []string{"recover_beta", "recover_gamma"} {
				if err := os.WriteFile(schema, []byte("CREATE TABLE "+name+" (value TEXT, PRIMARY KEY (id))"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := ensureDevTables(root, binary, &cluster, schema, nil); err != nil {
					t.Fatal(err)
				}
			}
			raw, err := os.ReadFile(inventoryPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := vibejson.Unmarshal(raw, &inventory); err != nil || len(inventory.Tables) < 3 {
				t.Fatalf("prepared additional tables: %+v %v", inventory, err)
			}
			// A self-consistent bundle from another table must be rejected before
			// repairing a missing fragment or replacing the aggregate catalog.
			beta := inventory.Tables[1]
			betaBundlePath := filepath.Join(root, beta.artifactStem()+devTableProvisionBundleSuffix)
			betaBundle, err := os.ReadFile(betaBundlePath)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(alphaFragmentPath); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(alphaBundlePath, betaBundle, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := ensureDevTables(root, binary, &cluster, "", nil); err == nil {
				t.Fatal("accepted a foreign bundle for a marker-1 table")
			}
			if _, err := os.Stat(alphaFragmentPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("foreign bundle rejection repaired fragment: %v", err)
			}
			retainedForeignBundle, err := os.ReadFile(alphaBundlePath)
			if err != nil || !bytes.Equal(retainedForeignBundle, betaBundle) {
				t.Fatalf("foreign bundle rejection changed bundle: %v", err)
			}
			if err := os.WriteFile(alphaBundlePath, alphaBundle, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := ensureDevTables(root, binary, &cluster, "", nil); err != nil {
				t.Fatalf("restoring alpha bundle after substitution: %v", err)
			}
			raw, _ = os.ReadFile(inventoryPath)
			if err := vibejson.Unmarshal(raw, &inventory); err != nil {
				t.Fatal(err)
			}
			catalog, err := gateway.LoadSnapshot(cluster.CatalogPath)
			if err != nil {
				t.Fatal(err)
			}
			seen := map[string]bool{}
			for _, table := range inventory.Tables {
				members, group, err := devPhysicalTableMembers(cluster, table)
				if err != nil {
					t.Fatal(err)
				}
				for _, member := range members {
					seen[member.Node] = true
				}
				path, err := devTableCatalogPath(root, table.Table)
				if err != nil || path != filepath.Join(root, table.artifactStem()+devTableProvisionBundleSuffix) {
					t.Fatalf("DDL bundle=%q %v", path, err)
				}
				bundle, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				fragment, _, err := gateway.OpenReplicatedTableProvisionBundle(bundle)
				if err != nil {
					t.Fatalf("open table bundle: %v", err)
				}
				addition, err := gateway.OpenReplicatedTableProvision(fragment)
				if err != nil || addition.ReplicatedShardDescriptors()[0].Group != group {
					t.Fatalf("fragment group differs: %v", err)
				}
				descriptor := addition.ReplicatedShardDescriptors()[0]
				route, routeOK := addition.ResolveReplicatedRoute(descriptor.Distribution, descriptor.Shard, nil)
				if !routeOK || len(route.Replicas) != len(members) {
					t.Fatalf("prepared table route=%t replicas=%d members=%d", routeOK, len(route.Replicas), len(members))
				}
				for index, replica := range route.Replicas {
					memberNode, decodeErr := decodeDev16(members[index].Node)
					if decodeErr != nil || replica.Node != rafttransport.NodeID(memberNode) ||
						replica.DataAddress != members[index].Peer || replica.Address != members[index].Native ||
						replica.ControlAddress != members[index].Control {
						t.Fatalf("prepared table replica[%d]=%+v member=%+v decode=%v", index, replica, members[index], decodeErr)
					}
				}
				catalog, err = gateway.BuildReplicatedTableAddition(catalog, addition)
				if err != nil {
					t.Fatal("rotated table endpoint collision", err)
				}
			}
			if len(seen) != physical {
				t.Fatalf("prepared table placements cover %d/%d nodes", len(seen), physical)
			}
			for _, node := range cluster.NodeManifests {
				raw, _ := os.ReadFile(node.ServeManifest)
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(raw, &fields); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(gatewayBytes[node.ServeManifest], fields["gateway"]) {
					t.Fatal("live append changed gateway configuration")
				}
				digest := sha256.Sum256(initial[node.ServeManifest])
				retained, err := os.ReadFile(filepath.Join(filepath.Dir(node.ServeManifest), "prepared-manifests", hex.EncodeToString(digest[:])+".vibejson"))
				if err != nil || !bytes.Equal(retained, initial[node.ServeManifest]) {
					t.Fatalf("predecessor not retained: %v", err)
				}
			}
			if _, err := ensureDevCluster(options); err != nil {
				t.Fatal("completed table recovery changed initial catalog", err)
			}
		})
	}
}

func TestDevPhysicalPlanChecksRetainedBytesAndExactGroup(t *testing.T) {
	root := filepath.Join(t.TempDir(), "node-1")
	group := filepath.Join(root, "group-0")
	node := devPhysicalNode{ServeManifest: filepath.Join(root, "serve-rf3.vibejson")}
	input := devPrepareNodeManifest{Root: root, Groups: []devPrepareManifest{{Root: group, MemberID: 1}}}
	write := func() [32]byte {
		t.Helper()
		raw, err := vibejson.Marshal(&input)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(root+".prepare-node.vibejson", raw, 0600); err != nil {
			t.Fatal(err)
		}
		return sha256.Sum256(raw)
	}
	node.freshPlan = &devPhysicalPlan{digest: write(), input: input}
	cluster := devClusterManifest{NodeManifests: []devPhysicalNode{node}}
	if got, err := cluster.readDevPhysicalGroup(group); err != nil || got.MemberID != 1 {
		t.Fatal(got, err)
	}
	input.Groups = []devPrepareManifest{{Root: group, MemberID: 2}}
	write()
	if _, err := cluster.readDevPhysicalGroup(group); !errors.Is(err, errDevCluster) {
		t.Fatalf("changed plan accepted: %v", err)
	}
	cluster.NodeManifests[0].freshPlan = nil
	if got, err := cluster.readDevPhysicalGroup(group); err != nil || got.MemberID != 2 {
		t.Fatal(got, err)
	}
	if _, err := cluster.readDevPhysicalGroup(filepath.Join(root, "group-1")); !errors.Is(err, errDevCluster) {
		t.Fatalf("unassigned group: %v", err)
	}
	input.Groups = append(input.Groups, input.Groups[0])
	write()
	if _, err := cluster.readDevPhysicalGroup(group); !errors.Is(err, errDevCluster) {
		t.Fatalf("duplicate group: %v", err)
	}
}

func TestDevPhysicalFreshPreparationChecksBytes(t *testing.T) {
	plan := devPrepareManifest{Root: "private", MemberID: 2, Table: "orders"}
	raw, err := vibejson.Marshal(&plan)
	if err != nil {
		t.Fatal(err)
	}
	m := devClusterMember{fresh: &devFreshProof{prepare: &devFreshPreparation{manifest: plan, digest: sha256.Sum256(raw)}}}
	for _, member := range []devClusterMember{m, {}} {
		got, err := member.verifiedPreparation(raw)
		if err != nil || got.MemberID != 2 || got.Table != "orders" || got.Root != "private" {
			t.Fatalf("invalid preparation %+v: %v", got, err)
		}
	}
	if _, err := m.verifiedPreparation(append(raw, ' ')); !errors.Is(err, errDevCluster) {
		t.Fatalf("accepted modified manifest: %v", err)
	}
}
