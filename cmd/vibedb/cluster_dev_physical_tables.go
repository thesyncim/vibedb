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
	"slices"
	"sort"
	"strconv"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const devPhysicalMaxGroups = 64

func ensureDevPhysicalTables(root, binary string, cluster *devClusterManifest, declarations []devTableProvision, inventoryPath string, inventory devTableInventory) error {
	if cluster == nil || !validDevManifest(*cluster, root) || cluster.PhysicalNodes == 0 ||
		len(inventory.Tables) > int(cluster.PhysicalNodes)*devPhysicalMaxGroups/devClusterRF3 {
		return errDevCluster
	}
	if cluster.ReadAuthority != nil && !validDevReadAuthority(*cluster.ReadAuthority) {
		return fmt.Errorf("%w: invalid cluster read authority policy", errDevCluster)
	}
	// A retained plan is the only authority for a new root. Reconcile plans
	// before allocating another table, including a crash before cluster.json
	// recorded the reserved ordinals. No directory enumeration chooses IDs.
	if err := reserveDevPhysicalTablePlans(cluster, inventory); err != nil {
		return fmt.Errorf("%w: physical table plan reconciliation: %v", errDevCluster, err)
	}
	// Plan the entire image before creating any member. A crash can leave
	// a prefix of prepared groups but never an ambiguous choice of roots.
	originalCount := len(inventory.Tables)
	for _, declared := range declarations {
		name := declared.Table
		found := false
		for _, table := range inventory.Tables {
			if table.Table == name {
				if !sameDevTableDeclaration(table, declared) {
					return fmt.Errorf("%w: table %q already has another declaration", errDevCluster, name)
				}
				found = true
			}
		}
		if !found {
			if len(declarations) == 1 {
				if err := checkDevTableRelationNames(inventory, declared); err != nil {
					return err
				}
			}
			table, err := planDevPhysicalTable(*cluster, declared, inventory.NextPlacement)
			if err != nil {
				return err
			}
			inventory.Tables = append(inventory.Tables, table)
			inventory.NextPlacement++
			// Reserve these ordinals for the next declaration in the batch.
			for i, node := range devPhysicalPlacement(int(cluster.PhysicalNodes), int(table.PlacementOrdinal)+3) {
				n := &cluster.NodeManifests[node]
				n.Groups = append(n.Groups, table.GroupRoots[i])
			}
		}
	}
	if len(inventory.Tables) != originalCount {
		// Check relation ownership, roots, identity collisions and bounds
		// before publishing the durable plan, including across declarations.
		if err := reserveDevPhysicalTablePlans(cluster, inventory); err != nil {
			return err
		}
		raw, err := marshalDevManifest(&inventory)
		if err != nil {
			return err
		}
		if err := replaceDevFile(inventoryPath, raw); err != nil {
			return err
		}
	}
	if err := persistDevPhysicalClusterManifest(root, *cluster); err != nil {
		return err
	}
	for tableIndex := 0; tableIndex < len(inventory.Tables); {
		table := inventory.Tables[tableIndex]
		unfinished, err := provisionDevPhysicalTable(root, binary, cluster, &inventory, inventoryPath, tableIndex)
		if err == nil {
			tableIndex++
			continue
		}
		if !unfinished {
			return err
		}
		// A table that never published its fragment or bundle was never
		// acknowledged. Discard its plan and every artifact preparation
		// left, so the failure leaves no durable half-state: later DDL and
		// restarts do not retry it, and nothing materializes it afterwards.
		if rollbackErr := discardDevPhysicalTablePlan(root, cluster, &inventory, inventoryPath, tableIndex); rollbackErr != nil {
			return errors.Join(err, fmt.Errorf("%w: discard unfinished table %q: %v", errDevCluster, table.Table, rollbackErr))
		}
		if tableIndex >= originalCount {
			return err
		}
		// An unfinished plan retained from an interrupted earlier run is
		// discarded the same way; the restart itself proceeds.
		fmt.Fprintf(os.Stderr, "development DDL discarded unfinished table %q: %v\n", table.Table, err)
	}
	if err := updateDevPhysicalGatewayCatalogs(*cluster, cluster.additionalCatalogs); err != nil {
		return fmt.Errorf("%w: physical table catalog inventory: %v", errDevCluster, err)
	}
	return nil
}

// provisionDevPhysicalTable prepares, proves and publishes one planned
// table. unfinished reports that the table had published neither its
// catalog fragment nor its provision bundle when the call began: no client
// was ever told it exists and no gateway catalog lists it.
func provisionDevPhysicalTable(root, binary string, cluster *devClusterManifest, inventory *devTableInventory, inventoryPath string, tableIndex int) (unfinished bool, err error) {
	table := inventory.Tables[tableIndex]
	if !validDevProvisionBundleFormat(table.ProvisionBundleFormat) {
		return false, errDevCluster
	}
	path := filepath.Join(root, table.artifactStem()+"-catalog.vibejson")
	bundlePath := filepath.Join(root, table.artifactStem()+devTableProvisionBundleSuffix)
	fragment, fragmentErr := readDevFile(path, 4<<20)
	if fragmentErr != nil && !errors.Is(fragmentErr, os.ErrNotExist) {
		return unfinished, fragmentErr
	}
	bundle, bundleErr := readDevFile(bundlePath, 4<<20)
	if bundleErr != nil && !errors.Is(bundleErr, os.ErrNotExist) {
		return unfinished, bundleErr
	}
	var bundleCatalog []byte
	if bundleErr == nil {
		catalogRaw, _, openErr := gateway.OpenReplicatedTableProvisionBundle(bundle)
		if openErr != nil {
			return unfinished, openErr
		}
		bundleCatalog = catalogRaw
		if fragmentErr == nil && !bytes.Equal(fragment, catalogRaw) {
			return unfinished, fmt.Errorf("%w: table %q bundle does not match its immutable catalog fragment", errDevCluster, table.Table)
		}
	}
	// The immutable fragment is published only after all three stores pass
	// cold validation. A completed table may already have live writers or a
	// newer schema generation; validate its original proof without reopening
	// or freezing those live SQL/apply identities.
	completed := fragmentErr == nil || bundleErr == nil
	unfinished = !completed
	members, group, err := prepareDevPhysicalTable(root, binary, *cluster, table, completed)
	if err != nil {
		return unfinished, fmt.Errorf("%w: physical table %q preparation: %v", errDevCluster, table.Table, err)
	}
	if bundleErr == nil {
		expected, expectedErr := buildDevPhysicalTableProvision(table, members, group, true)
		if expectedErr != nil || !bytes.Equal(expected, bundleCatalog) {
			return unfinished, fmt.Errorf("%w: physical table %q retained provision proof: %v", errDevCluster, table.Table, expectedErr)
		}
		if err := validateDevPhysicalTableSplitSource(root, bundle, table, members, group, cluster.NodeLog); err != nil {
			return unfinished, fmt.Errorf("%w: physical table %q retained split source: %v", errDevCluster, table.Table, err)
		}
		if fragmentErr != nil {
			if err := writeDevFileOnce(path, expected); err != nil {
				return unfinished, fmt.Errorf("%w: physical table %q retained fragment: %v", errDevCluster, table.Table, err)
			}
			fragment, fragmentErr = expected, nil
		}
		if table.ProvisionBundleFormat != gateway.ReplicatedTableProvisionBundleFormat {
			table.ProvisionBundleFormat = gateway.ReplicatedTableProvisionBundleFormat
			inventory.Tables[tableIndex] = table
			raw, marshalErr := marshalDevManifest(inventory)
			if marshalErr != nil {
				return unfinished, fmt.Errorf("%w: physical table %q inventory upgrade: %v", errDevCluster, table.Table, marshalErr)
			}
			if err := replaceDevFile(inventoryPath, raw); err != nil {
				return unfinished, fmt.Errorf("%w: physical table %q inventory upgrade write: %v", errDevCluster, table.Table, err)
			}
		}
	} else {
		proof, err := inspectDevPhysicalTableProof(table, members, group, completed)
		if err != nil {
			return unfinished, fmt.Errorf("%w: physical table %q proof: %v", errDevCluster, table.Table, err)
		}
		addition, err := proof.snapshot(table, group)
		if err != nil {
			return unfinished, err
		}
		candidate := table
		candidate.ProvisionBundleFormat = gateway.ReplicatedTableProvisionBundleFormat
		sourceRaw, sourceErr := proof.splitSource(root, candidate, members, group, cluster.NodeLog)
		var provision []byte
		if sourceErr == nil {
			provision, bundle, err = gateway.EncodeReplicatedTableProvision(addition, sourceRaw)
		} else if table.ProvisionBundleFormat != gateway.ReplicatedTableProvisionBundleFormat {
			// A legacy table can still publish its original fragment.
			provision, err = gateway.AppendReplicatedTableProvision(nil, addition)
		} else {
			return unfinished, fmt.Errorf("%w: physical table %q split source: %v", errDevCluster, table.Table, sourceErr)
		}
		if err != nil {
			return unfinished, fmt.Errorf("%w: physical table %q provision build: %v", errDevCluster, table.Table, err)
		}
		if fragmentErr == nil && !bytes.Equal(fragment, provision) {
			return unfinished, fmt.Errorf("%w: retained table fragment differs from prepared identity", errDevCluster)
		}
		if err := writeDevFileOnce(path, provision); err != nil {
			return unfinished, fmt.Errorf("%w: physical table %q fragment write: %v", errDevCluster, table.Table, err)
		}
		if sourceErr == nil {
			if err := writeDevFileOnce(bundlePath, bundle); err != nil {
				return unfinished, fmt.Errorf("%w: physical table %q split bundle write: %v", errDevCluster, table.Table, err)
			}
			if table.ProvisionBundleFormat != gateway.ReplicatedTableProvisionBundleFormat {
				table.ProvisionBundleFormat = gateway.ReplicatedTableProvisionBundleFormat
				inventory.Tables[tableIndex] = table
				raw, marshalErr := marshalDevManifest(inventory)
				if marshalErr != nil {
					return unfinished, fmt.Errorf("%w: physical table %q inventory upgrade: %v", errDevCluster, table.Table, marshalErr)
				}
				if err := replaceDevFile(inventoryPath, raw); err != nil {
					return unfinished, fmt.Errorf("%w: physical table %q inventory upgrade write: %v", errDevCluster, table.Table, err)
				}
			}
			bundleErr = nil
		}
	}
	if table.ProvisionBundleFormat == gateway.ReplicatedTableProvisionBundleFormat || bundleErr == nil {
		cluster.additionalCatalogs = append(cluster.additionalCatalogs, bundlePath)
	} else {
		cluster.additionalCatalogs = append(cluster.additionalCatalogs, path)
	}
	return false, nil
}

func planDevPhysicalTable(cluster devClusterManifest, declared devTableProvision, ordinal uint64) (devTableProvision, error) {
	name := declared.Table
	table := devTableProvision{Table: name, PrimaryKeys: slices.Clone(declared.PrimaryKeys), CreateTable: declared.CreateTable,
		Indexes: declared.Indexes, GlobalIndexes: declared.GlobalIndexes, PlacementOrdinal: ordinal,
		ProvisionBundleFormat: gateway.ReplicatedTableProvisionBundleFormat}
	if ordinal >= uint64(cluster.PhysicalNodes)*devPhysicalMaxGroups/devClusterRF3 {
		return table, fmt.Errorf("%w: physical group limit", errDevCluster)
	}
	placement := devPhysicalPlacement(int(cluster.PhysicalNodes), int(ordinal)+3)
	for index, nodeIndex := range placement {
		node := cluster.NodeManifests[nodeIndex]
		if len(node.Groups) >= devPhysicalMaxGroups {
			return table, fmt.Errorf("%w: physical node %d group limit", errDevCluster, nodeIndex+1)
		}
		table.PhysicalNodes[index] = node.Node
		table.ServeManifests[index] = node.ServeManifest
		table.GroupRoots[index] = filepath.Join(filepath.Dir(node.ServeManifest), fmt.Sprintf("group-%d", len(node.Groups)))
	}
	var err error
	table.GroupID, err = devRandomIdentity()
	if err != nil {
		return table, err
	}
	table.ShardIncarnation, err = devRandomIdentity()
	if err != nil {
		return table, err
	}
	table.Distribution = "table-" + name + "-" + table.GroupID[:12]
	for index := range table.Stores {
		table.Stores[index], err = devRandomIdentity()
		if err != nil {
			return table, err
		}
	}
	return table, nil
}

func reserveDevPhysicalTablePlans(cluster *devClusterManifest, inventory devTableInventory) error {
	if inventory.NextPlacement > uint64(cluster.PhysicalNodes)*devPhysicalMaxGroups/devClusterRF3 {
		return errDevCluster
	}
	next := append([]devPhysicalNode(nil), cluster.NodeManifests...)
	for index := range next {
		next[index].Groups = append([]string(nil), next[index].Groups...)
	}
	seenNames, seenIDs, seenRoots := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, members := range [][]devClusterMember{cluster.Members, cluster.LedgerMembers, cluster.DataMembers} {
		for _, member := range members {
			seenRoots[member.GroupRoot], seenIDs[member.Store] = true, true
		}
	}
	var priorOrdinal uint64
	for tableIndex, table := range inventory.Tables {
		declared, err := declareDevTable(table.CreateTable, table.Indexes, table.GlobalIndexes)
		name := declared.Table
		if err != nil || !sameDevTableDeclaration(declared, table) || !slices.Equal(declared.PrimaryKeys, table.PrimaryKeys) || seenNames[name] ||
			table.PlacementOrdinal >= inventory.NextPlacement || tableIndex > 0 && table.PlacementOrdinal <= priorOrdinal ||
			len(table.GroupID) != 32 || table.Distribution != "table-"+name+"-"+table.GroupID[:12] {
			return errors.Join(errDevCluster, err)
		}
		relations, err := devTableRelationNames(table)
		if err != nil {
			return err
		}
		for _, relation := range relations {
			if seenNames[relation] {
				return fmt.Errorf("%w: relation %q is owned by two tables", errDevCluster, relation)
			}
			seenNames[relation] = true
		}
		priorOrdinal = table.PlacementOrdinal
		for _, encoded := range append([]string{table.GroupID, table.ShardIncarnation}, table.Stores[:]...) {
			if _, err := decodeDev16(encoded); err != nil || seenIDs[encoded] {
				return errors.Join(errDevCluster, err)
			}
			seenIDs[encoded] = true
		}
		placement := devPhysicalPlacement(int(cluster.PhysicalNodes), int(table.PlacementOrdinal)+3)
		for index, nodeIndex := range placement {
			node := &next[nodeIndex]
			groupRoot := table.GroupRoots[index]
			ordinal, err := devPhysicalGroupOrdinal(filepath.Dir(node.ServeManifest), groupRoot)
			if err != nil || table.PhysicalNodes[index] != node.Node || table.ServeManifests[index] != node.ServeManifest || seenRoots[groupRoot] || ordinal >= devPhysicalMaxGroups {
				return errors.Join(errDevCluster, err)
			}
			seenRoots[groupRoot] = true
			if ordinal == len(node.Groups) {
				node.Groups = append(node.Groups, groupRoot)
			} else if ordinal >= len(node.Groups) || node.Groups[ordinal] != groupRoot {
				return errDevCluster
			}
		}
	}
	cluster.NodeManifests = next
	return nil
}

func devPhysicalGroupOrdinal(root, group string) (int, error) {
	if filepath.Dir(group) != root || !filepath.IsAbs(group) || filepath.Clean(group) != group {
		return 0, errDevCluster
	}
	base := filepath.Base(group)
	if len(base) <= len("group-") || base[:len("group-")] != "group-" {
		return 0, errDevCluster
	}
	ordinal, err := strconv.Atoi(base[len("group-"):])
	if err != nil || ordinal < 0 || base != fmt.Sprintf("group-%d", ordinal) {
		return 0, errDevCluster
	}
	return ordinal, nil
}

func devPhysicalNodeMember(cluster devClusterManifest, node string) (devClusterMember, error) {
	for _, members := range [][]devClusterMember{cluster.Members, cluster.LedgerMembers, cluster.DataMembers} {
		for _, member := range members {
			if member.Node == node {
				return member, nil
			}
		}
	}
	return devClusterMember{}, errDevCluster
}

func plannedDevPhysicalMembers(cluster devClusterManifest, table devTableProvision) ([]devClusterMember, error) {
	if cluster.PhysicalNodes != devClusterPhysicalNodes3 && cluster.PhysicalNodes != devClusterPhysicalNodes6 ||
		len(cluster.NodeManifests) != int(cluster.PhysicalNodes) || table.PlacementOrdinal >= uint64(cluster.PhysicalNodes)*devPhysicalMaxGroups/devClusterRF3 {
		return nil, errDevCluster
	}
	members := make([]devClusterMember, devClusterRF3)
	placement := devPhysicalPlacement(int(cluster.PhysicalNodes), int(table.PlacementOrdinal)+3)
	for index, nodeIndex := range placement {
		node := cluster.NodeManifests[nodeIndex]
		ordinal, err := devPhysicalGroupOrdinal(filepath.Dir(node.ServeManifest), table.GroupRoots[index])
		if err != nil || table.PhysicalNodes[index] != node.Node || table.ServeManifests[index] != node.ServeManifest ||
			ordinal >= len(node.Groups) || node.Groups[ordinal] != table.GroupRoots[index] {
			return nil, errors.Join(errDevCluster, err)
		}
		member, err := devPhysicalNodeMember(cluster, node.Node)
		if err != nil {
			return nil, err
		}
		member.Member, member.Store = uint64(index+1), table.Stores[index]
		member.GroupRoot, member.ServeManifest = table.GroupRoots[index], table.ServeManifests[index]
		members[index] = member
	}
	return members, nil
}

type devFreshPreparation struct {
	digest   [sha256.Size]byte
	manifest devPrepareManifest
}

func (m devClusterMember) verifiedPreparation(raw []byte) (devPrepareManifest, error) {
	if m.fresh != nil && m.fresh.prepare != nil {
		if m.fresh.prepare.digest != sha256.Sum256(raw) {
			return devPrepareManifest{}, errDevCluster
		}
		return m.fresh.prepare.manifest, nil
	}
	var manifest devPrepareManifest
	err := vibejson.Unmarshal(raw, &manifest)
	return manifest, err
}

func prepareDevPhysicalTable(root, binary string, cluster devClusterManifest, table devTableProvision, completed bool) ([]devClusterMember, raftmember.GroupKey, error) {
	schema, err := devTableSchemaOf(table)
	if err != nil {
		return nil, raftmember.GroupKey{}, err
	}
	members, err := plannedDevPhysicalMembers(cluster, table)
	if err != nil {
		return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member plan: %v", errDevCluster, table.Table, err)
	}
	var fresh [devClusterRF3]*devFreshPreparation
	for index, member := range members {
		base, err := devPhysicalNodeMember(cluster, member.Node)
		if err != nil {
			return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member %d base node lookup: %v", errDevCluster, table.Table, index+1, err)
		}
		prepare, err := cluster.readDevPhysicalGroup(base.GroupRoot)
		if err != nil {
			return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member %d base preparation: %v", errDevCluster, table.Table, index+1, err)
		}
		if prepare.Root != base.GroupRoot || prepare.StoreID != base.Store || prepare.MemberID != base.Member {
			return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member %d base preparation identity", errDevCluster, table.Table, index+1)
		}
		if !devReadAuthorityEqual(prepare.ReadAuthority, cluster.ReadAuthority) ||
			prepare.ReadAuthority != nil && !validDevReadAuthority(*prepare.ReadAuthority) {
			return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member %d retained group read authority differs from cluster policy", errDevCluster, table.Table, index+1)
		}
		prepare.Root, prepare.MemberID, prepare.StoreID = member.GroupRoot, member.Member, member.Store
		prepare.Table, prepare.CreateTable = table.Table, table.CreateTable
		prepare.SchemaStatements, prepare.GlobalIndexes = schema.statements, schema.globalRelations(len(table.PrimaryKeys))
		prepare.Distribution, prepare.Shard = table.Distribution, "all"
		prepare.GroupID, prepare.ShardIncarnation = table.GroupID, table.ShardIncarnation
		// The template may be a ledger-only node. Never inherit its ledger
		// home identity or key profile into an ordinary user table.
		prepare.Apply = devPrepareApplyProfile(table.PrimaryKeys, replication.Digest{})
		prepare.Members = make([]devPrepareMember, len(members))
		prepare.ReadAuthority = cloneDevReadAuthority(cluster.ReadAuthority)
		for peerIndex, peer := range members {
			prepare.Members[peerIndex] = devPrepareMember{MemberID: peer.Member, NodeID: peer.Node, PeerAddress: peer.Peer}
			if cluster.ReadAuthority != nil {
				prepare.Members[peerIndex].StoreID = peer.Store
				prepare.Members[peerIndex].NativeAddress = peer.Native
			}
		}
		raw, err := marshalDevManifest(&prepare)
		if err != nil {
			return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member %d preparation encode: %v", errDevCluster, table.Table, index+1, err)
		}
		path := filepath.Join(root, fmt.Sprintf("prepare-%s-member-%d.vibejson", table.artifactStem(), index+1))
		if completed {
			retained, err := readDevFile(path, 1<<20)
			if err != nil || !bytes.Equal(retained, raw) {
				return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member %d retained preparation mismatch: %v", errDevCluster, table.Table, index+1, err)
			}
		} else if err := writeDevFileOnce(path, raw); err != nil {
			return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member %d preparation write: %v", errDevCluster, table.Table, index+1, err)
		}
		if _, err := os.Stat(filepath.Join(member.GroupRoot, "serve-rf3.vibejson")); errors.Is(err, os.ErrNotExist) {
			if completed {
				return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member %d missing retained serving manifest", errDevCluster, table.Table, index+1)
			}
			args := []string{"prepare-node-group-rf3", "-manifest", path}
			if cluster.promotionMember != nil {
				args = append(args, "-image", root)
			}
			if err := runDevCommand(binary, args...); err != nil {
				return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member %d prepare-node-group-rf3: %v", errDevCluster, table.Table, index+1, err)
			}
			if cluster.promotionMember != nil {
				fresh[index] = &devFreshPreparation{digest: sha256.Sum256(raw), manifest: prepare}
				if err := cluster.promotionMember(); err != nil {
					return nil, raftmember.GroupKey{}, err
				}
			}
		} else if err != nil {
			return nil, raftmember.GroupKey{}, fmt.Errorf("%w: physical table %q member %d serving manifest stat: %v", errDevCluster, table.Table, index+1, err)
		}
	}
	members, group, err := devPhysicalTableMembersAt(cluster, table, !completed)
	if err != nil {
		return nil, group, fmt.Errorf("%w: physical table %q prepared member validation: %v", errDevCluster, table.Table, err)
	}
	for i := range members {
		if fresh[i] != nil {
			members[i].fresh = &devFreshProof{prepare: fresh[i]}
		}
	}
	// Every SQL root is durable before any live manifest advertises the new
	// group. A retry can find any prefix of these manifest publications.
	for _, member := range members {
		if err := reconcileDevPhysicalNodeGroup(member, !completed, cluster.ReadAuthority); err != nil {
			return nil, group, fmt.Errorf("%w: physical table %q node %q group reconciliation: %v", errDevCluster, table.Table, member.Node, err)
		}
	}
	return members, group, nil
}

func devPhysicalTableMembers(cluster devClusterManifest, table devTableProvision) ([]devClusterMember, raftmember.GroupKey, error) {
	return devPhysicalTableMembersAt(cluster, table, true)
}

func devPhysicalTableMembersAt(cluster devClusterManifest, table devTableProvision, initialSchema bool) ([]devClusterMember, raftmember.GroupKey, error) {
	members, err := plannedDevPhysicalMembers(cluster, table)
	group := mustDevGroup(cluster.Members)
	if err != nil || group == (raftmember.GroupKey{}) {
		return nil, group, errors.Join(errDevCluster, err)
	}
	group.GroupID, err = decodeDev16(table.GroupID)
	if err != nil {
		return nil, group, err
	}
	group.ShardIncarnation, err = decodeDev16(table.ShardIncarnation)
	if err != nil {
		return nil, group, err
	}
	schema, err := devTableSchemaOf(table)
	if err != nil {
		return nil, group, err
	}
	for _, member := range members {
		raw, err := readDevFile(filepath.Join(member.GroupRoot, "sql-identity.vibejson"), 1<<20)
		if err != nil {
			return nil, group, err
		}
		var identity sqldriver.ReplicatedShardStoreIdentity
		if err := identity.UnmarshalJSON(raw); err != nil {
			return nil, group, err
		}
		storeID, err := decodeDev16(member.Store)
		binding := identity.Binding
		if err != nil || binding.ClusterID != group.ClusterID || binding.ClusterIncarnation != group.ClusterIncarnation ||
			binding.TopologyRecoveryEpoch != group.TopologyRecoveryEpoch || binding.GroupID != group.GroupID || binding.ShardIncarnation != group.ShardIncarnation ||
			binding.Distribution != table.Distribution || binding.Shard != "all" || binding.AllocationGeneration != 1 ||
			binding.MemberID != member.Member || binding.StoreID != storeID || identity.UserTable != table.Table || !slices.Equal(identity.UserPrimaryKeys, table.PrimaryKeys) {
			return nil, group, errors.Join(errDevCluster, err)
		}
		if initialSchema {
			if err := sqldriver.ValidateReplicatedChildSchema(identity, table.CreateTable, schema.statements, schema.globalRelations(len(table.PrimaryKeys))); err != nil {
				return nil, group, err
			}
		} else {
			// An evolving apply identity must still exist and obey its strict
			// retained grammar. Its live generation is owned by serve-node.
			raw, err := readDevFile(filepath.Join(member.GroupRoot, "apply-identity.vibejson"), 1<<20)
			if err != nil {
				return nil, group, err
			}
			var apply sqldriver.ReplicatedApplyIdentity
			if err := apply.UnmarshalJSON(raw); err != nil {
				return nil, group, err
			}
		}
	}
	return members, group, nil
}

// A fresh table's catalog and split-source proofs describe the same inspected
// route. Share that inspection for this call only. The split proof still reads
// and verifies each member's durable preparation and SQL identity.
type devPhysicalTableProof struct {
	schema    devTableSchema
	route     devPreparedRoute
	endpoints map[distribution.EndpointID]string
}

func inspectDevPhysicalTableProof(table devTableProvision, members []devClusterMember, group raftmember.GroupKey, completed bool) (devPhysicalTableProof, error) {
	if len(members) != devClusterRF3 || group == (raftmember.GroupKey{}) {
		return devPhysicalTableProof{}, errDevCluster
	}
	schema, err := devTableSchemaOf(table)
	if err != nil {
		return devPhysicalTableProof{}, err
	}
	endpoints := make(map[distribution.EndpointID]string)
	var route devPreparedRoute
	physical := members[0].GroupRoot != ""
	if completed && physical {
		route, err = plannedDevPhysicalTableRoute(endpoints, table, schema, members, group)
	} else {
		role := "data"
		if physical {
			role = table.artifactStem()
		}
		route, err = inspectDevPreparedBundleRoute(endpoints, role, distribution.DistributionName(table.distribution()), "all", table.Table, table.PrimaryKeys, group, replication.Digest{}, true, schema.globals, members)
	}
	if err != nil {
		return devPhysicalTableProof{}, err
	}

	return devPhysicalTableProof{schema: schema, route: route, endpoints: endpoints}, nil
}

func buildDevPhysicalTableProvision(table devTableProvision, members []devClusterMember, group raftmember.GroupKey, completed bool) ([]byte, error) {
	proof, err := inspectDevPhysicalTableProof(table, members, group, completed)
	if err != nil {
		return nil, err
	}
	return proof.provision(table, group)
}

func (proof *devPhysicalTableProof) provision(table devTableProvision, group raftmember.GroupKey) ([]byte, error) {
	addition, err := proof.snapshot(table, group)
	if err != nil {
		return nil, err
	}
	return gateway.AppendReplicatedTableProvision(nil, addition)
}

func (proof *devPhysicalTableProof) snapshot(table devTableProvision, group raftmember.GroupKey) (*gateway.Snapshot, error) {
	schema, route, endpoints := proof.schema, proof.route, proof.endpoints
	name := distribution.DistributionName(table.Distribution)
	manifest, err := distribution.NewManifest(name, 1, []distribution.Shard{{ID: "all", AllocationGeneration: 1, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, Leaders: route.leaders, Epoch: 1}})
	if err != nil {
		return nil, err
	}
	// Each global relation is placed by its index key in the base table's own
	// distribution, so the one group owns base rows and index entries alike
	// until a split partitions both by their own key points.
	placements := []distribution.TablePlacement{{Table: table.Table, Distribution: name, Columns: slices.Clone(table.PrimaryKeys)}}
	for _, global := range schema.globals {
		placements = append(placements, distribution.TablePlacement{Table: global.Relation, Distribution: name, Columns: slices.Clone(global.Paths), Colocated: true})
	}
	rangeID, lineage, forwarding := deriveDevLogicalRangeAuthority(group, name, "all", route.digest)
	return gateway.NewSnapshotWithReplicatedTableMetadata(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: name, Arity: len(table.PrimaryKeys), MapperVersion: distribution.NativeMapperVersion}},
		Placements:    placements, Manifests: []*distribution.Manifest{manifest},
	}, endpoints, 1, schema.indexDescriptors(table), nil, []gateway.ReplicatedShardDescriptor{{Distribution: name, Shard: "all", Group: group, AllocationGeneration: 1,
		Command:             raftservice.CommandFence{ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1, SchemaGeneration: route.schemaGeneration, RelationManifestDigest: route.digest, RoutingVersion: 1, RouteGeneration: 1},
		LogicalSchemaDigest: route.table.LogicalSchemaDigest, RangeIdentity: rangeID, LineageDigest: lineage, ForwardingRuleDigest: forwarding, Replicas: route.replicas,
	}}, append([]gateway.ReplicatedTableProfile{route.table}, route.relations...), []gateway.ReplicatedTableDeclaration{{Table: table.Table, CreateTable: table.CreateTable}})
}

// buildDevPhysicalTableSplitSource retains the exact prepared SQL identity of
// one independently provisioned table. It deliberately reads the durable
// preparation records and every member-local identity instead of rebuilding a
// source from the mutable live route. nested opts the root into
// catalog-derived descendant sources; only a node-log group may set it.
func buildDevPhysicalTableSplitSource(root string, table devTableProvision, members []devClusterMember, group raftmember.GroupKey, completed, nested bool) ([]byte, error) {
	if len(members) != devClusterRF3 || group == (raftmember.GroupKey{}) || table.ProvisionBundleFormat != gateway.ReplicatedTableProvisionBundleFormat {
		return nil, errDevCluster
	}

	proof, err := inspectDevPhysicalTableProof(table, members, group, completed)
	if err != nil {
		return nil, err
	}
	return proof.splitSource(root, table, members, group, nested)
}

func (proof *devPhysicalTableProof) splitSource(root string, table devTableProvision, members []devClusterMember, group raftmember.GroupKey, nested bool) ([]byte, error) {
	schema, route := proof.schema, proof.route
	globals := schema.globalRelations(len(table.PrimaryKeys))
	placement := sqldriver.ReplicatedPlacementProfile{
		Format: sqldriver.ReplicatedPlacementProfileFormat, ShardKeys: slices.Clone(table.PrimaryKeys),
		TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	var source devReplicaSplitSource
	var logical replication.Digest
	var machine [sha256.Size]byte
	var apply devPrepareApply
	for index, member := range members {
		preparePath := filepath.Join(root, fmt.Sprintf("prepare-%s-member-%d.vibejson", table.artifactStem(), index+1))
		raw, readErr := readDevFile(preparePath, 1<<20)
		if readErr != nil {
			return nil, readErr
		}
		prepare, err := member.verifiedPreparation(raw)
		if err != nil ||
			prepare.Root != devMemberRoot(member) || prepare.MemberID != member.Member || prepare.StoreID != member.Store ||
			prepare.Table != table.Table || prepare.CreateTable != table.CreateTable ||
			!slices.Equal(prepare.SchemaStatements, schema.statements) || !slices.Equal(prepare.GlobalIndexes, globals) ||
			prepare.Distribution != table.distribution() || prepare.Shard != "all" || prepare.AllocationGeneration != 1 ||
			prepare.GroupID != table.GroupID || prepare.ShardIncarnation != table.ShardIncarnation ||
			!slices.Equal(prepare.Apply.ShardKeys, table.PrimaryKeys) || len(prepare.Members) != devClusterRF3 {
			return nil, errors.Join(errDevCluster, err)
		}
		clusterID, clusterErr := decodeDev16(prepare.ClusterID)
		clusterIncarnation, incarnationErr := decodeDev16(prepare.ClusterIncarnation)
		shardIncarnation, shardErr := decodeDev16(prepare.ShardIncarnation)
		groupID, groupErr := decodeDev16(prepare.GroupID)
		storeID, storeErr := decodeDev16(prepare.StoreID)
		if clusterErr != nil || incarnationErr != nil || shardErr != nil || groupErr != nil || storeErr != nil ||
			clusterID != group.ClusterID || clusterIncarnation != group.ClusterIncarnation ||
			shardIncarnation != group.ShardIncarnation || groupID != group.GroupID ||
			prepare.TopologyRecoveryEpoch != group.TopologyRecoveryEpoch {
			return nil, errors.Join(errDevCluster, clusterErr, incarnationErr, shardErr, groupErr, storeErr)
		}
		if index != 0 && !prepare.Apply.equal(apply) {
			return nil, errDevCluster
		}
		if index == 0 {
			apply = prepare.Apply
		}
		for peerIndex, peer := range members {
			preparedPeer := prepare.Members[peerIndex]
			if preparedPeer.MemberID != peer.Member || preparedPeer.NodeID != peer.Node || preparedPeer.PeerAddress != peer.Peer {
				return nil, errDevCluster
			}
		}
		identityRaw, err := readDevFile(filepath.Join(devMemberRoot(member), "sql-identity.vibejson"), 1<<20)
		if err != nil {
			return nil, err
		}
		var identity sqldriver.ReplicatedShardStoreIdentity
		if proof := member.fresh; proof != nil && proof.sql == sha256.Sum256(identityRaw) {
			identity = proof.store
		} else if err := identity.UnmarshalJSON(identityRaw); err != nil {
			return nil, errors.Join(errDevCluster, err)
		}
		if identity.Binding != (sqldriver.ReplicatedShardStoreBinding{
			ClusterID: clusterID, ClusterIncarnation: clusterIncarnation, TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
			Distribution: table.distribution(), Shard: "all", AllocationGeneration: 1,
			ShardIncarnation: shardIncarnation, GroupID: groupID, MemberID: member.Member, StoreID: storeID,
			Authority: sqldriver.ReplicatedAuthorityProfile{ActivePolicyGeneration: prepare.Authority.ActivePolicyGeneration,
				ProtectionEpoch: prepare.Authority.ProtectionEpoch, OwnershipEpoch: prepare.Authority.OwnershipEpoch,
				SchemaGeneration: prepare.Authority.SchemaGeneration, RoutingVersion: prepare.Authority.RoutingVersion,
				RouteGeneration: prepare.Authority.RouteGeneration},
		}) || identity.UserTable != table.Table || !slices.Equal(identity.UserPrimaryKeys, table.PrimaryKeys) || int(identity.RelationCount) != 1+len(globals) {
			return nil, errors.Join(errDevCluster, err)
		}
		// The retained statement list authenticates the local-index digest and
		// every global slot; no index proof is manufactured from a digest.
		if err := sqldriver.ValidateReplicatedChildSchema(identity, table.CreateTable, schema.statements, globals); err != nil {
			return nil, err
		}
		portable, err := sqldriver.ReplicatedRelationManifestDigest(identity)
		if err != nil {
			return nil, err
		}
		actualMachine, err := sqldriver.ReplicatedSchemaManifest(identity, placement, schema.locals)
		if err != nil || actualMachine != route.digest {
			return nil, errors.Join(errDevCluster, err)
		}
		if index == 0 {
			logical, machine = replication.Digest(portable), actualMachine
			source.ClusterID, source.ClusterIncarnation, source.TopologyRecoveryEpoch = group.ClusterID, group.ClusterIncarnation, group.TopologyRecoveryEpoch
			source.ShardIncarnation, source.GroupID = group.ShardIncarnation, group.GroupID
			source.SchemaGeneration, source.Table, source.SQL = identity.Binding.Authority.SchemaGeneration, table.Table, identity.Clone()
		} else if replication.Digest(portable) != logical || actualMachine != machine || identity.UserLimits != source.SQL.UserLimits {
			return nil, errDevCluster
		}
	}
	if logical != route.table.LogicalSchemaDigest || machine != route.digest || source.SQL.Binding.Authority.SchemaGeneration == 0 {
		return nil, errDevCluster
	}
	source.RelationManifestDigest = machine
	source.LocalIndexes = schema.splitIndexes()
	if nested {
		source.DescendantRoots = "nested"
	}
	source.Placement = devReplicaSplitPlacement{Format: placement.Format, ShardKeys: slices.Clone(placement.ShardKeys),
		TupleVersion: uint16(placement.TupleVersion), MapperVersion: uint16(placement.MapperVersion),
		RangeStart: placement.Range.Start, RangeEnd: placement.Range.End.Point, RangeEndMax: placement.Range.End.Max}
	source.Template = devReplicaSplitTemplate{MaxSessions: apply.MaxSessions, RetryWindow: apply.RetryWindow,
		TxnLimits: durable.TxnLimits{MaxTables: apply.MaxTables, MaxDocuments: apply.MaxDocuments, MaxBytes: apply.MaxBytes},
		Format:    placement.Format, ShardKeys: slices.Clone(placement.ShardKeys), TupleVersion: uint16(placement.TupleVersion), MapperVersion: uint16(placement.MapperVersion),
		MaxBatchDocuments: source.SQL.UserLimits.MaxBatchDocuments, MaxBatchBytes: source.SQL.UserLimits.MaxBatchBytes}
	for _, member := range members {
		source.Replicas = append(source.Replicas, devReplicaSplitSourceReplica{Node: member.Node,
			ChildRoot: filepath.Join(devMemberRoot(member), "split-children")})
	}
	sort.Slice(source.Replicas, func(left, right int) bool { return source.Replicas[left].Node < source.Replicas[right].Node })
	return marshalDevManifest(&source)
}

func validateDevPhysicalTableSplitSource(root string, bundleRaw []byte, table devTableProvision, members []devClusterMember, group raftmember.GroupKey, nested bool) error {
	schema, err := devTableSchemaOf(table)
	if err != nil {
		return err
	}
	globals := schema.globalRelations(len(table.PrimaryKeys))
	descendants := ""
	if nested {
		descendants = "nested"
	}
	catalogRaw, sourceRaw, err := gateway.OpenReplicatedTableProvisionBundle(bundleRaw)
	if err != nil {
		return err
	}
	addition, err := gateway.OpenReplicatedTableProvision(catalogRaw)
	if err != nil {
		return err
	}
	var source devReplicaSplitSource
	if err := vibejson.Unmarshal(sourceRaw, &source); err != nil {
		return errors.Join(errDevCluster, err)
	}
	canonical, err := marshalDevManifest(&source)
	if err != nil || !bytes.Equal(canonical, sourceRaw) || len(source.Replicas) != devClusterRF3 ||
		source.ClusterID != group.ClusterID || source.ClusterIncarnation != group.ClusterIncarnation ||
		source.TopologyRecoveryEpoch != group.TopologyRecoveryEpoch || source.ShardIncarnation != group.ShardIncarnation ||
		source.GroupID != group.GroupID || source.SchemaGeneration == 0 || source.Table != table.Table ||
		source.SQL.Binding.ClusterID != group.ClusterID || source.SQL.Binding.ClusterIncarnation != group.ClusterIncarnation ||
		source.SQL.Binding.TopologyRecoveryEpoch != group.TopologyRecoveryEpoch || source.SQL.Binding.Distribution != table.distribution() ||
		source.SQL.Binding.Shard != "all" || source.SQL.Binding.AllocationGeneration != 1 || source.SQL.Binding.ShardIncarnation != group.ShardIncarnation ||
		source.SQL.Binding.GroupID != group.GroupID || source.SQL.UserTable != table.Table || !slices.Equal(source.SQL.UserPrimaryKeys, table.PrimaryKeys) ||
		int(source.SQL.RelationCount) != 1+len(globals) || source.SQL.RelationSchemaGeneration != source.SchemaGeneration ||
		source.SQL.Binding.Authority.SchemaGeneration != source.SchemaGeneration ||
		!slices.EqualFunc(source.LocalIndexes, schema.splitIndexes(), func(a, b devReplicaSplitIndex) bool {
			return a.Name == b.Name && slices.Equal(a.Paths, b.Paths)
		}) || source.DescendantRoots != descendants {
		return errDevCluster
	}
	if err := sqldriver.ValidateReplicatedChildSchema(source.SQL, table.CreateTable, schema.statements, globals); err != nil {
		return err
	}
	placement := sqldriver.ReplicatedPlacementProfile{Format: source.Placement.Format, ShardKeys: slices.Clone(source.Placement.ShardKeys),
		TupleVersion: distribution.TupleVersion(source.Placement.TupleVersion), MapperVersion: distribution.MapperVersion(source.Placement.MapperVersion),
		Range: distribution.KeyRange{Start: source.Placement.RangeStart, End: distribution.KeyspaceEnd{Point: source.Placement.RangeEnd, Max: source.Placement.RangeEndMax}}}
	if placement.Format != sqldriver.ReplicatedPlacementProfileFormat ||
		placement.TupleVersion != distribution.CurrentTupleVersion || placement.MapperVersion != distribution.NativeMapperVersion ||
		!slices.Equal(placement.ShardKeys, table.PrimaryKeys) || placement.Range.Start != ([8]byte{}) || !placement.Range.End.Max {
		return errDevCluster
	}
	var apply devPrepareApply
	var preparedAuthority devPrepareAuthority
	for index, member := range members {
		preparePath := filepath.Join(root, fmt.Sprintf("prepare-%s-member-%d.vibejson", table.artifactStem(), index+1))
		prepareRaw, readErr := readDevFile(preparePath, 1<<20)
		if readErr != nil {
			return readErr
		}
		var prepare devPrepareManifest
		if err := vibejson.Unmarshal(prepareRaw, &prepare); err != nil {
			return errors.Join(errDevCluster, err)
		}
		canonicalPrepare, marshalErr := marshalDevManifest(&prepare)
		if marshalErr != nil || !bytes.Equal(canonicalPrepare, prepareRaw) ||
			prepare.Root != devMemberRoot(member) || prepare.MemberID != member.Member || prepare.StoreID != member.Store ||
			prepare.Table != table.Table || prepare.CreateTable != table.CreateTable || prepare.Distribution != table.distribution() ||
			!slices.Equal(prepare.SchemaStatements, schema.statements) || !slices.Equal(prepare.GlobalIndexes, globals) ||
			prepare.Shard != "all" || prepare.AllocationGeneration != 1 || prepare.GroupID != table.GroupID ||
			prepare.ShardIncarnation != table.ShardIncarnation || !slices.Equal(prepare.Apply.ShardKeys, table.PrimaryKeys) ||
			len(prepare.Members) != devClusterRF3 {
			return errors.Join(errDevCluster, marshalErr)
		}
		if index == 0 {
			apply = prepare.Apply
			preparedAuthority = prepare.Authority
		} else if !prepare.Apply.equal(apply) {
			return errDevCluster
		}
	}
	if source.Template.MaxSessions != apply.MaxSessions || source.Template.RetryWindow != apply.RetryWindow ||
		source.Template.TxnLimits.MaxTables != apply.MaxTables || source.Template.TxnLimits.MaxDocuments != apply.MaxDocuments ||
		source.Template.TxnLimits.MaxBytes != apply.MaxBytes || !slices.Equal(source.Template.ShardKeys, apply.ShardKeys) ||
		source.Template.Format != source.Placement.Format || source.Template.TupleVersion != source.Placement.TupleVersion ||
		source.Template.MapperVersion != source.Placement.MapperVersion ||
		source.Template.MaxBatchDocuments != source.SQL.UserLimits.MaxBatchDocuments ||
		source.Template.MaxBatchBytes != source.SQL.UserLimits.MaxBatchBytes ||
		source.SQL.Binding.Authority != (sqldriver.ReplicatedAuthorityProfile{
			ActivePolicyGeneration: preparedAuthority.ActivePolicyGeneration,
			ProtectionEpoch:        preparedAuthority.ProtectionEpoch,
			OwnershipEpoch:         preparedAuthority.OwnershipEpoch,
			SchemaGeneration:       preparedAuthority.SchemaGeneration,
			RoutingVersion:         preparedAuthority.RoutingVersion,
			RouteGeneration:        preparedAuthority.RouteGeneration,
		}) {
		return errDevCluster
	}
	logical, err := sqldriver.ReplicatedRelationManifestDigest(source.SQL)
	if err != nil {
		return err
	}
	machine, err := sqldriver.ReplicatedSchemaManifest(source.SQL, placement, schema.locals)
	if err != nil || machine != source.RelationManifestDigest || logical == ([sha256.Size]byte{}) {
		return errors.Join(errDevCluster, err)
	}
	descriptors, profiles := addition.ReplicatedShardDescriptors(), addition.ReplicatedTableProfiles()
	base := slices.IndexFunc(profiles, func(profile gateway.ReplicatedTableProfile) bool { return profile.Table == table.Table })
	relations, relationErr := devGlobalRelationProfiles(source.SQL, schema.globals, len(table.PrimaryKeys), source.SchemaGeneration, replication.Digest(logical))
	if base < 0 || relationErr != nil || len(profiles) != 1+len(relations) {
		return errors.Join(errDevCluster, relationErr)
	}
	for _, relation := range relations {
		if !slices.ContainsFunc(profiles, func(p gateway.ReplicatedTableProfile) bool { return p.Equal(relation) }) {
			return fmt.Errorf("%w: catalog profile for global relation %q differs from the retained source", errDevCluster, relation.Table)
		}
	}
	profiles[0], profiles[base] = profiles[base], profiles[0]
	if len(descriptors) != 1 || descriptors[0].Group != group ||
		descriptors[0].Distribution != distribution.DistributionName(table.distribution()) || descriptors[0].Shard != "all" ||
		descriptors[0].AllocationGeneration != 1 ||
		descriptors[0].Command.RelationManifestDigest != machine || descriptors[0].LogicalSchemaDigest != replication.Digest(logical) ||
		descriptors[0].Command.ActivePolicyGeneration != source.SQL.Binding.Authority.ActivePolicyGeneration ||
		descriptors[0].Command.ProtectionEpoch != source.SQL.Binding.Authority.ProtectionEpoch ||
		descriptors[0].Command.OwnershipEpoch != source.SQL.Binding.Authority.OwnershipEpoch ||
		descriptors[0].Command.SchemaGeneration != source.SQL.Binding.Authority.SchemaGeneration ||
		descriptors[0].Command.RoutingVersion != source.SQL.Binding.Authority.RoutingVersion ||
		descriptors[0].Command.RouteGeneration != source.SQL.Binding.Authority.RouteGeneration ||
		profiles[0].Table != table.Table || !slices.Equal(profiles[0].PrimaryKeys, table.PrimaryKeys) || profiles[0].SchemaGeneration != source.SchemaGeneration ||
		profiles[0].LogicalSchemaDigest != replication.Digest(logical) {
		return errDevCluster
	}
	byNode := make(map[string]string, len(members))
	boundMember := false
	for _, member := range members {
		byNode[member.Node] = filepath.Join(devMemberRoot(member), "split-children")
		storeID, decodeErr := decodeDev16(member.Store)
		if decodeErr != nil {
			return decodeErr
		}
		if source.SQL.Binding.MemberID == member.Member && source.SQL.Binding.StoreID == storeID {
			boundMember = true
		}
	}
	if !boundMember {
		return errDevCluster
	}
	for _, replica := range source.Replicas {
		root, found := byNode[replica.Node]
		if !found || replica.ChildRoot != root {
			return errDevCluster
		}
		delete(byNode, replica.Node)
	}
	if len(byNode) != 0 {
		return errDevCluster
	}
	return nil
}

// A completed fragment preserves the initial schema proof even after an
// authorized ALTER changes the live catalog. The pure driver schema builders
// share the cold store's exact digest grammar without acquiring writer locks.
// A relation bundle has no pure builder: its proof is each member's sealed
// preparation identity, authenticated against the retained declaration by the
// same validator and digest functions the gateway applies to the split source.
func plannedDevPhysicalTableRoute(endpoints map[distribution.EndpointID]string, table devTableProvision, tableSchema devTableSchema, members []devClusterMember, group raftmember.GroupKey) (devPreparedRoute, error) {
	statement, err := query.PrepareDML(table.CreateTable)
	if err != nil {
		return devPreparedRoute{}, err
	}
	defer statement.Release()
	definition, err := statement.LowerTable()
	if err != nil {
		return devPreparedRoute{}, err
	}
	result := devPreparedRoute{
		leaders: make([]distribution.EndpointID, len(members)), replicas: make([]gateway.ReplicatedReplicaDescriptor, len(members)),
		schemaGeneration: 1,
	}
	placement := sqldriver.ReplicatedPlacementProfile{
		Format: sqldriver.ReplicatedPlacementProfileFormat, ShardKeys: slices.Clone(table.PrimaryKeys),
		TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	triggers, err := sqldriver.ReplicatedDeclaredTriggers(statement.Tree().CreateTable)
	if err != nil {
		return devPreparedRoute{}, err
	}
	schema := sqldriver.InitialReplicatedRelationSchema{Table: table.Table, PrimaryKeys: slices.Clone(table.PrimaryKeys), Triggers: triggers,
		LocalIndexes: tableSchema.locals, Schema: definition.Schema}
	for index, member := range members {
		node, nodeErr := decodeDev16(member.Node)
		store, storeErr := decodeDev16(member.Store)
		if nodeErr != nil || storeErr != nil {
			return devPreparedRoute{}, errDevCluster
		}
		binding := sqldriver.ReplicatedShardStoreBinding{
			ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation, TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
			Distribution: table.Distribution, Shard: "all", AllocationGeneration: 1,
			ShardIncarnation: group.ShardIncarnation, GroupID: group.GroupID, MemberID: member.Member, StoreID: store,
			Authority: sqldriver.ReplicatedAuthorityProfile{ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1, SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1},
		}
		var digest [sha256.Size]byte
		var logical [sha256.Size]byte
		var limits sqldriver.ReplicatedShardStoreLimits
		var relations []gateway.ReplicatedTableProfile
		if len(tableSchema.globals) == 0 {
			digest, limits, err = sqldriver.InitialReplicatedRelationManifest(binding, placement, schema)
			if err == nil {
				logical, err = sqldriver.InitialReplicatedLogicalSchemaDigest(binding, placement, schema)
			}
		} else {
			digest, logical, limits, relations, err = sealedDevPhysicalBundleRoute(member, table, tableSchema, binding, placement)
		}
		if err != nil {
			return devPreparedRoute{}, err
		}
		profile := gateway.ReplicatedTableProfile{
			Table: table.Table, Relation: 1, PrimaryKeys: slices.Clone(table.PrimaryKeys), SchemaGeneration: 1,
			LogicalSchemaDigest: logical, MaxKeyBytes: uint16(limits.MaxKeyBytes), MaxDocumentBytes: uint32(limits.MaxDocumentBytes),
		}
		if index == 0 {
			result.digest, result.table, result.relations = digest, profile, relations
		} else if result.digest != digest || !result.table.Equal(profile) || !slices.EqualFunc(result.relations, relations, func(a, b gateway.ReplicatedTableProfile) bool { return a.Equal(b) }) {
			return devPreparedRoute{}, errDevCluster
		}
		prefix := fmt.Sprintf("%s-member-%d", table.artifactStem(), index+1)
		result.leaders[index] = distribution.EndpointID(prefix)
		result.replicas[index] = gateway.ReplicatedReplicaDescriptor{
			Member: member.Member, Node: rafttransport.NodeID(node), StoreID: store, NodeIncarnation: 1,
			Endpoint: result.leaders[index], NativeEndpoint: distribution.EndpointID(prefix + "-native"), ControlEndpoint: distribution.EndpointID(prefix + "-control"),
		}
		endpoints[result.leaders[index]] = member.Peer
		endpoints[result.replicas[index].NativeEndpoint] = member.Native
		endpoints[result.replicas[index].ControlEndpoint] = member.Control
	}
	return result, nil
}

func sealedDevPhysicalBundleRoute(member devClusterMember, table devTableProvision, schema devTableSchema,
	binding sqldriver.ReplicatedShardStoreBinding, placement sqldriver.ReplicatedPlacementProfile,
) ([sha256.Size]byte, [sha256.Size]byte, sqldriver.ReplicatedShardStoreLimits, []gateway.ReplicatedTableProfile, error) {
	fail := func(err error) ([sha256.Size]byte, [sha256.Size]byte, sqldriver.ReplicatedShardStoreLimits, []gateway.ReplicatedTableProfile, error) {
		return [sha256.Size]byte{}, [sha256.Size]byte{}, sqldriver.ReplicatedShardStoreLimits{}, nil, err
	}
	raw, err := readDevFile(filepath.Join(member.GroupRoot, "sql-identity.vibejson"), 1<<20)
	if err != nil {
		return fail(err)
	}
	var identity sqldriver.ReplicatedShardStoreIdentity
	if err := identity.UnmarshalJSON(raw); err != nil || identity.Binding != binding ||
		identity.UserTable != table.Table || !slices.Equal(identity.UserPrimaryKeys, table.PrimaryKeys) ||
		identity.RelationSchemaGeneration != binding.Authority.SchemaGeneration {
		return fail(errors.Join(errDevCluster, err))
	}
	if err := sqldriver.ValidateReplicatedChildSchema(identity, table.CreateTable, schema.statements, schema.globalRelations(len(table.PrimaryKeys))); err != nil {
		return fail(err)
	}
	digest, err := sqldriver.ReplicatedSchemaManifest(identity, placement, schema.locals)
	if err != nil {
		return fail(err)
	}
	logical, err := sqldriver.ReplicatedRelationManifestDigest(identity)
	if err != nil {
		return fail(err)
	}
	relations, err := devGlobalRelationProfiles(identity, schema.globals, len(table.PrimaryKeys), binding.Authority.SchemaGeneration, replication.Digest(logical))
	if err != nil {
		return fail(err)
	}
	return digest, logical, identity.UserLimits, relations, nil
}

func reconcileDevPhysicalNodeGroup(member devClusterMember, appendMissing bool, expected *devReadAuthority) error {
	groupRaw, err := readDevFile(filepath.Join(member.GroupRoot, "serve-rf3.vibejson"), 4<<20)
	if err != nil {
		return fmt.Errorf("%w: group serving manifest read: %v", errDevCluster, err)
	}
	nodeRaw, err := readDevFile(member.ServeManifest, 4<<20)
	if err != nil {
		return fmt.Errorf("%w: node serving manifest read: %v", errDevCluster, err)
	}
	var source, groupSource map[string]json.RawMessage
	if err := json.Unmarshal(nodeRaw, &source); err != nil {
		return fmt.Errorf("%w: node serving manifest decode: %v", errDevCluster, err)
	}
	if err := validateDevReadAuthorityRaw(nodeRaw, expected); err != nil {
		return fmt.Errorf("%w: node serving read authority: %v", errDevCluster, err)
	}
	if err := validateDevReadAuthorityRaw(groupRaw, expected); err != nil {
		return fmt.Errorf("%w: group serving read authority: %v", errDevCluster, err)
	}
	if err := json.Unmarshal(groupRaw, &groupSource); err != nil {
		return fmt.Errorf("%w: group serving manifest decode: %v", errDevCluster, err)
	}
	var split map[string]json.RawMessage
	if err := json.Unmarshal(groupSource["split_control"], &split); err != nil || len(split["child_registry"]) == 0 {
		return fmt.Errorf("%w: group split-control child registry", errDevCluster)
	}
	bundle := map[string]json.RawMessage{"child_registry": split["child_registry"]}
	for _, key := range []string{"wal", "sql", "route", "members"} {
		bundle[key] = groupSource[key]
	}
	bundleRaw, err := orderedDevManifestObject(bundle, []string{"wal", "sql", "route", "child_registry", "members"})
	if err != nil {
		return err
	}
	var groups []json.RawMessage
	if err := json.Unmarshal(source["groups"], &groups); err != nil || len(groups) == 0 {
		return fmt.Errorf("%w: node group inventory", errDevCluster)
	}
	ordinal, err := devPhysicalGroupOrdinal(filepath.Dir(member.ServeManifest), member.GroupRoot)
	if err != nil {
		return fmt.Errorf("%w: node group ordinal: %v", errDevCluster, err)
	}
	for index, existing := range groups {
		if bytes.Equal(existing, bundleRaw) {
			if index != ordinal {
				return errDevCluster
			}
			return nil
		}
	}
	if !appendMissing || ordinal != len(groups) || len(groups) >= devPhysicalMaxGroups {
		return fmt.Errorf("%w: node group append fence append=%t ordinal=%d existing=%d max=%d", errDevCluster, appendMissing, ordinal, len(groups), devPhysicalMaxGroups)
	}
	if err := retainDevPhysicalManifest(member.ServeManifest, nodeRaw); err != nil {
		return fmt.Errorf("%w: retain node serving manifest: %v", errDevCluster, err)
	}
	groups = append(groups, bundleRaw)
	source["groups"], err = json.Marshal(groups)
	if err != nil {
		return fmt.Errorf("%w: encode node group inventory: %v", errDevCluster, err)
	}
	order := devNodeRuntimeManifestOrder(source)
	raw, err := orderedDevManifestObject(source, order)
	if err != nil {
		return fmt.Errorf("%w: order node serving manifest: %v", errDevCluster, err)
	}
	if err := replaceDevFile(member.ServeManifest, raw); err != nil {
		return fmt.Errorf("%w: publish node serving manifest: %v", errDevCluster, err)
	}
	return nil
}

// devNodeRuntimeManifestOrder is the one canonical order for rebuilding a
// physical node runtime after appending a prepared group.  The optional
// source seeds, catalog-genesis witness, read-authority proof, and embedded
// gateway must all survive that rewrite in the order consumed by parseRF3Manifest.
func devNodeRuntimeManifestOrder(fields map[string]json.RawMessage) []string {
	order := make([]string, 0, 16)
	if len(fields["node_log"]) != 0 {
		order = append(order, "node_log")
		if len(fields["node_incarnation"]) != 0 {
			order = append(order, "node_incarnation")
		}
	}
	order = append(order, "listeners", "tls", "authorization_policy")
	for _, key := range []string{"bootstrap_gateway_seeds", "canonical_source_seeds"} {
		if len(fields[key]) != 0 {
			order = append(order, key)
		}
	}
	order = append(order, "replica_control", "split_control")
	for _, key := range []string{"catalog_genesis", "read_authority", "gateway"} {
		if len(fields[key]) != 0 {
			order = append(order, key)
		}
	}
	order = append(order, "groups")
	return order
}

func retainDevPhysicalManifest(path string, raw []byte) error {
	directory := filepath.Join(filepath.Dir(path), "prepared-manifests")
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	digest := sha256.Sum256(raw)
	if err := writeDevFileOnce(filepath.Join(directory, hex.EncodeToString(digest[:])+".vibejson"), raw); err != nil {
		return err
	}
	return errors.Join(syncDevDir(directory), syncDevDir(filepath.Dir(path)))
}

// This file is a startup registration inventory, separate from immutable
// process configuration. Live CREATE registers its returned fragment through
// the gateway's authenticated catalog authority. Restart completes any prefix
// interrupted after preparation but before that registration.
func updateDevPhysicalGatewayCatalogs(cluster devClusterManifest, catalogs []string) error {
	if catalogs == nil {
		catalogs = []string{}
	}
	raw, err := marshalDevManifest(&catalogs)
	if err != nil {
		return err
	}
	return replaceDevFile(filepath.Join(filepath.Dir(cluster.CatalogPath), "table-catalogs.vibejson"), raw)
}

func persistDevPhysicalClusterManifest(root string, cluster devClusterManifest) error {
	raw, err := marshalDevManifest(&cluster)
	if err != nil {
		return err
	}
	return replaceDevFile(filepath.Join(root, "cluster.vibejson"), raw)
}

// discardDevPhysicalTablePlan removes an unfinished table: the newest plan,
// whose group roots are the last group of each of its three nodes. Each step
// is ordered so an interruption leaves a state the next ensure resumes from:
//
//  1. Withdraw the group from each node's serving manifest and delete the
//     member roots and preparation files. The durable plan still names them,
//     so an interruption here re-prepares from nothing.
//  2. Drop the group roots from cluster.vibejson. If tables.vibejson still
//     lists the plan, plan reconciliation re-reserves the same roots.
//  3. Drop the plan from tables.vibejson and release its placement ordinal,
//     so the next table takes the same placement and group names.
func discardDevPhysicalTablePlan(root string, cluster *devClusterManifest, inventory *devTableInventory, inventoryPath string, tableIndex int) error {
	if tableIndex != len(inventory.Tables)-1 {
		return fmt.Errorf("%w: only the newest table plan can be discarded", errDevCluster)
	}
	table := inventory.Tables[tableIndex]
	if table.PlacementOrdinal+1 != inventory.NextPlacement {
		return fmt.Errorf("%w: table plan is not the newest placement", errDevCluster)
	}
	placement := devPhysicalPlacement(int(cluster.PhysicalNodes), int(table.PlacementOrdinal)+3)
	for index, nodeIndex := range placement {
		node := cluster.NodeManifests[nodeIndex]
		groupRoot := table.GroupRoots[index]
		ordinal, err := devPhysicalGroupOrdinal(filepath.Dir(node.ServeManifest), groupRoot)
		if err != nil || node.ServeManifest != table.ServeManifests[index] ||
			ordinal < len(node.Groups) && (ordinal != len(node.Groups)-1 || node.Groups[ordinal] != groupRoot) {
			return errors.Join(errDevCluster, err)
		}
		if err := withdrawDevPhysicalNodeGroup(node.ServeManifest, ordinal); err != nil {
			return err
		}
		if err := os.RemoveAll(groupRoot); err != nil {
			return err
		}
	}
	stem := table.artifactStem()
	for _, name := range []string{
		stem + "-catalog.vibejson", stem + devTableProvisionBundleSuffix,
		"prepare-" + stem + "-member-1.vibejson", "prepare-" + stem + "-member-2.vibejson", "prepare-" + stem + "-member-3.vibejson",
	} {
		if err := os.Remove(filepath.Join(root, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	for index, nodeIndex := range placement {
		groups := cluster.NodeManifests[nodeIndex].Groups
		if n := len(groups); n != 0 && groups[n-1] == table.GroupRoots[index] {
			cluster.NodeManifests[nodeIndex].Groups = groups[:n-1]
		}
	}
	if err := persistDevPhysicalClusterManifest(root, *cluster); err != nil {
		return err
	}
	inventory.Tables = inventory.Tables[:tableIndex]
	inventory.NextPlacement--
	raw, err := marshalDevManifest(inventory)
	if err != nil {
		return err
	}
	return replaceDevFile(inventoryPath, raw)
}

// withdrawDevPhysicalNodeGroup removes group ordinal from a node's serving
// manifest when preparation had already appended it as the last group. The
// node has not loaded it: nodes reload only after provisioning succeeds.
func withdrawDevPhysicalNodeGroup(serveManifest string, ordinal int) error {
	nodeRaw, err := readDevFile(serveManifest, 4<<20)
	if err != nil {
		return fmt.Errorf("%w: node serving manifest read: %v", errDevCluster, err)
	}
	var source map[string]json.RawMessage
	if err := json.Unmarshal(nodeRaw, &source); err != nil {
		return fmt.Errorf("%w: node serving manifest decode: %v", errDevCluster, err)
	}
	var groups []json.RawMessage
	if err := json.Unmarshal(source["groups"], &groups); err != nil || len(groups) == 0 {
		return fmt.Errorf("%w: node group inventory", errDevCluster)
	}
	switch {
	case ordinal >= len(groups):
		return nil
	case ordinal != len(groups)-1 || ordinal == 0:
		return fmt.Errorf("%w: node group %d is not the newest group", errDevCluster, ordinal)
	}
	source["groups"], err = json.Marshal(groups[:ordinal])
	if err != nil {
		return err
	}
	raw, err := orderedDevManifestObject(source, devNodeRuntimeManifestOrder(source))
	if err != nil {
		return err
	}
	return replaceDevFile(serveManifest, raw)
}
