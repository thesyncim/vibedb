package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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
		found, err := inventory.hasDeclaration(declared)
		if err != nil {
			return err
		}
		if found {
			continue
		}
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
	files, err := readDevTableArtifacts(root, table)
	if err != nil {
		return false, err
	}
	bundleCatalog, err := files.catalog(table.Table)
	if err != nil {
		return false, err
	}
	// The immutable fragment is published only after all three stores pass
	// cold validation. A completed table may already have live writers or a
	// newer schema generation; validate its original proof without reopening
	// or freezing those live SQL/apply identities.
	completed := files.fragment != nil || files.bundle != nil
	unfinished = !completed
	members, group, err := prepareDevPhysicalTable(root, binary, *cluster, table, completed)
	if err != nil {
		return unfinished, fmt.Errorf("%w: physical table %q preparation: %v", errDevCluster, table.Table, err)
	}
	if files.bundle != nil {
		expected, expectedErr := buildDevPhysicalTableProvision(table, members, group, true)
		if expectedErr != nil || !bytes.Equal(expected, bundleCatalog) {
			return unfinished, fmt.Errorf("%w: physical table %q retained provision proof: %v", errDevCluster, table.Table, expectedErr)
		}
		if err := validateDevPhysicalTableSplitSource(root, files.bundle, table, members, group, cluster.NodeLog); err != nil {
			return unfinished, fmt.Errorf("%w: physical table %q retained split source: %v", errDevCluster, table.Table, err)
		}
		if files.fragment == nil {
			if err := writeDevFileOnce(files.path, expected); err != nil {
				return unfinished, fmt.Errorf("%w: physical table %q retained fragment: %v", errDevCluster, table.Table, err)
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
			provision, files.bundle, err = gateway.EncodeReplicatedTableProvision(addition, sourceRaw)
		} else if table.ProvisionBundleFormat != gateway.ReplicatedTableProvisionBundleFormat {
			// A legacy table can still publish its original fragment.
			provision, err = gateway.AppendReplicatedTableProvision(nil, addition)
		} else {
			return unfinished, fmt.Errorf("%w: physical table %q split source: %v", errDevCluster, table.Table, sourceErr)
		}
		if err != nil {
			return unfinished, fmt.Errorf("%w: physical table %q provision build: %v", errDevCluster, table.Table, err)
		}
		if files.fragment != nil && !bytes.Equal(files.fragment, provision) {
			return unfinished, fmt.Errorf("%w: retained table fragment differs from prepared identity", errDevCluster)
		}
		if err := writeDevFileOnce(files.path, provision); err != nil {
			return unfinished, fmt.Errorf("%w: physical table %q fragment write: %v", errDevCluster, table.Table, err)
		}
		if sourceErr != nil {
			cluster.additionalCatalogs = append(cluster.additionalCatalogs, files.path)
			return false, nil
		}
		if err := writeDevFileOnce(files.bundlePath, files.bundle); err != nil {
			return unfinished, fmt.Errorf("%w: physical table %q split bundle write: %v", errDevCluster, table.Table, err)
		}
	}
	// Upgrade the inventory only after a retained or newly written bundle
	// and its immutable fragment have both passed validation.
	if table.ProvisionBundleFormat != gateway.ReplicatedTableProvisionBundleFormat {
		inventory.Tables[tableIndex].ProvisionBundleFormat = gateway.ReplicatedTableProvisionBundleFormat
		raw, marshalErr := marshalDevManifest(inventory)
		if marshalErr != nil {
			return unfinished, fmt.Errorf("%w: physical table %q inventory upgrade: %v", errDevCluster, table.Table, marshalErr)
		}
		if err := replaceDevFile(inventoryPath, raw); err != nil {
			return unfinished, fmt.Errorf("%w: physical table %q inventory upgrade write: %v", errDevCluster, table.Table, err)
		}
	}
	cluster.additionalCatalogs = append(cluster.additionalCatalogs, files.bundlePath)
	return false, nil
}

func planDevPhysicalTable(cluster devClusterManifest, declared devTableProvision, ordinal uint64) (devTableProvision, error) {
	table := devTableProvision{Table: declared.Table, PrimaryKeys: slices.Clone(declared.PrimaryKeys), CreateTable: declared.CreateTable,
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
	err := table.allocateIdentities()
	return table, err
}

func reserveDevPhysicalTablePlans(cluster *devClusterManifest, inventory devTableInventory) error {
	if inventory.NextPlacement > uint64(cluster.PhysicalNodes)*devPhysicalMaxGroups/devClusterRF3 {
		return errDevCluster
	}
	next := append([]devPhysicalNode(nil), cluster.NodeManifests...)
	for index := range next {
		next[index].Groups = append([]string(nil), next[index].Groups...)
	}
	var seenNames, seenIDs, seenRoots bytemap.Set
	for _, members := range [][]devClusterMember{cluster.Members, cluster.LedgerMembers, cluster.DataMembers} {
		for _, member := range members {
			seenRoots.AddString(member.GroupRoot)
			seenIDs.AddString(member.Store)
		}
	}
	var priorOrdinal uint64
	for tableIndex, table := range inventory.Tables {
		declared, err := declareDevTable(table.CreateTable, table.Indexes, table.GlobalIndexes)
		name := declared.Table
		if err != nil || !sameDevTableDeclaration(declared, table) || !slices.Equal(declared.PrimaryKeys, table.PrimaryKeys) || seenNames.HasString(name) ||
			table.PlacementOrdinal >= inventory.NextPlacement || tableIndex > 0 && table.PlacementOrdinal <= priorOrdinal ||
			len(table.GroupID) != 32 || table.Distribution != "table-"+name+"-"+table.GroupID[:12] {
			return errors.Join(errDevCluster, err)
		}
		relations, err := devTableRelationNames(table)
		if err != nil {
			return err
		}
		for _, relation := range relations {
			if !seenNames.AddString(relation) {
				return fmt.Errorf("%w: relation %q is owned by two tables", errDevCluster, relation)
			}
		}
		priorOrdinal = table.PlacementOrdinal
		for _, encoded := range append([]string{table.GroupID, table.ShardIncarnation}, table.Stores[:]...) {
			if _, err := decodeDev16(encoded); err != nil || !seenIDs.AddString(encoded) {
				return errors.Join(errDevCluster, err)
			}
		}
		placement := devPhysicalPlacement(int(cluster.PhysicalNodes), int(table.PlacementOrdinal)+3)
		for index, nodeIndex := range placement {
			node := &next[nodeIndex]
			groupRoot := table.GroupRoots[index]
			ordinal, err := devPhysicalGroupOrdinal(filepath.Dir(node.ServeManifest), groupRoot)
			if err != nil || table.PhysicalNodes[index] != node.Node || table.ServeManifests[index] != node.ServeManifest || !seenRoots.AddString(groupRoot) || ordinal >= devPhysicalMaxGroups {
				return errors.Join(errDevCluster, err)
			}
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
