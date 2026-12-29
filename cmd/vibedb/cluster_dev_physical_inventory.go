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
)

func reconcileDevPhysicalNodeGroup(member devClusterMember, appendMissing bool, expected *devReadAuthority) error {
	groupRaw, err := readDevFile(filepath.Join(member.GroupRoot, "serve-rf3.vibejson"), 4<<20)
	if err != nil {
		return fmt.Errorf("%w: group serving manifest read: %v", errDevCluster, err)
	}
	nodeRaw, err := readDevFile(member.ServeManifest, 4<<20)
	if err != nil {
		return fmt.Errorf("%w: node serving manifest read: %v", errDevCluster, err)
	}
	var groups []json.RawMessage
	source, err := devManifestFields(nodeRaw, &groups)
	if err != nil {
		return fmt.Errorf("%w: node serving manifest decode: %v", errDevCluster, err)
	}
	if err := validateDevReadAuthorityFields(source, expected); err != nil {
		return fmt.Errorf("%w: node serving read authority: %v", errDevCluster, err)
	}
	groupSource, err := devManifestFields(groupRaw, nil)
	if err != nil {
		return fmt.Errorf("%w: group serving manifest decode: %v", errDevCluster, err)
	}
	if err := validateDevReadAuthorityFields(groupSource, expected); err != nil {
		return fmt.Errorf("%w: group serving read authority: %v", errDevCluster, err)
	}
	split, err := devManifestFields(groupSource.value("split_control"), nil)
	if err != nil {
		return fmt.Errorf("%w: group split-control child registry", errDevCluster)
	}
	bundleRaw, err := groupSource.groupBundle(&split)
	if err != nil {
		return err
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
	encodedGroups, err := json.Marshal(groups)
	if err != nil {
		return fmt.Errorf("%w: encode node group inventory: %v", errDevCluster, err)
	}
	source.set("groups", encodedGroups)
	var orderBuf [16]string
	order := appendDevNodeRuntimeManifestOrder(orderBuf[:0], source)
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
func devNodeRuntimeManifestOrder(fields devManifestFieldMap) []string {
	return appendDevNodeRuntimeManifestOrder(make([]string, 0, 16), fields)
}

func appendDevNodeRuntimeManifestOrder(dst []string, fields devManifestFieldMap) []string {
	if len(fields.value("node_log")) != 0 {
		dst = append(dst, "node_log")
		if len(fields.value("node_incarnation")) != 0 {
			dst = append(dst, "node_incarnation")
		}
	}
	dst = append(dst, "listeners", "tls", "authorization_policy")
	for _, key := range [...]string{"bootstrap_gateway_seeds", "canonical_source_seeds"} {
		if len(fields.value(key)) != 0 {
			dst = append(dst, key)
		}
	}
	dst = append(dst, "replica_control", "split_control")
	for _, key := range [...]string{"catalog_genesis", "read_authority", "gateway"} {
		if len(fields.value(key)) != 0 {
			dst = append(dst, key)
		}
	}
	return append(dst, "groups")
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
	var groups []json.RawMessage
	source, err := devManifestFields(nodeRaw, &groups)
	if err != nil {
		return fmt.Errorf("%w: node serving manifest decode: %v", errDevCluster, err)
	}
	switch {
	case ordinal >= len(groups):
		return nil
	case ordinal != len(groups)-1 || ordinal == 0:
		return fmt.Errorf("%w: node group %d is not the newest group", errDevCluster, ordinal)
	}
	encodedGroups, err := json.Marshal(groups[:ordinal])
	if err != nil {
		return err
	}
	source.set("groups", encodedGroups)
	var orderBuf [16]string
	raw, err := orderedDevManifestObject(source, appendDevNodeRuntimeManifestOrder(orderBuf[:0], source))
	if err != nil {
		return err
	}
	return replaceDevFile(serveManifest, raw)
}
