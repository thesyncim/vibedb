package main

import (
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibejson"
)

// Each transport has a one-to-one mapping between nodes and addresses.
// A repeated node must keep its address. Only a new node can claim a new one.
type rf3AddressRoster struct {
	byNode    map[rafttransport.NodeID]string
	addresses bytemap.Set
}

func (r *rf3AddressRoster) add(node rafttransport.NodeID, address string) bool {
	if prior, ok := r.byNode[node]; ok {
		return prior == address
	}
	if !r.addresses.AddString(address) {
		return false
	}
	r.byNode[node] = address
	return true
}

func parseRF3ManifestGroups(node vibejson.Node, nodeLog *rf3NodeLogManifest) ([]rf3ManifestGroup, error) {
	count, ok := node.ArrayLen()
	if !ok || count > maxRF3ManifestGroups || count == 0 && nodeLog == nil {
		return nil, errInvalidRF3Manifest
	}
	iter, _ := node.ArrayIter()
	groups := make([]rf3ManifestGroup, 0, count)
	var paths bytemap.Set
	paths.Reserve(count * 5)
	if nodeLog != nil {
		paths.AddString(nodeLog.Path)
		paths.AddString(nodeLog.KeyMaterialPath)
	}
	groupKeys := make(map[raftmember.GroupKey]struct{}, count)
	peers := rf3AddressRoster{byNode: make(map[rafttransport.NodeID]string, rf3ManifestMembers)}
	native := rf3AddressRoster{byNode: make(map[rafttransport.NodeID]string, rf3ManifestMembers)}
	for index := 0; index < count; index++ {
		value, present := iter.Next()
		if !present {
			return nil, errInvalidRF3Manifest
		}
		group, err := parseRF3ManifestGroup(value)
		if err != nil {
			return nil, err
		}
		if _, duplicate := groupKeys[group.Route.Group]; duplicate {
			return nil, errInvalidRF3Manifest
		}
		groupKeys[group.Route.Group] = struct{}{}
		sharedKey := nodeLog != nil && group.WAL.KeyID == nodeLog.KeyID && group.WAL.KeyMaterialPath == nodeLog.KeyMaterialPath
		if !sharedKey && !paths.AddString(group.WAL.KeyMaterialPath) {
			return nil, errInvalidRF3Manifest
		}
		for _, path := range [...]string{
			group.WAL.Path, group.SQL.Path,
			group.SQL.IdentityPath, group.SQL.ApplyIdentityPath,
			group.Route.MemberRoot, group.Route.SplitRuntimeRoot,
			group.Route.MembershipGrantPath,
			group.ChildRegistry.Root, group.ChildRegistry.StaticBootstrapPath,
		} {
			if !paths.AddString(path) {
				return nil, errInvalidRF3Manifest
			}
		}
		for _, member := range group.Members {
			if !peers.add(member.NodeID, member.PeerAddress) ||
				member.NativeAddress != "" && !native.add(member.NodeID, member.NativeAddress) {
				return nil, errInvalidRF3Manifest
			}
		}
		groups = append(groups, group)
	}
	if _, extra := iter.Next(); extra {
		return nil, errInvalidRF3Manifest
	}
	return groups, nil
}

func parseRF3ManifestGroup(node vibejson.Node) (rf3ManifestGroup, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestGroup{}, errInvalidRF3Manifest
	}
	var group rf3ManifestGroup
	value, err := nextRF3Field(&fields, `"wal"`)
	if err != nil {
		return group, err
	}
	if err := group.parseStorage(&fields, value); err != nil {
		return group, err
	}
	value, err = nextRF3Field(&fields, `"child_registry"`)
	if err != nil {
		return group, err
	}
	if group.ChildRegistry, err = parseRF3ManifestSplitChildRegistry(value); err != nil {
		return group, err
	}
	if group.ChildRegistry.Root != filepath.Join(group.Route.MemberRoot, "split-children") {
		return group, errInvalidRF3Manifest
	}
	value, err = nextRF3Field(&fields, `"members"`)
	if err != nil {
		return group, err
	}
	if group.Members, group.MemberCount, err = parseRF3ManifestMembers(value, false); err != nil {
		return group, err
	}
	if value, ok := takeRF3Field(&fields, `"enrolled_target"`); ok {
		target, err := parseRF3ManifestEnrolledTarget(value, group.Members[:])
		if err != nil {
			return group, err
		}
		group.EnrolledTarget = &target
	}
	if _, _, extra := fields.Next(); extra {
		return group, errInvalidRF3Manifest
	}
	if err := validateRF3ManifestGroupRoute(group); err != nil {
		return group, err
	}
	if err := validateRF3SplitChildRegistryRoster(group.ChildRegistry, []rf3ManifestGroup{group}); err != nil {
		return group, err
	}
	return group, nil
}

func (group *rf3ManifestGroup) parseStorage(fields *vibejson.ObjectIter, value vibejson.Node) error {
	var err error
	if group.WAL, err = parseRF3ManifestWAL(value); err != nil {
		return err
	}
	value, err = nextRF3Field(fields, `"sql"`)
	if err != nil {
		return err
	}
	if group.SQL, err = parseRF3ManifestSQL(value); err != nil {
		return err
	}
	value, err = nextRF3Field(fields, `"route"`)
	if err != nil {
		return err
	}
	if group.Route, err = parseRF3ManifestGroupRoute(value); err != nil {
		return err
	}
	return nil
}

func validateRF3ManifestGroupRoute(group rf3ManifestGroup) error {
	route := group.Route
	found := false
	for _, member := range group.Members[:group.MemberCount] {
		if member.MemberID == route.MemberID {
			found = true
			break
		}
	}
	if !found && group.EnrolledTarget != nil && group.EnrolledTarget.MemberID == route.MemberID &&
		group.EnrolledTarget.StoreID == route.StoreID {
		found = true
	}
	if !found {
		return errInvalidRF3Manifest
	}
	for _, path := range [...]string{
		group.WAL.Path, group.SQL.Path, group.SQL.IdentityPath, group.SQL.ApplyIdentityPath,
	} {
		relative, err := filepath.Rel(route.MemberRoot, path)
		if err != nil || relative == "." || relative == ".." ||
			strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			return errInvalidRF3Manifest
		}
	}
	return nil
}

func parseRF3ManifestGroupRoute(node vibejson.Node) (rf3ManifestGroupRoute, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestGroupRoute{}, errInvalidRF3Manifest
	}
	var route rf3ManifestGroupRoute
	fixed := []*[16]byte{
		&route.Group.ClusterID, &route.Group.ClusterIncarnation,
		&route.Group.ShardIncarnation, &route.Group.GroupID, &route.StoreID,
	}
	names := [...]string{
		`"cluster_id"`, `"cluster_incarnation"`, `"shard_incarnation"`, `"group_id"`, `"store_id"`,
	}
	for index := 0; index < 2; index++ {
		value, err := nextRF3Field(&fields, names[index])
		if err != nil {
			return route, err
		}
		decoded, err := rf3ManifestNodeID(value)
		if err != nil {
			return route, err
		}
		*fixed[index] = [16]byte(decoded)
	}
	value, err := nextRF3Field(&fields, `"topology_recovery_epoch"`)
	if err != nil {
		return route, err
	}
	if route.Group.TopologyRecoveryEpoch, err = rf3ManifestPositiveUint64(value); err != nil {
		return route, err
	}
	for index := 2; index < 4; index++ {
		value, err = nextRF3Field(&fields, names[index])
		if err != nil {
			return route, err
		}
		decoded, err := rf3ManifestNodeID(value)
		if err != nil {
			return route, err
		}
		*fixed[index] = [16]byte(decoded)
	}
	value, err = nextRF3Field(&fields, `"distribution"`)
	if err != nil {
		return route, err
	}
	if route.Distribution, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
		return route, err
	}
	value, err = nextRF3Field(&fields, `"shard"`)
	if err != nil {
		return route, err
	}
	if route.Shard, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
		return route, err
	}
	value, err = nextRF3Field(&fields, `"allocation_generation"`)
	if err != nil {
		return route, err
	}
	if route.AllocationGeneration, err = rf3ManifestPositiveUint64(value); err != nil {
		return route, err
	}
	value, err = nextRF3Field(&fields, `"member_id"`)
	if err != nil {
		return route, err
	}
	if route.MemberID, err = rf3ManifestPositiveUint64(value); err != nil {
		return route, err
	}
	value, err = nextRF3Field(&fields, names[4])
	if err != nil {
		return route, err
	}
	decodedStore, err := rf3ManifestNodeID(value)
	if err != nil {
		return route, err
	}
	route.StoreID = [16]byte(decodedStore)
	paths := []*string{&route.MemberRoot, &route.SplitRuntimeRoot, &route.MembershipGrantPath}
	pathNames := [...]string{`"member_root"`, `"split_runtime_root"`, `"membership_grant_path"`}
	for index := range paths {
		value, err = nextRF3Field(&fields, pathNames[index])
		if err != nil {
			return route, err
		}
		if *paths[index], err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil ||
			!filepath.IsAbs(*paths[index]) || filepath.Clean(*paths[index]) != *paths[index] {
			return rf3ManifestGroupRoute{}, errInvalidRF3Manifest
		}
	}
	if _, _, extra := fields.Next(); extra || route.MemberRoot == string(filepath.Separator) ||
		route.SplitRuntimeRoot != filepath.Join(route.MemberRoot, "split-runtime") ||
		route.MembershipGrantPath != filepath.Join(route.MemberRoot, "membership-grant") {
		return rf3ManifestGroupRoute{}, errInvalidRF3Manifest
	}
	return route, nil
}

func parseRF3ManifestWAL(node vibejson.Node) (rf3ManifestWAL, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestWAL{}, errInvalidRF3Manifest
	}
	var result rf3ManifestWAL
	value, err := nextRF3Field(&fields, `"path"`)
	if err != nil {
		return result, err
	}
	if result.Path, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
		return rf3ManifestWAL{}, err
	}
	value, err = nextRF3Field(&fields, `"key_id"`)
	if err != nil {
		return rf3ManifestWAL{}, err
	}
	if result.KeyID, err = rf3ManifestString(value, raftstore.MaxKeyIDBytes); err != nil {
		return rf3ManifestWAL{}, err
	}
	value, err = nextRF3Field(&fields, `"key_material_path"`)
	if err != nil {
		return rf3ManifestWAL{}, err
	}
	if result.KeyMaterialPath, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
		return rf3ManifestWAL{}, err
	}
	value, err = nextRF3Field(&fields, `"max_file_bytes"`)
	if err != nil {
		return rf3ManifestWAL{}, err
	}
	if result.Options.MaxFileBytes, err = rf3ManifestPositiveInt64(value); err != nil {
		return rf3ManifestWAL{}, err
	}
	value, err = nextRF3Field(&fields, `"max_record_bytes"`)
	if err != nil {
		return rf3ManifestWAL{}, err
	}
	if result.Options.MaxRecordBytes, err = rf3ManifestPositiveInt(value); err != nil {
		return rf3ManifestWAL{}, err
	}
	value, err = nextRF3Field(&fields, `"max_records"`)
	if err != nil {
		return rf3ManifestWAL{}, err
	}
	if result.Options.MaxRecords, err = rf3ManifestPositiveUint64(value); err != nil {
		return rf3ManifestWAL{}, err
	}
	value, err = nextRF3Field(&fields, `"max_entries"`)
	if err != nil {
		return rf3ManifestWAL{}, err
	}
	if result.Options.MaxEntries, err = rf3ManifestPositiveUint64(value); err != nil {
		return rf3ManifestWAL{}, err
	}
	value, err = nextRF3Field(&fields, `"max_live_bytes"`)
	if err != nil {
		return rf3ManifestWAL{}, err
	}
	if result.Options.MaxLiveBytes, err = rf3ManifestPositiveInt64(value); err != nil {
		return rf3ManifestWAL{}, err
	}
	if _, _, extra := fields.Next(); extra {
		return rf3ManifestWAL{}, errInvalidRF3Manifest
	}
	return result, nil
}

func parseRF3ManifestSQL(node vibejson.Node) (rf3ManifestSQL, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestSQL{}, errInvalidRF3Manifest
	}
	var result rf3ManifestSQL
	values := []*string{&result.Path, &result.IdentityPath, &result.ApplyIdentityPath}
	names := [...]string{`"path"`, `"identity_path"`, `"apply_identity_path"`}
	for index := range names {
		value, err := nextRF3Field(&fields, names[index])
		if err != nil {
			return rf3ManifestSQL{}, err
		}
		if *values[index], err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
			return rf3ManifestSQL{}, err
		}
	}
	if _, _, extra := fields.Next(); extra {
		return rf3ManifestSQL{}, errInvalidRF3Manifest
	}
	return result, nil
}
