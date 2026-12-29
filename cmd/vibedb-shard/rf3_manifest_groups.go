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
	o := newRF3Obj(&fields)
	route := rf3ManifestGroupRoute{
		Group: raftmember.GroupKey{
			ClusterID:             [16]byte(o.nodeID(`"cluster_id"`)),
			ClusterIncarnation:    [16]byte(o.nodeID(`"cluster_incarnation"`)),
			TopologyRecoveryEpoch: o.posU64(`"topology_recovery_epoch"`),
			ShardIncarnation:      [16]byte(o.nodeID(`"shard_incarnation"`)),
			GroupID:               [16]byte(o.nodeID(`"group_id"`)),
		},
		Distribution:         o.str(`"distribution"`, maxRF3ManifestStringBytes),
		Shard:                o.str(`"shard"`, maxRF3ManifestStringBytes),
		AllocationGeneration: o.posU64(`"allocation_generation"`),
		MemberID:             o.posU64(`"member_id"`),
		StoreID:              [16]byte(o.nodeID(`"store_id"`)),
		MemberRoot:           o.absPath(`"member_root"`, false),
		SplitRuntimeRoot:     o.absPath(`"split_runtime_root"`, false),
		MembershipGrantPath:  o.absPath(`"membership_grant_path"`, false),
	}
	if err := o.end(); err != nil ||
		route.SplitRuntimeRoot != filepath.Join(route.MemberRoot, "split-runtime") ||
		route.MembershipGrantPath != filepath.Join(route.MemberRoot, "membership-grant") {
		return rf3ManifestGroupRoute{}, errInvalidRF3Manifest
	}
	return route, nil
}

func parseRF3ManifestWAL(node vibejson.Node) (rf3ManifestWAL, error) {
	w, path, err := parseRF3WALFields(node, true)
	w.Path = path
	return w, err
}

func parseRF3WALFields(node vibejson.Node, withPath bool) (rf3ManifestWAL, string, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestWAL{}, "", errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	var path string
	if withPath {
		path = o.str(`"path"`, maxRF3ManifestStringBytes)
	}
	keyID := o.str(`"key_id"`, raftstore.MaxKeyIDBytes)
	var keyMaterialPath string
	if withPath {
		keyMaterialPath = o.str(`"key_material_path"`, maxRF3ManifestStringBytes)
	} else {
		keyMaterialPath = o.absPath(`"key_material_path"`, false)
	}
	result := rf3ManifestWAL{
		KeyID: keyID, KeyMaterialPath: keyMaterialPath,
		Options: raftstore.Options{
			MaxFileBytes:   o.posI64(`"max_file_bytes"`),
			MaxRecordBytes: o.posInt(`"max_record_bytes"`),
			MaxRecords:     o.posU64(`"max_records"`),
			MaxEntries:     o.posU64(`"max_entries"`),
			MaxLiveBytes:   o.posI64(`"max_live_bytes"`),
		},
	}
	if err := o.end(); err != nil {
		return rf3ManifestWAL{}, "", err
	}
	return result, path, nil
}

func parseRF3ManifestSQL(node vibejson.Node) (rf3ManifestSQL, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestSQL{}, errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	result := rf3ManifestSQL{
		Path:              o.str(`"path"`, maxRF3ManifestStringBytes),
		IdentityPath:      o.str(`"identity_path"`, maxRF3ManifestStringBytes),
		ApplyIdentityPath: o.str(`"apply_identity_path"`, maxRF3ManifestStringBytes),
	}
	if err := o.end(); err != nil {
		return rf3ManifestSQL{}, err
	}
	return result, nil
}
