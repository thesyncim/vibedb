package main

import (
	"bytes"
	"math"

	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibejson"
)

func parseRF3BootstrapGatewaySeeds(node vibejson.Node) ([]nodecontrol.BootstrapGatewaySeed, error) {
	count, ok := node.ArrayLen()
	if !ok || count == 0 || count > nodecontrol.MaxBootstrapGatewaySeeds {
		return nil, errInvalidRF3Manifest
	}
	raw := node.Raw().Bytes()
	seeds := make([]nodecontrol.BootstrapGatewaySeed, count)
	if err := vibejson.Unmarshal(raw, &seeds); err != nil {
		return nil, errInvalidRF3Manifest
	}
	canonical, err := vibejson.Marshal(&seeds)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, errInvalidRF3Manifest
	}
	seen := make(map[rafttransport.NodeID]struct{}, len(seeds))
	for _, seed := range seeds {
		if !seed.Valid() {
			return nil, errInvalidRF3Manifest
		}
		if _, found := seen[seed.NodeID]; found {
			return nil, errInvalidRF3Manifest
		}
		seen[seed.NodeID] = struct{}{}
	}
	return seeds, nil
}

func parseRF3ManifestListeners(node vibejson.Node) (rf3ManifestListeners, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestListeners{}, errInvalidRF3Manifest
	}
	var result rf3ManifestListeners
	value, err := nextRF3Field(&fields, `"peer"`)
	if err != nil {
		return result, err
	}
	if result.Peer, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
		return rf3ManifestListeners{}, err
	}
	value, err = nextRF3Field(&fields, `"native"`)
	if err != nil {
		return rf3ManifestListeners{}, err
	}
	if result.Native, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
		return rf3ManifestListeners{}, err
	}
	value, err = nextRF3Field(&fields, `"snapshot"`)
	if err != nil {
		return result, err
	}
	if result.Snapshot, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
		return rf3ManifestListeners{}, err
	}
	value, err = nextRF3Field(&fields, `"control"`)
	if err != nil {
		return result, err
	}
	if result.Control, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
		return rf3ManifestListeners{}, err
	}
	if _, _, extra := fields.Next(); extra {
		return rf3ManifestListeners{}, errInvalidRF3Manifest
	}
	return result, nil
}

func parseRF3ManifestTLS(node vibejson.Node) (rf3ManifestTLS, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestTLS{}, errInvalidRF3Manifest
	}
	var result rf3ManifestTLS
	values := []*string{&result.Certificate, &result.Key, &result.Roots, &result.IdentityOID}
	names := [...]string{`"certificate"`, `"key"`, `"roots"`, `"identity_oid"`}
	for index := range names {
		value, err := nextRF3Field(&fields, names[index])
		if err != nil {
			return rf3ManifestTLS{}, err
		}
		if *values[index], err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
			return rf3ManifestTLS{}, err
		}
	}
	if key, node, extra := fields.Next(); extra {
		if !bytes.Equal(key.Raw().Bytes(), []byte(`"peer_keys"`)) {
			return rf3ManifestTLS{}, errInvalidRF3Manifest
		}
		if err := vibejson.Unmarshal(node.Raw().Bytes(), &result.PeerKeys); err != nil {
			return rf3ManifestTLS{}, errInvalidRF3Manifest
		}
		if len(result.PeerKeys) == 0 || len(result.PeerKeys) > 256 {
			return rf3ManifestTLS{}, errInvalidRF3Manifest
		}
		seen := make(map[rafttransport.NodeID]bool, len(result.PeerKeys))
		for _, pin := range result.PeerKeys {
			var nodeID rafttransport.NodeID
			var digest [32]byte
			if !decodeRF3FixedHex(pin.NodeID, nodeID[:], false) || !decodeRF3FixedHex(pin.KeyDigest, digest[:], false) || seen[nodeID] {
				return rf3ManifestTLS{}, errInvalidRF3Manifest
			}
			seen[nodeID] = true
		}
		if _, _, extra := fields.Next(); extra {
			return rf3ManifestTLS{}, errInvalidRF3Manifest
		}
	}
	return result, nil
}

func parseRF3ManifestMembers(node vibejson.Node, developmentOnly bool) ([rf3ManifestMembers]rf3ManifestMember, uint8, error) {
	var result [rf3ManifestMembers]rf3ManifestMember
	count, ok := node.ArrayLen()
	if !ok || count != len(result) && (!developmentOnly || count != 1) {
		return result, 0, errInvalidRF3Manifest
	}
	members, _ := node.ArrayIter()
	for index := 0; index < count; index++ {
		node, present := members.Next()
		if !present {
			return [rf3ManifestMembers]rf3ManifestMember{}, 0, errInvalidRF3Manifest
		}
		member, err := parseRF3ManifestMember(node)
		if err != nil || index > 0 && member.MemberID <= result[index-1].MemberID {
			return [rf3ManifestMembers]rf3ManifestMember{}, 0, errInvalidRF3Manifest
		}
		for prior := 0; prior < index; prior++ {
			if member.NodeID == result[prior].NodeID || member.PeerAddress == result[prior].PeerAddress {
				return [rf3ManifestMembers]rf3ManifestMember{}, 0, errInvalidRF3Manifest
			}
		}
		result[index] = member
	}
	if _, extra := members.Next(); extra {
		return [rf3ManifestMembers]rf3ManifestMember{}, 0, errInvalidRF3Manifest
	}
	return result, uint8(count), nil
}

func parseRF3ManifestMember(node vibejson.Node) (rf3ManifestMember, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestMember{}, errInvalidRF3Manifest
	}
	var result rf3ManifestMember
	value, err := nextRF3Field(&fields, `"member_id"`)
	if err != nil {
		return result, err
	}
	if result.MemberID, err = rf3ManifestPositiveUint64(value); err != nil {
		return rf3ManifestMember{}, err
	}
	value, err = nextRF3Field(&fields, `"node_id"`)
	if err != nil {
		return rf3ManifestMember{}, err
	}
	if result.NodeID, err = rf3ManifestNodeID(value); err != nil {
		return rf3ManifestMember{}, err
	}
	value, err = nextRF3Field(&fields, `"peer_address"`)
	if err != nil {
		return rf3ManifestMember{}, err
	}
	if result.PeerAddress, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
		return rf3ManifestMember{}, err
	}
	key, value, present := fields.Next()
	if present {
		if !bytes.Equal(key.Raw().Bytes(), []byte(`"store_id"`)) {
			return rf3ManifestMember{}, errInvalidRF3Manifest
		}
		encoded, fieldErr := rf3ManifestString(value, maxRF3ManifestStringBytes)
		if fieldErr != nil || !decodeRF3FixedHex(encoded, result.StoreID[:], false) {
			return rf3ManifestMember{}, errInvalidRF3Manifest
		}
		key, value, present = fields.Next()
	}
	if present {
		if !bytes.Equal(key.Raw().Bytes(), []byte(`"native_address"`)) {
			return rf3ManifestMember{}, errInvalidRF3Manifest
		}
		if result.NativeAddress, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
			return rf3ManifestMember{}, err
		}
	}
	if _, _, extra := fields.Next(); extra {
		return rf3ManifestMember{}, errInvalidRF3Manifest
	}
	return result, nil
}

func parseRF3ManifestReadAuthority(node vibejson.Node) (*rf3ManifestReadAuthority, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return nil, errInvalidRF3Manifest
	}
	result := new(rf3ManifestReadAuthority)
	value, err := nextRF3Field(&fields, `"enabled"`)
	if err != nil {
		return nil, err
	}
	if result.Enabled, ok = value.Bool(); !ok || !result.Enabled {
		return nil, errInvalidRF3Manifest
	}
	value, err = nextRF3Field(&fields, `"feature_version"`)
	if err != nil {
		return nil, err
	}
	feature, err := rf3ManifestPositiveUint64(value)
	if err != nil || feature > math.MaxUint32 {
		return nil, errInvalidRF3Manifest
	}
	result.FeatureVersion = uint32(feature)
	value, err = nextRF3Field(&fields, `"policy_version"`)
	if err != nil {
		return nil, err
	}
	policyVersion, err := rf3ManifestPositiveUint64(value)
	if err != nil || policyVersion > math.MaxUint32 {
		return nil, errInvalidRF3Manifest
	}
	result.PolicyVersion = uint32(policyVersion)
	value, err = nextRF3Field(&fields, `"max_grant_millis"`)
	if err != nil {
		return nil, err
	}
	if result.MaxGrantMillis, err = rf3ManifestPositiveUint64(value); err != nil {
		return nil, err
	}
	value, err = nextRF3Field(&fields, `"clock_rate_ppm"`)
	if err != nil {
		return nil, err
	}
	clockRate, err := rf3ManifestPositiveUint64(value)
	if err != nil || clockRate > math.MaxUint32 {
		return nil, errInvalidRF3Manifest
	}
	result.ClockRatePPM = uint32(clockRate)
	value, err = nextRF3Field(&fields, `"rounding_margin_millis"`)
	if err != nil {
		return nil, err
	}
	if result.RoundingMarginMillis, err = rf3ManifestPositiveUint64(value); err != nil {
		return nil, err
	}
	value, err = nextRF3Field(&fields, `"voters"`)
	if err != nil {
		return nil, err
	}
	count, ok := value.ArrayLen()
	if !ok || count == 0 || count > rf3ManifestMembers {
		return nil, errInvalidRF3Manifest
	}
	iter, _ := value.ArrayIter()
	result.Voters = make([]uint64, count)
	for index := range result.Voters {
		voter, present := iter.Next()
		if !present {
			return nil, errInvalidRF3Manifest
		}
		result.Voters[index], err = rf3ManifestPositiveUint64(voter)
		if err != nil || index > 0 && result.Voters[index-1] >= result.Voters[index] {
			return nil, errInvalidRF3Manifest
		}
	}
	if _, extra := iter.Next(); extra {
		return nil, errInvalidRF3Manifest
	}
	value, err = nextRF3Field(&fields, `"capabilities"`)
	if err != nil {
		return nil, err
	}
	capCount, ok := value.ArrayLen()
	if !ok || capCount != count {
		return nil, errInvalidRF3Manifest
	}
	capIter, _ := value.ArrayIter()
	result.Capabilities = make([]rf3ManifestVoterCapability, capCount)
	for index := range result.Capabilities {
		capNode, present := capIter.Next()
		if !present {
			return nil, errInvalidRF3Manifest
		}
		capFields, ok := capNode.ObjectIter()
		if !ok {
			return nil, errInvalidRF3Manifest
		}
		memberValue, fieldErr := nextRF3Field(&capFields, `"member_id"`)
		if fieldErr != nil {
			return nil, fieldErr
		}
		memberID, fieldErr := rf3ManifestPositiveUint64(memberValue)
		if fieldErr != nil {
			return nil, fieldErr
		}
		versionValue, fieldErr := nextRF3Field(&capFields, `"policy_version"`)
		if fieldErr != nil {
			return nil, fieldErr
		}
		version, fieldErr := rf3ManifestPositiveUint64(versionValue)
		if fieldErr != nil || version > math.MaxUint32 {
			return nil, errInvalidRF3Manifest
		}
		enabledValue, fieldErr := nextRF3Field(&capFields, `"enabled"`)
		if fieldErr != nil {
			return nil, fieldErr
		}
		enabled, ok := enabledValue.Bool()
		if !ok || !enabled || memberID != result.Voters[index] || uint32(version) != result.PolicyVersion {
			return nil, errInvalidRF3Manifest
		}
		if _, _, extra := capFields.Next(); extra {
			return nil, errInvalidRF3Manifest
		}
		result.Capabilities[index] = rf3ManifestVoterCapability{MemberID: memberID, PolicyVersion: uint32(version), Enabled: enabled}
	}
	if _, extra := capIter.Next(); extra {
		return nil, errInvalidRF3Manifest
	}
	if _, _, extra := fields.Next(); extra {
		return nil, errInvalidRF3Manifest
	}
	return result, nil
}

func parseRF3ManifestEnrolledTarget(
	node vibejson.Node,
	members []rf3ManifestMember,
) (rf3ManifestEnrolledTarget, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestEnrolledTarget{}, errInvalidRF3Manifest
	}
	var result rf3ManifestEnrolledTarget
	value, err := nextRF3Field(&fields, `"member_id"`)
	if err != nil {
		return result, err
	}
	if result.MemberID, err = rf3ManifestPositiveUint64(value); err != nil {
		return rf3ManifestEnrolledTarget{}, err
	}
	value, err = nextRF3Field(&fields, `"node_id"`)
	if err != nil {
		return rf3ManifestEnrolledTarget{}, err
	}
	if result.NodeID, err = rf3ManifestNodeID(value); err != nil {
		return rf3ManifestEnrolledTarget{}, err
	}
	value, err = nextRF3Field(&fields, `"store_id"`)
	if err != nil {
		return result, err
	}
	store, err := rf3ManifestNodeID(value)
	if err != nil {
		return result, err
	}
	result.StoreID = [16]byte(store)
	value, err = nextRF3Field(&fields, `"node_incarnation"`)
	if err != nil {
		return result, err
	}
	if result.NodeIncarnation, err = rf3ManifestPositiveUint64(value); err != nil {
		return result, err
	}
	values := []*string{
		&result.PeerAddress, &result.NativeAddress,
		&result.SnapshotAddress, &result.ControlAddress,
	}
	names := [...]string{
		`"peer_address"`, `"native_address"`, `"snapshot_address"`, `"control_address"`,
	}
	for index := range names {
		value, err = nextRF3Field(&fields, names[index])
		if err != nil {
			return rf3ManifestEnrolledTarget{}, err
		}
		if *values[index], err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
			return rf3ManifestEnrolledTarget{}, err
		}
	}
	if _, _, extra := fields.Next(); extra {
		return rf3ManifestEnrolledTarget{}, errInvalidRF3Manifest
	}
	for _, member := range members {
		if result.MemberID == member.MemberID || result.NodeID == member.NodeID {
			return rf3ManifestEnrolledTarget{}, errInvalidRF3Manifest
		}
	}
	addresses := [...]string{
		result.PeerAddress, result.NativeAddress, result.SnapshotAddress, result.ControlAddress,
	}
	for index := range addresses {
		for _, member := range members {
			if addresses[index] == member.PeerAddress {
				return rf3ManifestEnrolledTarget{}, errInvalidRF3Manifest
			}
		}
		for prior := 0; prior < index; prior++ {
			if addresses[index] == addresses[prior] {
				return rf3ManifestEnrolledTarget{}, errInvalidRF3Manifest
			}
		}
	}
	return result, nil
}
