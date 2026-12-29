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
	o := newRF3Obj(&fields)
	r := rf3ManifestListeners{
		Peer:     o.str(`"peer"`, maxRF3ManifestStringBytes),
		Native:   o.str(`"native"`, maxRF3ManifestStringBytes),
		Snapshot: o.str(`"snapshot"`, maxRF3ManifestStringBytes),
		Control:  o.str(`"control"`, maxRF3ManifestStringBytes),
	}
	if err := o.end(); err != nil {
		return rf3ManifestListeners{}, err
	}
	return r, nil
}

func parseRF3ManifestTLS(node vibejson.Node) (rf3ManifestTLS, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestTLS{}, errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	r := rf3ManifestTLS{
		Certificate: o.str(`"certificate"`, maxRF3ManifestStringBytes),
		Key:         o.str(`"key"`, maxRF3ManifestStringBytes),
		Roots:       o.str(`"roots"`, maxRF3ManifestStringBytes),
		IdentityOID: o.str(`"identity_oid"`, maxRF3ManifestStringBytes),
	}
	if o.err != nil {
		return rf3ManifestTLS{}, o.err
	}
	if node, ok := o.take(`"peer_keys"`); ok {
		if err := vibejson.Unmarshal(node.Raw().Bytes(), &r.PeerKeys); err != nil ||
			len(r.PeerKeys) == 0 || len(r.PeerKeys) > 256 {
			return rf3ManifestTLS{}, errInvalidRF3Manifest
		}
		seen := make(map[rafttransport.NodeID]bool, len(r.PeerKeys))
		for _, pin := range r.PeerKeys {
			var nodeID rafttransport.NodeID
			var digest [32]byte
			if !decodeRF3FixedHex(pin.NodeID, nodeID[:], false) || !decodeRF3FixedHex(pin.KeyDigest, digest[:], false) || seen[nodeID] {
				return rf3ManifestTLS{}, errInvalidRF3Manifest
			}
			seen[nodeID] = true
		}
	}
	if err := o.end(); err != nil {
		return rf3ManifestTLS{}, err
	}
	return r, nil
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
	o := newRF3Obj(&fields)
	r := rf3ManifestMember{
		MemberID:    o.posU64(`"member_id"`),
		NodeID:      o.nodeID(`"node_id"`),
		PeerAddress: o.str(`"peer_address"`, maxRF3ManifestStringBytes),
	}
	if v, ok := o.take(`"store_id"`); ok {
		encoded, err := rf3ManifestString(v, maxRF3ManifestStringBytes)
		if err != nil || !decodeRF3FixedHex(encoded, r.StoreID[:], false) {
			return rf3ManifestMember{}, errInvalidRF3Manifest
		}
	}
	if v, ok := o.take(`"native_address"`); ok {
		var err error
		if r.NativeAddress, err = rf3ManifestString(v, maxRF3ManifestStringBytes); err != nil {
			return rf3ManifestMember{}, err
		}
	}
	if err := o.end(); err != nil {
		return rf3ManifestMember{}, err
	}
	return r, nil
}

func parseRF3ManifestReadAuthority(node vibejson.Node) (*rf3ManifestReadAuthority, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return nil, errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	r := &rf3ManifestReadAuthority{
		Enabled:              o.bool(`"enabled"`),
		FeatureVersion:       uint32(o.u64(`"feature_version"`, 1, math.MaxUint32)),
		PolicyVersion:        uint32(o.u64(`"policy_version"`, 1, math.MaxUint32)),
		MaxGrantMillis:       o.posU64(`"max_grant_millis"`),
		ClockRatePPM:         uint32(o.u64(`"clock_rate_ppm"`, 1, math.MaxUint32)),
		RoundingMarginMillis: o.posU64(`"rounding_margin_millis"`),
	}
	if o.err != nil || !r.Enabled {
		return nil, errInvalidRF3Manifest
	}
	votersNode := o.next(`"voters"`)
	count, ok := votersNode.ArrayLen()
	if o.err != nil || !ok || count == 0 || count > rf3ManifestMembers {
		return nil, errInvalidRF3Manifest
	}
	iter, _ := votersNode.ArrayIter()
	r.Voters = make([]uint64, count)
	for i := range r.Voters {
		v, present := iter.Next()
		if !present {
			return nil, errInvalidRF3Manifest
		}
		var err error
		r.Voters[i], err = rf3ManifestPositiveUint64(v)
		if err != nil || i > 0 && r.Voters[i-1] >= r.Voters[i] {
			return nil, errInvalidRF3Manifest
		}
	}
	if _, extra := iter.Next(); extra {
		return nil, errInvalidRF3Manifest
	}
	capsNode := o.next(`"capabilities"`)
	capCount, ok := capsNode.ArrayLen()
	if o.err != nil || !ok || capCount != count {
		return nil, errInvalidRF3Manifest
	}
	capIter, _ := capsNode.ArrayIter()
	r.Capabilities = make([]rf3ManifestVoterCapability, capCount)
	for i := range r.Capabilities {
		capNode, present := capIter.Next()
		capFields, objOK := capNode.ObjectIter()
		if !present || !objOK {
			return nil, errInvalidRF3Manifest
		}
		co := newRF3Obj(&capFields)
		memberID := co.posU64(`"member_id"`)
		version := uint32(co.u64(`"policy_version"`, 1, math.MaxUint32))
		enabled := co.bool(`"enabled"`)
		if err := co.end(); err != nil || !enabled || memberID != r.Voters[i] || version != r.PolicyVersion {
			return nil, errInvalidRF3Manifest
		}
		r.Capabilities[i] = rf3ManifestVoterCapability{MemberID: memberID, PolicyVersion: version, Enabled: enabled}
	}
	if _, extra := capIter.Next(); extra {
		return nil, errInvalidRF3Manifest
	}
	if err := o.end(); err != nil {
		return nil, err
	}
	return r, nil
}

func parseRF3ManifestEnrolledTarget(
	node vibejson.Node,
	members []rf3ManifestMember,
) (rf3ManifestEnrolledTarget, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestEnrolledTarget{}, errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	r := rf3ManifestEnrolledTarget{
		MemberID:        o.posU64(`"member_id"`),
		NodeID:          o.nodeID(`"node_id"`),
		StoreID:         [16]byte(o.nodeID(`"store_id"`)),
		NodeIncarnation: o.posU64(`"node_incarnation"`),
		PeerAddress:     o.str(`"peer_address"`, maxRF3ManifestStringBytes),
		NativeAddress:   o.str(`"native_address"`, maxRF3ManifestStringBytes),
		SnapshotAddress: o.str(`"snapshot_address"`, maxRF3ManifestStringBytes),
		ControlAddress:  o.str(`"control_address"`, maxRF3ManifestStringBytes),
	}
	if err := o.end(); err != nil {
		return rf3ManifestEnrolledTarget{}, err
	}
	if !distinctStrings(r.PeerAddress, r.NativeAddress, r.SnapshotAddress, r.ControlAddress) {
		return rf3ManifestEnrolledTarget{}, errInvalidRF3Manifest
	}
	for _, member := range members {
		if r.MemberID == member.MemberID || r.NodeID == member.NodeID ||
			r.PeerAddress == member.PeerAddress || r.NativeAddress == member.PeerAddress ||
			r.SnapshotAddress == member.PeerAddress || r.ControlAddress == member.PeerAddress {
			return rf3ManifestEnrolledTarget{}, errInvalidRF3Manifest
		}
	}
	return r, nil
}
