package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sort"

	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmember"
	vibejson "github.com/thesyncim/vibejson"
)

const (
	replicatedMembershipGrantKeyByte               = byte(3)
	replicatedMembershipGrantPageKeyByte           = byte(4)
	replicatedReplicaReplacementReceiptKeyByte     = byte(5)
	replicatedReplicaReplacementReceiptPageKeyByte = byte(6)
	replicatedMembershipGrantPages                 = 64
	membershipLifecycleRecordIDBytes               = len("member/00/") + sha256.Size*2
	membershipLifecyclePageIDBytes                 = len("member/00/") + 2
	maxReplicatedMembershipGrantsPerPage           = 64
	// The distributed quota is explicit without a global counter/CAS hot spot.
	// Each independently updated page rejects its 65th collision, so retained
	// active grants plus completed receipts are bounded by this product under
	// every key distribution.
	maxReplicatedMembershipGrants               = replicatedMembershipGrantPages * maxReplicatedMembershipGrantsPerPage
	maxReplicatedMembershipGrantBytes           = 2 << 10
	maxReplicatedMembershipGrantPageBytes       = 32 << 10
	maxReplicatedReplicaReplacementReceiptBytes = 4 << 10
	maxReplicatedMembershipLifecycleBytes       = maxReplicatedMembershipGrants*(maxReplicatedMembershipGrantBytes+maxReplicatedReplicaReplacementReceiptBytes) +
		2*replicatedMembershipGrantPages*maxReplicatedMembershipGrantPageBytes
)

type persistedMembershipGrant struct {
	ClusterID                [16]byte  `json:"cluster_id"`
	ClusterIncarnation       [16]byte  `json:"cluster_incarnation"`
	TopologyRecoveryEpoch    uint64    `json:"topology_recovery_epoch"`
	ShardIncarnation         [16]byte  `json:"shard_incarnation"`
	GroupID                  [16]byte  `json:"group_id"`
	TransitionID             [16]byte  `json:"transition_id"`
	MetadataEpoch            uint64    `json:"metadata_epoch"`
	CatalogGeneration        uint64    `json:"catalog_generation"`
	InitialReplicaSetVersion uint64    `json:"initial_replica_set_version"`
	InitialVoters            [3]uint64 `json:"initial_voters"`
	InitialRosterDigest      [32]byte  `json:"initial_roster_digest"`
	InitialDescriptorDigest  [32]byte  `json:"initial_descriptor_digest"`
	SourceMember             uint64    `json:"source_member"`
	TargetMember             uint64    `json:"target_member"`
	TargetNode               [16]byte  `json:"target_node"`
}

type persistedMembershipGrantGroup struct {
	ClusterID             [16]byte `json:"cluster_id"`
	ClusterIncarnation    [16]byte `json:"cluster_incarnation"`
	TopologyRecoveryEpoch uint64   `json:"topology_recovery_epoch"`
	ShardIncarnation      [16]byte `json:"shard_incarnation"`
	GroupID               [16]byte `json:"group_id"`
}

type persistedMembershipGrantPage struct {
	Groups []persistedMembershipGrantGroup `json:"groups"`
}

// persistedReplicaReplacementReceipt is the compact durable bridge between
// two adjacent catalog generations. It occupies a distinct stable per-group
// row and bounded receipt page, so catalog publication cannot revoke the grant
// which still authorizes removal of the old source.
type persistedReplicaReplacementReceipt struct {
	Grant                       persistedMembershipGrant `json:"grant"`
	OldGeneration               uint64                   `json:"old_generation"`
	NewGeneration               uint64                   `json:"new_generation"`
	PublishedReplicaSetVersion  uint64                   `json:"published_replica_set_version"`
	OldHeadBytes                uint64                   `json:"old_head_bytes"`
	NewHeadBytes                uint64                   `json:"new_head_bytes"`
	OldHeadDigest               [32]byte                 `json:"old_head_digest"`
	NewHeadDigest               [32]byte                 `json:"new_head_digest"`
	PostRemoveGeneration        uint64                   `json:"post_remove_generation"`
	PostRemoveReplicaSetVersion uint64                   `json:"post_remove_replica_set_version"`
	PostRemoveHeadBytes         uint64                   `json:"post_remove_head_bytes"`
	PostRemoveHeadDigest        [32]byte                 `json:"post_remove_head_digest"`
}

func appendReplicatedMembershipGrant(dst []byte,
	grant membershipgrant.Grant) ([]byte, error) {
	if !grant.Valid() {
		return dst, ErrReplicatedCatalog
	}
	persisted := persistMembershipGrant(grant)
	raw, err := vibejson.Marshal(&persisted)
	if err != nil {
		return dst, err
	}
	id := membershipLifecycleRecordID(grant.Group, replicatedMembershipGrantKeyByte)
	return appendControlPlaneDocument(dst, id[:], raw, maxReplicatedMembershipGrantBytes)
}

func openReplicatedMembershipGrant(raw []byte) (membershipgrant.Grant, error) {
	if len(raw) == 0 || len(raw) > maxReplicatedMembershipGrantBytes {
		return membershipgrant.Grant{}, ErrReplicatedCatalog
	}
	_, payload, ok := openFixedControlPlaneDocument(raw, membershipLifecycleRecordIDBytes)
	if !ok {
		return membershipgrant.Grant{}, ErrReplicatedCatalog
	}
	var persisted persistedMembershipGrant
	if err := vibejson.Unmarshal(payload, &persisted); err != nil {
		return membershipgrant.Grant{}, errors.Join(err, ErrReplicatedCatalog)
	}
	grant := openPersistedMembershipGrant(persisted)
	canonical, err := appendReplicatedMembershipGrant(nil, grant)
	if err != nil || !bytes.Equal(raw, canonical) {
		return membershipgrant.Grant{}, errors.Join(err, ErrReplicatedCatalog)
	}
	return grant, nil
}

func appendReplicaReplacementReceipt(dst []byte, grant membershipgrant.Grant,
	oldHead, newHead []byte, publishedReplicaSetVersion uint64) ([]byte, error) {
	if !grant.Valid() || grant.CatalogGeneration == ^uint64(0) || len(oldHead) == 0 ||
		len(newHead) == 0 || len(oldHead) > maxReplicatedCatalogBytes ||
		len(newHead) > maxReplicatedCatalogBytes ||
		publishedReplicaSetVersion <= grant.InitialReplicaSetVersion {
		return dst, ErrReplicatedCatalog
	}
	receipt := replicaReplacementReceipt{
		Grant: grant, OldGeneration: grant.CatalogGeneration,
		NewGeneration:              grant.CatalogGeneration + 1,
		PublishedReplicaSetVersion: publishedReplicaSetVersion,
		OldHeadBytes:               uint64(len(oldHead)), NewHeadBytes: uint64(len(newHead)),
		OldHeadDigest: sha256.Sum256(oldHead), NewHeadDigest: sha256.Sum256(newHead),
	}
	return appendReplicaReplacementReceiptRecord(dst, receipt)
}

func appendReplicaReplacementReceiptRecord(dst []byte,
	receipt replicaReplacementReceipt) ([]byte, error) {
	if !validReplicaReplacementReceipt(receipt) {
		return dst, ErrReplicatedCatalog
	}
	persisted := persistedReplicaReplacementReceipt{
		Grant:         persistMembershipGrant(receipt.Grant),
		OldGeneration: receipt.OldGeneration, NewGeneration: receipt.NewGeneration,
		PublishedReplicaSetVersion: receipt.PublishedReplicaSetVersion,
		OldHeadBytes:               receipt.OldHeadBytes, NewHeadBytes: receipt.NewHeadBytes,
		OldHeadDigest: receipt.OldHeadDigest, NewHeadDigest: receipt.NewHeadDigest,
		PostRemoveGeneration:        receipt.PostRemoveGeneration,
		PostRemoveReplicaSetVersion: receipt.PostRemoveReplicaSetVersion,
		PostRemoveHeadBytes:         receipt.PostRemoveHeadBytes,
		PostRemoveHeadDigest:        receipt.PostRemoveHeadDigest,
	}
	payload, err := vibejson.Marshal(&persisted)
	if err != nil {
		return dst, err
	}
	id := membershipLifecycleRecordID(receipt.Grant.Group, replicatedReplicaReplacementReceiptKeyByte)
	return appendControlPlaneDocument(dst, id[:], payload, maxReplicatedReplicaReplacementReceiptBytes)
}

func openReplicaReplacementReceipt(raw []byte) (replicaReplacementReceipt, error) {
	_, payload, ok := openFixedControlPlaneDocument(raw, membershipLifecycleRecordIDBytes)
	if !ok || len(raw) > maxReplicatedReplicaReplacementReceiptBytes {
		return replicaReplacementReceipt{}, ErrReplicatedCatalog
	}
	var persisted persistedReplicaReplacementReceipt
	if err := vibejson.Unmarshal(payload, &persisted); err != nil {
		return replicaReplacementReceipt{}, errors.Join(err, ErrReplicatedCatalog)
	}
	receipt := replicaReplacementReceipt{
		Grant:         openPersistedMembershipGrant(persisted.Grant),
		OldGeneration: persisted.OldGeneration, NewGeneration: persisted.NewGeneration,
		PublishedReplicaSetVersion: persisted.PublishedReplicaSetVersion,
		OldHeadBytes:               persisted.OldHeadBytes, NewHeadBytes: persisted.NewHeadBytes,
		OldHeadDigest: persisted.OldHeadDigest, NewHeadDigest: persisted.NewHeadDigest,
		PostRemoveGeneration:        persisted.PostRemoveGeneration,
		PostRemoveReplicaSetVersion: persisted.PostRemoveReplicaSetVersion,
		PostRemoveHeadBytes:         persisted.PostRemoveHeadBytes,
		PostRemoveHeadDigest:        persisted.PostRemoveHeadDigest,
	}
	canonical, canonicalErr := appendReplicaReplacementReceiptRecord(nil, receipt)
	if canonicalErr != nil || !bytes.Equal(raw, canonical) {
		return replicaReplacementReceipt{}, errors.Join(canonicalErr, ErrReplicatedCatalog)
	}
	return receipt, nil
}

func validReplicaReplacementReceipt(receipt replicaReplacementReceipt) bool {
	if !receipt.Grant.Valid() || receipt.OldGeneration == 0 ||
		receipt.OldGeneration == ^uint64(0) ||
		receipt.Grant.CatalogGeneration != receipt.OldGeneration {
		return false
	}
	if receipt.NewGeneration != receipt.OldGeneration+1 ||
		receipt.PublishedReplicaSetVersion <= receipt.Grant.InitialReplicaSetVersion ||
		receipt.OldHeadBytes == 0 || receipt.NewHeadBytes == 0 ||
		receipt.OldHeadBytes > maxReplicatedCatalogBytes ||
		receipt.NewHeadBytes > maxReplicatedCatalogBytes {
		return false
	}
	if receipt.OldHeadDigest == ([32]byte{}) || receipt.NewHeadDigest == ([32]byte{}) {
		return false
	}
	postEmpty := receipt.PostRemoveGeneration == 0 &&
		receipt.PostRemoveReplicaSetVersion == 0 && receipt.PostRemoveHeadBytes == 0 &&
		receipt.PostRemoveHeadDigest == ([32]byte{})
	postComplete := receipt.NewGeneration != ^uint64(0) &&
		receipt.PostRemoveGeneration == receipt.NewGeneration+1 &&
		receipt.PostRemoveReplicaSetVersion > receipt.PublishedReplicaSetVersion &&
		receipt.PostRemoveHeadBytes != 0 &&
		receipt.PostRemoveHeadBytes <= maxReplicatedCatalogBytes &&
		receipt.PostRemoveHeadDigest != ([32]byte{})
	return postEmpty || postComplete
}

func appendReplicatedMembershipGrantPage(dst []byte, pageIndex byte,
	groups []raftmember.GroupKey) ([]byte, error) {
	if pageIndex >= replicatedMembershipGrantPages ||
		len(groups) > maxReplicatedMembershipGrantsPerPage {
		return dst, ErrReplicatedCatalog
	}
	page := persistedMembershipGrantPage{
		Groups: make([]persistedMembershipGrantGroup, len(groups)),
	}
	for index := range groups {
		_, pageKey := replicatedMembershipGrantKeys(groups[index])
		if !validMembershipGrantGroup(groups[index]) || pageKey.bucket() != pageIndex || index != 0 &&
			compareMembershipGrantGroup(groups[index-1], groups[index]) >= 0 {
			return dst, ErrReplicatedCatalog
		}
		page.Groups[index] = persistMembershipGrantGroup(groups[index])
	}
	raw, err := vibejson.Marshal(&page)
	if err != nil {
		return dst, err
	}
	id := membershipLifecyclePageID(replicatedMembershipGrantPageKeyByte, pageIndex)
	return appendControlPlaneDocument(dst, id[:], raw, maxReplicatedMembershipGrantPageBytes)
}

func openReplicatedMembershipGrantPage(pageIndex byte, raw []byte) ([]raftmember.GroupKey, error) {
	if pageIndex >= replicatedMembershipGrantPages || len(raw) == 0 ||
		len(raw) > maxReplicatedMembershipGrantPageBytes {
		return nil, ErrReplicatedCatalog
	}
	id := membershipLifecyclePageID(replicatedMembershipGrantPageKeyByte, pageIndex)
	payload, err := openTypedControlPlaneDocument(raw, id[:], maxReplicatedMembershipGrantPageBytes)
	if err != nil {
		return nil, err
	}
	var page persistedMembershipGrantPage
	if err := vibejson.Unmarshal(payload, &page); err != nil ||
		len(page.Groups) > maxReplicatedMembershipGrantsPerPage {
		return nil, errors.Join(err, ErrReplicatedCatalog)
	}
	groups := make([]raftmember.GroupKey, len(page.Groups))
	for index := range page.Groups {
		groups[index] = openPersistedMembershipGrantGroup(page.Groups[index])
		_, pageKey := replicatedMembershipGrantKeys(groups[index])
		if !validMembershipGrantGroup(groups[index]) || pageKey.bucket() != pageIndex || index != 0 &&
			compareMembershipGrantGroup(groups[index-1], groups[index]) >= 0 {
			return nil, ErrReplicatedCatalog
		}
	}
	canonical, err := appendReplicatedMembershipGrantPage(nil, pageIndex, groups)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, errors.Join(err, ErrReplicatedCatalog)
	}
	return groups, nil
}

func appendReplicaReplacementReceiptPage(dst []byte, pageIndex byte,
	groups []raftmember.GroupKey) ([]byte, error) {
	if pageIndex >= replicatedMembershipGrantPages ||
		len(groups) > maxReplicatedMembershipGrantsPerPage {
		return dst, ErrReplicatedCatalog
	}
	page := persistedMembershipGrantPage{
		Groups: make([]persistedMembershipGrantGroup, len(groups)),
	}
	for index := range groups {
		_, pageKey := replicatedReplicaReplacementReceiptKeys(groups[index])
		if !validMembershipGrantGroup(groups[index]) || pageKey.bucket() != pageIndex || index != 0 &&
			compareMembershipGrantGroup(groups[index-1], groups[index]) >= 0 {
			return dst, ErrReplicatedCatalog
		}
		page.Groups[index] = persistMembershipGrantGroup(groups[index])
	}
	raw, err := vibejson.Marshal(&page)
	if err != nil {
		return dst, err
	}
	id := membershipLifecyclePageID(replicatedReplicaReplacementReceiptPageKeyByte, pageIndex)
	return appendControlPlaneDocument(dst, id[:], raw, maxReplicatedMembershipGrantPageBytes)
}

func openReplicaReplacementReceiptPage(pageIndex byte, raw []byte) ([]raftmember.GroupKey, error) {
	if pageIndex >= replicatedMembershipGrantPages || len(raw) == 0 ||
		len(raw) > maxReplicatedMembershipGrantPageBytes {
		return nil, ErrReplicatedCatalog
	}
	id := membershipLifecyclePageID(replicatedReplicaReplacementReceiptPageKeyByte, pageIndex)
	payload, err := openTypedControlPlaneDocument(raw, id[:], maxReplicatedMembershipGrantPageBytes)
	if err != nil {
		return nil, err
	}
	var page persistedMembershipGrantPage
	if err := vibejson.Unmarshal(payload, &page); err != nil ||
		len(page.Groups) > maxReplicatedMembershipGrantsPerPage {
		return nil, errors.Join(err, ErrReplicatedCatalog)
	}
	groups := make([]raftmember.GroupKey, len(page.Groups))
	for index := range page.Groups {
		groups[index] = openPersistedMembershipGrantGroup(page.Groups[index])
		_, pageKey := replicatedReplicaReplacementReceiptKeys(groups[index])
		if !validMembershipGrantGroup(groups[index]) || pageKey.bucket() != pageIndex || index != 0 &&
			compareMembershipGrantGroup(groups[index-1], groups[index]) >= 0 {
			return nil, ErrReplicatedCatalog
		}
	}
	canonical, err := appendReplicaReplacementReceiptPage(nil, pageIndex, groups)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, errors.Join(err, ErrReplicatedCatalog)
	}
	return groups, nil
}

func findReplicatedMembershipGrantGroup(groups []raftmember.GroupKey,
	group raftmember.GroupKey) (int, bool) {
	index := sort.Search(len(groups), func(index int) bool {
		return compareMembershipGrantGroup(groups[index], group) >= 0
	})
	return index, index < len(groups) && groups[index] == group
}

type replicatedMembershipRecordKey [membershipLifecycleRecordIDBytes + 3]byte
type replicatedMembershipPageKey [membershipLifecyclePageIDBytes + 3]byte

func replicatedMembershipGrantKeys(group raftmember.GroupKey) (replicatedMembershipRecordKey, replicatedMembershipPageKey) {
	return replicatedMembershipLifecycleKeys(
		group, replicatedMembershipGrantKeyByte, replicatedMembershipGrantPageKeyByte,
	)
}

func replicatedReplicaReplacementReceiptKeys(group raftmember.GroupKey) (replicatedMembershipRecordKey, replicatedMembershipPageKey) {
	return replicatedMembershipLifecycleKeys(
		group, replicatedReplicaReplacementReceiptKeyByte,
		replicatedReplicaReplacementReceiptPageKeyByte,
	)
}

func replicatedMembershipLifecycleKeys(group raftmember.GroupKey,
	recordKind, pageKind byte) (replicatedMembershipRecordKey, replicatedMembershipPageKey) {
	digest := membershipLifecycleGroupDigest(group)
	var recordID [membershipLifecycleRecordIDBytes]byte
	appendMembershipLifecycleID(recordID[:0], recordKind, digest[:])
	pageID := membershipLifecyclePageID(pageKind, digest[0]&(replicatedMembershipGrantPages-1))
	var record replicatedMembershipRecordKey
	var page replicatedMembershipPageKey
	recordKey, recordOK := orderedkey.AppendString(record[:0], recordID[:], orderedkey.Ascending)
	pageKey, pageOK := orderedkey.AppendString(page[:0], pageID[:], orderedkey.Ascending)
	if !recordOK || !pageOK || len(recordKey) != len(record) || len(pageKey) != len(page) {
		panic("gateway: invalid membership lifecycle primary key")
	}
	return record, page
}

// The group digest and bucket are unchanged; only their representation is
// mapped into the catalog SQL table's canonical ordered /id namespace.
func membershipLifecycleGroupDigest(group raftmember.GroupKey) [sha256.Size]byte {
	var input [96]byte
	offset := copy(input[:], []byte("vibedb/membership-grant\x00"))
	offset += copy(input[offset:], group.ClusterID[:])
	offset += copy(input[offset:], group.ClusterIncarnation[:])
	binary.BigEndian.PutUint64(input[offset:], group.TopologyRecoveryEpoch)
	offset += 8
	offset += copy(input[offset:], group.ShardIncarnation[:])
	offset += copy(input[offset:], group.GroupID[:])
	return sha256.Sum256(input[:offset])
}

func membershipLifecycleRecordID(group raftmember.GroupKey, kind byte) [membershipLifecycleRecordIDBytes]byte {
	digest := membershipLifecycleGroupDigest(group)
	var id [membershipLifecycleRecordIDBytes]byte
	appendMembershipLifecycleID(id[:0], kind, digest[:])
	return id
}

func membershipLifecyclePageID(kind, bucket byte) [membershipLifecyclePageIDBytes]byte {
	var id [membershipLifecyclePageIDBytes]byte
	appendMembershipLifecycleID(id[:0], kind, []byte{bucket})
	return id
}

func appendMembershipLifecycleID(dst []byte, kind byte, identity []byte) []byte {
	dst = append(dst, 'm', 'e', 'm', 'b', 'e', 'r', '/', lowerHex[kind>>4], lowerHex[kind&15], '/')
	for _, value := range identity {
		dst = append(dst, lowerHex[value>>4], lowerHex[value&15])
	}
	return dst
}

func (key replicatedMembershipPageKey) bucket() byte {
	// Keys are privately constructed above; ASCII identifiers never require
	// ordered-key escaping. Decode only their last two identifier digits.
	high, highOK := lowerHexNibble(key[len(key)-4])
	low, lowOK := lowerHexNibble(key[len(key)-3])
	if !highOK || !lowOK || high<<4|low >= replicatedMembershipGrantPages {
		panic("gateway: invalid membership lifecycle bucket key")
	}
	return high<<4 | low
}

func compareMembershipGrantGroup(left, right raftmember.GroupKey) int {
	if order := bytes.Compare(left.ClusterID[:], right.ClusterID[:]); order != 0 {
		return order
	}
	if order := bytes.Compare(left.ClusterIncarnation[:], right.ClusterIncarnation[:]); order != 0 {
		return order
	}
	if left.TopologyRecoveryEpoch < right.TopologyRecoveryEpoch {
		return -1
	}
	if left.TopologyRecoveryEpoch > right.TopologyRecoveryEpoch {
		return 1
	}
	if order := bytes.Compare(left.ShardIncarnation[:], right.ShardIncarnation[:]); order != 0 {
		return order
	}
	return bytes.Compare(left.GroupID[:], right.GroupID[:])
}

func validMembershipGrantGroup(group raftmember.GroupKey) bool {
	return group.ClusterID != ([16]byte{}) && group.ClusterIncarnation != ([16]byte{}) &&
		group.TopologyRecoveryEpoch != 0 && group.ShardIncarnation != ([16]byte{}) &&
		group.GroupID != ([16]byte{})
}

func persistMembershipGrantGroup(group raftmember.GroupKey) persistedMembershipGrantGroup {
	return persistedMembershipGrantGroup{
		ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
		TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
		ShardIncarnation:      group.ShardIncarnation, GroupID: group.GroupID,
	}
}

func openPersistedMembershipGrantGroup(persisted persistedMembershipGrantGroup) raftmember.GroupKey {
	return raftmember.GroupKey{
		ClusterID: persisted.ClusterID, ClusterIncarnation: persisted.ClusterIncarnation,
		TopologyRecoveryEpoch: persisted.TopologyRecoveryEpoch,
		ShardIncarnation:      persisted.ShardIncarnation, GroupID: persisted.GroupID,
	}
}

func persistMembershipGrant(grant membershipgrant.Grant) persistedMembershipGrant {
	return persistedMembershipGrant{
		ClusterID: grant.Group.ClusterID, ClusterIncarnation: grant.Group.ClusterIncarnation,
		TopologyRecoveryEpoch: grant.Group.TopologyRecoveryEpoch,
		ShardIncarnation:      grant.Group.ShardIncarnation, GroupID: grant.Group.GroupID,
		TransitionID: grant.TransitionID, MetadataEpoch: grant.MetadataEpoch,
		CatalogGeneration:        grant.CatalogGeneration,
		InitialReplicaSetVersion: grant.InitialReplicaSetVersion,
		InitialVoters:            grant.InitialVoters,
		InitialRosterDigest:      grant.InitialRosterDigest,
		InitialDescriptorDigest:  grant.InitialDescriptorDigest,
		SourceMember:             grant.SourceMember, TargetMember: grant.TargetMember,
		TargetNode: grant.TargetNode,
	}
}

func openPersistedMembershipGrant(persisted persistedMembershipGrant) membershipgrant.Grant {
	return membershipgrant.Grant{
		Group: raftmember.GroupKey{
			ClusterID: persisted.ClusterID, ClusterIncarnation: persisted.ClusterIncarnation,
			TopologyRecoveryEpoch: persisted.TopologyRecoveryEpoch,
			ShardIncarnation:      persisted.ShardIncarnation, GroupID: persisted.GroupID,
		},
		TransitionID: persisted.TransitionID, MetadataEpoch: persisted.MetadataEpoch,
		CatalogGeneration:        persisted.CatalogGeneration,
		InitialReplicaSetVersion: persisted.InitialReplicaSetVersion,
		InitialVoters:            persisted.InitialVoters,
		InitialRosterDigest:      persisted.InitialRosterDigest,
		InitialDescriptorDigest:  persisted.InitialDescriptorDigest,
		SourceMember:             persisted.SourceMember, TargetMember: persisted.TargetMember,
		TargetNode: persisted.TargetNode,
	}
}
