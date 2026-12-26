package membershipgrant

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"slices"
)

var ErrCodec = errors.New("membershipgrant: invalid canonical grant")

const CanonicalGrantBytes = 240

var canonicalGrantMagic = [8]byte{'V', 'B', 'M', 'G', 'R', 'A', 'N', 'T'}

// AppendCanonical appends the sole fixed-width representation of Grant.
func AppendCanonical(dst []byte, grant Grant) ([]byte, error) {
	if !grant.Valid() || len(dst) > math.MaxInt-CanonicalGrantBytes {
		return dst, ErrCodec
	}
	start := len(dst)
	dst = slices.Grow(dst, CanonicalGrantBytes)[:start+CanonicalGrantBytes]
	raw := dst[start:]
	copy(raw[0:8], canonicalGrantMagic[:])
	copy(raw[8:24], grant.Group.ClusterID[:])
	copy(raw[24:40], grant.Group.ClusterIncarnation[:])
	binary.LittleEndian.PutUint64(raw[40:48], grant.Group.TopologyRecoveryEpoch)
	copy(raw[48:64], grant.Group.ShardIncarnation[:])
	copy(raw[64:80], grant.Group.GroupID[:])
	copy(raw[80:96], grant.TransitionID[:])
	binary.LittleEndian.PutUint64(raw[96:104], grant.MetadataEpoch)
	binary.LittleEndian.PutUint64(raw[104:112], grant.CatalogGeneration)
	binary.LittleEndian.PutUint64(raw[112:120], grant.InitialReplicaSetVersion)
	binary.LittleEndian.PutUint64(raw[120:128], grant.InitialVoters[0])
	binary.LittleEndian.PutUint64(raw[128:136], grant.InitialVoters[1])
	binary.LittleEndian.PutUint64(raw[136:144], grant.InitialVoters[2])
	copy(raw[144:176], grant.InitialRosterDigest[:])
	copy(raw[176:208], grant.InitialDescriptorDigest[:])
	binary.LittleEndian.PutUint64(raw[208:216], grant.SourceMember)
	binary.LittleEndian.PutUint64(raw[216:224], grant.TargetMember)
	copy(raw[224:240], grant.TargetNode[:])
	return dst, nil
}

// OpenCanonical accepts exactly one complete canonical Grant and borrows no
// storage from raw.
func OpenCanonical(raw []byte) (Grant, error) {
	if len(raw) != CanonicalGrantBytes || !bytes.Equal(raw[0:8], canonicalGrantMagic[:]) {
		return Grant{}, ErrCodec
	}
	var grant Grant
	copy(grant.Group.ClusterID[:], raw[8:24])
	copy(grant.Group.ClusterIncarnation[:], raw[24:40])
	grant.Group.TopologyRecoveryEpoch = binary.LittleEndian.Uint64(raw[40:48])
	copy(grant.Group.ShardIncarnation[:], raw[48:64])
	copy(grant.Group.GroupID[:], raw[64:80])
	copy(grant.TransitionID[:], raw[80:96])
	grant.MetadataEpoch = binary.LittleEndian.Uint64(raw[96:104])
	grant.CatalogGeneration = binary.LittleEndian.Uint64(raw[104:112])
	grant.InitialReplicaSetVersion = binary.LittleEndian.Uint64(raw[112:120])
	grant.InitialVoters[0] = binary.LittleEndian.Uint64(raw[120:128])
	grant.InitialVoters[1] = binary.LittleEndian.Uint64(raw[128:136])
	grant.InitialVoters[2] = binary.LittleEndian.Uint64(raw[136:144])
	copy(grant.InitialRosterDigest[:], raw[144:176])
	copy(grant.InitialDescriptorDigest[:], raw[176:208])
	grant.SourceMember = binary.LittleEndian.Uint64(raw[208:216])
	grant.TargetMember = binary.LittleEndian.Uint64(raw[216:224])
	copy(grant.TargetNode[:], raw[224:240])
	if !grant.Valid() {
		return Grant{}, ErrCodec
	}
	return grant, nil
}
