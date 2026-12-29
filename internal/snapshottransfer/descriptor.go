// Package snapshottransfer provides the bounded, non-activating transport and
// crash-safe repository for certified replicated-state snapshot artifacts.
package snapshottransfer

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

const (
	DescriptorBytes       = 232
	AbsoluteMaxChunkBytes = 8 << 20
	MinChunkBytes         = 4 << 10
)

var (
	ErrDescriptor     = errors.New("snapshottransfer: invalid descriptor")
	ErrBound          = errors.New("snapshottransfer: resource bound exceeded")
	ErrStaleFence     = errors.New("snapshottransfer: stale snapshot fence")
	ErrChunk          = errors.New("snapshottransfer: invalid chunk")
	ErrRepository     = errors.New("snapshottransfer: repository failure")
	ErrOutcomeUnknown = errors.New("snapshottransfer: durability outcome unknown")
	ErrArtifactBusy   = errors.New("snapshottransfer: artifact has active readers")
)

var descriptorMagic = [8]byte{'V', 'B', 'S', 'N', 'A', 'P', 0, 0}

// Descriptor is the complete immutable identity of one transfer artifact.
// It is fixed-width so an untrusted peer cannot influence allocation while it
// is being authenticated and fenced.
type Descriptor struct {
	Group             raftmember.GroupKey
	SourceMember      uint64
	TargetMember      uint64
	TargetStore       [16]byte
	TargetIncarnation uint64
	SchemaGeneration  uint64
	ReplicaSetVersion uint64
	SnapshotIndex     uint64
	SnapshotTerm      uint64
	Lineage           [sha256.Size]byte
	ArtifactHash      [sha256.Size]byte
	ArtifactBytes     uint64
	ChunkBytes        uint32
}

func (d Descriptor) Valid() bool {
	return validGroupKey(d.Group) &&
		d.SourceMember != 0 && d.TargetMember != 0 &&
		d.SourceMember != d.TargetMember && d.TargetStore != ([16]byte{}) &&
		d.TargetIncarnation != 0 && d.SchemaGeneration != 0 &&
		d.ReplicaSetVersion != 0 && d.SnapshotIndex != 0 && d.SnapshotTerm != 0 &&
		d.Lineage != ([sha256.Size]byte{}) && d.ArtifactHash != ([sha256.Size]byte{}) &&
		d.ArtifactBytes != 0 && d.ChunkBytes >= MinChunkBytes &&
		d.ChunkBytes <= AbsoluteMaxChunkBytes
}

func validGroupKey(g raftmember.GroupKey) bool {
	return g.ClusterID != ([16]byte{}) && g.ClusterIncarnation != ([16]byte{}) &&
		g.TopologyRecoveryEpoch != 0 && g.ShardIncarnation != ([16]byte{}) && g.GroupID != ([16]byte{})
}

func appendGroupKey(dst []byte, g raftmember.GroupKey) {
	copy(dst[0:16], g.ClusterID[:])
	copy(dst[16:32], g.ClusterIncarnation[:])
	binary.BigEndian.PutUint64(dst[32:40], g.TopologyRecoveryEpoch)
	copy(dst[40:56], g.ShardIncarnation[:])
	copy(dst[56:72], g.GroupID[:])
}

func openGroupKey(src []byte) (g raftmember.GroupKey) {
	copy(g.ClusterID[:], src[0:16])
	copy(g.ClusterIncarnation[:], src[16:32])
	g.TopologyRecoveryEpoch = binary.BigEndian.Uint64(src[32:40])
	copy(g.ShardIncarnation[:], src[40:56])
	copy(g.GroupID[:], src[56:72])
	return g
}

// AppendDescriptor appends the sole canonical descriptor grammar.
func AppendDescriptor(dst []byte, d Descriptor) ([]byte, error) {
	if !d.Valid() || len(dst) > math.MaxInt-DescriptorBytes {
		return dst, ErrDescriptor
	}
	start := len(dst)
	dst = append(dst, make([]byte, DescriptorBytes)...)
	b := dst[start:]
	copy(b[:8], descriptorMagic[:])
	appendGroupKey(b[8:80], d.Group)
	binary.BigEndian.PutUint64(b[80:88], d.SourceMember)
	binary.BigEndian.PutUint64(b[88:96], d.TargetMember)
	copy(b[96:112], d.TargetStore[:])
	binary.BigEndian.PutUint64(b[112:120], d.TargetIncarnation)
	binary.BigEndian.PutUint64(b[120:128], d.SchemaGeneration)
	binary.BigEndian.PutUint64(b[128:136], d.ReplicaSetVersion)
	binary.BigEndian.PutUint64(b[136:144], d.SnapshotIndex)
	binary.BigEndian.PutUint64(b[144:152], d.SnapshotTerm)
	copy(b[152:184], d.Lineage[:])
	copy(b[184:216], d.ArtifactHash[:])
	binary.BigEndian.PutUint64(b[216:224], d.ArtifactBytes)
	binary.BigEndian.PutUint32(b[224:228], d.ChunkBytes)
	// 228:232 is the required zero canonical tail.
	return dst, nil
}

func OpenDescriptor(raw []byte) (Descriptor, error) {
	if len(raw) != DescriptorBytes || !bytes.Equal(raw[:8], descriptorMagic[:]) ||
		binary.BigEndian.Uint32(raw[228:232]) != 0 {
		return Descriptor{}, ErrDescriptor
	}
	var d Descriptor
	d.Group = openGroupKey(raw[8:80])
	d.SourceMember = binary.BigEndian.Uint64(raw[80:88])
	d.TargetMember = binary.BigEndian.Uint64(raw[88:96])
	copy(d.TargetStore[:], raw[96:112])
	d.TargetIncarnation = binary.BigEndian.Uint64(raw[112:120])
	d.SchemaGeneration = binary.BigEndian.Uint64(raw[120:128])
	d.ReplicaSetVersion = binary.BigEndian.Uint64(raw[128:136])
	d.SnapshotIndex = binary.BigEndian.Uint64(raw[136:144])
	d.SnapshotTerm = binary.BigEndian.Uint64(raw[144:152])
	copy(d.Lineage[:], raw[152:184])
	copy(d.ArtifactHash[:], raw[184:216])
	d.ArtifactBytes = binary.BigEndian.Uint64(raw[216:224])
	d.ChunkBytes = binary.BigEndian.Uint32(raw[224:228])
	if !d.Valid() {
		return Descriptor{}, ErrDescriptor
	}
	return d, nil
}

const controlResponsePrefixBytes = 88 + DescriptorBytes

func appendControlResponsePrefix(
	b []byte, magic [8]byte, state byte, revision uint64,
	operation, step [32]byte, descriptor Descriptor, invalidErr error,
) error {
	copy(b[:8], magic[:])
	b[8] = state
	binary.BigEndian.PutUint64(b[16:24], revision)
	copy(b[24:56], operation[:])
	copy(b[56:88], step[:])
	encoded, err := AppendDescriptor(b[88:88], descriptor)
	if err != nil || len(encoded) != DescriptorBytes {
		return errors.Join(invalidErr, err)
	}
	return nil
}

func openControlResponsePrefix(
	raw []byte, magic [8]byte, validState func(byte) bool, invalidErr error,
) (state byte, revision uint64, operation, step [32]byte, descriptor Descriptor, err error) {
	if len(raw) < controlResponsePrefixBytes || !bytes.Equal(raw[:8], magic[:]) ||
		!validState(raw[8]) || !allZero(raw[9:16]) {
		return 0, 0, operation, step, descriptor, invalidErr
	}
	state = raw[8]
	revision = binary.BigEndian.Uint64(raw[16:24])
	copy(operation[:], raw[24:56])
	copy(step[:], raw[56:88])
	descriptor, err = OpenDescriptor(raw[88:controlResponsePrefixBytes])
	if err != nil {
		return 0, 0, operation, step, descriptor, errors.Join(invalidErr, err)
	}
	return state, revision, operation, step, descriptor, nil
}

func readFixed[T any](r io.Reader, buf []byte, open func([]byte) (T, error)) (T, error) {
	if _, err := io.ReadFull(r, buf); err != nil {
		var zero T
		return zero, err
	}
	return open(buf)
}

func writeEncoded[T any](w io.Writer, buf []byte, v T, encode func([]byte, T) ([]byte, error)) error {
	encoded, err := encode(buf[:0], v)
	if err != nil {
		return err
	}
	return writeFull(w, encoded)
}

func allZero(src []byte) bool {
	for _, value := range src {
		if value != 0 {
			return false
		}
	}
	return true
}

func setStreamDeadline(set func(time.Time) error, fn rafttransport.DeadlineFunc, zeroErr error) error {
	deadline := fn()
	if deadline.IsZero() {
		return zeroErr
	}
	return set(deadline)
}
