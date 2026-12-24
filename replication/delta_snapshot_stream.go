package replication

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math/bits"
)

const (
	vdsMagic0 = 'V'
	vdsMagic1 = 'D'
	vdsMagic2 = 'S'
	vdsMagic3 = '1'

	vdsVersion = 1

	vdsHeaderSize = 48
	vdsCRCSize    = 4
	vdsMinFrame   = vdsHeaderSize + vdsCRCSize

	// VDSMaxLeafBytes caps per-frame payload size (safe on both 32-bit and 64-bit).
	VDSMaxLeafBytes = 16 << 20
)

// VDSFrameKind identifies a VDS1 snapshot stream frame.
type VDSFrameKind uint8

const (
	VDSFrameReplace VDSFrameKind = 1
	VDSFrameDelete  VDSFrameKind = 2
	VDSFrameCommit  VDSFrameKind = 3
)

func (k VDSFrameKind) valid() bool {
	return k == VDSFrameReplace || k == VDSFrameDelete || k == VDSFrameCommit
}

var (
	vdsCastagnoliTable = crc32c.Table

	// ErrVDSCorrupt is returned on magic, version, flags, CRC32C, or bounds errors.
	ErrVDSCorrupt = errors.New("replication: corrupt VDS1 frame")
	// ErrVDSTruncated is returned when fewer bytes remain than required for a frame.
	ErrVDSTruncated = errors.New("replication: truncated VDS1 frame")
	// ErrVDSFingerprintMismatch is returned when leaf content does not match its 128-bit fingerprint.
	ErrVDSFingerprintMismatch = errors.New("replication: VDS1 leaf fingerprint mismatch")
	// ErrVDSRootMismatch is returned on commit when follower Merkle root differs from leader root.
	ErrVDSRootMismatch = errors.New("replication: VDS1 merkle root mismatch")
	// ErrVDSSnapshotMismatch is returned when a frame belongs to a different snapshot ID.
	ErrVDSSnapshotMismatch = errors.New("replication: VDS1 snapshot ID mismatch")
	// ErrVDSOutOfOrder is returned when a frame skips an expected sequence number.
	ErrVDSOutOfOrder = errors.New("replication: VDS1 out-of-order frame sequence")
)

// ============================================================================
// 1. Deterministic 128-bit Leaf Fingerprint (Zero-Unsafe, Portable 32/64-bit)
// ============================================================================

// VDSFingerprint is a deterministic, endian-independent 128-bit content hash.
type VDSFingerprint [2]uint64

// IsZero reports whether the fingerprint is all zeroes.
func (f VDSFingerprint) IsZero() bool {
	return f[0] == 0 && f[1] == 0
}

func vdsMix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func vdsMixLane(acc, val, mult uint64) uint64 {
	hi, lo := bits.Mul64(acc^val, mult)
	return lo ^ hi
}

// ComputeFingerprint returns a deterministic 128-bit fingerprint of data.
// Portable across amd64, arm64, and 386 with 0 B/op, 0 allocs/op.
func ComputeFingerprint(data []byte) VDSFingerprint {
	const (
		s0 = 0x9e3779b97f4a7c15
		s1 = 0x517cc1b727220a95
		m0 = 0xbf58476d1ce4e5b9
		m1 = 0x94d049bb133111eb
	)
	n := uint64(len(data))
	a := s0 ^ (n * m0)
	b := s1 ^ (n * m1)

	i := 0
	for i+16 <= len(data) {
		w0 := binary.LittleEndian.Uint64(data[i : i+8])
		w1 := binary.LittleEndian.Uint64(data[i+8 : i+16])
		a = vdsMixLane(a, w0, m0)
		b = vdsMixLane(b, w1, m1)
		a = bits.RotateLeft64(a, 27) ^ b
		b = bits.RotateLeft64(b, 31) ^ a
		i += 16
	}
	if i+8 <= len(data) {
		w := binary.LittleEndian.Uint64(data[i : i+8])
		a = vdsMixLane(a, w, m0)
		b = vdsMixLane(b, bits.RotateLeft64(w, 17), m1)
		i += 8
	}
	var tail uint64
	for shift := uint(0); i < len(data); shift += 8 {
		tail |= uint64(data[i]) << shift
		i++
	}
	a = vdsMixLane(a, tail^n, m0)
	b = vdsMixLane(b, tail^(n<<1), m1)
	return VDSFingerprint{vdsMix64(a ^ (b >> 1)), vdsMix64(b ^ (a << 1))}
}

// CombineNodeFingerprint hashes two child fingerprints with level domain separation.
func CombineNodeFingerprint(left, right VDSFingerprint, level uint8) VDSFingerprint {
	const (
		m0 = 0xd6e8feb86659fd93
		m1 = 0xa0761d6478bd642f
	)
	tag := uint64(level)*0x9e3779b97f4a7c15 ^ 0x2545f4914f6cdd1d
	a := vdsMixLane(left[0]^tag, right[0], m0)
	b := vdsMixLane(left[1]^bits.RotateLeft64(tag, 19), right[1], m1)
	return VDSFingerprint{vdsMix64(a ^ right[1]), vdsMix64(b ^ left[0])}
}

// ============================================================================
// 2. Content-Addressed Binary Merkle Tree & Zero-Alloc Subtree Diff
// ============================================================================

// VDSDeltaOpKind identifies the reconciliation action emitted by DiffInto.
type VDSDeltaOpKind uint8

const (
	VDSOpReplace VDSDeltaOpKind = 1
	VDSOpDelete  VDSDeltaOpKind = 2
)

// VDSDeltaOp describes one leaf difference from leader to follower.
type VDSDeltaOp struct {
	LeafIndex   uint32
	Kind        VDSDeltaOpKind
	Fingerprint VDSFingerprint
}

// VDSDiffStats summarizes how effectively the Merkle diff skipped unchanged state.
type VDSDiffStats struct {
	SubtreesMatched int
	SubtreesVisited int
	LeavesTotal     int
	LeavesUnchanged int
	LeavesDirty     int
	LeavesDeleted   int
	SummaryBytes    int
}

// VDSDiffScratch holds reusable traversal buffers for zero-alloc DiffInto calls.
type VDSDiffScratch struct {
	stack []int
}

// VDSMerkleTree is a flat, pointer-free (noscan) binary Merkle tree over leaf
// fingerprints with O(log L) incremental updates and O(dirty * log L) diffing.
type VDSMerkleTree struct {
	numLeaves int
	base      int // power-of-2 leaf offset; nodes[1] is root, nodes[base+i] is leaf i
	height    uint8
	nodes     []VDSFingerprint
}

// NewVDSMerkleTree allocates a Merkle tree sized for leafCap leaves.
func NewVDSMerkleTree(leafCap int) *VDSMerkleTree {
	base, h := merkleBase(leafCap)
	return &VDSMerkleTree{
		numLeaves: 0,
		base:      base,
		height:    h,
		nodes:     make([]VDSFingerprint, base*2),
	}
}

func merkleBase(n int) (int, uint8) {
	if n < 1 {
		n = 1
	}
	base := 1
	var h uint8
	for base < n {
		base <<= 1
		h++
	}
	return base, h
}

// Root returns the 128-bit Merkle root covering all leaves.
func (t *VDSMerkleTree) Root() VDSFingerprint {
	if t == nil || len(t.nodes) < 2 {
		return VDSFingerprint{}
	}
	return t.nodes[1]
}

// LeafCount returns the number of active leaves in the tree.
func (t *VDSMerkleTree) LeafCount() int {
	if t == nil {
		return 0
	}
	return t.numLeaves
}

// LeafFingerprint returns the stored 128-bit fingerprint of leaf idx.
func (t *VDSMerkleTree) LeafFingerprint(idx int) VDSFingerprint {
	if t == nil || idx < 0 || idx >= t.numLeaves {
		return VDSFingerprint{}
	}
	return t.nodes[t.base+idx]
}

// Reset clears leaf fingerprints while preserving backing slice capacity.
func (t *VDSMerkleTree) Reset(numLeaves int) {
	base, h := merkleBase(numLeaves)
	need := base * 2
	if cap(t.nodes) < need {
		t.nodes = make([]VDSFingerprint, need)
	} else {
		t.nodes = t.nodes[:need]
		clear(t.nodes)
	}
	t.base = base
	t.height = h
	t.numLeaves = numLeaves
}

// Build computes all leaf fingerprints and internal Merkle nodes from leaves.
func (t *VDSMerkleTree) Build(leaves [][]byte) {
	t.Reset(len(leaves))
	for i := range leaves {
		t.nodes[t.base+i] = ComputeFingerprint(leaves[i])
	}
	t.rebuildInternal()
}

func (t *VDSMerkleTree) rebuildInternal() {
	level := uint8(1)
	levelEnd := t.base
	for node := t.base - 1; node >= 1; node-- {
		t.nodes[node] = CombineNodeFingerprint(t.nodes[node<<1], t.nodes[(node<<1)|1], level)
		if node == levelEnd>>1 {
			levelEnd = node
			level++
		}
	}
}

// UpdateLeaf updates leaf idx's fingerprint and recomputes its O(log L) ancestor path.
func (t *VDSMerkleTree) UpdateLeaf(idx int, fp VDSFingerprint) {
	if idx < 0 {
		return
	}
	if idx >= t.base {
		// Grow tree capacity to fit idx while preserving existing leaves.
		newBase, newH := merkleBase(idx + 1)
		newNodes := make([]VDSFingerprint, newBase*2)
		for i := range t.numLeaves {
			newNodes[newBase+i] = t.nodes[t.base+i]
		}
		t.base = newBase
		t.height = newH
		t.nodes = newNodes
		t.rebuildInternal()
	}
	if idx >= t.numLeaves {
		t.numLeaves = idx + 1
	}
	pos := t.base + idx
	t.nodes[pos] = fp
	level := uint8(1)
	for pos > 1 {
		parent := pos >> 1
		t.nodes[parent] = CombineNodeFingerprint(t.nodes[parent<<1], t.nodes[(parent<<1)|1], level)
		pos = parent
		level++
	}
}

// DeleteLeaf clears leaf idx's fingerprint and updates ancestors; if idx is the
// final active leaf, trims trailing active count.
func (t *VDSMerkleTree) DeleteLeaf(idx int) {
	if idx < 0 || idx >= t.numLeaves {
		return
	}
	t.UpdateLeaf(idx, VDSFingerprint{})
	for t.numLeaves > 0 && t.nodes[t.base+t.numLeaves-1].IsZero() {
		t.numLeaves--
	}
}

// DiffInto compares leader (t) against follower using top-down Merkle subtree
// pruning, appending minimal VDSDeltaOp actions into dst.
// Identical subtrees are skipped in O(1) without inspecting child leaves.
// Allocates 0 B/op, 0 allocs/op warm when dst and sc have sufficient capacity.
func (t *VDSMerkleTree) DiffInto(
	follower *VDSMerkleTree,
	dst []VDSDeltaOp,
	sc *VDSDiffScratch,
) ([]VDSDeltaOp, VDSDiffStats) {
	maxLeaves := t.numLeaves
	if follower != nil && follower.numLeaves > maxLeaves {
		maxLeaves = follower.numLeaves
	}
	stats := VDSDiffStats{LeavesTotal: maxLeaves}
	if maxLeaves == 0 {
		return dst, stats
	}

	// Fast exact root match (O(1), skips 100% of leaves!).
	if follower != nil && t.base == follower.base && t.numLeaves == follower.numLeaves && t.Root() == follower.Root() {
		stats.SubtreesMatched = 1
		stats.SubtreesVisited = 1
		stats.LeavesUnchanged = t.numLeaves
		stats.SummaryBytes = 16
		return dst, stats
	}

	// If tree heights differ, walk leaf ranges conservatively using fingerprints.
	if follower == nil || t.base != follower.base {
		for i := range maxLeaves {
			lfp := t.LeafFingerprint(i)
			var ffp VDSFingerprint
			if follower != nil {
				ffp = follower.LeafFingerprint(i)
			}
			if i >= t.numLeaves {
				dst = append(dst, VDSDeltaOp{LeafIndex: uint32(i), Kind: VDSOpDelete})
				stats.LeavesDeleted++
			} else if lfp != ffp || i >= followerLeafCount(follower) {
				dst = append(dst, VDSDeltaOp{LeafIndex: uint32(i), Kind: VDSOpReplace, Fingerprint: lfp})
				stats.LeavesDirty++
			} else {
				stats.LeavesUnchanged++
			}
		}
		stats.SummaryBytes = 16
		return dst, stats
	}

	var stack []int
	if sc != nil {
		stack = sc.stack[:0]
	} else {
		stack = make([]int, 0, 64)
	}
	stack = append(stack, 1)

	for len(stack) > 0 {
		node := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		stats.SubtreesVisited++

		if t.nodes[node] == follower.nodes[node] {
			stats.SubtreesMatched++
			// Compute leaf span covered by this internal node.
			span := merkleNodeSpan(node, t.base)
			start := merkleNodeStart(node, span, t.base)
			if start < maxLeaves {
				end := min(start+span, maxLeaves)
				stats.LeavesUnchanged += end - start
			}
			continue
		}

		if node >= t.base {
			idx := node - t.base
			if idx >= maxLeaves {
				continue
			}
			if idx >= t.numLeaves {
				if idx < follower.numLeaves {
					dst = append(dst, VDSDeltaOp{LeafIndex: uint32(idx), Kind: VDSOpDelete})
					stats.LeavesDeleted++
				}
				continue
			}
			dst = append(dst, VDSDeltaOp{
				LeafIndex:   uint32(idx),
				Kind:        VDSOpReplace,
				Fingerprint: t.nodes[node],
			})
			stats.LeavesDirty++
			continue
		}

		// Push right then left so output LeafIndex order is strictly ascending.
		right := (node << 1) | 1
		left := node << 1
		stack = append(stack, right, left)
	}
	if sc != nil {
		sc.stack = stack[:0]
	}
	// Each visited internal node exchanges one 16-byte hash summary entry.
	stats.SummaryBytes = stats.SubtreesVisited * 16
	return dst, stats
}

func followerLeafCount(f *VDSMerkleTree) int {
	if f == nil {
		return 0
	}
	return f.numLeaves
}

func merkleNodeSpan(node, base int) int {
	depth := bits.Len(uint(node)) - 1
	height := bits.Len(uint(base)) - 1
	return 1 << uint(height-depth)
}

func merkleNodeStart(node, span, base int) int {
	depth := bits.Len(uint(node)) - 1
	firstAtDepth := 1 << uint(depth)
	return (node - firstAtDepth) * span
}

// ============================================================================
// 3. VDS1 Fail-Closed CRC32C-Framed Resumable Chunk Wire Format
// ============================================================================

// VDSFrame is a single CRC32C-authenticated snapshot stream packet.
type VDSFrame struct {
	Kind        VDSFrameKind
	SnapshotID  uint64
	SeqNo       uint64
	LeafIndex   uint32
	Fingerprint VDSFingerprint
	Payload     []byte
}

// EncodeVDSFrameInto serializes f into a CRC32C-framed VDS1 packet appended to dst.
// Allocates 0 B/op, 0 allocs/op warm when dst has sufficient capacity.
func EncodeVDSFrameInto(dst []byte, f VDSFrame) ([]byte, error) {
	if !f.Kind.valid() {
		return dst, ErrVDSCorrupt
	}
	if len(f.Payload) > VDSMaxLeafBytes {
		return dst, ErrVDSCorrupt
	}
	if (f.Kind == VDSFrameDelete || f.Kind == VDSFrameCommit) && len(f.Payload) != 0 {
		return dst, ErrVDSCorrupt
	}
	start := len(dst)
	need := vdsHeaderSize + len(f.Payload) + vdsCRCSize
	if cap(dst)-start < need {
		grown := make([]byte, start+need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+need]
	}
	buf := dst[start:]
	buf[0] = vdsMagic0
	buf[1] = vdsMagic1
	buf[2] = vdsMagic2
	buf[3] = vdsMagic3
	buf[4] = vdsVersion
	buf[5] = byte(f.Kind)
	buf[6] = 0
	buf[7] = 0
	binary.LittleEndian.PutUint64(buf[8:16], f.SnapshotID)
	binary.LittleEndian.PutUint64(buf[16:24], f.SeqNo)
	binary.LittleEndian.PutUint32(buf[24:28], f.LeafIndex)
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(f.Payload)))
	binary.LittleEndian.PutUint64(buf[32:40], f.Fingerprint[0])
	binary.LittleEndian.PutUint64(buf[40:48], f.Fingerprint[1])
	copy(buf[vdsHeaderSize:], f.Payload)
	crcEnd := vdsHeaderSize + len(f.Payload)
	crc := crc32.Checksum(buf[:crcEnd], vdsCastagnoliTable)
	binary.LittleEndian.PutUint32(buf[crcEnd:crcEnd+vdsCRCSize], crc)
	return dst, nil
}

// DecodeVDSFrame validates framing, bounds, Castagnoli CRC32C, and (for Replace
// frames) the 128-bit leaf fingerprint, returning a zero-copy Payload slice.
// Allocates 0 B/op, 0 allocs/op.
func DecodeVDSFrame(src []byte) (VDSFrame, int, error) {
	if len(src) < vdsMinFrame {
		return VDSFrame{}, 0, ErrVDSTruncated
	}
	if src[0] != vdsMagic0 || src[1] != vdsMagic1 || src[2] != vdsMagic2 || src[3] != vdsMagic3 || src[4] != vdsVersion {
		return VDSFrame{}, 0, ErrVDSCorrupt
	}
	kind := VDSFrameKind(src[5])
	if !kind.valid() || src[6] != 0 || src[7] != 0 {
		return VDSFrame{}, 0, ErrVDSCorrupt
	}
	payLenU32 := binary.LittleEndian.Uint32(src[28:32])
	if uint64(payLenU32) > VDSMaxLeafBytes {
		return VDSFrame{}, 0, ErrVDSCorrupt
	}
	if (kind == VDSFrameDelete || kind == VDSFrameCommit) && payLenU32 != 0 {
		return VDSFrame{}, 0, ErrVDSCorrupt
	}
	totalU64 := uint64(vdsHeaderSize) + uint64(payLenU32) + uint64(vdsCRCSize)
	if totalU64 > uint64(len(src)) {
		return VDSFrame{}, 0, ErrVDSTruncated
	}
	total := int(totalU64)
	crcEnd := vdsHeaderSize + int(payLenU32)
	wantCRC := binary.LittleEndian.Uint32(src[crcEnd:total])
	if crc32.Checksum(src[:crcEnd], vdsCastagnoliTable) != wantCRC {
		return VDSFrame{}, 0, ErrVDSCorrupt
	}
	fp := VDSFingerprint{
		binary.LittleEndian.Uint64(src[32:40]),
		binary.LittleEndian.Uint64(src[40:48]),
	}
	var payload []byte
	if payLenU32 > 0 {
		payload = src[vdsHeaderSize:crcEnd]
	}
	if kind == VDSFrameReplace && ComputeFingerprint(payload) != fp {
		return VDSFrame{}, 0, ErrVDSFingerprintMismatch
	}
	return VDSFrame{
		Kind:        kind,
		SnapshotID:  binary.LittleEndian.Uint64(src[8:16]),
		SeqNo:       binary.LittleEndian.Uint64(src[16:24]),
		LeafIndex:   binary.LittleEndian.Uint32(src[24:28]),
		Fingerprint: fp,
		Payload:     payload,
	}, total, nil
}

// ============================================================================
// 4. Leaf Store & Resumable Stream Receiver
// ============================================================================

// VDSLeafStore holds leaf payloads paired with a synchronized VDSMerkleTree.
type VDSLeafStore struct {
	Leaves [][]byte
	Tree   *VDSMerkleTree
}

// NewVDSLeafStore creates a leaf store initialized from initial leaf payloads.
func NewVDSLeafStore(leaves [][]byte) *VDSLeafStore {
	cp := make([][]byte, len(leaves))
	for i := range leaves {
		b := make([]byte, len(leaves[i]))
		copy(b, leaves[i])
		cp[i] = b
	}
	tree := NewVDSMerkleTree(len(cp))
	tree.Build(cp)
	return &VDSLeafStore{
		Leaves: cp,
		Tree:   tree,
	}
}

// SetLeaf writes payload into slot idx (reusing capacity for 0 allocs warm) and
// updates the Merkle tree incrementally in O(log L).
func (s *VDSLeafStore) SetLeaf(idx int, payload []byte, fp VDSFingerprint) {
	if idx >= len(s.Leaves) {
		grown := make([][]byte, idx+1)
		copy(grown, s.Leaves)
		s.Leaves = grown
	}
	if cap(s.Leaves[idx]) < len(payload) {
		s.Leaves[idx] = make([]byte, len(payload))
	} else {
		s.Leaves[idx] = s.Leaves[idx][:len(payload)]
	}
	copy(s.Leaves[idx], payload)
	s.Tree.UpdateLeaf(idx, fp)
}

// DeleteLeaf removes leaf idx and updates the Merkle tree incrementally.
func (s *VDSLeafStore) DeleteLeaf(idx int) {
	if idx < 0 || idx >= len(s.Leaves) {
		return
	}
	s.Leaves[idx] = s.Leaves[idx][:0]
	s.Tree.DeleteLeaf(idx)
	for len(s.Leaves) > 0 && len(s.Leaves[len(s.Leaves)-1]) == 0 && len(s.Leaves) > s.Tree.LeafCount() {
		s.Leaves = s.Leaves[:len(s.Leaves)-1]
	}
}

// TotalPayloadBytes returns the sum of all active leaf byte lengths.
func (s *VDSLeafStore) TotalPayloadBytes() int64 {
	var total int64
	for i := range s.Leaves {
		total += int64(len(s.Leaves[i]))
	}
	return total
}

// VDSStreamReceiver applies VDS1 frames idempotently with checkpointed resume
// and end-to-end 128-bit Merkle root verification on commit.
type VDSStreamReceiver struct {
	SnapshotID      uint64
	NextExpectedSeq uint64
	AppliedFrames   uint64
	SkippedFrames   uint64
	BytesApplied    int64
	Committed       bool
}

// NewVDSStreamReceiver creates a receiver pinned to snapshotID starting at seq 0.
func NewVDSStreamReceiver(snapshotID uint64) *VDSStreamReceiver {
	return &VDSStreamReceiver{SnapshotID: snapshotID}
}

// ResumeFromSeq returns the next sequence number needed to resume after disconnect.
func (r *VDSStreamReceiver) ResumeFromSeq() uint64 {
	return r.NextExpectedSeq
}

// ApplyFrame validates ordering, idempotently skips already-applied sequences,
// mutates store, and verifies the global Merkle root on VDSFrameCommit.
// Allocates 0 B/op, 0 allocs/op warm when replacing existing leaf slots.
func (r *VDSStreamReceiver) ApplyFrame(f VDSFrame, store *VDSLeafStore) error {
	if f.SnapshotID != r.SnapshotID {
		return ErrVDSSnapshotMismatch
	}
	if f.SeqNo < r.NextExpectedSeq {
		r.SkippedFrames++
		return nil
	}
	if f.SeqNo > r.NextExpectedSeq {
		return ErrVDSOutOfOrder
	}
	switch f.Kind {
	case VDSFrameReplace:
		store.SetLeaf(int(f.LeafIndex), f.Payload, f.Fingerprint)
		r.BytesApplied += int64(len(f.Payload))
	case VDSFrameDelete:
		store.DeleteLeaf(int(f.LeafIndex))
	case VDSFrameCommit:
		if store.Tree.Root() != f.Fingerprint {
			return ErrVDSRootMismatch
		}
		r.Committed = true
	default:
		return ErrVDSCorrupt
	}
	r.NextExpectedSeq++
	r.AppliedFrames++
	return nil
}
