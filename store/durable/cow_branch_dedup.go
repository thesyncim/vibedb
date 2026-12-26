package durable

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"sync"
)

// CowBranchStore (VCDU) provides O(1) copy-on-write database branching over
// immutable, content-addressed leaves with deterministic 128-bit digests and
// immediate inline refcount reclamation.
//
// Invariants:
//   - Zero background goroutines: every node, leaf, and arena span whose
//     refCount drops to zero is reclaimed synchronously inline inside PutLeaf,
//     DeleteLeaf, or DropBranch. No VACUUM step exists.
//   - O(1) branching: ForkBranch duplicates only the branch header (root node
//     ID, root shift, leaf count, logical bytes) and increments the root node
//     refCount.
//   - Structural diff: DiffBranchesInto runs under RLock with a stack-allocated
//     traversal buffer and skips any shared subtree whose node IDs match at
//     the same shift in O(1), visiting only diverged paths.
//   - Lossless deduplication: identical leaf payloads share one leaf slot via
//     a pointer-free open-addressed table using backward-shift deletion (no
//     tombstones). Existing content is byte-compared before deduplicating so a
//     128-bit digest collision fails closed with ErrCowHashCollision.
//   - Thread-safety: all exported methods are safe for concurrent callers via a
//     single RWMutex guarding pointer-free slice arenas.
//   - Warm zero-alloc: ForkBranch, GetLeafInto, DeleteLeaf, and
//     DiffBranchesInto perform 0 B/op once table and arena capacity are warm.

const (
	cowBranchBits = 4
	cowBranchFan  = 1 << cowBranchBits
	cowBranchMask = cowBranchFan - 1
	cowMaxShift   = 60
	cowNilNode    = uint32(0)
	cowNilLeaf    = uint32(0)
	cowNilBranch  = uint32(0)
)

var (
	cowCRCTable = crc32c.Table

	// ErrCowInvalid reports invalid arguments such as branch ID 0 or oversized payload.
	ErrCowInvalid = errors.New("durable: vcdu invalid argument")
	// ErrCowBranchExists reports creating or forking onto an active branch ID.
	ErrCowBranchExists = errors.New("durable: vcdu branch already exists")
	// ErrCowBranchNotFound reports referencing an unknown branch ID.
	ErrCowBranchNotFound = errors.New("durable: vcdu branch not found")
	// ErrCowHashCollision reports two distinct payloads sharing a 128-bit digest.
	ErrCowHashCollision = errors.New("durable: vcdu content hash collision")
	// ErrCowCorrupt reports malformed, truncated, or inconsistent VCDU manifest data.
	ErrCowCorrupt = errors.New("durable: vcdu corrupt manifest")
	// ErrCowBadMagic reports a VCDU manifest with an invalid magic header.
	ErrCowBadMagic = errors.New("durable: vcdu invalid magic")
	// ErrCowBadCRC reports a VCDU manifest or leaf payload Castagnoli CRC32C mismatch.
	ErrCowBadCRC = errors.New("durable: vcdu crc32c mismatch")
)

// ContentHash is a deterministic 128-bit content digest derived from the first
// 16 bytes of SHA-256 over the raw leaf payload.
type ContentHash [2]uint64

// HashLeafContent returns the deterministic 128-bit digest of payload with 0 B/op.
func HashLeafContent(payload []byte) ContentHash {
	sum := sha256.Sum256(payload)
	return ContentHash{
		binary.LittleEndian.Uint64(sum[0:8]),
		binary.LittleEndian.Uint64(sum[8:16]),
	}
}

// DiffKind classifies a leaf difference between a base and target branch.
type DiffKind uint8

const (
	// DiffAdded indicates a leaf exists only in the target branch.
	DiffAdded DiffKind = iota + 1
	// DiffRemoved indicates a leaf exists only in the base branch.
	DiffRemoved
	// DiffModified indicates a leaf exists in both branches with different digests.
	DiffModified
)

// BranchDiffEntry describes one diverged leaf returned by DiffBranchesInto.
type BranchDiffEntry struct {
	LeafID    uint64
	OldDigest ContentHash
	NewDigest ContentHash
	Kind      DiffKind
	_         [7]byte
}

// CowBranchStats summarizes live storage, deduplication, and inline reclamation.
type CowBranchStats struct {
	Branches            uint64
	LiveLeaves          uint64
	LiveNodes           uint64
	LogicalLeaves       uint64
	UniquePayloadBytes  uint64
	LogicalPayloadBytes uint64
	ArenaBytes          uint64
	ReclaimedLeaves     uint64
	ReclaimedNodes      uint64
	DedupHits           uint64
}

// DedupRatio returns LogicalPayloadBytes / UniquePayloadBytes (1.0 when empty).
func (s CowBranchStats) DedupRatio() float64 {
	if s.UniquePayloadBytes == 0 {
		return 1.0
	}
	return float64(s.LogicalPayloadBytes) / float64(s.UniquePayloadBytes)
}

// CowBranchStore manages O(1) copy-on-write branches backed by a deduplicated,
// inline-refcounted leaf store.
type CowBranchStore struct {
	mu             sync.RWMutex
	nodes          []cowNode // 1-based; index 0 is cowNilNode sentinel
	freeNodes      []uint32
	leaves         []cowLeaf // 1-based; index 0 is cowNilLeaf sentinel
	freeLeaves     []uint32
	branches       []cowBranch // 1-based; index 0 is cowNilBranch sentinel
	freeBranches   []uint32
	dedupTable     []cowDedupSlot
	dedupLen       int
	branchTable    []cowBranchSlot
	branchLen      int
	payload        []byte
	payloadTracked uint64
	payloadTrackID uint64
	closed         bool
	freeSpans      []cowFreeSpan
	reclaimStack   []uint32
	liveLeaves     uint64
	liveNodes      uint64
	logicalLeaves  uint64
	logicalBytes   uint64
	uniqueBytes    uint64
	reclaimedL     uint64
	reclaimedN     uint64
	dedupHits      uint64
}

// NewCowBranchStore creates an empty copy-on-write branch store with modest
// pre-allocated tables so warm lookups, forks, and diffs do not allocate.
func NewCowBranchStore() *CowBranchStore {
	return &CowBranchStore{
		nodes:        make([]cowNode, 1, 64),
		leaves:       make([]cowLeaf, 1, 64),
		branches:     make([]cowBranch, 1, 16),
		dedupTable:   make([]cowDedupSlot, 128),
		branchTable:  make([]cowBranchSlot, 32),
		freeNodes:    make([]uint32, 0, 32),
		freeLeaves:   make([]uint32, 0, 32),
		freeBranches: make([]uint32, 0, 16),
		freeSpans:    make([]cowFreeSpan, 0, 16),
		reclaimStack: make([]uint32, 0, 64),
	}
}

// Close releases all backing payload memory accounted under memlife.TagCowBranch
// and clears internal arenas. It is idempotent and safe to call on nil.
func (s *CowBranchStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releasePayloadLocked()
	s.nodes = nil
	s.freeNodes = nil
	s.leaves = nil
	s.freeLeaves = nil
	s.branches = nil
	s.freeBranches = nil
	s.dedupTable = nil
	s.branchTable = nil
	s.freeSpans = nil
	s.reclaimStack = nil
	s.dedupLen = 0
	s.branchLen = 0
	s.liveLeaves = 0
	s.liveNodes = 0
	s.logicalLeaves = 0
	s.logicalBytes = 0
	s.uniqueBytes = 0
	s.closed = true
	return nil
}

// CreateBranch registers a new empty branch with the given non-zero branch ID.
func (s *CowBranchStore) CreateBranch(branchID uint64) error {
	if branchID == 0 {
		return ErrCowInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if s.lookupBranchSlot(branchID) != cowNilBranch {
		return ErrCowBranchExists
	}
	s.allocBranch(branchID, cowNilNode, 0, 0, 0)
	return nil
}

// ForkBranch creates childID as an O(1) copy-on-write clone of parentID.
// No leaves or internal nodes are copied; only the root node refCount increases.
func (s *CowBranchStore) ForkBranch(parentID, childID uint64) error {
	if parentID == 0 || childID == 0 {
		return ErrCowInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	pSlot := s.lookupBranchSlot(parentID)
	if pSlot == cowNilBranch {
		return ErrCowBranchNotFound
	}
	if s.lookupBranchSlot(childID) != cowNilBranch {
		return ErrCowBranchExists
	}
	p := s.branches[pSlot]
	if p.root != cowNilNode {
		s.nodes[p.root].refCount++
	}
	s.allocBranch(childID, p.root, p.rootShift, p.leafCount, p.payloadBytes)
	s.logicalLeaves += p.leafCount
	s.logicalBytes += p.payloadBytes
	return nil
}

// DropBranch removes branchID and immediately reclaims every node, leaf, and
// payload span whose refCount drops to zero.
func (s *CowBranchStore) DropBranch(branchID uint64) error {
	if branchID == 0 {
		return ErrCowInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	slot := s.lookupBranchSlot(branchID)
	if slot == cowNilBranch {
		return ErrCowBranchNotFound
	}
	b := s.branches[slot]
	s.logicalLeaves -= b.leafCount
	s.logicalBytes -= b.payloadBytes
	if b.root != cowNilNode {
		s.releaseNode(b.root)
	}
	s.deleteBranchIndex(branchID)
	s.branches[slot] = cowBranch{}
	s.freeBranches = append(s.freeBranches, slot)
	return nil
}

func (s *CowBranchStore) findLeafSlot(b cowBranch, leafID uint64) uint32 {
	if b.root == cowNilNode || (b.rootShift < cowMaxShift && (leafID>>(b.rootShift+cowBranchBits)) != 0) {
		return cowNilLeaf
	}
	cur := b.root
	for cur != cowNilNode {
		nd := &s.nodes[cur]
		c := nd.children[(leafID>>nd.shift)&cowBranchMask]
		if nd.shift == 0 {
			return c
		}
		cur = c
	}
	return cowNilLeaf
}

// GetLeafInto copies the leaf payload for (branchID, leafID) into dst,
// verifying its Castagnoli CRC32C checksum. Returns (out, true, nil) when found.
func (s *CowBranchStore) GetLeafInto(branchID, leafID uint64, dst []byte) ([]byte, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return dst[:0], false, ErrClosed
	}
	bSlot := s.lookupBranchSlot(branchID)
	if bSlot == cowNilBranch {
		return dst[:0], false, ErrCowBranchNotFound
	}
	lSlot := s.findLeafSlot(s.branches[bSlot], leafID)
	if lSlot == cowNilLeaf {
		return dst[:0], false, nil
	}
	lf := s.leaves[lSlot]
	raw := s.payload[lf.dataOff : lf.dataOff+uint64(lf.dataLen)]
	if crc32.Checksum(raw, cowCRCTable) != lf.dataCRC {
		return dst[:0], false, ErrCowBadCRC
	}
	if cap(dst) < len(raw) {
		dst = make([]byte, len(raw))
	} else {
		dst = dst[:len(raw)]
	}
	copy(dst, raw)
	return dst, true, nil
}

// PutLeaf stores payload at (branchID, leafID), deduplicating identical content
// across all branches. Replaced unshared leaves are reclaimed inline.
func (s *CowBranchStore) PutLeaf(branchID, leafID uint64, payload []byte) (ContentHash, bool, error) {
	if branchID == 0 || uint64(len(payload)) > uint64(^uint32(0)) {
		return ContentHash{}, false, ErrCowInvalid
	}
	digest := HashLeafContent(payload)
	newLen := uint64(len(payload))

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ContentHash{}, false, ErrClosed
	}
	bSlot := s.lookupBranchSlot(branchID)
	if bSlot == cowNilBranch {
		return ContentHash{}, false, ErrCowBranchNotFound
	}
	b := &s.branches[bSlot]

	leafSlot := s.lookupDedup(digest)
	deduped := false
	if leafSlot != cowNilLeaf {
		lf := s.leaves[leafSlot]
		if !bytes.Equal(s.payload[lf.dataOff:lf.dataOff+uint64(lf.dataLen)], payload) {
			return ContentHash{}, false, ErrCowHashCollision
		}
		if s.findLeafSlot(*b, leafID) == leafSlot {
			s.dedupHits++
			return digest, true, nil
		}
		deduped = true
		s.dedupHits++
	} else {
		leafSlot = s.allocLeaf(digest, payload)
	}

	if b.root == cowNilNode {
		b.rootShift = shiftForKey(leafID)
		b.root = s.allocNode(b.rootShift)
	} else {
		for b.rootShift < cowMaxShift && (leafID>>(b.rootShift+cowBranchBits)) != 0 {
			nextShift := b.rootShift + cowBranchBits
			newRoot := s.allocNode(nextShift)
			s.nodes[newRoot].children[0] = b.root
			s.nodes[newRoot].count = 1
			b.root = newRoot
			b.rootShift = nextShift
		}
	}

	var path [16]uint32
	var idxs [16]uint8
	var sharedAt [16]bool
	depth, cur, shared := 0, b.root, false
	for {
		if s.nodes[cur].refCount > 1 {
			shared = true
		}
		shift := s.nodes[cur].shift
		idx := uint8((leafID >> shift) & cowBranchMask)
		path[depth], idxs[depth], sharedAt[depth] = cur, idx, shared
		depth++
		if shift == 0 {
			break
		}
		next := s.nodes[cur].children[idx]
		if next == cowNilNode {
			for cs := shift - cowBranchBits; ; cs -= cowBranchBits {
				created := s.allocNode(cs)
				path[depth], idxs[depth], sharedAt[depth] = created, uint8((leafID>>cs)&cowBranchMask), false
				depth++
				if cs == 0 {
					break
				}
			}
			break
		}
		cur = next
	}

	oldLeaf := s.nodes[path[depth-1]].children[idxs[depth-1]]
	var oldLen uint64
	if oldLeaf != cowNilLeaf {
		oldLen = uint64(s.leaves[oldLeaf].dataLen)
	}

	s.leaves[leafSlot].refCount++
	newChild := leafSlot
	for d := depth - 1; d >= 0; d-- {
		nodeID, idx := path[d], int(idxs[d])
		if sharedAt[d] {
			cloneID := s.cloneNodeForPath(nodeID, idx)
			clone := &s.nodes[cloneID]
			if clone.children[idx] == 0 {
				clone.count++
			}
			clone.children[idx] = newChild
			// Only the topmost shared node loses an edge from this branch;
			// deeper nodes remain referenced by their untouched parent node.
			if d == 0 || !sharedAt[d-1] {
				s.nodes[nodeID].refCount--
			}
			newChild = cloneID
		} else {
			nd := &s.nodes[nodeID]
			prev := nd.children[idx]
			if d == depth-1 {
				if prev != cowNilLeaf {
					s.releaseLeaf(prev)
				} else {
					nd.count++
				}
			} else if prev == cowNilNode {
				nd.count++
			}
			nd.children[idx] = newChild
			newChild = nodeID
		}
	}
	b.root = newChild
	if oldLeaf == cowNilLeaf {
		b.leafCount++
		s.logicalLeaves++
		b.payloadBytes += newLen
		s.logicalBytes += newLen
	} else {
		b.payloadBytes = b.payloadBytes - oldLen + newLen
		s.logicalBytes = s.logicalBytes - oldLen + newLen
	}
	return digest, deduped, nil
}

// DeleteLeaf removes (branchID, leafID) and immediately reclaims any unshared
// leaf and empty internal nodes inline. Returns true if the leaf existed.
func (s *CowBranchStore) DeleteLeaf(branchID, leafID uint64) (bool, error) {
	if branchID == 0 {
		return false, ErrCowInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, ErrClosed
	}
	bSlot := s.lookupBranchSlot(branchID)
	if bSlot == cowNilBranch {
		return false, ErrCowBranchNotFound
	}
	b := &s.branches[bSlot]
	if b.root == cowNilNode || (b.rootShift < cowMaxShift && (leafID>>(b.rootShift+cowBranchBits)) != 0) {
		return false, nil
	}

	var path [16]uint32
	var idxs [16]uint8
	var sharedAt [16]bool
	depth, cur, shared := 0, b.root, false
	for {
		if s.nodes[cur].refCount > 1 {
			shared = true
		}
		shift := s.nodes[cur].shift
		idx := uint8((leafID >> shift) & cowBranchMask)
		path[depth], idxs[depth], sharedAt[depth] = cur, idx, shared
		depth++
		next := s.nodes[cur].children[idx]
		if shift == 0 {
			if next == cowNilLeaf {
				return false, nil
			}
			break
		}
		if next == cowNilNode {
			return false, nil
		}
		cur = next
	}

	oldLeaf := s.nodes[path[depth-1]].children[idxs[depth-1]]
	oldLen := uint64(s.leaves[oldLeaf].dataLen)
	newChild := uint32(0)
	for d := depth - 1; d >= 0; d-- {
		nodeID, idx := path[d], int(idxs[d])
		if sharedAt[d] {
			if s.nodes[nodeID].count == 1 && newChild == 0 {
				if d == 0 || !sharedAt[d-1] {
					s.nodes[nodeID].refCount--
				}
				newChild = 0
				continue
			}
			cloneID := s.cloneNodeForPath(nodeID, idx)
			clone := &s.nodes[cloneID]
			clone.children[idx] = newChild
			if newChild == 0 {
				clone.count--
			}
			if d == 0 || !sharedAt[d-1] {
				s.nodes[nodeID].refCount--
			}
			newChild = cloneID
		} else {
			nd := &s.nodes[nodeID]
			if d == depth-1 {
				s.releaseLeaf(nd.children[idx])
			}
			nd.children[idx] = newChild
			if newChild == 0 {
				nd.count--
			}
			if nd.count == 0 {
				*nd = cowNode{}
				s.freeNodes = append(s.freeNodes, nodeID)
				s.liveNodes--
				s.reclaimedN++
				newChild = 0
			} else {
				newChild = nodeID
			}
		}
	}

	b.root = newChild
	if b.root == cowNilNode {
		b.rootShift = 0
	} else {
		b.rootShift = s.nodes[b.root].shift
	}
	b.leafCount--
	b.payloadBytes -= oldLen
	s.logicalLeaves--
	s.logicalBytes -= oldLen
	return true, nil
}

func (s *CowBranchStore) emitSubtree(stack []cowDiffFrame, out []BranchDiffEntry, node uint32, shift uint8, prefix uint64, added bool) ([]cowDiffFrame, []BranchDiffEntry) {
	nd := &s.nodes[node]
	if shift == 0 {
		for i := 0; i < cowBranchFan; i++ {
			c := nd.children[i]
			if c == cowNilLeaf {
				continue
			}
			e := BranchDiffEntry{LeafID: prefix | uint64(i)}
			if added {
				e.Kind, e.NewDigest = DiffAdded, s.leaves[c].digest
			} else {
				e.Kind, e.OldDigest = DiffRemoved, s.leaves[c].digest
			}
			out = append(out, e)
		}
		return stack, out
	}
	for i := cowBranchFan - 1; i >= 0; i-- {
		c := nd.children[i]
		if c == cowNilNode {
			continue
		}
		fr := cowDiffFrame{prefix: prefix | (uint64(i) << shift)}
		if added {
			fr.tgtNode, fr.tgtShift = c, shift-cowBranchBits
		} else {
			fr.baseNode, fr.baseShift = c, shift-cowBranchBits
		}
		stack = append(stack, fr)
	}
	return stack, out
}

// DiffBranchesInto appends all leaf differences from baseID to targetID into dst
// in ascending LeafID order. Shared subtrees are skipped in O(1).
func (s *CowBranchStore) DiffBranchesInto(baseID, targetID uint64, dst []BranchDiffEntry) ([]BranchDiffEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return dst[:0], ErrClosed
	}
	bSlot := s.lookupBranchSlot(baseID)
	if bSlot == cowNilBranch {
		return dst[:0], ErrCowBranchNotFound
	}
	tSlot := s.lookupBranchSlot(targetID)
	if tSlot == cowNilBranch {
		return dst[:0], ErrCowBranchNotFound
	}
	b, t, out := s.branches[bSlot], s.branches[tSlot], dst[:0]
	if b.root == t.root && b.rootShift == t.rootShift {
		return out, nil
	}

	var inline [256]cowDiffFrame
	stack := append(inline[:0], cowDiffFrame{baseNode: b.root, tgtNode: t.root, baseShift: b.rootShift, tgtShift: t.rootShift})
	for len(stack) > 0 {
		fr := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if fr.baseNode == cowNilNode && fr.tgtNode == cowNilNode || fr.baseNode == fr.tgtNode && fr.baseShift == fr.tgtShift {
			continue
		}
		if fr.baseNode == cowNilNode {
			stack, out = s.emitSubtree(stack, out, fr.tgtNode, fr.tgtShift, fr.prefix, true)
			continue
		}
		if fr.tgtNode == cowNilNode {
			stack, out = s.emitSubtree(stack, out, fr.baseNode, fr.baseShift, fr.prefix, false)
			continue
		}
		if fr.baseShift > fr.tgtShift {
			nd := &s.nodes[fr.baseNode]
			for i := cowBranchFan - 1; i >= 1; i-- {
				if c := nd.children[i]; c != cowNilNode {
					stack = append(stack, cowDiffFrame{baseNode: c, baseShift: fr.baseShift - cowBranchBits, prefix: fr.prefix | (uint64(i) << fr.baseShift)})
				}
			}
			stack = append(stack, cowDiffFrame{baseNode: nd.children[0], tgtNode: fr.tgtNode, baseShift: fr.baseShift - cowBranchBits, tgtShift: fr.tgtShift, prefix: fr.prefix})
			continue
		}
		if fr.tgtShift > fr.baseShift {
			nd := &s.nodes[fr.tgtNode]
			for i := cowBranchFan - 1; i >= 1; i-- {
				if c := nd.children[i]; c != cowNilNode {
					stack = append(stack, cowDiffFrame{tgtNode: c, tgtShift: fr.tgtShift - cowBranchBits, prefix: fr.prefix | (uint64(i) << fr.tgtShift)})
				}
			}
			stack = append(stack, cowDiffFrame{baseNode: fr.baseNode, tgtNode: nd.children[0], baseShift: fr.baseShift, tgtShift: fr.tgtShift - cowBranchBits, prefix: fr.prefix})
			continue
		}
		bn, tn := &s.nodes[fr.baseNode], &s.nodes[fr.tgtNode]
		if fr.baseShift == 0 {
			for i := 0; i < cowBranchFan; i++ {
				bl, tl := bn.children[i], tn.children[i]
				if bl == tl {
					continue
				}
				id := fr.prefix | uint64(i)
				switch {
				case bl == cowNilLeaf:
					out = append(out, BranchDiffEntry{LeafID: id, NewDigest: s.leaves[tl].digest, Kind: DiffAdded})
				case tl == cowNilLeaf:
					out = append(out, BranchDiffEntry{LeafID: id, OldDigest: s.leaves[bl].digest, Kind: DiffRemoved})
				default:
					out = append(out, BranchDiffEntry{LeafID: id, OldDigest: s.leaves[bl].digest, NewDigest: s.leaves[tl].digest, Kind: DiffModified})
				}
			}
		} else {
			for i := cowBranchFan - 1; i >= 0; i-- {
				bc, tc := bn.children[i], tn.children[i]
				if bc != tc {
					stack = append(stack, cowDiffFrame{baseNode: bc, tgtNode: tc, baseShift: fr.baseShift - cowBranchBits, tgtShift: fr.tgtShift - cowBranchBits, prefix: fr.prefix | (uint64(i) << fr.baseShift)})
				}
			}
		}
	}
	return out, nil
}

// BranchLeafCount returns the exact leaf count for branchID in O(1).
func (s *CowBranchStore) BranchLeafCount(branchID uint64) (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return 0, ErrClosed
	}
	slot := s.lookupBranchSlot(branchID)
	if slot == cowNilBranch {
		return 0, ErrCowBranchNotFound
	}
	return s.branches[slot].leafCount, nil
}

// Stats returns an O(1) consistent snapshot of store metrics and dedup ratios.
func (s *CowBranchStore) Stats() CowBranchStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return CowBranchStats{
		Branches:            uint64(s.branchLen),
		LiveLeaves:          s.liveLeaves,
		LiveNodes:           s.liveNodes,
		LogicalLeaves:       s.logicalLeaves,
		UniquePayloadBytes:  s.uniqueBytes,
		LogicalPayloadBytes: s.logicalBytes,
		ArenaBytes:          uint64(len(s.payload)),
		ReclaimedLeaves:     s.reclaimedL,
		ReclaimedNodes:      s.reclaimedN,
		DedupHits:           s.dedupHits,
	}
}
